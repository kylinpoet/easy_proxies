package monitor

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"easy_proxies/internal/config"
)

func newNodeBatchTestServer(t *testing.T) *Server {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	initial := "mode: pool\nlistener:\n  address: 0.0.0.0\n  port: 2323\nmanagement:\n  listen: 127.0.0.1:9091\nnodes:\n  - uri: \"trojan://pw@example.invalid:443#n\"\n"
	if err := os.WriteFile(path, []byte(initial), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := NewManager(Config{})
	if err != nil {
		t.Fatal(err)
	}
	for _, info := range []NodeInfo{{Tag: "node-a", Name: "A"}, {Tag: "node-b", Name: "B"}} {
		handle := mgr.Register(info)
		handle.SetRelease(func() { handle.ClearBlacklist() })
		handle.SetBlacklistFn(func(time.Duration, bool) {})
	}
	s := NewServer(Config{Enabled: true, Listen: "127.0.0.1:0"}, mgr, nil)
	t.Cleanup(func() { s.Shutdown(context.Background()); mgr.Stop() })
	s.SetConfig(cfg)
	return s
}

func readNodeBatchResponse(t *testing.T, w *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode %s: %v", w.Body.String(), err)
	}
	return out
}

func TestBatchBlacklistAndReleaseArePermanent(t *testing.T) {
	s := newNodeBatchTestServer(t)
	body := `{"tags":["node-a","node-b"]}`
	w := proxyAPIRequest(t, s, http.MethodPost, "/api/nodes/batch-blacklist", body)
	if w.Code != http.StatusOK {
		t.Fatalf("batch blacklist: %d %s", w.Code, w.Body.String())
	}
	if data := readNodeBatchResponse(t, w); data["count"] != float64(2) || data["permanent"] != true {
		t.Fatalf("batch blacklist response=%v", data)
	}
	for _, snapshot := range s.mgr.Snapshot() {
		if !snapshot.Blacklisted || !snapshot.BlacklistedPermanent || !snapshot.BlacklistedUntil.IsZero() {
			t.Fatalf("snapshot=%+v", snapshot)
		}
	}

	w = proxyAPIRequest(t, s, http.MethodPost, "/api/nodes/batch-release", body)
	if w.Code != http.StatusOK || readNodeBatchResponse(t, w)["count"] != float64(2) {
		t.Fatalf("batch release: %d %s", w.Code, w.Body.String())
	}
	for _, snapshot := range s.mgr.Snapshot() {
		if snapshot.Blacklisted || snapshot.BlacklistedPermanent {
			t.Fatalf("release left node blacklisted: %+v", snapshot)
		}
	}
}

func TestSingleBlacklistDefaultsToPermanent(t *testing.T) {
	s := newNodeBatchTestServer(t)
	w := proxyAPIRequest(t, s, http.MethodPost, "/api/nodes/node-a/blacklist", `{}`)
	if w.Code != http.StatusOK || readNodeBatchResponse(t, w)["permanent"] != true {
		t.Fatalf("single blacklist: %d %s", w.Code, w.Body.String())
	}
	snapshots := s.mgr.Snapshot()
	if !snapshots[0].BlacklistedPermanent {
		t.Fatalf("snapshot=%+v", snapshots[0])
	}

	w = proxyAPIRequest(t, s, http.MethodPost, "/api/nodes/node-a/blacklist", `{"duration":"1h"}`)
	if w.Code != http.StatusOK || readNodeBatchResponse(t, w)["permanent"] != false {
		t.Fatalf("timed blacklist: %d %s", w.Code, w.Body.String())
	}
	if s.mgr.Snapshot()[0].BlacklistedPermanent {
		t.Fatal("explicit duration should not be permanent")
	}
}

func TestPermanentBlacklistSurvivesNodeRebuild(t *testing.T) {
	s := newNodeBatchTestServer(t)
	w := proxyAPIRequest(t, s, http.MethodPost, "/api/nodes/batch-blacklist", `{"tags":["node-a"]}`)
	if w.Code != http.StatusOK {
		t.Fatalf("blacklist: %d %s", w.Code, w.Body.String())
	}

	applied := 0
	s.mgr.ClearNodes()
	handle := s.mgr.Register(NodeInfo{Tag: "node-a", Name: "A"})
	handle.SetBlacklistFn(func(time.Duration, bool) { applied++ })
	handle.SetRelease(func() { handle.ClearBlacklist() })

	snapshot := s.mgr.Snapshot()[0]
	if !snapshot.Blacklisted || !snapshot.BlacklistedPermanent || applied != 1 {
		t.Fatalf("ban lost after rebuild: snapshot=%+v reapply=%d", snapshot, applied)
	}

	if err := s.mgr.Release("node-a"); err != nil {
		t.Fatal(err)
	}
	s.mgr.ClearNodes()
	handle = s.mgr.Register(NodeInfo{Tag: "node-a", Name: "A"})
	handle.SetBlacklistFn(func(time.Duration, bool) { t.Fatal("released ban was re-applied") })
	if s.mgr.Snapshot()[0].Blacklisted {
		t.Fatal("released ban survived a rebuild")
	}
}

func TestPermanentBlacklistPersistsAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "manual_blacklist.json")

	first, err := NewManager(Config{ManualBlacklistFile: path})
	if err != nil {
		t.Fatal(err)
	}
	handle := first.Register(NodeInfo{Tag: "node-a", Name: "A"})
	handle.SetRelease(func() { handle.ClearBlacklist() })
	handle.SetBlacklistFn(func(time.Duration, bool) {})
	if err := first.ManualBlacklist("node-a", 24*time.Hour, true); err != nil {
		t.Fatal(err)
	}
	first.Stop()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("blacklist sidecar not written: %v", err)
	}
	var stored manualBlacklistFile
	if err := json.Unmarshal(data, &stored); err != nil {
		t.Fatal(err)
	}
	if len(stored.Tags) != 1 || stored.Tags[0] != "node-a" {
		t.Fatalf("stored tags=%v", stored.Tags)
	}

	second, err := NewManager(Config{ManualBlacklistFile: path})
	if err != nil {
		t.Fatal(err)
	}
	defer second.Stop()
	handle = second.Register(NodeInfo{Tag: "node-a", Name: "A"})
	handle.SetRelease(func() { handle.ClearBlacklist() })
	handle.SetBlacklistFn(func(time.Duration, bool) {})
	snapshot := second.Snapshot()[0]
	if !snapshot.Blacklisted || !snapshot.BlacklistedPermanent {
		t.Fatalf("restored snapshot=%+v", snapshot)
	}

	if err := second.Release("node-a"); err != nil {
		t.Fatal(err)
	}
	data, err = os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	stored = manualBlacklistFile{}
	if err := json.Unmarshal(data, &stored); err != nil {
		t.Fatal(err)
	}
	if len(stored.Tags) != 0 {
		t.Fatalf("release left tags=%v", stored.Tags)
	}
}

func TestBatchRejectsUnknownTags(t *testing.T) {
	s := newNodeBatchTestServer(t)
	w := proxyAPIRequest(t, s, http.MethodPost, "/api/nodes/batch-blacklist", `{"tags":["missing"]}`)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("unknown tag: %d %s", w.Code, w.Body.String())
	}
}
