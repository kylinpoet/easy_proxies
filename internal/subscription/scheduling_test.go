package subscription

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"easy_proxies/internal/config"
	"easy_proxies/internal/monitor"
)

func TestDueSubscriptionURLsRespectPerItemAutoRefresh(t *testing.T) {
	m, _ := testManager(t, nil, true)
	m.baseCfg.SubscriptionItems = []config.SubscriptionEntry{
		{ID: "a", URL: "https://a.example/sub", Enabled: true, AutoRefresh: true, Interval: 10 * time.Minute},
		{ID: "b", URL: "https://b.example/sub", Enabled: true, AutoRefresh: true, Interval: 30 * time.Minute},
		{ID: "c", URL: "https://c.example/sub", Enabled: true, AutoRefresh: false, Interval: time.Minute},
		{ID: "d", URL: "https://d.example/sub", Enabled: false, AutoRefresh: true, Interval: time.Minute},
	}
	now := time.Now()
	m.lastRefresh["https://a.example/sub"] = now.Add(-5 * time.Minute)
	m.lastRefresh["https://b.example/sub"] = now.Add(-5 * time.Minute)

	if due := m.dueSubscriptionURLsLocked(now); len(due) != 0 {
		t.Fatalf("no source should be due yet: %v", due)
	}
	if interval := m.autoRefreshIntervalLocked(); interval != 10*time.Minute {
		t.Fatalf("worker interval=%v want 10m", interval)
	}
	if next := m.nextRefreshLocked(); next.Before(now.Add(4*time.Minute)) || next.After(now.Add(6*time.Minute)) {
		t.Fatalf("next refresh=%v want ~5m", next)
	}

	m.lastRefresh["https://a.example/sub"] = now.Add(-11 * time.Minute)
	if due := m.dueSubscriptionURLsLocked(now); len(due) != 1 || due[0] != "https://a.example/sub" {
		t.Fatalf("only overdue source should be due: %v", due)
	}

	m.baseCfg.SubscriptionItems[0].AutoRefresh = false
	if due := m.dueSubscriptionURLsLocked(now); len(due) != 0 {
		t.Fatalf("disabled auto refresh was still due: %v", due)
	}
	if next := m.nextRefreshLocked(); next.Before(now.Add(24*time.Minute)) || next.After(now.Add(26*time.Minute)) {
		t.Fatalf("next refresh=%v want ~25m", next)
	}
	m.baseCfg.SubscriptionRefresh.Enabled = false
	if due := m.dueSubscriptionURLsLocked(now); len(due) != 0 {
		t.Fatalf("global switch should disable all timers: %v", due)
	}
}

func TestUpdateSubscriptionItemsFetchesOnlyEnabledSources(t *testing.T) {
	var hitsA, hitsB atomic.Int32
	serverA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hitsA.Add(1)
		_, _ = w.Write([]byte("trojan://pw@a.example:443#node-a\n"))
	}))
	defer serverA.Close()
	serverB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hitsB.Add(1)
		_, _ = w.Write([]byte("trojan://pw@b.example:443#node-b\n"))
	}))
	defer serverB.Close()

	m, runtime := testManager(t, nil, true)
	items := []config.SubscriptionEntry{
		{ID: "a", Name: "A", URL: serverA.URL, Enabled: true, AutoRefresh: true, Interval: time.Hour, Timeout: time.Second},
		{ID: "b", Name: "B", URL: serverB.URL, Enabled: false, AutoRefresh: true, Interval: time.Hour, Timeout: time.Second},
	}
	if err := m.UpdateSubscriptionItems(items, m.baseCfg.SubscriptionRefresh, false); err != nil {
		t.Fatal(err)
	}
	if err := m.RefreshNow(); err != nil {
		t.Fatal(err)
	}
	if hitsA.Load() != 1 || hitsB.Load() != 0 {
		t.Fatalf("fetch counts A=%d B=%d", hitsA.Load(), hitsB.Load())
	}
	nodes := runtime.CurrentConfig().Nodes
	if len(nodes) != 1 || nodes[0].Name != "node-a" {
		t.Fatalf("nodes after first refresh=%+v", nodes)
	}

	items[1].Enabled = true
	if err := m.UpdateSubscriptionItems(items, m.baseCfg.SubscriptionRefresh, false); err != nil {
		t.Fatal(err)
	}
	if err := m.RefreshNow(); err != nil {
		t.Fatal(err)
	}
	if hitsA.Load() != 2 || hitsB.Load() != 1 {
		t.Fatalf("fetch counts A=%d B=%d", hitsA.Load(), hitsB.Load())
	}
	nodes = runtime.CurrentConfig().Nodes
	if len(nodes) != 2 {
		t.Fatalf("nodes after enabling B=%+v", nodes)
	}
}

func TestMergeSubscriptionNodeSetsPreservesNotDueSources(t *testing.T) {
	cfg := &config.Config{SubscriptionItems: []config.SubscriptionEntry{
		{ID: "a", URL: "https://a.example/sub", Enabled: true},
		{ID: "b", URL: "https://b.example/sub", Enabled: true},
	}}
	cached := map[string][]config.NodeConfig{
		"https://b.example/sub": {{Name: "cached-b", URI: "trojan://pw@b.example:443#cached-b"}},
	}
	fresh := map[string][]config.NodeConfig{
		"https://a.example/sub": {{Name: "fresh-a", URI: "trojan://pw@a.example:443#fresh-a"}},
	}
	merged := mergeSubscriptionNodeSets(cfg, cached, fresh, []string{"https://a.example/sub"})
	if len(merged) != 2 {
		t.Fatalf("merged nodes=%+v", merged)
	}
	if merged[0].Name != "fresh-a" || merged[1].Name != "cached-b" {
		t.Fatalf("unexpected merge result: %+v", merged)
	}
}

func TestDisablingAllSourcesDropsSubscriptionNodes(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("trojan://pw@drop.example:443#drop\n"))
	}))
	defer server.Close()

	m, runtime := testManager(t, nil, true)
	items := []config.SubscriptionEntry{
		{ID: "a", Name: "A", URL: server.URL, Enabled: true, Interval: time.Hour, Timeout: time.Second},
	}
	if err := m.UpdateSubscriptionItems(items, m.baseCfg.SubscriptionRefresh, false); err != nil {
		t.Fatal(err)
	}
	if err := m.RefreshNow(); err != nil {
		t.Fatal(err)
	}
	if nodes := runtime.CurrentConfig().Nodes; len(nodes) != 1 {
		t.Fatalf("nodes after refresh=%+v", nodes)
	}

	items[0].Enabled = false
	if err := m.UpdateSubscriptionItems(items, m.baseCfg.SubscriptionRefresh, true); err != nil {
		t.Fatal(err)
	}
	if nodes := runtime.CurrentConfig().Nodes; len(nodes) != 0 {
		t.Fatalf("disabled source still contributes nodes: %+v", nodes)
	}
	if status := m.Status(); status.NodeCount != 0 || status.Enabled {
		t.Fatalf("status after disabling all sources=%+v", status)
	}
}

func TestRefreshingDisabledSourceRecordsHistoryWithoutReloading(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("trojan://pw@idle.example:443#idle\n"))
	}))
	defer server.Close()

	m, runtime := testManager(t, nil, true)
	items := []config.SubscriptionEntry{
		{ID: "idle", Name: "Idle", URL: server.URL, Enabled: false, Interval: time.Hour, Timeout: time.Second},
	}
	if err := m.UpdateSubscriptionItems(items, m.baseCfg.SubscriptionRefresh, false); err != nil {
		t.Fatal(err)
	}
	if err := m.RefreshURL(server.URL); err != nil {
		t.Fatalf("refreshing a disabled source should succeed: %v", err)
	}
	runtime.mu.Lock()
	reloads := runtime.reloads
	runtime.mu.Unlock()
	if reloads != 0 {
		t.Fatalf("disabled source refresh reloaded the runtime %d times", reloads)
	}
	status := statusItemByID(m.Status(), "idle")
	if status == nil || status.NodeCount != 1 || status.LastSuccess.IsZero() || status.LastError != "" {
		t.Fatalf("disabled source history=%+v", status)
	}
}

func TestRefreshURLOnlyFetchesRequestedSourceWhenCached(t *testing.T) {
	var hitsA, hitsB atomic.Int32
	serverA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hitsA.Add(1)
		_, _ = w.Write([]byte("trojan://pw@a.example:443#a\n"))
	}))
	defer serverA.Close()
	serverB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hitsB.Add(1)
		_, _ = w.Write([]byte("trojan://pw@b.example:443#b\n"))
	}))
	defer serverB.Close()

	m, _ := testManager(t, nil, true)
	items := []config.SubscriptionEntry{
		{ID: "a", Name: "A", URL: serverA.URL, Enabled: true, Interval: time.Hour, Timeout: time.Second},
		{ID: "b", Name: "B", URL: serverB.URL, Enabled: true, Interval: time.Hour, Timeout: time.Second},
	}
	if err := m.UpdateSubscriptionItems(items, m.baseCfg.SubscriptionRefresh, false); err != nil {
		t.Fatal(err)
	}
	if err := m.RefreshNow(); err != nil {
		t.Fatal(err)
	}
	hitsA.Store(0)
	hitsB.Store(0)

	if err := m.RefreshURL(serverA.URL); err != nil {
		t.Fatal(err)
	}
	if hitsA.Load() != 1 || hitsB.Load() != 0 {
		t.Fatalf("targeted refresh hits A=%d B=%d, want 1/0", hitsA.Load(), hitsB.Load())
	}
}

func TestRefreshURLWithoutCachesFallsBackToAllSources(t *testing.T) {
	var hitsA, hitsB atomic.Int32
	serverA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hitsA.Add(1)
		_, _ = w.Write([]byte("trojan://pw@a.example:443#a\n"))
	}))
	defer serverA.Close()
	serverB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hitsB.Add(1)
		_, _ = w.Write([]byte("trojan://pw@b.example:443#b\n"))
	}))
	defer serverB.Close()

	m, _ := testManager(t, nil, true)
	items := []config.SubscriptionEntry{
		{ID: "a", Name: "A", URL: serverA.URL, Enabled: true, Interval: time.Hour, Timeout: time.Second},
		{ID: "b", Name: "B", URL: serverB.URL, Enabled: true, Interval: time.Hour, Timeout: time.Second},
	}
	if err := m.UpdateSubscriptionItems(items, m.baseCfg.SubscriptionRefresh, false); err != nil {
		t.Fatal(err)
	}

	if err := m.RefreshURL(serverA.URL); err != nil {
		t.Fatal(err)
	}
	if hitsA.Load() != 1 || hitsB.Load() != 1 {
		t.Fatalf("fallback refresh hits A=%d B=%d, want 1/1", hitsA.Load(), hitsB.Load())
	}
}

func TestStatusReportsGlobalAutoRefreshSwitch(t *testing.T) {
	m, runtime := testManager(t, nil, true)
	if !m.Status().AutoRefresh {
		t.Fatal("expected global auto-refresh to be reported as enabled")
	}
	m.mu.Lock()
	m.baseCfg.SubscriptionRefresh.Enabled = false
	m.mu.Unlock()
	runtime.mu.Lock()
	runtime.cfg.SubscriptionRefresh.Enabled = false
	runtime.mu.Unlock()
	if m.Status().AutoRefresh {
		t.Fatal("expected global auto-refresh to be reported as disabled")
	}
}

func statusItemByID(status monitor.SubscriptionStatus, id string) *monitor.SubscriptionItemStatus {
	for i := range status.Items {
		if status.Items[i].ID == id {
			return &status.Items[i]
		}
	}
	return nil
}

func TestStatusTracksPerSourceAttemptsAndErrors(t *testing.T) {
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("trojan://pw@good.example:443#good\n"))
	}))
	defer good.Close()
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "provider down", http.StatusInternalServerError)
	}))
	defer bad.Close()

	m, _ := testManager(t, nil, true)
	items := []config.SubscriptionEntry{
		{ID: "good", Name: "Good", URL: good.URL, Enabled: true, Interval: time.Hour, Timeout: time.Second},
		{ID: "bad", Name: "Bad", URL: bad.URL, Enabled: true, Interval: time.Hour, Timeout: time.Second},
	}
	if err := m.UpdateSubscriptionItems(items, m.baseCfg.SubscriptionRefresh, false); err != nil {
		t.Fatal(err)
	}
	if err := m.RefreshNow(); err == nil {
		t.Fatal("expected the cycle to fail when one source fails")
	}
	status := m.Status()
	goodStatus := statusItemByID(status, "good")
	badStatus := statusItemByID(status, "bad")
	if goodStatus == nil || badStatus == nil {
		t.Fatalf("missing item status: %+v", status.Items)
	}
	if goodStatus.LastAttempt.IsZero() || goodStatus.LastSuccess.IsZero() || goodStatus.LastError != "" {
		t.Fatalf("good source history=%+v", goodStatus)
	}
	if badStatus.LastAttempt.IsZero() || badStatus.LastError == "" || !badStatus.LastSuccess.IsZero() {
		t.Fatalf("bad source history=%+v", badStatus)
	}

	items[1].Enabled = false
	if err := m.UpdateSubscriptionItems(items, m.baseCfg.SubscriptionRefresh, false); err != nil {
		t.Fatal(err)
	}
	if err := m.RefreshNow(); err != nil {
		t.Fatal(err)
	}
	goodStatus = statusItemByID(m.Status(), "good")
	if goodStatus == nil || goodStatus.NodeCount != 1 || goodStatus.LastError != "" || goodStatus.LastSuccess.IsZero() {
		t.Fatalf("good source after committed refresh=%+v", goodStatus)
	}
}

func TestSubscriptionStatusSidecarRestoresHistory(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("trojan://pw@restore.example:443#restore\n"))
	}))
	defer server.Close()

	m, _ := testManager(t, nil, true)
	items := []config.SubscriptionEntry{
		{ID: "a", Name: "A", URL: server.URL, Enabled: true, Interval: time.Hour, Timeout: time.Second},
	}
	if err := m.UpdateSubscriptionItems(items, m.baseCfg.SubscriptionRefresh, false); err != nil {
		t.Fatal(err)
	}
	if err := m.RefreshNow(); err != nil {
		t.Fatal(err)
	}
	before := statusItemByID(m.Status(), "a")
	if before == nil || before.NodeCount != 1 || before.LastSuccess.IsZero() {
		t.Fatalf("status before restart=%+v", before)
	}

	restored := New(cloneConfig(m.baseCfg), nil, WithLogger(quietLogger{}))
	t.Cleanup(restored.cancel)
	after := statusItemByID(restored.Status(), "a")
	if after == nil || after.NodeCount != before.NodeCount || !after.LastSuccess.Equal(before.LastSuccess) {
		t.Fatalf("status after restart=%+v want node_count=%d last_success=%v", after, before.NodeCount, before.LastSuccess)
	}
}
