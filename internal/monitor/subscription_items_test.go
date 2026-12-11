package monitor

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"easy_proxies/internal/config"
)

type itemRefresherFake struct {
	items           []config.SubscriptionEntry
	refreshCalls    int
	refreshURLCalls int
	refreshedURL    string
}

func (f *itemRefresherFake) RefreshNow() error                          { return nil }
func (f *itemRefresherFake) Status() SubscriptionStatus                 { return SubscriptionStatus{} }
func (f *itemRefresherFake) UpdateConfig([]string, bool, time.Duration) {}
func (f *itemRefresherFake) UpdateConfigAndRefresh([]string, bool, time.Duration) error {
	return nil
}
func (f *itemRefresherFake) UpdateSubscriptionItems(items []config.SubscriptionEntry, refreshCfg config.SubscriptionRefreshConfig, refresh bool) error {
	f.items = append([]config.SubscriptionEntry(nil), items...)
	if refresh {
		f.refreshCalls++
	}
	return nil
}
func (f *itemRefresherFake) RefreshURL(rawURL string) error {
	f.refreshURLCalls++
	f.refreshedURL = rawURL
	return nil
}

func newSubscriptionAPITestServer(t *testing.T) (*Server, *itemRefresherFake, *config.Config) {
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
	s := NewServer(Config{Enabled: true, Listen: "127.0.0.1:0"}, mgr, nil)
	t.Cleanup(func() { s.Shutdown(context.Background()); mgr.Stop() })
	s.SetConfig(cfg)
	fake := &itemRefresherFake{}
	s.SetSubscriptionRefresher(fake)
	return s, fake, cfg
}

func subscriptionAPIRequest(t *testing.T, s *Server, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(method, "http://dashboard.example:9091"+path, strings.NewReader(body))
	w := httptest.NewRecorder()
	s.srv.Handler.ServeHTTP(w, r)
	return w
}

func TestSubscriptionItemCRUDAPI(t *testing.T) {
	s, fake, cfg := newSubscriptionAPITestServer(t)

	w := subscriptionAPIRequest(t, s, http.MethodPost, "/api/subscriptions",
		`{"name":"主订阅","url":"https://a.example/sub","auto_refresh":false,"interval":"30m","timeout":"12s"}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", w.Code, w.Body.String())
	}
	if len(fake.items) != 1 || fake.items[0].ID == "" || fake.items[0].AutoRefresh ||
		fake.items[0].Interval != 30*time.Minute || fake.items[0].Timeout != 12*time.Second {
		t.Fatalf("created item not published: %+v", fake.items)
	}
	if fake.refreshCalls != 0 || fake.refreshURLCalls != 1 || fake.refreshedURL != "https://a.example/sub" {
		t.Fatalf("create should refresh only the new source: full=%d url=%d last=%q", fake.refreshCalls, fake.refreshURLCalls, fake.refreshedURL)
	}
	id := fake.items[0].ID

	w = subscriptionAPIRequest(t, s, http.MethodPatch, "/api/subscriptions/"+id+"/auto-refresh", `{"enabled":true}`)
	if w.Code != http.StatusOK {
		t.Fatalf("toggle auto refresh: %d %s", w.Code, w.Body.String())
	}
	if !fake.items[0].AutoRefresh {
		t.Fatal("auto_refresh was not enabled")
	}
	if fake.refreshCalls != 0 || fake.refreshURLCalls != 1 {
		t.Fatalf("auto-refresh toggle should not fetch: full=%d url=%d", fake.refreshCalls, fake.refreshURLCalls)
	}

	w = subscriptionAPIRequest(t, s, http.MethodPost, "/api/subscriptions/"+id+"/refresh", ``)
	if w.Code != http.StatusOK || fake.refreshedURL != "https://a.example/sub" || fake.refreshURLCalls != 2 {
		t.Fatalf("single refresh: %d %s url=%q calls=%d", w.Code, w.Body.String(), fake.refreshedURL, fake.refreshURLCalls)
	}

	w = subscriptionAPIRequest(t, s, http.MethodGet, "/api/subscription/config", "")
	if w.Code != http.StatusOK {
		t.Fatalf("config GET: %d", w.Code)
	}
	var configResponse struct {
		Items []subscriptionItemDTO `json:"items"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &configResponse); err != nil {
		t.Fatal(err)
	}
	if len(configResponse.Items) != 1 || !configResponse.Items[0].AutoRefresh || configResponse.Items[0].Interval != "30m0s" {
		t.Fatalf("config items=%+v", configResponse.Items)
	}

	w = subscriptionAPIRequest(t, s, http.MethodDelete, "/api/subscriptions/"+id, "")
	if w.Code != http.StatusOK || len(fake.items) != 0 {
		t.Fatalf("delete: %d %s items=%+v", w.Code, w.Body.String(), fake.items)
	}
	if len(cfg.SubscriptionItems) != 0 || len(cfg.Subscriptions) != 0 {
		t.Fatalf("config source not updated: %+v", cfg)
	}
}

func TestSubscriptionConfigAcceptsStructuredItems(t *testing.T) {
	s, fake, _ := newSubscriptionAPITestServer(t)
	body := `{"enabled":true,"interval":"1h","timeout":"20s","items":[{"name":"A","url":"https://a.example/sub","enabled":true,"auto_refresh":true,"interval":"10m","timeout":"5s"}]}`
	w := subscriptionAPIRequest(t, s, http.MethodPut, "/api/subscription/config", body)
	if w.Code != http.StatusOK {
		t.Fatalf("put: %d %s", w.Code, w.Body.String())
	}
	if len(fake.items) != 1 || fake.items[0].Name != "A" || fake.items[0].Interval != 10*time.Minute {
		t.Fatalf("items not applied: %+v", fake.items)
	}
	w = subscriptionAPIRequest(t, s, http.MethodGet, "/api/subscription/config", "")
	var response struct {
		Items   []subscriptionItemDTO `json:"items"`
		Timeout string                `json:"timeout"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response.Timeout != "20s" || len(response.Items) != 1 || response.Items[0].Interval != "10m0s" {
		t.Fatalf("response=%+v", response)
	}
}

func TestSubscriptionConfigPutRefreshesOnlyAddedSources(t *testing.T) {
	s, fake, _ := newSubscriptionAPITestServer(t)
	put := func(body string) *httptest.ResponseRecorder {
		t.Helper()
		w := subscriptionAPIRequest(t, s, http.MethodPut, "/api/subscription/config", body)
		if w.Code != http.StatusOK {
			t.Fatalf("put: %d %s", w.Code, w.Body.String())
		}
		return w
	}

	put(`{"enabled":true,"interval":"1h","items":[{"id":"a","name":"A","url":"https://a.example/sub","enabled":true}]}`)
	if fake.refreshURLCalls != 1 || fake.refreshedURL != "https://a.example/sub" {
		t.Fatalf("first item: calls=%d url=%q", fake.refreshURLCalls, fake.refreshedURL)
	}

	// Renaming the only source must not hit the network.
	put(`{"enabled":true,"interval":"1h","items":[{"id":"a","name":"A2","url":"https://a.example/sub","enabled":true}]}`)
	if fake.refreshURLCalls != 1 {
		t.Fatalf("metadata-only save refreshed %d sources", fake.refreshURLCalls)
	}
	if len(fake.items) != 1 || fake.items[0].Name != "A2" {
		t.Fatalf("renamed item not published: %+v", fake.items)
	}

	// Adding one source refreshes only that one.
	put(`{"enabled":true,"interval":"1h","items":[{"id":"a","name":"A2","url":"https://a.example/sub","enabled":true},{"id":"b","name":"B","url":"https://b.example/sub","enabled":true}]}`)
	if fake.refreshURLCalls != 2 || fake.refreshedURL != "https://b.example/sub" {
		t.Fatalf("added item: calls=%d url=%q", fake.refreshURLCalls, fake.refreshedURL)
	}
}

func TestSubscriptionAutoRefreshTogglePersistsWithoutFetching(t *testing.T) {
	s, fake, cfg := newSubscriptionAPITestServer(t)
	body := `{"enabled":true,"interval":"1h","items":[{"id":"a","name":"A","url":"https://a.example/sub","enabled":true,"auto_refresh":true}]}`
	if w := subscriptionAPIRequest(t, s, http.MethodPut, "/api/subscription/config", body); w.Code != http.StatusOK {
		t.Fatalf("seed: %d %s", w.Code, w.Body.String())
	}
	callsBefore := fake.refreshCalls
	urlCallsBefore := fake.refreshURLCalls

	w := subscriptionAPIRequest(t, s, http.MethodPatch, "/api/subscription/auto-refresh", `{"enabled":false}`)
	if w.Code != http.StatusOK {
		t.Fatalf("toggle: %d %s", w.Code, w.Body.String())
	}
	if cfg.SubscriptionRefresh.Enabled {
		t.Fatal("global auto-refresh was not disabled")
	}
	if fake.refreshCalls != callsBefore || fake.refreshURLCalls != urlCallsBefore {
		t.Fatalf("toggle fetched nodes: full=%d url=%d", fake.refreshCalls, fake.refreshURLCalls)
	}
	if len(fake.items) != 1 || !fake.items[0].Enabled || !fake.items[0].AutoRefresh {
		t.Fatalf("per-source flags changed: %+v", fake.items)
	}

	w = subscriptionAPIRequest(t, s, http.MethodPatch, "/api/subscription/auto-refresh", `{}`)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("missing enabled: %d %s", w.Code, w.Body.String())
	}
}

func TestActivateSubscriptionKeepsExactlyOneSourceEnabled(t *testing.T) {
	s, fake, cfg := newSubscriptionAPITestServer(t)
	body := `{"enabled":true,"interval":"1h","items":[{"id":"a","name":"A","url":"https://a.example/sub","enabled":true},{"id":"b","name":"B","url":"https://b.example/sub","enabled":true}]}`
	w := subscriptionAPIRequest(t, s, http.MethodPut, "/api/subscription/config", body)
	if w.Code != http.StatusOK {
		t.Fatalf("put: %d %s", w.Code, w.Body.String())
	}
	callsBefore := fake.refreshCalls
	urlCallsBefore := fake.refreshURLCalls

	w = subscriptionAPIRequest(t, s, http.MethodPost, "/api/subscriptions/b/activate", "")
	if w.Code != http.StatusOK {
		t.Fatalf("activate: %d %s", w.Code, w.Body.String())
	}
	if len(fake.items) != 2 || fake.items[0].Enabled || !fake.items[1].Enabled {
		t.Fatalf("runtime items not exclusive: %+v", fake.items)
	}
	if len(cfg.SubscriptionItems) != 2 || cfg.SubscriptionItems[0].Enabled || !cfg.SubscriptionItems[1].Enabled {
		t.Fatalf("persisted items not exclusive: %+v", cfg.SubscriptionItems)
	}
	if fake.refreshCalls != callsBefore {
		t.Fatalf("activate should not trigger a full refresh: calls=%d want %d", fake.refreshCalls, callsBefore)
	}
	if fake.refreshURLCalls != urlCallsBefore+1 || fake.refreshedURL != "https://b.example/sub" {
		t.Fatalf("activate should refresh only the target: calls=%d want %d url=%q", fake.refreshURLCalls, urlCallsBefore+1, fake.refreshedURL)
	}

	w = subscriptionAPIRequest(t, s, http.MethodPost, "/api/subscriptions/missing/activate", "")
	if w.Code != http.StatusNotFound {
		t.Fatalf("missing activate: %d %s", w.Code, w.Body.String())
	}
}
