package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestNormalizeSubscriptionItemsConvertsLegacyURLs(t *testing.T) {
	cfg := &Config{
		Subscriptions: []string{"https://a.example/sub", "https://a.example/sub", " https://b.example/sub "},
		SubscriptionRefresh: SubscriptionRefreshConfig{
			Interval: 2 * time.Hour, Timeout: 15 * time.Second,
		},
	}
	cfg.NormalizeSubscriptionItems()
	if len(cfg.SubscriptionItems) != 2 {
		t.Fatalf("items=%d want 2", len(cfg.SubscriptionItems))
	}
	first := cfg.SubscriptionItems[0]
	if first.ID != "sub-1" || first.Name != "订阅 1" || first.URL != "https://a.example/sub" ||
		!first.Enabled || !first.AutoRefresh || first.Interval != 2*time.Hour || first.Timeout != 15*time.Second {
		t.Fatalf("unexpected first item: %+v", first)
	}
	if got := cfg.AllSubscriptionURLs(); len(got) != 2 {
		t.Fatalf("legacy URL list=%v", got)
	}
	cfg.SubscriptionItems[1].Enabled = false
	if got := cfg.EnabledSubscriptionURLs(); len(got) != 1 || got[0] != "https://a.example/sub" {
		t.Fatalf("enabled URLs=%v", got)
	}
}

func TestNormalizeSubscriptionItemsPreservesStructuredSettings(t *testing.T) {
	cfg := &Config{
		SubscriptionItems: []SubscriptionEntry{
			{ID: "main", Name: "主订阅", URL: "https://a.example/sub", Enabled: true, AutoRefresh: false, Interval: 6 * time.Hour, Timeout: 20 * time.Second},
			{ID: "main", Name: "", URL: "https://b.example/sub", Enabled: true, AutoRefresh: true},
			{ID: "dup", Name: "重复", URL: "https://a.example/sub", Enabled: true, AutoRefresh: true},
		},
		SubscriptionRefresh: SubscriptionRefreshConfig{Interval: time.Hour, Timeout: 30 * time.Second},
	}
	cfg.NormalizeSubscriptionItems()
	if len(cfg.SubscriptionItems) != 2 {
		t.Fatalf("items=%d want 2", len(cfg.SubscriptionItems))
	}
	if cfg.SubscriptionItems[0].ID != "main" || cfg.SubscriptionItems[1].ID == "main" {
		t.Fatalf("IDs were not made unique: %+v", cfg.SubscriptionItems)
	}
	if cfg.SubscriptionItems[1].Interval != time.Hour || cfg.SubscriptionItems[1].Timeout != 30*time.Second {
		t.Fatalf("defaults not applied: %+v", cfg.SubscriptionItems[1])
	}
	if cfg.SubscriptionItems[0].AutoRefresh {
		t.Fatal("explicit auto_refresh=false was overwritten")
	}
	if len(cfg.Subscriptions) != 2 {
		t.Fatalf("legacy URL list not synced: %v", cfg.Subscriptions)
	}
}

func TestSaveSubscriptionSettingsPersistsItems(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	initial := "mode: pool\nlistener:\n  address: 0.0.0.0\n  port: 2323\nmanagement:\n  listen: 127.0.0.1:9091\nnodes:\n  - uri: \"trojan://pw@example.invalid:443#n\"\n"
	if err := os.WriteFile(path, []byte(initial), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg.SubscriptionItems = []SubscriptionEntry{{
		ID: "sub-1", Name: "主订阅", URL: "https://a.example/sub", Enabled: true,
		AutoRefresh: true, Interval: 30 * time.Minute, Timeout: 12 * time.Second,
	}}
	cfg.Subscriptions = []string{"https://a.example/sub"}
	cfg.SubscriptionRefresh.Enabled = true
	if err := cfg.SaveSubscriptionSettings(); err != nil {
		t.Fatal(err)
	}
	reloaded, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(reloaded.SubscriptionItems) != 1 || reloaded.SubscriptionItems[0].Name != "主订阅" ||
		reloaded.SubscriptionItems[0].Interval != 30*time.Minute || !reloaded.SubscriptionRefresh.Enabled {
		t.Fatalf("items not persisted: %+v", reloaded.SubscriptionItems)
	}
}
