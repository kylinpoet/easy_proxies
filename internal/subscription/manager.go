package subscription

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"easy_proxies/internal/boxmgr"
	"easy_proxies/internal/config"
	"easy_proxies/internal/monitor"
)

// Logger defines logging interface.
type Logger interface {
	Infof(format string, args ...any)
	Warnf(format string, args ...any)
	Errorf(format string, args ...any)
}

type Option func(*Manager)

func WithLogger(l Logger) Option { return func(m *Manager) { m.logger = l } }

// runtimeManager makes the refresh transaction testable without opening proxy listeners.
type runtimeManager interface {
	CurrentConfig() *config.Config
	CurrentPortMap() map[string]uint16
	ReloadWithPortMap(*config.Config, map[string]uint16) error
}

// transactionalRuntime serializes snapshot, node/settings mutation, reload,
// persistence and rollback with runtime management operations.
type transactionalRuntime interface {
	ReloadWithCurrentConfig(update func(*config.Config) error, persist func(*config.Config) error) error
}

type subscriptionConfigRuntime interface {
	CurrentSubscriptionConfig() *config.Config
}

type refreshCall struct {
	done    chan struct{}
	version uint64
	urls    []string // Empty means every enabled subscription.
	err     error    // Published by closing done.
}

// refreshOutcome carries per-source fetch results so the panel can show which
// subscription failed even when the whole cycle is rolled back.
type refreshOutcome struct {
	sets     map[string][]config.NodeConfig
	failures map[string]string
}

// Manager owns one worker and one immutable lifetime context. Disabling the
// timer never disables manual refresh; updating URLs never replaces the worker.
type Manager struct {
	mu         sync.RWMutex
	baseCfg    *config.Config // Private copy; never shares mutable config with the WebUI/runtime.
	boxMgr     runtimeManager
	logger     Logger
	httpClient *http.Client
	status     monitor.SubscriptionStatus
	ctx        context.Context
	cancel     context.CancelFunc
	startOnce  sync.Once
	loopDone   chan struct{}
	updates    chan struct{}
	requests   chan *refreshCall
	stopped    bool
	version    uint64
	active     *refreshCall
	pending    *refreshCall
	// Explicit manager edits may precede runtime publication (direct callers,
	// unlike the WebUI). Only that known baseline may temporarily differ from
	// the private fetch config; unrelated runtime reloads are authoritative.
	pendingSettings bool
	pendingBaseline *config.Config

	lastSubHash      string
	lastNodesModTime time.Time
	lastNodesSize    int64
	// lastRefresh and nodeSets are keyed by subscription URL and deliberately
	// in-memory: a restart loads nodes from cache first, then schedules a new
	// cycle. Per-URL sets let a due-only refresh preserve other sources.
	lastRefresh map[string]time.Time
	nodeSets    map[string][]config.NodeConfig
	// itemStats keeps the per-source sync history shown by the subscription
	// panel. It is persisted in a small sidecar so "last success" survives a
	// restart; itemRefreshing is in-memory only.
	statusFile     string
	statusFileMu   sync.Mutex
	itemStats      map[string]subscriptionItemStat
	itemRefreshing map[string]bool
}

// subscriptionItemStat is the persisted outcome of the last sync attempt for
// one subscription URL.
type subscriptionItemStat struct {
	LastAttempt time.Time `json:"last_attempt"`
	LastSuccess time.Time `json:"last_success"`
	LastError   string    `json:"last_error,omitempty"`
	NodeCount   int       `json:"node_count"`
}

type subscriptionStatusSidecar struct {
	Items map[string]subscriptionItemStat `json:"items"`
}

func cloneConfig(cfg *config.Config) *config.Config {
	if cfg == nil {
		return &config.Config{}
	}
	copyCfg := *cfg
	copyCfg.Nodes = append([]config.NodeConfig(nil), cfg.Nodes...)
	copyCfg.Subscriptions = append([]string(nil), cfg.Subscriptions...)
	copyCfg.SubscriptionItems = append([]config.SubscriptionEntry(nil), cfg.SubscriptionItems...)
	if cfg.Management.Enabled != nil {
		value := *cfg.Management.Enabled
		copyCfg.Management.Enabled = &value
	}
	if cfg.Pool.RetryEnabled != nil {
		value := *cfg.Pool.RetryEnabled
		copyCfg.Pool.RetryEnabled = &value
	}
	if cfg.Pool.BlacklistFailedPin != nil {
		value := *cfg.Pool.BlacklistFailedPin
		copyCfg.Pool.BlacklistFailedPin = &value
	}
	if cfg.Sticky.SessionEnabled != nil {
		value := *cfg.Sticky.SessionEnabled
		copyCfg.Sticky.SessionEnabled = &value
	}
	return &copyCfg
}

func New(cfg *config.Config, boxMgr *boxmgr.Manager, opts ...Option) *Manager {
	ctx, cancel := context.WithCancel(context.Background())
	transport := &http.Transport{
		Proxy:             http.ProxyFromEnvironment,
		DialContext:       (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2: true, MaxIdleConns: 100, MaxIdleConnsPerHost: 10,
		IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 10 * time.Second,
		ExpectContinueTimeout: time.Second, ResponseHeaderTimeout: 10 * time.Second,
	}
	m := &Manager{
		baseCfg: cloneConfig(cfg), ctx: ctx, cancel: cancel,
		lastRefresh: make(map[string]time.Time), nodeSets: make(map[string][]config.NodeConfig),
		itemStats: make(map[string]subscriptionItemStat), itemRefreshing: make(map[string]bool),
		loopDone: make(chan struct{}), updates: make(chan struct{}, 1), requests: make(chan *refreshCall, 1),
		httpClient: &http.Client{Transport: transport},
	}
	// Do not store a typed-nil pointer in the interface.
	if boxMgr != nil {
		m.boxMgr = boxMgr
	}
	for _, opt := range opts {
		opt(m)
	}
	if m.logger == nil {
		m.logger = defaultLogger{}
	}
	var subscriptionNodes []config.NodeConfig
	for _, node := range m.baseCfg.Nodes {
		if node.Source == config.NodeSourceSubscription {
			subscriptionNodes = append(subscriptionNodes, node)
		}
	}
	m.status.NodeCount = len(subscriptionNodes)
	if len(subscriptionNodes) > 0 {
		m.lastSubHash = m.computeNodesHash(subscriptionNodes)
		if info, err := os.Stat(nodesFilePath(m.baseCfg)); err == nil {
			m.lastNodesModTime, m.lastNodesSize = info.ModTime(), info.Size()
		}
	}
	m.statusFile = subscriptionStatusPath(m.baseCfg)
	m.loadItemStats()
	return m
}

// Start starts the worker even when periodic refresh is disabled or URLs are
// not yet configured. It is idempotent.
func (m *Manager) Start() {
	m.startOnce.Do(func() { go m.refreshLoop() })
}

// Stop cancels in-flight fetches and joins the worker before runtime shutdown.
func (m *Manager) Stop() {
	m.mu.Lock()
	m.stopped = true
	m.status.NextRefresh = time.Time{}
	m.cancel()
	m.mu.Unlock()
	m.Start()
	<-m.loopDone
	m.httpClient.CloseIdleConnections()
}

func (m *Manager) updateConfig(urls []string, enabled bool, interval time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return errors.New("subscription manager stopped")
	}
	candidate := cloneConfig(m.baseCfg)
	candidate.Subscriptions = append([]string(nil), urls...)
	// The legacy URL-list API is authoritative when used directly.
	candidate.SubscriptionItems = nil
	candidate.SubscriptionRefresh.Enabled = enabled
	if interval > 0 {
		candidate.SubscriptionRefresh.Interval = interval
	}
	if candidate.SubscriptionRefresh.Interval <= 0 {
		candidate.SubscriptionRefresh.Interval = time.Hour
	}
	if err := candidate.SaveSubscriptionSettings(); err != nil {
		return fmt.Errorf("save subscription config: %w", err)
	}
	current := m.runtimeSubscriptionConfig()
	m.pendingSettings = current != nil && !sameSubscriptionConfig(current, candidate)
	m.pendingBaseline = current
	m.baseCfg = candidate
	m.version++
	select {
	case m.updates <- struct{}{}:
	default:
	}
	return nil
}

// UpdateConfig updates only subscription-owned settings and queues a refresh.
func (m *Manager) UpdateConfig(urls []string, enabled bool, interval time.Duration) {
	if err := m.updateConfig(urls, enabled, interval); err != nil {
		m.logger.Errorf("%v", err)
		return
	}
	m.Start()
	if len(urls) > 0 {
		_, _ = m.requestRefresh()
	}
}

func (m *Manager) UpdateConfigAndRefresh(urls []string, enabled bool, interval time.Duration) error {
	return m.UpdateConfigAndRefreshContext(context.Background(), urls, enabled, interval)
}

// UpdateConfigAndRefreshContext cancels the caller's wait, not a refresh shared
// with other callers. The refresh itself is canceled by Stop.
func (m *Manager) UpdateConfigAndRefreshContext(ctx context.Context, urls []string, enabled bool, interval time.Duration) error {
	if err := m.updateConfig(urls, enabled, interval); err != nil {
		return err
	}
	m.Start()
	if len(urls) == 0 {
		return nil
	}
	return m.RefreshNowContext(ctx)
}

// UpdateSubscriptionItems replaces structured subscriptions, persists them and
// optionally queues a refresh. It shares the settings-locking protocol used by
// UpdateConfig so runtime reloads cannot overwrite a newer WebUI edit.
func (m *Manager) UpdateSubscriptionItems(items []config.SubscriptionEntry, refreshCfg config.SubscriptionRefreshConfig, refresh bool) error {
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		return errors.New("subscription manager stopped")
	}
	candidate := cloneConfig(m.baseCfg)
	candidate.SubscriptionItems = append([]config.SubscriptionEntry(nil), items...)
	candidate.SubscriptionRefresh = refreshCfg
	candidate.NormalizeSubscriptionItems()
	if err := candidate.SaveSubscriptionSettings(); err != nil {
		m.mu.Unlock()
		return fmt.Errorf("save subscription items: %w", err)
	}
	current := m.runtimeSubscriptionConfig()
	m.pendingSettings = current != nil && !sameSubscriptionConfig(current, candidate)
	m.pendingBaseline = current
	m.baseCfg = candidate
	m.version++
	urls := candidate.EnabledSubscriptionURLs()
	active := make(map[string]struct{}, len(urls))
	for _, itemURL := range urls {
		active[itemURL] = struct{}{}
	}
	for itemURL := range m.lastRefresh {
		if _, ok := active[itemURL]; !ok {
			delete(m.lastRefresh, itemURL)
			delete(m.nodeSets, itemURL)
		}
	}
	// Sync history is kept for disabled sources (so the panel can still show
	// their last result) but dropped once the source is removed entirely.
	known := make(map[string]struct{}, len(candidate.SubscriptionItems))
	for _, item := range candidate.SubscriptionItems {
		known[item.URL] = struct{}{}
	}
	if len(known) == 0 {
		for _, itemURL := range candidate.Subscriptions {
			known[itemURL] = struct{}{}
		}
	}
	pruned := false
	for itemURL := range m.itemStats {
		if _, ok := known[itemURL]; !ok {
			delete(m.itemStats, itemURL)
			delete(m.itemRefreshing, itemURL)
			pruned = true
		}
	}
	m.mu.Unlock()
	if pruned {
		m.persistItemStats()
	}
	select {
	case m.updates <- struct{}{}:
	default:
	}
	if refresh && len(urls) > 0 {
		_, err := m.requestRefreshWithURLs(urls)
		return err
	}
	if refresh {
		// Every source is disabled or removed. Without a fetch there is no
		// cycle to drop their nodes, so reconcile immediately; otherwise the
		// disabled sources would keep serving until the next manual refresh.
		return m.dropSubscriptionNodes()
	}
	return nil
}

// dropSubscriptionNodes republishes the runtime config without subscription
// nodes while preserving inline nodes and settings.
func (m *Manager) dropSubscriptionNodes() error {
	if m.boxMgr == nil {
		return nil
	}
	m.mu.RLock()
	base := cloneConfig(m.baseCfg)
	m.mu.RUnlock()
	var nodesFile string
	if runtime, ok := m.boxMgr.(transactionalRuntime); ok {
		err := runtime.ReloadWithCurrentConfig(func(current *config.Config) error {
			candidate := createConfig(current, nil)
			candidate.Subscriptions = append([]string(nil), base.Subscriptions...)
			candidate.SubscriptionItems = append([]config.SubscriptionEntry(nil), base.SubscriptionItems...)
			candidate.SubscriptionRefresh = base.SubscriptionRefresh
			*current = *candidate
			return nil
		}, func(candidate *config.Config) error {
			nodesFile = nodesFilePath(candidate)
			return m.writeNodesToFile(nodesFile, nil)
		})
		if err != nil {
			return fmt.Errorf("clear subscription nodes: %w", err)
		}
		m.recordRefresh(nodesFile, nil, nil)
		return nil
	}
	oldCfg := m.boxMgr.CurrentConfig()
	if oldCfg == nil {
		return errors.New("proxy runtime configuration is not initialized")
	}
	newCfg := createConfig(oldCfg, nil)
	newCfg.Subscriptions = append([]string(nil), base.Subscriptions...)
	newCfg.SubscriptionItems = append([]config.SubscriptionEntry(nil), base.SubscriptionItems...)
	newCfg.SubscriptionRefresh = base.SubscriptionRefresh
	portMap := oldCfg.BuildPortMap()
	if err := m.boxMgr.ReloadWithPortMap(newCfg, portMap); err != nil {
		return fmt.Errorf("clear subscription nodes: %w", err)
	}
	nodesFile = nodesFilePath(newCfg)
	if err := m.writeNodesToFile(nodesFile, nil); err != nil {
		rollbackErr := m.boxMgr.ReloadWithPortMap(oldCfg, portMap)
		if rollbackErr != nil {
			return fmt.Errorf("clear subscription cache: %w; runtime rollback failed: %v", err, rollbackErr)
		}
		return fmt.Errorf("clear subscription cache: %w; runtime rolled back", err)
	}
	m.recordRefresh(nodesFile, nil, nil)
	return nil
}

func (m *Manager) RefreshNow() error { return m.RefreshNowContext(context.Background()) }

// RefreshURL refreshes one subscription without waiting for other sources.
func (m *Manager) RefreshURL(rawURL string) error {
	return m.RefreshURLContext(context.Background(), rawURL)
}

// RefreshURLContext is the context-aware variant of RefreshURL.
func (m *Manager) RefreshURLContext(ctx context.Context, rawURL string) error {
	return m.RefreshURLsContext(ctx, []string{rawURL})
}

// RefreshURLs refreshes the given sources without waiting for the others.
func (m *Manager) RefreshURLs(urls []string) error {
	return m.RefreshURLsContext(context.Background(), urls)
}

// RefreshURLsContext fetches only the requested sources when every other
// enabled source already has a cached node set. If a cache is missing (for
// example right after a restart), it falls back to every enabled source so a
// targeted refresh cannot silently drop nodes.
func (m *Manager) RefreshURLsContext(ctx context.Context, urls []string) error {
	call, err := m.requestRefreshWithURLs(m.refreshTargetsForURLs(urls))
	if err != nil {
		return err
	}
	return m.waitForRefresh(ctx, call)
}

// refreshTargetsForURLs guards targeted refresh against missing per-source
// caches. Legacy URL lists carry no per-source attribution and always refresh
// in full.
func (m *Manager) refreshTargetsForURLs(urls []string) []string {
	targets := dedupeStrings(urls)
	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.baseCfg.SubscriptionItems) == 0 {
		return m.refreshableURLsLocked()
	}
	requested := make(map[string]struct{}, len(targets))
	for _, rawURL := range targets {
		requested[rawURL] = struct{}{}
	}
	for _, item := range m.baseCfg.SubscriptionItems {
		if !item.Enabled {
			continue
		}
		if _, ok := requested[item.URL]; ok {
			continue
		}
		if _, ok := m.nodeSets[item.URL]; !ok {
			full := m.refreshableURLsLocked()
			for _, rawURL := range targets {
				if !slices.Contains(full, rawURL) {
					full = append(full, rawURL)
				}
			}
			return full
		}
	}
	return targets
}

func (m *Manager) requestRefresh() (*refreshCall, error) {
	m.Start()
	m.syncRuntimeConfig()
	m.mu.RLock()
	urls := m.refreshableURLsLocked()
	m.mu.RUnlock()
	return m.requestRefreshWithURLs(urls)
}

func (m *Manager) refreshableURLsLocked() []string {
	if len(m.baseCfg.SubscriptionItems) > 0 {
		return m.baseCfg.EnabledSubscriptionURLs()
	}
	return append([]string(nil), m.baseCfg.Subscriptions...)
}

func (m *Manager) requestRefreshWithURLs(urls []string) (*refreshCall, error) {
	m.Start()
	m.syncRuntimeConfig()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return nil, errors.New("subscription manager stopped")
	}
	urls = dedupeStrings(urls)
	if len(urls) == 0 {
		return nil, errors.New("no subscription URLs configured")
	}
	if m.pending != nil {
		// An unstarted refresh always uses the latest settings, so rapid edits
		// collapse into one follow-up refresh rather than an unbounded queue.
		m.pending.version = m.version
		m.pending.urls = urls
		return m.pending, nil
	}
	if m.active != nil && m.active.version == m.version {
		return m.active, nil
	}
	call := &refreshCall{done: make(chan struct{}), version: m.version, urls: urls}
	m.pending = call
	m.requests <- call // One pending call; the channel is necessarily empty.
	return call, nil
}

func dedupeStrings(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}

func (m *Manager) RefreshNowContext(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	call, err := m.requestRefresh()
	if err != nil {
		return err
	}
	return m.waitForRefresh(ctx, call)
}

func (m *Manager) waitForRefresh(ctx context.Context, call *refreshCall) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.RLock()
	refresh := m.baseCfg.SubscriptionRefresh
	urls := len(call.urls)
	m.mu.RUnlock()
	timeout := refresh.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	concurrency := refresh.FetchConcurrency
	if concurrency <= 0 {
		concurrency = 16
	}
	if concurrency > 32 {
		concurrency = 32
	}
	// Fetch timeout is per URL, not for the entire batch. Account for queued
	// batches and core validation/draining rather than timing out prematurely.
	batches := (urls + concurrency - 1) / concurrency
	waitCtx, cancel := context.WithTimeout(ctx, time.Duration(batches)*timeout+refresh.HealthCheckTimeout+refresh.DrainTimeout)
	defer cancel()
	select {
	case <-call.done:
		return call.err
	case <-m.ctx.Done():
		return errors.New("subscription manager stopped")
	case <-waitCtx.Done():
		return waitCtx.Err()
	}
}

// autoRefreshEnabledLocked reports whether any source may refresh on a timer.
// The global switch remains the master gate; each item adds its own toggle.
func (m *Manager) autoRefreshEnabledLocked() bool {
	if !m.baseCfg.SubscriptionRefresh.Enabled {
		return false
	}
	if len(m.baseCfg.SubscriptionItems) == 0 {
		return len(m.baseCfg.Subscriptions) > 0
	}
	for _, item := range m.baseCfg.SubscriptionItems {
		if item.Enabled && item.AutoRefresh {
			return true
		}
	}
	return false
}

// dueSubscriptionURLsLocked selects auto-refresh items whose interval elapsed.
// The caller must hold m.mu (read or write).
func (m *Manager) dueSubscriptionURLsLocked(now time.Time) []string {
	if !m.autoRefreshEnabledLocked() {
		return nil
	}
	if len(m.baseCfg.SubscriptionItems) == 0 {
		return append([]string(nil), m.baseCfg.Subscriptions...)
	}
	var urls []string
	for _, item := range m.baseCfg.SubscriptionItems {
		if !item.Enabled || !item.AutoRefresh {
			continue
		}
		last, seen := m.lastRefresh[item.URL]
		if !seen || !now.Before(last.Add(item.Interval)) {
			urls = append(urls, item.URL)
		}
	}
	return urls
}

// nextRefreshLocked returns the earliest scheduled refresh across all items.
func (m *Manager) nextRefreshLocked() time.Time {
	if m.stopped || !m.autoRefreshEnabledLocked() {
		return time.Time{}
	}
	now := time.Now()
	if len(m.baseCfg.SubscriptionItems) == 0 {
		return now.Add(m.autoRefreshIntervalLocked())
	}
	var next time.Time
	for _, item := range m.baseCfg.SubscriptionItems {
		if !item.Enabled || !item.AutoRefresh {
			continue
		}
		last := m.lastRefresh[item.URL]
		due := last.Add(item.Interval)
		if last.IsZero() || due.Before(now) {
			due = now
		}
		if next.IsZero() || due.Before(next) {
			next = due
		}
	}
	return next
}

// autoRefreshIntervalLocked returns the shortest item interval so the single
// worker wakes often enough to honor every per-subscription schedule.
func (m *Manager) autoRefreshIntervalLocked() time.Duration {
	if len(m.baseCfg.SubscriptionItems) == 0 && m.baseCfg.SubscriptionRefresh.Interval > 0 {
		return m.baseCfg.SubscriptionRefresh.Interval
	}
	shortest := time.Duration(0)
	for _, item := range m.baseCfg.SubscriptionItems {
		if !item.Enabled || !item.AutoRefresh || item.Interval <= 0 {
			continue
		}
		if shortest <= 0 || item.Interval < shortest {
			shortest = item.Interval
		}
	}
	if shortest <= 0 {
		shortest = m.baseCfg.SubscriptionRefresh.Interval
	}
	if shortest <= 0 {
		shortest = time.Hour
	}
	return shortest
}

func (m *Manager) Status() monitor.SubscriptionStatus {
	m.syncRuntimeConfig()
	modified := m.CheckNodesModified()
	m.mu.RLock()
	defer m.mu.RUnlock()
	status := m.status
	status.NodesModified = modified
	status.Enabled = len(m.refreshableURLsLocked()) > 0
	status.AutoRefresh = m.baseCfg.SubscriptionRefresh.Enabled
	status.NextRefresh = m.nextRefreshLocked()
	status.Items = make([]monitor.SubscriptionItemStatus, 0, len(m.baseCfg.SubscriptionItems))
	for _, item := range m.baseCfg.SubscriptionItems {
		entry := monitor.SubscriptionItemStatus{
			ID: item.ID, Name: item.Name, URL: item.URL, Enabled: item.Enabled,
			AutoRefresh: item.AutoRefresh, Interval: item.Interval.String(),
		}
		entry = m.applyItemStatLocked(entry)
		if nodes, ok := m.nodeSets[item.URL]; ok {
			entry.NodeCount = len(nodes)
		}
		entry.IsRefreshing = m.itemRefreshing[item.URL]
		if last, ok := m.lastRefresh[item.URL]; ok {
			entry.LastRefresh = last
			entry.NextRefresh = last.Add(item.Interval)
		}
		status.Items = append(status.Items, entry)
	}
	if len(status.Items) == 0 {
		for _, rawURL := range m.baseCfg.Subscriptions {
			entry := m.applyItemStatLocked(monitor.SubscriptionItemStatus{URL: rawURL, Enabled: true, AutoRefresh: m.baseCfg.SubscriptionRefresh.Enabled})
			entry.IsRefreshing = m.itemRefreshing[rawURL]
			if last, ok := m.lastRefresh[rawURL]; ok {
				entry.LastRefresh = last
			}
			status.Items = append(status.Items, entry)
		}
	}
	return status
}

// applyItemStatLocked copies persisted/in-memory sync history into an entry.
// The caller must hold m.mu.
func (m *Manager) applyItemStatLocked(entry monitor.SubscriptionItemStatus) monitor.SubscriptionItemStatus {
	stat := m.itemStats[entry.URL]
	entry.LastAttempt = stat.LastAttempt
	entry.LastSuccess = stat.LastSuccess
	entry.LastError = stat.LastError
	entry.NodeCount = stat.NodeCount
	return entry
}

func (m *Manager) refreshLoop() {
	defer close(m.loopDone)
	var timer *time.Timer
	var timerCh <-chan time.Time
	resetTimer := func() {
		m.syncRuntimeConfig()
		if timer != nil {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		interval := m.autoRefreshIntervalLocked()
		if !m.stopped && m.autoRefreshEnabledLocked() {
			if timer == nil {
				timer = time.NewTimer(interval)
			} else {
				timer.Reset(interval)
			}
			timerCh = timer.C
			m.status.NextRefresh = m.nextRefreshLocked()
		} else {
			timerCh = nil
			m.status.NextRefresh = time.Time{}
		}
	}
	resetTimer()
	defer func() {
		if timer != nil {
			timer.Stop()
		}
		m.mu.Lock()
		if m.pending != nil {
			m.pending.err = errors.New("subscription manager stopped")
			close(m.pending.done)
			m.pending = nil
		}
		m.status.NextRefresh = time.Time{}
		m.mu.Unlock()
	}()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-m.updates:
			resetTimer()
		case <-timerCh:
			// A file/runtime reload can disable the timer without calling
			// UpdateConfig. Recheck authority before honoring an old timer tick.
			m.syncRuntimeConfig()
			m.mu.RLock()
			due := m.dueSubscriptionURLsLocked(time.Now())
			m.mu.RUnlock()
			if len(due) > 0 {
				_, _ = m.requestRefreshWithURLs(due)
			} else {
				resetTimer()
			}
		case call := <-m.requests:
			m.mu.Lock()
			m.pending = nil
			m.active = call
			call.version = m.version
			cfg := cloneConfig(m.baseCfg)
			m.status.IsRefreshing = true
			m.mu.Unlock()
			m.beginItemRefresh(call.urls)
			outcome, err := m.doRefresh(cfg, call.version, call.urls)
			m.finishItemRefresh(call.urls, outcome.sets, outcome.failures, err)
			m.mu.Lock()
			m.status.IsRefreshing = false
			m.status.RefreshCount++
			m.status.LastRefresh = time.Now()
			m.status.LastError = ""
			if err != nil {
				m.status.LastError = err.Error()
			}
			call.err = err
			close(call.done)
			m.active = nil
			m.mu.Unlock()
			if err != nil {
				m.logger.Errorf("subscription refresh failed: %v", err)
			}
			resetTimer()
		}
	}
}

// doRefresh validates/reloads before touching the persisted cache. A failed
// cache write rolls back the runtime as well; rollback errors are reported.
func (m *Manager) doRefresh(cfg *config.Config, version uint64, urls []string) (refreshOutcome, error) {
	m.logger.Infof("starting subscription refresh (%d sources)", len(urls))
	var startingConfig *config.Config
	if m.boxMgr != nil {
		startingConfig = m.boxMgr.CurrentConfig()
	}
	outcome, err := m.fetchSubscriptionSets(cfg, urls)
	if err != nil {
		return outcome, err
	}
	sets := outcome.sets
	m.mu.RLock()
	nodes := mergeSubscriptionNodeSets(cfg, m.nodeSets, sets, urls)
	m.mu.RUnlock()
	if len(nodes) == 0 {
		// Refreshing a disabled source on its own updates its history without
		// publishing nodes, so an empty merged set is expected in that case.
		if allRequestedDisabled(cfg, urls) {
			return outcome, nil
		}
		return outcome, errors.New("no nodes available from subscriptions")
	}
	if err := m.ctx.Err(); err != nil {
		return outcome, err
	}
	m.mu.RLock()
	stale := m.version != version
	m.mu.RUnlock()
	if stale {
		return outcome, errors.New("subscription configuration changed during refresh; newer refresh queued")
	}
	if m.boxMgr == nil {
		return outcome, errors.New("proxy runtime is not initialized")
	}

	var nodesFile string
	if runtime, ok := m.boxMgr.(transactionalRuntime); ok {
		err := runtime.ReloadWithCurrentConfig(func(current *config.Config) error {
			if err := m.ctx.Err(); err != nil {
				return err
			}
			m.mu.RLock()
			stale := m.version != version
			m.mu.RUnlock()
			if stale {
				return errors.New("subscription configuration changed during refresh; newer refresh queued")
			}
			// The WebUI publishes under the runtime lock before it updates this
			// worker's private fetch settings. Do not overwrite that newer
			// publication in the narrow interval between these two operations.
			if !sameSubscriptionConfig(current, cfg) && !sameSubscriptionConfig(current, startingConfig) {
				return errors.New("subscription configuration changed during refresh; preserving newly published settings")
			}
			candidate := createConfig(current, nodes)
			candidate.Subscriptions = append([]string(nil), cfg.Subscriptions...)
			candidate.SubscriptionItems = append([]config.SubscriptionEntry(nil), cfg.SubscriptionItems...)
			candidate.SubscriptionRefresh = cfg.SubscriptionRefresh
			*current = *candidate
			return nil
		}, func(candidate *config.Config) error {
			nodesFile = nodesFilePath(candidate)
			return m.writeNodesToFile(nodesFile, nodes)
		})
		if err != nil {
			return outcome, fmt.Errorf("refresh transaction: %w", err)
		}
		m.recordRefresh(nodesFile, nodes, sets)
		return outcome, nil
	}

	// Fetch may be slow. Read the current config only now, preserving settings
	// changes and inline-node CRUD performed while the HTTP fetch was running.
	oldCfg := m.boxMgr.CurrentConfig()
	if oldCfg == nil {
		return outcome, errors.New("proxy runtime configuration is not initialized")
	}
	if !sameSubscriptionConfig(oldCfg, cfg) && !sameSubscriptionConfig(oldCfg, startingConfig) {
		return outcome, errors.New("subscription configuration changed during refresh; preserving newly published settings")
	}
	newCfg := createConfig(oldCfg, nodes)
	newCfg.Subscriptions = append([]string(nil), cfg.Subscriptions...)
	newCfg.SubscriptionItems = append([]config.SubscriptionEntry(nil), cfg.SubscriptionItems...)
	newCfg.SubscriptionRefresh = cfg.SubscriptionRefresh
	portMap := oldCfg.BuildPortMap()
	if err := m.boxMgr.ReloadWithPortMap(newCfg, portMap); err != nil {
		return outcome, fmt.Errorf("reload: %w", err)
	}
	nodesFile = nodesFilePath(newCfg)
	if err := m.writeNodesToFile(nodesFile, nodes); err != nil {
		rollbackErr := m.boxMgr.ReloadWithPortMap(oldCfg, portMap)
		if rollbackErr != nil {
			return outcome, fmt.Errorf("persist subscription cache: %w; runtime rollback failed: %v", err, rollbackErr)
		}
		return outcome, fmt.Errorf("persist subscription cache: %w; runtime rolled back", err)
	}
	m.recordRefresh(nodesFile, nodes, sets)
	return outcome, nil
}

func sameSubscriptionConfig(a, b *config.Config) bool {
	if a == nil || b == nil || !slices.Equal(a.Subscriptions, b.Subscriptions) || a.SubscriptionRefresh != b.SubscriptionRefresh {
		return false
	}
	return slices.EqualFunc(a.SubscriptionItems, b.SubscriptionItems, func(x, y config.SubscriptionEntry) bool {
		return x.ID == y.ID && x.URL == y.URL && x.Name == y.Name && x.Enabled == y.Enabled &&
			x.AutoRefresh == y.AutoRefresh && x.Interval == y.Interval && x.Timeout == y.Timeout &&
			x.SortOrder == y.SortOrder
	})
}

// runtimeSubscriptionConfig must be called without holding runtime lifecycle
// or config locks. The lightweight optional API avoids copying large node sets
// when the dashboard polls Status.
func (m *Manager) runtimeSubscriptionConfig() *config.Config {
	if m.boxMgr == nil {
		return nil
	}
	if runtime, ok := m.boxMgr.(subscriptionConfigRuntime); ok {
		return runtime.CurrentSubscriptionConfig()
	}
	return m.boxMgr.CurrentConfig()
}

func (m *Manager) syncRuntimeConfig() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return
	}
	current := m.runtimeSubscriptionConfig()
	if current == nil {
		return
	}
	if sameSubscriptionConfig(current, m.baseCfg) {
		m.pendingSettings = false
		m.pendingBaseline = nil
		return
	}
	if m.pendingSettings && sameSubscriptionConfig(current, m.pendingBaseline) {
		return // A deliberate direct API edit is waiting to be activated.
	}
	// A different runtime/file reload supersedes stale worker settings. Never
	// persist this synchronization: the authoritative publisher owns disk.
	m.baseCfg.Subscriptions = append([]string(nil), current.Subscriptions...)
	m.baseCfg.SubscriptionItems = append([]config.SubscriptionEntry(nil), current.SubscriptionItems...)
	m.baseCfg.SubscriptionRefresh = current.SubscriptionRefresh
	m.baseCfg.NodesFile = current.NodesFile
	if current.FilePath() != "" {
		m.baseCfg.SetFilePath(current.FilePath())
	}
	m.pendingSettings = false
	m.pendingBaseline = nil
	m.version++
	if !current.SubscriptionRefresh.Enabled || len(current.Subscriptions) == 0 {
		m.status.NextRefresh = time.Time{}
	}
	select {
	case m.updates <- struct{}{}:
	default:
	}
}

func (m *Manager) recordRefresh(nodesFile string, nodes []config.NodeConfig, sets map[string][]config.NodeConfig) {
	m.mu.Lock()
	now := time.Now()
	for itemURL, itemNodes := range sets {
		m.nodeSets[itemURL] = append([]config.NodeConfig(nil), itemNodes...)
		m.lastRefresh[itemURL] = now
	}
	m.lastSubHash = m.computeNodesHash(nodes)
	if info, err := os.Stat(nodesFile); err == nil {
		m.lastNodesModTime, m.lastNodesSize = info.ModTime(), info.Size()
	}
	m.status.NodesModified = false
	m.status.NodeCount = len(nodes)
	m.mu.Unlock()
	m.logger.Infof("subscription refresh completed, %d subscription nodes active", len(nodes))
}

// beginItemRefresh marks the requested sources as in-flight so the panel can
// show a per-card spinner while the single worker fetches them.
func (m *Manager) beginItemRefresh(urls []string) {
	m.mu.Lock()
	now := time.Now()
	for _, rawURL := range urls {
		stat := m.itemStats[rawURL]
		stat.LastAttempt = now
		m.itemStats[rawURL] = stat
		m.itemRefreshing[rawURL] = true
	}
	m.mu.Unlock()
}

// finishItemRefresh settles per-source history after a cycle. A failed fetch
// keeps the previous success timestamp; a successful fetch clears the error
// and records the fetched node count (only when the cycle actually committed).
func (m *Manager) finishItemRefresh(urls []string, sets map[string][]config.NodeConfig, failures map[string]string, cycleErr error) {
	m.mu.Lock()
	now := time.Now()
	for _, rawURL := range urls {
		delete(m.itemRefreshing, rawURL)
		stat := m.itemStats[rawURL]
		if msg, failed := failures[rawURL]; failed {
			if msg == "" {
				msg = "刷新失败"
			}
			stat.LastError = msg
		} else if nodes, ok := sets[rawURL]; ok {
			stat.LastSuccess = now
			stat.LastError = ""
			if cycleErr == nil {
				stat.NodeCount = len(nodes)
			}
		} else if cycleErr != nil {
			stat.LastError = cycleErr.Error()
		}
		m.itemStats[rawURL] = stat
	}
	m.mu.Unlock()
	m.persistItemStats()
}

func subscriptionStatusPath(cfg *config.Config) string {
	if cfg == nil || cfg.FilePath() == "" {
		return ""
	}
	return filepath.Join(filepath.Dir(cfg.FilePath()), "subscription_status.json")
}

// loadItemStats restores the per-source history written by a previous process.
// A missing or corrupt sidecar is ignored so it can never block startup.
func (m *Manager) loadItemStats() {
	if m.statusFile == "" {
		return
	}
	data, err := os.ReadFile(m.statusFile)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			m.logger.Warnf("read subscription status %s: %v", m.statusFile, err)
		}
		return
	}
	var sidecar subscriptionStatusSidecar
	if err := json.Unmarshal(data, &sidecar); err != nil {
		m.logger.Warnf("decode subscription status %s: %v", m.statusFile, err)
		return
	}
	m.mu.Lock()
	for rawURL, stat := range sidecar.Items {
		if rawURL = strings.TrimSpace(rawURL); rawURL != "" {
			m.itemStats[rawURL] = stat
		}
	}
	m.mu.Unlock()
}

// persistItemStats atomically rewrites the history sidecar. It is best-effort:
// a write failure is logged but never fails a otherwise successful refresh.
func (m *Manager) persistItemStats() {
	if m.statusFile == "" {
		return
	}
	m.mu.RLock()
	items := make(map[string]subscriptionItemStat, len(m.itemStats))
	for rawURL, stat := range m.itemStats {
		items[rawURL] = stat
	}
	m.mu.RUnlock()
	data, err := json.Marshal(subscriptionStatusSidecar{Items: items})
	if err != nil {
		m.logger.Warnf("encode subscription status: %v", err)
		return
	}
	m.statusFileMu.Lock()
	defer m.statusFileMu.Unlock()
	dir := filepath.Dir(m.statusFile)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		m.logger.Warnf("create subscription status dir %s: %v", dir, err)
		return
	}
	tmp, err := os.CreateTemp(dir, ".subscription_status-*")
	if err != nil {
		m.logger.Warnf("create subscription status temp file: %v", err)
		return
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		_ = os.Remove(tmpName)
		m.logger.Warnf("write subscription status: %v", err)
		return
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		_ = os.Remove(tmpName)
		m.logger.Warnf("sync subscription status: %v", err)
		return
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		m.logger.Warnf("close subscription status: %v", err)
		return
	}
	if err := os.Chmod(tmpName, 0o600); err != nil {
		_ = os.Remove(tmpName)
		m.logger.Warnf("chmod subscription status: %v", err)
		return
	}
	if err := os.Rename(tmpName, m.statusFile); err != nil {
		_ = os.Remove(tmpName)
		m.logger.Warnf("rename subscription status: %v", err)
	}
}

func nodesFilePath(cfg *config.Config) string {
	if cfg.NodesFile != "" {
		return cfg.NodesFile
	}
	return filepath.Join(filepath.Dir(cfg.FilePath()), "nodes.txt")
}

func (m *Manager) getNodesFilePath() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return nodesFilePath(m.baseCfg)
}

func (m *Manager) writeNodesToFile(path string, nodes []config.NodeConfig) error {
	return config.WriteNodesToFile(path, nodes)
}

func (m *Manager) computeNodesHash(nodes []config.NodeConfig) string {
	uris := make([]string, 0, len(nodes))
	for _, node := range nodes {
		uris = append(uris, node.URI)
	}
	hash := sha256.Sum256([]byte(strings.Join(uris, "\n")))
	return hex.EncodeToString(hash[:])
}

// CheckNodesModified caches the comparison result, not just the stat timestamp.
// A dirty node file stays dirty across polling until it is restored or refreshed.
func (m *Manager) CheckNodesModified() bool {
	m.mu.RLock()
	lastHash, lastMod, lastSize, modified := m.lastSubHash, m.lastNodesModTime, m.lastNodesSize, m.status.NodesModified
	path := nodesFilePath(m.baseCfg)
	m.mu.RUnlock()
	if lastHash == "" {
		return modified
	}
	info, err := os.Stat(path)
	if err != nil {
		m.mu.Lock()
		m.status.NodesModified = true
		m.mu.Unlock()
		return true
	}
	if info.ModTime().Equal(lastMod) && info.Size() == lastSize {
		return modified
	}
	nodes, err := config.LoadNodesFromFile(path)
	if err != nil {
		return modified
	}
	changed := m.computeNodesHash(nodes) != lastHash
	m.mu.Lock()
	// A refresh may have established a new baseline while this file was read.
	if m.lastSubHash == lastHash {
		m.lastNodesModTime, m.lastNodesSize = info.ModTime(), info.Size()
		m.status.NodesModified = changed
	} else {
		changed = m.status.NodesModified
	}
	m.mu.Unlock()
	return changed
}

func (m *Manager) MarkNodesModified() {
	m.mu.Lock()
	m.status.NodesModified = true
	m.mu.Unlock()
}

// fetchSubscriptionSets fetches only the requested URLs and attributes the
// resulting nodes to their source. A failed or empty source aborts the whole
// cycle so the last-known-good node set is never partially replaced.
func (m *Manager) fetchSubscriptionSets(cfg *config.Config, urls []string) (refreshOutcome, error) {
	outcome := refreshOutcome{
		sets:     make(map[string][]config.NodeConfig, len(urls)),
		failures: make(map[string]string, len(urls)),
	}
	concurrency := cfg.SubscriptionRefresh.FetchConcurrency
	if concurrency <= 0 {
		concurrency = 16
	}
	if concurrency > 32 {
		concurrency = 32
	}
	if concurrency > len(urls) {
		concurrency = len(urls)
	}
	timeouts := make(map[string]time.Duration, len(cfg.SubscriptionItems))
	for _, item := range cfg.SubscriptionItems {
		timeouts[item.URL] = item.Timeout
	}

	type fetchResult struct {
		url      string
		nodes    []config.NodeConfig
		err      error
		failed   bool
		noUsable bool
	}
	jobs := make(chan string)
	results := make(chan fetchResult, len(urls))
	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for itemURL := range jobs {
				timeout := timeouts[itemURL]
				if timeout <= 0 {
					timeout = cfg.SubscriptionRefresh.Timeout
				}
				nodes, stats := config.FetchSubscriptionNodes(m.ctx, []string{itemURL}, config.SubscriptionFetchOptions{
					Timeout: timeout, Concurrency: 1, Client: m.httpClient, Loggerf: m.logger.Infof,
				})
				results <- fetchResult{url: itemURL, nodes: nodes, err: stats.LastError, failed: stats.Failed > 0, noUsable: stats.Empty > 0}
			}
		}()
	}
	go func() {
		defer close(jobs)
		for _, itemURL := range urls {
			select {
			case <-m.ctx.Done():
				return
			case jobs <- itemURL:
			}
		}
	}()
	go func() {
		wg.Wait()
		close(results)
	}()

	var failures []string
	failedCount, emptyCount := 0, 0
	for res := range results {
		if res.failed {
			failedCount++
			detail := "抓取失败"
			if res.err != nil {
				detail = res.err.Error()
			}
			outcome.failures[res.url] = detail
			failures = append(failures, config.RedactURL(res.url)+": "+detail)
			continue
		}
		if res.noUsable {
			emptyCount++
			outcome.failures[res.url] = "未返回可用节点"
			continue
		}
		outcome.sets[res.url] = res.nodes
	}
	if failedCount > 0 || emptyCount > 0 {
		return outcome, fmt.Errorf("subscription refresh incomplete (%d/%d URLs failed, %d returned no usable nodes); keeping current nodes: %s",
			failedCount, len(urls), emptyCount, strings.Join(failures, "; "))
	}
	return outcome, nil
}

// allRequestedDisabled reports whether every requested URL belongs to a
// configured, explicitly disabled source.
func allRequestedDisabled(cfg *config.Config, urls []string) bool {
	if len(urls) == 0 || len(cfg.SubscriptionItems) == 0 {
		return false
	}
	disabled := make(map[string]bool, len(cfg.SubscriptionItems))
	for _, item := range cfg.SubscriptionItems {
		disabled[item.URL] = !item.Enabled
	}
	for _, rawURL := range urls {
		isDisabled, ok := disabled[rawURL]
		if !ok || !isDisabled {
			return false
		}
	}
	return true
}

// mergeSubscriptionNodeSets combines freshly fetched sources with cached sets
// for sources that were not due in this cycle.
func mergeSubscriptionNodeSets(cfg *config.Config, cached, fresh map[string][]config.NodeConfig, requested []string) []config.NodeConfig {
	requestedSet := make(map[string]struct{}, len(requested))
	for _, itemURL := range requested {
		requestedSet[itemURL] = struct{}{}
	}
	seen := make(map[string]struct{})
	merged := make([]config.NodeConfig, 0)
	appendNodes := func(nodes []config.NodeConfig) {
		for _, node := range nodes {
			node.URI = strings.TrimSpace(node.URI)
			if node.URI == "" {
				continue
			}
			if _, exists := seen[node.URI]; exists {
				continue
			}
			seen[node.URI] = struct{}{}
			merged = append(merged, node)
		}
	}
	if len(cfg.SubscriptionItems) == 0 {
		for _, itemURL := range requested {
			appendNodes(fresh[itemURL])
		}
		return merged
	}
	for _, item := range cfg.SubscriptionItems {
		if !item.Enabled {
			continue
		}
		if nodes, ok := fresh[item.URL]; ok {
			appendNodes(nodes)
			continue
		}
		if _, wasRequested := requestedSet[item.URL]; !wasRequested {
			appendNodes(cached[item.URL])
		}
	}
	return merged
}

// createNewConfig is also used by focused node-source tests.
func (m *Manager) createNewConfig(nodes []config.NodeConfig) *config.Config {
	m.mu.RLock()
	base := cloneConfig(m.baseCfg)
	m.mu.RUnlock()
	return createConfig(base, nodes)
}

func createConfig(base *config.Config, nodes []config.NodeConfig) *config.Config {
	newCfg := cloneConfig(base)
	newCfg.Nodes = nil
	for _, node := range base.Nodes {
		if node.Source == config.NodeSourceInline {
			newCfg.Nodes = append(newCfg.Nodes, node)
		}
	}
	for _, node := range nodes {
		node.Source = config.NodeSourceSubscription
		newCfg.Nodes = append(newCfg.Nodes, node)
	}
	for i := range newCfg.Nodes {
		node := &newCfg.Nodes[i]
		node.Name, node.URI = strings.TrimSpace(node.Name), strings.TrimSpace(node.URI)
		if node.Name == "" {
			node.Name = config.ExtractNodeName(node.URI)
		}
		if node.Name == "" {
			node.Name = fmt.Sprintf("node-%d", i)
		}
	}
	return newCfg
}

type defaultLogger struct{}

func (defaultLogger) Infof(format string, args ...any) { log.Printf("[subscription] "+format, args...) }
func (defaultLogger) Warnf(format string, args ...any) {
	log.Printf("[subscription] WARN: "+format, args...)
}
func (defaultLogger) Errorf(format string, args ...any) {
	log.Printf("[subscription] ERROR: "+format, args...)
}
