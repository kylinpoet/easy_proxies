package pool

import (
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"easy_proxies/internal/monitor"
)

// sharedMemberState holds failure/blacklist state shared across all pool instances.
// This enables hybrid mode where pool and multi-port modes share the same node state.
type sharedMemberState struct {
	mu               sync.Mutex
	failures         int
	blacklisted      bool
	blacklistedUntil time.Time
	// banIsCooldown is true when the ban currently described by blacklisted /
	// blacklistedUntil is a transient or rate-limit cooldown rather than a
	// threshold blacklist. Cooldowns must survive the automatic release paths
	// (see releaseIfPermanent); permanent bans keep their auto-clear behaviour.
	banIsCooldown bool
	// Operator bans outlive probes and the all-banned recovery path.
	manualUntil time.Time
	// permanent marks an operator ban with no expiry. Only an explicit release
	// clears it: time, probes and the all-banned recovery path must not.
	permanent bool
	entry     atomic.Pointer[monitor.EntryHandle]
	active    atomic.Int32
}

// failureKind classifies a dial failure so the caller can pick the right
// recovery policy: a quota reset (429) usually needs far longer than a network
// blip, and neither should count toward the permanent-blacklist threshold.
type failureKind int

const (
	faultPermanent failureKind = iota
	faultTransient
	faultRateLimit
)

// defaultTransientCooldown is the fallback cooldown when the policy leaves it
// unset, preserving the historical hardcoded behaviour.
const defaultTransientCooldown = 60 * time.Second

// Status codes must be matched with word-ish boundaries rather than a bare
// substring: an address like "203.0.113.5:44290" contains "429", and treating
// that as a rate limit both applied the wrong (long) cooldown and permanently
// exempted the node from the failure threshold, since cooldowns never
// accumulate. Ports and dotted quads are excluded via the leading ":." class.
var (
	rateLimitCodeRe      = regexp.MustCompile(`(^|[^0-9:.])429([^0-9]|$)`)
	serviceUnavailCodeRe = regexp.MustCompile(`(^|[^0-9:.])503([^0-9]|$)`)
)

// classifyFailure buckets err into one of the three failure kinds.
//
// Rate-limit markers are checked first: a 429 response body frequently also
// mentions "timeout" or "try again", and the longer rate-limit cooldown must
// win in that case. Everything unrecognised is treated as permanent, so real
// faults (handshake/cert/protocol failures, 404, …) still accumulate toward
// the blacklist threshold.
func classifyFailure(err error) failureKind {
	if err == nil {
		return faultPermanent
	}
	msg := strings.ToLower(err.Error())
	switch {
	case rateLimitCodeRe.MatchString(msg),
		strings.Contains(msg, "too many requests"),
		strings.Contains(msg, "rate limit"),
		strings.Contains(msg, "ratelimit"),
		strings.Contains(msg, "rate-limit"):
		return faultRateLimit
	case strings.Contains(msg, "timeout"),
		strings.Contains(msg, "deadline exceeded"),
		strings.Contains(msg, "connection reset"),
		strings.Contains(msg, "reset by peer"),
		strings.Contains(msg, "temporarily"),
		strings.Contains(msg, "try again"),
		strings.Contains(msg, "service unavailable"),
		serviceUnavailCodeRe.MatchString(msg):
		return faultTransient
	}
	return faultPermanent
}

// failurePolicy bundles the tunables recordFailure needs. The zero value is
// usable and behaves like the original hardcoded 60s cooldown.
type failurePolicy struct {
	Threshold         int
	BlacklistDuration time.Duration
	TransientCooldown time.Duration
	RateLimitCooldown time.Duration
}

// cooldownFor resolves the pause to apply for kind, filling in defaults
// defensively so an unset policy still behaves sanely. Permanent faults have
// no cooldown of their own — they go through the threshold/blacklist path.
func (p failurePolicy) cooldownFor(kind failureKind) time.Duration {
	transient := p.TransientCooldown
	if transient <= 0 {
		transient = defaultTransientCooldown
	}
	if kind == faultRateLimit {
		if p.RateLimitCooldown > 0 {
			return p.RateLimitCooldown
		}
		return transient
	}
	return transient
}

var sharedStateStore sync.Map // map[tag]*sharedMemberState

// acquireSharedState returns the shared state for a tag, creating if needed.
func acquireSharedState(tag string) *sharedMemberState {
	if v, ok := sharedStateStore.Load(tag); ok {
		return v.(*sharedMemberState)
	}
	state := &sharedMemberState{}
	actual, _ := sharedStateStore.LoadOrStore(tag, state)
	return actual.(*sharedMemberState)
}

// lookupSharedState returns the shared state if it exists.
func lookupSharedState(tag string) (*sharedMemberState, bool) {
	v, ok := sharedStateStore.Load(tag)
	if !ok {
		return nil, false
	}
	return v.(*sharedMemberState), true
}

// ResetSharedStateStore clears all shared state (used during config reload).
func ResetSharedStateStore() {
	sharedStateStore.Range(func(key, _ any) bool {
		sharedStateStore.Delete(key)
		return true
	})
	ResetDialerRegistry()
}

func (s *sharedMemberState) attachEntry(entry *monitor.EntryHandle) {
	if entry == nil {
		return
	}
	s.entry.Store(entry)
}

func (s *sharedMemberState) entryHandle() *monitor.EntryHandle {
	return s.entry.Load()
}

// recordFailure records a failure and decides whether to blacklist the node.
//
// Rate-limit (429) and other transient errors (timeouts, connection resets, 503)
// do NOT count toward the permanent threshold; instead they impose a cooldown —
// sized per kind by policy — so the node is briefly skipped and then retried
// automatically. Permanent errors (handshake/cert/protocol failures, 404, etc.)
// accumulate toward the threshold and trigger the full blacklist duration once
// it is reached.
//
// Returns: (current permanent-failure count, blacklisted, effective until, kind).
func (s *sharedMemberState) recordFailure(cause error, policy failurePolicy) (int, bool, time.Time, failureKind) {
	kind := classifyFailure(cause)

	s.mu.Lock()
	var count int
	triggered := false
	var until time.Time
	if kind == faultPermanent {
		s.failures++
		count = s.failures
		if s.failures >= policy.Threshold {
			triggered = true
			until = time.Now().Add(policy.BlacklistDuration)
			s.failures = 0
		}
	} else {
		// Cooldown only; do not accumulate toward the long blacklist.
		count = s.failures
		until = time.Now().Add(policy.cooldownFor(kind))
	}
	if s.permanent {
		// A manual permanent ban must never be shortened or downgraded to a
		// cooldown by a later dial failure.
		until = time.Time{}
	} else if !until.IsZero() {
		// Never let a short cooldown cut an already-running longer ban short:
		// a 60s transient blip must not release a node mid-way through a 24h
		// blacklist. Keep whichever expiry is later.
		cooldown := kind != faultPermanent
		if s.blacklisted && s.blacklistedUntil.After(until) {
			until = s.blacklistedUntil
			cooldown = s.banIsCooldown // the surviving ban keeps its own nature
		}
		s.blacklisted = true
		s.blacklistedUntil = until
		s.banIsCooldown = cooldown
	}
	s.mu.Unlock()

	if entry := s.entry.Load(); entry != nil {
		entry.RecordFailure(cause)
		if !until.IsZero() {
			entry.Blacklist(until)
		}
	}
	return count, triggered, until, kind
}

// blacklistNow bans the node immediately instead of waiting for the failure
// threshold. Callers use it for failures that prove the node cannot serve
// traffic at all right now — a named session's pinned dial failing on a real
// transport fault. An already-running longer ban is preserved, and the node
// keeps its usual auto-clear/release paths.
func (s *sharedMemberState) blacklistNow(cause error, policy failurePolicy) time.Time {
	until := time.Now().Add(policy.BlacklistDuration)

	s.mu.Lock()
	permanent := s.permanent
	if !permanent {
		if s.blacklisted && s.blacklistedUntil.After(until) {
			until = s.blacklistedUntil
		}
		s.blacklisted = true
		s.blacklistedUntil = until
		s.banIsCooldown = false
		s.failures = 0
	} else {
		until = time.Time{}
	}
	s.mu.Unlock()

	if entry := s.entry.Load(); entry != nil {
		if cause != nil {
			entry.RecordFailure(cause)
		}
		if !permanent {
			entry.Blacklist(until)
		}
	}
	return until
}

func (s *sharedMemberState) recordSuccess() {
	s.mu.Lock()
	s.failures = 0
	s.mu.Unlock()

	if entry := s.entry.Load(); entry != nil {
		entry.RecordSuccess()
	}
}

// isBlacklisted checks if the node is currently blacklisted, auto-clearing if expired.
func (s *sharedMemberState) isBlacklisted(now time.Time) bool {
	s.mu.Lock()
	expired := s.blacklisted && !s.permanent && !now.Before(s.blacklistedUntil)
	if expired {
		s.blacklisted = false
		s.blacklistedUntil = time.Time{}
		s.banIsCooldown = false
		s.manualUntil = time.Time{}
	}
	blacklisted := s.blacklisted
	s.mu.Unlock()

	if expired {
		if entry := s.entry.Load(); entry != nil {
			entry.ClearBlacklist()
		}
	}
	return blacklisted
}

// blacklistRemaining returns the remaining blacklist duration.
// Returns 0 if not blacklisted.
func (s *sharedMemberState) blacklistRemaining(now time.Time) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.blacklisted {
		return 0
	}
	if s.permanent {
		return -1 // no expiry; callers should treat this as an infinite ban
	}

	remaining := s.blacklistedUntil.Sub(now)
	if remaining < 0 {
		return 0
	}
	return remaining
}

func (s *sharedMemberState) isPermanent() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.blacklisted && s.permanent
}

// forceRelease unconditionally clears all failure and ban state, cooldowns
// included. This is the manual path (WebUI / API release): an operator asking
// for a node back always gets it back.
func (s *sharedMemberState) forceRelease() {
	s.mu.Lock()
	s.failures = 0
	s.blacklisted = false
	s.blacklistedUntil = time.Time{}
	s.banIsCooldown = false
	s.manualUntil = time.Time{}
	s.permanent = false
	s.mu.Unlock()

	if entry := s.entry.Load(); entry != nil {
		entry.ClearBlacklist()
	}
}

// releaseIfPermanent clears the ban unless a cooldown is still running.
// Transient / rate-limit cooldowns must outlive the automatic release paths
// (a successful probe against a different host says nothing about an exhausted
// quota), while permanent bans keep their original auto-clear behaviour.
// Returns true when state was cleared.
func (s *sharedMemberState) releaseIfPermanent(now time.Time) bool {
	s.mu.Lock()
	if s.permanent {
		s.mu.Unlock()
		return false
	}
	if now.Before(s.manualUntil) || (s.blacklisted && s.banIsCooldown && now.Before(s.blacklistedUntil)) {
		s.mu.Unlock()
		return false
	}
	s.failures = 0
	s.blacklisted = false
	s.blacklistedUntil = time.Time{}
	s.banIsCooldown = false
	s.manualUntil = time.Time{}
	s.permanent = false
	s.mu.Unlock()

	if entry := s.entry.Load(); entry != nil {
		entry.ClearBlacklist()
	}
	return true
}

func (s *sharedMemberState) incActive() {
	s.active.Add(1)
	if entry := s.entry.Load(); entry != nil {
		entry.IncActive()
	}
}

func (s *sharedMemberState) decActive() {
	s.active.Add(-1)
	if entry := s.entry.Load(); entry != nil {
		entry.DecActive()
	}
}

func (s *sharedMemberState) activeCount() int32 {
	return s.active.Load()
}

// releaseSharedMember clears blacklist state for a tag (called from release functions).
func releaseSharedMember(tag string) {
	if state, ok := lookupSharedState(tag); ok {
		state.forceRelease()
	}
}

// blacklistSharedMember manually blacklists a node in pool shared state.
// permanent bans have no expiry and are only cleared by an explicit release.
func blacklistSharedMember(tag string, duration time.Duration, permanent bool) {
	if state, ok := lookupSharedState(tag); ok {
		until := time.Now().Add(duration)
		state.mu.Lock()
		state.blacklisted = true
		state.blacklistedUntil = until
		state.banIsCooldown = false // an operator-issued ban is not a cooldown
		state.manualUntil = until
		state.permanent = permanent
		if permanent {
			state.blacklistedUntil = time.Time{}
			state.manualUntil = time.Time{}
		}
		state.failures = 0
		state.mu.Unlock()
	}
}
