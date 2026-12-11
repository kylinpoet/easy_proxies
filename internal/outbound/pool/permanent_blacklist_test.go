package pool

import (
	"errors"
	"testing"
	"time"
)

func TestPermanentManualBlacklistNeverExpires(t *testing.T) {
	tag := "fixture-permanent-ban"
	state := acquireSharedState(tag)
	defer sharedStateStore.Delete(tag)

	blacklistSharedMember(tag, time.Hour, true)
	if !state.isPermanent() {
		t.Fatal("operator ban was not marked permanent")
	}
	future := time.Now().Add(365 * 24 * time.Hour)
	if !state.isBlacklisted(future) {
		t.Fatal("permanent ban expired")
	}
	if state.releaseIfPermanent(future) {
		t.Fatal("probe/release path cleared a permanent ban")
	}
	if remaining := state.blacklistRemaining(future); remaining != -1 {
		t.Fatalf("permanent ban remaining=%v want -1", remaining)
	}
}

func TestPermanentManualBlacklistSurvivesFailuresAndRecovery(t *testing.T) {
	tag := "fixture-permanent-ban-failures"
	state := acquireSharedState(tag)
	defer sharedStateStore.Delete(tag)

	blacklistSharedMember(tag, time.Hour, true)
	state.recordFailure(errors.New("handshake failure"), failurePolicy{Threshold: 1, BlacklistDuration: 2 * time.Hour})
	if !state.isPermanent() || !state.isBlacklisted(time.Now()) {
		t.Fatal("a dial failure downgraded the permanent ban")
	}
	state.mu.Lock()
	until := state.blacklistedUntil
	state.mu.Unlock()
	if !until.IsZero() {
		t.Fatalf("permanent ban gained an expiry: %v", until)
	}
	if got := state.blacklistNow(errors.New("dial failed"), failurePolicy{BlacklistDuration: time.Hour}); !got.IsZero() {
		t.Fatalf("immediate blacklist returned finite expiry %v", got)
	}
	if !state.isPermanent() {
		t.Fatal("immediate blacklist cleared the permanent flag")
	}

	p := newTestPool(state)
	if p.releaseIfAllBlacklistedLocked(time.Now().Add(24 * time.Hour)) {
		t.Fatal("all-black recovery released a permanent ban")
	}
	state.forceRelease()
	if state.isBlacklisted(time.Now()) || state.isPermanent() {
		t.Fatal("explicit release did not clear the permanent ban")
	}
}
