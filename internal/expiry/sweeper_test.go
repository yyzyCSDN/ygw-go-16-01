package expiry

import (
	"testing"
	"time"

	"example.com/relaydock/internal/core"
)

func TestSweeperHistoryIsIndependentSnapshot(t *testing.T) {
	policy := Policy{TTL: time.Hour}
	scanner := NewScanner(policy)
	sweeper := NewSweeper(scanner, time.Minute)

	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	stale := now.Add(-2 * time.Hour)

	// First sweep expires evt-1.
	firstEvents := []core.Event{{ID: "evt-1", CreatedAt: stale}}
	firstExpired := sweeper.Run(firstEvents, now, 1000)
	if len(firstExpired) != 1 || firstExpired[0] != "evt-1" {
		t.Fatalf("first run expired = %v", firstExpired)
	}

	history := sweeper.History()
	if len(history) != 1 {
		t.Fatalf("history length = %d, want 1", len(history))
	}
	want := Sweep{At: now, Expired: []string{"evt-1"}, Remaining: 0}
	if !sweepEqual(history[0], want) {
		t.Fatalf("history[0] = %+v, want %+v", history[0], want)
	}

	// Capture the snapshot values before a second sweep mutates internal state.
	snapshotAt := history[0].At
	snapshotExpiredLen := len(history[0].Expired)
	snapshotExpired0 := ""
	if snapshotExpiredLen > 0 {
		snapshotExpired0 = history[0].Expired[0]
	}
	snapshotRemaining := history[0].Remaining

	// Second sweep, later in time, expires a different event.
	now2 := now.Add(time.Minute)
	secondEvents := []core.Event{{ID: "evt-2", CreatedAt: stale}}
	if expired := sweeper.Run(secondEvents, now2, 1000); len(expired) != 1 || expired[0] != "evt-2" {
		t.Fatalf("second run expired = %v", expired)
	}

	// The previously returned snapshot must be unchanged: its first entry is
	// still the first sweep, not the new one, and its Expired slice is intact.
	if history[0].At != snapshotAt {
		t.Fatalf("history[0].At mutated after second run: got %v, want %v", history[0].At, snapshotAt)
	}
	if len(history[0].Expired) != snapshotExpiredLen {
		t.Fatalf("history[0].Expired length mutated after second run: got %d, want %d", len(history[0].Expired), snapshotExpiredLen)
	}
	if snapshotExpiredLen > 0 && history[0].Expired[0] != snapshotExpired0 {
		t.Fatalf("history[0].Expired[0] mutated after second run: got %q, want %q", history[0].Expired[0], snapshotExpired0)
	}
	if history[0].Remaining != snapshotRemaining {
		t.Fatalf("history[0].Remaining mutated after second run: got %d, want %d", history[0].Remaining, snapshotRemaining)
	}

	// The live history now reflects the latest sweep only.
	live := sweeper.History()
	if len(live) != 1 {
		t.Fatalf("live history length = %d, want 1", len(live))
	}
	wantLive := Sweep{At: now2, Expired: []string{"evt-2"}, Remaining: 0}
	if !sweepEqual(live[0], wantLive) {
		t.Fatalf("live history[0] = %+v, want %+v", live[0], wantLive)
	}

	// Mutating a returned snapshot's Expired slice must not bleed into the
	// internal record or any later returned history.
	history[0].Expired[0] = "tampered"
	live2 := sweeper.History()
	if live2[0].Expired[0] == "tampered" {
		t.Fatal("returned snapshot's Expired slice aliases internal buffer")
	}
}

func sweepEqual(a, b Sweep) bool {
	if a.At != b.At || a.Remaining != b.Remaining || len(a.Expired) != len(b.Expired) {
		return false
	}
	for i := range a.Expired {
		if a.Expired[i] != b.Expired[i] {
			return false
		}
	}
	return true
}
