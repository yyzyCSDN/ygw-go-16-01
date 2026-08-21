package batch

import (
	"testing"
	"time"

	"example.com/relaydock/internal/core"
)

// TestFlusherDrainsMultipleEvents is a regression test for a deadlock that
// occurred when flushing a window holding more than one event. Flush acquired
// the flusher mutex for the whole drain but, from the second item onward,
// routed removal through a helper that re-locked the same non-reentrant mutex,
// deadlocking forever. The window must drain any number of items in a single
// lock acquisition.
func TestFlusherDrainsMultipleEvents(t *testing.T) {
	const eventCount = 5
	// A large interval relative to the construction instant guarantees the
	// window reports ready once we advance the clock well past windowAt.
	window := NewWindow(eventCount, time.Minute)
	flusher := NewFlusher(window)

	base := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	for i := 0; i < eventCount; i++ {
		item := Item{
			ID:      string(rune('a' + i)),
			Event:   core.Event{ID: string(rune('a' + i)), Tenant: "acme", Endpoint: "endpoint-a", IdempotencyKey: string(rune('a' + i)), Payload: []byte{byte(i)}},
			AddedAt: base.Add(time.Duration(i) * time.Second),
		}
		if err := window.Add(item); err != nil {
			t.Fatalf("add item %d: %v", i, err)
		}
	}

	// Advance the clock far beyond the interval so the window is ready.
	now := base.Add(time.Hour)

	type result struct {
		items []Item
		err   error
	}
	done := make(chan result, 1)
	go func() {
		items, err := flusher.Flush(now)
		done <- result{items: items, err: err}
	}()

	select {
	case res := <-done:
		if res.err != nil {
			t.Fatalf("flush returned error: %v", res.err)
		}
		if len(res.items) != eventCount {
			t.Fatalf("flushed items = %d, want %d", len(res.items), eventCount)
		}
		if got := window.Len(); got != 0 {
			t.Fatalf("window not empty after flush: %d items remain", got)
		}
		// Items must come out in AddedAt order.
		for i, item := range res.items {
			want := string(rune('a' + i))
			if item.ID != want {
				t.Fatalf("item %d = %s, want %s", i, item.ID, want)
			}
		}
		// One flush record should capture every drained id.
		history := flusher.History()
		if len(history) != 1 {
			t.Fatalf("history entries = %d, want 1", len(history))
		}
		if history[0].Count != eventCount || len(history[0].IDs) != eventCount {
			t.Fatalf("flush record = %+v, want count %d", history[0], eventCount)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("flush deadlocked: Flush did not return for a multi-event window")
	}
}

// TestFlusherDrainsSingleEvent keeps coverage of the previously-working path so
// the fix does not quietly regress the single-event case it once relied on.
func TestFlusherDrainsSingleEvent(t *testing.T) {
	window := NewWindow(4, time.Minute)
	flusher := NewFlusher(window)

	base := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	if err := window.Add(Item{
		ID:      "only",
		Event:   core.Event{ID: "only", Tenant: "acme", Endpoint: "endpoint-a", IdempotencyKey: "only", Payload: []byte{0}},
		AddedAt: base,
	}); err != nil {
		t.Fatalf("add: %v", err)
	}

	now := base.Add(time.Hour)
	items, err := flusher.Flush(now)
	if err != nil {
		t.Fatalf("flush returned error: %v", err)
	}
	if len(items) != 1 || items[0].ID != "only" {
		t.Fatalf("flushed = %+v, want single item \"only\"", items)
	}
	if got := window.Len(); got != 0 {
		t.Fatalf("window not empty after flush: %d items remain", got)
	}
}
