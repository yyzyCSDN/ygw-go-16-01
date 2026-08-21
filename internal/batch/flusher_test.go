package batch

import (
	"testing"
	"time"

	"example.com/relaydock/internal/core"
)

func addEvent(t *testing.T, w *Window, id, endpoint string, at time.Time) {
	t.Helper()
	if err := w.Add(Item{
		ID:      id,
		Event:   core.Event{ID: id, Endpoint: endpoint, CreatedAt: at},
		AddedAt: at,
	}); err != nil {
		t.Fatalf("Add(%s): %v", id, err)
	}
}

// TestFlushForHoldsBacklogBeforeWindowElapses is the regression test for the
// time-window bug: a manual immediate dispatch for a single endpoint must not
// release the backlog while the batch window has not yet elapsed, otherwise the
// interval becomes meaningless. Once the window matures, the endpoint's items
// should drain in one shot while other endpoints stay untouched.
func TestFlushForHoldsBacklogBeforeWindowElapses(t *testing.T) {
	// NewWindow stamps windowAt from the real clock, so anchor the test times
	// to the real now (captured immediately before construction) and use a
	// wide interval so a few ms of construction skew never crosses a boundary.
	base := time.Now().UTC()
	window := NewWindow(32, time.Minute)
	flusher := NewFlusher(window)

	addEvent(t, window, "delivery-a-1", "endpoint-a", base)
	addEvent(t, window, "delivery-a-2", "endpoint-a", base)
	addEvent(t, window, "delivery-b-1", "endpoint-b", base)

	// Window has not elapsed: an immediate dispatch must drain nothing and
	// must leave the backlog (and the flush history) untouched.
	if got, err := flusher.FlushFor("endpoint-a", base.Add(30*time.Second)); err != nil || got != nil {
		t.Fatalf("FlushFor before window elapsed: got items=%v err=%v, want nil/nil", got, err)
	}
	if count := window.Len(); count != 3 {
		t.Fatalf("window drained early: Len=%d, want 3", count)
	}
	if flushed := flusher.FlushedCount(); flushed != 0 {
		t.Fatalf("flusher recorded a batch early: FlushedCount=%d, want 0", flushed)
	}
	if groups := window.GroupByEndpoint(); len(groups["endpoint-a"]) != 2 || len(groups["endpoint-b"]) != 1 {
		t.Fatalf("backlog mutated before window elapsed: %+v", groups)
	}

	// Advance past the interval: the window is now ready and the explicit
	// per-endpoint dispatch should release only endpoint-a's two items.
	due := base.Add(90 * time.Second)
	got, err := flusher.FlushFor("endpoint-a", due)
	if err != nil {
		t.Fatalf("FlushFor after window elapsed: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("drained items = %d, want 2", len(got))
	}
	// endpoint-b must be untouched by the targeted flush.
	if groups := window.GroupByEndpoint(); len(groups["endpoint-b"]) != 1 {
		t.Fatalf("targeted flush leaked across endpoints: %+v", groups)
	}
	if flushed := flusher.FlushedCount(); flushed != 1 {
		t.Fatalf("flusher did not record the batch: FlushedCount=%d, want 1", flushed)
	}
}
