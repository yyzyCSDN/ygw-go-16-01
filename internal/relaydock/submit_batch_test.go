package relaydock

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"example.com/relaydock/internal/core"
)

// cancelAfterNErr is a context whose Err() reports cancellation only after it
// has been consulted n times. It deterministically simulates a caller that
// cancels a batch partway through, without relying on timers or goroutines.
type cancelAfterNErr struct {
	parent    context.Context
	n         int
	calls     int
	cancelled bool
	done      chan struct{}
}

func (c *cancelAfterNErr) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *cancelAfterNErr) Done() <-chan struct{}        { return c.done }
func (c *cancelAfterNErr) Value(key any) any            { return c.parent.Value(key) }
func (c *cancelAfterNErr) Err() error {
	c.calls++
	if c.calls <= c.n {
		return nil
	}
	if !c.cancelled {
		c.cancelled = true
		close(c.done)
	}
	return context.Canceled
}

func makeBatchEvents(n int, now time.Time) []core.Event {
	events := make([]core.Event, n)
	for i := 0; i < n; i++ {
		events[i] = core.Event{
			ID:             fmt.Sprintf("evt-%d", i),
			Tenant:         "acme",
			Endpoint:       "endpoint-a",
			IdempotencyKey: fmt.Sprintf("key-%d", i),
			Payload:        []byte("payload"),
			CreatedAt:      now,
		}
	}
	return events
}

// TestSubmitBatchPreCancelledContext asserts that an already-cancelled context
// stops the batch before the first round: no events are admitted and the
// context error is returned.
func TestSubmitBatchPreCancelledContext(t *testing.T) {
	svc, now := newFixture(t)
	events := makeBatchEvents(3, now)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	created, err := svc.SubmitBatch(ctx, events)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if len(created) != 0 {
		t.Fatalf("created = %d, want 0 (batch must admit nothing after cancel)", len(created))
	}
	if count := svc.StoreCount(); count != 0 {
		t.Fatalf("store count = %d, want 0 (no events admitted)", count)
	}
	if count := svc.JournalCount(); count != 0 {
		t.Fatalf("journal count = %d, want 0", count)
	}
	if items := svc.WindowSnapshot(); len(items) != 0 {
		t.Fatalf("window items = %d, want 0", len(items))
	}
}

// TestSubmitBatchCancelMidBatchReturnsPartial asserts that a cancellation
// arriving partway through the batch stops further admission immediately: the
// deliveries already created are returned alongside the context error, and no
// remaining events are admitted.
func TestSubmitBatchCancelMidBatchReturnsPartial(t *testing.T) {
	svc, now := newFixture(t)
	events := makeBatchEvents(5, now)

	// Cancel after a few Err() consultations so at least one event is admitted
	// but the batch cannot run to completion.
	ctx := &cancelAfterNErr{parent: context.Background(), n: 4, done: make(chan struct{})}

	created, err := svc.SubmitBatch(ctx, events)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if len(created) == 0 || len(created) >= len(events) {
		t.Fatalf("created = %d, want a partial result in (0, %d)", len(created), len(events))
	}
	if count := svc.StoreCount(); count != len(created) {
		t.Fatalf("store count = %d, want %d (no events admitted beyond the partial set)", count, len(created))
	}
	if items := svc.WindowSnapshot(); len(items) != len(created) {
		t.Fatalf("window items = %d, want %d", len(items), len(created))
	}
}
