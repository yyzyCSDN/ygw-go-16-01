package relaydock_test

import (
	"context"
	"testing"
	"time"
	"example.com/relaydock/internal/batch"
	"example.com/relaydock/internal/core"
	"example.com/relaydock/internal/expiry"
	"example.com/relaydock/internal/journal"
	"example.com/relaydock/internal/queue"
	"example.com/relaydock/internal/retention"
	"example.com/relaydock/internal/route"
	"example.com/relaydock/internal/store"
	"example.com/relaydock/internal/relaydock"
)

func newSvc16(t *testing.T, windowCapacity int, interval time.Duration) (*relaydock.Service, time.Time) {
	t.Helper()
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	db := store.NewMemory()
	log := &journal.Memory{}
	scheduler := queue.New(64)
	registry := route.NewRegistry()
	_ = registry.Register(route.EndpointSpec{ID: "endpoint-a", URL: "https://sink-a", Tenant: "acme", Priority: 1, HealthScore: 5, Enabled: true, Registered: now})
	window := batch.NewWindow(windowCapacity, interval)
	svc := relaydock.NewService(db, log, scheduler, registry, window, nil, expiry.DefaultPolicy(), retention.DefaultPolicy(), func() time.Time { return now })
	return svc, now
}

func event16(id, key string, now time.Time) core.Event {
	return core.Event{ID: id, Tenant: "acme", Endpoint: "endpoint-a", IdempotencyKey: key, Payload: []byte(id), Priority: 1, CreatedAt: now}
}

func TestSubmitBatchCancelledNoAdmission(t *testing.T) {
	svc, now := newSvc16(t, 16, time.Nanosecond)
	if _, err := svc.Submit(context.Background(), event16("evt-5", "key-5", now)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	t.Run("cancelled-batch-returns-error", func(t *testing.T) {
		if _, err := svc.SubmitBatch(ctx, []core.Event{event16("evt-6", "key-6", now), event16("evt-7", "key-7", now)}); err == nil {
			t.Fatal("cancelled batch must fail")
		}
	})
	t.Run("cancelled-batch-admits-nothing", func(t *testing.T) {
		if count := svc.Store.Count(); count != 1 {
			t.Fatalf("store count = %d, want 1", count)
		}
	})
}
