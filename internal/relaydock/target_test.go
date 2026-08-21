package relaydock_test

import (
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

func TestSweeperHistoryNoAlias(t *testing.T) {
	svc, now := newSvc16(t, 16, time.Nanosecond)
	old := now.Add(-48 * time.Hour)
	_, _ = svc.Store.Reserve(event16("evt-a", "key-a", old), "delivery-a", now)
	svc.Expiry.Unprotect("evt-a")
	svc.Supervisor.Sweeper.Run(svc.Store.Events(), now, 10)
	first := svc.Supervisor.Sweeper.History()
	if len(first) == 0 {
		t.Fatal("first sweep missing")
	}
	svc.Supervisor.Sweeper.Run(svc.Store.Events(), now.Add(time.Hour), 10)
	t.Run("retained-history-not-mutated", func(t *testing.T) {
		if len(first) == 0 || !first[0].At.Equal(now) {
			t.Fatalf("retained history mutated by later sweep: %+v", first)
		}
	})
}
