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

func TestReapExpiredNoDuplicatePurge(t *testing.T) {
	svc, now := newSvc16(t, 16, time.Nanosecond)
	if err := svc.TrackDead("d1", "sink unavailable"); err != nil {
		t.Fatal(err)
	}
	later := now.Add(31 * 24 * time.Hour)
	svc.Retention.PurgeExpired(later)
	svc.Retention.PurgeExpired(later)
	t.Run("purge-history-unique", func(t *testing.T) {
		count := 0
		for _, id := range svc.Retention.Purged() {
			if id == "d1" {
				count++
			}
		}
		if count != 1 {
			t.Fatalf("purge history contains d1 %d times, want 1", count)
		}
	})
}
