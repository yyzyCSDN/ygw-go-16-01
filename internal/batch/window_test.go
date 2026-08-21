package batch

import (
	"errors"
	"testing"
	"time"

	"example.com/relaydock/internal/core"
)

func TestWindowAddReturnsWindowFull(t *testing.T) {
	w := NewWindow(1, time.Minute)
	first := Item{ID: "delivery-1", Event: core.Event{ID: "evt-1", Endpoint: "endpoint-a"}, AddedAt: time.Unix(100, 0)}
	if err := w.Add(first); err != nil {
		t.Fatalf("first add: unexpected error: %v", err)
	}
	overflow := Item{ID: "delivery-2", Event: core.Event{ID: "evt-2", Endpoint: "endpoint-a"}, AddedAt: time.Unix(101, 0)}
	err := w.Add(overflow)
	if !errors.Is(err, ErrWindowFull) {
		t.Fatalf("overflow add: expected ErrWindowFull, got %v", err)
	}
	if !errors.Is(err, core.ErrWindowFull) {
		t.Fatalf("overflow add: expected error to satisfy core.ErrWindowFull, got %v", err)
	}
	if got := w.Len(); got != 1 {
		t.Fatalf("window length after rejected add = %d, want 1", got)
	}
	ids := w.WindowIDs()
	if len(ids) != 1 || ids[0] != "delivery-1" {
		t.Fatalf("window ids after rejected add = %v, want [delivery-1]", ids)
	}
}

func TestWindowAddDuplicateIsIdempotent(t *testing.T) {
	w := NewWindow(2, time.Minute)
	item := Item{ID: "delivery-1", Event: core.Event{ID: "evt-1", Endpoint: "endpoint-a"}, AddedAt: time.Unix(100, 0)}
	if err := w.Add(item); err != nil {
		t.Fatalf("first add: unexpected error: %v", err)
	}
	if err := w.Add(item); err != nil {
		t.Fatalf("duplicate add: unexpected error: %v", err)
	}
	if got := w.Len(); got != 1 {
		t.Fatalf("window length after duplicate add = %d, want 1", got)
	}
}

func TestWindowAddRejectsEmptyID(t *testing.T) {
	w := NewWindow(2, time.Minute)
	err := w.Add(Item{ID: "", Event: core.Event{ID: "evt-1", Endpoint: "endpoint-a"}, AddedAt: time.Unix(100, 0)})
	if !errors.Is(err, ErrUnknownItem) {
		t.Fatalf("expected ErrUnknownItem, got %v", err)
	}
}
