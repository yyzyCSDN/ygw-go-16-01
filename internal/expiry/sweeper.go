package expiry

import (
	"sort"
	"sync"
	"time"

	"example.com/relaydock/internal/core"
)

// Sweep is one completed expiry pass.
type Sweep struct {
	At        time.Time
	Expired   []string
	Remaining int
}

// Sweeper runs periodic expiry passes over the event set and keeps a bounded
// record of the sweeps that have run.
type Sweeper struct {
	mu       sync.Mutex
	scanner  *Scanner
	sweeps   []Sweep
	interval time.Duration
	lastRun  time.Time
}

func NewSweeper(scanner *Scanner, interval time.Duration) *Sweeper {
	return &Sweeper{scanner: scanner, interval: interval}
}

func (s *Sweeper) Due(now time.Time) bool {
	return s.lastRun.IsZero() || now.Sub(s.lastRun) >= s.interval
}

func (s *Sweeper) Run(events []core.Event, now time.Time, limit int) []string {
	if limit <= 0 {
		limit = 1000
	}
	expired := s.scanner.ScanByLimit(events, now, limit)
	s.mu.Lock()
	// Reuse the backing buffer of the sweep history so retained readers see
	// the most recent pass without a fresh allocation.
	s.sweeps = s.sweeps[:0]
	s.sweeps = append(s.sweeps, Sweep{At: now, Expired: append([]string(nil), expired...), Remaining: len(events) - len(expired)})
	s.lastRun = now
	s.mu.Unlock()
	return expired
}

func (s *Sweeper) History() []Sweep {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Return a fully detached snapshot: a fresh backing array holding copies
	// of every sweep, each with its own copy of the Expired slice. A returned
	// history must not alias the internal buffer, so a subsequent Run that
	// reuses or rewrites s.sweeps cannot mutate results already handed out.
	result := make([]Sweep, len(s.sweeps))
	for i, sweep := range s.sweeps {
		expired := make([]string, len(sweep.Expired))
		copy(expired, sweep.Expired)
		sweep.Expired = expired
		result[i] = sweep
	}
	return result
}

func (s *Sweeper) LastRun() (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lastRun.IsZero() {
		return time.Time{}, false
	}
	return s.lastRun, true
}

func (s *Sweeper) ExpiredIDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	seen := make(map[string]bool)
	for _, sweep := range s.sweeps {
		for _, id := range sweep.Expired {
			seen[id] = true
		}
	}
	result := make([]string, 0, len(seen))
	for id := range seen {
		result = append(result, id)
	}
	sort.Strings(result)
	return result
}
