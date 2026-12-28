package load

import "sync/atomic"

// GiveUp ends a run whose p99 can no longer come in under a limit: more than
// 1% of all the requests it was going to send have been slower, or have
// failed. Nothing the rest of the run did could change that.
type GiveUp struct {
	Limit   int64 // ns
	Allowed int64 // requests
	slow    atomic.Int64
	failed  atomic.Int64
	at      atomic.Int64 // when it was decided, since begin; 0 = not
}

// Seen is what one thread has added to the totals so far.
type Seen struct{ slow, failed int64 }

// Check adds what s counted since the last call, and reports whether to stop.
func (g *GiveUp) Check(s *Stats, had *Seen, now int64) bool {
	if g == nil {
		return false
	}
	slow, failed := int64(0), int64(s.failed())
	for _, n := range s.lat.count[bucket(g.Limit)+1:] {
		slow += int64(n)
	}
	a, b := g.slow.Add(slow-had.slow), g.failed.Add(failed-had.failed)
	had.slow, had.failed = slow, failed
	if a > g.Allowed || b > g.Allowed {
		g.at.CompareAndSwap(0, now)
	}
	return g.at.Load() != 0
}
