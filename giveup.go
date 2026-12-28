package main

import "sync/atomic"

// giveUp ends a run whose p99 can no longer come in under a limit: more than
// 1% of all the requests it was going to send have been slower, or have
// failed. Nothing the rest of the run did could change that.
type giveUp struct {
	limit   int64 // ns
	allowed int64 // requests
	slow    atomic.Int64
	failed  atomic.Int64
	at      atomic.Int64 // when it was decided, since begin; 0 = not
}

// seen is what one thread has added to the totals so far.
type seen struct{ slow, failed int64 }

// check adds what s counted since the last call, and reports whether to stop.
func (g *giveUp) check(s *stats, had *seen, now int64) bool {
	if g == nil {
		return false
	}
	slow, failed := int64(0), int64(s.failed())
	for _, n := range s.lat.count[bucket(g.limit)+1:] {
		slow += int64(n)
	}
	a, b := g.slow.Add(slow-had.slow), g.failed.Add(failed-had.failed)
	had.slow, had.failed = slow, failed
	if a > g.allowed || b > g.allowed {
		g.at.CompareAndSwap(0, now)
	}
	return g.at.Load() != 0
}
