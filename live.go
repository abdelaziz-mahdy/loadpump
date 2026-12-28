package main

import (
	"fmt"
	"io"
	"strings"
	"sync"
	"time"
)

// view is a copy of one thread's counts that -live may read while the thread
// goes on counting. Without -live there are none.
type view struct {
	mu               sync.Mutex
	lat              hist
	requests, failed int
}

func (v *view) put(s *stats) {
	v.mu.Lock()
	v.lat, v.requests, v.failed = s.lat, s.requests, s.failed()
	v.mu.Unlock()
}

type live struct {
	out   io.Writer
	views []*view
	stop  chan struct{}
	done  chan struct{}
}

// watch prints a line a second until finish. The bar is the rate, against
// peak or the most seen. refresh, if any, runs before each look.
func watch(out io.Writer, n int, peak float64, refresh func(views []*view)) *live {
	l := &live{out: out, stop: make(chan struct{}), done: make(chan struct{})}
	for range n {
		l.views = append(l.views, &view{})
	}
	go func() {
		defer close(l.done)
		var before hist
		var failed int
		fmt.Fprintf(out, "%6s %10s %9s %9s %8s\n", "time", "replies/s", "p50 ms", "p99 ms", "failed")
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for s := 1; ; s++ {
			select {
			case <-l.stop:
				return
			case <-tick.C:
			}
			if refresh != nil {
				refresh(l.views)
			}
			var sum hist
			bad := 0
			for _, v := range l.views {
				v.mu.Lock()
				sum.merge(&v.lat)
				bad += v.failed
				v.mu.Unlock()
			}
			delta := sum
			delta.n -= before.n
			for i := range delta.count {
				delta.count[i] -= before.count[i]
			}
			rate := float64(delta.n)
			peak = max(peak, rate, 1)
			fmt.Fprintf(out, "%5ds %10.0f %9.2f %9.2f %8d  %s\n", s, rate, float64(delta.at(0.5))/1e6,
				float64(delta.at(0.99))/1e6, bad-failed, strings.Repeat("█", int(rate/peak*30+0.5)))
			before, failed = sum, bad
		}
	}()
	return l
}

func (l *live) finish() {
	close(l.stop)
	<-l.done
}
