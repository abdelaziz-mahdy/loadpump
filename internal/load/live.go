package load

import (
	"fmt"
	"io"
	"strings"
	"sync"
	"time"
)

// View is a copy of one thread's counts that -live may read while the thread
// goes on counting. Without -live there are none.
type View struct {
	mu               sync.Mutex
	lat              Hist
	requests, failed int
}

func (v *View) Put(s *Stats) {
	v.mu.Lock()
	v.lat, v.requests, v.failed = s.lat, s.requests, s.failed()
	v.mu.Unlock()
}

type Live struct {
	out   io.Writer
	Views []*View
	stop  chan struct{}
	done  chan struct{}
}

// Watch prints a line a second until finish. The bar is the rate, against
// peak or the most seen. refresh, if any, runs before each look.
func Watch(out io.Writer, n int, peak float64, refresh func(views []*View)) *Live {
	l := &Live{out: out, stop: make(chan struct{}), done: make(chan struct{})}
	for range n {
		l.Views = append(l.Views, &View{})
	}
	go func() {
		defer close(l.done)
		var before Hist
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
				refresh(l.Views)
			}
			var sum Hist
			bad := 0
			for _, v := range l.Views {
				v.mu.Lock()
				sum.Merge(&v.lat)
				bad += v.failed
				v.mu.Unlock()
			}
			delta := sum
			delta.N -= before.N
			for i := range delta.count {
				delta.count[i] -= before.count[i]
			}
			rate := float64(delta.N)
			peak = max(peak, rate, 1)
			fmt.Fprintf(out, "%5ds %10.0f %9.2f %9.2f %8d  %s\n", s, rate, float64(delta.at(0.5))/1e6,
				float64(delta.at(0.99))/1e6, bad-failed, strings.Repeat("█", int(rate/peak*30+0.5)))
			before, failed = sum, bad
		}
	}()
	return l
}

func (l *Live) Finish() {
	close(l.stop)
	<-l.done
}
