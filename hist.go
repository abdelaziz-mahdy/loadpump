package main

import "math/bits"

// hist counts latencies in nanoseconds in log-linear buckets: every power of
// two is cut into 128, so a percentile is within 0.8% of the exact value.
const (
	subBits = 7
	sub     = 1 << subBits
	buckets = sub * (40 - subBits) // up to 2^39 ns, about 9 minutes
)

type hist struct {
	n     uint64
	sum   float64
	max   int64
	count [buckets]uint32
}

func bucket(ns int64) int {
	if ns < sub {
		return int(max(ns, 0))
	}
	e := bits.Len64(uint64(ns)) - subBits - 1
	return min(e*sub+int(ns>>e), buckets-1)
}

// upper is the highest latency that lands in bucket i.
func upper(i int) int64 {
	if i < 2*sub {
		return int64(i)
	}
	e := i/sub - 1
	return (int64(i-e*sub)+1)<<e - 1
}

func (h *hist) add(ns int64) {
	h.count[bucket(ns)]++
	h.n++
	h.sum += float64(ns)
	h.max = max(h.max, ns)
}

func (h *hist) merge(o *hist) {
	for i, c := range o.count {
		h.count[i] += c
	}
	h.n += o.n
	h.sum += o.sum
	h.max = max(h.max, o.max)
}

func (h *hist) at(q float64) int64 {
	if h.n == 0 {
		return 0
	}
	want := uint64(q*float64(h.n) + 0.999999)
	var seen uint64
	for i, c := range h.count {
		seen += uint64(c)
		if c > 0 && seen >= want {
			return min(upper(i), h.max)
		}
	}
	return h.max
}
