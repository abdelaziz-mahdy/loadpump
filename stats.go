package main

import (
	"fmt"
	"io"
	"strconv"
	"time"
)

type second struct {
	ok uint32
	h  hist
}

// stats is what one thread counts. Threads share nothing while the load runs.
type stats struct {
	start     int64
	lat, lag  hist // from when it was due; and how late it was sent
	per       []*second
	codes     [600]int
	errs      map[string]int
	requests  int
	success   int
	rpcFailed int
	in, out   int64
	last      int64
	unsent    int
}

func (s *stats) record(due, sent, now int64, code int, ok bool) {
	s.requests++
	s.codes[min(code, 599)]++
	if ok {
		s.success++
	}
	s.last = max(s.last, now)
	s.lat.add(now - due)
	s.lag.add(sent - due)
	i := int((due - s.start) / int64(time.Second))
	for len(s.per) <= i {
		s.per = append(s.per, &second{})
	}
	s.per[i].h.add(now - due)
	if ok {
		s.per[i].ok++
	}
}

func (s *stats) failed() int { return s.requests - s.success + s.rpcFailed }

type perSecond struct {
	S     int     `json:"s"`
	N     int     `json:"n"`
	OK    int     `json:"ok"`
	P99Ms float64 `json:"p99_ms"`
}

type stepSummary struct {
	Name      string             `json:"name"`
	Requests  int                `json:"requests"`
	Failed    int                `json:"failed"`
	LatencyMs map[string]float64 `json:"latency_ms"`
}

type flowSummary struct {
	Finished int                `json:"finished"`
	Failed   int                `json:"failed"`
	Cut      int                `json:"cut_short"` // the time ran out
	TimeMs   map[string]float64 `json:"time_ms"`   // of the finished ones, waits included
	Steps    []stepSummary      `json:"steps"`
}

type summary struct {
	Engine      string             `json:"engine"`
	Requests    int                `json:"requests"`
	Unsent      int                `json:"unsent"` // due, but every connection was busy
	Success     int                `json:"success"`
	RPCFailed   int                `json:"rpc_failed"`
	Codes       map[string]int     `json:"status_codes"`
	Errors      map[string]int     `json:"errors"`
	LatencyMs   map[string]float64 `json:"latency_ms"`
	SendLagMs   map[string]float64 `json:"send_lag_ms"`
	BytesIn     float64            `json:"bytes_in"`
	BytesOut    float64            `json:"bytes_out"`
	SpanS       float64            `json:"span_s"`
	Connections int                `json:"connections"`
	StoppedS    float64            `json:"stopped_s,omitempty"` // -give-up-over ended the run here
	PerSecond   []perSecond        `json:"per_second"`
	Flow        *flowSummary       `json:"flow,omitempty"`
}

func percentiles(h *hist) map[string]float64 {
	ms := func(ns int64) float64 { return float64(ns) / 1e6 }
	out := map[string]float64{"p50": ms(h.at(0.50)), "p90": ms(h.at(0.90)), "p99": ms(h.at(0.99)),
		"p999": ms(h.at(0.999)), "max": ms(h.max), "mean": 0}
	if h.n > 0 {
		out["mean"] = h.sum / float64(h.n) / 1e6
	}
	return out
}

func summarize(all []*stats) summary {
	s := summary{Codes: map[string]int{}, Errors: map[string]int{}}
	var lat, lag hist
	var per []*second
	var last int64
	for _, w := range all {
		lat.merge(&w.lat)
		lag.merge(&w.lag)
		s.Requests += w.requests
		s.Unsent += w.unsent
		s.Success += w.success
		s.RPCFailed += w.rpcFailed
		s.BytesIn += float64(w.in)
		s.BytesOut += float64(w.out)
		last = max(last, w.last-w.start)
		for code, n := range w.codes {
			if n > 0 {
				s.Codes[strconv.Itoa(code)] += n
			}
		}
		for e, n := range w.errs {
			s.Errors[e] += n
		}
		for i, x := range w.per {
			for len(per) <= i {
				per = append(per, &second{})
			}
			per[i].ok += x.ok
			per[i].h.merge(&x.h)
		}
	}
	s.SpanS = float64(last) / 1e9
	s.LatencyMs, s.SendLagMs = percentiles(&lat), percentiles(&lag)
	for i, x := range per {
		if x.h.n > 0 {
			s.PerSecond = append(s.PerSecond, perSecond{i, int(x.h.n), int(x.ok), float64(x.h.at(0.99)) / 1e6})
		}
	}
	return s
}

func (s *summary) stopped(g *giveUp, start int64) {
	if g != nil && g.at.Load() != 0 {
		s.StoppedS = float64(g.at.Load()-start) / 1e9
	}
}

func (s summary) print(w io.Writer, seconds float64) {
	if s.StoppedS > 0 {
		seconds = s.StoppedS
		fmt.Fprintf(w, "gave up     after %.1f s: too many slow or failed requests\n", seconds)
	}
	fmt.Fprintf(w, "requests    %d in %.1f s, %.0f a second\n", s.Requests, seconds, float64(s.Requests)/seconds)
	fmt.Fprintf(w, "failed      %d\n", s.Requests-s.Success+s.RPCFailed)
	if s.Unsent > 0 {
		fmt.Fprintf(w, "unsent      %d (every connection was busy)\n", s.Unsent)
	}
	l := s.LatencyMs
	fmt.Fprintf(w, "latency ms  p50 %.2f  p90 %.2f  p99 %.2f  p99.9 %.2f  max %.2f\n", l["p50"], l["p90"], l["p99"], l["p999"], l["max"])
	fmt.Fprintf(w, "status      %v\n", s.Codes)
	fmt.Fprintf(w, "engine      %s\n", s.Engine)
	for e, n := range s.Errors {
		fmt.Fprintf(w, "error       %d x %s\n", n, e)
	}
	if f := s.Flow; f != nil {
		fmt.Fprintf(w, "flows       %d finished, %d failed, %d cut short; p50 %.2f ms  p99 %.2f ms\n",
			f.Finished, f.Failed, f.Cut, f.TimeMs["p50"], f.TimeMs["p99"])
		for _, x := range f.Steps {
			fmt.Fprintf(w, "  %-20s %d sent, %d failed, p50 %.2f ms  p99 %.2f ms\n", x.Name, x.Requests, x.Failed, x.LatencyMs["p50"], x.LatencyMs["p99"])
		}
	}
}
