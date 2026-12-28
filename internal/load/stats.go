package load

import (
	"fmt"
	"io"
	"strconv"
	"time"
)

type second struct {
	ok uint32
	h  Hist
}

// Stats is what one thread counts. Threads share nothing while the load runs.
type Stats struct {
	Start     int64
	lat, lag  Hist // from when it was due; and how late it was sent
	per       []*second
	codes     [600]int
	Errs      map[string]int
	requests  int
	success   int
	RpcFailed int
	In, Out   int64
	last      int64
	Unsent    int
}

func (s *Stats) Record(due, sent, now int64, code int, ok bool) {
	s.requests++
	s.codes[min(code, 599)]++
	if ok {
		s.success++
	}
	s.last = max(s.last, now)
	s.lat.Add(now - due)
	s.lag.Add(sent - due)
	i := int((due - s.Start) / int64(time.Second))
	for len(s.per) <= i {
		s.per = append(s.per, &second{})
	}
	s.per[i].h.Add(now - due)
	if ok {
		s.per[i].ok++
	}
}

func (s *Stats) failed() int { return s.requests - s.success + s.RpcFailed }

type perSecond struct {
	S     int     `json:"s"`
	N     int     `json:"n"`
	OK    int     `json:"ok"`
	P99Ms float64 `json:"p99_ms"`
}

type StepSummary struct {
	Name      string             `json:"name"`
	Requests  int                `json:"requests"`
	Failed    int                `json:"failed"`
	LatencyMs map[string]float64 `json:"latency_ms"`
}

type FlowSummary struct {
	Finished int                `json:"finished"`
	Failed   int                `json:"failed"`
	Cut      int                `json:"cut_short"` // the time ran out
	TimeMs   map[string]float64 `json:"time_ms"`   // of the finished ones, waits included
	Steps    []StepSummary      `json:"steps"`
}

type Summary struct {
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
	Flow        *FlowSummary       `json:"flow,omitempty"`
}

func Percentiles(h *Hist) map[string]float64 {
	ms := func(ns int64) float64 { return float64(ns) / 1e6 }
	out := map[string]float64{"p50": ms(h.at(0.50)), "p90": ms(h.at(0.90)), "p99": ms(h.at(0.99)),
		"p999": ms(h.at(0.999)), "max": ms(h.max), "mean": 0}
	if h.N > 0 {
		out["mean"] = h.sum / float64(h.N) / 1e6
	}
	return out
}

func Summarize(all []*Stats) Summary {
	s := Summary{Codes: map[string]int{}, Errors: map[string]int{}}
	var lat, lag Hist
	var per []*second
	var last int64
	for _, w := range all {
		lat.Merge(&w.lat)
		lag.Merge(&w.lag)
		s.Requests += w.requests
		s.Unsent += w.Unsent
		s.Success += w.success
		s.RPCFailed += w.RpcFailed
		s.BytesIn += float64(w.In)
		s.BytesOut += float64(w.Out)
		last = max(last, w.last-w.Start)
		for code, n := range w.codes {
			if n > 0 {
				s.Codes[strconv.Itoa(code)] += n
			}
		}
		for e, n := range w.Errs {
			s.Errors[e] += n
		}
		for i, x := range w.per {
			for len(per) <= i {
				per = append(per, &second{})
			}
			per[i].ok += x.ok
			per[i].h.Merge(&x.h)
		}
	}
	s.SpanS = float64(last) / 1e9
	s.LatencyMs, s.SendLagMs = Percentiles(&lat), Percentiles(&lag)
	for i, x := range per {
		if x.h.N > 0 {
			s.PerSecond = append(s.PerSecond, perSecond{i, int(x.h.N), int(x.ok), float64(x.h.at(0.99)) / 1e6})
		}
	}
	return s
}

func (s *Summary) Stopped(g *GiveUp, start int64) {
	if g != nil && g.at.Load() != 0 {
		s.StoppedS = float64(g.at.Load()-start) / 1e9
	}
}

func (s Summary) Print(w io.Writer, seconds float64) {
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
