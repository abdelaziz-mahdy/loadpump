//go:build linux

// Command loadpump is an HTTP/1.1 load generator built to cost as little
// processor time a request as it can, so the backend and not the tool sets
// the result. Each thread has its own epoll and connections, requests are
// built once up front, and replies are parsed only as far as the result needs.
//
// Two modes: -rate N sends on a fixed schedule whatever the replies do (open
// loop); -rate 0 keeps -conns requests in flight (closed loop). Latency counts from when a request was due, so time
// the tool spent behind its schedule is not hidden; send_lag_ms says how much
// of it was that.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

type target struct {
	Method string              `json:"method"`
	URL    string              `json:"url"`
	Header map[string][]string `json:"header"`
	Body   []byte              `json:"body"`
}

type perSecond struct {
	S     int     `json:"s"`
	N     int     `json:"n"`
	OK    int     `json:"ok"`
	P99Ms float64 `json:"p99_ms"`
}

type summary struct {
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
	PerSecond   []perSecond        `json:"per_second"`
}

// wire is a target as HTTP/1.1 bytes.
func wire(t target) ([]byte, *url.URL, error) {
	u, err := url.Parse(t.URL)
	if err != nil {
		return nil, nil, err
	}
	if u.Scheme != "http" {
		return nil, nil, fmt.Errorf("%s: only http:// is supported", t.URL)
	}
	b := fmt.Appendf(nil, "%s %s HTTP/1.1\r\n", t.Method, u.RequestURI())
	add := func(name, value string) {
		for k := range t.Header {
			if strings.EqualFold(k, name) {
				return // the target sets its own
			}
		}
		b = fmt.Appendf(b, "%s: %s\r\n", name, value)
	}
	add("Host", u.Host)
	add("User-Agent", "loadpump")
	if t.Body != nil {
		add("Content-Length", strconv.Itoa(len(t.Body)))
	}
	names := make([]string, 0, len(t.Header))
	for k := range t.Header {
		names = append(names, k)
	}
	slices.Sort(names)
	for _, k := range names {
		for _, v := range t.Header[k] {
			b = fmt.Appendf(b, "%s: %s\r\n", k, v)
		}
	}
	return append(append(b, "\r\n"...), t.Body...), u, nil
}

func load(r io.Reader, cfg *config) error {
	var host string
	sc := bufio.NewScanner(r)
	sc.Buffer(nil, 16<<20)
	for sc.Scan() {
		if len(bytes.TrimSpace(sc.Bytes())) == 0 {
			continue
		}
		var t target
		if err := json.Unmarshal(sc.Bytes(), &t); err != nil {
			return err
		}
		b, u, err := wire(t)
		if err != nil {
			return err
		}
		if host == "" {
			host = u.Host
		} else if host != u.Host {
			return fmt.Errorf("targets name two hosts, %s and %s", host, u.Host)
		}
		cfg.reqs = append(cfg.reqs, b)
		cfg.isGet = append(cfg.isGet, t.Method == "GET")
	}
	if err := sc.Err(); err != nil {
		return err
	}
	if host == "" {
		return fmt.Errorf("no targets")
	}
	if _, _, err := net.SplitHostPort(host); err != nil {
		host = net.JoinHostPort(host, "80")
	}
	a, err := net.ResolveTCPAddr("tcp4", host)
	if err != nil {
		return err
	}
	cfg.addr = syscall.SockaddrInet4{Port: a.Port, Addr: [4]byte(a.IP.To4())}
	return nil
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

func share(total, workers, id int) int {
	n := total / workers
	if id < total%workers {
		n++
	}
	return n
}

func attack(cfg config, conns, workers int) summary {
	workers = max(1, min(workers, conns))
	runtime.GOMAXPROCS(workers + 1)
	cfg.workers = workers
	begin := time.Now()
	ws := make([]*worker, workers)
	var wg sync.WaitGroup
	for i := range ws {
		c := cfg
		c.conns = share(conns, workers, i)
		ws[i] = &worker{config: &c, id: i, begin: begin, start: int64(20 * time.Millisecond)}
		wg.Go(ws[i].run)
	}
	wg.Wait()

	s := summary{Codes: map[string]int{}, Errors: map[string]int{}}
	var lat, lag hist
	var per []*second
	var last int64
	for _, w := range ws {
		lat.merge(&w.lat)
		lag.merge(&w.lag)
		s.Requests += w.requests
		s.Unsent += w.unsent
		s.Success += w.success
		s.RPCFailed += w.rpcFailed
		s.BytesIn += float64(w.in)
		s.BytesOut += float64(w.out)
		s.Connections += len(w.conns)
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

func (s summary) print(w io.Writer, seconds float64) {
	fmt.Fprintf(w, "requests    %d in %.1f s, %.0f a second\n", s.Requests, seconds, float64(s.Requests)/seconds)
	fmt.Fprintf(w, "failed      %d\n", s.Requests-s.Success+s.RPCFailed)
	if s.Unsent > 0 {
		fmt.Fprintf(w, "unsent      %d (every connection was busy)\n", s.Unsent)
	}
	l := s.LatencyMs
	fmt.Fprintf(w, "latency ms  p50 %.2f  p90 %.2f  p99 %.2f  p99.9 %.2f  max %.2f\n", l["p50"], l["p90"], l["p99"], l["p999"], l["max"])
	fmt.Fprintf(w, "status      %v\n", s.Codes)
	for e, n := range s.Errors {
		fmt.Fprintf(w, "error       %d x %s\n", n, e)
	}
}

func main() {
	targets := flag.String("targets", "", "file of requests to cycle through, one JSON object a line (vegeta's JSON format)")
	rate := flag.Float64("rate", 0, "requests a second, sent on schedule whatever the replies do; 0 = as fast as the connections allow")
	conns := flag.Int("conns", 256, "connections: all in use with -rate 0, otherwise the most to open")
	duration := flag.Duration("duration", 10*time.Second, "how long to send")
	timeout := flag.Duration("timeout", 60*time.Second, "give up on a reply after this long")
	threads := flag.Int("threads", runtime.NumCPU(), "worker threads")
	must := flag.String("body-must-contain", "", "count 2xx replies without this text as failed")
	spin := flag.Bool("spin", false, "never sleep: use when the server shares the machine, so it does not pay to wake loadpump")
	asJSON := flag.Bool("json", false, "print the full result as JSON")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "usage: loadpump [flags] http://host/path\n       loadpump [flags] -targets file\n\n")
		flag.PrintDefaults()
	}
	flag.Parse()
	cfg := config{rate: *rate, duration: int64(*duration), timeout: int64(*timeout), needle: []byte(*must), spin: *spin}
	if err := input(*targets, flag.Args(), &cfg); err != nil {
		fmt.Fprintln(os.Stderr, "loadpump:", err)
		os.Exit(2)
	}
	if *rate < 0 || *conns < 1 || *threads < 1 || *duration <= 0 {
		fmt.Fprintln(os.Stderr, "loadpump: -conns, -threads and -duration must be above 0, and -rate not below it")
		os.Exit(2)
	}
	// The run allocates next to nothing, and threads that sit in raw system
	// calls would hold up a collection.
	runtime.GC()
	debug.SetGCPercent(-1)
	s := attack(cfg, *conns, *threads)
	if *asJSON {
		if err := json.NewEncoder(os.Stdout).Encode(s); err != nil {
			os.Exit(1)
		}
		return
	}
	s.print(os.Stdout, duration.Seconds())
}

// input fills in the requests: a targets file, or one GET of a URL.
func input(path string, args []string, cfg *config) error {
	if (path == "") == (len(args) != 1) {
		return fmt.Errorf("give one URL, or -targets (see -help); flags go before the URL")
	}
	if path == "" {
		b, err := json.Marshal(target{Method: "GET", URL: args[0]})
		if err != nil {
			return err
		}
		return load(bytes.NewReader(b), cfg)
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return load(f, cfg)
}
