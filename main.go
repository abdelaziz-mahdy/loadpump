// Command loadpump is an HTTP load generator built to cost as little processor
// time a request as it can, so the server and not the tool sets the result.
//
// It has two engines. The fast one (fast.go) speaks HTTP/1.1 and HTTP/2 to one
// host over raw sockets, with or without TLS. The general one (general.go) is
// Go's own HTTP client, and does the rest: several hosts, flows, and Windows.
//
// Two modes: -rate N sends on a fixed schedule whatever the replies do (open
// loop); -rate 0 keeps -conns requests in flight (closed loop). Latency counts
// from when a request was due, so time the tool spent behind its schedule is
// not hidden; send_lag_ms says how much of it was that.
package main

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"net/url"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
)

type target struct {
	Method string              `json:"method"`
	URL    string              `json:"url"`
	Header map[string][]string `json:"header"`
	Body   []byte              `json:"body"`
}

type config struct {
	rate     float64 // of all workers together, the highest with a plan; 0 = closed loop
	plan     plan    // nil = the same rate throughout
	duration int64
	timeout  int64
	needle   []byte
	live     io.Writer // nil = off
	giveUp   *giveUp   // nil = never

	targets []target
	flow    []*step // set = run these in order instead of targets

	// The fast engine's.
	addr    *net.TCPAddr
	tls     *tls.Config // nil = plain HTTP
	reqs    [][]byte
	reqs2   []*h2Request // in place of reqs with http2
	isGet   []bool
	conns   int // this worker's: exact in a closed loop, the most in an open one
	workers int

	http2    bool
	streams  int // requests at once on a connection
	insecure bool
}

// wire is a target as HTTP/1.1 bytes.
func wire(t target, u *url.URL) []byte {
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
	return append(append(b, "\r\n"...), t.Body...)
}

// lines calls f with each line that is not blank.
func lines(r io.Reader, f func(line []byte) error) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(nil, 16<<20)
	n := 0
	for i := 1; sc.Scan(); i++ {
		if len(bytes.TrimSpace(sc.Bytes())) == 0 {
			continue
		}
		n++
		if err := f(sc.Bytes()); err != nil {
			return fmt.Errorf("line %d: %w", i, err)
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("no requests")
	}
	return nil
}

func checkURL(text string) (*url.URL, error) {
	u, err := url.Parse(text)
	if err != nil {
		return nil, err
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return nil, fmt.Errorf("%q: give a full http:// or https:// address", text)
	}
	return u, nil
}

func load(r io.Reader, cfg *config) error {
	return lines(r, func(line []byte) error {
		var t target
		if err := json.Unmarshal(line, &t); err != nil {
			return err
		}
		if t.Method == "" {
			t.Method = "GET"
		}
		if _, err := checkURL(t.URL); err != nil {
			return err
		}
		cfg.targets = append(cfg.targets, t)
		return nil
	})
}

// prepare gets the targets ready for the fast engine, or says why it cannot
// send them.
func prepare(cfg *config) (why string, err error) {
	switch {
	case noFast != "":
		return noFast, nil
	case cfg.flow != nil:
		return "the fast engine does not run flows", nil
	}
	var first *url.URL
	for _, t := range cfg.targets {
		u, err := checkURL(t.URL)
		if err != nil {
			return "", err
		}
		if first == nil {
			first = u
		}
		if u.Host != first.Host || u.Scheme != first.Scheme {
			return "the fast engine sends to one host only", nil
		}
		if cfg.http2 && len(t.Body) > defaultWindow {
			return "the fast engine sends no body over 64 KB on HTTP/2", nil
		}
		if cfg.http2 {
			cfg.reqs2 = append(cfg.reqs2, wire2(t, u))
		} else {
			cfg.reqs = append(cfg.reqs, wire(t, u))
		}
		cfg.isGet = append(cfg.isGet, t.Method == "GET")
	}
	port := first.Port()
	if port == "" {
		port = "80"
		if first.Scheme == "https" {
			port = "443"
		}
	}
	if first.Scheme == "https" {
		proto := "http/1.1"
		if cfg.http2 {
			proto = "h2"
		}
		cfg.tls = &tls.Config{ServerName: first.Hostname(), InsecureSkipVerify: cfg.insecure,
			DynamicRecordSizingDisabled: true, NextProtos: []string{proto}, ClientSessionCache: tls.NewLRUClientSessionCache(0)}
	}
	cfg.addr, err = net.ResolveTCPAddr("tcp", net.JoinHostPort(first.Hostname(), port))
	return "", err
}

func main() {
	targets := flag.String("targets", "", "file of requests to cycle through, one JSON object a line (vegeta's JSON format)")
	flow := flag.String("flow", "", "file of steps each user goes through in order, one JSON object a line")
	rate := flag.Float64("rate", 0, "requests (with -flow: flows) a second, sent on schedule whatever the replies do; 0 = as fast as the connections allow")
	stages := flag.String("stages", "", "change the rate as it runs: 30s:1000,1m:1000,10s:0 climbs from -rate to 1000 a second, stays, and goes down")
	conns := flag.Int("conns", 256, "connections (with -flow: users): all in use with -rate 0, otherwise the most to open")
	duration := flag.Duration("duration", 10*time.Second, "how long to send")
	timeout := flag.Duration("timeout", 60*time.Second, "give up on a reply after this long")
	threads := flag.Int("threads", runtime.NumCPU(), "worker threads")
	must := flag.String("body-must-contain", "", "count 2xx replies without this text as failed")
	asJSON := flag.Bool("json", false, "print the full result as JSON")
	showLive := flag.Bool("live", false, "print a line a second while it runs")
	limit := flag.Duration("give-up-over", 0, "with a rate: stop as soon as the p99 is sure to end above this, or 1% to fail")
	http2 := flag.Bool("http2", false, "speak HTTP/2, also to http:// addresses")
	streams := flag.Int("streams", 1, "with -http2: requests at once on each connection")
	insecure := flag.Bool("insecure", false, "accept any HTTPS certificate")
	engine := flag.String("engine", "auto", "fast, general, or auto: fast where it can be")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "usage: loadpump [flags] http://host/path\n       loadpump [flags] -targets file\n       loadpump [flags] -flow file\n\n")
		flag.PrintDefaults()
	}
	flag.Parse()
	fail := func(err any) {
		fmt.Fprintln(os.Stderr, "loadpump:", err)
		os.Exit(2)
	}
	cfg := config{rate: *rate, duration: int64(*duration), timeout: int64(*timeout), needle: []byte(*must),
		http2: *http2, streams: *streams, insecure: *insecure}
	if err := input(*targets, *flow, flag.Args(), &cfg); err != nil {
		fail(err)
	}
	if !(*rate >= 0) || *conns < 1 || *threads < 1 || *duration <= 0 || *timeout <= 0 || *streams < 1 {
		fail("-conns, -threads, -streams, -timeout and -duration must be above 0, and -rate not below it")
	}
	if *streams > 1 && !*http2 {
		fail("-streams needs -http2")
	}
	if cfg.flow != nil && *must != "" {
		fail("with -flow, give a step \"contains\" in place of -body-must-contain")
	}
	if *stages != "" {
		flag.Visit(func(f *flag.Flag) {
			if f.Name == "duration" {
				fail("-stages sets how long the run is; leave out -duration")
			}
		})
		p, err := parseStages(*stages, *rate)
		if err != nil {
			fail(err)
		}
		cfg.plan, cfg.rate, cfg.duration = p, p.peak(), p.length()
	}
	if *limit != 0 {
		if *limit < 0 || cfg.rate == 0 || cfg.flow != nil {
			fail("-give-up-over is a time above 0, and needs -rate or -stages, without -flow")
		}
		planned := cfg.rate * float64(cfg.duration) / 1e9
		if n := len(cfg.plan); n > 0 {
			planned = cfg.plan[n-1].first + cfg.plan[n-1].requests()
		}
		cfg.giveUp = &giveUp{limit: int64(*limit), allowed: int64(math.Ceil(planned / 100))}
	}
	if *showLive {
		cfg.live = os.Stderr
	}
	why, err := prepare(&cfg)
	run := fast
	switch {
	case err != nil:
		fail(err)
	case *engine != "auto" && *engine != "fast" && *engine != "general":
		fail("-engine is auto, fast or general")
	case *engine == "fast" && why != "":
		fail(why)
	case *engine == "general" || why != "":
		run = general
	}
	s := run(cfg, *conns, *threads)
	if *asJSON {
		if err := json.NewEncoder(os.Stdout).Encode(s); err != nil {
			os.Exit(1)
		}
		return
	}
	s.print(os.Stdout, float64(cfg.duration)/1e9)
}

// input fills in the requests: a targets file, a flow, or one GET of a URL.
func input(targets, flow string, args []string, cfg *config) error {
	given := len(args)
	for _, path := range []string{targets, flow} {
		if path != "" {
			given++
		}
	}
	if given != 1 {
		return fmt.Errorf("give one URL, -targets or -flow (see -help); flags go before the URL")
	}
	if len(args) == 1 {
		if _, err := checkURL(args[0]); err != nil {
			return err
		}
		cfg.targets = []target{{Method: "GET", URL: args[0]}}
		return nil
	}
	f, err := os.Open(targets + flow)
	if err != nil {
		return err
	}
	defer f.Close()
	if flow != "" {
		err = loadFlow(f, cfg)
	} else {
		err = load(f, cfg)
	}
	if err != nil {
		return fmt.Errorf("%s: %w", f.Name(), err)
	}
	return nil
}
