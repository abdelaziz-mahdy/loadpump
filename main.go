// Command loadpump is an HTTP load generator built to cost as little processor
// time a request as it can, so the server and not the tool sets the result.
//
// It has two engines. The fast one (internal/fast) speaks HTTP/1.1 and HTTP/2 to one
// host over raw sockets, with or without TLS. The general one (internal/general) is
// Go's own HTTP client, and does the rest: several hosts, flows, and Windows.
//
// Two modes: -rate N sends on a fixed schedule whatever the replies do (open
// loop); -rate 0 keeps -conns requests in flight (closed loop). Latency counts
// from when a request was due, so time the tool spent behind its schedule is
// not hidden; send_lag_ms says how much of it was that.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"time"

	"github.com/abdelaziz-mahdy/loadpump/internal/fast"
	"github.com/abdelaziz-mahdy/loadpump/internal/general"
	"github.com/abdelaziz-mahdy/loadpump/internal/load"
)

func main() {
	targets := flag.String("targets", "", "file of requests to cycle through, one JSON object a line (vegeta's JSON format)")
	flow := flag.String("flow", "", "file of steps each user goes through in order, one JSON object a line")
	rate := flag.Float64("rate", 0, "requests (with -flow: flows) a second, sent on schedule whatever the replies do; 0 = as fast as the connections allow")
	stages := flag.String("stages", "", "change the rate as it runs: 30s:1000,1m:1000,10s:0 climbs from -rate to 1000 a second, stays, and goes down")
	conns := flag.Int("conns", 256, "connections (with -flow: users): all in use with -rate 0, otherwise the most to open")
	duration := flag.Duration("duration", 10*time.Second, "how long to send")
	timeout := flag.Duration("timeout", 60*time.Second, "give up on a reply after this long")
	threads := flag.Int("threads", 0, "worker threads; 0 = as many as the rate needs, or one per processor")
	must := flag.String("body-must-contain", "", "count 2xx replies without this text as failed")
	asJSON := flag.Bool("json", false, "print the full result as JSON")
	showLive := flag.Bool("live", false, "print a line a second while it runs")
	limit := flag.Duration("give-up-over", 0, "with a rate: stop as soon as the p99 is sure to end above this, or 1% to fail")
	http2 := flag.Bool("http2", false, "speak HTTP/2, also to http:// addresses")
	streams := flag.Int("streams", 1, "with -http2: requests at once on each connection")
	insecure := flag.Bool("insecure", false, "accept any HTTPS certificate")
	number := flag.Int("n", 0, "stop after this many requests (with -flow: flows) in place of -duration")
	method := flag.String("method", "", "with one URL: GET, or POST with -body, if not given")
	body := flag.String("body", "", "with one URL: the text to send, or @file")
	headers := load.Headers{}
	flag.Var(headers, "H", "header for every request, as \"Name: value\"; can be repeated")
	user := flag.String("user", "", "name:password to log in with (HTTP basic)")
	data := flag.String("data", "", "with -flow: file with one JSON object a line; each user gets a line, and uses its fields as {{name}}")
	warmUp := flag.Duration("warm-up", 0, "run this long before, without counting it")
	expect := flag.String("expect", "", "exit with 1 unless this is met: p99<100ms,failed<1%,rate>500 (also p50, p90, p999, max, mean)")
	ca := flag.String("cacert", "", "trust the certificates in this PEM file, not the system's")
	cert := flag.String("cert", "", "PEM file with a certificate to show the server")
	key := flag.String("key", "", "PEM file with the key of -cert, if not in the same file")
	connectTo := flag.String("connect-to", "", "connect to this host:port, or unix:/path, whatever the URL says")
	proxy := flag.String("proxy", "", "send through this proxy, as http://host:port")
	redirects := flag.Int("redirects", 0, "follow this many redirects for each request")
	noKeepAlive := flag.Bool("no-keep-alive", false, "open a new connection for each request (HTTP/1.1)")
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
	cfg := load.Config{Rate: *rate, Duration: int64(*duration), Timeout: int64(*timeout), Needle: []byte(*must),
		Http2: *http2, Streams: *streams, Insecure: *insecure, NoKeepAlive: *noKeepAlive, ConnectTo: *connectTo, Redirects: *redirects}
	given := map[string]bool{}
	flag.Visit(func(f *flag.Flag) { given[f.Name] = true })
	if *data != "" {
		if *flow == "" {
			fail("-data is for -flow")
		}
		f, err := os.Open(*data)
		if err != nil {
			fail(err)
		}
		if err := load.ReadData(f, &cfg); err != nil {
			fail(fmt.Errorf("%s: %w", *data, err))
		}
		f.Close()
	}
	if err := load.Input(*targets, *flow, flag.Args(), &cfg); err != nil {
		fail(err)
	}
	if !(*rate >= 0) || *conns < 1 || *threads < 0 || *duration <= 0 || *timeout <= 0 || *streams < 1 {
		fail("-conns, -streams, -timeout and -duration must be above 0, and -rate and -threads not below it")
	}
	if *method+*body != "" {
		if flag.NArg() == 0 {
			fail("-method and -body go with one URL; a -targets or -flow file has its own")
		}
		if err := cfg.SetBody(*method, *body); err != nil {
			fail(err)
		}
	}
	if *user != "" {
		headers.SetUser(*user)
	}
	cfg.AddHeaders(headers)
	if *key != "" && *cert == "" {
		fail("-key goes with -cert")
	}
	if err := cfg.ReadCerts(*ca, *cert, *key); err != nil {
		fail(err)
	}
	if *proxy != "" {
		u, err := load.CheckURL(*proxy)
		if err != nil {
			fail(err)
		}
		if *connectTo != "" {
			fail("give -proxy or -connect-to, not both")
		}
		cfg.Proxy = u
	}
	expected := []load.Expectation{}
	if *expect != "" {
		var err error
		if expected, err = load.ParseExpect(*expect); err != nil {
			fail(err)
		}
	}
	if *noKeepAlive && *http2 {
		fail("-no-keep-alive is for HTTP/1.1")
	}
	if *redirects < 0 || *warmUp < 0 {
		fail("-redirects and -warm-up cannot be below 0")
	}
	if *streams > 1 && !*http2 {
		fail("-streams needs -http2")
	}
	if cfg.Flow != nil && *must != "" {
		fail("with -flow, give a step \"contains\" in place of -body-must-contain")
	}
	if *stages != "" {
		if given["duration"] || given["n"] {
			fail("-stages sets how long the run is; leave out -duration and -n")
		}
		p, err := load.ParseStages(*stages, *rate)
		if err != nil {
			fail(err)
		}
		cfg.Plan, cfg.Rate, cfg.Duration = p, p.Peak(), p.Length()
	}
	if given["n"] {
		if *number < 1 || given["duration"] {
			fail("-n is a number above 0, in place of -duration")
		}
		if cfg.Rate > 0 {
			cfg.Duration = int64(float64(*number) * 1e9 / cfg.Rate)
		} else {
			cfg.Requests, cfg.Duration = *number, 1<<62
		}
	}
	if *limit != 0 {
		if *limit < 0 || cfg.Rate == 0 || cfg.Flow != nil {
			fail("-give-up-over is a time above 0, and needs -rate or -stages, without -flow")
		}
		planned := cfg.Rate * float64(cfg.Duration) / 1e9
		if n := len(cfg.Plan); n > 0 {
			planned = cfg.Plan[n-1].First + cfg.Plan[n-1].Requests()
		}
		cfg.GiveUp = &load.GiveUp{Limit: int64(*limit), Allowed: int64(math.Ceil(planned / 100))}
	}
	if *showLive {
		cfg.Live = os.Stderr
	}
	why := fast.Cannot(cfg)
	run := fast.Run
	switch {
	case *engine != "auto" && *engine != "fast" && *engine != "general":
		fail("-engine is auto, fast or general")
	case *engine == "fast" && why != "":
		fail(why)
	case *engine == "general" || why != "":
		run = general.Run
	}
	if *warmUp > 0 {
		warm := cfg
		warm.Duration, warm.Requests, warm.Live, warm.GiveUp = int64(*warmUp), 0, nil, nil
		if warm.Plan != nil {
			warm.Plan, warm.Rate = nil, cfg.Rate/10
		}
		if _, err := run(warm, *conns, *threads); err != nil {
			fail(err)
		}
	}
	s, err := run(cfg, *conns, *threads)
	if err != nil {
		fail(err)
	}
	if *asJSON {
		if err := json.NewEncoder(os.Stdout).Encode(s); err != nil {
			os.Exit(1)
		}
	} else {
		s.Print(os.Stdout, s.Seconds(&cfg))
	}
	missed := s.Missed(expected, s.Seconds(&cfg))
	for _, m := range missed {
		fmt.Fprintln(os.Stderr, "loadpump:", m)
	}
	if len(missed) > 0 {
		os.Exit(1)
	}
}
