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
	"runtime"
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
	cfg := load.Config{Rate: *rate, Duration: int64(*duration), Timeout: int64(*timeout), Needle: []byte(*must),
		Http2: *http2, Streams: *streams, Insecure: *insecure}
	if err := load.Input(*targets, *flow, flag.Args(), &cfg); err != nil {
		fail(err)
	}
	if !(*rate >= 0) || *conns < 1 || *threads < 1 || *duration <= 0 || *timeout <= 0 || *streams < 1 {
		fail("-conns, -threads, -streams, -timeout and -duration must be above 0, and -rate not below it")
	}
	if *streams > 1 && !*http2 {
		fail("-streams needs -http2")
	}
	if cfg.Flow != nil && *must != "" {
		fail("with -flow, give a step \"contains\" in place of -body-must-contain")
	}
	if *stages != "" {
		flag.Visit(func(f *flag.Flag) {
			if f.Name == "duration" {
				fail("-stages sets how long the run is; leave out -duration")
			}
		})
		p, err := load.ParseStages(*stages, *rate)
		if err != nil {
			fail(err)
		}
		cfg.Plan, cfg.Rate, cfg.Duration = p, p.Peak(), p.Length()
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
	s, err := run(cfg, *conns, *threads)
	if err != nil {
		fail(err)
	}
	if *asJSON {
		if err := json.NewEncoder(os.Stdout).Encode(s); err != nil {
			os.Exit(1)
		}
		return
	}
	s.Print(os.Stdout, float64(cfg.Duration)/1e9)
}
