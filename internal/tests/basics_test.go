package tests

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abdelaziz-mahdy/loadpump/internal/fast"
	"github.com/abdelaziz-mahdy/loadpump/internal/general"
	"github.com/abdelaziz-mahdy/loadpump/internal/load"
)

func serve(t testing.TB, h http.HandlerFunc, targets ...load.Target) load.Config {
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	var b bytes.Buffer
	for _, x := range targets {
		x.URL = srv.URL + x.URL
		json.NewEncoder(&b).Encode(x)
	}
	cfg := load.Config{Duration: int64(time.Second), Timeout: int64(5 * time.Second), Streams: 1}
	if err := load.ReadTargets(&b, &cfg); err != nil {
		t.Fatal(err)
	}
	return cfg
}

// exact marks a test that only holds on a machine that keeps time. GitHub's
// Macs do not: a 20 ms sleep takes 35 ms there.
func exact(t *testing.T) {
	if os.Getenv("SLOW_MACHINE") != "" {
		t.Skip("needs a machine that keeps time")
	}
}

type engineFunc func(load.Config, int, int) load.Summary

func must(t testing.TB, run func(load.Config, int, int) (load.Summary, error)) engineFunc {
	return func(cfg load.Config, conns, threads int) load.Summary {
		s, err := run(cfg, conns, threads)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
}

// both runs a test on each engine: they must agree on everything but speed.
func both(t *testing.T, f func(t *testing.T, run engineFunc)) {
	if fast.Missing == "" {
		t.Run("fast", func(t *testing.T) { f(t, must(t, fast.Run)) })
	}
	t.Run("general", func(t *testing.T) { f(t, must(t, general.Run)) })
}

func TestOpenLoopSendsTheRate(t *testing.T) {
	both(t, func(t *testing.T, run engineFunc) {
		var served atomic.Int64
		cfg := serve(t, func(w http.ResponseWriter, r *http.Request) {
			served.Add(1)
			if r.Method == "POST" {
				b := make([]byte, 9)
				if n, _ := r.Body.Read(b); string(b[:n]) != "note" || r.Header.Get("X-A") != "b" {
					w.WriteHeader(400)
				}
			}
			fmt.Fprint(w, "ok")
		}, load.Target{Method: "GET", URL: "/a?b=c"}, load.Target{Method: "POST", URL: "/n", Body: []byte("note"), Header: map[string][]string{"X-A": {"b"}}})
		cfg.Rate = 2000
		s := run(cfg, 1000, 3)
		if s.Requests != 2000 || s.Success != 2000 || served.Load() != 2000 || len(s.Errors) != 0 {
			t.Fatalf("served %d, %+v", served.Load(), s)
		}
	})
}

// A server with a fixed delay: latency must show it, and a closed loop's rate
// must be conns / delay.
func TestClosedLoopLatency(t *testing.T) {
	exact(t)
	both(t, func(t *testing.T, run engineFunc) {
		var served, now, most atomic.Int64
		cfg := serve(t, func(w http.ResponseWriter, _ *http.Request) {
			served.Add(1)
			if n := now.Add(1); n > most.Load() {
				most.Store(n)
			}
			time.Sleep(20 * time.Millisecond)
			now.Add(-1)
		}, load.Target{Method: "GET", URL: "/"})
		s := run(cfg, 10, 3)
		if most.Load() != 10 || int64(s.Requests) != served.Load() || s.Requests < 350 || s.Requests > 510 {
			t.Fatalf("in flight %d, served %d, %+v", most.Load(), served.Load(), s)
		}
		if s.LatencyMs["p50"] < 20 || s.LatencyMs["p50"] > 30 {
			t.Fatalf("latency %v", s.LatencyMs)
		}
	})
}

// A stall must count against every request due during it, sent or not.
func TestOpenLoopCountsTheWait(t *testing.T) {
	exact(t)
	both(t, func(t *testing.T, run engineFunc) {
		var gate atomic.Bool
		cfg := serve(t, func(http.ResponseWriter, *http.Request) {
			if gate.CompareAndSwap(false, true) {
				time.Sleep(500 * time.Millisecond)
			}
		}, load.Target{Method: "GET", URL: "/"})
		cfg.Rate = 100
		s := run(cfg, 1, 1)
		if s.Requests != 100 || s.LatencyMs["p90"] < 300 || s.LatencyMs["p99"] > 700 {
			t.Fatalf("%+v", s)
		}
	})
}

func TestErrorsAndClosedConnections(t *testing.T) {
	both(t, func(t *testing.T, run engineFunc) {
		var n atomic.Int64
		cfg := serve(t, func(w http.ResponseWriter, _ *http.Request) {
			switch n.Add(1) % 4 {
			case 0:
				w.WriteHeader(500)
			case 1:
				w.Header().Set("Connection", "close")
			case 2:
				panic(http.ErrAbortHandler)
			}
		}, load.Target{Method: "POST", URL: "/"})
		cfg.Rate = 400
		s := run(cfg, 100, 2)
		if s.Requests != 400 || s.Codes["500"] != 100 || s.Codes["200"] != 200 || s.Codes["0"] != 100 || s.Success != 200 {
			t.Fatalf("%+v", s)
		}
	})
}

func TestTimeout(t *testing.T) {
	both(t, func(t *testing.T, run engineFunc) {
		stop := make(chan struct{})
		cfg := serve(t, func(http.ResponseWriter, *http.Request) { <-stop }, load.Target{Method: "GET", URL: "/"})
		defer close(stop)
		cfg.Rate, cfg.Timeout = 50, int64(300*time.Millisecond)
		if s := run(cfg, 100, 2); s.Errors["timeout"] != 50 || s.Success != 0 {
			t.Fatalf("%+v", s)
		}
	})
}

func TestNeedle(t *testing.T) {
	both(t, func(t *testing.T, run engineFunc) {
		var n atomic.Int64
		cfg := serve(t, func(w http.ResponseWriter, _ *http.Request) {
			text := "bad"
			if n.Add(1)%2 == 0 {
				text = "good"
			}
			w.Header().Set("Content-Encoding", "gzip")
			z := gzip.NewWriter(w)
			z.Write([]byte(text))
			z.Close()
		}, load.Target{Method: "GET", URL: "/"})
		cfg.Rate, cfg.Needle = 200, []byte("good")
		if s := run(cfg, 50, 2); s.RPCFailed != 100 || s.Success != 200 {
			t.Fatalf("%+v", s)
		}
	})
}

// Nothing listens: a closed loop must report failures and stop on time.
func TestRefused(t *testing.T) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l.Close()
	both(t, func(t *testing.T, run engineFunc) {
		cfg := load.Config{Targets: []load.Target{{Method: "GET", URL: "http://" + l.Addr().String()}}, Streams: 1,
			Duration: int64(300 * time.Millisecond), Timeout: int64(time.Second)}
		begin := time.Now()
		s := run(cfg, 8, 2)
		if s.Requests == 0 || s.Success != 0 || time.Since(begin) > 2*time.Second || s.Errors["connect: connection refused"] == 0 && runtime.GOOS != "windows" {
			t.Fatalf("%+v", s)
		}
	})
}

// More due than one connection can take: the rest is reported as unsent.
func TestUnsent(t *testing.T) {
	both(t, func(t *testing.T, run engineFunc) {
		cfg := serve(t, func(http.ResponseWriter, *http.Request) { time.Sleep(100 * time.Millisecond) }, load.Target{Method: "GET", URL: "/"})
		cfg.Rate = 100
		s := run(cfg, 1, 1)
		if s.Requests+s.Unsent != 100 || s.Unsent < 85 {
			t.Fatalf("%+v", s)
		}
	})
}

// Every request due goes out, the ones due in the last instant too.
func TestSendsTheLastOnes(t *testing.T) {
	both(t, func(t *testing.T, run engineFunc) {
		cfg := serve(t, func(http.ResponseWriter, *http.Request) {}, load.Target{Method: "GET", URL: "/"})
		cfg.Rate, cfg.Duration = 20000, int64(50*time.Millisecond)
		for range 20 {
			if s := run(cfg, 1000, 2); s.Requests != 1000 || s.Unsent != 0 {
				t.Fatalf("%d sent, %d unsent", s.Requests, s.Unsent)
			}
		}
	})
}

func TestOwnHost(t *testing.T) {
	both(t, func(t *testing.T, run engineFunc) {
		cfg := serve(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Host != "example.test" || r.UserAgent() != "loadpump" {
				w.WriteHeader(400)
			}
		}, load.Target{Method: "GET", URL: "/", Header: map[string][]string{"host": {"example.test"}}})
		cfg.Rate = 1000
		if s := run(cfg, 50, 2); s.Success != 1000 {
			t.Fatalf("%+v", s)
		}
	})
}
