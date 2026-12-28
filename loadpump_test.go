package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestHistogramPercentiles(t *testing.T) {
	var h hist
	var all []int64
	for range 100_000 {
		v := int64(rand.ExpFloat64() * 3e6)
		h.add(v)
		all = append(all, v)
	}
	slices.Sort(all)
	for _, q := range []float64{0.5, 0.9, 0.99, 0.999} {
		want := float64(all[int(q*float64(len(all)))-1])
		if got := float64(h.at(q)); got < want*0.99 || got > want*1.01 {
			t.Errorf("p%v = %v, exact %v", q*100, got, want)
		}
	}
	for i := 1; i < buckets; i++ {
		if bucket(upper(i)) != i || bucket(upper(i-1)+1) != i {
			t.Fatalf("bucket %d does not line up", i)
		}
	}
}

// Every way of ending a body, fed whole and in every split.
func TestReplies(t *testing.T) {
	for name, c := range map[string]struct {
		raw, body string
		code      int
		close     bool
	}{
		"length":  {"HTTP/1.1 200 OK\r\ncontent-length: 5\r\nDate: x\r\n\r\nhello", "hello", 200, false},
		"empty":   {"HTTP/1.1 201 Created\r\nContent-Length: 0\r\n\r\n", "", 201, false},
		"none":    {"HTTP/1.1 204 No Content\r\n\r\n", "", 204, false},
		"chunked": {"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n10;x=1\r\n0123456789abcdef\r\n0\r\n\r\n", "hello0123456789abcdef", 200, false},
		"trailer": {"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\n0\r\nX: y\r\n\r\n", "a", 200, false},
		"close":   {"HTTP/1.1 500 Oops\r\nConnection: close\r\nContent-Length: 2\r\n\r\nno", "no", 500, true},
		"early":   {"HTTP/1.1 103 Early Hints\r\nLink: x\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nhi", "hi", 200, false},
		"1.0":     {"HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\nhi", "hi", 200, true},
	} {
		for cut := 0; cut < len(c.raw); cut++ {
			r := reply{keep: true}
			if err := r.feed([]byte(c.raw[:cut])); err != nil {
				t.Fatalf("%s cut %d: %v", name, cut, err)
			}
			if r.state == done {
				t.Fatalf("%s cut %d: done too early", name, cut)
			}
			if err := r.feed([]byte(c.raw[cut:])); err != nil {
				t.Fatalf("%s cut %d: %v", name, cut, err)
			}
			body := strings.ReplaceAll(string(r.body), "\r\n", "")
			if r.state != done || r.code != c.code || r.close != c.close || body != c.body || r.size != int64(len(c.raw)) {
				t.Fatalf("%s cut %d: got %+v body %q", name, cut, r, body)
			}
		}
	}
	for _, bad := range []string{"nonsense\r\n\r\n....", "HTTP/1.1 200 OK\r\nContent-Length: x\r\n\r\n", "HTTP/1.1 204 No\r\n\r\nextra"} {
		if (&reply{}).feed([]byte(bad)) == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func serve(t testing.TB, h http.HandlerFunc, targets ...target) config {
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	var b bytes.Buffer
	for _, x := range targets {
		x.URL = srv.URL + x.URL
		json.NewEncoder(&b).Encode(x)
	}
	cfg := config{duration: int64(time.Second), timeout: int64(5 * time.Second), streams: 1}
	if err := load(&b, &cfg); err != nil {
		t.Fatal(err)
	}
	return cfg
}

type engineFunc func(config, int, int) summary

func must(t testing.TB, run func(config, int, int) (summary, error)) engineFunc {
	return func(cfg config, conns, threads int) summary {
		s, err := run(cfg, conns, threads)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
}

// both runs a test on each engine: they must agree on everything but speed.
func both(t *testing.T, f func(t *testing.T, run engineFunc)) {
	if noFast == "" {
		t.Run("fast", func(t *testing.T) { f(t, must(t, fast)) })
	}
	t.Run("general", func(t *testing.T) { f(t, must(t, general)) })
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
		}, target{Method: "GET", URL: "/a?b=c"}, target{Method: "POST", URL: "/n", Body: []byte("note"), Header: map[string][]string{"X-A": {"b"}}})
		cfg.rate = 2000
		s := run(cfg, 1000, 3)
		if s.Requests != 2000 || s.Success != 2000 || served.Load() != 2000 || len(s.Errors) != 0 {
			t.Fatalf("served %d, %+v", served.Load(), s)
		}
	})
}

// A server with a fixed delay: latency must show it, and a closed loop's rate
// must be conns / delay.
func TestClosedLoopLatency(t *testing.T) {
	both(t, func(t *testing.T, run engineFunc) {
		var served, now, most atomic.Int64
		cfg := serve(t, func(w http.ResponseWriter, _ *http.Request) {
			served.Add(1)
			if n := now.Add(1); n > most.Load() {
				most.Store(n)
			}
			time.Sleep(20 * time.Millisecond)
			now.Add(-1)
		}, target{Method: "GET", URL: "/"})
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
	both(t, func(t *testing.T, run engineFunc) {
		var gate atomic.Bool
		cfg := serve(t, func(http.ResponseWriter, *http.Request) {
			if gate.CompareAndSwap(false, true) {
				time.Sleep(500 * time.Millisecond)
			}
		}, target{Method: "GET", URL: "/"})
		cfg.rate = 100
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
		}, target{Method: "POST", URL: "/"})
		cfg.rate = 400
		s := run(cfg, 100, 2)
		if s.Requests != 400 || s.Codes["500"] != 100 || s.Codes["200"] != 200 || s.Codes["0"] != 100 || s.Success != 200 {
			t.Fatalf("%+v", s)
		}
	})
}

func TestTimeout(t *testing.T) {
	both(t, func(t *testing.T, run engineFunc) {
		stop := make(chan struct{})
		cfg := serve(t, func(http.ResponseWriter, *http.Request) { <-stop }, target{Method: "GET", URL: "/"})
		defer close(stop)
		cfg.rate, cfg.timeout = 50, int64(300*time.Millisecond)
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
		}, target{Method: "GET", URL: "/"})
		cfg.rate, cfg.needle = 200, []byte("good")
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
		cfg := config{targets: []target{{Method: "GET", URL: "http://" + l.Addr().String()}}, streams: 1,
			duration: int64(300 * time.Millisecond), timeout: int64(time.Second)}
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
		cfg := serve(t, func(http.ResponseWriter, *http.Request) { time.Sleep(100 * time.Millisecond) }, target{Method: "GET", URL: "/"})
		cfg.rate = 100
		s := run(cfg, 1, 1)
		if s.Requests+s.Unsent != 100 || s.Unsent < 85 {
			t.Fatalf("%+v", s)
		}
	})
}

// Every request due goes out, the ones due in the last instant too.
func TestSendsTheLastOnes(t *testing.T) {
	both(t, func(t *testing.T, run engineFunc) {
		cfg := serve(t, func(http.ResponseWriter, *http.Request) {}, target{Method: "GET", URL: "/"})
		cfg.rate, cfg.duration = 20000, int64(50*time.Millisecond)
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
		}, target{Method: "GET", URL: "/", Header: map[string][]string{"host": {"example.test"}}})
		cfg.rate = 1000
		if s := run(cfg, 50, 2); s.Success != 1000 {
			t.Fatalf("%+v", s)
		}
	})
}

func TestRejectsWhatItCannotDo(t *testing.T) {
	for _, bad := range []string{`{"method":"GET","url":"ftp://a/"}`, `{"method":"GET","url":"/path"}`, "", "nonsense"} {
		if load(strings.NewReader(bad), &config{}) == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

// A body sent in several chunks is kept without the framing between them.
func TestKeptBodyIsUnchunked(t *testing.T) {
	var z bytes.Buffer
	w := gzip.NewWriter(&z)
	w.Write([]byte("all good here"))
	w.Close()
	b := z.String()
	wire := "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
	for _, c := range []string{b[:10], b[10:25], b[25:]} {
		wire += fmt.Sprintf("%X\r\n%s\r\n", len(c), c)
	}
	wire += "0\r\n\r\n"
	for step := 1; step <= len(wire); step++ { // however the bytes arrive
		r := reply{keep: true}
		for i := 0; i < len(wire); i += step {
			if err := r.feed([]byte(wire[i:min(i+step, len(wire))])); err != nil {
				t.Fatal(step, err)
			}
		}
		if r.state != done || string(plain(r.body)) != "all good here" {
			t.Fatalf("step %d: state %d, body %q", step, r.state, plain(r.body))
		}
	}
}
