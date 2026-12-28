package main

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestHTTP2Status(t *testing.T) {
	for text, want := range map[string]int{
		"\x88":                   200,
		"\x8d rest":              404,
		"\x20\x88":               200, // after a table size
		"\x3f\xe1\x1f\x88":       200,
		"\x08\x03201":            201,
		"\x48\x03429":            429,
		"\x18\x03503":            503,
		"\x48\x82\x10\x03":       201, // Huffman, as nginx and Go send it
		"\x48\x82\x64\x02":       302,
		"\x48\x83\x6d\xd6\xff":   575,
		"\x48\x81\x10":           0, // not three digits
		"\x00\x07:status\x03418": 418,
		"\x08\x0320":             0,
		"\x08\x03abc":            0,
		"\xbe":                   0, // in a table that must be empty
		"\x00\x04date\x01x":      0,
		"":                       0,
		"\x3f\xff":               0,
	} {
		if got, err := h2Status([]byte(text)); got != want || (err == nil) != (want != 0) {
			t.Errorf("%q: %d %v, want %d", text, got, err, want)
		}
	}
	for code := 100; code < 1000; code++ { // every digit in every place
		if got, err := h2Status(huffman(code)); got != code || err != nil {
			t.Fatalf("%d read as %d, %v", code, got, err)
		}
	}
}

func huffman(code int) []byte {
	bits, n := uint32(0), 0
	for _, d := range []int{code / 100, code / 10 % 10, code % 10} {
		if d <= 2 {
			bits, n = bits<<5|uint32(d), n+5
		} else {
			bits, n = bits<<6|uint32(d+22), n+6
		}
	}
	for n%8 != 0 {
		bits, n = bits<<1|1, n+1
	}
	b := []byte{0x48, byte(0x80 | n/8)}
	for n -= 8; n >= 0; n -= 8 {
		b = append(b, byte(bits>>n))
	}
	return b
}

// http2Config is a config for h on a server that speaks HTTP/2, over TLS or not.
func http2Config(t *testing.T, tls bool, streams int, h http.HandlerFunc, targets ...target) config {
	srv := httptest.NewUnstartedServer(h)
	srv.Config.ErrorLog = quiet
	srv.Config.HTTP2 = &http.HTTP2Config{MaxConcurrentStreams: streams}
	if tls {
		srv.EnableHTTP2 = true
		srv.StartTLS()
	} else {
		srv.Config.Protocols = new(http.Protocols)
		srv.Config.Protocols.SetUnencryptedHTTP2(true)
		srv.Start()
	}
	t.Cleanup(srv.Close)
	cfg := config{http2: true, streams: 1, insecure: true, duration: int64(time.Second), timeout: int64(5 * time.Second)}
	for _, x := range targets {
		x.URL = srv.URL + x.URL
		cfg.targets = append(cfg.targets, x)
	}
	if _, err := prepare(&cfg); err != nil {
		t.Fatal(err)
	}
	return cfg
}

// overTLS runs f with and without TLS, on both engines.
func overTLS(t *testing.T, f func(t *testing.T, tls bool, run engineFunc)) {
	for _, tls := range []bool{false, true} {
		t.Run(fmt.Sprintf("tls=%v", tls), func(t *testing.T) {
			both(t, func(t *testing.T, run engineFunc) { f(t, tls, run) })
		})
	}
}

// Replies that are large, broken off, late, or the last of their connection,
// next to good ones.
func TestHTTP2Trouble(t *testing.T) {
	overTLS(t, func(t *testing.T, tls bool, run engineFunc) {
		var n atomic.Int64
		big := strings.Repeat("0123456789", 20_000)
		cfg := http2Config(t, tls, 250, func(w http.ResponseWriter, _ *http.Request) {
			switch n.Add(1) % 5 {
			case 0:
				fmt.Fprint(w, big, "good")
			case 1:
				w.Header().Set("Connection", "close") // the server ends the connection after what is on it
				fmt.Fprint(w, "good")
			case 2:
				panic(http.ErrAbortHandler)
			case 3:
				w.Header().Set("Trailer", "X-A")
				w.WriteHeader(103)
				fmt.Fprint(w, "good")
				w.Header().Set("X-A", "b")
			case 4:
				w.Header().Set("X-Big", big[:40_000]) // over several frames
				time.Sleep(30 * time.Millisecond)
				fmt.Fprint(w, "good")
			}
		}, target{Method: "POST", URL: "/"})
		cfg.rate, cfg.needle, cfg.streams = 500, []byte("good"), 5
		if s := run(cfg, 10, 2); s.Requests != 500 || s.Success != 400 || s.RPCFailed != 0 || s.Codes["0"] != 100 {
			t.Fatalf("%+v", s)
		}
	})
}

// More at once than the server takes: they wait for their turn. Go's client
// may send a few before it hears of the limit, and those fail.
func TestHTTP2ServerLimit(t *testing.T) {
	overTLS(t, func(t *testing.T, tls bool, run engineFunc) {
		var now, most atomic.Int64
		cfg := http2Config(t, tls, 8, func(http.ResponseWriter, *http.Request) {
			if n := now.Add(1); n > most.Load() {
				most.Store(n)
			}
			time.Sleep(5 * time.Millisecond)
			now.Add(-1)
		}, target{Method: "GET", URL: "/"})
		cfg.streams = 40
		s := run(cfg, 1, 1)
		if s.Success < 500 || s.Requests-s.Success > 5 || int(most.Load()) > 8*s.Connections || s.Engine == "fast" && s.Connections != 1 {
			t.Fatalf("at once %d, %+v", most.Load(), s)
		}
	})
}

// Bodies and headers arrive as they were given, also in many frames.
func TestHTTP2Bodies(t *testing.T) {
	overTLS(t, func(t *testing.T, tls bool, run engineFunc) {
		body, long := strings.Repeat("b", 60_000), strings.Repeat("h", 40_000)
		var wrong atomic.Int64
		cfg := http2Config(t, tls, 250, func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			if string(b) != body || r.Header.Get("X-Long") != long || r.Host != "other" || r.UserAgent() != "me" ||
				r.ContentLength != int64(len(body)) || r.URL.RawQuery != "a=b%20c" || len(r.Header["X-Two"]) != 2 {
				wrong.Add(1)
			}
		}, target{Method: "PUT", URL: "/x?a=b%20c", Body: []byte(body), Header: map[string][]string{
			"X-Long": {long}, "Host": {"other"}, "User-Agent": {"me"}, "X-Two": {"1", "2"}, "Connection": {"keep-alive"}}})
		cfg.rate, cfg.streams = 200, 10
		if s := run(cfg, 2, 1); s.Success != 200 || wrong.Load() != 0 || s.BytesOut < 200*60_000 {
			t.Fatalf("wrong %d, %+v", wrong.Load(), s)
		}
	})
}

// A timeout must cost its own request only, not the others on the connection.
func TestHTTP2Timeout(t *testing.T) {
	overTLS(t, func(t *testing.T, tls bool, run engineFunc) {
		var n atomic.Int64
		cfg := http2Config(t, tls, 250, func(_ http.ResponseWriter, r *http.Request) {
			if n.Add(1)%10 == 0 {
				<-r.Context().Done() // until the client cancels
			}
		}, target{Method: "GET", URL: "/"})
		cfg.rate, cfg.streams, cfg.timeout = 200, 50, int64(300*time.Millisecond)
		s := run(cfg, 1, 1)
		if s.Requests != 200 || s.Success != 180 || s.Errors["timeout"] != 20 || s.Connections != 1 {
			t.Fatalf("%+v", s)
		}
	})
}
