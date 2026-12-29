package tests

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abdelaziz-mahdy/loadpump/internal/fast"
	"github.com/abdelaziz-mahdy/loadpump/internal/general"
	"github.com/abdelaziz-mahdy/loadpump/internal/load"
)

var quiet = log.New(io.Discard, "", 0)

func TestStagesAreSent(t *testing.T) {
	both(t, func(t *testing.T, run engineFunc) {
		cfg := serve(t, func(http.ResponseWriter, *http.Request) {}, load.Target{Method: "GET", URL: "/"})
		cfg.Plan, _ = load.ParseStages("1s:1000,1s:1000,1s:0", 0)
		cfg.Rate, cfg.Duration = cfg.Plan.Peak(), cfg.Plan.Length()
		s := run(cfg, 200, 2)
		if s.Requests != 2000 || s.Success != 2000 || len(s.PerSecond) != 3 {
			t.Fatalf("%+v", s)
		}
		for i, want := range []int{500, 1000, 500} {
			if got := s.PerSecond[i].N; got < want-2 || got > want+2 {
				t.Errorf("second %d: %d, want %d", i, got, want)
			}
		}
	})
}

func TestIPv6(t *testing.T) {
	l, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skip("no IPv6 here:", err)
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Host, "[::1]:") {
			w.WriteHeader(400)
		}
	}))
	srv.Listener.Close()
	srv.Listener = l
	srv.Start()
	defer srv.Close()
	both(t, func(t *testing.T, run engineFunc) {
		cfg := load.Config{Targets: []load.Target{{Method: "GET", URL: srv.URL}}, Streams: 1, Rate: 500,
			Duration: int64(time.Second), Timeout: int64(time.Second)}
		if why := fast.Cannot(cfg); why != fast.Missing {
			t.Fatal(why)
		}
		if s := run(cfg, 50, 2); s.Success != 500 {
			t.Fatalf("%+v", s)
		}
	})
}

func TestLive(t *testing.T) {
	both(t, func(t *testing.T, run engineFunc) {
		var out bytes.Buffer
		cfg := serve(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(500) }, load.Target{Method: "GET", URL: "/"})
		cfg.Rate, cfg.Duration, cfg.Live = 1000, int64(2500*time.Millisecond), &out
		run(cfg, 100, 2)
		got := strings.Split(strings.TrimSpace(out.String()), "\n")
		if len(got) != 3 || !strings.Contains(got[2], "█") {
			t.Fatalf("%q", got)
		}
		var s, rate, failed int
		var p50, p99 float64
		if _, err := fmt.Sscanf(got[2], "%ds %d %f %f %d", &s, &rate, &p50, &p99, &failed); err != nil || s != 2 || rate < 700 || rate > 1300 || failed != rate {
			t.Fatalf("%q: %v", got[2], err)
		}
	})
}

// secure is a server with HTTPS and HTTP/2, and how it was reached.
func secure(t *testing.T, h http.HandlerFunc) (srv *httptest.Server, conns *atomic.Int64) {
	conns = new(atomic.Int64)
	srv = httptest.NewUnstartedServer(h)
	srv.EnableHTTP2 = true
	srv.Config.ErrorLog = quiet
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv, conns
}

func TestHTTPS(t *testing.T) {
	exact(t)
	for _, http2 := range []bool{false, true} {
		t.Run(fmt.Sprintf("http2=%v", http2), func(t *testing.T) {
			var wrong atomic.Int64
			srv, conns := secure(t, func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)
				if (r.ProtoMajor == 2) != http2 || r.TLS == nil || string(b) != "note" || r.Header.Get("X-A") != "b" {
					wrong.Add(1)
				}
				fmt.Fprint(w, "ok")
			})
			for name, run := range map[string]engineFunc{"fast": must(t, fast.Run), "general": must(t, general.Run)} {
				if name == "fast" && fast.Missing != "" {
					continue
				}
				conns.Store(0)
				cfg := load.Config{Targets: []load.Target{{Method: "POST", URL: srv.URL + "/n", Body: []byte("note"), Header: map[string][]string{"X-A": {"b"}}}},
					Http2: http2, Streams: 1, Rate: 1000, Duration: int64(time.Second), Timeout: int64(5 * time.Second), Insecure: true}
				if why := fast.Cannot(cfg); why != fast.Missing {
					t.Fatal("the wrong engine took it:", why)
				}
				s := run(cfg, 20, 2)
				if s.Success != 1000 || wrong.Load() != 0 || conns.Load() > 20 || s.BytesIn < 1000*40 {
					t.Fatalf("%s: wrong %d, connections %d, %+v", name, wrong.Load(), conns.Load(), s)
				}
				cfg.Rate, cfg.Duration = 0, int64(300*time.Millisecond)
				if s := run(cfg, 20, 2); s.Success != s.Requests || s.Success < 200 {
					t.Fatalf("%s, closed loop: %+v", name, s)
				}
				cfg.Insecure, cfg.Rate = false, 100
				if s := run(cfg, 20, 2); s.Success != 0 || s.Requests != 30 {
					t.Fatalf("%s trusted a certificate it should not: %+v", name, s)
				}
			}
		})
	}
}

// Connections open before the clock starts: a slow handshake is no latency.
// They wait open, and one that the server closes meanwhile is no failure.
func TestOpensFirst(t *testing.T) {
	if fast.Missing != "" {
		t.Skip(fast.Missing)
	}
	exact(t)
	for _, http2 := range []bool{false, true} {
		var conns atomic.Int64
		slow := false
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			if slow {
				time.Sleep(500 * time.Millisecond)
			}
		}))
		srv.EnableHTTP2 = true
		srv.Config.IdleTimeout = 100 * time.Millisecond
		srv.TLS = &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			conns.Add(1)
			time.Sleep(150 * time.Millisecond)
			return nil, nil
		}}
		srv.StartTLS()
		defer srv.Close()
		cfg := load.Config{Targets: []load.Target{{Method: "GET", URL: srv.URL}}, Http2: http2, Streams: 1, Rate: 2000,
			Duration: int64(300 * time.Millisecond), Timeout: int64(5 * time.Second), Insecure: true}
		s := must(t, fast.Run)(cfg, 100, 2)
		if s.Success != 600 || conns.Load() < 20 || s.LatencyMs["p90"] > 100 {
			t.Errorf("http2=%v: %d connections, %+v", http2, conns.Load(), s)
		}
		// Slow replies need more connections than may open at once. Requests
		// wait for them, and all go out, also after the time is up.
		cfg.Rate, slow = 2000, true
		if s := must(t, fast.Run)(cfg, 1000, 2); s.Success != 600 {
			t.Errorf("http2=%v, slow: %+v", http2, s)
		}
	}
}

// A server that falls behind while connections still open gets no load beyond
// the time, other than the last request on each connection.
func TestStopsOnTime(t *testing.T) {
	if fast.Missing != "" {
		t.Skip(fast.Missing)
	}
	exact(t)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		time.Sleep(100 * time.Millisecond)
	}))
	srv.TLS = &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		time.Sleep(300 * time.Millisecond)
		return nil, nil
	}}
	srv.StartTLS()
	defer srv.Close()
	cfg := load.Config{Targets: []load.Target{{Method: "GET", URL: srv.URL}}, Streams: 1, Rate: 40_000,
		Duration: int64(400 * time.Millisecond), Timeout: int64(5 * time.Second), Insecure: true}
	s := must(t, fast.Run)(cfg, 2000, 2)
	if s.SpanS > 1.7 || s.Requests+s.Unsent != 16_000 || s.Success != s.Requests {
		t.Errorf("%.2f s, %d sent, %d unsent, %d good", s.SpanS, s.Requests, s.Unsent, s.Success)
	}
}

// What a TLS server may do to a connection: close it, break it off, send
// replies over several records, or not answer the handshake.
func TestTLSTrouble(t *testing.T) {
	var n atomic.Int64
	big := strings.Repeat("0123456789", 20_000)
	srv, _ := secure(t, func(w http.ResponseWriter, _ *http.Request) {
		switch n.Add(1) % 4 {
		case 0:
			fmt.Fprint(w, big, "good")
		case 1:
			w.Header().Set("Connection", "close")
			fmt.Fprint(w, "good")
		case 2:
			panic(http.ErrAbortHandler)
		case 3:
			fmt.Fprint(w, "good")
		}
	})
	both(t, func(t *testing.T, run engineFunc) {
		cfg := load.Config{Targets: []load.Target{{Method: "POST", URL: srv.URL}}, Streams: 1, Rate: 400, Needle: []byte("good"),
			Duration: int64(time.Second), Timeout: int64(5 * time.Second), Insecure: true}
		if s := run(cfg, 50, 2); s.Requests != 400 || s.Success != 300 || s.RPCFailed != 0 || s.Codes["0"] != 100 {
			t.Fatalf("%+v", s)
		}
	})
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	both(t, func(t *testing.T, run engineFunc) {
		cfg := load.Config{Targets: []load.Target{{Method: "GET", URL: "https://" + l.Addr().String()}}, Streams: 1, Rate: 20,
			Duration: int64(500 * time.Millisecond), Timeout: int64(300 * time.Millisecond)}
		if s := run(cfg, 50, 2); s.Errors["timeout"] != 10 || s.Success != 0 {
			t.Fatalf("%+v", s)
		}
	})
}

// -conns is connections and -streams the requests at once on each.
func TestStreams(t *testing.T) {
	var now, most atomic.Int64
	srv, conns := secure(t, func(http.ResponseWriter, *http.Request) {
		n := now.Add(1)
		for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
		}
		time.Sleep(20 * time.Millisecond)
		now.Add(-1)
	})
	cfg := load.Config{Targets: []load.Target{{Method: "GET", URL: srv.URL}}, Http2: true, Streams: 10,
		Duration: int64(time.Second), Timeout: int64(5 * time.Second), Insecure: true}
	both(t, func(t *testing.T, run engineFunc) {
		most.Store(0)
		conns.Store(0)
		s := run(cfg, 4, 2)
		if s.Success != s.Requests || most.Load() != 40 || conns.Load() != 4 || s.Connections != 4 {
			t.Fatalf("at once %d, connections %d, %+v", most.Load(), conns.Load(), s)
		}
	})
}

func TestPlainHTTP2(t *testing.T) {
	exact(t)
	var wrong atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			wrong.Add(1)
		}
	}))
	srv.Config.Protocols = new(http.Protocols)
	srv.Config.Protocols.SetUnencryptedHTTP2(true)
	srv.Start()
	defer srv.Close()
	cfg := load.Config{Targets: []load.Target{{Method: "GET", URL: srv.URL}}, Http2: true, Streams: 1, Rate: 500,
		Duration: int64(time.Second), Timeout: int64(time.Second)}
	both(t, func(t *testing.T, run engineFunc) {
		if s := run(cfg, 10, 2); s.Success != 500 || wrong.Load() != 0 {
			t.Fatalf("wrong %d, %+v", wrong.Load(), s)
		}
	})
}

// A server without HTTP/2 must be an error, not a quiet HTTP/1.1.
func TestNoHTTP2(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	srv.TLS = &tls.Config{NextProtos: []string{"http/1.1"}}
	srv.Config.ErrorLog = quiet
	srv.StartTLS()
	defer srv.Close()
	cfg := load.Config{Targets: []load.Target{{Method: "GET", URL: srv.URL}}, Http2: true, Streams: 1, Rate: 50, Insecure: true,
		Duration: int64(time.Second), Timeout: int64(time.Second)}
	both(t, func(t *testing.T, run engineFunc) {
		if s := run(cfg, 10, 2); s.Success != 0 || s.Requests != 50 || len(s.Errors) > 2 {
			t.Fatalf("%+v", s)
		}
	})
}

func TestTwoHosts(t *testing.T) {
	exact(t)
	var a, b atomic.Int64
	one := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { a.Add(1) }))
	defer one.Close()
	two := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { b.Add(1) }))
	defer two.Close()
	cfg := load.Config{Targets: []load.Target{{Method: "GET", URL: one.URL}, {Method: "GET", URL: two.URL}}, Streams: 1, Rate: 500,
		Duration: int64(time.Second), Timeout: int64(time.Second)}
	if fast.Cannot(cfg) == "" {
		t.Fatal("the fast engine took two hosts")
	}
	if s := must(t, general.Run)(cfg, 20, 2); s.Success != 500 || a.Load() != 250 || b.Load() != 250 {
		t.Fatalf("%d and %d, %+v", a.Load(), b.Load(), s)
	}
}

// shop is a server that wants a login, a session cookie and typed JSON.
func shop(t *testing.T) (srv *httptest.Server, logins *atomic.Int64, users *sync.Map) {
	logins, users = new(atomic.Int64), new(sync.Map)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /login", func(w http.ResponseWriter, r *http.Request) {
		logins.Add(1)
		r.ParseForm()
		users.Store(r.Form.Get("name"), true)
		http.SetCookie(w, &http.Cookie{Name: "session", Value: r.Form.Get("name")})
		w.Header().Set("ETag", `a"b`)
		fmt.Fprintf(w, `{"data":{"tokens":[{"value":"t %s/&"}]},"id":12345678901234567}`, r.Form.Get("name"))
	})
	mux.HandleFunc("POST /items", func(w http.ResponseWriter, r *http.Request) {
		c, err := r.Cookie("session")
		var body struct {
			Owner int64  `json:"owner"`
			Tag   string `json:"tag"`
			Title string `json:"title"`
		}
		bad := json.NewDecoder(r.Body).Decode(&body)
		if err != nil || bad != nil || r.Header.Get("Authorization") != "Bearer t "+c.Value+"/&" ||
			body.Owner != 12345678901234567 || body.Tag != `a"b` || !strings.HasPrefix(body.Title, "turn ") {
			w.WriteHeader(401)
			return
		}
		w.WriteHeader(201)
		fmt.Fprint(w, `{"id":7,"ok":true}`)
	})
	mux.HandleFunc("GET /items/{id}", func(w http.ResponseWriter, r *http.Request) {
		if c, _ := r.Cookie("session"); c == nil || r.PathValue("id") != "7" || r.URL.Query().Get("t") != "t "+c.Value+"/&" {
			w.WriteHeader(400)
			return
		}
		fmt.Fprint(w, "here it is")
	})
	srv = httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, logins, users
}

const shopFlow = `
{"name":"login","method":"POST","url":"HOST/login","form":{"name":"u{{user}}"},"save":{"token":"data.tokens.0.value","me":"id","tag":"header:ETag"},"once":true}
{"name":"create","method":"POST","url":"HOST/items","header":{"Authorization":["Bearer {{token}}"]},"json":{"owner":"{{me}}","tag":"{{tag}}","title":"turn {{turn}}"},"status":201,"save":{"item":"id"},"wait":"5ms"}
{"name":"read","url":"HOST/items/{{item}}?t={{token}}","contains":"here"}
`

func flowConfig(t *testing.T, text string) load.Config {
	cfg := load.Config{Streams: 1, Duration: int64(time.Second), Timeout: int64(time.Second)}
	if err := load.ReadFlow(strings.NewReader(text), &cfg); err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestFlow(t *testing.T) {
	for _, rate := range []float64{0, 200} {
		srv, logins, users := shop(t)
		cfg := flowConfig(t, strings.ReplaceAll(shopFlow, "HOST", srv.URL))
		cfg.Rate = rate
		s := must(t, general.Run)(cfg, 10, 2)
		n := 0
		users.Range(func(any, any) bool { n++; return true })
		f := s.Flow
		if s.Success != s.Requests || f.Failed != 0 || f.Finished < 100 || f.TimeMs["p50"] < 5 || len(s.Errors) != 0 {
			t.Fatalf("rate %v: %+v %+v", rate, s, f)
		}
		if int(logins.Load()) != n || n > 10 || f.Steps[0].Requests != n || f.Steps[1].Requests != f.Finished+f.Cut {
			t.Fatalf("rate %v: %d logins by %d users, %+v", rate, logins.Load(), n, f)
		}
		if rate > 0 && (f.Finished+f.Cut != 200 || s.Unsent != 0) {
			t.Fatalf("%d finished, %d cut, %d unsent", f.Finished, f.Cut, s.Unsent)
		}
	}
}

// A step that fails ends that turn, and says why.
func TestFlowFailures(t *testing.T) {
	srv, _, _ := shop(t)
	for want, text := range map[string]string{
		"a: status 401":                           `{"name":"a","method":"POST","url":"HOST/items","json":{}}`,
		"a: status 200, expected 204":             `{"name":"a","method":"POST","url":"HOST/login","form":{"name":"x"},"status":204}`,
		"a: the reply has no data.tokens.4.value": `{"name":"a","method":"POST","url":"HOST/login","form":{"name":"x"},"save":{"t":"data.tokens.4.value"}}`,
		`a: the reply does not contain "zzz"`:     `{"name":"a","method":"POST","url":"HOST/login","form":{"name":"x"},"contains":"zzz"}`,
	} {
		cfg := flowConfig(t, strings.ReplaceAll(text+"\n"+`{"name":"never","url":"HOST/items/7"}`, "HOST", srv.URL))
		cfg.Rate, cfg.Duration = 100, int64(200*time.Millisecond)
		s := must(t, general.Run)(cfg, 10, 2)
		if s.Errors[want] != 20 || s.Success != 0 || s.Flow.Failed != 20 || s.Flow.Steps[1].Requests != 0 {
			t.Errorf("%s: %+v %+v", want, s, s.Flow)
		}
	}
}

// Too slow from the start: it must stop long before the end. Slow for less
// than 1% of the requests: it must not stop, and the p99 must be under.
func TestGiveUp(t *testing.T) {
	both(t, func(t *testing.T, run engineFunc) {
		for _, c := range []struct {
			every, code int
			stops       bool
		}{{1, 200, true}, {20, 200, true}, {125, 200, false}, {20, 500, true}, {125, 500, false}} {
			var n atomic.Int64
			cfg := serve(t, func(w http.ResponseWriter, _ *http.Request) {
				if n.Add(1)%int64(c.every) == 0 {
					if c.code == 200 {
						time.Sleep(600 * time.Millisecond)
					}
					w.WriteHeader(c.code)
				}
			}, load.Target{Method: "GET", URL: "/"})
			cfg.Rate, cfg.Duration = 1000, int64(2*time.Second)
			cfg.GiveUp = &load.GiveUp{Limit: int64(500 * time.Millisecond), Allowed: 20}
			s := run(cfg, 200, 2)
			bad := s.LatencyMs["p99"] >= 500 || float64(s.Requests-s.Success) > 0.01*float64(s.Requests)
			if stopped := s.StoppedS > 0; stopped != c.stops || bad != c.stops {
				t.Errorf("%+v: %+v", c, s)
			}
			if c.stops && (s.StoppedS > 1.8 || s.Requests > 1900) || !c.stops && s.Requests != 2000 {
				t.Errorf("%+v: stopped after %v s and %d requests", c, s.StoppedS, s.Requests)
			}
		}
	})
}
