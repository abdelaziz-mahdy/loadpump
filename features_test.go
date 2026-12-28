package main

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var quiet = log.New(io.Discard, "", 0)

func TestStages(t *testing.T) {
	p, err := parseStages("2s:100, 3s:100,2s:0,1s:0,1s:50", 0)
	if err != nil {
		t.Fatal(err)
	}
	if p.peak() != 100 || p.length() != int64(9*time.Second) {
		t.Fatal(p.peak(), p.length())
	}
	// 100 climbing, 300 level, 100 falling, none, 25 climbing.
	for n, want := range map[float64]float64{0: 0, 25: 1, 100: 2, 250: 3.5, 400: 5, 475: 6, 500: 8, 506.25: 8.5, 525: 9, 9999: 9} {
		if got := float64(p.at(n)) / 1e9; math.Abs(got-want) > 1e-6 {
			t.Errorf("request %v at %v s, want %v", n, got, want)
		}
	}
	for n := range 525 {
		if p.at(float64(n)) > p.at(float64(n+1)) {
			t.Fatalf("request %d is due after the next", n)
		}
	}
	for _, bad := range []string{"", "10", "1s", "1s:-1", "0s:5", "1s:0", "x:5", "1s:NaN", "1s:Inf"} {
		if _, err := parseStages(bad, 0); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestStagesAreSent(t *testing.T) {
	both(t, func(t *testing.T, run engineFunc) {
		cfg := serve(t, func(http.ResponseWriter, *http.Request) {}, target{Method: "GET", URL: "/"})
		cfg.plan, _ = parseStages("1s:1000,1s:1000,1s:0", 0)
		cfg.rate, cfg.duration = cfg.plan.peak(), cfg.plan.length()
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
		cfg := config{targets: []target{{Method: "GET", URL: srv.URL}}, streams: 1, rate: 500,
			duration: int64(time.Second), timeout: int64(time.Second)}
		if why, err := prepare(&cfg); err != nil || why != noFast {
			t.Fatal(why, err)
		}
		if s := run(cfg, 50, 2); s.Success != 500 {
			t.Fatalf("%+v", s)
		}
	})
}

func TestLive(t *testing.T) {
	both(t, func(t *testing.T, run engineFunc) {
		var out bytes.Buffer
		cfg := serve(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(500) }, target{Method: "GET", URL: "/"})
		cfg.rate, cfg.duration, cfg.live = 1000, int64(2500*time.Millisecond), &out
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
			for name, run := range map[string]engineFunc{"fast": fast, "general": general} {
				if name == "fast" && noFast != "" {
					continue
				}
				conns.Store(0)
				cfg := config{targets: []target{{Method: "POST", URL: srv.URL + "/n", Body: []byte("note"), Header: map[string][]string{"X-A": {"b"}}}},
					http2: http2, streams: 1, rate: 1000, duration: int64(time.Second), timeout: int64(5 * time.Second), insecure: true}
				if why, err := prepare(&cfg); why != noFast || err != nil {
					t.Fatal("the wrong engine took it:", why, err)
				}
				s := run(cfg, 20, 2)
				if s.Success != 1000 || wrong.Load() != 0 || conns.Load() > 20 || s.BytesIn < 1000*40 {
					t.Fatalf("%s: wrong %d, connections %d, %+v", name, wrong.Load(), conns.Load(), s)
				}
				cfg.rate, cfg.duration = 0, int64(300*time.Millisecond)
				if s := run(cfg, 20, 2); s.Success != s.Requests || s.Success < 200 {
					t.Fatalf("%s, closed loop: %+v", name, s)
				}
				cfg.insecure, cfg.rate = false, 100
				if cfg.tls != nil {
					cfg.tls.InsecureSkipVerify = false
				}
				if s := run(cfg, 20, 2); s.Success != 0 || s.Requests != 30 {
					t.Fatalf("%s trusted a certificate it should not: %+v", name, s)
				}
			}
		})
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
		cfg := config{targets: []target{{Method: "POST", URL: srv.URL}}, streams: 1, rate: 400, needle: []byte("good"),
			duration: int64(time.Second), timeout: int64(5 * time.Second), insecure: true}
		if _, err := prepare(&cfg); err != nil {
			t.Fatal(err)
		}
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
		cfg := config{targets: []target{{Method: "GET", URL: "https://" + l.Addr().String()}}, streams: 1, rate: 20,
			duration: int64(500 * time.Millisecond), timeout: int64(300 * time.Millisecond)}
		if _, err := prepare(&cfg); err != nil {
			t.Fatal(err)
		}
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
	cfg := config{targets: []target{{Method: "GET", URL: srv.URL}}, http2: true, streams: 10,
		duration: int64(time.Second), timeout: int64(5 * time.Second), insecure: true}
	both(t, func(t *testing.T, run engineFunc) {
		most.Store(0)
		conns.Store(0)
		if _, err := prepare(&cfg); err != nil {
			t.Fatal(err)
		}
		s := run(cfg, 4, 2)
		if s.Success != s.Requests || most.Load() != 40 || conns.Load() != 4 || s.Connections != 4 {
			t.Fatalf("at once %d, connections %d, %+v", most.Load(), conns.Load(), s)
		}
	})
}

func TestPlainHTTP2(t *testing.T) {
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
	cfg := config{targets: []target{{Method: "GET", URL: srv.URL}}, http2: true, streams: 1, rate: 500,
		duration: int64(time.Second), timeout: int64(time.Second)}
	both(t, func(t *testing.T, run engineFunc) {
		if _, err := prepare(&cfg); err != nil {
			t.Fatal(err)
		}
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
	cfg := config{targets: []target{{Method: "GET", URL: srv.URL}}, http2: true, streams: 1, rate: 50, insecure: true,
		duration: int64(time.Second), timeout: int64(time.Second)}
	both(t, func(t *testing.T, run engineFunc) {
		if _, err := prepare(&cfg); err != nil {
			t.Fatal(err)
		}
		if s := run(cfg, 10, 2); s.Success != 0 || s.Requests != 50 || len(s.Errors) > 2 {
			t.Fatalf("%+v", s)
		}
	})
}

func TestTwoHosts(t *testing.T) {
	var a, b atomic.Int64
	one := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { a.Add(1) }))
	defer one.Close()
	two := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { b.Add(1) }))
	defer two.Close()
	cfg := config{targets: []target{{Method: "GET", URL: one.URL}, {Method: "GET", URL: two.URL}}, streams: 1, rate: 500,
		duration: int64(time.Second), timeout: int64(time.Second)}
	if why, _ := prepare(&cfg); why == "" {
		t.Fatal("the fast engine took two hosts")
	}
	if s := general(cfg, 20, 2); s.Success != 500 || a.Load() != 250 || b.Load() != 250 {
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

func flowConfig(t *testing.T, text string) config {
	cfg := config{streams: 1, duration: int64(time.Second), timeout: int64(time.Second)}
	if err := loadFlow(strings.NewReader(text), &cfg); err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestFlow(t *testing.T) {
	for _, rate := range []float64{0, 200} {
		srv, logins, users := shop(t)
		cfg := flowConfig(t, strings.ReplaceAll(shopFlow, "HOST", srv.URL))
		cfg.rate = rate
		s := general(cfg, 10, 2)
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
		cfg.rate, cfg.duration = 100, int64(200*time.Millisecond)
		s := general(cfg, 10, 2)
		if s.Errors[want] != 20 || s.Success != 0 || s.Flow.Failed != 20 || s.Flow.Steps[1].Requests != 0 {
			t.Errorf("%s: %+v %+v", want, s, s.Flow)
		}
	}
}

func TestRejectsBadFlows(t *testing.T) {
	for _, bad := range []string{
		`{"url":"http://a/{{token}}"}`,
		`{"url":"http://a/","sav":{"a":"b"}}`,
		`{"url":"http://a/","wait":"5"}`,
		`{"url":"http://a/","once":true}`,
		`{"url":"/a"}`,
		`{"url":"http://a/","json":{},"form":{}}`,
		`{"url":"http://a/{{user"}`,
		"",
	} {
		if loadFlow(strings.NewReader(bad), &config{}) == nil {
			t.Errorf("accepted %q", bad)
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
			}, target{Method: "GET", URL: "/"})
			cfg.rate, cfg.duration = 1000, int64(2*time.Second)
			cfg.giveUp = &giveUp{limit: int64(500 * time.Millisecond), allowed: 20}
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
