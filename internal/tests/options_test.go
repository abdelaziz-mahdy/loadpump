package tests

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abdelaziz-mahdy/loadpump/internal/general"
	"github.com/abdelaziz-mahdy/loadpump/internal/load"
)

// counting is a server that counts its requests and connections.
func counting(t *testing.T, tls bool, h http.HandlerFunc) (srv *httptest.Server, reqs, conns *atomic.Int64) {
	reqs, conns = new(atomic.Int64), new(atomic.Int64)
	srv = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqs.Add(1)
		h(w, r)
	}))
	srv.Config.ErrorLog = quiet
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	if tls {
		srv.StartTLS()
	} else {
		srv.Start()
	}
	t.Cleanup(srv.Close)
	return srv, reqs, conns
}

func nothing(http.ResponseWriter, *http.Request) {}

func get(url string) load.Config {
	return load.Config{Targets: []load.Target{{Method: "GET", URL: url}}, Streams: 1,
		Duration: int64(time.Second), Timeout: int64(5 * time.Second)}
}

// -n sends that many, no more and no fewer, also when some fail.
func TestOptionNumber(t *testing.T) {
	both(t, func(t *testing.T, run engineFunc) {
		var n atomic.Int64
		srv, reqs, _ := counting(t, false, func(http.ResponseWriter, *http.Request) {
			if n.Add(1)%10 == 0 {
				panic(http.ErrAbortHandler)
			}
		})
		for _, want := range []int{1, 3, 1007} {
			n.Store(0)
			reqs.Store(0)
			cfg := get(srv.URL)
			cfg.Targets[0].Method = "POST" // never sent twice
			cfg.Requests, cfg.Duration = want, 1<<62
			if s := run(cfg, 64, 4); s.Requests != want || int(reqs.Load()) != want || s.Success != want-want/10 {
				t.Fatalf("%d: the server got %d, %+v", want, reqs.Load(), s)
			}
		}
	})
}

func TestOptionNoKeepAlive(t *testing.T) {
	for _, tls := range []bool{false, true} {
		both(t, func(t *testing.T, run engineFunc) {
			srv, _, conns := counting(t, tls, nothing)
			cfg := get(srv.URL)
			cfg.Rate, cfg.NoKeepAlive, cfg.Insecure = 200, true, true
			if s := run(cfg, 20, 2); s.Success != 200 || conns.Load() != 200 {
				t.Fatalf("tls %v: %d connections, %+v", tls, conns.Load(), s)
			}
		})
	}
}

func TestOptionConnectTo(t *testing.T) {
	both(t, func(t *testing.T, run engineFunc) {
		var wrong atomic.Int64
		check := func(_ http.ResponseWriter, r *http.Request) {
			if r.Host != "shop.example:81" {
				wrong.Add(1)
			}
		}
		srv, _, _ := counting(t, false, check)
		dir, err := os.MkdirTemp("", "lp") // t.TempDir is too long a name for a socket
		if err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(dir)
		path := filepath.Join(dir, "s")
		l, err := net.Listen("unix", path)
		if err != nil {
			t.Skip("no unix sockets here:", err)
		}
		local := httptest.NewUnstartedServer(http.HandlerFunc(check))
		local.Listener.Close()
		local.Listener = l
		local.Start()
		defer local.Close()
		for _, to := range []string{strings.TrimPrefix(srv.URL, "http://"), "unix:" + path} {
			cfg := get("http://shop.example:81/")
			cfg.Rate, cfg.ConnectTo = 200, to
			if s := run(cfg, 20, 2); s.Success != 200 || wrong.Load() != 0 {
				t.Fatalf("%s: wrong %d, %+v", to, wrong.Load(), s)
			}
		}
	})
}

// The server's certificate is checked against ours, and ours by the server.
func TestOptionCerts(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(nothing))
	srv.Config.ErrorLog = quiet
	srv.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert}
	srv.StartTLS()
	defer srv.Close()
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	both(t, func(t *testing.T, run engineFunc) {
		cfg := get(srv.URL)
		cfg.Rate, cfg.Roots, cfg.Certs = 100, roots, srv.TLS.Certificates
		if s := run(cfg, 10, 2); s.Success != 100 {
			t.Fatalf("%+v", s)
		}
		cfg.Certs = nil
		if s := run(cfg, 10, 2); s.Success != 0 {
			t.Fatalf("got in without a certificate: %+v", s)
		}
	})
}

func TestOptionRedirects(t *testing.T) {
	srv, _, _ := counting(t, false, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/a":
			http.SetCookie(w, &http.Cookie{Name: "c", Value: "1"})
			http.Redirect(w, r, "/b", http.StatusFound)
		case "/b":
			http.Redirect(w, r, "/c", http.StatusFound)
		case "/c":
			if c, _ := r.Cookie("c"); c != nil {
				fmt.Fprint(w, "with cookie")
			}
		}
	})
	for follow, code := range map[int]string{0: "302", 1: "302", 2: "200"} {
		cfg := get(srv.URL + "/a")
		cfg.Rate, cfg.Redirects = 100, follow
		if s := must(t, general.Run)(cfg, 10, 2); s.Success != 100 || s.Codes[code] != 100 {
			t.Fatalf("%d: %+v", follow, s)
		}
	}
	cfg := flowConfig(t, `{"url":"`+srv.URL+`/a","contains":"with cookie"}`)
	cfg.Rate, cfg.Redirects = 100, 5
	if s := must(t, general.Run)(cfg, 10, 2); s.Success != 100 {
		t.Fatalf("%+v", s)
	}
}

func TestOptionProxy(t *testing.T) {
	var through atomic.Int64
	forward := &httputil.ReverseProxy{Rewrite: func(*httputil.ProxyRequest) {}}
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		through.Add(1)
		if r.Method != "CONNECT" {
			forward.ServeHTTP(w, r)
			return
		}
		to, err := net.Dial("tcp", r.Host)
		if err != nil {
			w.WriteHeader(502)
			return
		}
		w.WriteHeader(200)
		from, _, _ := http.NewResponseController(w).Hijack()
		go func() { io.Copy(to, from); to.Close() }()
		io.Copy(from, to)
		from.Close()
	}))
	defer proxy.Close()
	for _, tls := range []bool{false, true} {
		srv, reqs, _ := counting(t, tls, nothing)
		cfg := get(srv.URL)
		cfg.Rate, cfg.Insecure = 100, true
		cfg.Proxy, _ = url.Parse(proxy.URL)
		through.Store(0)
		if s := must(t, general.Run)(cfg, 5, 2); s.Success != 100 || reqs.Load() != 100 || through.Load() == 0 {
			t.Fatalf("tls %v: %d through the proxy, %+v", tls, through.Load(), s)
		}
	}
}

func TestOptionData(t *testing.T) {
	var wrong atomic.Int64
	srv, _, _ := counting(t, false, func(_ http.ResponseWriter, r *http.Request) {
		if q := r.URL.Query(); q.Get("n")+q.Get("p") != "ann1" && q.Get("n")+q.Get("p") != "bob&2" {
			wrong.Add(1)
		}
	})
	cfg := load.Config{Streams: 1, Rate: 100, Duration: int64(time.Second), Timeout: int64(time.Second)}
	if err := load.ReadData(strings.NewReader(`{"n":"ann","p.x":1}`+"\n\n"+`{"n":"bob&","p.x":2}`), &cfg); err != nil {
		t.Fatal(err)
	}
	if err := load.ReadFlow(strings.NewReader(`{"url":"`+srv.URL+`/?n={{n}}&p={{p.x}}"}`), &cfg); err != nil {
		t.Fatal(err)
	}
	if s := must(t, general.Run)(cfg, 5, 2); s.Success != 100 || wrong.Load() != 0 {
		t.Fatalf("wrong %d, %+v", wrong.Load(), s)
	}
}
