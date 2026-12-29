//go:build linux || darwin

package tests

import (
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/abdelaziz-mahdy/loadpump/internal/fast"
	"github.com/abdelaziz-mahdy/loadpump/internal/load"
)

// Out of sockets: the same, without recursing until the stack is gone.
func TestNoSockets(t *testing.T) {
	cfg := serve(t, func(http.ResponseWriter, *http.Request) {}, load.Target{Method: "GET", URL: "/"})
	var old syscall.Rlimit
	syscall.Getrlimit(syscall.RLIMIT_NOFILE, &old)
	low := old
	low.Cur = 12
	syscall.Setrlimit(syscall.RLIMIT_NOFILE, &low)
	defer syscall.Setrlimit(syscall.RLIMIT_NOFILE, &old)
	cfg.Duration = int64(300 * time.Millisecond)
	s := must(t, fast.Run)(cfg, 64, 1)
	if s.Success == s.Requests {
		t.Fatalf("expected failures: %+v", s)
	}
}

// A server that takes four connections and then none for a while: the system
// drops what does not fit its list of new ones, and tries again a second
// later. Requests go out on connections that come free meanwhile.
func TestTakesOver(t *testing.T) {
	exact(t)
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	f := os.NewFile(uintptr(fd), "listener")
	if err := errors.Join(syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}), syscall.Listen(fd, 1)); err != nil {
		t.Fatal(err)
	}
	l, err := net.FileListener(f)
	f.Close()
	if err != nil {
		t.Fatal(err)
	}
	var n atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		if n.Add(1)%20 < 5 {
			time.Sleep(25 * time.Millisecond) // five in a row: more than it has connections
		}
	}))
	srv.Listener.Close()
	srv.Listener = &fullListener{Listener: l}
	srv.Start()
	defer srv.Close()
	cfg := load.Config{Targets: []load.Target{{Method: "GET", URL: srv.URL}}, Streams: 1, Rate: 400,
		Duration: int64(time.Second), Timeout: int64(5 * time.Second)}
	s := must(t, fast.Run)(cfg, 200, 1)
	if s.Success != 400 || s.LatencyMs["p90"] > 200 {
		t.Fatalf("%+v", s)
	}
}

// fullListener takes four connections at once, and the next after two seconds.
type fullListener struct {
	net.Listener
	n int
}

func (l *fullListener) Accept() (net.Conn, error) {
	if l.n++; l.n == 5 {
		time.Sleep(2 * time.Second)
	}
	return l.Listener.Accept()
}
