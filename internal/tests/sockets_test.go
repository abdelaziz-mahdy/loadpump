//go:build linux || darwin

package tests

import (
	"net/http"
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
