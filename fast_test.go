//go:build linux || darwin

package main

import (
	"net/http"
	"syscall"
	"testing"
	"time"
)

// Out of sockets: the same, without recursing until the stack is gone.
func TestNoSockets(t *testing.T) {
	cfg := serve(t, func(http.ResponseWriter, *http.Request) {}, target{Method: "GET", URL: "/"})
	var old syscall.Rlimit
	syscall.Getrlimit(syscall.RLIMIT_NOFILE, &old)
	low := old
	low.Cur = 12
	syscall.Setrlimit(syscall.RLIMIT_NOFILE, &low)
	defer syscall.Setrlimit(syscall.RLIMIT_NOFILE, &old)
	cfg.duration = int64(300 * time.Millisecond)
	s := must(t, fast)(cfg, 64, 1)
	if s.Success == s.Requests {
		t.Fatalf("expected failures: %+v", s)
	}
}
