//go:build linux

package main

import (
	"bytes"
	"compress/gzip"
	"io"
	"runtime"
	"syscall"
	"time"
	"unsafe"
)

const (
	idle = iota
	connecting
	waiting // request sent, reply not complete
	closed
)

type conn struct {
	fd    int
	state int
	req   int   // index into the request list
	due   int64 // when the request should have gone out
	sent  int64 // when it did
	used  bool  // has answered at least once
	retry bool
	r     reply
}

type second struct {
	ok uint32
	h  hist
}

type config struct {
	addr     syscall.SockaddrInet4
	reqs     [][]byte
	isGet    []bool
	rate     float64 // of all workers together; 0 = closed loop
	conns    int     // this worker's: exact in a closed loop, the most in an open one
	workers  int
	duration int64
	timeout  int64
	needle   []byte
}

// worker is one thread: its own epoll, connections and counters, so threads
// share nothing while the load runs.
type worker struct {
	*config
	id    int
	epfd  int
	conns []*conn
	free  []int // idle connections, last used first
	begin time.Time
	start int64
	next  int // requests taken from the schedule so far
	busy  int
	owed  int // closed loop: requests to send after a failure
	buf   []byte

	lat, lag  hist // from when it was due; and how late it was sent
	per       []*second
	codes     [600]int
	errs      map[string]int
	requests  int
	success   int
	rpcFailed int
	in, out   int64
	last      int64
	unsent    int
}

func (w *worker) now() int64 { return int64(time.Since(w.begin)) }

func raw(trap, a, b, c uintptr) (int, syscall.Errno) {
	for {
		n, _, e := syscall.RawSyscall(trap, a, b, c)
		if e != syscall.EINTR {
			return int(n), e
		}
	}
}

func (w *worker) run() {
	runtime.LockOSThread()
	const setTimerSlack = 29 // wake when asked, not up to 50 us later
	syscall.RawSyscall(syscall.SYS_PRCTL, setTimerSlack, 1, 0)
	w.buf = make([]byte, 256<<10)
	w.errs = map[string]int{}
	var err error
	if w.epfd, err = syscall.EpollCreate1(0); err != nil {
		panic(err)
	}
	events := make([]syscall.EpollEvent, 512)
	end := w.start + w.duration
	if w.rate == 0 {
		for w.now() < w.start {
			time.Sleep(time.Millisecond)
		}
		for range w.config.conns {
			w.send(w.now())
		}
	}
	sweep := w.start
	over := false
	n := 0 // how many connections had news at the last look
	for {
		now := w.now()
		wait := nap
		if w.rate > 0 && !over {
			// The pass that finds the time up still sends what came due
			// since the last one, on whatever connections are left.
			over = now >= end
			for {
				due := w.due(w.next)
				if due >= end {
					wait = min(wait, max(end-now, 0))
					break
				}
				if due > now {
					wait = min(wait, due-now)
					break
				}
				if len(w.free) == 0 && w.busy >= w.config.conns {
					break // all in use: fall behind, and send fewer
				}
				w.send(due)
			}
		}
		if now >= end && w.busy == 0 && (over || w.rate == 0) {
			break
		}
		if now-sweep > int64(100*time.Millisecond) {
			sweep = now
			for i, c := range w.conns {
				if (c.state == waiting || c.state == connecting) && now-c.sent > w.timeout {
					w.fail(i, "timeout")
				}
			}
		}
		// A failure is made up for here, not where it happened: if every new
		// connection fails at once, sending from there would never return.
		for range w.owed {
			if now >= end {
				break
			}
			w.owed--
			w.send(now)
		}
		// Only nap when the last look found nothing: replies that come back
		// faster than a nap would otherwise wait for the end of one.
		if n == 0 && (w.owed == 0 || now >= end) {
			sleep(wait)
		}
		n = w.poll(events)
		for _, ev := range events[:n] {
			w.event(int(ev.Fd), ev.Events)
		}
	}
	for w.rate > 0 && w.due(w.next) < end {
		w.next++
		w.unsent++
	}
	for _, c := range w.conns {
		if c.state != closed {
			syscall.Close(c.fd)
		}
	}
	syscall.Close(w.epfd)
}

// due is when this worker's i-th request should go out. The workers take
// turns, so together they send at an even rate.
func (w *worker) due(i int) int64 {
	return w.start + int64(float64(i*w.workers+w.id)*1e9/w.rate)
}

// nap is the longest a thread sleeps before it looks for replies again.
//
// It sleeps on its own timer, never in epoll. A thread that waits in epoll is
// woken by the reply, and the kernel does that work on the core that sent it:
// the server's, when both run on one machine. That made servers look up to 40%
// slower than they are. Asking epoll without a pause is no better, as the
// server's core then has to wait for its lock.
const nap = int64(20 * time.Microsecond)

func sleep(ns int64) {
	if ns <= 0 {
		return
	}
	ts := syscall.NsecToTimespec(ns)
	syscall.RawSyscall(syscall.SYS_NANOSLEEP, uintptr(unsafe.Pointer(&ts)), 0, 0)
}

// poll returns the connections that have something to say, without waiting.
func (w *worker) poll(events []syscall.EpollEvent) int {
	n, _, e := syscall.RawSyscall6(syscall.SYS_EPOLL_PWAIT, uintptr(w.epfd), uintptr(unsafe.Pointer(&events[0])),
		uintptr(len(events)), 0, 0, 0)
	if e == syscall.EINTR {
		return 0
	}
	if e != 0 {
		panic("epoll_pwait: " + e.Error())
	}
	return int(n)
}

// send puts the next request on an idle connection, or on a new one.
func (w *worker) send(due int64) {
	req := (w.next*w.workers + w.id) % len(w.reqs)
	w.next++
	w.busy++
	i := -1
	if n := len(w.free); n > 0 {
		i = w.free[n-1]
		w.free = w.free[:n-1]
	} else {
		for j := len(w.conns) - 1; j >= 0 && len(w.conns) >= w.config.conns; j-- {
			if w.conns[j].state == closed {
				i = j
				break
			}
		}
		if i < 0 {
			i = len(w.conns)
			w.conns = append(w.conns, &conn{state: closed, r: reply{keep: len(w.needle) > 0}})
		}
	}
	c := w.conns[i]
	c.req, c.due, c.sent, c.retry = req, due, w.now(), false
	if c.state == idle {
		w.write(i)
	} else {
		w.dial(i)
	}
}

func (w *worker) dial(i int) {
	c := w.conns[i]
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_NONBLOCK|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		c.state = closed
		w.fail(i, "socket: "+err.Error())
		return
	}
	syscall.SetsockoptInt(fd, syscall.IPPROTO_TCP, syscall.TCP_NODELAY, 1)
	c.fd, c.state, c.used = fd, connecting, false
	if err := syscall.Connect(fd, &w.addr); err != nil && err != syscall.EINPROGRESS {
		w.fail(i, "connect: "+err.Error())
		return
	}
	ev := syscall.EpollEvent{Events: syscall.EPOLLOUT, Fd: int32(i)}
	if err := syscall.EpollCtl(w.epfd, syscall.EPOLL_CTL_ADD, fd, &ev); err != nil {
		w.fail(i, "epoll: "+err.Error())
	}
}

func (w *worker) write(i int) {
	c := w.conns[i]
	c.r.reset()
	c.state = waiting
	b := w.reqs[c.req]
	n, e := raw(syscall.SYS_WRITE, uintptr(c.fd), uintptr(unsafe.Pointer(&b[0])), uintptr(len(b)))
	if e != 0 {
		w.lost(i, "write: "+e.Error())
	} else if n < len(b) {
		// One small request a connection never fills an empty send buffer.
		w.fail(i, "short write")
	} else {
		w.out += int64(n)
	}
}

func (w *worker) event(i int, what uint32) {
	c := w.conns[i]
	switch c.state {
	case connecting:
		if e, err := syscall.GetsockoptInt(c.fd, syscall.SOL_SOCKET, syscall.SO_ERROR); err != nil || e != 0 {
			w.fail(i, "connect: "+syscall.Errno(e).Error())
			return
		}
		ev := syscall.EpollEvent{Events: syscall.EPOLLIN, Fd: int32(i)}
		syscall.EpollCtl(w.epfd, syscall.EPOLL_CTL_MOD, c.fd, &ev)
		w.write(i)
	case waiting:
		n, e := raw(syscall.SYS_READ, uintptr(c.fd), uintptr(unsafe.Pointer(&w.buf[0])), uintptr(len(w.buf)))
		switch {
		case e == syscall.EAGAIN:
		case e != 0:
			w.lost(i, "read: "+e.Error())
		case n == 0 && c.r.state == inClose:
			c.r.state = done
			w.finish(i)
		case n == 0:
			w.lost(i, "connection closed before the reply ended")
		default:
			if err := c.r.feed(w.buf[:n]); err != nil {
				w.fail(i, err.Error())
			} else if c.r.state == done {
				w.finish(i)
			}
		}
	case idle:
		// The server closed a connection between requests, which it may.
		w.drop(i)
		for j, f := range w.free {
			if f == i {
				w.free = append(w.free[:j], w.free[j+1:]...)
				break
			}
		}
	}
}

// lost is a connection that died with a request on it. As browsers and Go's
// client do, a GET is sent once more if the connection was reused and nothing
// came back: the server had closed it before it saw the request.
func (w *worker) lost(i int, why string) {
	c := w.conns[i]
	if c.used && !c.retry && c.r.size == 0 && w.isGet[c.req] {
		c.retry = true
		w.drop(i)
		w.dial(i)
		return
	}
	w.fail(i, why)
}

func (w *worker) drop(i int) {
	c := w.conns[i]
	if c.state != closed {
		syscall.Close(c.fd)
		c.state = closed
	}
}

func (w *worker) fail(i int, why string) {
	c := w.conns[i]
	w.drop(i)
	w.errs[why]++
	c.r.code = 0
	w.record(c, false)
	if w.rate == 0 {
		w.owed++
	}
}

func (w *worker) finish(i int) {
	c := w.conns[i]
	c.used = true
	ok := c.r.code >= 200 && c.r.code < 400
	if ok && len(w.needle) > 0 && c.r.code < 300 && !bytes.Contains(plain(c.r.body), w.needle) {
		w.rpcFailed++
	}
	w.in += c.r.size
	w.record(c, ok)
	if c.r.close {
		w.drop(i)
	} else {
		c.state = idle
		w.free = append(w.free, i)
	}
	if w.rate == 0 {
		if now := w.now(); now < w.start+w.duration {
			w.send(now)
		}
	}
}

func (w *worker) record(c *conn, ok bool) {
	now := w.now()
	w.busy--
	w.requests++
	w.codes[min(c.r.code, 599)]++
	if ok {
		w.success++
	}
	w.last = max(w.last, now)
	w.lat.add(now - c.due)
	w.lag.add(c.sent - c.due)
	s := int((c.due - w.start) / int64(time.Second))
	for len(w.per) <= s {
		w.per = append(w.per, &second{})
	}
	w.per[s].h.add(now - c.due)
	if ok {
		w.per[s].ok++
	}
}

// plain is the body as the app meant it: unpacked when it is gzip.
func plain(b []byte) []byte {
	if len(b) < 2 || b[0] != 0x1f || b[1] != 0x8b {
		return b
	}
	zr, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		return b
	}
	out, err := io.ReadAll(zr)
	if err != nil {
		return b
	}
	return out
}
