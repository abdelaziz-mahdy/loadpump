//go:build linux || darwin

// Package fast is the engine that costs least. It sends HTTP/1.1 and HTTP/2 to
// one host, on Linux and macOS.
package fast

import (
	"bytes"
	"crypto/tls"
	"maps"
	"math"
	"net"
	"net/url"
	"runtime"
	"runtime/debug"
	"sync"
	"syscall"
	"time"

	"github.com/abdelaziz-mahdy/loadpump/internal/load"
	"github.com/abdelaziz-mahdy/loadpump/internal/pause"
)

const (
	idle = iota
	connecting
	shaking // up, with a TLS handshake going on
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
	tls   *tls.Conn // nil = plain HTTP
	sock  *sock     // under tls
}

const Missing = ""

// setup is a config made ready to send.
type setup struct {
	load.Config
	addr    net.Addr
	tls     *tls.Config // nil = plain HTTP
	reqs    [][]byte
	reqs2   []*h2Request // in place of reqs with http2
	isGet   []bool
	conns   int // this worker's: exact in a closed loop, the most in an open one
	workers int
	quota   int // of cfg.Requests, this worker's share
}

func prepare(cfg load.Config) (*setup, error) {
	s := &setup{Config: cfg}
	var first *url.URL
	for _, t := range cfg.Targets {
		u, err := load.CheckURL(t.URL)
		if err != nil {
			return nil, err
		}
		if first == nil {
			first = u
		}
		if cfg.Http2 {
			s.reqs2 = append(s.reqs2, wire2(t, u))
		} else {
			if cfg.NoKeepAlive {
				t.Header = maps.Clone(t.Header)
				if t.Header == nil {
					t.Header = map[string][]string{}
				}
				t.Header["Connection"] = []string{"close"}
			}
			s.reqs = append(s.reqs, wire(t, u))
		}
		s.isGet = append(s.isGet, t.Method == "GET")
	}
	port := first.Port()
	if port == "" {
		port = "80"
		if first.Scheme == "https" {
			port = "443"
		}
	}
	if first.Scheme == "https" {
		proto := "http/1.1"
		if cfg.Http2 {
			proto = "h2"
		}
		s.tls = cfg.TLS(first.Hostname())
		s.tls.NextProtos = []string{proto}
	}
	network, to := cfg.Dial(net.JoinHostPort(first.Hostname(), port))
	var err error
	if network == "unix" {
		s.addr = &net.UnixAddr{Name: to}
	} else {
		s.addr, err = net.ResolveTCPAddr(network, to)
	}
	return s, err
}

// Run is the engine for one host. Each thread has its own
// poller and connections, requests are built once up front, and replies are
// parsed only as far as the result needs.
func Run(config load.Config, conns, workers int) (load.Summary, error) {
	cfg, err := prepare(config)
	if err != nil {
		return load.Summary{}, err
	}
	// The run allocates next to nothing, and threads that sit in raw system
	// calls would hold up a collection.
	runtime.GC()
	if cfg.Requests > 0 {
		conns = min(conns, cfg.Requests)
	}
	if workers == 0 {
		workers = threads(cfg.Rate)
	}
	workers = max(1, min(workers, conns))
	if cfg.tls == nil {
		defer debug.SetGCPercent(debug.SetGCPercent(-1))
		runtime.GOMAXPROCS(workers + 1)
	} else {
		runtime.GOMAXPROCS(workers + runtime.NumCPU()) // the rest is for the handshakes
	}
	cfg.workers = workers
	begin := time.Now()
	ws := make([]*worker, workers)
	all := make([]*load.Stats, workers)
	var l *load.Live
	if cfg.Live != nil {
		l = load.Watch(cfg.Live, workers, cfg.Rate, nil)
		defer l.Finish()
	}
	var wg sync.WaitGroup
	for i := range ws {
		c := *cfg
		c.conns = share(conns, workers, i) * cfg.Streams
		c.quota = share(cfg.Requests, workers, i)
		ws[i] = &worker{setup: &c, id: i, begin: begin}
		all[i] = &ws[i].Stats
		all[i].Start = int64(20 * time.Millisecond)
		if l != nil {
			ws[i].view = l.Views[i]
		}
		wg.Go(ws[i].run)
	}
	wg.Wait()
	s := load.Summarize(all)
	s.Engine = "fast"
	s.Stopped(cfg.GiveUp, all[0].Start)
	for _, w := range ws {
		if cfg.Http2 {
			s.Connections += len(w.h2.home)
		} else {
			s.Connections += len(w.conns)
		}
	}
	return s, nil
}

// threads is how many a rate needs. Each looks for replies all the time, so
// one too many costs processor time and makes no number better. One can send
// over 100,000 requests a second, so this leaves it mostly idle.
func threads(rate float64) int {
	n := runtime.NumCPU()
	if rate > 0 {
		n = min(n, int(math.Ceil(rate/25_000)))
	}
	return n
}

func share(total, workers, id int) int {
	n := total / workers
	if id < total%workers {
		n++
	}
	return n
}

// sockaddr is a as the connect call takes it.
func sockaddr(to net.Addr) (syscall.Sockaddr, int) {
	if u, ok := to.(*net.UnixAddr); ok {
		return &syscall.SockaddrUnix{Name: u.Name}, syscall.AF_UNIX
	}
	a := to.(*net.TCPAddr)
	if ip := a.IP.To4(); ip != nil {
		return &syscall.SockaddrInet4{Port: a.Port, Addr: [4]byte(ip)}, syscall.AF_INET
	}
	zone := uint32(0)
	if i, err := net.InterfaceByName(a.Zone); err == nil {
		zone = uint32(i.Index)
	}
	return &syscall.SockaddrInet6{Port: a.Port, Addr: [16]byte(a.IP.To16()), ZoneId: zone}, syscall.AF_INET6
}

// worker is one thread: its own poller, connections and counters, so threads
// share nothing while the load runs.
type worker struct {
	*setup
	load.Stats
	poller
	to     syscall.Sockaddr
	family int
	view   *load.View // for -live
	had    load.Seen  // by -give-up-over
	shaken shaken
	h2     h2
	id     int
	conns  []*conn
	free   []int // idle connections, last used first
	begin  time.Time
	next   int // requests taken from the schedule so far
	busy   int
	owed   int // closed loop: requests to send after a failure
	buf    []byte
}

func (w *worker) now() int64 { return int64(time.Since(w.begin)) }

func (w *worker) run() {
	runtime.LockOSThread()
	w.buf = make([]byte, 256<<10)
	w.Errs = map[string]int{}
	if err := w.open(); err != nil {
		panic(err)
	}
	w.to, w.family = sockaddr(w.addr)
	w.h2.hello = h2Hello()
	end := w.Start + w.Duration
	if w.Rate == 0 {
		for w.now() < w.Start {
			time.Sleep(time.Millisecond)
		}
		for range w.setup.conns {
			if w.more() {
				w.send(w.now())
			}
		}
	}
	sweep := w.Start
	over := false
	n := 0 // how many connections had news at the last look
	for {
		now := w.now()
		wait := nap
		if w.Rate > 0 && !over {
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
				if len(w.free) == 0 && w.busy >= w.setup.conns {
					break // all in use: fall behind, and send fewer
				}
				w.send(due)
			}
		}
		if !w.more() {
			end = min(end, now)
		}
		if now >= end && w.busy == 0 && (over || w.Rate == 0) {
			break
		}
		if now-sweep > int64(100*time.Millisecond) {
			sweep = now
			if w.view != nil {
				w.view.Put(&w.Stats)
			}
			if w.GiveUp.Check(&w.Stats, &w.had, now) && now < end {
				end, over = now, true
			}
			if w.Http2 {
				w.h2Sweep(now)
			}
			for i, c := range w.conns {
				if (c.state == waiting || c.state == connecting) && now-c.sent > w.Timeout {
					if w.Http2 {
						w.h2Cancel(i)
					}
					w.fail(i, "timeout")
				}
			}
		}
		// A failure is made up for here, not where it happened: if every new
		// connection fails at once, sending from there would never return.
		for range w.owed {
			if now >= end || !w.more() {
				break
			}
			w.owed--
			w.send(now)
		}
		if w.Http2 {
			w.h2Flush()
		}
		// Only nap when the last look found nothing: replies that come back
		// faster than a nap would otherwise wait for the end of one.
		if n == 0 && (w.owed == 0 || now >= end) {
			pause.For(wait)
		}
		if w.tls != nil && w.shaken.n.Load() > 0 {
			w.pickUp()
		}
		n = w.look()
		for k := range n {
			if i := w.poller.conn(k); w.Http2 {
				w.h2Event(i)
			} else {
				w.event(i)
			}
		}
	}
	for w.Rate > 0 && w.due(w.next) < end {
		w.next++
		w.Unsent++
	}
	for _, l := range w.h2.links {
		if l != nil && l.fd >= 0 && l.state != shaking {
			syscall.Close(l.fd)
		}
	}
	for _, c := range w.conns {
		if c.state != closed && !w.Http2 {
			syscall.Close(c.fd)
		}
	}
	syscall.Close(w.poller.fd)
}

// more reports whether -n leaves a request to send.
func (w *worker) more() bool { return w.Requests == 0 || w.next < w.quota }

// due is when this worker's i-th request should go out. The workers take
// turns, so together they send at an even rate.
func (w *worker) due(i int) int64 {
	n := float64(i*w.workers + w.id)
	if w.Plan != nil {
		return w.Start + w.Plan.At(n)
	}
	return w.Start + int64(n*1e9/w.Rate)
}

// nap is the longest a thread sleeps before it looks for replies again.
//
// It sleeps on its own timer, never in the poller. A thread that waits there is
// woken by the reply, and the kernel does that work on the core that sent it:
// the server's, when both run on one machine. That made servers look up to 40%
// slower than they are. Asking without a pause is no better, as the
// server's core then has to wait for its lock.
const nap = int64(20 * time.Microsecond)

// send puts the next request on an idle connection, or on a new one.
func (w *worker) send(due int64) {
	req := (w.next*w.workers + w.id) % len(w.isGet)
	w.next++
	w.busy++
	i := -1
	if n := len(w.free); n > 0 {
		i = w.free[n-1]
		w.free = w.free[:n-1]
	} else {
		for j := len(w.conns) - 1; j >= 0 && len(w.conns) >= w.setup.conns; j-- {
			if w.conns[j].state == closed {
				i = j
				break
			}
		}
		if i < 0 {
			i = len(w.conns)
			w.conns = append(w.conns, &conn{state: closed, r: reply{keep: len(w.Needle) > 0}})
		}
	}
	c := w.conns[i]
	c.req, c.due, c.sent, c.retry = req, due, w.now(), false
	if w.Http2 {
		w.h2Send(i)
	} else if c.state == idle {
		w.write(i)
	} else {
		w.dial(i)
	}
}

func (w *worker) dial(i int) {
	c := w.conns[i]
	fd, err := socket(w.family)
	if err != nil {
		c.state = closed
		w.fail(i, "socket: "+err.Error())
		return
	}
	syscall.SetsockoptInt(fd, syscall.IPPROTO_TCP, syscall.TCP_NODELAY, 1)
	c.fd, c.state, c.used = fd, connecting, false
	if err := syscall.Connect(fd, w.to); err != nil && err != syscall.EINPROGRESS {
		w.fail(i, "connect: "+err.Error())
		return
	}
	if err := w.connecting(fd, i); err != nil {
		w.fail(i, "poll: "+err.Error())
	}
}

func (w *worker) write(i int) {
	c := w.conns[i]
	c.r.reset()
	c.state = waiting
	b := w.reqs[c.req]
	if c.tls != nil {
		if _, err := c.tls.Write(b); err != nil {
			w.lost(i, "write: "+err.Error())
		}
		return
	}
	n, e := write(c.fd, b)
	if e != 0 {
		w.lost(i, "write: "+e.Error())
	} else if n < len(b) {
		// One small request a connection never fills an empty send buffer.
		w.fail(i, "short write")
	} else {
		w.Out += int64(n)
	}
}

func (w *worker) event(i int) {
	c := w.conns[i]
	switch c.state {
	case connecting:
		if e, err := syscall.GetsockoptInt(c.fd, syscall.SOL_SOCKET, syscall.SO_ERROR); err != nil || e != 0 {
			w.fail(i, "connect: "+syscall.Errno(e).Error())
			return
		}
		if w.tls != nil {
			w.shake(i)
			return
		}
		if err := w.reading(c.fd, i); err != nil {
			w.fail(i, "poll: "+err.Error())
			return
		}
		w.write(i)
	case waiting:
		if c.tls != nil {
			w.readTLS(i)
			return
		}
		n, e := read(c.fd, w.buf)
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
		if c.tls != nil {
			w.readTLS(i)
			return
		}
		w.idleGone(i)
	}
}

// idleGone is a connection the server closed between requests, which it may.
func (w *worker) idleGone(i int) {
	w.drop(i)
	for j, f := range w.free {
		if f == i {
			w.free = append(w.free[:j], w.free[j+1:]...)
			break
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
	if w.Http2 {
		w.h2Forget(i)
		c.state = closed
	} else if c.state != closed {
		syscall.Close(c.fd)
		c.state = closed
		w.wireBytes(c)
		c.tls, c.sock = nil, nil
	}
}

func (w *worker) fail(i int, why string) {
	c := w.conns[i]
	w.drop(i)
	w.Errs[why]++
	c.r.code = 0
	w.record(c, false)
	if w.Rate == 0 {
		w.owed++
	}
}

func (w *worker) finish(i int) {
	c := w.conns[i]
	c.used = true
	ok := c.r.code >= 200 && c.r.code < 400
	if ok && len(w.Needle) > 0 && c.r.code < 300 && !bytes.Contains(load.Plain(c.r.body), w.Needle) {
		w.RpcFailed++
	}
	if c.tls != nil {
		w.wireBytes(c)
	} else if !w.Http2 {
		w.In += c.r.size
	}
	w.record(c, ok)
	if c.r.close || w.NoKeepAlive {
		w.drop(i)
	} else {
		c.state = idle
		w.free = append(w.free, i)
	}
	if w.Rate == 0 {
		if now := w.now(); now < w.Start+w.Duration && w.more() {
			w.send(now)
		}
	}
}

// wireBytes counts what c sent and got since the last call, over TLS.
func (w *worker) wireBytes(c *conn) {
	if c.sock != nil {
		w.In, w.Out = w.In+c.sock.in, w.Out+c.sock.out
		c.sock.in, c.sock.out = 0, 0
	}
}

func (w *worker) record(c *conn, ok bool) {
	w.busy--
	w.Stats.Record(c.due, c.sent, w.now(), c.r.code, ok)
}
