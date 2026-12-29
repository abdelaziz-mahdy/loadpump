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
	used  bool  // has answered, or was open before its first request
	retry bool
	early bool  // opened before the run: has no request yet
	dials bool  // counts in worker.dialing
	since int64 // when it was dialed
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
		defer debug.SetGCPercent(debug.SetGCPercent(25))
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
	var wg, opened sync.WaitGroup
	opened.Add(workers)
	start := make(chan struct{})
	for i := range ws {
		c := *cfg
		c.conns = share(conns, workers, i) * cfg.Streams
		c.quota = share(cfg.Requests, workers, i)
		ws[i] = &worker{setup: &c, id: i, begin: begin, opened: &opened, start: start}
		all[i] = &ws[i].Stats
		if l != nil {
			ws[i].view = l.Views[i]
		}
		wg.Go(ws[i].run)
	}
	opened.Wait()
	for _, s := range all {
		s.Start = int64(time.Since(begin) + 2*time.Millisecond)
	}
	close(start)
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
// over 100,000 requests a second, so this leaves it half idle.
func threads(rate float64) int {
	n := runtime.NumCPU()
	if rate > 0 {
		n = min(n, int(math.Ceil(rate/50_000)))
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
	opened *sync.WaitGroup // done once this worker's connections are open
	start  chan struct{}   // closed once everyone's are

	dialing int   // connections being opened
	waits   []int // of those, the ones a request waits for, oldest first
	spare   int   // connections being opened that no request waits for
	refused bool  // one could not be opened
	next    int   // requests taken from the schedule so far
	busy    int
	owed    int // closed loop: requests to send after a failure
	buf     []byte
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
	w.openUp()
	w.opened.Done()
	<-w.start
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
	late := -1 // how many requests may still go out once the time is up
	n := 0     // how many connections had news at the last look
	for {
		now := w.now()
		wait := nap
		if w.Rate > 0 && !over {
			// The pass that finds the time up still sends what came due
			// since the last one, on whatever connections are left: at most
			// one on each, or a server that falls behind gets load for longer.
			over = now >= end
			if over && late < 0 {
				late = max(0, w.setup.conns-w.busy-w.spare)
			}
			for {
				due := w.due(w.next)
				if over && late == 0 {
					break
				}
				if due >= end {
					wait = min(wait, max(end-now, 0))
					break
				}
				if due > now {
					wait = min(wait, due-now)
					break
				}
				if len(w.free) == 0 && w.busy+w.spare >= w.setup.conns {
					break // all in use: fall behind, and send fewer
				}
				if len(w.free) == 0 && !w.NoKeepAlive && !w.mayDial(now) {
					over = false // there will be room for this one
					break
				}
				if over {
					late--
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
				w.h2Sweep(now, w.Timeout)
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
		n = w.news()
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
		if c.state != closed && c.state != shaking && !w.Http2 {
			syscall.Close(c.fd)
		}
	}
	syscall.Close(w.poller.fd)
}

// news deals with what has arrived, and returns on how many connections.
func (w *worker) news() int {
	if w.tls != nil && w.shaken.n.Load() > 0 {
		w.pickUp()
	}
	n := w.look()
	for k := range n {
		if i := w.poller.conn(k); w.Http2 {
			w.h2Event(i)
		} else {
			w.event(i)
		}
	}
	return n
}

// dialsAtOnce is how many connections may be opening. A server keeps a short
// list of new ones, often 128 long. One that finds it full is dropped, and
// tries again only a second later.
func (w *worker) dialsAtOnce() int { return max(1, 100/w.workers) }

// lostAfter is when a connection that is not up yet no longer counts as
// opening: the server has most likely dropped it, and the system tries again
// after a second.
const lostAfter = int64(20 * time.Millisecond)

// mayDial reports whether a request that finds no idle connection may open one
// now. Some servers close a connection after 100 requests, so many are replaced
// at once and some get dropped. Without lostAfter those would hold up every
// request for a second, also the ones another connection could take.
func (w *worker) mayDial(now int64) bool {
	n := w.dialing
	if n < w.dialsAtOnce() {
		return true
	}
	for _, c := range w.conns {
		if c.state == connecting && c.dials && now-c.since > lostAfter {
			n--
		}
	}
	return n < w.dialsAtOnce()
}

// openUp opens connections before the clock starts, so that no request waits
// for one: all of them in a closed loop, and otherwise enough for replies that
// take 10 ms. The run opens more if it needs them.
func (w *worker) openUp() {
	want := w.setup.conns
	if w.Rate > 0 {
		want = min(want, share(int(math.Ceil(w.Rate/100)), w.workers, w.id))
	}
	if w.Http2 {
		want = (want + w.Streams - 1) / w.Streams
	}
	if w.NoKeepAlive {
		return
	}
	for {
		// The run itself reports what is wrong, so one failure ends this.
		for want > 0 && w.dialing < w.dialsAtOnce() && !w.refused {
			want--
			if w.Http2 {
				l := w.h2Dial()
				l.answered = true
				w.h2.home = append(w.h2.home, l)
				w.h2Open(l)
			} else {
				w.conns = append(w.conns, w.newConn())
				c := w.conns[len(w.conns)-1]
				c.early, c.sent = true, w.now()
				w.spare++
				w.dial(len(w.conns) - 1)
			}
		}
		if w.dialing == 0 {
			return
		}
		pause.For(nap)
		w.news()
		w.h2Flush()
		w.h2Sweep(w.now(), w.patience())
		for i, c := range w.conns {
			if c.state == connecting && w.now()-c.sent > w.patience() {
				w.fail(i, "timeout")
			}
		}
	}
}

// patience is how long a connection may take to open before the run.
func (w *worker) patience() int64 { return min(w.Timeout, int64(2*time.Second)) }

func (w *worker) newConn() *conn {
	return &conn{state: closed, r: reply{keep: len(w.Needle) > 0}}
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
// server's core then has to wait for its lock. Longer naps when no reply is on
// its way let the processor doze off, and made replies take ten times as long.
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
			w.conns = append(w.conns, w.newConn())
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
	c.dials, c.since = true, w.now()
	w.dialing++
	fd, err := socket(w.family)
	if err != nil {
		c.state = closed
		w.fail(i, "socket: "+err.Error())
		return
	}
	syscall.SetsockoptInt(fd, syscall.IPPROTO_TCP, syscall.TCP_NODELAY, 1)
	c.fd, c.state, c.used = fd, connecting, false
	if w.Rate > 0 && !c.early {
		w.waits = append(w.waits, i)
	}
	if err := syscall.Connect(fd, w.to); err != nil && err != syscall.EINPROGRESS {
		w.fail(i, "connect: "+err.Error())
		return
	}
	if err := w.connecting(fd, i); err != nil {
		w.fail(i, "poll: "+err.Error())
	}
}

// up is called once connection i is open.
func (w *worker) up(i int) {
	c := w.conns[i]
	c.dials = false
	w.dialing--
	if c.early {
		c.early, c.used, c.state = false, true, idle
		w.spare--
		w.free = append(w.free, i)
		return
	}
	w.write(i)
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
		w.up(i)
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
	if c.dials {
		c.dials = false
		w.dialing--
	}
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
	if c.early {
		c.early, w.refused = false, true
		w.spare--
		return
	}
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
	} else if !w.takeOver(i) {
		c.state = idle
		w.free = append(w.free, i)
	}
	if w.Rate == 0 {
		if now := w.now(); now < w.Start+w.Duration && w.more() {
			w.send(now)
		}
	}
}

// takeOver gives connection i, which is done, the request that has waited
// longest for a new connection, if any. That connection becomes a spare. Go's
// client and most others do the same: it matters when the server drops new
// connections, as each then takes a second to open.
func (w *worker) takeOver(i int) bool {
	for len(w.waits) > 0 {
		o := w.conns[w.waits[0]]
		w.waits = w.waits[1:]
		if o.state != connecting || !o.dials || o.early {
			continue
		}
		c := w.conns[i]
		c.req, c.due, c.sent, c.retry = o.req, o.due, w.now(), o.retry
		o.early = true
		w.spare++
		w.write(i)
		return true
	}
	return false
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
