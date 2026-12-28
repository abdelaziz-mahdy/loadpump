package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// engine is the general one: Go's HTTP client, one goroutine a user. A user
// has at most one request in flight. It also has a connection to itself, or
// with HTTP/2 shares one with the -streams users next to it.
type engine struct {
	config
	begin      time.Time
	start, end int64
	reqs       []*http.Request // the targets, ready to send
	shards     []*shard
	sessions   tls.ClientSessionCache
	opened     peak // connections; Go adds some when an HTTP/2 server takes fewer requests on one than -streams

	mu    sync.Mutex
	users []*user
	free  []*user // last used first, so a low rate needs few connections
	wg    sync.WaitGroup
}

// peak counts what is open now, and the most that was.
type peak struct{ now, most atomic.Int64 }

func (p *peak) add(n int64) {
	v := p.now.Add(n)
	for m := p.most.Load(); v > m && !p.most.CompareAndSwap(m, v); m = p.most.Load() {
	}
}

// shard is the counts of some of the users. One each would be too much memory.
type shard struct {
	mu  sync.Mutex
	had seen
	stats
	flowCounts
	in, out atomic.Int64
}

type user struct {
	*engine
	*shard
	id   int
	rt   *http.Transport
	work chan job
	buf  []byte
	body bytes.Buffer

	// For a flow.
	jar  http.CookieJar
	vars map[string]value
	once []bool
	turn int
}

type job struct {
	n   int
	due int64
}

func (e *engine) now() int64 { return int64(time.Since(e.begin)) }

func general(cfg config, conns, threads int) summary {
	runtime.GOMAXPROCS(threads + 1)
	e := &engine{config: cfg, begin: time.Now(), start: int64(20 * time.Millisecond), sessions: tls.NewLRUClientSessionCache(0)}
	e.end = e.start + cfg.duration
	for _, t := range cfg.targets {
		e.reqs = append(e.reqs, t.request())
	}
	limit := conns * cfg.streams
	for range min(threads, limit) {
		s := &shard{stats: stats{start: e.start, errs: map[string]int{}}}
		s.steps = make([]stepCounts, len(cfg.flow))
		e.shards = append(e.shards, s)
	}
	var l *live
	if cfg.live != nil {
		l = watch(cfg.live, len(e.shards), cfg.rate, func(views []*view) {
			for i, s := range e.shards {
				s.mu.Lock()
				views[i].put(&s.stats)
				s.mu.Unlock()
			}
		})
	}
	unsent := 0
	if cfg.rate == 0 {
		e.closed(limit)
	} else {
		unsent = e.open(limit)
	}
	e.wg.Wait()
	if l != nil {
		l.finish()
	}
	all := make([]*stats, len(e.shards))
	for i, s := range e.shards {
		s.stats.in, s.stats.out = s.in.Load(), s.out.Load()
		all[i] = &s.stats
	}
	s := summarize(all)
	s.Engine = "general"
	s.Unsent = unsent
	s.stopped(cfg.giveUp, e.start)
	s.Connections = int(e.opened.most.Load())
	if cfg.flow != nil {
		s.Flow = e.flowSummary()
	}
	for _, u := range e.users {
		u.rt.CloseIdleConnections()
	}
	return s
}

// closed keeps every user busy until the end.
func (e *engine) closed(users int) {
	var next atomic.Int64
	for range users {
		e.add()
	}
	for _, u := range e.users {
		e.wg.Go(func() {
			for now := e.now(); now < e.start; now = e.now() {
				time.Sleep(time.Duration(e.start - now))
			}
			for now := e.now(); now < e.end; now = e.now() {
				u.do(job{int(next.Add(1) - 1), now})
			}
		})
	}
}

// open hands each request that comes due to a user, and returns how many it
// could not: every user was busy to the end.
func (e *engine) open(limit int) (unsent int) {
	// The Go runtime's own timers can be a millisecond late.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	due := func(n int) int64 {
		if e.plan != nil {
			return e.start + e.plan.at(float64(n))
		}
		return e.start + int64(float64(n)*1e9/e.rate)
	}
	n := 0
	looked := e.start
	for ; due(n) < e.end; n++ {
		if now := e.now(); now-looked > int64(100*time.Millisecond) {
			looked = now
			if e.hopeless(now) {
				break
			}
		}
		at := due(n)
		for now := e.now(); now < at; now = e.now() {
			sleep(min(at-now, int64(time.Millisecond)))
		}
		u := e.take(limit)
		for ; u == nil; u = e.take(limit) {
			if e.now() >= e.end {
				for ; due(n) < e.end; n++ {
					unsent++
				}
				break
			}
			if now := e.now(); now-looked > int64(100*time.Millisecond) {
				looked = now
				if e.hopeless(now) {
					break
				}
			}
			sleep(int64(50 * time.Microsecond))
		}
		if u == nil {
			break
		}
		u.work <- job{n, at}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, u := range e.users {
		close(u.work)
	}
	return unsent
}

func (e *engine) hopeless(now int64) (stop bool) {
	for _, s := range e.shards {
		s.mu.Lock()
		stop = e.giveUp.check(&s.stats, &s.had, now)
		s.mu.Unlock()
	}
	return stop
}

// take is a user with nothing to do, or nil if there is none left.
func (e *engine) take(limit int) *user {
	e.mu.Lock()
	defer e.mu.Unlock()
	if n := len(e.free); n > 0 {
		u := e.free[n-1]
		e.free = e.free[:n-1]
		return u
	}
	if len(e.users) == limit {
		return nil
	}
	u := e.add()
	e.wg.Go(func() {
		for j := range u.work {
			u.do(j)
			e.mu.Lock()
			e.free = append(e.free, u)
			e.mu.Unlock()
		}
	})
	return u
}

func (e *engine) add() *user {
	id := len(e.users)
	u := &user{engine: e, shard: e.shards[id%len(e.shards)], id: id, work: make(chan job, 1), buf: make([]byte, 16<<10)}
	if id%e.streams > 0 {
		u.rt = e.users[id-1].rt
	} else {
		u.rt = e.transport(u.shard)
	}
	if e.flow != nil {
		u.jar, _ = cookiejar.New(nil) // never fails without options
		u.vars, u.once = map[string]value{}, make([]bool, len(e.flow))
	}
	e.users = append(e.users, u)
	return u
}

func (e *engine) transport(s *shard) *http.Transport {
	var dialer net.Dialer
	t := &http.Transport{
		DisableCompression:  true, // count and check what the server sent
		MaxIdleConnsPerHost: e.streams,
		TLSClientConfig:     &tls.Config{InsecureSkipVerify: e.insecure, ClientSessionCache: e.sessions},
		Protocols:           new(http.Protocols),
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			c, err := dialer.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			e.opened.add(1)
			return &counted{Conn: c, s: s, open: &e.opened}, nil
		},
	}
	if e.http2 {
		t.MaxConnsPerHost = 1 // else the first requests open one each
	}
	t.Protocols.SetHTTP1(!e.http2)
	t.Protocols.SetHTTP2(e.http2)
	t.Protocols.SetUnencryptedHTTP2(e.http2)
	return t
}

// counted counts the bytes on the wire, encryption and all.
type counted struct {
	net.Conn
	s    *shard
	open *peak
	once sync.Once
}

func (c *counted) Close() error {
	c.once.Do(func() { c.open.add(-1) })
	return c.Conn.Close()
}

func (c *counted) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	c.s.in.Add(int64(n))
	return n, err
}

func (c *counted) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	c.s.out.Add(int64(n))
	return n, err
}

// request is t as Go's client takes it. The address was checked before.
func (t target) request() *http.Request {
	u, err := url.Parse(t.URL)
	if err != nil {
		panic(err)
	}
	r := &http.Request{Method: t.Method, URL: u, Host: u.Host, Header: http.Header{"User-Agent": {"loadpump"}},
		ContentLength: int64(len(t.Body))}
	own := http.Header{}
	for k, vs := range t.Header {
		for _, v := range vs {
			own.Add(k, v)
		}
	}
	for k, vs := range own {
		if k == "Host" {
			r.Host = vs[0]
		} else {
			r.Header[k] = vs
		}
	}
	if len(t.Body) > 0 {
		r.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(t.Body)), nil }
	}
	return r
}

func (u *user) do(j job) {
	if u.flow != nil {
		u.run(j)
		return
	}
	sent := u.now()
	code, _, err := u.send(u.reqs[j.n%len(u.reqs)], len(u.needle) > 0)
	ok := err == nil && code < 400
	bad := ok && code < 300 && len(u.needle) > 0 && !bytes.Contains(plain(u.body.Bytes()), u.needle)
	u.count(j.due, sent, code, ok, bad, err)
}

func (u *user) count(due, sent int64, code int, ok, bad bool, err error) {
	now := u.now()
	u.shard.mu.Lock()
	defer u.shard.mu.Unlock()
	if err != nil {
		u.errs[reason(err)]++
	}
	if bad {
		u.rpcFailed++
	}
	u.record(due, sent, now, code, ok)
}

// send sends r and reads the whole reply, into u.body if keep is set.
func (u *user) send(r *http.Request, keep bool) (int, http.Header, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(u.timeout))
	defer cancel()
	r = r.WithContext(ctx)
	if r.GetBody != nil {
		r.Body, _ = r.GetBody()
	}
	resp, err := u.rt.RoundTrip(r)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	if keep {
		u.body.Reset()
		_, err = u.body.ReadFrom(resp.Body)
	} else {
		for err == nil {
			_, err = resp.Body.Read(u.buf)
		}
		if err == io.EOF {
			err = nil
		}
	}
	if err != nil {
		return 0, nil, err
	}
	return resp.StatusCode, resp.Header, nil
}

var streamID = regexp.MustCompile(`stream ID \d+`)

// reason is err without what differs each time, such as the port.
func reason(err error) string {
	var op *net.OpError
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.As(err, &op):
		return op.Err.Error()
	case errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || strings.Contains(err.Error(), "server closed idle connection"):
		return "connection closed before the reply ended"
	}
	return streamID.ReplaceAllString(err.Error(), "stream")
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
