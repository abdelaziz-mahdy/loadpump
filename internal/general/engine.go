// Package general is the engine that does everything, on Go's own HTTP client.
package general

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"maps"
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

	"github.com/abdelaziz-mahdy/loadpump/internal/load"
	"github.com/abdelaziz-mahdy/loadpump/internal/pause"
)

// engine is the general one: Go's HTTP client, one goroutine a user. A user
// has at most one request in flight. It also has a connection to itself, or
// with HTTP/2 shares one with the -streams users next to it.
type engine struct {
	load.Config
	begin      time.Time
	start, end int64
	reqs       []*http.Request // the targets, ready to send
	shards     []*shard
	tls        *tls.Config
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
	had load.Seen
	load.Stats
	flowCounts
	in, out atomic.Int64
}

type user struct {
	*engine
	*shard
	id   int
	rt   *http.Transport
	get  func(*http.Request) (*http.Response, error)
	work chan job
	buf  []byte
	body bytes.Buffer

	// For a flow.
	jar  http.CookieJar
	vars map[string]load.Value
	once []bool
	turn int
}

type job struct {
	n   int
	due int64
}

func (e *engine) now() int64 { return int64(time.Since(e.begin)) }

func Run(cfg load.Config, conns, threads int) (load.Summary, error) {
	if threads == 0 {
		threads = runtime.NumCPU()
	}
	runtime.GOMAXPROCS(threads + 1)
	e := &engine{Config: cfg, begin: time.Now(), start: int64(20 * time.Millisecond), tls: cfg.TLS("")}
	e.end = e.start + cfg.Duration
	for _, t := range cfg.Targets {
		e.reqs = append(e.reqs, load.Request(t))
	}
	limit := conns * cfg.Streams
	for range min(threads, limit) {
		s := &shard{Stats: load.Stats{Start: e.start, Errs: map[string]int{}}}
		s.steps = make([]stepCounts, len(cfg.Flow))
		e.shards = append(e.shards, s)
	}
	var l *load.Live
	if cfg.Live != nil {
		l = load.Watch(cfg.Live, len(e.shards), cfg.Rate, func(views []*load.View) {
			for i, s := range e.shards {
				s.mu.Lock()
				views[i].Put(&s.Stats)
				s.mu.Unlock()
			}
		})
	}
	unsent := 0
	if cfg.Rate == 0 {
		e.closed(limit)
	} else {
		unsent = e.open(limit)
	}
	e.wg.Wait()
	if l != nil {
		l.Finish()
	}
	all := make([]*load.Stats, len(e.shards))
	for i, s := range e.shards {
		s.Stats.In, s.Stats.Out = s.in.Load(), s.out.Load()
		all[i] = &s.Stats
	}
	s := load.Summarize(all)
	s.Engine = "general"
	s.Unsent = unsent
	s.Stopped(cfg.GiveUp, e.start)
	s.Connections = int(e.opened.most.Load())
	if cfg.Flow != nil {
		s.Flow = e.flowSummary()
	}
	for _, u := range e.users {
		u.rt.CloseIdleConnections()
	}
	return s, nil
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
				n := int(next.Add(1) - 1)
				if e.Requests > 0 && n >= e.Requests {
					return
				}
				u.do(job{n, now})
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
		if e.Plan != nil {
			return e.start + e.Plan.At(float64(n))
		}
		return e.start + int64(float64(n)*1e9/e.Rate)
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
			pause.For(min(at-now, int64(time.Millisecond)))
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
			pause.For(int64(50 * time.Microsecond))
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
		stop = e.GiveUp.Check(&s.Stats, &s.had, now)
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
	if id%e.Streams > 0 {
		u.rt = e.users[id-1].rt
	} else {
		u.rt = e.transport(u.shard)
	}
	if e.Flow != nil {
		u.jar, _ = cookiejar.New(nil) // never fails without options
		u.vars, u.once = map[string]load.Value{}, make([]bool, len(e.Flow))
		if len(e.Data) > 0 {
			maps.Copy(u.vars, e.Data[id%len(e.Data)])
		}
	}
	u.get = u.rt.RoundTrip
	if e.Redirects > 0 {
		c := &http.Client{Transport: u.rt, CheckRedirect: func(_ *http.Request, via []*http.Request) error {
			if len(via) > e.Redirects {
				return http.ErrUseLastResponse
			}
			return nil
		}}
		if u.jar != nil {
			c.Jar = u.jar
		}
		u.get = c.Do
	}
	e.users = append(e.users, u)
	return u
}

func (e *engine) transport(s *shard) *http.Transport {
	var dialer net.Dialer
	t := &http.Transport{
		DisableCompression:  true, // count and check what the server sent
		DisableKeepAlives:   e.NoKeepAlive,
		MaxIdleConnsPerHost: e.Streams,
		TLSClientConfig:     e.tls.Clone(),
		Protocols:           new(http.Protocols),
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if e.Proxy == nil {
				network, addr = e.Dial(addr)
			}
			c, err := dialer.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			e.opened.add(1)
			return &counted{Conn: c, s: s, open: &e.opened}, nil
		},
	}
	if e.Proxy != nil {
		t.Proxy = http.ProxyURL(e.Proxy)
	}
	if e.Http2 {
		t.MaxConnsPerHost = 1 // else the first requests open one each
	}
	t.Protocols.SetHTTP1(!e.Http2)
	t.Protocols.SetHTTP2(e.Http2)
	t.Protocols.SetUnencryptedHTTP2(e.Http2)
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

func (u *user) do(j job) {
	if u.Flow != nil {
		u.run(j)
		return
	}
	sent := u.now()
	code, _, err := u.send(u.reqs[j.n%len(u.reqs)], len(u.Needle) > 0)
	ok := err == nil && code < 400
	bad := ok && code < 300 && len(u.Needle) > 0 && !bytes.Contains(load.Plain(u.body.Bytes()), u.Needle)
	u.count(j.due, sent, code, ok, bad, err)
}

func (u *user) count(due, sent int64, code int, ok, bad bool, err error) {
	now := u.now()
	u.shard.mu.Lock()
	defer u.shard.mu.Unlock()
	if err != nil {
		u.Errs[reason(err)]++
	}
	if bad {
		u.RpcFailed++
	}
	u.Record(due, sent, now, code, ok)
}

// send sends r and reads the whole reply, into u.body if keep is set.
func (u *user) send(r *http.Request, keep bool) (int, http.Header, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(u.Timeout))
	defer cancel()
	r = r.WithContext(ctx)
	if r.GetBody != nil {
		r.Body, _ = r.GetBody()
	}
	resp, err := u.get(r)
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
	var in *url.Error // names the address, which may differ each time
	if errors.As(err, &in) {
		err = in.Err
	}
	return streamID.ReplaceAllString(err.Error(), "stream")
}
