//go:build linux || darwin

package fast

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// tryAgain is what a socket with nothing to read says. crypto/tls keeps what it
// has read so far when an error is temporary, so the read can go on later:
// that lets it work on sockets that never wait.
type tryAgain struct{}

func (tryAgain) Error() string   { return "try again" }
func (tryAgain) Timeout() bool   { return false }
func (tryAgain) Temporary() bool { return true }

// sock is a raw socket as crypto/tls wants it.
type sock struct {
	fd       int
	deadline time.Time // of the handshake; only then does it wait
	shaking  bool
	in, out  int64  // bytes on the wire
	hold     bool   // keep what the socket does not take, for flush
	rest     []byte // that
}

func (s *sock) Read(b []byte) (int, error) {
	for {
		n, e := read(s.fd, b)
		switch {
		case e == syscall.EAGAIN && s.shaking:
			if time.Now().After(s.deadline) {
				return 0, errors.New("timeout")
			}
			time.Sleep(50 * time.Microsecond)
			continue
		case e == syscall.EAGAIN:
			return 0, tryAgain{}
		case e != 0:
			return 0, e
		case n == 0:
			return 0, io.EOF
		}
		s.in += int64(n)
		return n, nil
	}
}

func (s *sock) Write(b []byte) (int, error) {
	if s.hold {
		s.rest = append(s.rest, b...)
		return len(b), s.flush()
	}
	n, e := write(s.fd, b)
	if e != 0 {
		return 0, e
	}
	if n < len(b) {
		return n, io.ErrShortWrite
	}
	s.out += int64(n)
	return n, nil
}

func (s *sock) flush() error {
	if len(s.rest) == 0 {
		return nil
	}
	n, e := write(s.fd, s.rest)
	if e == syscall.EAGAIN {
		return nil
	}
	if e != 0 {
		return e
	}
	s.out += int64(n)
	s.rest = s.rest[:copy(s.rest, s.rest[n:])]
	return nil
}

// The rest is here for net.Conn; nothing calls it.
func (s *sock) Close() error                     { return nil }
func (s *sock) LocalAddr() net.Addr              { return nil }
func (s *sock) RemoteAddr() net.Addr             { return nil }
func (s *sock) SetDeadline(time.Time) error      { return nil }
func (s *sock) SetReadDeadline(time.Time) error  { return nil }
func (s *sock) SetWriteDeadline(time.Time) error { return nil }

// shaken is the handshakes that are over, for the worker to pick up.
type shaken struct {
	n    atomic.Int32
	mu   sync.Mutex
	list []handshake
}

func (s *shaken) add(h handshake) {
	s.mu.Lock()
	s.list = append(s.list, h)
	s.mu.Unlock()
	s.n.Add(1)
}

type handshake struct {
	conn int
	err  error
}

// shake does the handshake of connection i, which is up, beside the worker:
// it takes several round trips and a lot of arithmetic. Until it is over the
// worker leaves the connection alone.
func (w *worker) shake(i int) {
	c := w.conns[i]
	c.state = shaking
	limit := w.Timeout
	if c.early {
		limit = w.patience()
	}
	c.sock = &sock{fd: c.fd, shaking: true, deadline: w.begin.Add(time.Duration(c.sent + limit))}
	c.tls = tls.Client(c.sock, w.tls)
	go func() {
		w.shaken.add(handshake{i, c.tls.HandshakeContext(context.Background())})
	}()
}

// pickUp sends the request on each connection whose handshake is over.
func (w *worker) pickUp() {
	w.shaken.mu.Lock()
	list := w.shaken.list
	w.shaken.list = nil
	w.shaken.n.Store(0)
	w.shaken.mu.Unlock()
	for _, h := range list {
		if w.Http2 {
			w.h2Shaken(h)
			continue
		}
		w.conns[h.conn].sock.shaking = false
		if h.err != nil {
			w.fail(h.conn, h.err.Error())
		} else if err := w.reading(w.conns[h.conn].fd, h.conn); err != nil {
			w.fail(h.conn, "poll: "+err.Error())
		} else {
			w.up(h.conn)
		}
	}
}

// readTLS takes what connection i has, as event does for plain HTTP. It reads
// until the reply is over or the socket is empty: crypto/tls may hold bytes
// that the poller knows nothing about.
func (w *worker) readTLS(i int) {
	c := w.conns[i]
	for {
		n, err := c.tls.Read(w.buf)
		if n > 0 {
			if c.state == idle {
				w.idleGone(i) // a reply to nothing
				return
			}
			if bad := c.r.feed(w.buf[:n]); bad != nil {
				w.fail(i, bad.Error())
				return
			}
			if c.r.state == done {
				c.r.close = c.r.close || err != nil
				w.finish(i)
				return
			}
		}
		switch {
		case err == nil:
		case err == tryAgain{}:
			return // the session tickets a server sends unasked end here too
		case c.state == idle:
			w.idleGone(i)
			return
		case err == io.EOF && c.r.state == inClose:
			c.r.state = done
			w.finish(i)
			return
		case err == io.EOF:
			w.lost(i, "connection closed before the reply ended")
			return
		default:
			w.lost(i, "read: "+err.Error())
			return
		}
	}
}
