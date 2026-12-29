//go:build linux || darwin

package fast

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"io"
	"syscall"
	"time"
)

// With HTTP/2 a conn is one of the -streams requests a connection has room
// for, and a link is the connection. Requests that come due together, or
// whose replies arrived together, go out in one write.

type link struct {
	fd    int
	id    int // what the poller calls it
	state int // connecting, shaking, waiting (up) or closed
	since int64
	tls   *tls.Conn
	sock  *sock

	next     uint32 // stream number of the next request
	slots    []slot // the requests it has, by stream number
	active   int    // how many
	queue    []int  // conns with a request the link cannot take yet
	in, out  []byte // a frame not yet complete; what is not yet written
	dirty    bool   // is in worker.dirty
	dials    bool   // counts in worker.dialing
	replaced bool   // the server is closing it: finish what it has
	answered bool
	heard    bool // has had the server's settings

	most   int   // requests at once the server allows
	window int64 // body bytes it will take, of all requests together
	each   int64 // and of one request
	unread int64 // reply bytes since we last widened its window

	endStream bool // of the headers whose continuation is on its way
}

// slot is a request on its way: which conn has stream id.
type slot struct {
	id   uint32 // 0 = free
	conn int
}

func (l *link) slot(id uint32) *slot { return &l.slots[int(id>>1)&(len(l.slots)-1)] }

func (l *link) find(id uint32) (conn int, known bool) {
	s := l.slot(id)
	return s.conn, id != 0 && s.id == id
}

// h2 is what a worker has on top for HTTP/2.
type h2 struct {
	hello   []byte
	links   []*link
	home    []*link // by connection: the link its requests go on
	dirty   []*link // with something to write
	spare   []*link // the other list for dirty
	unused  []int   // places in links
	onLink  []*link
	streams []uint32 // of each conn, 0 = none
}

func (w *worker) h2Send(i int) {
	for len(w.h2.onLink) <= i {
		w.h2.onLink = append(w.h2.onLink, nil)
		w.h2.streams = append(w.h2.streams, 0)
	}
	k := i / w.Streams
	for len(w.h2.home) <= k {
		w.h2.home = append(w.h2.home, nil)
	}
	c := w.conns[i]
	c.r.reset()
	c.state = waiting
	l := w.h2.home[k]
	if l == nil {
		l = w.h2Dial()
		w.h2.home[k] = l
	}
	w.h2.onLink[i] = l
	w.h2.streams[i] = 0
	l.queue = append(l.queue, i)
	w.h2Mark(l)
}

func (w *worker) h2Mark(l *link) {
	if !l.dirty {
		l.dirty = true
		w.h2.dirty = append(w.h2.dirty, l)
	}
}

// h2Dial makes a link; h2Flush opens it. Until the server says how many
// requests at once it takes, that is 100: the standard asks for no less.
func (w *worker) h2Dial() *link {
	size := 16
	for size < 2*w.Streams {
		size *= 2
	}
	l := &link{next: 1, slots: make([]slot, size), most: 100, window: defaultWindow, each: defaultWindow,
		state: connecting, since: w.now(), fd: -1}
	if n := len(w.h2.unused); n > 0 {
		l.id = w.h2.unused[n-1]
		w.h2.unused = w.h2.unused[:n-1]
		w.h2.links[l.id] = l
	} else {
		l.id = len(w.h2.links)
		w.h2.links = append(w.h2.links, l)
	}
	l.out = append(l.out, w.h2.hello...)
	return l
}

func (w *worker) h2Open(l *link) {
	l.dials = true
	w.dialing++
	fd, err := socket(w.family)
	if err != nil {
		w.h2Gone(l, "socket: "+err.Error())
		return
	}
	l.fd = fd
	syscall.SetsockoptInt(fd, syscall.IPPROTO_TCP, syscall.TCP_NODELAY, 1)
	if err := syscall.Connect(fd, w.to); err != nil && err != syscall.EINPROGRESS {
		w.h2Gone(l, "connect: "+err.Error())
	} else if err := w.connecting(fd, l.id); err != nil {
		w.h2Gone(l, "poll: "+err.Error())
	}
}

// h2Flush puts queued requests on the links that have them, and writes. What
// a socket does not take now stays for the next pass.
func (w *worker) h2Flush() {
	list := w.h2.dirty
	w.h2.dirty = w.h2.spare[:0]
	for _, l := range list {
		l.dirty = false
		switch {
		case l.state == closed:
			continue
		case l.fd < 0:
			w.h2Open(l)
			continue
		case l.state != waiting:
			continue // marked again once it is up
		}
		w.h2Fill(l)
		if err := w.h2Write(l); err != nil {
			w.h2Gone(l, "write: "+err.Error())
		}
	}
	w.h2.spare = list
}

func (w *worker) h2Write(l *link) error {
	if l.tls != nil {
		if len(l.out) > 0 {
			if _, err := l.tls.Write(l.out); err != nil {
				return err
			}
			l.out = l.out[:0]
		}
		if err := l.sock.flush(); err != nil {
			return err
		}
		w.Out += l.sock.out
		l.sock.out = 0
		if len(l.sock.rest) > 0 {
			w.h2Mark(l)
		}
		return nil
	}
	if len(l.out) == 0 {
		return nil
	}
	n, e := write(l.fd, l.out)
	if e == syscall.EAGAIN {
		n = 0
	} else if e != 0 {
		return e
	}
	w.Out += int64(n)
	if l.out = l.out[:copy(l.out, l.out[n:])]; len(l.out) > 0 {
		w.h2Mark(l)
	}
	return nil
}

func (w *worker) h2Fill(l *link) {
	took := 0
	for _, i := range l.queue {
		c := w.conns[i]
		if w.h2.onLink[i] != l || w.h2.streams[i] != 0 || c.state != waiting {
			took++ // it timed out in the queue
			continue
		}
		r := w.reqs2[c.req]
		if l.active >= l.most || r.body > l.window || r.body > l.each && !l.heard {
			break
		}
		if r.body > l.each {
			took++
			w.fail(i, "a body larger than the server takes at once (try -engine general)")
			continue
		}
		// Numbers may be left out, so a slow request never has its slot taken.
		for l.slot(l.next).id != 0 {
			l.next += 2
		}
		at := len(l.out)
		l.out = append(l.out, r.bytes...)
		for _, s := range r.streams {
			binary.BigEndian.PutUint32(l.out[at+s:], l.next)
		}
		*l.slot(l.next) = slot{l.next, i}
		l.active++
		w.h2.streams[i] = l.next
		l.next += 2
		l.window -= r.body
		took++
		if l.next > lastStream {
			break
		}
	}
	l.queue = l.queue[:copy(l.queue, l.queue[took:])]
	if l.next > lastStream && !l.replaced {
		w.h2Replace(l, l.next)
	}
}

// lastStream is where a link's numbers run out, but for some to leave out.
const lastStream = fullWindow - 1<<20

// h2Forget takes conn i off its link, if it is on one.
func (w *worker) h2Forget(i int) {
	if i >= len(w.h2.onLink) || w.h2.onLink[i] == nil {
		return
	}
	l := w.h2.onLink[i]
	if id := w.h2.streams[i]; id != 0 {
		l.slot(id).id = 0
		l.active--
		if len(l.queue) > 0 {
			w.h2Mark(l) // there is room again
		}
	}
	w.h2.onLink[i], w.h2.streams[i] = nil, 0
}

// h2Sweep gives up on links that do not come up.
func (w *worker) h2Sweep(now, limit int64) {
	for _, l := range w.h2.links {
		if l != nil && l.state == connecting && now-l.since > limit {
			w.h2Gone(l, "timeout")
		}
	}
}

// h2Cancel tells the server that nobody waits for conn i's reply any more.
func (w *worker) h2Cancel(i int) {
	if l, id := w.h2.onLink[i], w.h2.streams[i]; l != nil && id != 0 && l.state == waiting {
		l.out = appendFrame(l.out, frameReset, 0, id, []byte{0, 0, 0, 8}) // cancelled
		w.h2Mark(l)
	}
}

// h2Replace leaves l to finish what it has, up to stream last. The rest of
// its requests, which the server says it has not looked at, go on a new link.
func (w *worker) h2Replace(l *link, last uint32) {
	l.replaced = true
	for k, h := range w.h2.home {
		if h == l {
			w.h2.home[k] = nil
		}
	}
	again := l.queue
	l.queue = nil
	for _, s := range l.slots {
		if s.id > last {
			again = append(again, s.conn)
		}
	}
	for _, i := range again {
		if w.h2.onLink[i] == l && w.conns[i].state == waiting {
			w.h2Forget(i)
			w.h2Send(i)
		}
	}
	w.h2Spent(l)
}

// h2Spent closes a replaced link once it has nothing left to do.
func (w *worker) h2Spent(l *link) {
	if l.replaced && l.active == 0 && l.state != closed {
		w.h2Close(l)
	}
}

func (w *worker) h2Close(l *link) {
	if l.fd >= 0 {
		syscall.Close(l.fd)
	}
	w.h2Dialed(l)
	l.state = closed
	w.h2.links[l.id] = nil
	w.h2.unused = append(w.h2.unused, l.id)
	for k, h := range w.h2.home {
		if h == l {
			w.h2.home[k] = nil
		}
	}
}

// h2Gone is a link that broke. As with HTTP/1.1, a GET is sent once more if
// the link had worked before and nothing of the reply had come.
func (w *worker) h2Gone(l *link, why string) {
	w.refused = true
	lost := l.queue
	l.queue = nil
	for _, s := range l.slots {
		if s.id != 0 {
			lost = append(lost, s.conn)
		}
	}
	w.h2Close(l)
	for _, i := range lost {
		c := w.conns[i]
		if w.h2.onLink[i] != l || c.state != waiting {
			continue
		}
		if l.answered && !c.retry && c.r.size == 0 && w.isGet[c.req] {
			c.retry = true
			w.h2Forget(i)
			w.h2Send(i)
		} else {
			w.fail(i, why)
		}
	}
}

func (w *worker) h2Shake(l *link) {
	l.state = shaking
	limit := w.Timeout
	if len(l.queue) == 0 { // opened before the run
		limit = w.patience()
	}
	l.sock = &sock{fd: l.fd, shaking: true, hold: true, deadline: w.begin.Add(time.Duration(l.since + limit))}
	l.tls = tls.Client(l.sock, w.tls)
	go func() {
		err := l.tls.HandshakeContext(context.Background())
		if err == nil && l.tls.ConnectionState().NegotiatedProtocol != "h2" {
			err = fmt.Errorf("the server does not speak HTTP/2")
		}
		w.shaken.add(handshake{l.id, err})
	}()
}

func (w *worker) h2Up(l *link) {
	if err := w.reading(l.fd, l.id); err != nil {
		w.h2Gone(l, "poll: "+err.Error())
		return
	}
	w.h2Dialed(l)
	l.state = waiting
	w.h2Mark(l)
}

func (w *worker) h2Dialed(l *link) {
	if l.dials {
		l.dials = false
		w.dialing--
	}
}

func (w *worker) h2Shaken(h handshake) {
	l := w.h2.links[h.conn]
	l.sock.shaking = false
	if h.err != nil {
		w.h2Gone(l, h.err.Error())
		return
	}
	w.h2Up(l)
}

func (w *worker) h2Event(id int) {
	l := w.h2.links[id]
	if l == nil || l.fd < 0 {
		return
	}
	switch l.state {
	case connecting:
		if e, err := syscall.GetsockoptInt(l.fd, syscall.SOL_SOCKET, syscall.SO_ERROR); err != nil || e != 0 {
			w.h2Gone(l, "connect: "+syscall.Errno(e).Error())
		} else if w.tls != nil {
			w.h2Shake(l)
		} else {
			w.h2Up(l)
		}
	case waiting:
		for l.state == waiting {
			var n int
			var err error
			if l.tls != nil {
				n, err = l.tls.Read(w.buf)
				w.In += l.sock.in
				l.sock.in = 0
			} else {
				var e syscall.Errno
				if n, e = read(l.fd, w.buf); e == syscall.EAGAIN {
					return
				} else if e != 0 {
					n, err = 0, e
				} else if n == 0 {
					err = io.EOF
				}
				w.In += int64(n)
			}
			if n > 0 {
				if why := w.h2Feed(l, w.buf[:n]); why != "" {
					w.h2Gone(l, why)
					return
				}
				if l.state == closed {
					return
				}
			}
			switch {
			case err == tryAgain{}:
				return
			case err == io.EOF:
				w.h2Gone(l, "connection closed before the reply ended")
				return
			case err != nil:
				w.h2Gone(l, "read: "+err.Error())
				return
			case l.tls == nil && n < len(w.buf):
				return // the poller tells of what comes later
			}
		}
	}
}

// h2Feed takes the next bytes of a link. It returns what is wrong with them.
func (w *worker) h2Feed(l *link, b []byte) string {
	if len(l.in) > 0 {
		l.in = append(l.in, b...)
		b = l.in
	}
	for len(b) >= frameHead && l.state == waiting {
		size := int(b[0])<<16 | int(b[1])<<8 | int(b[2])
		if size > maxFrame {
			return "the reply is not HTTP/2"
		}
		if len(b) < frameHead+size {
			break
		}
		why := w.h2Frame(l, b[3], b[4], binary.BigEndian.Uint32(b[5:])&fullWindow, b[frameHead:frameHead+size])
		if why != "" {
			return why
		}
		b = b[frameHead+size:]
	}
	if len(b) == 0 {
		l.in = l.in[:0]
	} else {
		l.in = append(l.in[:0], b...)
	}
	return ""
}

func (w *worker) h2Frame(l *link, kind, flags byte, id uint32, b []byte) string {
	const bad = "malformed HTTP/2 frame"
	size := int64(len(b))
	if kind == frameData || kind == frameHeaders {
		pad := 0
		if flags&flagPadded != 0 {
			if len(b) < 1 {
				return bad
			}
			pad, b = int(b[0]), b[1:]
		}
		if kind == frameHeaders && flags&flagPriority != 0 {
			if len(b) < 5 {
				return bad
			}
			b = b[5:]
		}
		if pad > len(b) {
			return bad
		}
		b = b[:len(b)-pad]
	}
	i, known := l.find(id)
	switch kind {
	case frameData:
		if l.unread += size; l.unread > fullWindow/2 {
			l.out = appendFrame(l.out, frameWindow, 0, 0, binary.BigEndian.AppendUint32(nil, uint32(l.unread)))
			l.unread = 0
			w.h2Mark(l)
		}
		if !known {
			return "" // of one that timed out
		}
		c := w.conns[i]
		if c.r.code == 0 {
			return bad
		}
		c.r.size += size
		if c.r.keep {
			c.r.body = append(c.r.body, b...)
		}
		if flags&flagEndStream != 0 {
			w.h2Done(l, i)
		}
	case frameHeaders:
		l.endStream = flags&flagEndStream != 0
		if !known {
			return ""
		}
		c := w.conns[i]
		c.r.size += size
		if c.r.code == 0 { // else these are trailers
			code, err := h2Status(b)
			if err != nil {
				return err.Error()
			}
			if code >= 200 { // else the real reply follows
				c.r.code = code
			}
		}
		if flags&flagEndHeaders != 0 && l.endStream {
			w.h2Done(l, i)
		}
	case frameContinuation:
		if known && flags&flagEndHeaders != 0 && l.endStream {
			w.h2Done(l, i)
		}
	case frameReset:
		if !known {
			return ""
		}
		if len(b) != 4 {
			return bad
		}
		c := w.conns[i]
		if code := binary.BigEndian.Uint32(b); code == 7 && !c.retry { // refused: not looked at
			c.retry = true
			w.h2Forget(i)
			w.h2Send(i)
		} else {
			w.fail(i, fmt.Sprintf("the server reset the stream (error %d)", code))
		}
		w.h2Spent(l)
	case frameSettings:
		if flags&flagAck != 0 {
			return ""
		}
		if len(b)%6 != 0 {
			return bad
		}
		if !l.heard {
			l.heard, l.most = true, 1<<30
		}
		for ; len(b) > 0; b = b[6:] {
			v := binary.BigEndian.Uint32(b[2:])
			switch binary.BigEndian.Uint16(b) {
			case 3:
				l.most = int(v)
			case 4:
				l.each = int64(v)
			}
		}
		l.out = appendFrame(l.out, frameSettings, flagAck, 0, nil)
		w.h2Mark(l)
	case framePing:
		if flags&flagAck == 0 {
			l.out = appendFrame(l.out, framePing, flagAck, 0, b)
			w.h2Mark(l)
		}
	case frameWindow:
		if len(b) != 4 {
			return bad
		}
		if id == 0 {
			l.window += int64(binary.BigEndian.Uint32(b) & fullWindow)
			if len(l.queue) > 0 {
				w.h2Mark(l)
			}
		}
	case frameGoAway:
		if len(b) < 8 {
			return bad
		}
		if code := binary.BigEndian.Uint32(b[4:]); code != 0 {
			return fmt.Sprintf("the server closed the connection (error %d)", code)
		}
		w.h2Replace(l, binary.BigEndian.Uint32(b)&fullWindow)
	}
	return ""
}

func (w *worker) h2Done(l *link, i int) {
	if w.conns[i].r.code == 0 {
		w.fail(i, errStatus.Error())
	} else {
		l.answered = true
		w.h2Forget(i)
		w.finish(i)
	}
	w.h2Spent(l)
}
