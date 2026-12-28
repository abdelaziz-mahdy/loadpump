package fast

import (
	"bytes"
	"errors"
)

var errReply = errors.New("malformed reply")

const (
	inHead      = iota
	inBody      // left bytes to go
	inChunkSize // reading a chunk-size line into left
	inChunkData // left bytes to go, its CRLF included
	inTrailer
	inClose // body ends when the connection does
	done
)

// reply reads one HTTP/1.1 reply as its bytes arrive, keeping only what the
// summary needs. With keep set, the body is kept for the needle check.
type reply struct {
	state int
	head  []byte // the status line and headers, only while incomplete
	code  int
	left  int64
	line  int // bytes of the current trailer line
	ext   bool
	size  int64 // every byte of the reply
	close bool
	keep  bool
	body  []byte
}

func (r *reply) reset() {
	*r = reply{head: r.head[:0], body: r.body[:0], keep: r.keep}
}

// feed takes the next bytes. Anything after the reply's end is an error: only
// one request is ever in flight on a connection.
func (r *reply) feed(b []byte) error {
	r.size += int64(len(b))
	for len(b) > 0 {
		switch r.state {
		case inHead:
			head := b
			if len(r.head) > 0 {
				r.head = append(r.head, b...)
				head = r.head
			}
			end := bytes.Index(head, []byte("\r\n\r\n"))
			if end < 0 {
				if len(r.head) == 0 {
					r.head = append(r.head, b...)
				}
				if len(r.head) > 64<<10 {
					return errReply
				}
				return nil
			}
			b = head[end+4:]
			if len(r.head) > 0 {
				b = bytes.Clone(b) // parseHead may reuse r.head
			}
			if err := r.parseHead(head[:end+2]); err != nil {
				return err
			}
		case inBody, inChunkData:
			n := min(int64(len(b)), r.left)
			if r.keep {
				data := n
				if r.state == inChunkData {
					data = min(n, max(r.left-2, 0)) // not the CRLF
				}
				r.body = append(r.body, b[:data]...)
			}
			b, r.left = b[n:], r.left-n
			if r.left == 0 {
				if r.state == inBody {
					r.state = done
				} else {
					r.state, r.ext = inChunkSize, false
				}
			}
		case inChunkSize:
			c := b[0]
			b = b[1:]
			switch {
			case c == '\n' && r.left == 0:
				r.state, r.line = inTrailer, 0
			case c == '\n':
				r.state, r.left = inChunkData, r.left+2
			case c == '\r' || r.ext:
			case c == ';' || c == ' ':
				r.ext = true
			default:
				d := unhex(c)
				if d < 0 || r.left > 1<<40 {
					return errReply
				}
				r.left = r.left<<4 | d
			}
		case inTrailer:
			c := b[0]
			b = b[1:]
			if c == '\n' {
				if r.line == 0 {
					r.state = done
				}
				r.line = 0
			} else if c != '\r' {
				r.line++
			}
		case inClose:
			if r.keep {
				r.body = append(r.body, b...)
			}
			b = nil
		case done:
			return errReply
		}
	}
	return nil
}

func unhex(c byte) int64 {
	switch {
	case c >= '0' && c <= '9':
		return int64(c - '0')
	case c|32 >= 'a' && c|32 <= 'f':
		return int64(c|32-'a') + 10
	}
	return -1
}

// parseHead reads a full head, each line with its CRLF.
func (r *reply) parseHead(h []byte) error {
	if len(h) < 14 || string(h[:7]) != "HTTP/1." {
		return errReply
	}
	for _, c := range h[9:12] {
		if c < '0' || c > '9' {
			return errReply
		}
		r.code = r.code*10 + int(c-'0')
	}
	if r.code < 200 { // 100 Continue, 103 Early Hints: the real reply follows
		r.code, r.head = 0, r.head[:0]
		return nil
	}
	r.close = h[7] == '0'
	length, chunked := int64(-1), false
	for i := bytes.IndexByte(h, '\n') + 1; i < len(h); {
		n := bytes.IndexByte(h[i:], '\n')
		if n < 1 {
			return errReply
		}
		line := h[i : i+n-1]
		i += n + 1
		// Only these three headers matter; skip the rest on their first letter.
		if len(line) == 0 || (line[0]|32 != 'c' && line[0]|32 != 't') {
			continue
		}
		name, value, ok := bytes.Cut(line, []byte(":"))
		if !ok {
			return errReply
		}
		value = bytes.TrimSpace(value)
		switch {
		case bytes.EqualFold(name, []byte("content-length")):
			length = 0
			if len(value) == 0 || len(value) > 15 {
				return errReply
			}
			for _, c := range value {
				if c < '0' || c > '9' {
					return errReply
				}
				length = length*10 + int64(c-'0')
			}
		case bytes.EqualFold(name, []byte("transfer-encoding")):
			chunked = bytes.EqualFold(value, []byte("chunked"))
		case bytes.EqualFold(name, []byte("connection")):
			if bytes.EqualFold(value, []byte("close")) {
				r.close = true
			} else if bytes.EqualFold(value, []byte("keep-alive")) {
				r.close = false
			}
		}
	}
	switch {
	case r.code == 204 || r.code == 304 || (!chunked && length == 0):
		r.state = done
	case chunked:
		r.state, r.left, r.ext = inChunkSize, 0, false
	case length > 0:
		r.state, r.left = inBody, length
	default:
		r.state, r.close = inClose, true
	}
	return nil
}
