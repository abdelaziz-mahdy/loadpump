package fast

import (
	"encoding/binary"
	"errors"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/abdelaziz-mahdy/loadpump/internal/load"
)

// The parts of HTTP/2 (RFC 9113) and its header compression (RFC 7541) that a
// load generator needs. Both sides' compression tables stay empty: a request
// is then the same bytes each time but for its stream number, and of a reply
// only the status, which comes first, has to be read.

const (
	frameData         = 0
	frameHeaders      = 1
	frameReset        = 3
	frameSettings     = 4
	framePing         = 6
	frameGoAway       = 7
	frameWindow       = 8
	frameContinuation = 9

	flagEndStream  = 0x1 // on settings and ping: an answer to ours
	flagAck        = 0x1
	flagEndHeaders = 0x4
	flagPadded     = 0x8
	flagPriority   = 0x20

	frameHead     = 9
	maxFrame      = 16 << 10 // the most a peer may send, as we do not raise it
	defaultWindow = 64<<10 - 1
	fullWindow    = 1<<31 - 1
)

func appendFrame(b []byte, kind, flags byte, stream uint32, body []byte) []byte {
	b = append(b, byte(len(body)>>16), byte(len(body)>>8), byte(len(body)), kind, flags)
	b = binary.BigEndian.AppendUint32(b, stream)
	return append(b, body...)
}

// h2Hello opens a connection: no compression table and no pushes for us, and
// windows so wide that the server never waits for us to read.
func h2Hello() []byte {
	var s []byte
	for _, kv := range [][2]uint32{{1, 0}, {2, 0}, {4, fullWindow}} {
		s = binary.BigEndian.AppendUint16(s, uint16(kv[0]))
		s = binary.BigEndian.AppendUint32(s, kv[1])
	}
	b := appendFrame([]byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"), frameSettings, 0, 0, s)
	return appendFrame(b, frameWindow, 0, 0, binary.BigEndian.AppendUint32(nil, fullWindow-defaultWindow))
}

// h2Request is a target as frames, with where each frame's stream number goes.
type h2Request struct {
	bytes   []byte
	streams []int
	body    int64
}

func (r *h2Request) add(kind, flags byte, body []byte) {
	r.streams = append(r.streams, len(r.bytes)+5)
	r.bytes = appendFrame(r.bytes, kind, flags, 0, body)
}

func hpackInt(b []byte, first byte, bits, n int) []byte {
	most := 1<<bits - 1
	if n < most {
		return append(b, first|byte(n))
	}
	b = append(b, first|byte(most))
	for n -= most; n >= 128; n >>= 7 {
		b = append(b, byte(n)|128)
	}
	return append(b, byte(n))
}

func hpackField(b []byte, name, value string) []byte {
	b = append(b, 0) // spelt out, and not to be kept in the table
	b = append(hpackInt(b, 0, 7, len(name)), name...)
	return append(hpackInt(b, 0, 7, len(value)), value...)
}

// wire2 is a target as HTTP/2 frames.
func wire2(t load.Target, u *url.URL) *h2Request {
	host, agent := u.Host, "loadpump"
	var rest []byte
	names := make([]string, 0, len(t.Header))
	for k := range t.Header {
		names = append(names, k)
	}
	slices.Sort(names)
	for _, k := range names {
		for _, v := range t.Header[k] {
			switch name := strings.ToLower(k); name {
			case "host":
				host = v
			case "user-agent":
				agent = v
			case "connection", "keep-alive", "transfer-encoding", "upgrade", "content-length":
				// about an HTTP/1.1 connection, or set below
			default:
				rest = hpackField(rest, name, v)
			}
		}
	}
	h := hpackField(nil, ":method", t.Method)
	h = hpackField(h, ":scheme", u.Scheme)
	h = hpackField(h, ":authority", host)
	h = hpackField(h, ":path", u.RequestURI())
	h = hpackField(h, "user-agent", agent)
	if t.Body != nil {
		h = hpackField(h, "content-length", strconv.Itoa(len(t.Body)))
	}
	h = append(h, rest...)

	r := &h2Request{body: int64(len(t.Body))}
	kind, end := byte(frameHeaders), byte(0)
	if len(t.Body) == 0 {
		end = flagEndStream
	}
	for len(h) > maxFrame {
		r.add(kind, end, h[:maxFrame])
		h, kind, end = h[maxFrame:], frameContinuation, 0
	}
	r.add(kind, end|flagEndHeaders, h)
	for b := t.Body; len(b) > 0; {
		n := min(len(b), maxFrame)
		flags := byte(0)
		if n == len(b) {
			flags = flagEndStream
		}
		r.add(frameData, flags, b[:n])
		b = b[n:]
	}
	return r
}

var errStatus = errors.New("an HTTP/2 reply without a status at its start")

// h2Status reads the status off the start of a reply's header block.
func h2Status(b []byte) (int, error) {
	for len(b) > 0 && b[0]&0xe0 == 0x20 { // the table's size, which is 0
		if b[0]&0x1f == 0x1f {
			for b = b[1:]; len(b) > 0 && b[0]&128 != 0; b = b[1:] {
			}
		}
		if len(b) == 0 {
			return 0, errStatus
		}
		b = b[1:]
	}
	if len(b) == 0 {
		return 0, errStatus
	}
	first := b[0]
	if first&128 != 0 {
		if i := int(first & 127); i >= 8 && i <= 14 {
			return [7]int{200, 204, 206, 304, 400, 404, 500}[i-8], nil
		}
		return 0, errStatus
	}
	name := first & 15
	if first&0xc0 == 0x40 {
		name = first & 63
	}
	b = b[1:]
	if name == 0 { // spelt out
		if len(b) < 8 || string(b[:8]) != "\x07:status" {
			return 0, errStatus
		}
		b = b[8:]
	} else if name < 8 || name > 14 {
		return 0, errStatus
	}
	if len(b) == 0 || len(b) < 1+int(b[0]&127) {
		return 0, errStatus
	}
	value, code, n := b[1:1+int(b[0]&127)], 0, 0
	if b[0]&128 == 0 {
		for _, c := range value {
			if c < '0' || c > '9' {
				return 0, errStatus
			}
			code, n = code*10+int(c-'0'), n+1
		}
	} else { // Huffman: 0 to 2 are five bits, 3 to 9 are six
		bits, have := uint32(0), 0
		for _, c := range value {
			bits, have = bits<<8|uint32(c), have+8
			for n < 3 && have >= 5 {
				if d := bits >> (have - 5) & 31; d <= 2 {
					code, n, have = code*10+int(d), n+1, have-5
				} else if have < 6 {
					break
				} else if d := bits >> (have - 6) & 63; d >= 25 && d <= 31 {
					code, n, have = code*10+int(d-22), n+1, have-6
				} else {
					return 0, errStatus
				}
			}
		}
	}
	if n != 3 || code < 100 {
		return 0, errStatus
	}
	return code, nil
}
