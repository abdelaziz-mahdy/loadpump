package fast

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"strings"
	"testing"

	"github.com/abdelaziz-mahdy/loadpump/internal/load"
)

// Every way of ending a body, fed whole and in every split.
func TestReplies(t *testing.T) {
	for name, c := range map[string]struct {
		raw, body string
		code      int
		close     bool
	}{
		"length":  {"HTTP/1.1 200 OK\r\ncontent-length: 5\r\nDate: x\r\n\r\nhello", "hello", 200, false},
		"empty":   {"HTTP/1.1 201 Created\r\nContent-Length: 0\r\n\r\n", "", 201, false},
		"none":    {"HTTP/1.1 204 No Content\r\n\r\n", "", 204, false},
		"chunked": {"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n10;x=1\r\n0123456789abcdef\r\n0\r\n\r\n", "hello0123456789abcdef", 200, false},
		"trailer": {"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\n0\r\nX: y\r\n\r\n", "a", 200, false},
		"close":   {"HTTP/1.1 500 Oops\r\nConnection: close\r\nContent-Length: 2\r\n\r\nno", "no", 500, true},
		"early":   {"HTTP/1.1 103 Early Hints\r\nLink: x\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nhi", "hi", 200, false},
		"1.0":     {"HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\nhi", "hi", 200, true},
	} {
		for cut := 0; cut < len(c.raw); cut++ {
			r := reply{keep: true}
			if err := r.feed([]byte(c.raw[:cut])); err != nil {
				t.Fatalf("%s cut %d: %v", name, cut, err)
			}
			if r.state == done {
				t.Fatalf("%s cut %d: done too early", name, cut)
			}
			if err := r.feed([]byte(c.raw[cut:])); err != nil {
				t.Fatalf("%s cut %d: %v", name, cut, err)
			}
			body := strings.ReplaceAll(string(r.body), "\r\n", "")
			if r.state != done || r.code != c.code || r.close != c.close || body != c.body || r.size != int64(len(c.raw)) {
				t.Fatalf("%s cut %d: got %+v body %q", name, cut, r, body)
			}
		}
	}
	for _, bad := range []string{"nonsense\r\n\r\n....", "HTTP/1.1 200 OK\r\nContent-Length: x\r\n\r\n", "HTTP/1.1 204 No\r\n\r\nextra"} {
		if (&reply{}).feed([]byte(bad)) == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestHTTP2Status(t *testing.T) {
	for text, want := range map[string]int{
		"\x88":                   200,
		"\x8d rest":              404,
		"\x20\x88":               200, // after a table size
		"\x3f\xe1\x1f\x88":       200,
		"\x08\x03201":            201,
		"\x48\x03429":            429,
		"\x18\x03503":            503,
		"\x48\x82\x10\x03":       201, // Huffman, as nginx and Go send it
		"\x48\x82\x64\x02":       302,
		"\x48\x83\x6d\xd6\xff":   575,
		"\x48\x81\x10":           0, // not three digits
		"\x00\x07:status\x03418": 418,
		"\x08\x0320":             0,
		"\x08\x03abc":            0,
		"\xbe":                   0, // in a table that must be empty
		"\x00\x04date\x01x":      0,
		"":                       0,
		"\x3f\xff":               0,
	} {
		if got, err := h2Status([]byte(text)); got != want || (err == nil) != (want != 0) {
			t.Errorf("%q: %d %v, want %d", text, got, err, want)
		}
	}
	for code := 100; code < 1000; code++ { // every digit in every place
		if got, err := h2Status(huffman(code)); got != code || err != nil {
			t.Fatalf("%d read as %d, %v", code, got, err)
		}
	}
}

func huffman(code int) []byte {
	bits, n := uint32(0), 0
	for _, d := range []int{code / 100, code / 10 % 10, code % 10} {
		if d <= 2 {
			bits, n = bits<<5|uint32(d), n+5
		} else {
			bits, n = bits<<6|uint32(d+22), n+6
		}
	}
	for n%8 != 0 {
		bits, n = bits<<1|1, n+1
	}
	b := []byte{0x48, byte(0x80 | n/8)}
	for n -= 8; n >= 0; n -= 8 {
		b = append(b, byte(bits>>n))
	}
	return b
}

// A body sent in several chunks is kept without the framing between them.
func TestKeptBodyIsUnchunked(t *testing.T) {
	var z bytes.Buffer
	w := gzip.NewWriter(&z)
	w.Write([]byte("all good here"))
	w.Close()
	b := z.String()
	wire := "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
	for _, c := range []string{b[:10], b[10:25], b[25:]} {
		wire += fmt.Sprintf("%X\r\n%s\r\n", len(c), c)
	}
	wire += "0\r\n\r\n"
	for step := 1; step <= len(wire); step++ { // however the bytes arrive
		r := reply{keep: true}
		for i := 0; i < len(wire); i += step {
			if err := r.feed([]byte(wire[i:min(i+step, len(wire))])); err != nil {
				t.Fatal(step, err)
			}
		}
		if r.state != done || string(load.Plain(r.body)) != "all good here" {
			t.Fatalf("step %d: state %d, body %q", step, r.state, load.Plain(r.body))
		}
	}
}
