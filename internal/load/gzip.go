package load

import (
	"bytes"
	"compress/gzip"
	"io"
)

// Plain is the body as the app meant it: unpacked when it is gzip.
func Plain(b []byte) []byte {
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
