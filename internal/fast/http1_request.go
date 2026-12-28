package fast

import (
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/abdelaziz-mahdy/loadpump/internal/load"
)

// wire is a target as HTTP/1.1 bytes.
func wire(t load.Target, u *url.URL) []byte {
	b := fmt.Appendf(nil, "%s %s HTTP/1.1\r\n", t.Method, u.RequestURI())
	add := func(name, value string) {
		for k := range t.Header {
			if strings.EqualFold(k, name) {
				return // the target sets its own
			}
		}
		b = fmt.Appendf(b, "%s: %s\r\n", name, value)
	}
	add("Host", u.Host)
	add("User-Agent", "loadpump")
	if t.Body != nil {
		add("Content-Length", strconv.Itoa(len(t.Body)))
	}
	names := make([]string, 0, len(t.Header))
	for k := range t.Header {
		names = append(names, k)
	}
	slices.Sort(names)
	for _, k := range names {
		for _, v := range t.Header[k] {
			b = fmt.Appendf(b, "%s: %s\r\n", k, v)
		}
	}
	return append(append(b, "\r\n"...), t.Body...)
}
