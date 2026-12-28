// Package load is what both engines share: what to send, when to send it, and
// what came of it.
package load

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
)

// Target is one request, as vegeta writes it.
type Target struct {
	Method string              `json:"method"`
	URL    string              `json:"url"`
	Header map[string][]string `json:"header"`
	Body   []byte              `json:"body"`
}

// Config is what to send, and how.
type Config struct {
	Rate     float64 // of all workers together, the highest with a plan; 0 = closed loop
	Plan     plan    // nil = the same rate throughout
	Duration int64
	Timeout  int64
	Needle   []byte
	Live     io.Writer // nil = off
	GiveUp   *GiveUp   // nil = never

	Targets []Target
	Flow    []*Step // set = run these in order instead of targets

	Http2       bool
	Streams     int // requests at once on a connection
	Requests    int // stop after this many; 0 = at Duration. Only for a closed loop
	NoKeepAlive bool

	Insecure bool
	Roots    *x509.CertPool    // nil = the system's
	Certs    []tls.Certificate // to show the server

	ConnectTo string             // host:port or unix:/path in place of the URL's; "" = the URL's
	Proxy     *url.URL           // nil = none
	Redirects int                // how many to follow
	Data      []map[string]Value // one for each user of a flow
}

// TLS is how to reach host over TLS, or anything if host is "".
func (c *Config) TLS(host string) *tls.Config {
	return &tls.Config{ServerName: host, InsecureSkipVerify: c.Insecure, RootCAs: c.Roots, Certificates: c.Certs,
		DynamicRecordSizingDisabled: true, ClientSessionCache: tls.NewLRUClientSessionCache(0)}
}

// Dial is the network and address to connect to for a URL's address.
func (c *Config) Dial(address string) (network, to string) {
	if path, ok := strings.CutPrefix(c.ConnectTo, "unix:"); ok {
		return "unix", path
	}
	if c.ConnectTo != "" {
		address = c.ConnectTo
	}
	return "tcp", address
}

// lines calls f with each line that is not blank.
func lines(r io.Reader, f func(line []byte) error) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(nil, 16<<20)
	n := 0
	for i := 1; sc.Scan(); i++ {
		if len(bytes.TrimSpace(sc.Bytes())) == 0 {
			continue
		}
		n++
		if err := f(sc.Bytes()); err != nil {
			return fmt.Errorf("line %d: %w", i, err)
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("no requests")
	}
	return nil
}

func CheckURL(text string) (*url.URL, error) {
	u, err := url.Parse(text)
	if err != nil {
		return nil, err
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return nil, fmt.Errorf("%q: give a full http:// or https:// address", text)
	}
	return u, nil
}

func ReadTargets(r io.Reader, cfg *Config) error {
	return lines(r, func(line []byte) error {
		var t Target
		if err := json.Unmarshal(line, &t); err != nil {
			return err
		}
		if t.Method == "" {
			t.Method = "GET"
		}
		if _, err := CheckURL(t.URL); err != nil {
			return err
		}
		cfg.Targets = append(cfg.Targets, t)
		return nil
	})
}

// Input fills in the requests: a targets file, a flow, or one GET of a URL.
func Input(targets, flow string, args []string, cfg *Config) error {
	given := len(args)
	for _, path := range []string{targets, flow} {
		if path != "" {
			given++
		}
	}
	if given != 1 {
		return fmt.Errorf("give one URL, -targets or -flow (see -help); flags go before the URL")
	}
	if len(args) == 1 {
		if _, err := CheckURL(args[0]); err != nil {
			return err
		}
		cfg.Targets = []Target{{Method: "GET", URL: args[0]}}
		return nil
	}
	f, err := os.Open(targets + flow)
	if err != nil {
		return err
	}
	defer f.Close()
	if flow != "" {
		err = ReadFlow(f, cfg)
	} else {
		err = ReadTargets(f, cfg)
	}
	if err != nil {
		return fmt.Errorf("%s: %w", f.Name(), err)
	}
	return nil
}

// Request is t as Go's client takes it. The address was checked before.
func Request(t Target) *http.Request {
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
