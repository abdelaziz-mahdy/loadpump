package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
)

// target is one request, as vegeta writes it.
type target struct {
	Method string              `json:"method"`
	URL    string              `json:"url"`
	Header map[string][]string `json:"header"`
	Body   []byte              `json:"body"`
}

// config is what to send, and how.
type config struct {
	rate     float64 // of all workers together, the highest with a plan; 0 = closed loop
	plan     plan    // nil = the same rate throughout
	duration int64
	timeout  int64
	needle   []byte
	live     io.Writer // nil = off
	giveUp   *giveUp   // nil = never

	targets []target
	flow    []*step // set = run these in order instead of targets

	http2    bool
	streams  int // requests at once on a connection
	insecure bool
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

func checkURL(text string) (*url.URL, error) {
	u, err := url.Parse(text)
	if err != nil {
		return nil, err
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return nil, fmt.Errorf("%q: give a full http:// or https:// address", text)
	}
	return u, nil
}

func load(r io.Reader, cfg *config) error {
	return lines(r, func(line []byte) error {
		var t target
		if err := json.Unmarshal(line, &t); err != nil {
			return err
		}
		if t.Method == "" {
			t.Method = "GET"
		}
		if _, err := checkURL(t.URL); err != nil {
			return err
		}
		cfg.targets = append(cfg.targets, t)
		return nil
	})
}

// input fills in the requests: a targets file, a flow, or one GET of a URL.
func input(targets, flow string, args []string, cfg *config) error {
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
		if _, err := checkURL(args[0]); err != nil {
			return err
		}
		cfg.targets = []target{{Method: "GET", URL: args[0]}}
		return nil
	}
	f, err := os.Open(targets + flow)
	if err != nil {
		return err
	}
	defer f.Close()
	if flow != "" {
		err = loadFlow(f, cfg)
	} else {
		err = load(f, cfg)
	}
	if err != nil {
		return fmt.Errorf("%s: %w", f.Name(), err)
	}
	return nil
}

// request is t as Go's client takes it. The address was checked before.
func request(t target) *http.Request {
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
