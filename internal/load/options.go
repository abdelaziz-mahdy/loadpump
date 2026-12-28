package load

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/textproto"
	"os"
	"strconv"
	"strings"
	"time"
)

// Headers collects -H flags.
type Headers map[string][]string

func (h Headers) String() string { return "" }

func (h Headers) Set(text string) error {
	name, value, ok := strings.Cut(text, ":")
	if name = strings.TrimSpace(name); !ok || name == "" {
		return fmt.Errorf("write it as \"Name: value\"")
	}
	name = textproto.CanonicalMIMEHeaderKey(name)
	h[name] = append(h[name], strings.TrimSpace(value))
	return nil
}

func (h Headers) SetUser(user string) {
	h["Authorization"] = []string{"Basic " + base64.StdEncoding.EncodeToString([]byte(user))}
}

// addTo adds to a request the headers it does not set itself.
func (h Headers) addTo(own map[string][]string) map[string][]string {
	all := map[string][]string{}
	for k, v := range own {
		all[textproto.CanonicalMIMEHeaderKey(k)] = append(all[textproto.CanonicalMIMEHeaderKey(k)], v...)
	}
	for k, v := range h {
		if _, ok := all[k]; !ok {
			all[k] = v
		}
	}
	return all
}

// AddHeaders puts h on every request.
func (c *Config) AddHeaders(h Headers) {
	if len(h) == 0 {
		return
	}
	for i := range c.Targets {
		c.Targets[i].Header = h.addTo(c.Targets[i].Header)
	}
	for _, s := range c.Flow {
		s.Header = h.addTo(s.Header)
	}
}

// SetBody is for -method and -body, with a single URL. As with curl, @file is
// the contents of a file, and a request with a body is a POST.
func (c *Config) SetBody(method, body string) error {
	t := &c.Targets[0]
	if body != "" {
		t.Method, t.Body = "POST", []byte(body)
		if path, ok := strings.CutPrefix(body, "@"); ok {
			var err error
			if t.Body, err = os.ReadFile(path); err != nil {
				return err
			}
		}
		if json.Valid(t.Body) {
			t.Header = map[string][]string{"Content-Type": {"application/json"}}
		}
	}
	if method != "" {
		t.Method = strings.ToUpper(method)
	}
	return nil
}

// ReadCerts loads the PEM files of -cacert, -cert and -key.
func (c *Config) ReadCerts(ca, cert, key string) error {
	if ca != "" {
		pem, err := os.ReadFile(ca)
		if err != nil {
			return err
		}
		c.Roots = x509.NewCertPool()
		if !c.Roots.AppendCertsFromPEM(pem) {
			return fmt.Errorf("%s: no certificate in it", ca)
		}
	}
	if cert == "" && key == "" {
		return nil
	}
	if key == "" {
		key = cert // both in one file
	}
	pair, err := tls.LoadX509KeyPair(cert, key)
	c.Certs = []tls.Certificate{pair}
	return err
}

// ReadData reads what -data gives each user of a flow: one JSON object a line.
// Its fields are values as if an earlier step had saved them.
func ReadData(r io.Reader, cfg *Config) error {
	return lines(r, func(line []byte) error {
		var doc map[string]any
		d := json.NewDecoder(bytes.NewReader(line))
		d.UseNumber()
		if err := d.Decode(&doc); err != nil {
			return err
		}
		row := map[string]Value{}
		for k, x := range doc {
			v, ok := pick([]any{x}, "0")
			if !ok {
				return fmt.Errorf("%q is not a text, number or true/false", k)
			}
			row[k] = v
		}
		for k := range row {
			if len(cfg.Data) > 0 {
				if _, ok := cfg.Data[0][k]; !ok {
					return fmt.Errorf("%q is not on the first line", k)
				}
			}
		}
		if len(cfg.Data) > 0 && len(row) != len(cfg.Data[0]) {
			return fmt.Errorf("it does not have every field of the first line")
		}
		cfg.Data = append(cfg.Data, row)
		return nil
	})
}

// Expectation is one condition of -expect, such as p99<100ms.
type Expectation struct {
	text  string
	what  string
	below bool
	limit float64
}

func ParseExpect(text string) ([]Expectation, error) {
	var all []Expectation
	for part := range strings.SplitSeq(text, ",") {
		part = strings.TrimSpace(part)
		i := strings.IndexAny(part, "<>")
		if i < 0 {
			return nil, fmt.Errorf("%q: write it as p99<100ms, failed<1%% or rate>500", part)
		}
		e := Expectation{text: part, what: strings.TrimSpace(part[:i]), below: part[i] == '<'}
		limit := strings.TrimSpace(part[i+1:])
		var err error
		switch e.what {
		case "p50", "p90", "p99", "p999", "max", "mean":
			var d time.Duration
			d, err = time.ParseDuration(limit)
			e.limit = float64(d) / 1e6
		case "failed":
			if !strings.HasSuffix(limit, "%") {
				err = fmt.Errorf("give a share, such as 1%%")
				break
			}
			e.limit, err = strconv.ParseFloat(strings.TrimSuffix(limit, "%"), 64)
		case "rate":
			e.limit, err = strconv.ParseFloat(limit, 64)
		default:
			err = fmt.Errorf("it can be p50, p90, p99, p999, max, mean, failed or rate")
		}
		if err != nil {
			return nil, fmt.Errorf("%q: %w", part, err)
		}
		all = append(all, e)
	}
	return all, nil
}

// Missed says which of the expectations s did not meet. seconds is how long
// the run was.
func (s *Summary) Missed(all []Expectation, seconds float64) (missed []string) {
	bad := s.Requests - s.Success + s.RPCFailed
	for _, e := range all {
		got, unit := s.LatencyMs[e.what], " ms"
		switch e.what {
		case "failed":
			got, unit = 100*float64(bad)/float64(max(s.Requests, 1)), "%"
		case "rate":
			got, unit = float64(s.Requests-bad)/seconds, " good replies a second"
		}
		if s.Requests == 0 || (got < e.limit) != e.below || got == e.limit {
			missed = append(missed, fmt.Sprintf("expected %s, got %.2f%s", e.text, got, unit))
		}
	}
	return missed
}

// Seconds is how long the sending took: as planned, unless it ended before.
func (s *Summary) Seconds(cfg *Config) float64 {
	switch {
	case s.StoppedS > 0:
		return s.StoppedS
	case cfg.Requests > 0:
		return max(s.SpanS, 1e-9)
	}
	return float64(cfg.Duration) / 1e9
}
