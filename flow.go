package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// step is one request of a flow. {{name}} in its url, header, json and form is
// replaced by a value an earlier step saved, or by {{user}} or {{turn}}.
type step struct {
	Name     string              `json:"name"`
	Method   string              `json:"method"`
	URL      string              `json:"url"`
	Header   map[string][]string `json:"header"`
	JSON     json.RawMessage     `json:"json"`
	Form     map[string]string   `json:"form"`
	Save     map[string]string   `json:"save"`     // name: path in the JSON reply, or header:Name
	Status   int                 `json:"status"`   // the one to expect; 0 = any below 400
	Contains string              `json:"contains"` // text the reply must have
	Once     bool                `json:"once"`     // only on each user's first turn
	Wait     string              `json:"wait"`     // pause after it

	wait time.Duration
}

// value is something a step saved. bare is set for numbers and booleans, so
// that "{{id}}" in a JSON body becomes 7 and not "7".
type value struct {
	text string
	bare bool
}

func loadFlow(r io.Reader, cfg *config) error {
	known := []string{"user", "turn"}
	repeats := false
	err := lines(r, func(line []byte) error {
		s := &step{Method: "GET"}
		d := json.NewDecoder(bytes.NewReader(line))
		d.DisallowUnknownFields() // a misspelt field would go unnoticed
		if err := d.Decode(s); err != nil {
			return err
		}
		if s.JSON != nil && s.Form != nil {
			return fmt.Errorf("give json or form, not both")
		}
		if s.Name == "" {
			s.Name = s.Method + " " + s.URL
		}
		if s.Wait != "" {
			var err error
			if s.wait, err = time.ParseDuration(s.Wait); err != nil {
				return err
			}
		}
		// Fill it in once with a stand-in for every value, so mistakes show
		// now and not halfway through the run.
		stand := map[string]value{}
		for _, k := range known {
			stand[k] = value{"1", true}
		}
		if _, err := s.request(stand); err != nil {
			return err
		}
		for k := range s.Save {
			known = append(known, k)
		}
		cfg.flow = append(cfg.flow, s)
		repeats = repeats || !s.Once
		return nil
	})
	if err == nil && !repeats {
		err = fmt.Errorf("every step is marked once, so there is nothing to repeat")
	}
	return err
}

// fill replaces each {{name}} in text by its value, as escape writes it.
func fill(text string, vars map[string]value, escape func(string) string) (string, error) {
	var b strings.Builder
	for {
		before, rest, ok := strings.Cut(text, "{{")
		b.WriteString(before)
		if !ok {
			return b.String(), nil
		}
		name, after, ok := strings.Cut(rest, "}}")
		v, known := vars[strings.TrimSpace(name)]
		if !ok || !known {
			return "", fmt.Errorf("{{%s}}: no earlier step saves it", strings.TrimSpace(name))
		}
		b.WriteString(escape(v.text))
		text = after
	}
}

func asIs(s string) string { return s }

func inURL(s string) string { return strings.ReplaceAll(url.QueryEscape(s), "+", "%20") }

func inJSON(s string) string {
	b, _ := json.Marshal(s) // a string always encodes
	return string(b[1 : len(b)-1])
}

func (s *step) request(vars map[string]value) (*http.Request, error) {
	t := target{Method: s.Method, Header: map[string][]string{}}
	var err error
	if t.URL, err = fill(s.URL, vars, inURL); err != nil {
		return nil, err
	}
	if _, err = checkURL(t.URL); err != nil {
		return nil, err
	}
	switch {
	case s.JSON != nil:
		text := string(s.JSON)
		for k, v := range vars {
			if v.bare {
				text = strings.ReplaceAll(text, `"{{`+k+`}}"`, v.text)
			}
		}
		if text, err = fill(text, vars, inJSON); err != nil {
			return nil, err
		}
		t.Body, t.Header["Content-Type"] = []byte(text), []string{"application/json"}
	case s.Form != nil:
		form := url.Values{}
		for k, v := range s.Form {
			if v, err = fill(v, vars, asIs); err != nil {
				return nil, err
			}
			form.Set(k, v)
		}
		t.Body, t.Header["Content-Type"] = []byte(form.Encode()), []string{"application/x-www-form-urlencoded"}
	}
	for k, vs := range s.Header {
		k = http.CanonicalHeaderKey(k)
		t.Header[k] = nil
		for _, v := range vs {
			if v, err = fill(v, vars, asIs); err != nil {
				return nil, err
			}
			t.Header[k] = append(t.Header[k], v)
		}
	}
	return t.request(), nil
}

// pick is the value at a path such as items.0.id in a JSON document.
func pick(doc any, path string) (value, bool) {
	for _, key := range strings.Split(path, ".") {
		switch d := doc.(type) {
		case map[string]any:
			v, ok := d[key]
			if !ok {
				return value{}, false
			}
			doc = v
		case []any:
			i, err := strconv.Atoi(key)
			if err != nil || i < 0 || i >= len(d) {
				return value{}, false
			}
			doc = d[i]
		default:
			return value{}, false
		}
	}
	switch d := doc.(type) {
	case string:
		return value{d, false}, true
	case json.Number:
		return value{d.String(), true}, true
	case bool:
		return value{strconv.FormatBool(d), true}, true
	}
	return value{}, false // null, a list or an object
}

// check says what is wrong with a reply, if anything, and saves from it.
func (s *step) check(code int, header http.Header, body []byte, vars map[string]value) error {
	if s.Status != 0 && code != s.Status {
		return fmt.Errorf("%s: status %d, expected %d", s.Name, code, s.Status)
	}
	if s.Status == 0 && code >= 400 {
		return fmt.Errorf("%s: status %d", s.Name, code)
	}
	if s.Contains == "" && len(s.Save) == 0 {
		return nil
	}
	body = plain(body)
	if !bytes.Contains(body, []byte(s.Contains)) {
		return fmt.Errorf("%s: the reply does not contain %q", s.Name, s.Contains)
	}
	var doc any
	for k, from := range s.Save {
		if name, ok := strings.CutPrefix(from, "header:"); ok {
			v := header.Get(strings.TrimSpace(name))
			if v == "" {
				return fmt.Errorf("%s: the reply has no %s header", s.Name, name)
			}
			vars[k] = value{v, false}
			continue
		}
		if doc == nil {
			d := json.NewDecoder(bytes.NewReader(body))
			d.UseNumber()
			if d.Decode(&doc) != nil {
				return fmt.Errorf("%s: the reply is not JSON", s.Name)
			}
		}
		v, ok := pick(doc, from)
		if !ok {
			return fmt.Errorf("%s: the reply has no %s", s.Name, from)
		}
		vars[k] = v
	}
	return nil
}

type stepCounts struct {
	lat    hist
	failed int
}

type flowCounts struct {
	time                  hist
	finished, failed, cut int
	steps                 []stepCounts
}

// run is one user's turn: every step in order, up to the first that fails.
// The first counts from when the turn was due, the others from when the user
// got to them.
func (u *user) run(j job) {
	u.vars["user"] = value{strconv.Itoa(u.id + 1), true}
	u.turn++
	u.vars["turn"] = value{strconv.Itoa(u.turn), true}
	first := true
	finish := func(count *int) {
		u.shard.mu.Lock()
		*count++
		if count == &u.finished {
			u.time.add(u.now() - j.due)
		}
		u.shard.mu.Unlock()
	}
	for i, s := range u.flow {
		if s.Once && u.once[i] {
			continue
		}
		sent := u.now()
		due := sent
		if first {
			due = j.due
		} else if sent >= u.end {
			finish(&u.cut)
			return
		}
		first = false
		code, err := u.step(s)
		u.count(due, sent, code, err == nil, false, err)
		u.shard.mu.Lock()
		c := &u.steps[i]
		c.lat.add(u.now() - due)
		if err != nil {
			c.failed++
		}
		u.shard.mu.Unlock()
		if err != nil {
			finish(&u.flowCounts.failed)
			return
		}
		u.once[i] = s.Once
		if left := u.end - u.now(); s.wait > 0 && left > 0 {
			time.Sleep(min(s.wait, time.Duration(left)))
		}
	}
	finish(&u.finished)
}

func (u *user) step(s *step) (int, error) {
	r, err := s.request(u.vars)
	if err != nil {
		return 0, err
	}
	for _, c := range u.jar.Cookies(r.URL) {
		r.AddCookie(c)
	}
	code, header, err := u.send(r, s.Contains != "" || len(s.Save) > 0)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", s.Name, err)
	}
	if len(header["Set-Cookie"]) > 0 {
		u.jar.SetCookies(r.URL, (&http.Response{Header: header}).Cookies())
	}
	return code, s.check(code, header, u.body.Bytes(), u.vars)
}

func (e *engine) flowSummary() *flowSummary {
	var sum flowCounts
	sum.steps = make([]stepCounts, len(e.flow))
	for _, s := range e.shards {
		sum.time.merge(&s.time)
		sum.finished += s.finished
		sum.failed += s.flowCounts.failed
		sum.cut += s.cut
		for i := range s.steps {
			sum.steps[i].lat.merge(&s.steps[i].lat)
			sum.steps[i].failed += s.steps[i].failed
		}
	}
	f := &flowSummary{Finished: sum.finished, Failed: sum.failed, Cut: sum.cut, TimeMs: percentiles(&sum.time)}
	for i := range sum.steps {
		c := &sum.steps[i]
		f.Steps = append(f.Steps, stepSummary{e.flow[i].Name, int(c.lat.n), c.failed, percentiles(&c.lat)})
	}
	return f
}
