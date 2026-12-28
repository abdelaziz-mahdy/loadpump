package main

import (
	"fmt"
	"net/http"
	"strconv"
	"time"
)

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
