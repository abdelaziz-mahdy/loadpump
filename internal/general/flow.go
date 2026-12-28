package general

import (
	"fmt"
	"net/http"
	"time"

	"github.com/abdelaziz-mahdy/loadpump/internal/load"
)

type stepCounts struct {
	lat    load.Hist
	failed int
}

type flowCounts struct {
	time                  load.Hist
	finished, failed, cut int
	steps                 []stepCounts
}

// run is one user's turn: every step in order, up to the first that fails.
// The first counts from when the turn was due, the others from when the user
// got to them.
func (u *user) run(j job) {
	u.vars["user"] = load.Number(u.id + 1)
	u.turn++
	u.vars["turn"] = load.Number(u.turn)
	first := true
	finish := func(count *int) {
		u.shard.mu.Lock()
		*count++
		if count == &u.finished {
			u.time.Add(u.now() - j.due)
		}
		u.shard.mu.Unlock()
	}
	for i, s := range u.Flow {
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
		c.lat.Add(u.now() - due)
		if err != nil {
			c.failed++
		}
		u.shard.mu.Unlock()
		if err != nil {
			finish(&u.flowCounts.failed)
			return
		}
		u.once[i] = s.Once
		if left := u.end - u.now(); s.Pause > 0 && left > 0 {
			time.Sleep(min(s.Pause, time.Duration(left)))
		}
	}
	finish(&u.finished)
}

func (u *user) step(s *load.Step) (int, error) {
	r, err := s.Request(u.vars)
	if err != nil {
		return 0, err
	}
	if u.Redirects == 0 { // else the client does it, for each address on the way
		for _, c := range u.jar.Cookies(r.URL) {
			r.AddCookie(c)
		}
	}
	code, header, err := u.send(r, s.Contains != "" || len(s.Save) > 0)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", s.Name, err)
	}
	if u.Redirects == 0 && len(header["Set-Cookie"]) > 0 {
		u.jar.SetCookies(r.URL, (&http.Response{Header: header}).Cookies())
	}
	return code, s.Check(code, header, u.body.Bytes(), u.vars)
}

func (e *engine) flowSummary() *load.FlowSummary {
	var sum flowCounts
	sum.steps = make([]stepCounts, len(e.Flow))
	for _, s := range e.shards {
		sum.time.Merge(&s.time)
		sum.finished += s.finished
		sum.failed += s.flowCounts.failed
		sum.cut += s.cut
		for i := range s.steps {
			sum.steps[i].lat.Merge(&s.steps[i].lat)
			sum.steps[i].failed += s.steps[i].failed
		}
	}
	f := &load.FlowSummary{Finished: sum.finished, Failed: sum.failed, Cut: sum.cut, TimeMs: load.Percentiles(&sum.time)}
	for i := range sum.steps {
		c := &sum.steps[i]
		f.Steps = append(f.Steps, load.StepSummary{Name: e.Flow[i].Name, Requests: int(c.lat.N), Failed: c.failed, LatencyMs: load.Percentiles(&c.lat)})
	}
	return f
}
