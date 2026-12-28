package main

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// stage is a stretch of the run in which the rate moves evenly from one value
// to another.
type stage struct {
	from, to float64 // requests a second
	seconds  float64
	first    float64 // requests due before this stage
	begin    float64 // seconds before this stage
}

func (s stage) requests() float64 { return (s.from + s.to) / 2 * s.seconds }

type plan []stage

// parseStages reads "30s:1000,1m:1000,10s:0": over 30 s go to 1000 a second,
// stay there for a minute, then go down to 0. It starts at rate.
func parseStages(text string, rate float64) (plan, error) {
	var p plan
	at := stage{to: rate}
	for _, part := range strings.Split(text, ",") {
		d, r, ok := strings.Cut(strings.TrimSpace(part), ":")
		length, err := time.ParseDuration(d)
		to, err2 := strconv.ParseFloat(r, 64)
		if !ok || err != nil || err2 != nil || length <= 0 || !(to >= 0) || math.IsInf(to, 0) {
			return nil, fmt.Errorf("-stages: %q is not duration:rate, as in 30s:1000", part)
		}
		at = stage{from: at.to, to: to, seconds: length.Seconds(),
			first: at.first + at.requests(), begin: at.begin + at.seconds}
		p = append(p, at)
	}
	if p.peak() == 0 {
		return nil, fmt.Errorf("-stages: the rate never leaves 0")
	}
	return p, nil
}

func (p plan) peak() float64 {
	most := 0.0
	for _, s := range p {
		most = max(most, s.from, s.to)
	}
	return most
}

func (p plan) length() int64 {
	last := p[len(p)-1]
	return int64(math.Round((last.begin + last.seconds) * 1e9))
}

// at is when the n-th request is due, in nanoseconds from the start. Past the
// last one it is the end of the run.
func (p plan) at(n float64) int64 {
	for _, s := range p {
		left := n - s.first
		if left >= s.requests() {
			continue
		}
		if left <= 0 {
			return int64(s.begin * 1e9)
		}
		// Solve from*t + slope*t*t/2 = left, in the form that also holds
		// for a slope of 0.
		slope := (s.to - s.from) / s.seconds
		t := 2 * left / (s.from + math.Sqrt(max(s.from*s.from+2*slope*left, 0)))
		return int64((s.begin + min(t, s.seconds)) * 1e9)
	}
	return p.length()
}
