package load

import (
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestHistogramPercentiles(t *testing.T) {
	var h Hist
	var all []int64
	for range 100_000 {
		v := int64(rand.ExpFloat64() * 3e6)
		h.Add(v)
		all = append(all, v)
	}
	slices.Sort(all)
	for _, q := range []float64{0.5, 0.9, 0.99, 0.999} {
		want := float64(all[int(q*float64(len(all)))-1])
		if got := float64(h.at(q)); got < want*0.99 || got > want*1.01 {
			t.Errorf("p%v = %v, exact %v", q*100, got, want)
		}
	}
	for i := 1; i < buckets; i++ {
		if bucket(upper(i)) != i || bucket(upper(i-1)+1) != i {
			t.Fatalf("bucket %d does not line up", i)
		}
	}
}

func TestRejectsWhatItCannotDo(t *testing.T) {
	for _, bad := range []string{`{"method":"GET","url":"ftp://a/"}`, `{"method":"GET","url":"/path"}`, "", "nonsense"} {
		if ReadTargets(strings.NewReader(bad), &Config{}) == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestStages(t *testing.T) {
	p, err := ParseStages("2s:100, 3s:100,2s:0,1s:0,1s:50", 0)
	if err != nil {
		t.Fatal(err)
	}
	if p.Peak() != 100 || p.Length() != int64(9*time.Second) {
		t.Fatal(p.Peak(), p.Length())
	}
	// 100 climbing, 300 level, 100 falling, none, 25 climbing.
	for n, want := range map[float64]float64{0: 0, 25: 1, 100: 2, 250: 3.5, 400: 5, 475: 6, 500: 8, 506.25: 8.5, 525: 9, 9999: 9} {
		if got := float64(p.At(n)) / 1e9; math.Abs(got-want) > 1e-6 {
			t.Errorf("request %v at %v s, want %v", n, got, want)
		}
	}
	for n := range 525 {
		if p.At(float64(n)) > p.At(float64(n+1)) {
			t.Fatalf("request %d is due after the next", n)
		}
	}
	for _, bad := range []string{"", "10", "1s", "1s:-1", "0s:5", "1s:0", "x:5", "1s:NaN", "1s:Inf"} {
		if _, err := ParseStages(bad, 0); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestRejectsBadFlows(t *testing.T) {
	for _, bad := range []string{
		`{"url":"http://a/{{token}}"}`,
		`{"url":"http://a/","sav":{"a":"b"}}`,
		`{"url":"http://a/","wait":"5"}`,
		`{"url":"http://a/","once":true}`,
		`{"url":"/a"}`,
		`{"url":"http://a/","json":{},"form":{}}`,
		`{"url":"http://a/{{user"}`,
		"",
	} {
		if ReadFlow(strings.NewReader(bad), &Config{}) == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}
