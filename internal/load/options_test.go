package load

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestExpect(t *testing.T) {
	all, err := ParseExpect("p99<100ms, failed<1%,rate>500")
	if err != nil {
		t.Fatal(err)
	}
	s := Summary{Requests: 1000, Success: 995, RPCFailed: 1, LatencyMs: map[string]float64{"p99": 99}}
	if m := s.Missed(all, 1); len(m) != 0 {
		t.Fatal(m)
	}
	s.LatencyMs["p99"], s.Success = 100, 900
	if m := s.Missed(all, 2); len(m) != 3 || m[0] != "expected p99<100ms, got 100.00 ms" || m[1] != "expected failed<1%, got 10.10%" || m[2] != "expected rate>500, got 449.50 good replies a second" {
		t.Fatalf("%q", m)
	}
	if m := (&Summary{}).Missed(all, 1); len(m) != 3 {
		t.Fatal("a run without a reply met", m)
	}
	for _, bad := range []string{"", "p99", "p99<5", "p98<5ms", "failed<1", "rate>x", "p99=5ms"} {
		if _, err := ParseExpect(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestOneRequest(t *testing.T) {
	file := filepath.Join(t.TempDir(), "note")
	os.WriteFile(file, []byte("not json"), 0o600)
	h := Headers{}
	for _, x := range []string{"x-a: 1", "X-A:2", "content-type: text/x"} {
		if err := h.Set(x); err != nil {
			t.Fatal(err)
		}
	}
	h.SetUser("me:pass")
	if h.Set("nothing") == nil || h.Set(": x") == nil {
		t.Fatal("accepted a header without a name")
	}
	auth := []string{"Basic bWU6cGFzcw=="}
	for _, c := range []struct {
		method, body string
		want         Target
	}{
		{"", "", Target{Method: "GET", Header: map[string][]string{"X-A": {"1", "2"}, "Content-Type": {"text/x"}, "Authorization": auth}}},
		{"", `{"a":1}`, Target{Method: "POST", Body: []byte(`{"a":1}`), Header: map[string][]string{"X-A": {"1", "2"}, "Content-Type": {"application/json"}, "Authorization": auth}}},
		{"put", "@" + file, Target{Method: "PUT", Body: []byte("not json"), Header: map[string][]string{"X-A": {"1", "2"}, "Content-Type": {"text/x"}, "Authorization": auth}}},
	} {
		cfg := Config{Targets: []Target{{Method: "GET"}}}
		if err := cfg.SetBody(c.method, c.body); err != nil {
			t.Fatal(err)
		}
		cfg.AddHeaders(h)
		if !reflect.DeepEqual(cfg.Targets[0], c.want) {
			t.Errorf("%+v, want %+v", cfg.Targets[0], c.want)
		}
	}
	if (&Config{Targets: make([]Target, 1)}).SetBody("", "@/not/there") == nil {
		t.Error("accepted a file that is not there")
	}
}

func TestRejectsBadData(t *testing.T) {
	for _, bad := range []string{"", "nonsense", `{"a":[1]}`, `{"a":1}` + "\n" + `{"b":1}`, `{"a":1}` + "\n" + `{"a":1,"b":2}`} {
		if ReadData(strings.NewReader(bad), &Config{}) == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}
