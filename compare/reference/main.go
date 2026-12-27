// Reference server: counts what it served and answers with known delays.
package main

import (
	"fmt"
	"net/http"
	"sync/atomic"
	"time"
)

func main() {
	var n atomic.Int64
	body := []byte(`{"message":"Hello World"}`)
	reply := func(w http.ResponseWriter) { w.Header().Set("Content-Type", "application/json"); w.Write(body) }
	http.HandleFunc("/fast", func(w http.ResponseWriter, _ *http.Request) { n.Add(1); reply(w) })
	// 98% take 5 ms, 2% take 50 ms: p50 and p90 are 5, p99 is 50.
	http.HandleFunc("/known", func(w http.ResponseWriter, _ *http.Request) {
		if n.Add(1)%50 == 0 {
			time.Sleep(50 * time.Millisecond)
		} else {
			time.Sleep(5 * time.Millisecond)
		}
		reply(w)
	})
	http.HandleFunc("/count", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, n.Swap(0)) })
	panic(http.ListenAndServe(":8000", nil))
}
