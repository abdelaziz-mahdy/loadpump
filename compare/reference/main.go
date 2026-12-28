// Reference server: counts what it served and answers with known delays.
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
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
	// A login, then an item made and read back with the token it gave.
	http.HandleFunc("POST /login", func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		var u struct{ Name string }
		json.NewDecoder(r.Body).Decode(&u)
		fmt.Fprintf(w, `{"token":"secret-%s"}`, u.Name)
	})
	allowed := func(w http.ResponseWriter, r *http.Request) bool {
		n.Add(1)
		ok := strings.HasPrefix(r.Header.Get("Authorization"), "Bearer secret-user")
		if !ok {
			w.WriteHeader(401)
		}
		return ok
	}
	http.HandleFunc("POST /items", func(w http.ResponseWriter, r *http.Request) {
		if allowed(w, r) {
			io.Copy(io.Discard, r.Body)
			w.WriteHeader(201)
			fmt.Fprint(w, `{"id":7}`)
		}
	})
	http.HandleFunc("GET /items/7", func(w http.ResponseWriter, r *http.Request) {
		if allowed(w, r) {
			reply(w)
		}
	})
	http.HandleFunc("/count", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, n.Swap(0)) })
	panic(http.ListenAndServe(":8000", nil))
}
