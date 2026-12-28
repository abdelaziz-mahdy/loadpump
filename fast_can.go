package main

import "net/url"

// cannot says why the fast engine cannot run cfg, or "" if it can.
func cannot(cfg config) string {
	switch {
	case noFast != "":
		return noFast
	case cfg.flow != nil:
		return "the fast engine does not run flows"
	}
	var host, scheme string
	for i, t := range cfg.targets {
		u, err := url.Parse(t.URL)
		if err != nil {
			continue // for the general engine to tell
		}
		if i == 0 {
			host, scheme = u.Host, u.Scheme
		}
		if u.Host != host || u.Scheme != scheme {
			return "the fast engine sends to one host only"
		}
		if cfg.http2 && len(t.Body) > defaultWindow {
			return "the fast engine sends no body over 64 KB on HTTP/2"
		}
	}
	return ""
}
