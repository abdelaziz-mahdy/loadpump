package fast

import (
	"net/url"

	"github.com/abdelaziz-mahdy/loadpump/internal/load"
)

// Cannot says why the fast engine cannot run cfg, or "" if it can.
func Cannot(cfg load.Config) string {
	switch {
	case Missing != "":
		return Missing
	case cfg.Flow != nil:
		return "the fast engine does not run flows"
	case cfg.Redirects > 0:
		return "the fast engine does not follow redirects"
	case cfg.Proxy != nil:
		return "the fast engine does not use a proxy"
	}
	var host, scheme string
	for i, t := range cfg.Targets {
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
		if cfg.Http2 && len(t.Body) > defaultWindow {
			return "the fast engine sends no body over 64 KB on HTTP/2"
		}
	}
	return ""
}
