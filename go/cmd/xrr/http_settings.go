package main

import (
	"fmt"
	"net"
	"net/url"
	"path/filepath"

	"hop.top/xrr/httpproxy"
)

// httpSettings is the `http:` block of the config layers. Scalars are
// pointers (unset vs zero), lists are slices (nil = unset).
type httpSettings struct {
	Enabled    *bool             `yaml:"enabled"`      // run: start the listener for the child
	Upstream   *string           `yaml:"upstream"`     // reverse proxy target (record, passthrough)
	Listen     *string           `yaml:"listen"`       // default 127.0.0.1:0
	Timing     *string           `yaml:"timing"`       // SSE replay: drop (default) | keep
	RequestLog *string           `yaml:"request_log"`  // JSON lines, one per request
	Proxy      *bool             `yaml:"proxy"`        // run: export HTTP_PROXY / http_proxy
	BaseURLEnv []string          `yaml:"base_url_env"` // run: env vars set to the base URL
	Hosts      []string          `yaml:"hosts"`        // forward-proxy hosts (globs)
	Routes     []httpproxy.Route `yaml:"routes"`
}

func mergeHTTP(lo, hi httpSettings) httpSettings {
	out := lo
	if hi.Enabled != nil {
		out.Enabled = hi.Enabled
	}
	if hi.Upstream != nil {
		out.Upstream = hi.Upstream
	}
	if hi.Listen != nil {
		out.Listen = hi.Listen
	}
	if hi.Timing != nil {
		out.Timing = hi.Timing
	}
	if hi.RequestLog != nil {
		out.RequestLog = hi.RequestLog
	}
	if hi.Proxy != nil {
		out.Proxy = hi.Proxy
	}
	out.BaseURLEnv = union(lo.BaseURLEnv, hi.BaseURLEnv)
	out.Hosts = union(lo.Hosts, hi.Hosts)
	// Routes: first match wins, so the higher layer's routes come first; a
	// lower route with the same name is replaced.
	out.Routes = append([]httpproxy.Route(nil), hi.Routes...)
	for _, r := range lo.Routes {
		dup := false
		for _, h := range hi.Routes {
			dup = dup || h.Name == r.Name
		}
		if !dup {
			out.Routes = append(out.Routes, r)
		}
	}
	return out
}

func (h httpSettings) validate() error {
	if h.Timing != nil && *h.Timing != "drop" && *h.Timing != "keep" {
		return fmt.Errorf("http.timing %q: want drop|keep", *h.Timing)
	}
	if h.Upstream != nil && *h.Upstream != "" {
		u, err := url.Parse(*h.Upstream)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
			return fmt.Errorf("http.upstream %q: want an http(s) base URL", *h.Upstream)
		}
	}
	if h.Listen != nil && *h.Listen != "" {
		if _, _, err := net.SplitHostPort(*h.Listen); err != nil {
			return fmt.Errorf("http.listen %q: want host:port", *h.Listen)
		}
	}
	for _, n := range h.BaseURLEnv {
		if n == "" {
			return fmt.Errorf("http.base_url_env: empty name")
		}
	}
	return httpproxy.ValidateRoutes(h.Routes)
}

// absPaths resolves the request log against the config file's directory.
func (h *httpSettings) absPaths(dir string) {
	if p := h.RequestLog; p != nil && *p != "" && !filepath.IsAbs(*p) {
		v := filepath.Join(dir, *p)
		h.RequestLog = &v
	}
}

// httpOpts is the resolved `http:` configuration.
type httpOpts struct {
	enabled, proxy                bool
	upstream, listen, timing, log string
	baseURLEnv, hosts             []string
	routes                        []httpproxy.Route
}

func (h httpSettings) toOpts() httpOpts {
	o := httpOpts{listen: "127.0.0.1:0", timing: "drop", baseURLEnv: h.BaseURLEnv, hosts: h.Hosts, routes: h.Routes}
	if h.Enabled != nil {
		o.enabled = *h.Enabled
	}
	if h.Proxy != nil {
		o.proxy = *h.Proxy
	}
	if h.Upstream != nil {
		o.upstream = *h.Upstream
	}
	if h.Listen != nil && *h.Listen != "" {
		o.listen = *h.Listen
	}
	if h.Timing != nil {
		o.timing = *h.Timing
	}
	if h.RequestLog != nil {
		o.log = *h.RequestLog
	}
	return o
}

// needsTarget: record and passthrough forward, so they need somewhere to.
func (o httpOpts) check(mode string) error {
	if mode != "replay" && o.upstream == "" && len(o.hosts) == 0 {
		return fmt.Errorf("http %s mode needs an upstream (reverse proxy) or hosts (forward proxy)", mode)
	}
	return nil
}
