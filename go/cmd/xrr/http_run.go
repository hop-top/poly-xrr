package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	xrr "hop.top/xrr"
	"hop.top/xrr/httpproxy"
)

// httpRuntime is a running listener plus the events it has seen.
type httpRuntime struct {
	srv     *httpproxy.Server
	ln      net.Listener
	logFile *os.File
	strict  bool
	done    chan struct{}

	mu    sync.Mutex
	calls []callEntry
}

// startHTTP builds the server over the cassette dir and starts listening.
func startHTTP(o httpOpts, mode xrr.Mode, cassettes string, strict bool) (*httpRuntime, error) {
	if err := o.check(string(mode)); err != nil {
		return nil, err
	}
	rt := &httpRuntime{strict: strict, done: make(chan struct{})}
	var log io.Writer
	if o.log != "" {
		f, err := os.Create(o.log)
		if err != nil {
			return nil, fmt.Errorf("request log: %w", err)
		}
		rt.logFile, log = f, f
	}
	srv, err := httpproxy.New(httpproxy.Options{
		Mode: mode, Cassettes: cassettes, Upstream: o.upstream, Hosts: o.hosts, Routes: o.routes,
		Timing: o.timing, Strict: strict, Log: log, OnEvent: rt.onEvent,
	})
	if err != nil {
		rt.close()
		return nil, err
	}
	if rt.ln, err = net.Listen("tcp", o.listen); err != nil {
		rt.close()
		return nil, fmt.Errorf("listen %s: %w", o.listen, err)
	}
	rt.srv = srv
	go func() { _ = srv.Serve(rt.ln); close(rt.done) }()
	return rt, nil
}

// addr is the bound host:port, with a wildcard host shown as loopback.
func (rt *httpRuntime) addr() string {
	host, port, _ := net.SplitHostPort(rt.ln.Addr().String())
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		host = "127.0.0.1"
	}
	return net.JoinHostPort(host, port)
}

func (rt *httpRuntime) url() string { return "http://" + rt.addr() }

func (rt *httpRuntime) onEvent(ev httpproxy.Event) {
	rt.mu.Lock()
	rt.calls = append(rt.calls, eventCall(ev, rt.strict))
	rt.mu.Unlock()
}

// stop shuts the listener down and returns what it served.
func (rt *httpRuntime) stop() []callEntry {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = rt.srv.Shutdown(ctx)
	<-rt.done
	rt.close()
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return append([]callEntry(nil), rt.calls...)
}

func (rt *httpRuntime) close() {
	if rt.logFile != nil {
		_ = rt.logFile.Close()
	}
}

// eventCall maps a proxy event to the run report's call entry.
func eventCall(ev httpproxy.Event, strict bool) callEntry {
	out := map[string]string{
		httpproxy.OutRecorded: outRecorded, httpproxy.OutReplayed: outReplayed,
		httpproxy.OutPassthrough: outPassthrough, httpproxy.OutMiss: outMiss,
		httpproxy.OutRefused: outDenied, httpproxy.OutError: outError,
	}[ev.Outcome]
	detail := ev.Detail
	if ev.Route != httpproxy.DefaultRoute {
		detail = strings.TrimSpace("route " + ev.Route + " " + detail)
	}
	return callEntry{
		Cmd: "http", Argv: []string{ev.Method, ev.Host + ev.Path}, Outcome: out,
		Fingerprint: ev.Fingerprint, ExitCode: ev.Status, Detail: detail,
		NonFatal: ev.Outcome == httpproxy.OutMiss && !strict, Miss: ev.Miss,
	}
}

// childEnv is what the wrapped command is given to find the listener: the
// named base-URL variables, the proxy variables, and XRR_HTTP_URL/ADDR.
func (o httpOpts) childEnv(rt *httpRuntime) map[string]string {
	env := map[string]string{"XRR_HTTP_URL": rt.url(), "XRR_HTTP_ADDR": rt.addr()}
	for _, n := range o.baseURLEnv {
		env[n] = rt.url()
	}
	if o.proxy {
		env["HTTP_PROXY"], env["http_proxy"] = rt.url(), rt.url()
	}
	return env
}
