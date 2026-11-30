package httpproxy_test

import (
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	xrr "hop.top/xrr"
	"hop.top/xrr/httpproxy"
)

// Header values a client sends that identify the recording machine; none
// takes part in exact matching, so none may reach a cassette.
var machineHeaders = []string{
	"User-Agent", "OpenAI/Python 9.9.9-ua-marker",
	"X-Stainless-Os", "os-marker-linux",
	"X-Stainless-Arch", "arch-marker-x64",
	"X-Stainless-Runtime-Version", "runtime-marker-3.12",
	"X-Tenant", "tenant-marker-t1",
}

func headerMarkers() []string {
	var out []string
	for i := 1; i < len(machineHeaders); i += 2 {
		out = append(out, machineHeaders[i])
	}
	return out
}

// reqPayloads reads the payload of every request file matching glob in dir.
func reqPayloads(t *testing.T, dir, glob string) []map[string]any {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, glob))
	require.NoError(t, err)
	require.NotEmpty(t, files, "no %s in %s", glob, dir)
	var out []map[string]any
	for _, f := range files {
		raw, err := os.ReadFile(f)
		require.NoError(t, err)
		var env struct {
			Payload map[string]any `yaml:"payload"`
		}
		require.NoError(t, yaml.Unmarshal(raw, &env))
		out = append(out, env.Payload)
	}
	return out
}

func TestExactMatching_RequestHeaderValuesNotSaved(t *testing.T) {
	cases := []struct {
		name   string
		routes string
	}{
		{"default route", ""},
		{"route without rules", "- {name: chat, path: /v1/chat/completions, methods: [POST]}\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var tenant atomic.Value
			up := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
				tenant.Store(r.Header.Get("X-Tenant"))
				echo(w, r)
			})
			dir := t.TempDir()
			o := httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: up.URL}
			if tc.routes != "" {
				o.Routes = routes(t, tc.routes)
			}
			rec := startProxy(t, o)
			body := `{"model":"m","messages":[{"role":"user","content":"hi"}]}`
			s, _, _ := do(t, "POST", rec.URL+"/v1/chat/completions", body, machineHeaders...)
			require.Equal(t, 201, s)

			all := readDir(t, dir)
			for _, v := range headerMarkers() {
				assert.NotContains(t, all, v, "request header value saved")
			}
			for _, p := range reqPayloads(t, dir, "http-*.req.yaml") {
				assert.NotContains(t, p, "headers", "exact matching saves no request headers")
				assert.Equal(t, "POST", p["method"])
				assert.Equal(t, body, p["body"], "the exact body is still saved: it is the key")
			}
			assert.Equal(t, "tenant-marker-t1", tenant.Load(), "the upstream still got every header")

			// The cassette replays without the headers, and with others.
			up.Close()
			o.Mode = xrr.ModeReplay
			rep := startProxy(t, o)
			s, b, _ := do(t, "POST", rep.URL+"/v1/chat/completions", body, "User-Agent", "other")
			assert.Equal(t, 201, s)
			assert.Contains(t, b, `"echo"`)
		})
	}
}

func TestExactMatching_StreamRequestHeaderValuesNotSaved(t *testing.T) {
	up := sseUpstream(t, 0)
	dir := t.TempDir()
	rec := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: up.URL})
	_, b, _ := do(t, "POST", rec.URL+"/v1/stream", `{"stream":true}`, machineHeaders...)
	require.Equal(t, sseWant, b)
	all := readDir(t, dir)
	for _, v := range headerMarkers() {
		assert.NotContains(t, all, v, "request header value saved")
	}
	for _, p := range reqPayloads(t, dir, "sse-*.req.yaml") {
		h, _ := p["headers"].(map[string]any)
		assert.Empty(t, h, "exact matching saves no request headers")
	}
}

func TestRuleRoute_SavesOnlyListedHeaderDigests(t *testing.T) {
	up := newUpstream(t, echo)
	dir := t.TempDir()
	rt := routes(t, "- {name: chat, path: /v1/chat/completions, headers: [X-Tenant], body: {ignore: [/model]}}\n")
	rec := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: up.URL, Routes: rt})
	do(t, "POST", rec.URL+"/v1/chat/completions", `{"model":"m","messages":[]}`, machineHeaders...)
	all := readDir(t, dir)
	for _, v := range headerMarkers() {
		assert.NotContains(t, all, v)
	}
	ps := reqPayloads(t, dir, "http-*.req.yaml")
	require.Len(t, ps, 1)
	h, _ := ps[0]["headers"].(map[string]any)
	require.Len(t, h, 1, "only the listed header is saved")
	assert.Regexp(t, `^sha256:[0-9a-f]{16}$`, h["x-tenant"])
}

// A cassette recorded before request headers were dropped (they are in the
// request file) still replays: headers never took part in its fingerprint.
func TestPreFixCassetteWithSavedHeaders_StillReplays(t *testing.T) {
	dir := t.TempDir()
	for _, n := range []string{"http-bfef9d47.req.yaml", "http-bfef9d47.resp.yaml"} {
		b, err := os.ReadFile(filepath.Join("testdata", "headers-saved", n))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, n), b, 0o644))
	}
	rep := startProxy(t, httpproxy.Options{Mode: xrr.ModeReplay, Cassettes: dir})
	s, b, h := do(t, "POST", rep.URL+"/v1/chat/completions",
		`{"model":"m","messages":[{"role":"user","content":"hi"}]}`,
		"User-Agent", "a-different-client/2.0", "X-Stainless-Os", "Linux")
	assert.Equal(t, 200, s)
	assert.Equal(t, `{"ok":true}`, b)
	assert.Equal(t, "application/json", h.Get("Content-Type"))
	ev := rep.Events()
	require.Len(t, ev, 1)
	assert.Equal(t, "bfef9d47", ev[0].Fingerprint)
	assert.True(t, ev[0].Hit)
}

func TestResolve_ExactMatchingDropsHeaders(t *testing.T) {
	rs, err := httpproxy.NewRules(routes(t, "- {name: sel, path: /sel}\n"))
	require.NoError(t, err)
	for _, path := range []string{"/other", "/sel"} {
		in := &xhttpReq{Method: "POST", URL: "http://h" + path, Body: "b",
			Headers: map[string]string{"User-Agent": "ua", "X-Stainless-Os": "os"}}
		got := rs.Resolve(in)
		assert.Nil(t, got.Req.Headers, path)
		assert.Equal(t, "b", got.Req.Body, path)
		assert.Equal(t, "ua", in.Headers["User-Agent"], "the caller's request is not modified")
		fpIn, err := xrrFingerprint(in)
		require.NoError(t, err)
		fpOut, err := xrrFingerprint(got.Req)
		require.NoError(t, err)
		assert.Equal(t, fpIn, fpOut, "dropping headers never moves a fingerprint")
	}
}
