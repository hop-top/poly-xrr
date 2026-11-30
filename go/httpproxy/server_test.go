package httpproxy_test

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	xrr "hop.top/xrr"
	"hop.top/xrr/httpproxy"
)

// upstream is a fake origin: a handler plus a request counter.
type upstream struct {
	*httptest.Server
	hits atomic.Int64
	mu   sync.Mutex
	seen []string // request bodies, in arrival order
	auth atomic.Value
}

func newUpstream(t *testing.T, h http.HandlerFunc) *upstream {
	t.Helper()
	u := &upstream{}
	u.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.hits.Add(1)
		u.auth.Store(r.Header.Get("Authorization"))
		b, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(b))
		u.mu.Lock()
		u.seen = append(u.seen, string(b))
		u.mu.Unlock()
		h(w, r)
	}))
	t.Cleanup(u.Close)
	return u
}

type proxy struct {
	*httptest.Server
	events []httpproxy.Event
	mu     sync.Mutex
	log    *bytes.Buffer
	dir    string
}

func (p *proxy) Events() []httpproxy.Event {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]httpproxy.Event(nil), p.events...)
}

func startProxy(t *testing.T, o httpproxy.Options) *proxy {
	t.Helper()
	p := &proxy{log: &bytes.Buffer{}, dir: o.Cassettes}
	if p.dir == "" {
		p.dir = t.TempDir()
		o.Cassettes = p.dir
	}
	o.Log = p.log
	o.OnEvent = func(e httpproxy.Event) { p.mu.Lock(); p.events = append(p.events, e); p.mu.Unlock() }
	srv, err := httpproxy.New(o)
	require.NoError(t, err)
	p.Server = httptest.NewServer(srv)
	t.Cleanup(p.Close)
	return p
}

func routes(t *testing.T, doc string) []httpproxy.Route {
	t.Helper()
	var r []httpproxy.Route
	require.NoError(t, yaml.Unmarshal([]byte(doc), &r))
	return r
}

func do(t *testing.T, method, url, body string, hdr ...string) (int, string, http.Header) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	require.NoError(t, err)
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), resp.Header
}

func echo(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Upstream", "yes")
	w.WriteHeader(201)
	fmt.Fprintf(w, `{"echo":%q,"path":%q}`, string(b), r.URL.RequestURI())
}

func TestRecordThenReplay_IdenticalAndNoUpstreamOnReplay(t *testing.T) {
	up := newUpstream(t, echo)
	dir := t.TempDir()
	rec := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: up.URL})
	s1, b1, h1 := do(t, "POST", rec.URL+"/v1/things?a=1", `{"x":1}`)
	assert.Equal(t, 201, s1)
	assert.Equal(t, int64(1), up.hits.Load())
	rec.Close()

	up.Close() // the origin is gone: replay must not need it
	rep := startProxy(t, httpproxy.Options{Mode: xrr.ModeReplay, Cassettes: dir, Upstream: up.URL})
	s2, b2, h2 := do(t, "POST", rep.URL+"/v1/things?a=1", `{"x":1}`)
	assert.Equal(t, s1, s2)
	assert.Equal(t, b1, b2)
	assert.Equal(t, h1.Get("Content-Type"), h2.Get("Content-Type"))
	assert.Equal(t, "yes", h2.Get("X-Upstream"))
	assert.Equal(t, int64(1), up.hits.Load(), "replay made no upstream request")
	assert.Equal(t, "replayed", rep.Events()[0].Outcome)
	assert.True(t, rep.Events()[0].Hit)
}

func TestReplayNeverForwards_EvenOnAMiss(t *testing.T) {
	up := newUpstream(t, echo)
	rep := startProxy(t, httpproxy.Options{Mode: xrr.ModeReplay, Upstream: up.URL})
	status, _, _ := do(t, "GET", rep.URL+"/nothing", "")
	assert.Equal(t, httpproxy.StatusMiss, status)
	assert.Equal(t, int64(0), up.hits.Load())
}

func TestRecordedUpstreamErrorStatusReplays(t *testing.T) {
	up := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(503)
		io.WriteString(w, "overloaded")
	})
	dir := t.TempDir()
	rec := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: up.URL})
	s, _, _ := do(t, "GET", rec.URL+"/x", "")
	assert.Equal(t, 503, s)
	assert.Equal(t, "recorded", rec.Events()[0].Outcome)
	rep := startProxy(t, httpproxy.Options{Mode: xrr.ModeReplay, Cassettes: dir})
	s, b, _ := do(t, "GET", rep.URL+"/x", "")
	assert.Equal(t, 503, s)
	assert.Equal(t, "overloaded", b)
}

func TestUnreachableUpstreamIsReportedNotRecorded(t *testing.T) {
	up := newUpstream(t, echo)
	addr := up.URL
	up.Close()
	dir := t.TempDir()
	rec := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: addr})
	s, b, _ := do(t, "GET", rec.URL+"/x", "")
	assert.Equal(t, httpproxy.StatusUpstream, s)
	assert.Contains(t, b, "upstream unreachable")
	entries, _ := os.ReadDir(dir)
	assert.Empty(t, entries, "nothing recorded")
	assert.Equal(t, "error", rec.Events()[0].Outcome)
}

func TestUnreachableThenReachableStillRecordsOrdinalZero(t *testing.T) {
	var down atomic.Bool
	down.Store(true)
	up := newUpstream(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "ok") })
	dir := t.TempDir()
	flaky := &flakyTransport{down: &down}
	rec := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: up.URL,
		Client: &http.Client{Transport: flaky}})
	s, _, _ := do(t, "GET", rec.URL+"/x", "")
	assert.Equal(t, httpproxy.StatusUpstream, s)
	down.Store(false)
	s, _, _ = do(t, "GET", rec.URL+"/x", "")
	assert.Equal(t, 200, s)

	rep := startProxy(t, httpproxy.Options{Mode: xrr.ModeReplay, Cassettes: dir, Strict: true})
	s, b, _ := do(t, "GET", rep.URL+"/x", "")
	assert.Equal(t, 200, s)
	assert.Equal(t, "ok", b)
}

type flakyTransport struct{ down *atomic.Bool }

func (f *flakyTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if f.down.Load() {
		return nil, fmt.Errorf("connection refused (simulated)")
	}
	return http.DefaultTransport.RoundTrip(r)
}

func TestRepeatsInOrderThenExhaustion(t *testing.T) {
	var n atomic.Int64
	up := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 1 {
			w.WriteHeader(503)
			io.WriteString(w, "retry later")
			return
		}
		io.WriteString(w, "fine")
	})
	dir := t.TempDir()
	rec := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: up.URL})
	for i := 0; i < 2; i++ {
		do(t, "POST", rec.URL+"/job", `{"same":"body"}`)
	}
	evs := rec.Events()
	assert.Equal(t, []int{0, 1}, []int{evs[0].Ordinal, evs[1].Ordinal})

	strict := startProxy(t, httpproxy.Options{Mode: xrr.ModeReplay, Cassettes: dir, Strict: true})
	s1, b1, _ := do(t, "POST", strict.URL+"/job", `{"same":"body"}`)
	s2, b2, _ := do(t, "POST", strict.URL+"/job", `{"same":"body"}`)
	assert.Equal(t, []int{503, 200}, []int{s1, s2})
	assert.Equal(t, []string{"retry later", "fine"}, []string{b1, b2})
	s3, b3, _ := do(t, "POST", strict.URL+"/job", `{"same":"body"}`)
	assert.Equal(t, httpproxy.StatusMiss, s3, "strict: asked more often than recorded is a miss")
	assert.Contains(t, b3, `"exhausted"`)

	lenient := startProxy(t, httpproxy.Options{Mode: xrr.ModeReplay, Cassettes: dir})
	var got []int
	for i := 0; i < 4; i++ {
		s, _, _ := do(t, "POST", lenient.URL+"/job", `{"same":"body"}`)
		got = append(got, s)
	}
	assert.Equal(t, []int{503, 200, 200, 200}, got, "non-strict repeats the last answer")
}

const chatRoutes = `
- name: chat
  path: /v1/chat/completions
  methods: [POST]
  body:
    key:
      - {name: marker, pointer: /messages/0/content, regex: 'CASE-(\d+)'}
      - {name: assistant_turns, count: /messages, where: {field: role, equals: assistant}}
`

func chatBody(id string, turns int) string {
	msgs := []map[string]string{{"role": "user", "content": "run CASE-7 now"}}
	for i := 0; i < turns; i++ {
		msgs = append(msgs, map[string]string{"role": "assistant", "content": "a"}, map[string]string{"role": "tool", "content": "t"})
	}
	b, _ := json.Marshal(map[string]any{"model": "m", "request_id": id, "temperature": 0.2, "messages": msgs})
	return string(b)
}

func TestChatCase_StepwiseKeyAndVolatileFields(t *testing.T) {
	up := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		fmt.Fprintf(w, "step-%d", strings.Count(string(b), `"role":"assistant"`))
	})
	dir := t.TempDir()
	rt := routes(t, chatRoutes)
	rec := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: up.URL, Routes: rt})
	for turns := 0; turns < 3; turns++ {
		do(t, "POST", rec.URL+"/v1/chat/completions", chatBody("rec-"+fmt.Sprint(turns), turns))
	}
	up.Close()

	rep := startProxy(t, httpproxy.Options{Mode: xrr.ModeReplay, Cassettes: dir, Routes: rt, Strict: true})
	for turns := 2; turns >= 0; turns-- { // any order: the key, not the sequence, selects
		_, b, _ := do(t, "POST", rep.URL+"/v1/chat/completions", chatBody("different-id", turns))
		assert.Equal(t, fmt.Sprintf("step-%d", turns), b)
	}
	ev := rep.Events()[0]
	assert.Equal(t, "chat", ev.Route)
	assert.JSONEq(t, `{"key":{"assistant_turns":2,"marker":"7"}}`, ev.Key)
}

func TestMissBody_NamesKeyAndNearestOnSameRoute(t *testing.T) {
	up := newUpstream(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "x") })
	dir := t.TempDir()
	rt := routes(t, chatRoutes+"\n- {name: other, path: /v1/other}\n")
	rec := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: up.URL, Routes: rt})
	do(t, "POST", rec.URL+"/v1/chat/completions", chatBody("a", 0))
	do(t, "POST", rec.URL+"/v1/chat/completions", chatBody("a", 1))
	do(t, "POST", rec.URL+"/v1/other", `{"unrelated":true}`)

	rep := startProxy(t, httpproxy.Options{Mode: xrr.ModeReplay, Cassettes: dir, Routes: rt})
	status, body, hdr := do(t, "POST", rep.URL+"/v1/chat/completions",
		strings.Replace(chatBody("a", 1), "CASE-7", "CASE-8", 1))
	assert.Equal(t, 424, status)
	assert.Equal(t, "miss", hdr.Get("X-Xrr-Outcome"))
	var mb struct {
		Error struct{ Message, Type, Code string }
		XRR   struct {
			Route, Key, Fingerprint string
			Nearest                 []struct {
				Key     string
				Differs int
			}
		}
	}
	require.NoError(t, json.Unmarshal([]byte(body), &mb))
	assert.Equal(t, "miss", mb.Error.Code)
	assert.Equal(t, "chat", mb.XRR.Route)
	assert.JSONEq(t, `{"key":{"assistant_turns":1,"marker":"8"}}`, mb.XRR.Key)
	require.Len(t, mb.XRR.Nearest, 2, "only the two chat keys, not the other route's")
	assert.JSONEq(t, `{"key":{"assistant_turns":1,"marker":"7"}}`, mb.XRR.Nearest[0].Key)
	assert.Equal(t, 1, mb.XRR.Nearest[0].Differs)
	assert.Equal(t, 2, mb.XRR.Nearest[1].Differs)
}

// The request-log line and the event of a miss carry the same detail as the
// 424 body's "xrr" object, so a harness reading the log afterwards needs no
// second request to learn why it missed.
func TestMissDetail_OnLogLineAndEventEqualsTheBody(t *testing.T) {
	up := newUpstream(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "x") })
	dir := t.TempDir()
	rt := routes(t, chatRoutes)
	rec := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: up.URL, Routes: rt})
	do(t, "POST", rec.URL+"/v1/chat/completions", chatBody("a", 0))
	do(t, "POST", rec.URL+"/v1/chat/completions", chatBody("a", 1))
	do(t, "POST", rec.URL+"/plain", `{"p":1}`)

	rep := startProxy(t, httpproxy.Options{Mode: xrr.ModeReplay, Cassettes: dir, Routes: rt, Strict: true})
	do(t, "POST", rep.URL+"/v1/chat/completions", chatBody("b", 0)) // hit
	_, missBody, _ := do(t, "POST", rep.URL+"/v1/chat/completions",
		strings.Replace(chatBody("a", 1), "CASE-7", "CASE-8", 1))
	do(t, "POST", rep.URL+"/plain", `{"p":1}`)                  // hit
	_, exhBody, _ := do(t, "POST", rep.URL+"/plain", `{"p":1}`) // strict: exhausted

	var lines []map[string]json.RawMessage
	sc := bufio.NewScanner(rep.log)
	for sc.Scan() {
		var m map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(sc.Bytes(), &m))
		lines = append(lines, m)
	}
	require.Len(t, lines, 4)
	assert.NotContains(t, lines[0], "miss", "a hit carries no miss detail")
	assert.NotContains(t, lines[2], "miss")
	for i, body := range map[int]string{1: missBody, 3: exhBody} {
		var b struct{ XRR json.RawMessage }
		require.NoError(t, json.Unmarshal([]byte(body), &b))
		require.Contains(t, lines[i], "miss", "line %d", i)
		assert.JSONEq(t, string(b.XRR), string(lines[i]["miss"]), "line %d: log detail == 424 body detail", i)
	}
	var m1 httpproxy.MissDetail
	require.NoError(t, json.Unmarshal(lines[1]["miss"], &m1))
	assert.JSONEq(t, `{"key":{"assistant_turns":1,"marker":"8"}}`, m1.Key)
	assert.False(t, m1.Exhausted)
	require.Len(t, m1.Nearest, 2)
	assert.Equal(t, 1, m1.Nearest[0].Differs)
	var m3 httpproxy.MissDetail
	require.NoError(t, json.Unmarshal(lines[3]["miss"], &m3))
	assert.True(t, m3.Exhausted)
	assert.Equal(t, 1, m3.Ordinal)

	evs := rep.Events()
	require.Len(t, evs, 4)
	assert.Nil(t, evs[0].Miss)
	require.NotNil(t, evs[1].Miss)
	assert.Equal(t, m1, *evs[1].Miss)
	// existing fields keep their names and values
	assert.Equal(t, `"miss"`, string(lines[1]["outcome"]))
	assert.Equal(t, evs[1].Fingerprint, m1.Fingerprint)
}

func TestRedaction_AuthorizationNeverReachesTheCassette(t *testing.T) {
	const secret = "sk-live0123456789abcdefghijklmnop"
	up := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		http.SetCookie(w, &http.Cookie{Name: "sid", Value: "cookie-secret-value-123"})
		io.WriteString(w, "ok")
	})
	dir := t.TempDir()
	rt := routes(t, "- {name: k, path: /x, headers: [Authorization, X-Api-Key]}\n")
	rec := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: up.URL, Routes: rt})
	do(t, "GET", rec.URL+"/x", "", "Authorization", "Bearer "+secret, "X-Api-Key", secret)
	do(t, "GET", rec.URL+"/y", "", "Authorization", "Bearer "+secret, "X-Api-Key", secret)
	assert.Equal(t, "Bearer "+secret, up.auth.Load(), "the upstream still got the credential")
	all := readDir(t, dir)
	assert.NotContains(t, all, secret)
	assert.NotContains(t, all, "cookie-secret-value-123")
	assert.Contains(t, all, "<redacted:")
	// A header that is part of the key still replays: fingerprints use live values.
	rep := startProxy(t, httpproxy.Options{Mode: xrr.ModeReplay, Cassettes: dir, Routes: rt})
	s, b, _ := do(t, "GET", rep.URL+"/x", "", "Authorization", "Bearer "+secret, "X-Api-Key", secret)
	assert.Equal(t, 200, s)
	assert.Equal(t, "ok", b)
	_, _, h := do(t, "GET", rep.URL+"/x", "", "Authorization", "Bearer "+secret, "X-Api-Key", secret)
	assert.Empty(t, h.Get("Set-Cookie"), "a redacted Set-Cookie is not replayed as a cookie")
}

func readDir(t *testing.T, dir string) string {
	t.Helper()
	var sb strings.Builder
	es, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, e := range es {
		b, _ := os.ReadFile(filepath.Join(dir, e.Name()))
		sb.Write(b)
	}
	return sb.String()
}

func TestRequestLog_LinesAndOrder(t *testing.T) {
	up := newUpstream(t, echo)
	dir := t.TempDir()
	rt := routes(t, chatRoutes)
	rec := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: up.URL, Routes: rt})
	do(t, "POST", rec.URL+"/v1/chat/completions", chatBody("a", 0))
	do(t, "GET", rec.URL+"/plain", "")
	rep := startProxy(t, httpproxy.Options{Mode: xrr.ModeReplay, Cassettes: dir, Routes: rt})
	do(t, "POST", rep.URL+"/v1/chat/completions", chatBody("b", 0))
	do(t, "GET", rep.URL+"/absent", "")

	var lines []httpproxy.Event
	sc := bufio.NewScanner(rep.log)
	for sc.Scan() {
		var e httpproxy.Event
		require.NoError(t, json.Unmarshal(sc.Bytes(), &e))
		lines = append(lines, e)
	}
	require.Len(t, lines, 2)
	assert.Equal(t, "chat", lines[0].Route)
	assert.Equal(t, "replayed", lines[0].Outcome)
	assert.True(t, lines[0].Hit)
	assert.NotEmpty(t, lines[0].Fingerprint)
	assert.NotEmpty(t, lines[0].Key)
	assert.Equal(t, 0, lines[0].Ordinal)
	assert.Equal(t, "default", lines[1].Route)
	assert.Equal(t, "miss", lines[1].Outcome)
	assert.False(t, lines[1].Hit)
	_, err := time.Parse(time.RFC3339Nano, lines[0].Time)
	assert.NoError(t, err)
}

func TestPassthroughForwardsAndSavesNothing(t *testing.T) {
	up := newUpstream(t, echo)
	dir := t.TempDir()
	p := startProxy(t, httpproxy.Options{Mode: xrr.ModePassthrough, Cassettes: dir, Upstream: up.URL})
	s, _, _ := do(t, "GET", p.URL+"/x", "")
	assert.Equal(t, 201, s)
	assert.Equal(t, int64(1), up.hits.Load())
	es, _ := os.ReadDir(dir)
	assert.Empty(t, es)
	assert.Equal(t, "passthrough", p.Events()[0].Outcome)
}

func TestUpstreamBasePathIsJoined(t *testing.T) {
	up := newUpstream(t, echo)
	dir := t.TempDir()
	p := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: up.URL + "/api/"})
	_, b, _ := do(t, "GET", p.URL+"/v1/x?q=1", "")
	assert.Contains(t, b, `"path":"/api/v1/x?q=1"`)
}

// ---- forward proxy and CONNECT ------------------------------------------

func proxyClient(t *testing.T, proxyURL string) *http.Client {
	t.Helper()
	pu, err := url.Parse(proxyURL)
	require.NoError(t, err)
	return &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(pu)}}
}

func TestForwardProxy_PlainHTTPRecordAndReplay(t *testing.T) {
	up := newUpstream(t, echo)
	uu, _ := url.Parse(up.URL)
	dir := t.TempDir()
	rec := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Hosts: []string{uu.Host}})
	resp, err := proxyClient(t, rec.URL).Post(up.URL+"/fwd?x=1", "application/json", strings.NewReader(`{"a":1}`))
	require.NoError(t, err)
	b1, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	assert.Equal(t, 201, resp.StatusCode)
	assert.Equal(t, int64(1), up.hits.Load())

	rep := startProxy(t, httpproxy.Options{Mode: xrr.ModeReplay, Cassettes: dir})
	resp, err = proxyClient(t, rep.URL).Post(up.URL+"/fwd?x=1", "application/json", strings.NewReader(`{"a":1}`))
	require.NoError(t, err)
	b2, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	assert.Equal(t, b1, b2)
	assert.Equal(t, int64(1), up.hits.Load())
}

func TestForwardProxy_HostNotAllowedIsRefused(t *testing.T) {
	up := newUpstream(t, echo)
	for name, hosts := range map[string][]string{"no list in record": nil, "other host listed": {"api.example.com"}} {
		t.Run(name, func(t *testing.T) {
			p := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Hosts: hosts})
			resp, err := proxyClient(t, p.URL).Get(up.URL + "/x")
			require.NoError(t, err)
			resp.Body.Close()
			assert.Equal(t, httpproxy.StatusRefused, resp.StatusCode)
			assert.Equal(t, "refused", p.Events()[0].Outcome)
			assert.Equal(t, int64(0), up.hits.Load())
		})
	}
}

func TestConnectIsRefusedClearly(t *testing.T) {
	p := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Hosts: []string{"*"}})
	conn, err := net.Dial("tcp", strings.TrimPrefix(p.URL, "http://"))
	require.NoError(t, err)
	defer conn.Close()
	fmt.Fprintf(conn, "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n")
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	require.NoError(t, err)
	b, _ := io.ReadAll(resp.Body)
	assert.Equal(t, httpproxy.StatusRefused, resp.StatusCode)
	assert.Contains(t, string(b), "CONNECT refused")
	assert.Contains(t, string(b), "local CA")
	assert.Equal(t, "refused", p.Events()[0].Outcome)
}

// ---- server-sent events -------------------------------------------------

func sseUpstream(t *testing.T, gap time.Duration) *upstream {
	return newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		fl := w.(http.Flusher)
		for i := 1; i <= 3; i++ {
			fmt.Fprintf(w, "data: {\"n\":%d}\n\n", i)
			fl.Flush()
			time.Sleep(gap)
		}
		io.WriteString(w, "data: [DONE]\n\n")
		fl.Flush()
	})
}

const sseWant = "data: {\"n\":1}\n\ndata: {\"n\":2}\n\ndata: {\"n\":3}\n\ndata: [DONE]\n\n"

func TestSSE_RecordAndReplayAsAStream(t *testing.T) {
	up := sseUpstream(t, 40*time.Millisecond)
	dir := t.TempDir()
	rec := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: up.URL})
	_, b, _ := do(t, "POST", rec.URL+"/v1/stream", `{"stream":true}`)
	assert.Equal(t, sseWant, b)
	assert.True(t, rec.Events()[0].Stream)
	assert.Equal(t, "recorded", rec.Events()[0].Outcome)
	up.Close()

	files, _ := filepath.Glob(filepath.Join(dir, "sse-*.resp.yaml"))
	require.Len(t, files, 1)
	raw, _ := os.ReadFile(files[0])
	assert.Contains(t, string(raw), "stream:")

	// default: timing dropped, replay is immediate
	rep := startProxy(t, httpproxy.Options{Mode: xrr.ModeReplay, Cassettes: dir})
	start := time.Now()
	_, b, h := do(t, "POST", rep.URL+"/v1/stream", `{"stream":true}`)
	assert.Equal(t, sseWant, b)
	assert.Equal(t, "text/event-stream", h.Get("Content-Type"))
	assert.Less(t, time.Since(start), 100*time.Millisecond, "timing is dropped by default")
	assert.True(t, rep.Events()[0].Stream)

	// keep: the recorded gaps (about 3 x 40ms before the last event) are waited out
	keep := startProxy(t, httpproxy.Options{Mode: xrr.ModeReplay, Cassettes: dir, Timing: "keep"})
	start = time.Now()
	_, b, _ = do(t, "POST", keep.URL+"/v1/stream", `{"stream":true}`)
	assert.Equal(t, sseWant, b)
	assert.GreaterOrEqual(t, time.Since(start), 100*time.Millisecond, "timing is kept on request")
}

// Events that are valid UTF-8 are saved as readable message_text, others as
// message_b64; replay is byte-exact either way (CR/LF, trailing newlines, a
// final event with no blank line).
func TestSSE_TextFramesWhenUTF8_ByteExactReplay(t *testing.T) {
	events := []string{
		"data: {\"t\":\"héllo\"}\n\n",
		"event: x\r\ndata: crlf\r\n\r\n",
		"data: \xff\xfe not utf-8\n\n",
		": comment\n\n",
		"data: tail with no blank line\n",
	}
	up := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		for _, e := range events {
			io.WriteString(w, e)
			w.(http.Flusher).Flush()
		}
	})
	want := strings.Join(events, "")
	dir := t.TempDir()
	rec := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: up.URL})
	_, b, _ := do(t, "POST", rec.URL+"/v1/stream", `{}`)
	require.Equal(t, want, b)
	up.Close()

	files, _ := filepath.Glob(filepath.Join(dir, "sse-*.resp.yaml"))
	require.Len(t, files, 1)
	raw, err := os.ReadFile(files[0])
	require.NoError(t, err)
	var doc struct {
		Stream struct {
			Frames []struct {
				MessageText *string `yaml:"message_text"`
				MessageB64  *string `yaml:"message_b64"`
			}
		}
	}
	require.NoError(t, yaml.Unmarshal(raw, &doc))
	require.Len(t, doc.Stream.Frames, len(events))
	for i, f := range doc.Stream.Frames {
		if i == 2 {
			assert.Nil(t, f.MessageText, "invalid UTF-8 stays base64")
			assert.NotNil(t, f.MessageB64)
			continue
		}
		require.NotNil(t, f.MessageText, "frame %d is text", i)
		assert.Nil(t, f.MessageB64, "frame %d", i)
		assert.Equal(t, events[i], *f.MessageText, "frame %d", i)
	}
	assert.Contains(t, string(raw), `h`+"é"+`llo`, "readable in the file")

	rep := startProxy(t, httpproxy.Options{Mode: xrr.ModeReplay, Cassettes: dir})
	_, b, h := do(t, "POST", rep.URL+"/v1/stream", `{}`)
	assert.Equal(t, want, b, "replay is byte-exact")
	assert.Equal(t, "text/event-stream", h.Get("Content-Type"))
}

func TestSSE_AndUnaryShareTheOrdinalSequence(t *testing.T) {
	var n atomic.Int64
	up := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 1 {
			w.WriteHeader(503)
			io.WriteString(w, "busy")
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: hi\n\n")
	})
	dir := t.TempDir()
	rec := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: up.URL})
	do(t, "POST", rec.URL+"/s", `{"s":1}`)
	do(t, "POST", rec.URL+"/s", `{"s":1}`)
	rep := startProxy(t, httpproxy.Options{Mode: xrr.ModeReplay, Cassettes: dir, Strict: true})
	s1, b1, _ := do(t, "POST", rep.URL+"/s", `{"s":1}`)
	s2, b2, _ := do(t, "POST", rep.URL+"/s", `{"s":1}`)
	assert.Equal(t, []int{503, 200}, []int{s1, s2})
	assert.Equal(t, []string{"busy", "data: hi\n\n"}, []string{b1, b2})
}

func TestReRecordClearsTheOtherKindAtTheSameSlot(t *testing.T) {
	dir := t.TempDir()
	mode := atomic.Value{}
	mode.Store("sse")
	up := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		if mode.Load() == "sse" {
			w.Header().Set("Content-Type", "text/event-stream")
			io.WriteString(w, "data: old\n\n")
			return
		}
		io.WriteString(w, "plain")
	})
	startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: up.URL}).Close()
	p := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: up.URL})
	do(t, "GET", p.URL+"/z", "")
	mode.Store("plain")
	p2 := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: up.URL})
	do(t, "GET", p2.URL+"/z", "")
	rep := startProxy(t, httpproxy.Options{Mode: xrr.ModeReplay, Cassettes: dir})
	_, b, _ := do(t, "GET", rep.URL+"/z", "")
	assert.Equal(t, "plain", b)
}

// ---- authored cassettes -------------------------------------------------

func TestAuthoredCassetteBuiltWithResolveReplays(t *testing.T) {
	rt := routes(t, chatRoutes)
	rules, err := httpproxy.NewRules(rt)
	require.NoError(t, err)
	dir := t.TempDir()
	c := xrr.NewFileCassette(dir)

	author := func(first string, turns int, answer string) {
		body := chatBody("authored", turns)
		body = strings.Replace(body, "run CASE-7 now", first, 1)
		res := rules.Resolve(&xhttpReq{Method: "POST", URL: "http://api.local/v1/chat/completions", Body: body})
		fp, err := xrrFingerprint(res.Req)
		require.NoError(t, err)
		require.NoError(t, c.SaveAt("http", fp, 0, res.Req, map[string]any{
			"status": 200, "body": answer,
		}, nil))
	}
	author("go CASE-7 go", 0, `{"choices":[{"message":{"tool_calls":[{"id":"1"}]}}]}`)
	author("go CASE-7 go", 1, `{"choices":[{"message":{"content":"final"}}]}`)

	rep := startProxy(t, httpproxy.Options{Mode: xrr.ModeReplay, Cassettes: dir, Routes: rt, Strict: true})
	body := strings.Replace(chatBody("whatever", 1), "run CASE-7 now", "go CASE-7 go", 1)
	s, b, _ := do(t, "POST", rep.URL+"/v1/chat/completions", body)
	assert.Equal(t, 200, s)
	assert.Contains(t, b, "final")
}

// Header values that take part in matching are digested in the key, so the
// key (request log, miss body, nearest keys, saved request) never shows them.
func TestHeaderKeyedRoute_SecretNeverInLogMissBodyOrCassette(t *testing.T) {
	const secret = "hunter2-very-secret-header-value"
	up := newUpstream(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "ok") })
	dir := t.TempDir()
	rt := routes(t, "- {name: k, path: /x, headers: [Authorization, Cookie, X-Custom]}\n")
	rec := startProxy(t, httpproxy.Options{Mode: xrr.ModeRecord, Cassettes: dir, Upstream: up.URL, Routes: rt})
	hdr := []string{"Authorization", "Bearer " + secret, "Cookie", "sid=" + secret, "X-Custom", secret}
	do(t, "GET", rec.URL+"/x", "", hdr...)

	rep := startProxy(t, httpproxy.Options{Mode: xrr.ModeReplay, Cassettes: dir, Routes: rt})
	s, b, _ := do(t, "GET", rep.URL+"/x", "", hdr...)
	assert.Equal(t, 200, s)
	assert.Equal(t, "ok", b)

	// Same route, other credentials: a miss, whose body must not echo either secret.
	other := []string{"Authorization", "Bearer other-" + secret, "Cookie", "sid=" + secret, "X-Custom", secret}
	s, missBody, _ := do(t, "GET", rep.URL+"/x", "", other...)
	assert.Equal(t, httpproxy.StatusMiss, s)
	for name, text := range map[string]string{
		"miss body": missBody, "replay log": rep.log.String(), "record log": rec.log.String(), "cassette": readDir(t, dir),
	} {
		assert.NotContains(t, text, secret, name)
	}
	assert.Contains(t, missBody, `"nearest"`)
	assert.Contains(t, rep.log.String(), `"nearest"`, "the log line carries the nearest keys, digests only")
}

func TestDisplayDigestsSecretShapedBodyParts(t *testing.T) {
	key := `{"key":{"api_key":"abc","note":"hello","tok":"ghp_supersecrettokenvalue0123456789abcd"}}`
	got := httpproxy.Display(key)
	assert.NotContains(t, got, "abc")
	assert.NotContains(t, got, "ghp_")
	assert.Contains(t, got, `"note":"hello"`)
	assert.Contains(t, got, "sha256:")
}
