package httpproxy_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	xhttp "hop.top/xrr/adapters/http"
	"hop.top/xrr/httpproxy"
)

func rules(t *testing.T, doc string) *httpproxy.Rules {
	t.Helper()
	var routes []httpproxy.Route
	require.NoError(t, yaml.Unmarshal([]byte(doc), &routes))
	r, err := httpproxy.NewRules(routes)
	require.NoError(t, err)
	return r
}

func post(path, body string) *xhttp.Request {
	return &xhttp.Request{Method: "POST", URL: "http://api.test" + path, Body: body}
}

func fp(t *testing.T, r *xhttp.Request) string {
	t.Helper()
	f, err := xhttp.NewAdapter().Fingerprint(r)
	require.NoError(t, err)
	return f
}

const chatRoute = `
- name: chat
  path: /v1/chat/completions
  methods: [POST]
  body:
    key:
      - name: marker
        pointer: /messages/0/content
        regex: 'CASE-(\d+)'
      - name: assistant_turns
        count: /messages
        where: {field: role, equals: assistant}
`

func chat(first string, roles ...string) string {
	msgs := `{"role":"user","content":"` + first + `"}`
	for _, r := range roles {
		msgs += `,{"role":"` + r + `","content":"x"}`
	}
	return `{"model":"m","temperature":0.7,"request_id":"r-` + first + `","messages":[` + msgs + `]}`
}

func TestKey_RegexCaptureAndCountWhere(t *testing.T) {
	rs := rules(t, chatRoute)
	a := rs.Resolve(post("/v1/chat/completions", chat("do CASE-12 please")))
	assert.Equal(t, "chat", a.Route)
	assert.True(t, a.Active)
	assert.JSONEq(t, `{"key":{"assistant_turns":0,"marker":"12"}}`, a.Key)

	b := rs.Resolve(post("/v1/chat/completions", chat("do CASE-12 please", "assistant", "tool", "assistant")))
	assert.JSONEq(t, `{"key":{"assistant_turns":2,"marker":"12"}}`, b.Key)
	assert.NotEqual(t, fp(t, a.Req), fp(t, b.Req))
}

func TestKey_IgnoresEverythingNotListed(t *testing.T) {
	rs := rules(t, chatRoute)
	a := rs.Resolve(post("/v1/chat/completions", chat("CASE-1 first wording")))
	b := rs.Resolve(post("/v1/chat/completions", `{"messages":[{"role":"user","content":"CASE-1 other"}],"seed":9,"model":"zzz"}`))
	assert.Equal(t, fp(t, a.Req), fp(t, b.Req))
}

func TestKey_RegexNoMatchIsNull(t *testing.T) {
	rs := rules(t, chatRoute)
	a := rs.Resolve(post("/v1/chat/completions", chat("no marker")))
	assert.JSONEq(t, `{"key":{"assistant_turns":0,"marker":null}}`, a.Key)
}

func TestKey_PointerValueAndMissing(t *testing.T) {
	rs := rules(t, `
- name: m
  path: /x
  body:
    key:
      - {name: model, pointer: /model}
      - {name: gone, pointer: /a/b/0}
      - {name: esc, pointer: /a~1b}
`)
	got := rs.Resolve(post("/x", `{"model":"gpt","a/b":3}`))
	assert.JSONEq(t, `{"key":{"esc":3,"gone":null,"model":"gpt"}}`, got.Key)
}

func TestKey_CountWithoutWhereAndMissingArray(t *testing.T) {
	rs := rules(t, `
- name: c
  path: /x
  body:
    key:
      - {name: n, count: /items}
      - {name: nope, count: /none}
`)
	got := rs.Resolve(post("/x", `{"items":[1,2,3]}`))
	assert.JSONEq(t, `{"key":{"n":3,"nope":0}}`, got.Key)
}

func TestKey_CountWhereMatchesNumbersAndBools(t *testing.T) {
	rs := rules(t, `
- name: c
  path: /x
  body:
    key:
      - {name: ones, count: /i, where: {field: v, equals: 1}}
      - {name: ts, count: /i, where: {field: ok, equals: true}}
`)
	got := rs.Resolve(post("/x", `{"i":[{"v":1,"ok":true},{"v":2,"ok":true},{"v":1},"str"]}`))
	assert.JSONEq(t, `{"key":{"ones":2,"ts":2}}`, got.Key)
}

func TestIgnore_DropsPointersAndKeepsTheRest(t *testing.T) {
	rs := rules(t, `
- name: i
  path: /x
  body:
    ignore: [/request_id, /meta/ts, /items/*/id]
`)
	a := rs.Resolve(post("/x", `{"q":1,"request_id":"a","meta":{"ts":1,"k":2},"items":[{"id":1,"n":"p"},{"id":2,"n":"q"}]}`))
	b := rs.Resolve(post("/x", `{ "items":[{"n":"p","id":9},{"n":"q","id":8}], "meta":{"k":2,"ts":77}, "request_id":"b", "q":1 }`))
	assert.Equal(t, fp(t, a.Req), fp(t, b.Req))
	c := rs.Resolve(post("/x", `{"q":2,"request_id":"a","meta":{"ts":1,"k":2},"items":[{"id":1,"n":"p"},{"id":2,"n":"q"}]}`))
	assert.NotEqual(t, fp(t, a.Req), fp(t, c.Req))
}

func TestHeaders_ParticipateOnlyWhenListed(t *testing.T) {
	rs := rules(t, `
- name: h
  path: /x
  headers: [X-Tenant]
`)
	mk := func(tenant, auth string) *xhttp.Request {
		r := post("/x", `{"a":1}`)
		r.Headers = map[string]string{"x-tenant": tenant, "Authorization": auth}
		return r
	}
	a := rs.Resolve(mk("t1", "Bearer a"))
	b := rs.Resolve(mk("t1", "Bearer b"))
	c := rs.Resolve(mk("t2", "Bearer a"))
	assert.Equal(t, fp(t, a.Req), fp(t, b.Req), "unlisted headers never participate")
	assert.NotEqual(t, fp(t, a.Req), fp(t, c.Req))
	assert.NotContains(t, a.Req.Headers, "Authorization", "unlisted headers are not saved")
}

func TestNonJSONBodyFallsBackToExactBody(t *testing.T) {
	rs := rules(t, chatRoute)
	a := rs.Resolve(post("/v1/chat/completions", "plain text one"))
	b := rs.Resolve(post("/v1/chat/completions", "plain text two"))
	assert.NotEqual(t, fp(t, a.Req), fp(t, b.Req))
	again := rs.Resolve(post("/v1/chat/completions", "plain text one"))
	assert.Equal(t, fp(t, a.Req), fp(t, again.Req))
}

func TestNoMatchingRouteLeavesTheRequestToTheAdapter(t *testing.T) {
	rs := rules(t, chatRoute)
	req := post("/other", `{"a":1,"ts":5}`)
	got := rs.Resolve(req)
	assert.Equal(t, "default", got.Route)
	assert.False(t, got.Active)
	assert.Equal(t, fp(t, req), fp(t, got.Req), "same fingerprint the in-process adapter computes")
}

func TestRouteSelection(t *testing.T) {
	rs := rules(t, `
- {name: a, host: "*.example.com", path: "/v1/**", methods: [GET]}
- {name: b, path: "/v1/*"}
- {name: c, path: "/**"}
`)
	pick := func(method, rawurl string) string {
		return rs.Resolve(&xhttp.Request{Method: method, URL: rawurl}).Route
	}
	assert.Equal(t, "a", pick("GET", "http://api.example.com/v1/deep/er"))
	assert.Equal(t, "b", pick("POST", "http://api.example.com/v1/x"))
	assert.Equal(t, "b", pick("GET", "http://other.test/v1/x"))
	assert.Equal(t, "c", pick("GET", "http://other.test/v1/x/y"))
}

func TestKeyStableAcrossWhitespaceAndKeyOrder(t *testing.T) {
	rs := rules(t, `
- name: m
  path: /x
  body: {key: [{name: a, pointer: /a}, {name: b, pointer: /b}]}
`)
	x := rs.Resolve(post("/x", `{"a":1,"b":"s"}`))
	y := rs.Resolve(post("/x", "{\n \"b\": \"s\",\n \"a\": 1\n}"))
	assert.Equal(t, x.Key, y.Key)
}

func TestValidation(t *testing.T) {
	bad := map[string]string{
		"no name":        "- {path: /x}",
		"dup name":       "- {name: a}\n- {name: a}",
		"part both":      "- {name: a, body: {key: [{pointer: /a, count: /b}]}}",
		"part neither":   "- {name: a, body: {key: [{name: n}]}}",
		"regex on count": "- {name: a, body: {key: [{count: /b, regex: x}]}}",
		"where on value": "- {name: a, body: {key: [{pointer: /b, where: {field: f, equals: 1}}]}}",
		"bad regex":      "- {name: a, body: {key: [{pointer: /b, regex: '('}]}}",
		"bad pointer":    "- {name: a, body: {ignore: [nope]}}",
		"ignore and key": "- {name: a, body: {ignore: [/x], key: [{pointer: /b}]}}",
		"dup part names": "- {name: a, body: {key: [{name: p, pointer: /a}, {name: p, pointer: /b}]}}",
		"bad group":      "- {name: a, body: {key: [{pointer: /b, regex: 'a(b)', group: 5}]}}",
		"bad method":     "- {name: a, methods: ['']}",
		"where no field": "- {name: a, body: {key: [{count: /b, where: {equals: 1}}]}}",
	}
	for name, doc := range bad {
		t.Run(name, func(t *testing.T) {
			var routes []httpproxy.Route
			require.NoError(t, yaml.Unmarshal([]byte(doc), &routes))
			_, err := httpproxy.NewRules(routes)
			assert.Error(t, err)
		})
	}
}
