// Package httpproxy records and replays HTTP for clients that know nothing
// about xrr: a reverse proxy (the client's base URL points at it), a plain
// HTTP forward proxy (absolute-URI requests), and the match rules that turn
// a volatile request into a stable cassette key.
//
// Cassettes use the existing cross-language format (adapter id "http", the
// usual file names), plus the ordinal files of spec/cassette-format-v1.md for
// repeated requests, and the streaming format for server-sent events.
package httpproxy

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strings"

	xrr "hop.top/xrr"
	xhttp "hop.top/xrr/adapters/http"
)

// DefaultRoute names requests no configured route matched.
const DefaultRoute = "default"

// Route is one declarative matching rule set, selected by host, path and
// method. Routes are tried in order; the first match wins. A request no
// route matches is matched exactly like the in-process http adapter does
// (method, path and query, exact body hash), so its cassettes replay in the
// other ports.
type Route struct {
	// Name identifies the route in the request log, the report and miss
	// bodies. Required, unique.
	Name string `yaml:"name" json:"name"`
	// Host is a glob over the request host (and host:port). Empty matches
	// any. On the reverse proxy the host is the configured upstream's.
	Host string `yaml:"host,omitempty" json:"host,omitempty"`
	// Path is a glob over the URL path: "*" within a segment, "**" across
	// segments. Empty matches any.
	Path string `yaml:"path,omitempty" json:"path,omitempty"`
	// Methods limits the route to these HTTP methods. Empty matches any.
	Methods []string `yaml:"methods,omitempty" json:"methods,omitempty"`
	// Headers lists the request headers that take part in the match key
	// (case-insensitive). Default none: no header takes part.
	Headers []string `yaml:"headers,omitempty" json:"headers,omitempty"`
	// Body selects how a JSON body is matched.
	Body BodyRules `yaml:"body,omitempty" json:"body,omitempty"`
}

// BodyRules is JSON-aware body matching. Ignore and Key are alternatives.
// A body that is not valid JSON falls back to the exact body.
type BodyRules struct {
	// Ignore lists JSON pointers removed from the body before it is
	// matched; the rest still takes part. A "*" token matches every member
	// or element at that step.
	Ignore []string `yaml:"ignore,omitempty" json:"ignore,omitempty"`
	// Key builds the match key ONLY from these parts.
	Key []KeyPart `yaml:"key,omitempty" json:"key,omitempty"`
}

// KeyPart is one value of the match key. Exactly one of Pointer or Count.
//
//   - Pointer alone: the JSON value at the pointer (null when missing).
//   - Pointer + Regex: the capture of Regex in the string at the pointer
//     (Group, default 1 when the regex has groups, else 0); null when the
//     value is missing, not a string, or does not match.
//   - Count: the number of elements of the array at the pointer (0 when
//     missing), only those whose Where.Field equals Where.Equals when Where
//     is set.
type KeyPart struct {
	Name    string `yaml:"name,omitempty" json:"name,omitempty"`
	Pointer string `yaml:"pointer,omitempty" json:"pointer,omitempty"`
	Regex   string `yaml:"regex,omitempty" json:"regex,omitempty"`
	Group   *int   `yaml:"group,omitempty" json:"group,omitempty"`
	Count   string `yaml:"count,omitempty" json:"count,omitempty"`
	Where   *Where `yaml:"where,omitempty" json:"where,omitempty"`
}

// Where selects array elements: objects whose Field equals Equals.
type Where struct {
	Field  string `yaml:"field" json:"field"`
	Equals any    `yaml:"equals" json:"equals"`
}

// Rules is a validated, compiled route list.
type Rules struct {
	routes []*compiled
}

type compiled struct {
	Route
	host, path *regexp.Regexp
	methods    map[string]bool
	headers    []string // lower-cased
	ignore     [][]string
	parts      []compiledPart
}

type compiledPart struct {
	name       string
	tokens     []string
	re         *regexp.Regexp
	group      int
	isCount    bool
	whereField string
	whereJSON  string
}

// NewRules validates and compiles routes.
func NewRules(routes []Route) (*Rules, error) {
	r := &Rules{}
	seen := map[string]bool{}
	for i, rt := range routes {
		c, err := compileRoute(rt)
		if err != nil {
			return nil, fmt.Errorf("route %d (%q): %w", i, rt.Name, err)
		}
		if seen[rt.Name] {
			return nil, fmt.Errorf("route %d: duplicate name %q", i, rt.Name)
		}
		seen[rt.Name] = true
		r.routes = append(r.routes, c)
	}
	return r, nil
}

// ValidateRoutes reports the first problem in routes, or nil.
func ValidateRoutes(routes []Route) error {
	_, err := NewRules(routes)
	return err
}

func compileRoute(rt Route) (*compiled, error) {
	if rt.Name == "" {
		return nil, fmt.Errorf("name is required")
	}
	if rt.Name == DefaultRoute {
		return nil, fmt.Errorf("name %q is reserved", DefaultRoute)
	}
	c := &compiled{Route: rt}
	var err error
	if c.host, err = compileGlob(rt.Host); err != nil {
		return nil, fmt.Errorf("host: %w", err)
	}
	if c.path, err = compileGlob(rt.Path); err != nil {
		return nil, fmt.Errorf("path: %w", err)
	}
	if len(rt.Methods) > 0 {
		c.methods = map[string]bool{}
		for _, m := range rt.Methods {
			if strings.TrimSpace(m) == "" {
				return nil, fmt.Errorf("methods: empty method")
			}
			c.methods[strings.ToUpper(m)] = true
		}
	}
	for _, h := range rt.Headers {
		c.headers = append(c.headers, strings.ToLower(h))
	}
	if len(rt.Body.Ignore) > 0 && len(rt.Body.Key) > 0 {
		return nil, fmt.Errorf("body: ignore and key are alternatives, not both")
	}
	for _, p := range rt.Body.Ignore {
		toks, err := splitPointer(p)
		if err != nil {
			return nil, fmt.Errorf("body.ignore: %w", err)
		}
		c.ignore = append(c.ignore, toks)
	}
	names := map[string]bool{}
	for i, kp := range rt.Body.Key {
		cp, err := compilePart(kp)
		if err != nil {
			return nil, fmt.Errorf("body.key[%d]: %w", i, err)
		}
		if names[cp.name] {
			return nil, fmt.Errorf("body.key[%d]: duplicate part name %q", i, cp.name)
		}
		names[cp.name] = true
		c.parts = append(c.parts, cp)
	}
	return c, nil
}

func compilePart(kp KeyPart) (compiledPart, error) {
	var cp compiledPart
	if kp.Pointer != "" && kp.Count != "" {
		return cp, fmt.Errorf("pointer and count are alternatives, not both")
	}
	switch {
	case kp.Count != "":
		if kp.Regex != "" || kp.Group != nil {
			return cp, fmt.Errorf("regex/group apply to pointer parts, not count")
		}
		toks, err := splitPointer(kp.Count)
		if err != nil {
			return cp, err
		}
		cp.tokens, cp.isCount = toks, true
		cp.name = kp.Name
		if cp.name == "" {
			cp.name = "count:" + kp.Count
		}
		if kp.Where != nil {
			if kp.Where.Field == "" {
				return cp, fmt.Errorf("where.field is required")
			}
			b, err := xrr.CanonicalJSON(kp.Where.Equals)
			if err != nil {
				return cp, fmt.Errorf("where.equals: %w", err)
			}
			cp.whereField, cp.whereJSON = kp.Where.Field, string(b)
		}
	case kp.Pointer != "" || (kp.Pointer == "" && kp.Count == "" && kp.Regex != ""):
		if kp.Where != nil {
			return cp, fmt.Errorf("where applies to count parts, not pointer")
		}
		toks, err := splitPointer(kp.Pointer)
		if err != nil {
			return cp, err
		}
		cp.tokens = toks
		cp.name = kp.Name
		if cp.name == "" {
			cp.name = kp.Pointer
		}
		if kp.Regex != "" {
			if cp.re, err = regexp.Compile(kp.Regex); err != nil {
				return cp, fmt.Errorf("regex: %w", err)
			}
			cp.group = 0
			if cp.re.NumSubexp() > 0 {
				cp.group = 1
			}
			if kp.Group != nil {
				if *kp.Group < 0 || *kp.Group > cp.re.NumSubexp() {
					return cp, fmt.Errorf("group %d out of range (regex has %d)", *kp.Group, cp.re.NumSubexp())
				}
				cp.group = *kp.Group
			}
		} else if kp.Group != nil {
			return cp, fmt.Errorf("group needs a regex")
		}
	default:
		return cp, fmt.Errorf("one of pointer or count is required")
	}
	return cp, nil
}

// Resolved is a request after route selection and normalisation.
type Resolved struct {
	// Route is the matched route's name, or DefaultRoute.
	Route string
	// Req is the normalised request: what is fingerprinted and saved.
	Req *xhttp.Request
	// Key is the match key (canonical JSON) when the route has rules; empty
	// for a route without rules or no route (exact body).
	Key string
	// Active reports whether the route's rules rewrote the request.
	Active bool
}

func (c *compiled) matches(method string, u *url.URL) bool {
	if c.methods != nil && !c.methods[strings.ToUpper(method)] {
		return false
	}
	return (c.host == nil || globMatch(c.host, u.Host) || globMatch(c.host, u.Hostname())) &&
		globMatch(c.path, u.Path)
}

func (c *compiled) active() bool {
	return len(c.headers) > 0 || len(c.ignore) > 0 || len(c.parts) > 0
}

func (r *Rules) route(method string, u *url.URL) *compiled {
	if r == nil {
		return nil
	}
	for _, c := range r.routes {
		if c.matches(method, u) {
			return c
		}
	}
	return nil
}

// RouteName is the name of the route a request selects.
func (r *Rules) RouteName(req *xhttp.Request) string {
	u, err := url.Parse(req.URL)
	if err != nil {
		return DefaultRoute
	}
	if c := r.route(req.Method, u); c != nil {
		return c.Name
	}
	return DefaultRoute
}

// Resolve selects the route for req and applies its rules. It is the
// function behind the session's request normalisation hook.
func (r *Rules) Resolve(req *xhttp.Request) Resolved {
	u, err := url.Parse(req.URL)
	if err != nil {
		return Resolved{Route: DefaultRoute, Req: exact(req)}
	}
	c := r.route(req.Method, u)
	if c == nil {
		return Resolved{Route: DefaultRoute, Req: exact(req)}
	}
	if !c.active() {
		return Resolved{Route: c.Name, Req: exact(req)}
	}
	key := c.key(req)
	out := &xhttp.Request{Method: req.Method, URL: req.URL, Body: key}
	if len(c.headers) > 0 {
		// Saved headers are digests too: the cassette never holds a value
		// the key does not.
		out.Headers = map[string]string{}
		for k, v := range req.Headers {
			for _, h := range c.headers {
				if strings.EqualFold(k, h) {
					out.Headers[h] = digest(v)
				}
			}
		}
	}
	return Resolved{Route: c.Name, Req: out, Key: key, Active: true}
}

// exact is req as exact matching fingerprints and saves it: method, URL and
// body. No header takes part in the http fingerprint, so none is saved: a
// header value (User-Agent, an SDK's OS/arch/runtime headers) would only
// identify the recording machine. req itself is left untouched.
func exact(req *xhttp.Request) *xhttp.Request {
	return &xhttp.Request{Method: req.Method, URL: req.URL, Body: req.Body}
}

// Normalizer is Resolve in the shape of xrr.NormalizeRequest. Requests of
// another adapter pass through untouched.
func (r *Rules) Normalizer() func(xrr.Request) xrr.Request {
	return func(in xrr.Request) xrr.Request {
		req, ok := in.(*xhttp.Request)
		if !ok {
			return in
		}
		return r.Resolve(req).Req
	}
}

// key composes the canonical match key of one request under the route.
func (c *compiled) key(req *xhttp.Request) string {
	obj := map[string]any{}
	if len(c.headers) > 0 {
		hs := map[string]any{}
		for k, v := range req.Headers {
			for _, h := range c.headers {
				if strings.EqualFold(k, h) {
					hs[h] = digest(v)
				}
			}
		}
		obj["headers"] = hs
	}
	doc, isJSON := decodeJSON(req.Body)
	switch {
	case isJSON && len(c.parts) > 0:
		kv := map[string]any{}
		for _, p := range c.parts {
			kv[p.name] = p.eval(doc)
		}
		obj["key"] = kv
	case isJSON && len(c.ignore) > 0:
		for _, toks := range c.ignore {
			doc = remove(doc, toks)
		}
		obj["body"] = doc
	default:
		obj["raw"] = req.Body
	}
	b, err := xrr.CanonicalJSON(obj)
	if err != nil {
		// A decoded document always re-encodes; fall back to the exact body.
		b, _ = xrr.CanonicalJSON(map[string]any{"raw": req.Body})
	}
	return string(b)
}

func decodeJSON(body string) (any, bool) {
	if strings.TrimSpace(body) == "" {
		return nil, false
	}
	dec := json.NewDecoder(bytes.NewReader([]byte(body)))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, false
	}
	if dec.More() {
		return nil, false
	}
	return v, true
}

func (p compiledPart) eval(doc any) any {
	v, ok := lookup(doc, p.tokens)
	if p.isCount {
		arr, isArr := v.([]any)
		if !ok || !isArr {
			return 0
		}
		if p.whereField == "" {
			return len(arr)
		}
		n := 0
		for _, el := range arr {
			obj, isObj := el.(map[string]any)
			if !isObj {
				continue
			}
			fv, has := obj[p.whereField]
			if !has {
				continue
			}
			if b, err := xrr.CanonicalJSON(fv); err == nil && string(b) == p.whereJSON {
				n++
			}
		}
		return n
	}
	if !ok {
		return nil
	}
	if p.re == nil {
		return v
	}
	s, isStr := v.(string)
	if !isStr {
		return nil
	}
	m := p.re.FindStringSubmatch(s)
	if m == nil {
		return nil
	}
	return m[p.group]
}

// digest is the form in which a value that must be matched but never shown
// appears: "sha256:" and the first 16 hex chars of its SHA-256.
func digest(v string) string {
	sum := sha256.Sum256([]byte(v))
	return "sha256:" + hex.EncodeToString(sum[:8])
}
