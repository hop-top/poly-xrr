package httpproxy

import (
	"fmt"
	"os"
	"regexp"
	"sort"

	"gopkg.in/yaml.v3"

	xhttp "hop.top/xrr/adapters/http"
)

const (
	maxKeyShown   = 2000 // bytes of a key included in a miss body
	maxNearest    = 3
	maxDistanceIn = 512 // runes compared when keys are not JSON objects
)

// Nearest is a recorded request on the same route, closest first.
type Nearest struct {
	Key         string `json:"key"`
	Fingerprint string `json:"fingerprint"`
	Answers     int    `json:"answers"`
	Differs     int    `json:"differs"`
}

// MissDetail is why a request missed: the "xrr" object of the miss body,
// also carried by the request-log line (Event.Miss) and the run report.
// Keys are Display forms: header values are digests.
type MissDetail struct {
	Route       string    `json:"route"`
	Method      string    `json:"method"`
	Path        string    `json:"path"`
	Key         string    `json:"key"`
	Fingerprint string    `json:"fingerprint"`
	Ordinal     int       `json:"ordinal"`
	Exhausted   bool      `json:"exhausted"`
	Nearest     []Nearest `json:"nearest"`
}

// miss answers a request with no recorded answer: StatusMiss and a JSON body
// naming the unmatched key and the nearest recorded keys on the same route.
func (s *Server) miss(f *inflight, exhausted bool) {
	key := f.key
	if key == "" {
		key = f.req.Body // exact-body route: the body is the key
	}
	d := MissDetail{
		Route: f.ev.Route, Method: f.ev.Method, Path: f.ev.Path, Key: clip(Display(key)),
		Fingerprint: f.call.Fingerprint, Ordinal: f.call.Ordinal, Exhausted: exhausted,
		Nearest: s.nearest(f.ev.Route, f.call.Fingerprint, key),
	}
	code, msg := "miss", fmt.Sprintf("xrr: cassette miss on route %q (key %s, fingerprint %s)", d.Route, d.Key, d.Fingerprint)
	if exhausted {
		code = "exhausted"
		msg = fmt.Sprintf("xrr: request %d of fingerprint %s has no recorded answer (route %q); strict mode does not repeat the last one", d.Ordinal+1, d.Fingerprint, d.Route)
	}
	f.ev.Outcome, f.ev.Status, f.ev.Detail, f.ev.Miss = OutMiss, StatusMiss, code, &d
	s.emit(f.ev)
	writeJSON(f.w, StatusMiss, OutMiss, mkErr(msg, "xrr_cassette_miss", code, d))
}

func clip(s string) string {
	if len(s) > maxKeyShown {
		return s[:maxKeyShown] + "..."
	}
	return s
}

var reqFile = regexp.MustCompile(`^(http|sse)-([0-9a-f]{8})(?:\.(\d+))?\.req\.yaml$`)

type reqEnvelope struct {
	Payload struct {
		Method string `yaml:"method"`
		URL    string `yaml:"url"`
		Body   string `yaml:"body"`
		// Set on streamed requests: the unary fingerprint they answer for.
		HTTPFingerprint string `yaml:"http_fingerprint"`
	} `yaml:"payload"`
}

// nearest lists the recorded requests of the same route closest to key.
func (s *Server) nearest(route, wantFP, key string) []Nearest {
	entries, err := os.ReadDir(s.o.Cassettes)
	if err != nil {
		return []Nearest{}
	}
	byFP := map[string]*Nearest{}
	for _, e := range entries {
		m := reqFile.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		b, err := os.ReadFile(s.o.Cassettes + string(os.PathSeparator) + e.Name())
		if err != nil {
			continue
		}
		var env reqEnvelope
		if yaml.Unmarshal(b, &env) != nil {
			continue
		}
		fp := m[2]
		if m[1] == adapterSSE {
			if env.Payload.HTTPFingerprint == "" {
				continue
			}
			fp = env.Payload.HTTPFingerprint
		}
		req := &xhttp.Request{Method: env.Payload.Method, URL: env.Payload.URL, Body: env.Payload.Body}
		if env.Payload.URL == "" || s.rules.RouteName(req) != route {
			continue
		}
		if n, ok := byFP[fp]; ok {
			n.Answers++
			continue
		}
		byFP[fp] = &Nearest{Key: clip(Display(env.Payload.Body)), Fingerprint: fp, Answers: 1, Differs: distance(key, env.Payload.Body)}
	}
	out := make([]Nearest, 0, len(byFP))
	for _, n := range byFP {
		out = append(out, *n)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Differs != out[j].Differs {
			return out[i].Differs < out[j].Differs
		}
		return out[i].Fingerprint < out[j].Fingerprint
	})
	if len(out) > maxNearest {
		out = out[:maxNearest]
	}
	return out
}

// distance is how far apart two keys are: for two JSON objects, the number of
// top-level entries (of "key"/"body"/"headers" sub-objects too) that differ;
// otherwise an edit distance over the first runes.
func distance(a, b string) int {
	da, okA := decodeJSON(a)
	db, okB := decodeJSON(b)
	if okA && okB {
		return diffCount(da, db)
	}
	return levenshtein([]rune(a), []rune(b))
}

func diffCount(a, b any) int {
	ma, okA := a.(map[string]any)
	mb, okB := b.(map[string]any)
	if !okA || !okB {
		if fmt.Sprint(a) == fmt.Sprint(b) {
			return 0
		}
		return 1
	}
	n := 0
	seen := map[string]bool{}
	for k, va := range ma {
		seen[k] = true
		vb, ok := mb[k]
		switch {
		case !ok:
			n++
		default:
			n += diffCount(va, vb)
		}
	}
	for k := range mb {
		if !seen[k] {
			n++
		}
	}
	return n
}

func levenshtein(a, b []rune) int {
	if len(a) > maxDistanceIn {
		a = a[:maxDistanceIn]
	}
	if len(b) > maxDistanceIn {
		b = b[:maxDistanceIn]
	}
	prev := make([]int, len(b)+1)
	cur := make([]int, len(b)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(a); i++ {
		cur[0] = i
		for j := 1; j <= len(b); j++ {
			c := 1
			if a[i-1] == b[j-1] {
				c = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+c)
		}
		prev, cur = cur, prev
	}
	return prev[len(b)]
}
