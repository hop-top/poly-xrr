package httpproxy

import (
	"encoding/json"

	xrr "hop.top/xrr"
)

// Display is a match key as it may be shown (request log, miss bodies, the
// fingerprint subcommand, reports). Header values are already digests. A
// body-derived part is shown as its digest when the cassette redactor would
// scrub it: its name is credential-like, or its value has a credential shape.
// Such a part is matched on its real value and displayed as a digest only.
func Display(key string) string {
	doc, ok := decodeJSON(key)
	if !ok {
		return key
	}
	r := xrr.NewRedactor(xrr.RedactConfigFromEnv())
	b, err := xrr.CanonicalJSON(scrub(r, doc, ""))
	if err != nil {
		return key
	}
	return string(b)
}

func scrub(r *xrr.Redactor, v any, name string) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, c := range t {
			out[k] = scrub(r, c, k)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, c := range t {
			out[i] = scrub(r, c, name)
		}
		return out
	case string:
		if (name != "" && r.IsSecretKey(name)) || r.IsSecretValue(t) {
			return digest(t)
		}
	case json.Number:
		if name != "" && r.IsSecretKey(name) {
			return digest(t.String())
		}
	}
	return v
}
