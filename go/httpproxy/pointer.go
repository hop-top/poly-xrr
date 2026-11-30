package httpproxy

import (
	"fmt"
	"strconv"
	"strings"
)

// JSON pointers (RFC 6901) over documents decoded with encoding/json
// (map[string]any, []any, json.Number, string, bool, nil).

// splitPointer parses a pointer into unescaped reference tokens. The empty
// pointer is the whole document.
func splitPointer(p string) ([]string, error) {
	if p == "" {
		return nil, nil
	}
	if p[0] != '/' {
		return nil, fmt.Errorf("json pointer %q must be empty or start with /", p)
	}
	parts := strings.Split(p[1:], "/")
	for i, t := range parts {
		t = strings.ReplaceAll(t, "~1", "/")
		parts[i] = strings.ReplaceAll(t, "~0", "~")
	}
	return parts, nil
}

// lookup follows tokens from doc. ok is false when any step is missing.
func lookup(doc any, tokens []string) (any, bool) {
	cur := doc
	for _, t := range tokens {
		switch v := cur.(type) {
		case map[string]any:
			next, ok := v[t]
			if !ok {
				return nil, false
			}
			cur = next
		case []any:
			i, err := strconv.Atoi(t)
			if err != nil || i < 0 || i >= len(v) {
				return nil, false
			}
			cur = v[i]
		default:
			return nil, false
		}
	}
	return cur, true
}

// remove deletes the value at tokens from doc and returns the document. A
// token "*" matches every member of an object or element of an array at that
// step (an extension of RFC 6901, only meaningful for deletion). A missing
// target is a no-op. Removing the root yields nil.
func remove(doc any, tokens []string) any {
	if len(tokens) == 0 {
		return nil
	}
	head, rest := tokens[0], tokens[1:]
	switch v := doc.(type) {
	case map[string]any:
		if head == "*" {
			if len(rest) == 0 {
				return map[string]any{}
			}
			for k := range v {
				v[k] = remove(v[k], rest)
			}
			return v
		}
		if len(rest) == 0 {
			delete(v, head)
			return v
		}
		if child, ok := v[head]; ok {
			v[head] = remove(child, rest)
		}
		return v
	case []any:
		if head == "*" {
			if len(rest) == 0 {
				return []any{}
			}
			for i := range v {
				v[i] = remove(v[i], rest)
			}
			return v
		}
		i, err := strconv.Atoi(head)
		if err != nil || i < 0 || i >= len(v) {
			return v
		}
		if len(rest) == 0 {
			return append(v[:i:i], v[i+1:]...)
		}
		v[i] = remove(v[i], rest)
		return v
	}
	return doc
}
