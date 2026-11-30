package httpproxy

import (
	"regexp"
	"strings"
)

// compileGlob turns a route pattern into a matcher: "*" matches any run of
// characters except "/", "**" matches anything including "/", every other
// character is literal. An empty pattern matches everything.
func compileGlob(pat string) (*regexp.Regexp, error) {
	if pat == "" {
		return nil, nil
	}
	var b strings.Builder
	b.WriteString("^")
	for i := 0; i < len(pat); i++ {
		switch {
		case strings.HasPrefix(pat[i:], "**"):
			b.WriteString(".*")
			i++
		case pat[i] == '*':
			b.WriteString("[^/]*")
		default:
			b.WriteString(regexp.QuoteMeta(string(pat[i])))
		}
	}
	b.WriteString("$")
	return regexp.Compile(b.String())
}

func globMatch(re *regexp.Regexp, s string) bool {
	return re == nil || re.MatchString(s)
}
