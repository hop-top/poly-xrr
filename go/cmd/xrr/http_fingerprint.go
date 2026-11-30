package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"

	"gopkg.in/yaml.v3"

	xhttp "hop.top/xrr/adapters/http"
	"hop.top/xrr/httpproxy"
)

const fingerprintUsage = `usage: xrr http fingerprint [flags] [FILE|-]

Reads a request (YAML or JSON: method, url, headers, body; the same shape as
the payload of a cassette request file) from FILE or stdin and prints, as
one JSON object, the route it selects, the match key, the fingerprint and the
cassette file names for the given ordinal, under the active config. Use it
to author cassettes without recording. Header values appear as digests.

flags:
`

// requestDoc is the input shape: a cassette request payload.
type requestDoc struct {
	Method  string            `yaml:"method"`
	URL     string            `yaml:"url"`
	Headers map[string]string `yaml:"headers"`
	Body    string            `yaml:"body"`
}

func httpFingerprint(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	var configPath, field string
	var ordinal int
	fs := flag.NewFlagSet("xrr http fingerprint", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { fmt.Fprint(stderr, fingerprintUsage); fs.PrintDefaults() }
	fs.StringVar(&configPath, "config", "", "project config file (default ./.xrr.yaml); replaces it, must exist")
	fs.IntVar(&ordinal, "ordinal", 0, "0-based ordinal of the answer, for the file names (repeated requests)")
	fs.StringVar(&field, "field", "", "print only this field (route, key, fingerprint) as plain text")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	fail := func(err error) int {
		fmt.Fprintf(stderr, "xrr http fingerprint: %v\n", err)
		return exitUsage
	}
	if ordinal < 0 {
		return fail(errors.New("--ordinal must be >= 0"))
	}
	layers, err := loadLayers(configPath, settings{}, os.Getenv)
	if err != nil {
		return fail(err)
	}
	rules, err := httpproxy.NewRules(layers.HTTP.Routes)
	if err != nil {
		return fail(err)
	}
	in := stdin
	if p := fs.Arg(0); p != "" && p != "-" {
		f, err := os.Open(p)
		if err != nil {
			return fail(err)
		}
		defer f.Close()
		in = f
	}
	raw, err := io.ReadAll(in)
	if err != nil {
		return fail(err)
	}
	var doc requestDoc
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&doc); err != nil {
		return fail(fmt.Errorf("request: %w", err))
	}
	if doc.Method == "" || doc.URL == "" {
		return fail(errors.New("request needs method and url"))
	}
	u, err := url.Parse(doc.URL)
	if err != nil {
		return fail(err)
	}
	if u.Host == "" { // origin-form path, as the reverse proxy sees it
		host := "xrr.invalid"
		if up := layers.HTTP.Upstream; up != nil {
			if uu, err := url.Parse(*up); err == nil && uu.Host != "" {
				host = uu.Host
			}
		}
		u = &url.URL{Scheme: "http", Host: host, Path: u.Path, RawQuery: u.RawQuery}
	}
	req := &xhttp.Request{Method: doc.Method, URL: u.String(), Headers: doc.Headers, Body: doc.Body}
	res := rules.Resolve(req)
	fp, err := xhttp.NewAdapter().Fingerprint(res.Req)
	if err != nil {
		return fail(err)
	}
	files := func(adapter, fp string, n int) map[string]string {
		name := func(kind string) string {
			if n == 0 {
				return fmt.Sprintf("%s-%s.%s.yaml", adapter, fp, kind)
			}
			return fmt.Sprintf("%s-%s.%d.%s.yaml", adapter, fp, n, kind)
		}
		return map[string]string{"req": name("req"), "resp": name("resp")}
	}
	out := map[string]any{
		"route":        res.Route,
		"key":          httpproxy.Display(res.Key),
		"fingerprint":  fp,
		"ordinal":      ordinal,
		"files":        files("http", fp, ordinal),
		"stream_files": files("sse", httpproxy.SSEFingerprint(fp, ordinal), 0),
	}
	if field != "" {
		v, ok := out[field].(string)
		if !ok {
			return fail(fmt.Errorf("--field %q: want route, key or fingerprint", field))
		}
		fmt.Fprintln(stdout, v)
		return exitOK
	}
	b, _ := json.Marshal(out)
	fmt.Fprintf(stdout, "%s\n", b)
	return exitOK
}
