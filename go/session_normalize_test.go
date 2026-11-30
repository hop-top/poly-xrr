package xrr_test

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	xrr "hop.top/xrr"
	httpa "hop.top/xrr/adapters/http"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var volatileTS = regexp.MustCompile(`,"ts":"[^"]*"`)

// dropTS removes the volatile "ts" field from an http request body.
func dropTS(r xrr.Request) xrr.Request {
	h := *(r.(*httpa.Request))
	h.Body = volatileTS.ReplaceAllString(h.Body, "")
	return &h
}

func post(body string) *httpa.Request {
	return &httpa.Request{Method: "POST", URL: "http://api.test/v1/x", Body: body}
}

func doOK(body string) func() (xrr.Response, error) {
	return func() (xrr.Response, error) { return &httpa.Response{Status: 200, Body: body}, nil }
}

func TestNormalizeRequest_ReplayHitsDespiteVolatileField(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	a := httpa.NewAdapter()

	rec := xrr.NewSession(xrr.ModeRecord, xrr.NewFileCassette(dir), xrr.NormalizeRequest(dropTS))
	_, err := rec.Record(ctx, a, post(`{"q":1,"ts":"t1"}`), doOK("answer"))
	require.NoError(t, err)

	rep := xrr.NewSession(xrr.ModeReplay, xrr.NewFileCassette(dir), xrr.NormalizeRequest(dropTS))
	got, err := rep.Record(ctx, a, post(`{"q":1,"ts":"t2"}`), func() (xrr.Response, error) {
		t.Fatal("do must not run on replay")
		return nil, nil
	})
	require.NoError(t, err)
	assert.Equal(t, "answer", got.(*xrr.RawResponse).Payload["body"])

	// Without the hook the same two requests do not match.
	plain := xrr.NewSession(xrr.ModeReplay, xrr.NewFileCassette(dir))
	_, err = plain.Record(ctx, a, post(`{"q":1,"ts":"t2"}`), doOK("x"))
	assert.ErrorIs(t, err, xrr.ErrCassetteMiss)
}

func TestNormalizeRequest_AppliedInEveryMode(t *testing.T) {
	for _, mode := range []xrr.Mode{xrr.ModeRecord, xrr.ModeReplay, xrr.ModePassthrough} {
		t.Run(string(mode), func(t *testing.T) {
			dir := t.TempDir()
			ctx := context.Background()
			a := httpa.NewAdapter()
			if mode == xrr.ModeReplay {
				seed := xrr.NewSession(xrr.ModeRecord, xrr.NewFileCassette(dir), xrr.NormalizeRequest(dropTS))
				_, err := seed.Record(ctx, a, post(`{"q":1,"ts":"t1"}`), doOK("a"))
				require.NoError(t, err)
			}
			calls := 0
			s := xrr.NewSession(mode, xrr.NewFileCassette(dir), xrr.NormalizeRequest(func(r xrr.Request) xrr.Request {
				calls++
				return dropTS(r)
			}))
			_, err := s.Record(ctx, a, post(`{"q":1,"ts":"t2"}`), doOK("a"))
			require.NoError(t, err)
			assert.Equal(t, 1, calls)
		})
	}
}

func TestNormalizeRequest_SavesNormalisedRequest(t *testing.T) {
	dir := t.TempDir()
	rec := xrr.NewSession(xrr.ModeRecord, xrr.NewFileCassette(dir), xrr.NormalizeRequest(dropTS))
	_, err := rec.Record(context.Background(), httpa.NewAdapter(), post(`{"q":1,"ts":"volatile-1"}`), doOK("a"))
	require.NoError(t, err)

	matches, err := filepath.Glob(filepath.Join(dir, "http-*.req.yaml"))
	require.NoError(t, err)
	require.Len(t, matches, 1)
	b, err := os.ReadFile(matches[0])
	require.NoError(t, err)
	assert.NotContains(t, string(b), "volatile-1", "the saved request is the normalised one")
	assert.Contains(t, string(b), `{"q":1}`)
}

// Redaction runs on the saved (normalised) request; a request whose secret
// the hook removes stays replayable and the secret never reaches disk.
func TestNormalizeRequest_RedactedAndNormalisedStillReplays(t *testing.T) {
	const secret = "ghp_supersecrettokenvalue0123456789abcd"
	strip := regexp.MustCompile(`,"token":"[^"]*"`)
	norm := func(r xrr.Request) xrr.Request {
		h := *(r.(*httpa.Request))
		h.Body = strip.ReplaceAllString(h.Body, "")
		return &h
	}
	dir := t.TempDir()
	ctx := context.Background()
	a := httpa.NewAdapter()
	req := post(`{"q":1,"token":"` + secret + `"}`)
	req.Headers = map[string]string{"Authorization": "Bearer " + secret}

	rec := xrr.NewSession(xrr.ModeRecord, xrr.NewFileCassette(dir), xrr.NormalizeRequest(norm))
	_, err := rec.Record(ctx, a, req, doOK("a"))
	require.NoError(t, err)
	assert.False(t, strings.Contains(readAll(t, dir), secret), "secret reached disk")

	rep := xrr.NewSession(xrr.ModeReplay, xrr.NewFileCassette(dir), xrr.NormalizeRequest(norm))
	_, err = rep.Record(ctx, a, post(`{"q":1,"token":"another-token-value"}`), doOK("x"))
	require.NoError(t, err)
}

func TestNormalizeRequest_NilResultIsAnError(t *testing.T) {
	s := xrr.NewSession(xrr.ModeRecord, xrr.NewFileCassette(t.TempDir()),
		xrr.NormalizeRequest(func(xrr.Request) xrr.Request { return nil }))
	_, err := s.Record(context.Background(), httpa.NewAdapter(), post("{}"), doOK("a"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "nil request")
}
