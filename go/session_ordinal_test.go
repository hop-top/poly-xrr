package xrr_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"testing"

	xrr "hop.top/xrr"
	httpa "hop.top/xrr/adapters/http"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func get(path string) *httpa.Request {
	return &httpa.Request{Method: "GET", URL: "http://api.test" + path}
}

// answers records each of bodies, in order, as the answer to the same request.
func answers(t *testing.T, dir string, req *httpa.Request, bodies ...string) {
	t.Helper()
	s := xrr.NewSession(xrr.ModeRecord, xrr.NewFileCassette(dir))
	for _, b := range bodies {
		b := b
		_, err := s.Record(context.Background(), httpa.NewAdapter(), req, doOK(b))
		require.NoError(t, err)
	}
}

func replayBodies(t *testing.T, s *xrr.FileSession, req *httpa.Request, n int) []string {
	t.Helper()
	var out []string
	for i := 0; i < n; i++ {
		r, err := s.Record(context.Background(), httpa.NewAdapter(), req, doOK("LIVE"))
		require.NoError(t, err)
		out = append(out, r.(*xrr.RawResponse).Payload["body"].(string))
	}
	return out
}

func fileNames(t *testing.T, dir string) []string {
	t.Helper()
	es, err := os.ReadDir(dir)
	require.NoError(t, err)
	var out []string
	for _, e := range es {
		out = append(out, e.Name())
	}
	sort.Strings(out)
	return out
}

func TestOrdinal_RecordKeepsEveryAnswerReplayServesInOrder(t *testing.T) {
	dir := t.TempDir()
	req := get("/status")
	answers(t, dir, req, "503", "503", "200")

	fp, err := httpa.NewAdapter().Fingerprint(req)
	require.NoError(t, err)
	assert.Equal(t, []string{
		"http-" + fp + ".1.req.yaml", "http-" + fp + ".1.resp.yaml",
		"http-" + fp + ".2.req.yaml", "http-" + fp + ".2.resp.yaml",
		"http-" + fp + ".req.yaml", "http-" + fp + ".resp.yaml",
	}, fileNames(t, dir))

	rep := xrr.NewSession(xrr.ModeReplay, xrr.NewFileCassette(dir))
	assert.Equal(t, []string{"503", "503", "200"}, replayBodies(t, rep, req, 3))
}

func TestOrdinal_SingleAnswerIsByteIdenticalToTodaysFormat(t *testing.T) {
	req := get("/one")
	fp, err := httpa.NewAdapter().Fingerprint(req)
	require.NoError(t, err)

	viaSession := t.TempDir()
	answers(t, viaSession, req, "only")
	viaSave := t.TempDir()
	require.NoError(t, xrr.NewFileCassette(viaSave).Save("http", fp, req, &httpa.Response{Status: 200, Body: "only"}, nil))

	require.Equal(t, fileNames(t, viaSave), fileNames(t, viaSession))
	for _, n := range fileNames(t, viaSave) {
		a, _ := os.ReadFile(filepath.Join(viaSave, n))
		b, _ := os.ReadFile(filepath.Join(viaSession, n))
		assert.NotContains(t, string(b), "ordinal")
		// recorded_at differs by wall clock; compare without that line.
		assert.Equal(t, stripRecordedAt(string(a)), stripRecordedAt(string(b)), n)
	}
}

func TestOrdinal_ExhaustedRepeatsLastByDefault(t *testing.T) {
	dir := t.TempDir()
	req := get("/x")
	answers(t, dir, req, "a", "b")
	rep := xrr.NewSession(xrr.ModeReplay, xrr.NewFileCassette(dir))
	assert.Equal(t, []string{"a", "b", "b", "b"}, replayBodies(t, rep, req, 4))
}

func TestOrdinal_ExhaustedIsAMissWhenStrict(t *testing.T) {
	dir := t.TempDir()
	req := get("/x")
	answers(t, dir, req, "a", "b")
	rep := xrr.NewSession(xrr.ModeReplay, xrr.NewFileCassette(dir), xrr.StrictRepeats())
	assert.Equal(t, []string{"a", "b"}, replayBodies(t, rep, req, 2))

	_, err := rep.Record(context.Background(), httpa.NewAdapter(), req, doOK("LIVE"))
	require.Error(t, err)
	assert.ErrorIs(t, err, xrr.ErrCassetteMiss)
	var me *xrr.MissError
	require.True(t, errors.As(err, &me))
	assert.True(t, me.Exhausted)
	assert.Equal(t, 2, me.Ordinal)
}

func TestOrdinal_UnknownRequestIsAPlainMissEvenWhenStrict(t *testing.T) {
	rep := xrr.NewSession(xrr.ModeReplay, xrr.NewFileCassette(t.TempDir()), xrr.StrictRepeats())
	_, err := rep.Record(context.Background(), httpa.NewAdapter(), get("/never"), doOK("x"))
	assert.Equal(t, xrr.ErrCassetteMiss, err)
}

func TestOrdinal_OldSingleAnswerCassetteReplaysManyTimes(t *testing.T) {
	dir := t.TempDir()
	req := get("/legacy")
	fp, _ := httpa.NewAdapter().Fingerprint(req)
	require.NoError(t, xrr.NewFileCassette(dir).Save("http", fp, req, &httpa.Response{Status: 200, Body: "old"}, nil))
	rep := xrr.NewSession(xrr.ModeReplay, xrr.NewFileCassette(dir))
	assert.Equal(t, []string{"old", "old", "old"}, replayBodies(t, rep, req, 3))
}

func TestOrdinal_ReRecordClearsStaleHigherOrdinals(t *testing.T) {
	dir := t.TempDir()
	req := get("/x")
	answers(t, dir, req, "a", "b", "c")
	answers(t, dir, req, "fresh") // new session: ordinal 0 again
	rep := xrr.NewSession(xrr.ModeReplay, xrr.NewFileCassette(dir), xrr.StrictRepeats())
	assert.Equal(t, []string{"fresh"}, replayBodies(t, rep, req, 1))
	_, err := rep.Record(context.Background(), httpa.NewAdapter(), req, doOK("LIVE"))
	assert.ErrorIs(t, err, xrr.ErrCassetteMiss)
}

func TestOrdinal_CountersArePerFingerprint(t *testing.T) {
	dir := t.TempDir()
	answers(t, dir, get("/a"), "a0", "a1")
	answers(t, dir, get("/b"), "b0")
	rep := xrr.NewSession(xrr.ModeReplay, xrr.NewFileCassette(dir))
	assert.Equal(t, []string{"a0"}, replayBodies(t, rep, get("/a"), 1))
	assert.Equal(t, []string{"b0"}, replayBodies(t, rep, get("/b"), 1))
	assert.Equal(t, []string{"a1"}, replayBodies(t, rep, get("/a"), 1))
}

func TestOrdinal_RecordedErrorsKeepTheirOrdinal(t *testing.T) {
	dir := t.TempDir()
	req := get("/flaky")
	s := xrr.NewSession(xrr.ModeRecord, xrr.NewFileCassette(dir))
	_, _ = s.Record(context.Background(), httpa.NewAdapter(), req, func() (xrr.Response, error) {
		return nil, errors.New("connection reset")
	})
	_, err := s.Record(context.Background(), httpa.NewAdapter(), req, doOK("fine"))
	require.NoError(t, err)

	rep := xrr.NewSession(xrr.ModeReplay, xrr.NewFileCassette(dir))
	_, err = rep.Record(context.Background(), httpa.NewAdapter(), req, doOK("LIVE"))
	assert.EqualError(t, err, "connection reset")
	r, err := rep.Record(context.Background(), httpa.NewAdapter(), req, doOK("LIVE"))
	require.NoError(t, err)
	assert.Equal(t, "fine", r.(*xrr.RawResponse).Payload["body"])
}

// testdata/http-ordinals is a hand-written cassette (no recording): three
// answers to one request, the classic pair plus .1 and .2 files.
func TestOrdinal_HandWrittenFixtureReplays(t *testing.T) {
	rep := xrr.NewSession(xrr.ModeReplay, xrr.NewFileCassette("testdata/http-ordinals"))
	got := replayBodies(t, rep, get("/v1/jobs/1"), 4)
	assert.Equal(t, []string{
		`{"state":"queued"}`, `{"state":"running"}`, `{"state":"done"}`, `{"state":"done"}`,
	}, got)
}

// An authored cassette: hand-written ordinal files replay with no recording.
func TestOrdinal_AuthoredFilesReplay(t *testing.T) {
	dir := t.TempDir()
	req := get("/authored")
	fp, _ := httpa.NewAdapter().Fingerprint(req)
	c := xrr.NewFileCassette(dir)
	require.NoError(t, c.SaveAt("http", fp, 0, req, &httpa.Response{Status: 200, Body: "first"}, nil))
	require.NoError(t, c.SaveAt("http", fp, 1, req, &httpa.Response{Status: 200, Body: "second"}, nil))
	rep := xrr.NewSession(xrr.ModeReplay, xrr.NewFileCassette(dir))
	assert.Equal(t, []string{"first", "second"}, replayBodies(t, rep, req, 2))
}
