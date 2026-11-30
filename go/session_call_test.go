package xrr_test

import (
	"context"
	"testing"

	xrr "hop.top/xrr"
	httpa "hop.top/xrr/adapters/http"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A call whose answer never arrived (upstream unreachable) gives its ordinal
// back, so the next answer is still ordinal 0 and replay finds it.
func TestCall_AbandonGivesTheOrdinalBack(t *testing.T) {
	dir := t.TempDir()
	rec := xrr.NewSession(xrr.ModeRecord, xrr.NewFileCassette(dir))
	a := httpa.NewAdapter()

	failed, err := rec.Begin(a, get("/x"))
	require.NoError(t, err)
	assert.Equal(t, 0, failed.Ordinal)
	failed.Abandon()

	ok, err := rec.Begin(a, get("/x"))
	require.NoError(t, err)
	assert.Equal(t, 0, ok.Ordinal)
	require.NoError(t, ok.Save(&httpa.Response{Status: 200, Body: "fine"}, nil))

	rep := xrr.NewSession(xrr.ModeReplay, xrr.NewFileCassette(dir))
	assert.Equal(t, []string{"fine"}, replayBodies(t, rep, get("/x"), 1))
}

func TestCall_BeginReportsFingerprintAndOrdinal(t *testing.T) {
	s := xrr.NewSession(xrr.ModeReplay, xrr.NewFileCassette(t.TempDir()))
	a := httpa.NewAdapter()
	want, _ := a.Fingerprint(get("/x"))
	c0, _ := s.Begin(a, get("/x"))
	c1, _ := s.Begin(a, get("/x"))
	assert.Equal(t, want, c0.Fingerprint)
	assert.Equal(t, []int{0, 1}, []int{c0.Ordinal, c1.Ordinal})
	_, err := c0.Resolve(func(int) bool { return false })
	assert.Equal(t, xrr.ErrCassetteMiss, err)
}

func TestFileCassette_RedactPayload(t *testing.T) {
	c := xrr.NewFileCassette(t.TempDir())
	out := c.RedactPayload(map[string]any{
		"method":  "POST",
		"headers": map[string]any{"Authorization": "Bearer abc", "X-Tenant": "t1"},
	})
	h := out["headers"].(map[string]any)
	assert.Equal(t, "<redacted:AUTHORIZATION>", h["Authorization"])
	assert.Equal(t, "t1", h["X-Tenant"])
	assert.Equal(t, "POST", out["method"])
}

func TestStreamReplay_RecvOffsets(t *testing.T) {
	dir := t.TempDir()
	rec := xrr.NewSession(xrr.ModeRecord, xrr.NewFileCassette(dir))
	open := xrr.StreamOpen{AdapterID: "sse", Type: xrr.StreamServer, Identity: map[string]any{"u": "x"}}
	r, err := rec.OpenStreamRecord(open)
	require.NoError(t, err)
	r.RecordRecv([]byte("data: 1\n\n"))
	r.RecordRecv([]byte("data: 2\n\n"))
	require.NoError(t, r.Finish(map[string]any{"status": 200}, nil))

	rep := xrr.NewSession(xrr.ModeReplay, xrr.NewFileCassette(dir))
	sr, err := rep.OpenStreamReplay(open)
	require.NoError(t, err)
	offs := sr.RecvOffsets()
	require.Len(t, offs, 2)
	assert.True(t, offs[0] >= 0 && offs[1] >= offs[0])
	_ = context.Background()
}
