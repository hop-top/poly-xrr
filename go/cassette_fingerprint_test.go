package xrr_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"gopkg.in/yaml.v3"
	xrr "hop.top/xrr"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fingerprintCases are fingerprints a YAML reader misresolves when they
// are written plain: all-digit (int), exponent-shaped (float), leading zero
// (octal under YAML 1.1, digits lost under any int resolution), binary
// prefix (YAML 1.1 / 1.2 int), plus an ordinary letter-bearing hex.
var fingerprintCases = []string{
	"12345678", // int
	"12345e67", // float
	"01234567", // octal / leading zero
	"00000000", // int zero
	"0b101010", // binary int
	"dcaf5349", // plain hex
}

// envelopeFingerprint returns the fingerprint scalar node of one cassette
// file, failing the test when the file has none.
func envelopeFingerprint(t *testing.T, path string) *yaml.Node {
	t.Helper()
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	var doc map[string]yaml.Node
	require.NoError(t, yaml.Unmarshal(raw, &doc))
	n, ok := doc["fingerprint"]
	require.True(t, ok, "%s: no fingerprint field", path)
	return &n
}

// assertQuotedFingerprint checks the fingerprint is a double-quoted string
// scalar carrying fp verbatim, and that a schema-resolving decode (what a
// generic YAML reader does) yields the same string, not a number.
func assertQuotedFingerprint(t *testing.T, path, fp string) {
	t.Helper()
	n := envelopeFingerprint(t, path)
	assert.Equal(t, yaml.DoubleQuotedStyle, n.Style, "%s: fingerprint not double-quoted", filepath.Base(path))
	assert.Equal(t, fp, n.Value)

	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Contains(t, string(raw), fmt.Sprintf("fingerprint: %q\n", fp))

	var generic map[string]any
	require.NoError(t, yaml.Unmarshal(raw, &generic))
	assert.Equal(t, fp, generic["fingerprint"], "%s: generic decode changed the fingerprint", filepath.Base(path))
}

// TestUnaryWriterQuotesFingerprint — every unary file kind (each adapter id,
// req and resp, ordinal 0 and ordinal >= 1) writes the fingerprint as a
// double-quoted string, whatever its shape.
func TestUnaryWriterQuotesFingerprint(t *testing.T) {
	adapters := []string{"exec", "http", "grpc", "redis", "sql", "fs"}
	for _, adapter := range adapters {
		for _, fp := range fingerprintCases {
			t.Run(adapter+"-"+fp, func(t *testing.T) {
				dir := t.TempDir()
				c := xrr.NewFileCassette(dir)
				req := map[string]any{"k": "v"}
				resp := map[string]any{"ok": true}
				require.NoError(t, c.SaveAt(adapter, fp, 0, req, resp, nil))
				require.NoError(t, c.SaveAt(adapter, fp, 1, req, resp, fmt.Errorf("boom")))

				for _, name := range []string{
					adapter + "-" + fp + ".req.yaml",
					adapter + "-" + fp + ".resp.yaml",
					adapter + "-" + fp + ".1.req.yaml",
					adapter + "-" + fp + ".1.resp.yaml",
				} {
					assertQuotedFingerprint(t, filepath.Join(dir, name), fp)
				}
			})
		}
	}
}

// TestUnaryFingerprintRoundTrip — a unary pair saved under a misresolvable
// fingerprint loads back under the same fingerprint, every ordinal.
func TestUnaryFingerprintRoundTrip(t *testing.T) {
	for _, fp := range fingerprintCases {
		t.Run(fp, func(t *testing.T) {
			c := xrr.NewFileCassette(t.TempDir())
			for n := 0; n < 2; n++ {
				req := map[string]any{"n": n}
				resp := map[string]any{"answer": fmt.Sprintf("a%d", n)}
				require.NoError(t, c.SaveAt("http", fp, n, req, resp, nil))
			}
			for n := 0; n < 2; n++ {
				var gotReq, gotResp map[string]any
				recErr, err := c.LoadAt("http", fp, n, &gotReq, &gotResp)
				require.NoError(t, err)
				assert.Empty(t, recErr)
				assert.Equal(t, map[string]any{"n": n}, gotReq)
				assert.Equal(t, map[string]any{"answer": fmt.Sprintf("a%d", n)}, gotResp)
			}
		})
	}
}

// TestStreamWriterQuotesFingerprint — both files of a streamed pair carry a
// double-quoted fingerprint, and the pair loads back.
func TestStreamWriterQuotesFingerprint(t *testing.T) {
	for _, fp := range fingerprintCases {
		t.Run(fp, func(t *testing.T) {
			dir := t.TempDir()
			c := xrr.NewFileCassette(dir)
			pair := &xrr.StreamPair{
				Req: xrr.ReqStream{Type: xrr.StreamServer},
				Resp: xrr.RespStream{
					Frames: []xrr.StreamFrame{{Seq: 0, Message: []byte("data: x\n\n"), Text: true}},
					End:    xrr.StreamEvent{Seq: 1},
				},
				ReqPayload:  map[string]any{"url": "http://127.0.0.1/events"},
				RespPayload: map[string]any{},
			}
			require.NoError(t, c.SaveStream("sse", fp, pair))
			for _, kind := range []string{"req", "resp"} {
				assertQuotedFingerprint(t, filepath.Join(dir, "sse-"+fp+"."+kind+".yaml"), fp)
			}
			got, err := c.LoadStream("sse", fp)
			require.NoError(t, err)
			assert.Equal(t, []byte("data: x\n\n"), got.Resp.Frames[0].Message)
		})
	}
}

// TestLegacyUnquotedFingerprintReplays — cassettes written before the
// fingerprint was always quoted (plain scalar, including shapes a YAML
// reader resolves to a number) keep loading, unary and streamed alike: the
// loader addresses files by name and never re-derives the key from the
// envelope value.
func TestLegacyUnquotedFingerprintReplays(t *testing.T) {
	for _, fp := range fingerprintCases {
		t.Run(fp, func(t *testing.T) {
			dir := t.TempDir()
			head := "xrr: \"1\"\nadapter: %s\nfingerprint: " + fp + "\nrecorded_at: \"2026-01-01T00:00:00Z\"\n"
			write := func(name, body string) {
				require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644))
			}
			write("http-"+fp+".req.yaml", fmt.Sprintf(head, "http")+"payload:\n  method: GET\n")
			write("http-"+fp+".resp.yaml", fmt.Sprintf(head, "http")+"payload:\n  status: 200\n")
			write("sse-"+fp+".req.yaml", fmt.Sprintf(head, "sse")+
				"payload: {}\nstream:\n  type: server\n  frames: []\n")
			write("sse-"+fp+".resp.yaml", fmt.Sprintf(head, "sse")+
				"payload: {}\nstream:\n  frames:\n    - seq: 0\n      message_text: \"hi\"\n  end:\n    seq: 1\n")

			// The plain scalar really does resolve to a non-string for the
			// numeric shapes — the hazard the quoting rule closes.
			var generic map[string]any
			raw, err := os.ReadFile(filepath.Join(dir, "http-"+fp+".req.yaml"))
			require.NoError(t, err)
			require.NoError(t, yaml.Unmarshal(raw, &generic))
			if fp == "dcaf5349" {
				assert.Equal(t, fp, generic["fingerprint"])
			} else {
				assert.NotEqual(t, fp, generic["fingerprint"])
			}

			c := xrr.NewFileCassette(dir)
			var gotReq, gotResp map[string]any
			_, err = c.Load("http", fp, &gotReq, &gotResp)
			require.NoError(t, err)
			assert.Equal(t, "GET", gotReq["method"])
			assert.Equal(t, 200, gotResp["status"])

			pair, err := c.LoadStream("sse", fp)
			require.NoError(t, err)
			assert.Equal(t, []byte("hi"), pair.Resp.Frames[0].Message)

			// Re-recording a legacy pair upgrades it to the quoted form.
			require.NoError(t, c.Save("http", fp, gotReq, gotResp, nil))
			assertQuotedFingerprint(t, filepath.Join(dir, "http-"+fp+".req.yaml"), fp)
		})
	}
}
