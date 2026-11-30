package xrr

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"gopkg.in/yaml.v3"
)

// envelope is the on-disk wrapper for both req and resp files.
//
// Error is optional; on a resp envelope it carries the error message
// returned by the original do() at record time. Empty/absent ⇒ success.
// See spec/cassette-format-v1.md.
//
// Fingerprint is always written double-quoted, as streamed envelopes are:
// a plain all-digit, exponent-shaped or leading-zero fingerprint resolves
// to a number in YAML readers and no longer matches its filename.
type envelope struct {
	XRR         string       `yaml:"xrr"`
	Adapter     string       `yaml:"adapter"`
	Fingerprint quotedScalar `yaml:"fingerprint"`
	RecordedAt  string       `yaml:"recorded_at"`
	Error       string       `yaml:"error,omitempty"`
	// Ordinal is the 0-based position among answers recorded for the same
	// fingerprint. Written only for ordinal >= 1 (informational: the file
	// name carries it), so single-answer cassettes are unchanged on disk.
	Ordinal int `yaml:"ordinal,omitempty"`
	Payload any `yaml:"payload"`
}

// FileCassette stores interactions as YAML files in a directory.
type FileCassette struct {
	dir string
	// redactor scrubs credential-bearing fields before serialization.
	// Nil means "resolve from the environment at write time", which is
	// what NewFileCassette installs so redaction is on by default.
	redactor *Redactor
}

// NewFileCassette creates a FileCassette that reads/writes to dir.
//
// Redaction is enabled by default, configured from the XRR_REDACT_*
// environment variables. Use NewFileCassetteWithRedactor to supply an
// explicit policy.
func NewFileCassette(dir string) *FileCassette {
	return &FileCassette{dir: dir}
}

// NewFileCassetteWithRedactor creates a FileCassette with an explicit
// redaction policy, bypassing the XRR_REDACT_* environment variables.
func NewFileCassetteWithRedactor(dir string, r *Redactor) *FileCassette {
	return &FileCassette{dir: dir, redactor: r}
}

// activeRedactor resolves the redactor to use for one write. When none
// was injected, config is read from the environment on each write so a
// test that flips XRR_REDACT_* mid-process sees the change.
func (c *FileCassette) activeRedactor() *Redactor {
	if c.redactor != nil {
		return c.redactor
	}
	return NewRedactor(RedactConfigFromEnv())
}

// Save writes req and resp as two YAML files under dir.
//
// recordedErr is the error returned by the original do() (or nil for
// success). When non-nil, recordedErr.Error() is persisted as the
// envelope-level "error" field on the resp file. The req file never
// carries an error.
//
// A nil resp (common when do() returns (nil, err)) is normalized to an
// empty map so the on-disk envelope still satisfies the v1 spec, which
// requires payload to be a non-null object. Replay will surface it as
// RawResponse{Payload: empty map} alongside the recorded error.
func (c *FileCassette) Save(adapterID, fingerprint string, req, resp any, recordedErr error) error {
	return c.SaveAt(adapterID, fingerprint, 0, req, resp, recordedErr)
}

// SaveAt is Save for the n-th (0-based) answer recorded for a fingerprint.
// Ordinal 0 is the classic file pair; n >= 1 is written beside it as
// <adapter>-<fingerprint>.<n>.{req,resp}.yaml with an informational
// `ordinal` field. See spec/cassette-format-v1.md, Repeated Requests.
func (c *FileCassette) SaveAt(adapterID, fingerprint string, n int, req, resp any, recordedErr error) error {
	now := time.Now().UTC().Format(time.RFC3339)
	if err := c.write(adapterID, fingerprint, n, "req", now, "", normalizePayload(req)); err != nil {
		return err
	}
	respErr := ""
	if recordedErr != nil {
		respErr = recordedErr.Error()
	}
	return c.write(adapterID, fingerprint, n, "resp", now, respErr, normalizePayload(resp))
}

// normalizePayload returns an empty map when v is nil so the encoded
// envelope never contains payload: null (which violates the v1 spec
// "payload required object" rule and breaks downstream decoders that
// expect an object). Non-nil values pass through untouched.
func normalizePayload(v any) any {
	if v == nil {
		return map[string]any{}
	}
	return v
}

func (c *FileCassette) write(adapterID, fingerprint string, n int, kind, recordedAt, recordedErr string, payload any) error {
	env := envelope{
		XRR:         "1",
		Adapter:     adapterID,
		Fingerprint: quotedScalar(fingerprint),
		RecordedAt:  recordedAt,
		Error:       recordedErr,
		Payload:     payload,
	}
	if n > 0 {
		env.Ordinal = n
	}
	// Encode to a node tree first so redaction can walk the generic
	// structure without knowing any adapter's concrete types. The
	// scrubbed tree is what gets marshalled — a secret never reaches
	// the byte slice, let alone the file.
	var node yaml.Node
	if err := node.Encode(env); err != nil {
		return fmt.Errorf("xrr: encode %s: %w", kind, err)
	}
	redactNode(&node, c.activeRedactor(), "")

	data, err := yaml.Marshal(&node)
	if err != nil {
		return fmt.Errorf("xrr: marshal %s: %w", kind, err)
	}
	return os.WriteFile(c.path(adapterID, fingerprint, n, kind), data, 0o644)
}

// path is the cassette file for the n-th answer of a fingerprint. Ordinal 0
// keeps the classic name; n >= 1 inserts ".<n>" before the kind.
func (c *FileCassette) path(adapterID, fingerprint string, n int, kind string) string {
	if n <= 0 {
		return filepath.Join(c.dir, fmt.Sprintf("%s-%s.%s.yaml", adapterID, fingerprint, kind))
	}
	return filepath.Join(c.dir, fmt.Sprintf("%s-%s.%d.%s.yaml", adapterID, fingerprint, n, kind))
}

// HasAt reports whether the n-th answer of a fingerprint exists (its resp
// file is present).
func (c *FileCassette) HasAt(adapterID, fingerprint string, n int) bool {
	_, err := os.Stat(c.path(adapterID, fingerprint, n, "resp"))
	return err == nil
}

// RemoveOrdinals deletes the ordinal >= 1 file pairs of a fingerprint, so a
// fresh recording of ordinal 0 does not leave answers of an older recording
// behind. The classic ordinal-0 pair is left to be overwritten.
func (c *FileCassette) RemoveOrdinals(adapterID, fingerprint string) error {
	for n := 1; c.HasAt(adapterID, fingerprint, n) || c.HasAt(adapterID, fingerprint, n+1); n++ {
		if err := c.RemoveAt(adapterID, fingerprint, n); err != nil {
			return err
		}
	}
	return nil
}

// RemoveAt deletes the file pair of the n-th answer of a fingerprint; a
// missing pair is not an error.
func (c *FileCassette) RemoveAt(adapterID, fingerprint string, n int) error {
	for _, kind := range []string{"req", "resp"} {
		if err := os.Remove(c.path(adapterID, fingerprint, n, kind)); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

// RedactPayload returns payload with the cassette's redaction policy
// applied, the same pass unary Save runs before writing. Streamed cassettes
// do not redact their payload maps themselves; adapters that save them call
// this first.
func (c *FileCassette) RedactPayload(payload map[string]any) map[string]any {
	var node yaml.Node
	if err := node.Encode(payload); err != nil {
		return payload
	}
	redactNode(&node, c.activeRedactor(), "")
	var out map[string]any
	if err := node.Decode(&out); err != nil {
		return payload
	}
	return out
}

// Load reads the req and resp files and unmarshals payloads into targets.
//
// The returned recordedErr is the error string from the resp envelope's
// optional "error" field. Empty string ⇒ the recording succeeded; callers
// should treat that as nil. A non-empty string means the original do()
// returned a non-nil error at record time and replay must re-emit one.
func (c *FileCassette) Load(adapterID, fingerprint string, reqTarget, respTarget any) (recordedErr string, err error) {
	return c.LoadAt(adapterID, fingerprint, 0, reqTarget, respTarget)
}

// LoadAt is Load for the n-th (0-based) answer recorded for a fingerprint.
func (c *FileCassette) LoadAt(adapterID, fingerprint string, n int, reqTarget, respTarget any) (recordedErr string, err error) {
	if _, err := c.read(adapterID, fingerprint, n, "req", reqTarget); err != nil {
		return "", err
	}
	return c.read(adapterID, fingerprint, n, "resp", respTarget)
}

func (c *FileCassette) read(adapterID, fingerprint string, n int, kind string, target any) (string, error) {
	data, err := os.ReadFile(c.path(adapterID, fingerprint, n, kind))
	if err != nil {
		if os.IsNotExist(err) {
			return "", ErrCassetteMiss
		}
		return "", fmt.Errorf("xrr: read %s: %w", kind, err)
	}

	// First pass: decode full envelope to extract payload node + error field.
	var raw map[string]yaml.Node
	if err := yaml.Unmarshal(data, &raw); err != nil {
		return "", fmt.Errorf("xrr: unmarshal envelope %s: %w", kind, err)
	}
	// A streamed cassette must never replay through the unary code path
	// (shape mismatch, distinct from a miss). Streamed pairs are read via
	// LoadStream instead.
	if _, streamed := raw["stream"]; streamed {
		return "", fmt.Errorf("xrr: streamed cassette in unary code path (%s): %w", kind, ErrShapeMismatch)
	}

	payloadNode, ok := raw["payload"]
	if !ok {
		return "", fmt.Errorf("xrr: missing payload in %s", kind)
	}

	// Second pass: decode payload node into target.
	if err := payloadNode.Decode(target); err != nil {
		return "", fmt.Errorf("xrr: decode payload %s: %w", kind, err)
	}

	// Pull recorded error string if present (resp only carries it; req
	// readers will get an empty string and ignore it).
	var recordedErr string
	if errNode, ok := raw["error"]; ok {
		_ = errNode.Decode(&recordedErr) // best effort; absent or non-string ⇒ ""
	}
	return recordedErr, nil
}
