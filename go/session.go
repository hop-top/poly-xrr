package xrr

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// FileSession dispatches record/replay/passthrough via a Cassette.
type FileSession struct {
	mode     Mode
	cassette *FileCassette

	// Streamed-open occurrence counters: one session object is one
	// counter domain, keyed by adapter id + canonical identity. See
	// stream_session.go.
	streamMu sync.Mutex
	streamN  map[string]int

	// streamScrub is the frame-level scrub hook, nil by default (frames
	// record and replay verbatim). See stream_scrub.go.
	streamScrub StreamScrubFunc

	// normalize rewrites a request before it is fingerprinted, in every
	// mode; nil means the request is used as given. See NormalizeRequest.
	normalize func(Request) Request

	// Per-fingerprint request ordinals, keyed by adapter id + fingerprint:
	// one session object is one counter domain, consumed identically in
	// record and replay. See Begin.
	ordMu         sync.Mutex
	ordN          map[string]int
	strictRepeats bool
}

// SessionOption configures a FileSession at construction.
type SessionOption func(*FileSession)

// NormalizeRequest installs a hook that rewrites every request before it is
// fingerprinted, so a caller can drop or rewrite volatile parts (timestamps,
// ids, nonces) and still hit the cassette.
//
// The hook runs first in every mode: record, replay and passthrough. In
// record mode the NORMALISED request is the one saved to the cassette (the
// request file shows exactly what the fingerprint was computed from, and a
// volatile or secret part the hook removes never reaches disk). Redaction
// still runs on that saved request and never feeds back into the
// fingerprint. The hook must be pure and deterministic: the same hook must
// be installed when recording and when replaying, or fingerprints diverge.
// It may return the request it was given. It must not return nil.
func NormalizeRequest(fn func(Request) Request) SessionOption {
	return func(s *FileSession) { s.normalize = fn }
}

// StrictRepeats makes replay treat a request asked for more times than it
// was recorded as a cassette miss (a *MissError with Exhausted set). By
// default the last recorded answer is repeated, which keeps single-answer
// cassettes replaying any number of times as they always have.
func StrictRepeats() SessionOption {
	return func(s *FileSession) { s.strictRepeats = true }
}

// NewSession creates a FileSession with the given mode and cassette.
func NewSession(mode Mode, cassette *FileCassette, opts ...SessionOption) *FileSession {
	s := &FileSession{mode: mode, cassette: cassette}
	for _, o := range opts {
		o(s)
	}
	return s
}

// normalized applies the normalisation hook, if any.
func (s *FileSession) normalized(req Request) (Request, error) {
	if s.normalize == nil {
		return req, nil
	}
	out := s.normalize(req)
	if out == nil {
		return nil, errors.New("xrr: normalizer returned a nil request")
	}
	return out, nil
}

// Mode returns the session mode. Streaming adapters dispatch on it to pick
// the record, replay, or passthrough path at stream open.
func (s *FileSession) Mode() Mode { return s.mode }

// RawResponse wraps a replayed payload when the adapter type is unknown.
type RawResponse struct {
	adapterID_ string
	Payload    map[string]any
}

func (r *RawResponse) AdapterID() string { return r.adapterID_ }

// Record executes one interaction according to the session mode.
//
//   - record:      calls do(), saves req+resp+err to cassette, returns
//     (resp, err) verbatim. A non-nil err from do() is
//     persisted as the resp envelope's "error" field and is
//     also returned to the caller, so error semantics are
//     preserved across record sessions. Save failures take
//     precedence over the recorded error.
//   - replay:      loads from cassette, returns (RawResponse, replayedErr)
//     where replayedErr is errors.New(envelope.error) when
//     the recording captured a failure, else nil. do() is
//     NOT called.
//   - passthrough: calls do(), never touches cassette.
func (s *FileSession) Record(
	_ context.Context,
	adapter Adapter,
	req Request,
	do func() (Response, error),
) (Response, error) {
	if s.mode == ModePassthrough {
		// Passthrough never fingerprints (and so never counts ordinals);
		// the hook still runs so its effects are the same in every mode.
		if _, err := s.normalized(req); err != nil {
			return nil, err
		}
		return do()
	}
	call, err := s.Begin(adapter, req)
	if err != nil {
		return nil, err
	}
	switch s.mode {
	case ModeRecord:
		return s.record(call, do)
	case ModeReplay:
		return s.replay(call)
	default:
		return nil, fmt.Errorf("xrr: unknown mode %q", s.mode)
	}
}

// Close is a no-op for FileSession.
func (s *FileSession) Close() error { return nil }

// MissError is a cassette miss that carries the request's identity. It
// satisfies errors.Is(err, ErrCassetteMiss). Exhausted is set when the
// fingerprint was recorded but asked for more times than it has answers
// (only reported under StrictRepeats).
type MissError struct {
	AdapterID   string
	Fingerprint string
	Ordinal     int // 0-based ordinal of the request that missed
	Exhausted   bool
}

func (e *MissError) Error() string {
	if e.Exhausted {
		return fmt.Sprintf("xrr: cassette miss: %s %s requested %d time(s), fewer answers recorded",
			e.AdapterID, e.Fingerprint, e.Ordinal+1)
	}
	return fmt.Sprintf("xrr: cassette miss: %s %s ordinal %d", e.AdapterID, e.Fingerprint, e.Ordinal)
}

// Is makes errors.Is(err, ErrCassetteMiss) match.
func (e *MissError) Is(target error) bool { return target == ErrCassetteMiss }

// Call is one request in flight: normalised, fingerprinted, and numbered
// among the requests of the same fingerprint in this session. Adapters with
// their own transport (an HTTP proxy) use Call directly; Record wraps it.
type Call struct {
	s *FileSession
	// Adapter is the adapter the call was begun with.
	Adapter Adapter
	// Request is the NORMALISED request: what was fingerprinted and what a
	// recording saves.
	Request Request
	// Fingerprint is the adapter's fingerprint of Request.
	Fingerprint string
	// Ordinal is the 0-based count of earlier calls with the same adapter
	// and fingerprint in this session.
	Ordinal int
}

// Begin normalises req, fingerprints it, and takes the next ordinal for
// that fingerprint. Ordinals are counted identically in record, replay and
// passthrough, so the n-th identical request of a replay session is served
// the n-th answer of the recording. Concurrent identical requests get
// ordinals in Begin order; sequence them if the order matters.
func (s *FileSession) Begin(adapter Adapter, req Request) (*Call, error) {
	req, err := s.normalized(req)
	if err != nil {
		return nil, err
	}
	fp, err := adapter.Fingerprint(req)
	if err != nil {
		return nil, fmt.Errorf("xrr: fingerprint: %w", err)
	}
	key := adapter.ID() + "\x00" + fp
	s.ordMu.Lock()
	if s.ordN == nil {
		s.ordN = make(map[string]int)
	}
	n := s.ordN[key]
	s.ordN[key] = n + 1
	s.ordMu.Unlock()
	return &Call{s: s, Adapter: adapter, Request: req, Fingerprint: fp, Ordinal: n}, nil
}

// Save persists the answer to this call (record mode). The first answer of
// a fingerprint in a session (ordinal 0) first clears answers an earlier
// recording left at higher ordinals.
func (c *Call) Save(resp Response, recordedErr error) error {
	if c.Ordinal == 0 {
		if err := c.s.cassette.RemoveOrdinals(c.Adapter.ID(), c.Fingerprint); err != nil {
			return err
		}
	}
	return c.s.cassette.SaveAt(c.Adapter.ID(), c.Fingerprint, c.Ordinal, c.Request, resp, recordedErr)
}

// Abandon gives the call's ordinal back when no answer was obtained (the
// upstream was unreachable, so nothing was saved), so the next attempt is
// numbered as this one was. A no-op when later calls already took ordinals.
func (c *Call) Abandon() {
	key := c.Adapter.ID() + "\x00" + c.Fingerprint
	c.s.ordMu.Lock()
	defer c.s.ordMu.Unlock()
	if c.s.ordN[key] == c.Ordinal+1 {
		c.s.ordN[key] = c.Ordinal
	}
}

// Resolve picks the recorded ordinal that answers this call, given a probe
// reporting which ordinals exist. The call's own ordinal when recorded;
// otherwise, unless StrictRepeats, the highest recorded ordinal below it
// (the last answer repeats); otherwise a miss. Missing ordinal 0 is always
// a plain ErrCassetteMiss.
func (c *Call) Resolve(has func(n int) bool) (int, error) {
	if has(c.Ordinal) {
		return c.Ordinal, nil
	}
	for j := c.Ordinal - 1; j >= 0; j-- {
		if has(j) {
			if c.s.strictRepeats {
				return 0, &MissError{AdapterID: c.Adapter.ID(), Fingerprint: c.Fingerprint, Ordinal: c.Ordinal, Exhausted: true}
			}
			return j, nil
		}
	}
	return 0, ErrCassetteMiss
}

func (s *FileSession) record(c *Call, do func() (Response, error)) (Response, error) {
	resp, doErr := do()
	// Even when do() failed, persist the interaction so replay can re-emit
	// the same error shape.
	if saveErr := c.Save(resp, doErr); saveErr != nil {
		return nil, fmt.Errorf("xrr: save: %w", saveErr)
	}
	return resp, doErr
}

func (s *FileSession) replay(c *Call) (Response, error) {
	id := c.Adapter.ID()
	n, err := c.Resolve(func(n int) bool { return s.cassette.HasAt(id, c.Fingerprint, n) })
	if err != nil {
		return nil, err // preserves ErrCassetteMiss
	}
	var reqPayload, respPayload map[string]any
	recordedErr, err := s.cassette.LoadAt(id, c.Fingerprint, n, &reqPayload, &respPayload)
	if err != nil {
		return nil, err
	}
	raw := &RawResponse{adapterID_: id, Payload: respPayload}
	if recordedErr != "" {
		return raw, errors.New(recordedErr)
	}
	return raw, nil
}
