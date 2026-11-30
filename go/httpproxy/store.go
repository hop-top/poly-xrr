package httpproxy

import (
	xrr "hop.top/xrr"
)

// An answer to the n-th request of a fingerprint is either a unary pair
// (adapter "http", ordinal files per spec/cassette-format-v1.md) or, for a
// server-sent-events answer, a streamed pair (adapter "sse") addressed by
// the streaming fingerprint of {http: <fingerprint>, ordinal: n}. Both kinds
// share one ordinal sequence per fingerprint.

const (
	adapterHTTP = "http"
	adapterSSE  = "sse"
)

func streamOpen(fp string, n int, payload map[string]any) xrr.StreamOpen {
	return xrr.StreamOpen{
		AdapterID: adapterSSE,
		Type:      xrr.StreamServer,
		Identity:  map[string]any{"http": fp, "ordinal": n},
		Payload:   payload,
		// Events are text: saved readable unless not valid UTF-8.
		TextFrames: true,
	}
}

// SSEFingerprint is the fingerprint (and file name part) of the streamed
// answer at ordinal n of the request with HTTP fingerprint fp.
func SSEFingerprint(fp string, n int) string {
	sfp, _ := xrr.StreamFingerprint(streamOpen(fp, n, nil), -1)
	return sfp
}

func (s *Server) hasUnary(fp string, n int) bool { return s.cass.HasAt(adapterHTTP, fp, n) }
func (s *Server) hasStream(fp string, n int) bool {
	return s.cass.HasAt(adapterSSE, SSEFingerprint(fp, n), 0)
}

// has reports whether any answer is recorded at ordinal n.
func (s *Server) has(fp string, n int) bool { return s.hasUnary(fp, n) || s.hasStream(fp, n) }

// prepareSlot clears what an earlier recording left at ordinal n of fp, of
// either kind, so exactly one answer lives there; at ordinal 0 it also clears
// every higher ordinal, so a re-recording never mixes generations.
func (s *Server) prepareSlot(fp string, n int) error {
	if n == 0 {
		for k := 1; s.has(fp, k) || s.has(fp, k+1); k++ {
			if err := s.removeSlot(fp, k); err != nil {
				return err
			}
		}
	}
	return s.removeSlot(fp, n)
}

func (s *Server) removeSlot(fp string, n int) error {
	if err := s.cass.RemoveAt(adapterHTTP, fp, n); err != nil {
		return err
	}
	return s.cass.RemoveAt(adapterSSE, SSEFingerprint(fp, n), 0)
}
