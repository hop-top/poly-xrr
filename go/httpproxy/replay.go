package httpproxy

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	xrr "hop.top/xrr"
	xhttp "hop.top/xrr/adapters/http"
)

// replay answers from the cassette. Nothing is ever forwarded.
func (s *Server) replay(f *inflight) {
	fp := f.call.Fingerprint
	n, err := f.call.Resolve(func(n int) bool { return s.has(fp, n) })
	if err != nil {
		var me *xrr.MissError
		s.miss(f, errors.As(err, &me) && me.Exhausted)
		return
	}
	if s.hasUnary(fp, n) {
		s.replayUnary(f, n)
		return
	}
	s.replayStream(f, n)
}

func (s *Server) replayUnary(f *inflight, n int) {
	var reqPayload map[string]any
	var resp xhttp.Response
	recordedErr, err := s.cass.LoadAt(adapterHTTP, f.call.Fingerprint, n, &reqPayload, &resp)
	if err != nil {
		s.fail(f.w, f.ev, StatusUpstream, "load cassette: "+err.Error())
		return
	}
	if recordedErr != "" {
		s.fail(f.w, f.ev, StatusUpstream, "recorded transport error: "+recordedErr)
		return
	}
	status := resp.Status
	if status == 0 {
		status = http.StatusOK
	}
	setReplayHeaders(f.w.Header(), resp.Headers)
	f.w.Header().Set("Content-Length", strconv.Itoa(len(resp.Body)))
	f.w.WriteHeader(status)
	_, _ = f.w.Write([]byte(resp.Body))
	f.ev.Outcome, f.ev.Hit, f.ev.Status = OutReplayed, true, status
	s.emit(f.ev)
}

// setReplayHeaders writes recorded headers, skipping framing and redaction
// placeholders (a redacted Set-Cookie must not become a real cookie).
func setReplayHeaders(dst http.Header, saved map[string]string) {
	for k, v := range saved {
		ck := http.CanonicalHeaderKey(k)
		if hopByHop[ck] || ck == "Content-Length" || strings.HasPrefix(v, "<redacted:") {
			continue
		}
		dst.Set(ck, v)
	}
}

func (s *Server) replayStream(f *inflight, n int) {
	open := streamOpen(f.call.Fingerprint, n, nil)
	rep, err := s.sess.OpenStreamReplay(open)
	if err != nil {
		s.fail(f.w, f.ev, StatusUpstream, "load stream cassette: "+err.Error())
		return
	}
	status := http.StatusOK
	hdrs := map[string]string{}
	switch v := rep.RespPayload()["status"].(type) {
	case int:
		status = v
	case int64:
		status = int(v)
	case float64:
		status = int(v)
	}
	if m, ok := rep.RespPayload()["headers"].(map[string]any); ok {
		for k, v := range m {
			if sv, ok := v.(string); ok {
				hdrs[k] = sv
			}
		}
	}
	setReplayHeaders(f.w.Header(), hdrs)
	if f.w.Header().Get("Content-Type") == "" {
		f.w.Header().Set("Content-Type", "text/event-stream")
	}
	f.w.Header().Set("Cache-Control", "no-cache")
	f.w.WriteHeader(status)
	fl, _ := f.w.(http.Flusher)
	offsets := rep.RecvOffsets()
	keep := s.o.Timing == "keep"
	start := time.Now()
	for i := 0; ; i++ {
		frame, err := rep.Recv()
		if err != nil {
			break // terminal: end of stream (or recorded error, which ends it too)
		}
		if keep && i < len(offsets) && offsets[i] >= 0 {
			wait := time.Duration(offsets[i])*time.Millisecond - time.Since(start)
			if wait > 0 {
				select {
				case <-time.After(wait):
				case <-f.r.Context().Done():
					return
				}
			}
		}
		if _, err := f.w.Write(frame); err != nil {
			return
		}
		if fl != nil {
			fl.Flush()
		}
	}
	f.ev.Outcome, f.ev.Hit, f.ev.Status, f.ev.Stream = OutReplayed, true, status, true
	s.emit(f.ev)
}
