package httpproxy

import (
	"bufio"
	"io"
	"net/http"
	"strings"

	xhttp "hop.top/xrr/adapters/http"
)

// recordStream relays a server-sent-events response event by event while
// recording each event as one frame of a streamed cassette pair. One frame
// is the event's raw bytes up to and including its terminating blank line,
// so replay is byte-faithful. The pair is written when the stream ends.
func (s *Server) recordStream(f *inflight, resp *http.Response) {
	fp, n := f.call.Fingerprint, f.call.Ordinal
	if err := s.prepareSlot(fp, n); err != nil {
		s.fail(f.w, f.ev, StatusUpstream, "clear stale cassette: "+err.Error())
		return
	}
	nr := f.call.Request.(*xhttp.Request)
	payload := s.cass.RedactPayload(map[string]any{
		"method":           nr.Method,
		"url":              nr.URL,
		"headers":          toAny(nr.Headers),
		"body":             nr.Body,
		"http_fingerprint": fp,
		"ordinal":          n,
	})
	rec, err := s.sess.OpenStreamRecord(streamOpen(fp, n, payload))
	if err != nil {
		s.fail(f.w, f.ev, StatusUpstream, "open stream recording: "+err.Error())
		return
	}
	copyHeaders(f.w.Header(), resp.Header)
	f.w.WriteHeader(resp.StatusCode)
	fl, _ := f.w.(http.Flusher)

	rd := bufio.NewReader(resp.Body)
	var block []byte
	var readErr error
	flush := func() {
		if len(block) == 0 {
			return
		}
		rec.RecordRecv(block)
		if _, err := f.w.Write(block); err == nil && fl != nil {
			fl.Flush()
		}
		block = nil
	}
	for {
		line, err := rd.ReadBytes('\n')
		block = append(block, line...)
		if len(strings.TrimRight(string(line), "\r\n")) == 0 && len(line) > 0 {
			flush() // blank line ends an event
		}
		if err != nil {
			if err != io.EOF {
				readErr = err
			}
			flush() // trailing partial event, if any
			break
		}
	}
	respPayload := s.cass.RedactPayload(map[string]any{
		"status":  resp.StatusCode,
		"headers": toAny(savedHeaders(resp.Header)),
	})
	if err := rec.Finish(respPayload, readErr); err != nil {
		f.ev.Detail = "save stream: " + err.Error()
		f.ev.Outcome, f.ev.Status, f.ev.Stream = OutError, resp.StatusCode, true
		s.emit(f.ev)
		return
	}
	f.ev.Outcome, f.ev.Status, f.ev.Stream = OutRecorded, resp.StatusCode, true
	if readErr != nil {
		f.ev.Detail = "upstream stream ended with error: " + readErr.Error()
	}
	s.emit(f.ev)
}

func toAny(m map[string]string) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
