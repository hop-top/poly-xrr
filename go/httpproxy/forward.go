package httpproxy

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"

	xhttp "hop.top/xrr/adapters/http"
)

// hopByHop headers are never forwarded or replayed (RFC 9110 7.6.1), plus
// the proxy-only ones.
var hopByHop = map[string]bool{
	"Connection": true, "Proxy-Connection": true, "Keep-Alive": true,
	"Proxy-Authenticate": true, "Proxy-Authorization": true, "Te": true,
	"Trailer": true, "Transfer-Encoding": true, "Upgrade": true,
}

// unsaved response headers: framing the proxy recomputes, and volatile ones.
var unsaved = map[string]bool{
	"Content-Length": true, "Content-Encoding": true, "Date": true,
}

// upstream sends the client's request to f.fwd and returns the response.
// Accept-Encoding is dropped so the transport negotiates (and decodes) gzip
// itself: cassettes hold readable bodies.
func (s *Server) upstream(ctx context.Context, f *inflight) (*http.Response, error) {
	out, err := http.NewRequestWithContext(ctx, f.r.Method, f.fwd.String(), bytes.NewReader(f.body))
	if err != nil {
		return nil, err
	}
	for k, vs := range f.r.Header {
		ck := http.CanonicalHeaderKey(k)
		if hopByHop[ck] || ck == "Accept-Encoding" || ck == "Content-Length" {
			continue
		}
		out.Header[ck] = append([]string(nil), vs...)
	}
	out.ContentLength = int64(len(f.body))
	return s.client.Do(out)
}

// passthrough forwards and relays; nothing is saved.
func (s *Server) passthrough(f *inflight) {
	resp, err := s.upstream(f.r.Context(), f)
	if err != nil {
		s.fail(f.w, f.ev, StatusUpstream, "upstream unreachable: "+err.Error())
		return
	}
	defer resp.Body.Close()
	copyHeaders(f.w.Header(), resp.Header)
	f.w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(flushWriter{f.w}, resp.Body)
	f.ev.Outcome, f.ev.Status = OutPassthrough, resp.StatusCode
	s.emit(f.ev)
}

// record forwards, saves the answer and relays it. An upstream that
// answered (any status, 4xx and 5xx included) is a recording; one that could
// not be reached is reported, not recorded, and gives its ordinal back.
func (s *Server) record(f *inflight) {
	resp, err := s.upstream(f.r.Context(), f)
	if err != nil {
		f.call.Abandon()
		s.fail(f.w, f.ev, StatusUpstream, "upstream unreachable: "+err.Error())
		return
	}
	defer resp.Body.Close()
	if strings.HasPrefix(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
		s.recordStream(f, resp)
		return
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		f.call.Abandon()
		s.fail(f.w, f.ev, StatusUpstream, "upstream body: "+err.Error())
		return
	}
	saved := &xhttp.Response{Status: resp.StatusCode, Headers: savedHeaders(resp.Header), Body: string(data)}
	if err := s.prepareSlot(f.call.Fingerprint, f.call.Ordinal); err == nil {
		err = f.call.Save(saved, nil)
		if err != nil {
			s.fail(f.w, f.ev, StatusUpstream, "save cassette: "+err.Error())
			return
		}
	} else {
		s.fail(f.w, f.ev, StatusUpstream, "clear stale cassette: "+err.Error())
		return
	}
	copyHeaders(f.w.Header(), resp.Header)
	f.w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	f.w.WriteHeader(resp.StatusCode)
	_, _ = f.w.Write(data)
	f.ev.Outcome, f.ev.Status = OutRecorded, resp.StatusCode
	s.emit(f.ev)
}

func copyHeaders(dst, src http.Header) {
	for k, vs := range src {
		ck := http.CanonicalHeaderKey(k)
		if hopByHop[ck] || ck == "Content-Length" {
			continue
		}
		dst[ck] = append([]string(nil), vs...)
	}
}

// savedHeaders is the response header set stored in a cassette.
func savedHeaders(h http.Header) map[string]string {
	out := map[string]string{}
	for k, vs := range h {
		ck := http.CanonicalHeaderKey(k)
		if hopByHop[ck] || unsaved[ck] {
			continue
		}
		out[ck] = strings.Join(vs, ", ")
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// flushWriter flushes after every write so relayed streams stay live.
type flushWriter struct{ w http.ResponseWriter }

func (f flushWriter) Write(p []byte) (int, error) {
	n, err := f.w.Write(p)
	if fl, ok := f.w.(http.Flusher); ok {
		fl.Flush()
	}
	return n, err
}
