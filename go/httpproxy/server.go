package httpproxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	xrr "hop.top/xrr"
	xhttp "hop.top/xrr/adapters/http"
)

// Outcomes of one proxied request (Event.Outcome).
const (
	OutRecorded    = "recorded"    // forwarded upstream, answer saved
	OutReplayed    = "replayed"    // answered from the cassette
	OutPassthrough = "passthrough" // forwarded, nothing saved
	OutMiss        = "miss"        // replay found no (more) answer
	OutRefused     = "refused"     // CONNECT, or a host not allowed
	OutError       = "error"       // upstream unreachable, save failed, bad cassette
)

// HTTP statuses the proxy itself answers with. They carry an
// X-Xrr-Outcome header and a JSON body.
const (
	StatusMiss     = http.StatusFailedDependency // 424: no recorded answer
	StatusRefused  = http.StatusForbidden        // 403: CONNECT or host not allowed
	StatusUpstream = http.StatusBadGateway       // 502: upstream unreachable / bad cassette
)

// Options configures a Server.
type Options struct {
	Mode      xrr.Mode
	Cassettes string // cassette directory (must exist)
	// Upstream is the base URL the reverse proxy forwards to in record and
	// passthrough mode. Never contacted in replay.
	Upstream string
	// Hosts are globs of hosts the forward proxy may forward to (record and
	// passthrough). Non-empty Hosts also refuse every other forward-proxy
	// host in replay. Empty: forward-proxy requests are refused unless the
	// mode is replay (which forwards nothing).
	Hosts  []string
	Routes []Route
	// Timing is "drop" (default: replay streams as fast as the client reads)
	// or "keep" (replay waits out the recorded gaps).
	Timing string
	// Strict makes a request asked for more times than it was recorded a
	// miss; otherwise the last answer repeats.
	Strict bool
	// Log receives one JSON line per request (Event). Optional.
	Log io.Writer
	// OnEvent is called with every Event. Optional.
	OnEvent func(Event)
	// Client forwards requests upstream. Default: no proxy, no redirects.
	Client *http.Client
}

// Event is one proxied request, as written to the request log.
type Event struct {
	Time        string `json:"time"`
	Route       string `json:"route"`
	Method      string `json:"method"`
	Host        string `json:"host,omitempty"`
	Path        string `json:"path"`
	Key         string `json:"key,omitempty"`
	Fingerprint string `json:"fingerprint,omitempty"`
	Ordinal     int    `json:"ordinal"`
	Outcome     string `json:"outcome"`
	Hit         bool   `json:"hit"`
	Status      int    `json:"status,omitempty"`
	Stream      bool   `json:"stream,omitempty"`
	Detail      string `json:"detail,omitempty"`
	// Miss is set on a miss: the same detail as the miss body's "xrr" object.
	Miss *MissDetail `json:"miss,omitempty"`
}

// Server is the record/replay HTTP proxy. It is an http.Handler.
type Server struct {
	o       Options
	rules   *Rules
	sess    *xrr.FileSession
	cass    *xrr.FileCassette
	adapter *xhttp.Adapter
	up      *url.URL
	hosts   []*regexp.Regexp
	client  *http.Client
	srv     *http.Server
	logMu   sync.Mutex
	hostHdr bool // some route keys on the Host header
}

// New validates options and builds a Server.
func New(o Options) (*Server, error) {
	switch o.Mode {
	case xrr.ModeRecord, xrr.ModeReplay, xrr.ModePassthrough:
	default:
		return nil, fmt.Errorf("httpproxy: invalid mode %q", o.Mode)
	}
	switch o.Timing {
	case "", "drop", "keep":
	default:
		return nil, fmt.Errorf("httpproxy: invalid timing %q (want drop|keep)", o.Timing)
	}
	rules, err := NewRules(o.Routes)
	if err != nil {
		return nil, err
	}
	s := &Server{o: o, rules: rules, adapter: xhttp.NewAdapter()}
	if o.Upstream != "" {
		if s.up, err = url.Parse(o.Upstream); err != nil || s.up.Host == "" || (s.up.Scheme != "http" && s.up.Scheme != "https") {
			return nil, fmt.Errorf("httpproxy: upstream %q: want an http(s) base URL", o.Upstream)
		}
	}
	for _, h := range o.Hosts {
		re, err := compileGlob(h)
		if err != nil {
			return nil, fmt.Errorf("httpproxy: host %q: %w", h, err)
		}
		s.hosts = append(s.hosts, re)
	}
	for _, rt := range o.Routes {
		for _, h := range rt.Headers {
			if strings.EqualFold(h, "host") {
				s.hostHdr = true
			}
		}
	}
	s.cass = xrr.NewFileCassette(o.Cassettes)
	opts := []xrr.SessionOption{xrr.NormalizeRequest(rules.Normalizer())}
	if o.Strict {
		opts = append(opts, xrr.StrictRepeats())
	}
	s.sess = xrr.NewSession(o.Mode, s.cass, opts...)
	s.client = o.Client
	if s.client == nil {
		s.client = &http.Client{
			Transport: &http.Transport{Proxy: nil},
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	return s, nil
}

// Serve answers requests on ln until Shutdown or a listener error.
func (s *Server) Serve(ln net.Listener) error {
	s.srv = &http.Server{Handler: s, ReadHeaderTimeout: 30 * time.Second}
	err := s.srv.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Shutdown stops the listener and waits for in-flight requests.
func (s *Server) Shutdown(ctx context.Context) error {
	if s.srv == nil {
		return nil
	}
	return s.srv.Shutdown(ctx)
}

// hostAllowed reports whether the forward proxy may serve host.
func (s *Server) hostAllowed(u *url.URL) bool {
	if len(s.hosts) == 0 {
		return s.o.Mode == xrr.ModeReplay
	}
	for _, re := range s.hosts {
		if globMatch(re, u.Host) || globMatch(re, u.Hostname()) {
			return true
		}
	}
	return false
}

// inflight is everything known about one request while it is served.
type inflight struct {
	w     http.ResponseWriter
	r     *http.Request
	body  []byte
	fwd   *url.URL // where a forward goes
	req   *xhttp.Request
	call  *xrr.Call
	ev    Event
	key   string
	start time.Time
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ev := Event{Time: time.Now().UTC().Format(time.RFC3339Nano), Method: r.Method, Route: DefaultRoute, Path: r.URL.RequestURI()}
	if r.Method == http.MethodConnect {
		ev.Host = r.Host
		s.refuse(w, ev, "CONNECT refused: HTTPS through a proxy needs interception with a local CA, which xrr does not do; point the client at the reverse proxy base URL, or use plain http")
		return
	}
	var ident, fwd *url.URL
	if r.URL.IsAbs() { // forward proxy request
		ident, fwd = r.URL, r.URL
		ev.Host = r.URL.Host
		if !s.hostAllowed(r.URL) {
			s.refuse(w, ev, fmt.Sprintf("host %q is not allowed (set the hosts list to forward to it)", r.URL.Host))
			return
		}
	} else { // reverse proxy request
		identHost := "xrr.invalid"
		fwd = &url.URL{Scheme: "http", Host: identHost, Path: r.URL.Path, RawQuery: r.URL.RawQuery}
		if s.up != nil {
			identHost = s.up.Host
			fwd = &url.URL{Scheme: s.up.Scheme, Host: s.up.Host, RawQuery: r.URL.RawQuery,
				Path: strings.TrimSuffix(s.up.Path, "/") + r.URL.Path}
		}
		ident = &url.URL{Scheme: "http", Host: identHost, Path: r.URL.Path, RawQuery: r.URL.RawQuery}
		ev.Host = identHost
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<20))
	if err != nil {
		s.fail(w, ev, http.StatusBadRequest, "read request body: "+err.Error())
		return
	}
	req := &xhttp.Request{Method: r.Method, URL: ident.String(), Headers: flatten(r.Header), Body: string(body)}
	if s.hostHdr {
		req.Headers["Host"] = r.Host
	}
	res := s.rules.Resolve(req)
	ev.Route, ev.Key = res.Route, Display(res.Key)
	if !res.Active {
		ev.Key = ""
	}
	call, err := s.sess.Begin(s.adapter, req)
	if err != nil {
		s.fail(w, ev, http.StatusInternalServerError, err.Error())
		return
	}
	ev.Fingerprint, ev.Ordinal = call.Fingerprint, call.Ordinal
	f := &inflight{w: w, r: r, body: body, fwd: fwd, req: req, call: call, ev: ev, key: res.Key, start: time.Now()}
	switch s.o.Mode {
	case xrr.ModeReplay:
		s.replay(f)
	case xrr.ModeRecord:
		s.record(f)
	default:
		s.passthrough(f)
	}
}

// emit writes the request log line and notifies OnEvent.
func (s *Server) emit(ev Event) {
	if s.o.Log != nil {
		if b, err := json.Marshal(ev); err == nil {
			s.logMu.Lock()
			_, _ = s.o.Log.Write(append(b, '\n'))
			s.logMu.Unlock()
		}
	}
	if s.o.OnEvent != nil {
		s.o.OnEvent(ev)
	}
}

// writeJSON answers with a proxy-made JSON body.
func writeJSON(w http.ResponseWriter, status int, outcome string, v any) {
	b, _ := json.Marshal(v)
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("X-Xrr-Outcome", outcome)
	h.Set("Content-Length", fmt.Sprint(len(b)))
	w.WriteHeader(status)
	_, _ = w.Write(b)
}

type errBody struct {
	Error struct {
		Message string `json:"message"`
		Type    string `json:"type"`
		Code    string `json:"code"`
	} `json:"error"`
	XRR any `json:"xrr,omitempty"`
}

func mkErr(msg, typ, code string, detail any) errBody {
	var b errBody
	b.Error.Message, b.Error.Type, b.Error.Code, b.XRR = msg, typ, code, detail
	return b
}

func (s *Server) refuse(w http.ResponseWriter, ev Event, msg string) {
	ev.Outcome, ev.Status, ev.Detail = OutRefused, StatusRefused, msg
	s.emit(ev)
	writeJSON(w, StatusRefused, OutRefused, mkErr("xrr: "+msg, "xrr_refused", "refused", nil))
}

func (s *Server) fail(w http.ResponseWriter, ev Event, status int, msg string) {
	ev.Outcome, ev.Status, ev.Detail = OutError, status, msg
	s.emit(ev)
	writeJSON(w, status, OutError, mkErr("xrr: "+msg, "xrr_error", "error", nil))
}

// flatten reduces header values to one string per canonical name.
func flatten(h http.Header) map[string]string {
	out := make(map[string]string, len(h))
	for k, vs := range h {
		out[http.CanonicalHeaderKey(k)] = strings.Join(vs, ", ")
	}
	return out
}
