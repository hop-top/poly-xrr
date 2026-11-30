package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const secret = "hunter2-very-secret-header-value"

// fakeUpstream answers every request with `answer-<n>` and counts hits.
func fakeUpstream(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var n atomic.Int64
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		fmt.Fprintf(w, "answer-%d for %s %s", n.Add(1), r.URL.Path, b)
	}))
	t.Cleanup(s.Close)
	return s, &n
}

const keyedConfig = `
http:
  routes:
    - name: chat
      path: /v1/chat
      headers: [Authorization]
      body:
        key:
          - {name: marker, pointer: /m, regex: 'C-(\d+)'}
          - {name: turns, count: /msgs, where: {field: role, equals: assistant}}
`

func writeCfg(t *testing.T, dir, body string) string {
	t.Helper()
	p := filepath.Join(dir, ".xrr.yaml")
	require.NoError(t, os.WriteFile(p, []byte(body), 0o644))
	return p
}

// startServe runs `xrr http serve` and returns its first stdout line parsed,
// plus a stop function that sends SIGTERM and returns (exit code, stderr).
func startServe(t *testing.T, dir string, args ...string) (map[string]string, func() (int, string)) {
	t.Helper()
	cmd := exec.Command(xrrBin, append([]string{"http", "serve"}, args...)...)
	cmd.Dir = dir
	cmd.Env = []string{"PATH=" + sysPath, "HOME=" + t.TempDir()}
	var se bytes.Buffer
	cmd.Stderr = &se
	out, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	line, err := bufio.NewReader(out).ReadString('\n')
	require.NoError(t, err, se.String())
	var info map[string]string
	require.NoError(t, json.Unmarshal([]byte(line), &info), line)
	stop := func() (int, string) {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		err := cmd.Wait()
		code := 0
		if ee, ok := err.(*exec.ExitError); ok {
			code = ee.ExitCode()
		}
		return code, se.String()
	}
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	return info, stop
}

func httpDo(t *testing.T, method, u, body string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(method, u, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+secret)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// requireSignals skips tests that stop `serve` with SIGTERM, which Windows
// cannot deliver to a child process.
func requireSignals(t *testing.T) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("stops serve with SIGTERM")
	}
}

func TestServe_Port0LineRecordReplayLogAndReport(t *testing.T) {
	requireSignals(t)
	up, hits := fakeUpstream(t)
	work := t.TempDir()
	writeCfg(t, work, keyedConfig)
	cass := filepath.Join(work, "cass")
	reqLog := filepath.Join(work, "req.jsonl")

	info, stop := startServe(t, work, "--mode", "record", "--cassettes", cass, "--upstream", up.URL)
	assert.Regexp(t, `^127\.0\.0\.1:\d+$`, info["listen"], "loopback, a bound port")
	assert.Equal(t, "http://"+info["listen"], info["url"])
	assert.Equal(t, "record", info["mode"])
	body := `{"m":"go C-5 go","msgs":[{"role":"user"}],"id":"volatile-1"}`
	s, b1 := httpDo(t, "POST", info["url"]+"/v1/chat", body)
	assert.Equal(t, 200, s)
	code, stderr := stop()
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stderr, "recorded")
	assert.Equal(t, int64(1), hits.Load())

	report := filepath.Join(work, "report.json")
	info, stop = startServe(t, work, "--mode", "replay", "--cassettes", cass, "--request-log", reqLog, "--report-file", report)
	_, b2 := httpDo(t, "POST", info["url"]+"/v1/chat", `{"id":"volatile-2","msgs":[{"role":"user"}],"m":"go C-5 go"}`)
	assert.Equal(t, b1, b2, "volatile fields and key order do not matter")
	s, missBody := httpDo(t, "POST", info["url"]+"/v1/chat", `{"m":"C-6","msgs":[]}`)
	assert.Equal(t, 424, s)
	code, stderr = stop()
	assert.Equal(t, exitViolation, code, "a miss fails the run")
	assert.Contains(t, stderr, "miss: POST")
	assert.Equal(t, int64(1), hits.Load(), "replay never reaches the upstream")

	lines := readLines(t, reqLog)
	require.Len(t, lines, 2)
	assert.Contains(t, lines[0], `"outcome":"replayed"`)
	assert.Contains(t, lines[1], `"outcome":"miss"`)

	// The miss detail of the 424 body is on the log line and in the report.
	var mb struct{ XRR json.RawMessage }
	require.NoError(t, json.Unmarshal([]byte(missBody), &mb))
	var line struct{ Miss json.RawMessage }
	require.NoError(t, json.Unmarshal([]byte(lines[1]), &line))
	assert.JSONEq(t, string(mb.XRR), string(line.Miss), "log line detail == 424 body detail")
	rb, err := os.ReadFile(report)
	require.NoError(t, err)
	var rep struct {
		Calls []struct {
			Outcome, Fingerprint string
			Miss                 json.RawMessage
		}
	}
	require.NoError(t, json.Unmarshal(rb, &rep))
	require.Len(t, rep.Calls, 2)
	assert.Empty(t, rep.Calls[0].Miss, "a replayed call has no miss detail")
	assert.Equal(t, "miss", rep.Calls[1].Outcome)
	assert.JSONEq(t, string(mb.XRR), string(rep.Calls[1].Miss), "report detail == 424 body detail")
	var rm struct {
		Nearest []struct{ Fingerprint string }
	}
	require.NoError(t, json.Unmarshal(rep.Calls[1].Miss, &rm))
	assert.Len(t, rm.Nearest, 1, "the recorded C-5 request is the nearest")
	assert.Contains(t, stderr, "miss detail", "the text report says where the detail is")
	assert.Contains(t, stderr, "--report-file")

	for name, text := range map[string]string{"log": strings.Join(lines, "\n"), "miss": missBody, "report": stderr, "report file": string(rb), "cassettes": dirText(t, cass)} {
		assert.NotContains(t, text, secret, name)
	}
}

func readLines(t *testing.T, p string) []string {
	t.Helper()
	b, err := os.ReadFile(p)
	require.NoError(t, err)
	return strings.Split(strings.TrimSpace(string(b)), "\n")
}

func dirText(t *testing.T, dir string) string {
	t.Helper()
	var sb strings.Builder
	es, _ := os.ReadDir(dir)
	for _, e := range es {
		b, _ := os.ReadFile(filepath.Join(dir, e.Name()))
		sb.Write(b)
	}
	return sb.String()
}

func TestServe_UsageErrors(t *testing.T) {
	work := t.TempDir()
	for name, args := range map[string][]string{
		"record needs a target": {"http", "serve", "--mode", "record", "--cassettes", filepath.Join(work, "c")},
		"bad timing":            {"http", "serve", "--timing", "fast"},
		"bad listen":            {"http", "serve", "--listen", "nope"},
		"unknown command":       {"http", "frob"},
		"no command":            {"http"},
		"replay without dir":    {"http", "serve", "--cassettes", filepath.Join(work, "missing")},
	} {
		t.Run(name, func(t *testing.T) {
			r := xrrRunSpec(t, runSpec{path: sysPath, dir: work}, args...)
			assert.Equal(t, exitUsage, r.code, r.stderr)
		})
	}
}

func TestFingerprint_StdinFileAndAuthoredCassetteReplays(t *testing.T) {
	requireSignals(t)
	work := t.TempDir()
	writeCfg(t, work, keyedConfig)
	reqDoc := fmt.Sprintf(`
method: POST
url: /v1/chat
headers: {Authorization: "Bearer %s"}
body: '{"m":"go C-9 go","msgs":[{"role":"assistant"},{"role":"user"}],"seed":4}'
`, secret)
	r := xrrRunSpec(t, runSpec{stdin: strings.NewReader(reqDoc), path: sysPath, dir: work}, "http", "fingerprint")
	require.Equal(t, 0, r.code, r.stderr)
	var out struct {
		Route, Key, Fingerprint string
		Files                   map[string]string
		StreamFiles             map[string]string `json:"stream_files"`
	}
	require.NoError(t, json.Unmarshal([]byte(r.stdout), &out), r.stdout)
	assert.Equal(t, "chat", out.Route)
	assert.Regexp(t, `^[0-9a-f]{8}$`, out.Fingerprint)
	assert.Contains(t, out.Key, `"marker":"9"`)
	assert.Contains(t, out.Key, `"turns":1`)
	assert.Equal(t, "http-"+out.Fingerprint+".req.yaml", out.Files["req"])
	assert.NotContains(t, r.stdout, secret, "header values appear as digests only")
	assert.Contains(t, r.stdout, "sha256:")

	// same request from a file, --field, --ordinal
	f := filepath.Join(work, "req.yaml")
	require.NoError(t, os.WriteFile(f, []byte(reqDoc), 0o644))
	r2 := xrrRunSpec(t, runSpec{path: sysPath, dir: work}, "http", "fingerprint", "--field", "fingerprint", f)
	assert.Equal(t, out.Fingerprint+"\n", r2.stdout)
	r3 := xrrRunSpec(t, runSpec{path: sysPath, dir: work}, "http", "fingerprint", "--ordinal", "2", f)
	assert.Contains(t, r3.stdout, "http-"+out.Fingerprint+".2.resp.yaml")

	// Author the two files by hand, then replay them through the server.
	cass := filepath.Join(work, "authored")
	require.NoError(t, os.MkdirAll(cass, 0o755))
	writeFile(t, filepath.Join(cass, out.Files["req"]), "xrr: \"1\"\nadapter: http\nfingerprint: \""+out.Fingerprint+"\"\nrecorded_at: \"2026-01-01T00:00:00Z\"\npayload: {}\n")
	writeFile(t, filepath.Join(cass, out.Files["resp"]), "xrr: \"1\"\nadapter: http\nfingerprint: \""+out.Fingerprint+"\"\nrecorded_at: \"2026-01-01T00:00:00Z\"\npayload:\n  status: 200\n  body: scripted-final\n")
	info, stop := startServe(t, work, "--mode", "replay", "--cassettes", cass)
	s, b := httpDo(t, "POST", info["url"]+"/v1/chat", `{"seed":99,"msgs":[{"role":"assistant"}],"m":"C-9"}`)
	assert.Equal(t, 200, s)
	assert.Equal(t, "scripted-final", b)
	code, _ := stop()
	assert.Equal(t, 0, code)
}

func TestFingerprint_BadInputs(t *testing.T) {
	work := t.TempDir()
	for name, in := range map[string]string{"empty": "", "no url": "method: GET\n", "unknown key": "method: GET\nurl: /x\nbogus: 1\n"} {
		t.Run(name, func(t *testing.T) {
			r := xrrRunSpec(t, runSpec{stdin: strings.NewReader(in), path: sysPath, dir: work}, "http", "fingerprint")
			assert.Equal(t, exitUsage, r.code)
		})
	}
}

// ---- xrr run integration --------------------------------------------------

func TestRun_HTTP_BaseURLEnvRecordReplayAndReport(t *testing.T) {
	up, hits := fakeUpstream(t)
	work := t.TempDir()
	cass := filepath.Join(work, "cass")
	reqLog := filepath.Join(work, "log.jsonl")
	rec := xrrRunSpec(t, runSpec{path: sysPath, dir: work}, "run", "--mode", "record", "--cassettes", cass,
		"--http", "--http-upstream", up.URL, "--http-base-url-env", "OPENAI_BASE_URL", "--http-request-log", reqLog,
		"--", httpClientBin, "-env", "OPENAI_BASE_URL", "POST", "/v1/x", `{"a":1}`)
	require.Equal(t, 0, rec.code, rec.stderr)
	assert.Contains(t, rec.stdout, "answer-1 for /v1/x")
	assert.Contains(t, rec.stderr, "recorded")
	assert.NotContains(t, dirText(t, cass), "client-secret-token")
	up.Close()

	rep := xrrRunSpec(t, runSpec{path: sysPath, dir: work}, "run", "--cassettes", cass,
		"--http", "--http-base-url-env", "OPENAI_BASE_URL", "--http-request-log", reqLog,
		"--", httpClientBin, "-env", "OPENAI_BASE_URL", "POST", "/v1/x", `{"a":1}`)
	require.Equal(t, 0, rep.code, rep.stderr)
	assert.Equal(t, rec.stdout, rep.stdout)
	assert.Contains(t, rep.stderr, "replayed")
	assert.Equal(t, int64(1), hits.Load())
	assert.Contains(t, readLines(t, reqLog)[0], `"outcome":"replayed"`)

	// strict miss: fails the run with the report
	miss := xrrRunSpec(t, runSpec{path: sysPath, dir: work}, "run", "--cassettes", cass, "--http-hosts", "x",
		"--http", "--http-base-url-env", "OPENAI_BASE_URL", "--report-file", filepath.Join(work, "r.json"),
		"--", httpClientBin, "-env", "OPENAI_BASE_URL", "POST", "/v1/other", `{}`)
	assert.Equal(t, exitViolation, miss.code, miss.stderr)
	assert.Contains(t, miss.stderr, "miss: POST")
	assert.Contains(t, miss.stdout, "424")
	rj, _ := os.ReadFile(filepath.Join(work, "r.json"))
	assert.Contains(t, string(rj), `"failed": true`)

	// --strict=false: still reported, run passes
	lax := xrrRunSpec(t, runSpec{path: sysPath, dir: work}, "run", "--cassettes", cass, "--strict=false",
		"--http", "--http-base-url-env", "OPENAI_BASE_URL",
		"--", httpClientBin, "-env", "OPENAI_BASE_URL", "POST", "/v1/other", `{}`)
	assert.Equal(t, 0, lax.code, lax.stderr)
	assert.Contains(t, lax.stderr, "miss: POST")
}

func TestRun_HTTP_ForwardProxyEnvAndRefusedHost(t *testing.T) {
	up, _ := fakeUpstream(t)
	uu, _ := url.Parse(up.URL)
	work := t.TempDir()
	cass := filepath.Join(work, "cass")
	target := up.URL + "/p"
	rec := xrrRunSpec(t, runSpec{path: sysPath, dir: work}, "run", "--mode", "record", "--cassettes", cass,
		"--http", "--http-proxy", "--http-hosts", uu.Host, "--", httpClientBin, "-proxy", "GET", target)
	require.Equal(t, 0, rec.code, rec.stderr)
	assert.Contains(t, rec.stdout, "answer-1 for /p")
	up.Close()
	rep := xrrRunSpec(t, runSpec{path: sysPath, dir: work}, "run", "--cassettes", cass,
		"--http", "--http-proxy", "--", httpClientBin, "-proxy", "GET", target)
	require.Equal(t, 0, rep.code, rep.stderr)
	assert.Equal(t, rec.stdout, rep.stdout)

	// a host outside the list is refused: reported as denied, run fails
	up2, _ := fakeUpstream(t)
	denied := xrrRunSpec(t, runSpec{path: sysPath, dir: work}, "run", "--mode", "record", "--cassettes", cass,
		"--http", "--http-proxy", "--http-hosts", "api.example.com", "--", httpClientBin, "-proxy", "GET", up2.URL+"/z")
	assert.Equal(t, exitViolation, denied.code, denied.stderr)
	assert.Contains(t, denied.stderr, "denied: GET")
}

func TestRun_HTTP_ChildSeesEnvVariables(t *testing.T) {
	requireSh(t)
	work := t.TempDir()
	cass := filepath.Join(work, "cass")
	require.NoError(t, os.MkdirAll(cass, 0o755))
	suite := writeSuite(t, `echo "$OPENAI_BASE_URL|$XRR_HTTP_URL|$HTTP_PROXY|$http_proxy|$XRR_HTTP_ADDR"`)
	r := xrrRunSpec(t, runSpec{path: sysPath, dir: work}, "run", "--cassettes", cass, "--http",
		"--http-base-url-env", "OPENAI_BASE_URL", "--http-proxy", "--", suite)
	require.Equal(t, 0, r.code, r.stderr)
	parts := strings.Split(strings.TrimSpace(r.stdout), "|")
	require.Len(t, parts, 5)
	assert.Regexp(t, `^http://127\.0\.0\.1:\d+$`, parts[0])
	assert.Equal(t, parts[0], parts[1])
	assert.Equal(t, parts[0], parts[2])
	assert.Equal(t, parts[0], parts[3])
	assert.Equal(t, "http://"+parts[4], parts[0])
}

func TestRun_HTTP_ConfigFileAndEnvLayers(t *testing.T) {
	up, _ := fakeUpstream(t)
	work := t.TempDir()
	writeCfg(t, work, "mode: record\ncassettes: cass\nhttp:\n  enabled: true\n  upstream: "+up.URL+"\n  base_url_env: [BASE]\n  request_log: out/log.jsonl\n")
	require.NoError(t, os.MkdirAll(filepath.Join(work, "out"), 0o755))
	r := xrrRunSpec(t, runSpec{path: sysPath, dir: work}, "run", "--", httpClientBin, "-env", "BASE", "GET", "/c")
	require.Equal(t, 0, r.code, r.stderr)
	assert.Contains(t, r.stdout, "answer-1 for /c")
	assert.FileExists(t, filepath.Join(work, "out", "log.jsonl"))
	// env layer beats the file: XRR_HTTP=0 turns the listener off, so no shims is a usage error
	r = xrrRunSpec(t, runSpec{path: sysPath, dir: work, env: []string{"XRR_HTTP=false"}}, "run", "--", httpClientBin, "-env", "BASE", "GET", "/c")
	assert.Equal(t, exitUsage, r.code)
}

func TestConfigRejectsBadHTTPBlock(t *testing.T) {
	work := t.TempDir()
	for name, doc := range map[string]string{
		"unknown key":  "http:\n  bogus: 1\n",
		"bad timing":   "http:\n  timing: fast\n",
		"bad route":    "http:\n  routes:\n    - {name: a, body: {key: [{pointer: x}]}}\n",
		"bad upstream": "http:\n  upstream: ftp://x\n",
	} {
		t.Run(name, func(t *testing.T) {
			writeCfg(t, work, doc)
			r := xrrRunSpec(t, runSpec{path: sysPath, dir: work}, "run", "--http", "--", httpClientBin)
			assert.Equal(t, exitUsage, r.code, r.stderr)
		})
	}
}

func TestRun_HTTP_RecordNeedsATarget(t *testing.T) {
	work := t.TempDir()
	r := xrrRunSpec(t, runSpec{path: sysPath, dir: work}, "run", "--mode", "record", "--cassettes", filepath.Join(work, "c"), "--http", "--", httpClientBin)
	assert.Equal(t, exitUsage, r.code)
	assert.Contains(t, r.stderr, "upstream")
}
