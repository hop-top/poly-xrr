package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"syscall"
	"time"

	xrr "hop.top/xrr"
)

const runUsage = `usage: xrr run [flags] -- <cmd> [args...]

Runs <cmd> with a temp dir of shims prepended to PATH. Each --shim command is
recorded to / replayed from exec cassettes; each denied command is blocked.
A summary goes to stderr; the run fails on any deny hit or cassette miss.

flags:
`

// runOpts is the fully resolved configuration of one run.
type runOpts struct {
	mode, cassettes, reportFile string
	shim, deny, env             []string
	scrubDeny, scrubAllow       []string
	noDefaultDeny, strict       bool
	stdinWait                   time.Duration
	http                        httpOpts
}

func runCmd(args []string, stdout, stderr io.Writer) int {
	var shim, deny, env, scrubDeny, scrubAllow listFlag
	var mode, cassettes, reportFile, configPath string
	var noDefaultDeny, strict bool
	var stdinWait time.Duration
	fs := flag.NewFlagSet("xrr run", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { fmt.Fprint(stderr, runUsage); fs.PrintDefaults() }
	fs.StringVar(&mode, "mode", "", "record | replay | passthrough (default replay)")
	fs.StringVar(&cassettes, "cassettes", "", "cassette directory (default ./cassettes)")
	fs.Var(&shim, "shim", "comma-separated commands to record/replay (repeatable)")
	fs.Var(&deny, "deny", "comma-separated commands to block, added to the default side-effect set (repeatable)")
	fs.BoolVar(&noDefaultDeny, "no-default-deny", false, "do not block the built-in side-effect set (open, xdg-open, osascript, sendmail, pbcopy, ...)")
	fs.BoolVar(&strict, "strict", true, "replay: a shimmed call with no cassette fails (--strict=false falls through to the real binary)")
	fs.Var(&env, "env", "comma-separated env var names to capture into cassettes (redacted like any other field)")
	fs.Var(&scrubDeny, "scrub", "comma-separated env var names (globs ok) whose values are always scrubbed from cassettes (repeatable)")
	fs.Var(&scrubAllow, "no-scrub", "comma-separated env var names (globs ok) whose values are never scrubbed, even if the name looks like a credential (repeatable)")
	fs.DurationVar(&stdinWait, "stdin-wait", 250*time.Millisecond, "replay: stop reading a shim's stdin after this long with no data (an open, silent pipe counts as empty)")
	fs.StringVar(&reportFile, "report-file", "", "also write the summary as JSON to this file")
	var httpOn, httpProxy bool
	var httpUpstream, httpTiming, httpLog string
	var httpEnv, httpHosts listFlag
	fs.BoolVar(&httpOn, "http", false, "also record/replay HTTP: start a local proxy for the child's lifetime (see docs/xrr-http.md)")
	fs.StringVar(&httpUpstream, "http-upstream", "", "http: base URL the reverse proxy forwards to in record/passthrough")
	fs.Var(&httpEnv, "http-base-url-env", "http: comma-separated env var names set to the proxy base URL for the child (repeatable)")
	fs.BoolVar(&httpProxy, "http-proxy", false, "http: set HTTP_PROXY/http_proxy for the child (plain http only; CONNECT is refused)")
	fs.Var(&httpHosts, "http-hosts", "http: comma-separated hosts (globs) the forward proxy may forward to (repeatable)")
	fs.StringVar(&httpTiming, "http-timing", "", "http: SSE replay timing, drop (default) | keep")
	fs.StringVar(&httpLog, "http-request-log", "", "http: write one JSON line per proxied request to this file")
	fs.StringVar(&configPath, "config", "", "project config file (default ./.xrr.yaml); replaces it, must exist")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}

	// Only flags the user actually passed form the flag layer.
	var fl settings
	fl.Shim, fl.Deny, fl.Env = shim, deny, env
	fl.Scrub.Deny, fl.Scrub.Allow = scrubDeny, scrubAllow
	fl.HTTP.BaseURLEnv, fl.HTTP.Hosts = httpEnv, httpHosts
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "mode":
			fl.Mode = &mode
		case "cassettes":
			fl.Cassettes = &cassettes
		case "no-default-deny":
			fl.NoDefaultDeny = &noDefaultDeny
		case "strict":
			fl.Strict = &strict
		case "stdin-wait":
			s := stdinWait.String()
			fl.StdinWait = &s
		case "report-file":
			fl.ReportFile = &reportFile
		case "http":
			fl.HTTP.Enabled = &httpOn
		case "http-upstream":
			fl.HTTP.Upstream = &httpUpstream
		case "http-proxy":
			fl.HTTP.Proxy = &httpProxy
		case "http-timing":
			fl.HTTP.Timing = &httpTiming
		case "http-request-log":
			fl.HTTP.RequestLog = &httpLog
		}
	})
	if err := fl.validate(); err != nil {
		fmt.Fprintf(stderr, "xrr run: %v\n", err)
		return exitUsage
	}
	layers, err := loadLayers(configPath, fl, os.Getenv)
	if err != nil {
		fmt.Fprintf(stderr, "xrr run: %v\n", err)
		return exitUsage
	}
	o := layers.toOpts()
	cfg, child, err := o.resolve(fs.Args())
	if err != nil {
		fmt.Fprintf(stderr, "xrr run: %v\n", err)
		return exitUsage
	}
	return execute(o, cfg, child, stdout, stderr)
}

// resolve validates the merged options and builds the config handed to the shims.
func (o runOpts) resolve(child []string) (runConfig, []string, error) {
	var cfg runConfig
	if len(child) == 0 {
		return cfg, nil, errors.New("no command to run (usage: xrr run [flags] -- <cmd> [args...])")
	}
	mode := o.mode
	dir := o.cassettes
	if xrr.Mode(mode) != xrr.ModePassthrough {
		if len(o.shim) == 0 && !o.http.enabled {
			return cfg, nil, fmt.Errorf("--shim is required in %s mode", mode)
		}
		if err := prepareCassetteDir(xrr.Mode(mode), dir); err != nil {
			return cfg, nil, err
		}
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return cfg, nil, err
	}
	if o.http.enabled {
		// Configuration errors come before anything is looked up or started.
		if err := o.http.check(mode); err != nil {
			return cfg, nil, err
		}
	}
	if err := checkCollisions(o.shim, o.deny); err != nil {
		return cfg, nil, err
	}
	deny := append([]string{}, o.deny...)
	if !o.noDefaultDeny {
		for _, d := range defaultDeny {
			if !inNames(o.shim, d) && !inNames(deny, d) {
				deny = append(deny, d)
			}
		}
	}
	cmds := map[string]string{}
	for _, n := range append(append([]string{}, o.shim...), deny...) {
		cmds[shimFileName(n, runtime.GOOS)] = n
	}
	return runConfig{
		Cmds: cmds, Mode: mode, CassetteDir: abs, RealPath: os.Getenv("PATH"),
		Strict: o.strict, Deny: deny, EnvCapture: o.env,
		ScrubDeny: o.scrubDeny, ScrubAllow: o.scrubAllow,
		StdinWaitMs: int(o.stdinWait / time.Millisecond),
	}, child, nil
}

func prepareCassetteDir(mode xrr.Mode, dir string) error {
	fi, err := os.Stat(dir)
	switch {
	case err == nil && !fi.IsDir():
		return fmt.Errorf("cassette path %q is not a directory", dir)
	case err == nil:
		return nil
	case os.IsNotExist(err) && mode == xrr.ModeRecord:
		return os.MkdirAll(dir, 0o755)
	case os.IsNotExist(err):
		return fmt.Errorf("cassette directory %q does not exist (nothing to replay; use --mode record first)", dir)
	default:
		return err
	}
}

func execute(o runOpts, cfg runConfig, child []string, stdout, stderr io.Writer) int {
	self, err := os.Executable()
	if err != nil {
		fmt.Fprintf(stderr, "xrr run: locate own binary: %v\n", err)
		return exitUsage
	}
	runDir, err := os.MkdirTemp("", "xrr-run-")
	if err != nil {
		fmt.Fprintf(stderr, "xrr run: %v\n", err)
		return exitUsage
	}
	defer os.RemoveAll(runDir)
	binDir := filepath.Join(runDir, binSubdir)
	if err := os.Mkdir(binDir, 0o755); err != nil {
		fmt.Fprintf(stderr, "xrr run: %v\n", err)
		return exitUsage
	}
	if err := installShims(binDir, self, append(append([]string{}, o.shim...), cfg.Deny...), runtime.GOOS); err != nil {
		fmt.Fprintf(stderr, "xrr run: install shims: %v\n", err)
		return exitUsage
	}
	if err := writeConfig(runDir, cfg); err != nil {
		fmt.Fprintf(stderr, "xrr run: %v\n", err)
		return exitUsage
	}

	// Resolve the child against the original PATH, before shims exist on it.
	path, err := exec.LookPath(child[0])
	if err != nil {
		fmt.Fprintf(stderr, "xrr run: %v\n", err)
		return exitNotFound
	}
	cmd := exec.Command(path, child[1:]...)
	cmd.Args[0] = child[0]
	cmd.Env = withEnv(withEnv(os.Environ(), "PATH", binDir+string(os.PathListSeparator)+cfg.RealPath), runDirEnv, runDir)
	var hrt *httpRuntime
	if o.http.enabled {
		if hrt, err = startHTTP(o.http, xrr.Mode(cfg.Mode), cfg.CassetteDir, cfg.Strict); err != nil {
			fmt.Fprintf(stderr, "xrr run: http: %v\n", err)
			return exitUsage
		}
		for k, v := range o.http.childEnv(hrt) {
			cmd.Env = withEnv(cmd.Env, k, v)
		}
	}
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, stdout, stderr
	code := waitForwardingSignals(cmd, stderr)

	var httpCalls []callEntry
	if hrt != nil {
		httpCalls = hrt.stop()
	}
	calls, err := readCalls(runDir)
	calls = append(calls, httpCalls...)
	if err != nil {
		fmt.Fprintf(stderr, "xrr run: read call log: %v\n", err)
		return exitViolation
	}
	renderReport(stderr, cfg.Mode, calls)
	if o.reportFile != "" {
		if err := writeReportFile(o.reportFile, cfg.Mode, calls); err != nil {
			fmt.Fprintf(stderr, "xrr run: write report: %v\n", err)
			return exitViolation
		}
	}
	switch {
	case code != 0:
		return code
	case anyFailing(calls):
		return exitViolation
	}
	return exitOK
}

// waitForwardingSignals runs cmd, relaying SIGINT/SIGTERM so the child can
// clean up while xrr still prints its report and removes the shim dir.
func waitForwardingSignals(cmd *exec.Cmd, stderr io.Writer) int {
	if err := cmd.Start(); err != nil {
		fmt.Fprintf(stderr, "xrr run: %v\n", err)
		return exitNotFound
	}
	sigs := make(chan os.Signal, 4)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigs)
	done := make(chan struct{})
	go func() {
		for {
			select {
			case s := <-sigs:
				_ = cmd.Process.Signal(s)
			case <-done:
				return
			}
		}
	}()
	err := cmd.Wait()
	close(done)
	return exitCodeOf(err)
}

// exitCodeOf maps a Wait/Run error to a shell-style exit code
// (128+signal for signalled processes).
func exitCodeOf(err error) int {
	if err == nil {
		return 0
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		if ws, ok := ee.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			return 128 + int(ws.Signal())
		}
		if c := ee.ExitCode(); c > 0 {
			return c
		}
	}
	return 1
}
