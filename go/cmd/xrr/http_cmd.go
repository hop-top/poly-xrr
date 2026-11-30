package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	xrr "hop.top/xrr"
)

const httpUsageText = `usage: xrr http <command> [flags]

commands:
  serve        run the record/replay HTTP proxy until interrupted
  fingerprint  print the cassette key of a request under the active config

run 'xrr http serve -h' or 'xrr http fingerprint -h' for flags.
`

func httpCmd(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, httpUsageText)
		return exitUsage
	}
	switch args[0] {
	case "serve":
		return httpServe(args[1:], stdout, stderr)
	case "fingerprint":
		return httpFingerprint(args[1:], os.Stdin, stdout, stderr)
	case "-h", "--help", "help":
		fmt.Fprint(stdout, httpUsageText)
		return exitOK
	}
	fmt.Fprintf(stderr, "xrr http: unknown command %q\n\n%s", args[0], httpUsageText)
	return exitUsage
}

const serveUsage = `usage: xrr http serve [flags]

Listens (loopback by default) and records/replays HTTP. Reverse proxy: point
the client's base URL at the printed address. Forward proxy: set HTTP_PROXY
to it (plain http; CONNECT is refused). The first stdout line is JSON:
{"listen":"127.0.0.1:PORT","url":"http://127.0.0.1:PORT","mode":"..."}.
Ctrl-C/SIGTERM stops it and prints the report; exit 3 when a request missed,
was refused or failed.

flags:
`

func httpServe(args []string, stdout, stderr io.Writer) int {
	var mode, cassettes, reportFile, configPath, upstream, listen, timing, reqLog string
	var strict bool
	var hosts listFlag
	fs := flag.NewFlagSet("xrr http serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { fmt.Fprint(stderr, serveUsage); fs.PrintDefaults() }
	fs.StringVar(&mode, "mode", "", "record | replay | passthrough (default replay)")
	fs.StringVar(&cassettes, "cassettes", "", "cassette directory (default ./cassettes)")
	fs.StringVar(&upstream, "upstream", "", "base URL the reverse proxy forwards to in record/passthrough")
	fs.StringVar(&listen, "listen", "", "address to listen on (default 127.0.0.1:0, a free port)")
	fs.Var(&hosts, "hosts", "comma-separated hosts (globs) the forward proxy may forward to (repeatable)")
	fs.StringVar(&timing, "timing", "", "SSE replay timing: drop (default) | keep")
	fs.StringVar(&reqLog, "request-log", "", "write one JSON line per request to this file")
	fs.BoolVar(&strict, "strict", true, "a request asked for more often than recorded is a miss and fails the run (--strict=false repeats the last answer and does not fail)")
	fs.StringVar(&reportFile, "report-file", "", "also write the summary as JSON to this file")
	fs.StringVar(&configPath, "config", "", "project config file (default ./.xrr.yaml); replaces it, must exist")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	var fl settings
	fl.HTTP.Hosts = hosts
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "mode":
			fl.Mode = &mode
		case "cassettes":
			fl.Cassettes = &cassettes
		case "strict":
			fl.Strict = &strict
		case "report-file":
			fl.ReportFile = &reportFile
		case "upstream":
			fl.HTTP.Upstream = &upstream
		case "listen":
			fl.HTTP.Listen = &listen
		case "timing":
			fl.HTTP.Timing = &timing
		case "request-log":
			fl.HTTP.RequestLog = &reqLog
		}
	})
	if err := fl.validate(); err != nil {
		fmt.Fprintf(stderr, "xrr http serve: %v\n", err)
		return exitUsage
	}
	layers, err := loadLayers(configPath, fl, os.Getenv)
	if err != nil {
		fmt.Fprintf(stderr, "xrr http serve: %v\n", err)
		return exitUsage
	}
	o := layers.toOpts()
	if xrr.Mode(o.mode) != xrr.ModePassthrough {
		if err := prepareCassetteDir(xrr.Mode(o.mode), o.cassettes); err != nil {
			fmt.Fprintf(stderr, "xrr http serve: %v\n", err)
			return exitUsage
		}
	}
	rt, err := startHTTP(o.http, xrr.Mode(o.mode), o.cassettes, o.strict)
	if err != nil {
		fmt.Fprintf(stderr, "xrr http serve: %v\n", err)
		return exitUsage
	}
	line, _ := json.Marshal(map[string]string{"listen": rt.addr(), "url": rt.url(), "mode": o.mode})
	fmt.Fprintf(stdout, "%s\n", line)

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	<-sigs
	signal.Stop(sigs)
	calls := rt.stop()
	renderReportAs(stderr, "xrr http serve", "request(s)", o.mode, calls)
	if o.reportFile != "" {
		if err := writeReportFile(o.reportFile, o.mode, calls); err != nil {
			fmt.Fprintf(stderr, "xrr http serve: write report: %v\n", err)
			return exitViolation
		}
	}
	if anyFailing(calls) {
		return exitViolation
	}
	return exitOK
}
