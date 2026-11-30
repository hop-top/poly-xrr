package main

import (
	"bytes"
	"runtime/debug"
	"strings"
	"testing"
)

func TestVersionFlags(t *testing.T) {
	for _, arg := range []string{"--version", "-v", "version"} {
		var out, errb bytes.Buffer
		if code := dispatch([]string{arg}, &out, &errb); code != exitOK {
			t.Fatalf("%s: exit %d, stderr %q", arg, code, errb.String())
		}
		if !strings.HasPrefix(out.String(), "xrr ") || strings.Count(out.String(), "\n") != 1 {
			t.Fatalf("%s: want one 'xrr <version>' line, got %q", arg, out.String())
		}
	}
}

func TestVersionLdflagWins(t *testing.T) {
	old := version
	version = "1.2.3-test"
	defer func() { version = old }()
	if got := resolveVersion(); got != "1.2.3-test" {
		t.Fatalf("resolveVersion() = %q, want ldflag value", got)
	}
}

func TestVersionFallbackNeverEmpty(t *testing.T) {
	old := version
	version = ""
	defer func() { version = old }()
	if got := resolveVersion(); got == "" {
		t.Fatal("resolveVersion() empty without ldflag")
	}
}

// A source build (no ldflag, main module "(devel)") reports the VCS
// revision from the build info, so a consumer can tell which commit it runs.
func TestVersionFromBuildInfo(t *testing.T) {
	vcs := func(kv ...string) []debug.BuildSetting {
		var s []debug.BuildSetting
		for i := 0; i+1 < len(kv); i += 2 {
			s = append(s, debug.BuildSetting{Key: kv[i], Value: kv[i+1]})
		}
		return s
	}
	const rev = "89c975aba301864feca199d4e010938e43f5e30f"
	for name, tc := range map[string]struct {
		bi   *debug.BuildInfo
		want string
	}{
		"no build info":       {nil, "dev"},
		"module version":      {&debug.BuildInfo{Main: debug.Module{Version: "v0.1.0-alpha.5"}, Settings: vcs("vcs.revision", rev)}, "v0.1.0-alpha.5"},
		"devel, no vcs":       {&debug.BuildInfo{Main: debug.Module{Version: "(devel)"}}, "dev"},
		"devel, clean tree":   {&debug.BuildInfo{Main: debug.Module{Version: "(devel)"}, Settings: vcs("vcs", "git", "vcs.revision", rev, "vcs.modified", "false")}, "dev+89c975aba301"},
		"devel, dirty tree":   {&debug.BuildInfo{Main: debug.Module{Version: "(devel)"}, Settings: vcs("vcs.revision", rev, "vcs.modified", "true")}, "dev+89c975aba301.dirty"},
		"short revision kept": {&debug.BuildInfo{Main: debug.Module{Version: ""}, Settings: vcs("vcs.revision", "abc123")}, "dev+abc123"},
	} {
		if got := versionFrom(tc.bi); got != tc.want {
			t.Errorf("%s: versionFrom() = %q, want %q", name, got, tc.want)
		}
	}
}
