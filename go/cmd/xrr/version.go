package main

import "runtime/debug"

// version is stamped at release time:
//
//	-ldflags "-X main.version=<semver>"
//
// Empty for plain `go build` / `go install`; resolveVersion then falls back
// to the build info.
var version string

func resolveVersion() string {
	if version != "" {
		return version
	}
	bi, _ := debug.ReadBuildInfo()
	return versionFrom(bi)
}

// versionFrom is the version recorded in the build info: the module version
// (`go install ...@vX`), else for a source build "dev" plus the VCS revision
// when the toolchain stamped one (`dev+<12 hex>`, `.dirty` for uncommitted
// changes), else "dev".
func versionFrom(bi *debug.BuildInfo) string {
	if bi == nil {
		return "dev"
	}
	if bi.Main.Version != "" && bi.Main.Version != "(devel)" {
		return bi.Main.Version
	}
	var rev, modified string
	for _, s := range bi.Settings {
		switch s.Key {
		case "vcs.revision":
			rev = s.Value
		case "vcs.modified":
			modified = s.Value
		}
	}
	if rev == "" {
		return "dev"
	}
	if len(rev) > 12 {
		rev = rev[:12]
	}
	if modified == "true" {
		return "dev+" + rev + ".dirty"
	}
	return "dev+" + rev
}
