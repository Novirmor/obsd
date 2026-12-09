package server

import (
	"os"
	"regexp"
	"testing"
)

// The default Version is what a build without -ldflags reports (examples,
// plain docker build); it must name the newest release in CHANGELOG.md.
func TestVersionMatchesChangelog(t *testing.T) {
	b, err := os.ReadFile("../../CHANGELOG.md")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^## \[(\d+\.\d+\.\d+)\]`).FindSubmatch(b)
	if m == nil {
		t.Fatal("no release heading in CHANGELOG.md")
	}
	if Version != string(m[1]) {
		t.Fatalf("server.Version = %q, newest CHANGELOG release = %q", Version, m[1])
	}
}
