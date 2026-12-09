package ingest

import (
	"regexp"
	"testing"
)

var (
	refLevelRe     = regexp.MustCompile(`(?i)(?:\blevel|\blvl|\bseverity)["']?\s*[=:]\s*["']?([a-zA-Z]+)`)
	refLevelWordRe = regexp.MustCompile(`\b(TRACE|DEBUG|INFO|WARN|WARNING|ERROR|ERR|FATAL|CRITICAL|PANIC)\b`)
)

func refDetectLevel(line string) string {
	if m := refLevelRe.FindStringSubmatch(line); m != nil {
		return NormalizeLevel(m[1])
	}
	if m := refLevelWordRe.FindStringSubmatch(line); m != nil {
		return NormalizeLevel(m[1])
	}
	return "unknown"
}

func TestDetectLevelDifferential(t *testing.T) {
	cases := []string{
		"",
		"plain message",
		"level=info",
		"level=INFO",
		"LVL = warn",
		"Severity: 'Error'",
		`{"level":"debug","msg":"hi"}`,
		`{"severity" : "CRITICAL"}`,
		`{"lvl":'trace'}`,
		"level=mycustom",
		"my_level=info",
		"xlevel=error",
		"level2=info",
		"level=123",
		"level=123 ERROR",
		"level= info",
		"level=\t\n\f\rwarn",
		"TRACE starting",
		"DEBUG details",
		"INFO ok",
		"WARN disk",
		"WARNING disk",
		"ERROR failed",
		"ERR failed",
		"FATAL crash",
		"CRITICAL down",
		"PANIC boom",
		"INFOX not a word",
		"XINFO not a word",
		"error_count=5",
		"WARN_COUNT=5",
		"lowercase error should not match word",
		"first ERROR then level=debug",
		"level=bad123 severity=warn",
		"severity='unknownLevel'",
		"lvl=\"Warning\" trailing",
	}
	for _, tc := range cases {
		got := DetectLevel(tc)
		want := refDetectLevel(tc)
		if got != want {
			t.Errorf("DetectLevel(%q) = %q, want %q", tc, got, want)
		}
	}
}
