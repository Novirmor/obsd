package ruler

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	prommodel "github.com/prometheus/common/model"
)

func TestLogQLSurvivesTheRuleManager(t *testing.T) {
	for _, q := range []string{
		`sum by (service_name) (count_over_time({service_name=~".+"} |= "error" [5m])) > 10`,
		"count_over_time({a=\"b\"} |~ `\\d+ \"x\"` [1m])",
		"sum(rate({a=\"zażółć\"}\n  | json | level=\"error\" [1m]))",
	} {
		expr, err := promParser.ParseExpr(wrapLogQL(q))
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if got := queryText(expr.String()); got != q {
			t.Errorf("got %q, want %q", got, q)
		}
	}
	for _, q := range []string{`up == 0`, `{__name__="up"}`, `{__logql__="x"} > 1`} {
		if got := queryText(q); got != q {
			t.Errorf("PromQL %q became %q", q, got)
		}
	}
}

func TestRuleLoaderChecksTheLanguage(t *testing.T) {
	dir := t.TempDir()
	l := &ruleLoader{isLog: func(f string) bool { return strings.HasSuffix(f, "log.yml") }, log: slog.New(slog.DiscardHandler)}
	for _, c := range []struct{ file, expr, fail string }{
		{"log.yml", `count_over_time({a="b"}[1m]) > 0`, ""},
		{"prom.yml", `count_over_time(up[1m]) > 0`, ""},
		{"log.yml", `{a="b"} |= "error"`, "metric query"},
		{"log.yml", `up{a="b"} == 0`, "LogQL"},
		{"prom.yml", `count_over_time({a="b"} |= "error" [1m])`, "parse"},
	} {
		path := filepath.Join(dir, c.file)
		body := "groups:\n- name: g\n  rules:\n  - alert: A\n    expr: '" + c.expr + "'\n"
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		groups, errs := l.Load(path, false, prommodel.UTF8Validation)
		if c.fail == "" {
			if len(errs) > 0 {
				t.Errorf("%s in %s: %v", c.expr, c.file, errs)
			} else if got := queryText(groups.Groups[0].Rules[0].Expr); got != c.expr {
				t.Errorf("loaded %q, want %q", got, c.expr)
			}
			continue
		}
		if len(errs) == 0 || !strings.Contains(errs[0].Error(), c.fail) {
			t.Errorf("%s in %s: %v, want an error with %q", c.expr, c.file, errs, c.fail)
		}
	}
}

func TestLogRulePatterns(t *testing.T) {
	got := logRulePatterns(" logs/*.yml, /etc/obsd/log.yml,", "/cfg/ruler.yml")
	if len(got) != 2 || got[0] != "/cfg/logs/*.yml" || got[1] != "/etc/obsd/log.yml" {
		t.Fatalf("got %q", got)
	}
	if !matchesAny(got, "/cfg/logs/a.yml") || matchesAny(got, "/cfg/rules.yml") {
		t.Error("wrong files match")
	}
}

// The example rule files load.
func TestExampleRules(t *testing.T) {
	l := &ruleLoader{isLog: func(f string) bool { return filepath.Base(f) == "log-rules.yml" }, log: slog.New(slog.DiscardHandler)}
	files, err := filepath.Glob("../../examples/*/*rules.yml")
	if err != nil || len(files) < 4 {
		t.Fatalf("found %q, %v", files, err)
	}
	for _, f := range files {
		if _, errs := l.Load(f, false, prommodel.UTF8Validation); len(errs) > 0 {
			t.Errorf("%s: %v", f, errs)
		}
	}
}
