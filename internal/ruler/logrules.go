package ruler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"time"

	prommodel "github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/rulefmt"
	"github.com/prometheus/prometheus/notifier"
	promqlref "github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/rules"

	"github.com/novirmor/obsd/internal/query/logql"
)

// Prometheus' rule manager only holds PromQL expressions. A LogQL query of a
// file from OBSD_RULE_LOG_FILES travels through it as the selector
// {__logql__="<query>"}: ruleLoader wraps it, and evaluation, the rules API and
// the alert link unwrap it again.

const logQLLabel = "__logql__"

func wrapLogQL(q string) string {
	vs := &parser.VectorSelector{LabelMatchers: []*labels.Matcher{
		labels.MustNewMatcher(labels.MatchEqual, logQLLabel, q),
	}}
	return vs.String()
}

// unwrapLogQL returns the LogQL query in expr, if it holds one.
func unwrapLogQL(expr string) (string, bool) {
	if !strings.HasPrefix(expr, "{"+logQLLabel+"=") {
		return "", false
	}
	e, err := promParser.ParseExpr(expr)
	if err != nil {
		return "", false
	}
	vs, ok := e.(*parser.VectorSelector)
	if !ok || len(vs.LabelMatchers) != 1 || vs.LabelMatchers[0].Name != logQLLabel {
		return "", false
	}
	return vs.LabelMatchers[0].Value, true
}

// queryText is the query as the rule file has it.
func queryText(expr string) string {
	if q, ok := unwrapLogQL(expr); ok {
		return q
	}
	return expr
}

// evaluate sends each rule to the engine of its language.
func (s Source) evaluate(ctx context.Context, expr string, t time.Time) (promqlref.Vector, error) {
	if q, ok := unwrapLogQL(expr); ok {
		return s.Logs(ctx, q, t)
	}
	return s.Vector(ctx, expr, t)
}

var promParser = parser.NewParser(parser.Options{})

// ruleLoader loads Prometheus rule files, and files with LogQL expressions.
type ruleLoader struct {
	isLog func(file string) bool
	log   *slog.Logger
}

func (l *ruleLoader) Parse(q string) (parser.Expr, error) { return promParser.ParseExpr(q) }

func (l *ruleLoader) Load(file string, ignoreUnknown bool, names prommodel.ValidationScheme) (*rulefmt.RuleGroups, []error) {
	if !l.isLog(file) {
		return rulefmt.ParseFile(file, ignoreUnknown, names, promParser, l.log)
	}
	groups, errs := rulefmt.ParseFile(file, ignoreUnknown, names, logQLParser{promParser}, l.log)
	if len(errs) > 0 {
		return nil, errs
	}
	for _, g := range groups.Groups {
		for i := range g.Rules {
			g.Rules[i].Expr = wrapLogQL(g.Rules[i].Expr)
		}
	}
	return groups, nil
}

// logQLParser checks the expressions of a file with LogQL rules.
type logQLParser struct{ parser.Parser }

func (p logQLParser) ParseExpr(q string) (parser.Expr, error) {
	e, err := logql.Parse(q)
	if err != nil {
		return nil, fmt.Errorf("LogQL: %w", err)
	}
	if _, ok := e.(*logql.LogExpr); ok {
		return nil, errors.New("LogQL: a rule needs a metric query, such as count_over_time({...}[5m]), not a query for lines")
	}
	return p.Parser.ParseExpr(wrapLogQL(q))
}

// logRulePatterns splits OBSD_RULE_LOG_FILES. Like rule_files, relative
// patterns start in the directory of the rule configuration.
func logRulePatterns(list, cfgPath string) []string {
	var out []string
	for p := range strings.SplitSeq(list, ",") {
		if p = strings.TrimSpace(p); p == "" {
			continue
		}
		if !filepath.IsAbs(p) {
			p = filepath.Join(filepath.Dir(cfgPath), p)
		}
		out = append(out, p)
	}
	return out
}

func matchesAny(patterns []string, file string) bool {
	return slices.ContainsFunc(patterns, func(p string) bool {
		ok, err := filepath.Match(p, file)
		return ok && err == nil
	})
}

// sendAlerts passes alerts on with a link to their query. A LogQL query links
// to the Loki API: the Prometheus graph page cannot show it.
func sendAlerts(s rules.Sender, externalURL string) rules.NotifyFunc {
	send := rules.SendAlerts(s, externalURL)
	return func(ctx context.Context, expr string, alerts ...*rules.Alert) {
		q, ok := unwrapLogQL(expr)
		if !ok {
			send(ctx, expr, alerts...)
			return
		}
		link := strings.TrimRight(externalURL, "/") + "/loki/api/v1/query?query=" + url.QueryEscape(q)
		rules.SendAlerts(relink{s, link}, externalURL)(ctx, expr, alerts...)
	}
}

type relink struct {
	rules.Sender
	url string
}

func (r relink) Send(alerts ...*notifier.Alert) {
	for _, a := range alerts {
		a.GeneratorURL = r.url
	}
	r.Sender.Send(alerts...)
}
