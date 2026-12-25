package ruler

import (
	"net/url"
	"time"

	"github.com/prometheus/prometheus/rules"
)

// RulesSnapshot returns Prometheus /api/v1/rules compatible JSON data.
func (r *Runner) RulesSnapshot(ruleType string) map[string]any {
	groups := r.rulesMgr.RuleGroups()
	out := make([]map[string]any, 0, len(groups))
	for _, g := range groups {
		rs := g.Rules()
		items := make([]map[string]any, 0, len(rs))
		for _, rule := range rs {
			item, ok := formatRule(rule, ruleType)
			if ok {
				items = append(items, item)
			}
		}
		out = append(out, map[string]any{
			"name":           g.Name(),
			"file":           g.File(),
			"rules":          items,
			"interval":       g.Interval().Seconds(),
			"limit":          g.Limit(),
			"evaluationTime": g.GetEvaluationTime().Seconds(),
			"lastEvaluation": g.GetLastEvaluation(),
		})
	}
	return map[string]any{"groups": out}
}

func formatRule(rule rules.Rule, filterType string) (map[string]any, bool) {
	lastErr := ""
	if err := rule.LastError(); err != nil {
		lastErr = err.Error()
	}
	switch v := rule.(type) {
	case *rules.AlertingRule:
		if filterType != "" && filterType != "alert" {
			return nil, false
		}
		active := v.ActiveAlerts()
		alerts := make([]map[string]any, 0, len(active))
		for _, a := range active {
			alerts = append(alerts, formatAlert(v, a))
		}
		return map[string]any{
			"type":           "alerting",
			"name":           v.Name(),
			"query":          queryText(v.Query().String()),
			"duration":       v.HoldDuration().Seconds(),
			"keepFiringFor":  v.KeepFiringFor().Seconds(),
			"labels":         v.Labels().Map(),
			"annotations":    v.Annotations().Map(),
			"alerts":         alerts,
			"health":         string(v.Health()),
			"lastError":      lastErr,
			"evaluationTime": v.GetEvaluationDuration().Seconds(),
			"lastEvaluation": v.GetEvaluationTimestamp(),
			"state":          v.State().String(),
		}, true
	case *rules.RecordingRule:
		if filterType != "" && filterType != "record" {
			return nil, false
		}
		return map[string]any{
			"type":           "recording",
			"name":           v.Name(),
			"query":          queryText(v.Query().String()),
			"labels":         v.Labels().Map(),
			"health":         string(v.Health()),
			"lastError":      lastErr,
			"evaluationTime": v.GetEvaluationDuration().Seconds(),
			"lastEvaluation": v.GetEvaluationTimestamp(),
		}, true
	default:
		return nil, false
	}
}

func formatAlert(r *rules.AlertingRule, a *rules.Alert) map[string]any {
	var activeAt *time.Time
	if !a.ActiveAt.IsZero() {
		t := a.ActiveAt
		activeAt = &t
	}
	return map[string]any{
		"labels":      a.Labels.Map(),
		"annotations": a.Annotations.Map(),
		"state":       a.State.String(),
		"activeAt":    activeAt,
		"value":       a.Value,
	}
}

// AlertsSnapshot returns Prometheus /api/v1/alerts compatible JSON data.
func (r *Runner) AlertsSnapshot() map[string]any {
	alerting := r.rulesMgr.AlertingRules()
	out := make([]map[string]any, 0)
	for _, ar := range alerting {
		for _, a := range ar.ActiveAlerts() {
			if a.State == rules.StateInactive {
				continue
			}
			out = append(out, formatAlert(ar, a))
		}
	}
	return map[string]any{"alerts": out}
}

// AlertmanagersSnapshot returns Prometheus /api/v1/alertmanagers compatible JSON data.
func (r *Runner) AlertmanagersSnapshot() map[string]any {
	formatURLs := func(urls []*url.URL) []map[string]string {
		res := make([]map[string]string, 0, len(urls))
		for _, u := range urls {
			res = append(res, map[string]string{"url": u.String()})
		}
		return res
	}
	return map[string]any{
		"activeAlertmanagers":  formatURLs(r.notifierMgr.Alertmanagers()),
		"droppedAlertmanagers": formatURLs(r.notifierMgr.DroppedAlertmanagers()),
	}
}
