package logql

// Label filter predicates: string, numeric, duration and byte comparisons.

import (
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/prometheus/prometheus/model/labels"
)

func predFn(p Pred) (func(map[string]string) bool, error) {
	switch p := p.(type) {
	case *PredAnd:
		l, err := predFn(p.L)
		if err != nil {
			return nil, err
		}
		r, err := predFn(p.R)
		if err != nil {
			return nil, err
		}
		return func(m map[string]string) bool { return l(m) && r(m) }, nil
	case *PredOr:
		l, err := predFn(p.L)
		if err != nil {
			return nil, err
		}
		r, err := predFn(p.R)
		if err != nil {
			return nil, err
		}
		return func(m map[string]string) bool { return l(m) || r(m) }, nil
	case *PredCmp:
		if p.Kind == "string" {
			return stringPredFn(p)
		}
		return numericPredFn(p), nil
	}
	return nil, fmt.Errorf("unknown predicate %T", p)
}

func stringPredFn(p *PredCmp) (func(map[string]string) bool, error) {
	var mt labels.MatchType
	switch p.Op {
	case "=":
		mt = labels.MatchEqual
	case "!=":
		mt = labels.MatchNotEqual
	case "=~":
		mt = labels.MatchRegexp
	case "!~":
		mt = labels.MatchNotRegexp
	}
	matcher, err := labels.NewMatcher(mt, p.Label, p.Str)
	if err != nil {
		return nil, err
	}
	name := p.Label
	return func(m map[string]string) bool { return matcher.Matches(m[name]) }, nil
}

func numericPredFn(p *PredCmp) func(map[string]string) bool {
	name, op, want, kind := p.Label, p.Op, p.Num, p.Kind
	return func(m map[string]string) bool {
		raw, ok := m[name]
		if !ok {
			return false
		}
		got, err := parsePredValue(raw, kind)
		if err != nil || math.IsNaN(got) {
			return false
		}
		return compareFloat(op, got, want)
	}
}

func parsePredValue(raw, kind string) (float64, error) {
	switch kind {
	case "duration":
		d, err := time.ParseDuration(raw)
		return d.Seconds(), err
	case "bytes":
		return parseBytes(raw)
	default:
		return strconv.ParseFloat(raw, 64)
	}
}

func compareFloat(op string, got, want float64) bool {
	switch op {
	case "=":
		return got == want
	case "!=":
		return got != want
	case ">":
		return got > want
	case ">=":
		return got >= want
	case "<":
		return got < want
	case "<=":
		return got <= want
	}
	return false
}

// ---- templates ----
