package logql

import (
	"bytes"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"text/template" // nosemgrep: import-text-template -- line_format writes log lines, not HTML
	"time"
)

// Line is a log line flowing through a pipeline.
type Line struct {
	Ts     int64 // unix ns
	Body   string
	Labels map[string]string // stream labels + structured metadata + parsed labels
	Value  float64           // unwrapped value
	stream map[string]bool   // names of the stream labels, with evaluator.markStream
}

type stageFn func(l *Line) bool

// Pipeline is a compiled sequence of stages.
type Pipeline struct {
	fns    []stageFn
	Unwrap *Unwrap
}

func (p *Pipeline) Process(l *Line) bool {
	for _, f := range p.fns {
		if !f(l) {
			return false
		}
	}
	return true
}

// SplitPushdown returns the leading line filters (evaluated in SQL) and the rest.
func SplitPushdown(stages []Stage) (pushed []*LineFilter, rest []Stage) {
	for i, s := range stages {
		lf, ok := s.(*LineFilter)
		if !ok {
			return pushed, stages[i:]
		}
		pushed = append(pushed, lf)
	}
	return pushed, nil
}

// Compile builds a pipeline from stages.
func Compile(stages []Stage) (*Pipeline, error) {
	p := &Pipeline{}
	for _, s := range stages {
		fn, err := compileStage(p, s)
		if err != nil {
			return nil, err
		}
		if fn != nil {
			p.fns = append(p.fns, fn)
		}
	}
	return p, nil
}

func compileStage(p *Pipeline, s Stage) (stageFn, error) {
	switch s := s.(type) {
	case *LineFilter:
		return lineFilter(s)
	case *ParserStage:
		return parserStage(s)
	case *LabelFilter:
		f, err := predFn(s.Pred)
		if err != nil {
			return nil, err
		}
		return func(l *Line) bool { return f(l.Labels) }, nil
	case *LineFormat:
		t, err := newTemplate(s.Template)
		if err != nil {
			return nil, err
		}
		return func(l *Line) bool {
			l.Body = execTemplate(t, l)
			return true
		}, nil
	case *LabelFormat:
		return labelFormatStage(s)
	case *DropKeep:
		return dropKeepStage(s), nil
	case *Decolorize:
		return func(l *Line) bool { l.Body = ansiRe.ReplaceAllString(l.Body, ""); return true }, nil
	case *Unwrap:
		p.Unwrap = s
		return unwrapStage(s), nil
	}
	return nil, nil
}

func labelFormatStage(s *LabelFormat) (stageFn, error) {
	items := s.Items
	tmpls := make([]*template.Template, len(items))
	for i, it := range items {
		if it.Template != "" {
			t, err := newTemplate(it.Template)
			if err != nil {
				return nil, err
			}
			tmpls[i] = t
		}
	}
	return func(l *Line) bool {
		for i, it := range items {
			if tmpls[i] != nil {
				setLabel(l.Labels, it.Dst, execTemplate(tmpls[i], l))
				continue
			}
			v := l.Labels[it.Src]
			delete(l.Labels, it.Src)
			setLabel(l.Labels, it.Dst, v)
		}
		return true
	}, nil
}

func dropKeepStage(dk *DropKeep) stageFn {
	names := make(map[string]bool, len(dk.Names))
	for _, n := range dk.Names {
		names[n] = true
	}
	return func(l *Line) bool {
		for k, v := range l.Labels {
			hit := names[k]
			for _, m := range dk.Matchers {
				if m.Name == k && m.Matches(v) {
					hit = true
				}
			}
			if hit != dk.Keep {
				delete(l.Labels, k)
			}
		}
		return true
	}
}

func unwrapStage(u *Unwrap) stageFn {
	return func(l *Line) bool {
		v, ok := l.Labels[u.Label]
		if !ok {
			return false
		}
		f, err := convertUnwrap(v, u.Conv)
		if err != nil {
			return false
		}
		l.Value = f
		return true
	}
}

var ansiRe = regexp.MustCompile(`\x1b\[[0-9;]*[a-zA-Z]`)

func setLabel(m map[string]string, k, v string) {
	if v == "" {
		delete(m, k)
		return
	}
	m[k] = v
}

func convertUnwrap(v, conv string) (float64, error) {
	switch conv {
	case "duration", "duration_seconds":
		d, err := time.ParseDuration(v)
		if err != nil {
			return 0, err
		}
		return d.Seconds(), nil
	case "bytes":
		return parseBytes(v)
	}
	return strconv.ParseFloat(strings.TrimSpace(v), 64)
}

func lineFilter(lf *LineFilter) (stageFn, error) {
	vals := append([]string{lf.Value}, lf.Or...)
	switch lf.Op {
	case "|=", "!=":
		neg := lf.Op == "!="
		return func(l *Line) bool {
			hit := false
			for _, v := range vals {
				if strings.Contains(l.Body, v) {
					hit = true
					break
				}
			}
			return hit != neg
		}, nil
	case "|~", "!~":
		neg := lf.Op == "!~"
		var res []*regexp.Regexp
		for _, v := range vals {
			re, err := regexp.Compile(v)
			if err != nil {
				return nil, fmt.Errorf("invalid regexp %q: %w", v, err)
			}
			res = append(res, re)
		}
		return func(l *Line) bool {
			hit := false
			for _, re := range res {
				if re.MatchString(l.Body) {
					hit = true
					break
				}
			}
			return hit != neg
		}, nil
	}
	return nil, fmt.Errorf("unknown line filter %s", lf.Op)
}

// sanitizeKey makes a parsed key a valid label name, as Loki does.
func sanitizeKey(k string) string {
	var b strings.Builder
	for i, r := range k {
		if r == '_' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (i > 0 && r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

func addParsed(l *Line, stream map[string]bool, k, v string) {
	k = sanitizeKey(k)
	if k == "" {
		return
	}
	if stream[k] {
		k += "_extracted"
	}
	if v == "" {
		return
	}
	l.Labels[k] = v
}

var tmplFuncs = template.FuncMap{
	"ToUpper": strings.ToUpper, "ToLower": strings.ToLower, "upper": strings.ToUpper, "lower": strings.ToLower,
	"Replace": strings.Replace, "replace": func(old, new, s string) string { return strings.ReplaceAll(s, old, new) },
	"Trim": strings.Trim, "TrimSpace": strings.TrimSpace, "trim": strings.TrimSpace, "TrimLeft": strings.TrimLeft,
	"TrimRight": strings.TrimRight, "TrimPrefix": strings.TrimPrefix, "TrimSuffix": strings.TrimSuffix,
	"trimPrefix": func(p, s string) string { return strings.TrimPrefix(s, p) }, "trimSuffix": func(p, s string) string { return strings.TrimSuffix(s, p) },
	"title":     strings.Title, //nolint:staticcheck // SA1019: the function Loki uses
	"contains":  func(sub, s string) bool { return strings.Contains(s, sub) },
	"hasPrefix": func(p, s string) bool { return strings.HasPrefix(s, p) }, "hasSuffix": func(p, s string) bool { return strings.HasSuffix(s, p) },
	"default": func(d string, s string) string {
		if s == "" {
			return d
		}
		return s
	},
	"substr": func(start, end int, s string) string {
		if start < 0 {
			start = 0
		}
		if end > len(s) || end < 0 {
			end = len(s)
		}
		if start > end {
			return ""
		}
		return s[start:end]
	},
	"regexReplaceAll": func(re, s, repl string) string {
		r, err := regexp.Compile(re)
		if err != nil {
			return s
		}
		return r.ReplaceAllString(s, repl)
	},
	"__line__":      func() string { return "" },
	"__timestamp__": func() time.Time { return time.Time{} },
}

func newTemplate(s string) (*template.Template, error) {
	return template.New("t").Option("missingkey=zero").Funcs(tmplFuncs).Parse(s)
}

func execTemplate(t *template.Template, l *Line) string {
	var buf bytes.Buffer
	tt, err := t.Clone()
	if err != nil {
		return l.Body
	}
	tt.Funcs(template.FuncMap{
		"__line__":      func() string { return l.Body },
		"__timestamp__": func() time.Time { return time.Unix(0, l.Ts).UTC() },
	})
	data := make(map[string]string, len(l.Labels))
	for k, v := range l.Labels {
		data[k] = v
	}
	if err := tt.Execute(&buf, data); err != nil {
		return l.Body
	}
	return buf.String()
}
