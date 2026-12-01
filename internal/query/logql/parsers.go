package logql

// Parser stages: json, logfmt, regexp and pattern extraction into labels.

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/go-logfmt/logfmt"
)

func parserStage(ps *ParserStage) (stageFn, error) {
	switch ps.Kind {
	case "json":
		return jsonParserStage(ps.Fields), nil
	case "logfmt":
		return logfmtParserStage(ps.Fields), nil
	case "regexp":
		return regexpParserStage(ps.Param)
	case "pattern":
		return patternParserStage(ps.Param)
	}
	return nil, fmt.Errorf("unsupported parser %s", ps.Kind)
}

func jsonParserStage(fields map[string]string) stageFn {
	return func(l *Line) bool {
		stream := keysOf(l.Labels)
		var obj any
		dec := json.NewDecoder(strings.NewReader(l.Body))
		dec.UseNumber()
		if err := dec.Decode(&obj); err != nil {
			l.Labels["__error__"] = "JSONParserErr"
			l.Labels["__error_details__"] = err.Error()
			return true
		}
		m, ok := obj.(map[string]any)
		if !ok {
			l.Labels["__error__"] = "JSONParserErr"
			return true
		}
		if fields != nil {
			for name, path := range fields {
				if v, ok := jsonPath(m, path); ok {
					addParsed(l, stream, name, v)
				}
			}
			return true
		}
		flattenJSON(l, stream, "", m)
		return true
	}
}

func logfmtParserStage(fields map[string]string) stageFn {
	return func(l *Line) bool {
		stream := keysOf(l.Labels)
		d := logfmt.NewDecoder(strings.NewReader(l.Body))
		for d.ScanRecord() {
			for d.ScanKeyval() {
				k, v := string(d.Key()), string(d.Value())
				if fields != nil {
					for name, path := range fields {
						if path == k {
							addParsed(l, stream, name, v)
						}
					}
					continue
				}
				addParsed(l, stream, k, v)
			}
		}
		if err := d.Err(); err != nil {
			l.Labels["__error__"] = "LogfmtParserErr"
			l.Labels["__error_details__"] = err.Error()
		}
		return true
	}
}

func regexpParserStage(param string) (stageFn, error) {
	re, err := regexp.Compile(param)
	if err != nil {
		return nil, fmt.Errorf("invalid regexp %q: %w", param, err)
	}
	names := re.SubexpNames()
	return func(l *Line) bool {
		stream := keysOf(l.Labels)
		m := re.FindStringSubmatch(l.Body)
		for i, v := range m {
			if i > 0 && names[i] != "" {
				addParsed(l, stream, names[i], v)
			}
		}
		return true
	}, nil
}

func patternParserStage(param string) (stageFn, error) {
	pat, err := compilePattern(param)
	if err != nil {
		return nil, err
	}
	return func(l *Line) bool {
		stream := keysOf(l.Labels)
		for k, v := range pat.match(l.Body) {
			addParsed(l, stream, k, v)
		}
		return true
	}, nil
}

func keysOf(m map[string]string) map[string]bool {
	out := make(map[string]bool, len(m))
	for k := range m {
		out[k] = true
	}
	return out
}

func jsonScalar(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case json.Number:
		return x.String(), true
	case bool:
		return strconv.FormatBool(x), true
	case nil:
		return "", true
	}
	return "", false
}

func flattenJSON(l *Line, stream map[string]bool, prefix string, m map[string]any) {
	for k, v := range m {
		key := k
		if prefix != "" {
			key = prefix + "_" + k
		}
		if sub, ok := v.(map[string]any); ok {
			flattenJSON(l, stream, key, sub)
			continue
		}
		if s, ok := jsonScalar(v); ok {
			addParsed(l, stream, key, s)
		}
	}
}

var pathTok = regexp.MustCompile(`\["([^"]+)"\]|\[(\d+)\]|([^.\[\]]+)`)

func jsonPath(m map[string]any, path string) (string, bool) {
	var cur any = m
	for _, t := range pathTok.FindAllStringSubmatch(path, -1) {
		switch {
		case t[1] != "" || t[3] != "":
			key := t[1] + t[3]
			obj, ok := cur.(map[string]any)
			if !ok {
				return "", false
			}
			cur = obj[key]
		case t[2] != "":
			arr, ok := cur.([]any)
			i, _ := strconv.Atoi(t[2])
			if !ok || i >= len(arr) {
				return "", false
			}
			cur = arr[i]
		}
	}
	if s, ok := jsonScalar(cur); ok {
		return s, true
	}
	b, _ := json.Marshal(cur)
	return string(b), true
}

// ---- pattern parser: "<ip> - <_> [<ts>] \"<method> <path>\"" ----

type pattern struct {
	lits  []string // literal before each capture, plus trailing literal
	names []string
}

func compilePattern(s string) (*pattern, error) {
	p := &pattern{}
	re := regexp.MustCompile(`<([a-zA-Z_][a-zA-Z0-9_]*)>`)
	last := 0
	for _, m := range re.FindAllStringSubmatchIndex(s, -1) {
		p.lits = append(p.lits, s[last:m[0]])
		p.names = append(p.names, s[m[2]:m[3]])
		last = m[1]
	}
	p.lits = append(p.lits, s[last:])
	if len(p.names) == 0 {
		return nil, fmt.Errorf("pattern %q has no captures", s)
	}
	return p, nil
}

func (p *pattern) match(line string) map[string]string {
	out := map[string]string{}
	rest := line
	if !strings.HasPrefix(rest, p.lits[0]) {
		return nil
	}
	rest = rest[len(p.lits[0]):]
	for i, name := range p.names {
		next := p.lits[i+1]
		var val string
		if next == "" {
			if i == len(p.names)-1 {
				val, rest = rest, ""
			} else {
				return out
			}
		} else {
			j := strings.Index(rest, next)
			if j < 0 {
				return out
			}
			val, rest = rest[:j], rest[j+len(next):]
		}
		if name != "_" {
			out[name] = val
		}
	}
	return out
}

// ---- label filter predicates ----
