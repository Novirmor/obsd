package logql

// Parsing of stream selectors and pipeline stages (filters, parsers, formats, unwrap).

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/prometheus/prometheus/model/labels"
)

func (p *parser) parseMatcher() (*labels.Matcher, error) {
	name, err := p.expectIdent()
	if err != nil {
		return nil, err
	}
	opTok := p.next()
	var mt labels.MatchType
	switch opTok.val {
	case "=":
		mt = labels.MatchEqual
	case "!=":
		mt = labels.MatchNotEqual
	case "=~":
		mt = labels.MatchRegexp
	case "!~":
		mt = labels.MatchNotRegexp
	default:
		return nil, fmt.Errorf("parse error at %d: expected matcher operator, got %q", opTok.pos, opTok.val)
	}
	val, err := p.expectString()
	if err != nil {
		return nil, err
	}
	return labels.NewMatcher(mt, name, val)
}

func (p *parser) parseLogExpr() (Expr, error) {
	if err := p.expectOp("{"); err != nil {
		return nil, err
	}
	le := &LogExpr{}
	for !p.isOp("}") {
		m, err := p.parseMatcher()
		if err != nil {
			return nil, err
		}
		le.Matchers = append(le.Matchers, m)
		if p.isOp(",") {
			p.next()
		}
	}
	p.next()
	for {
		t := p.peek()
		if t.kind != tOp {
			break
		}
		switch t.val {
		case "|=", "!=", "|~", "!~":
			p.next()
			s, err := p.expectString()
			if err != nil {
				return nil, err
			}
			lf := &LineFilter{Op: t.val, Value: s}
			for p.isIdent("or") && p.peekN(1).kind == tString {
				p.next()
				lf.Or = append(lf.Or, p.next().val)
			}
			le.Stages = append(le.Stages, lf)
			continue
		case "|":
			p.next()
			st, err := p.parseStage()
			if err != nil {
				return nil, err
			}
			le.Stages = append(le.Stages, st)
			continue
		}
		break
	}
	return le, nil
}

func (p *parser) parseStage() (Stage, error) {
	t := p.peek()
	if t.kind != tIdent {
		return nil, fmt.Errorf("parse error at %d: expected pipeline stage, got %q", t.pos, t.val)
	}
	// A label filter starts with "ident op"; stages are keywords.
	n1 := p.peekN(1)
	isFilter := n1.kind == tOp && n1.val != "," && n1.val != "|" && n1.val != ")" && n1.val != "["
	switch t.val {
	case "json", "logfmt":
		if !isFilter {
			return p.parseJSONOrLogfmt(t.val)
		}
	case "regexp", "pattern":
		p.next()
		s, err := p.expectString()
		if err != nil {
			return nil, err
		}
		return &ParserStage{Kind: t.val, Param: s}, nil
	case "unpack":
		p.next()
		return &ParserStage{Kind: "json"}, nil
	case "decolorize":
		p.next()
		return &Decolorize{}, nil
	case "line_format":
		p.next()
		s, err := p.expectString()
		if err != nil {
			return nil, err
		}
		return &LineFormat{Template: s}, nil
	case "label_format":
		return p.parseLabelFormat()
	case "drop", "keep":
		if !isFilter || n1.val == "=" {
			return p.parseDropKeep(t.val == "keep")
		}
	case "unwrap":
		return p.parseUnwrap()
	}
	pred, err := p.parsePredOr()
	if err != nil {
		return nil, err
	}
	return &LabelFilter{Pred: pred}, nil
}

func (p *parser) parseJSONOrLogfmt(kind string) (Stage, error) {
	p.next()
	ps := &ParserStage{Kind: kind}
	for p.isOp("-") || (p.peek().kind == tIdent && strings.HasPrefix(p.peek().val, "-")) {
		p.next()
		p.next() // flags like --strict / --keep-empty
	}
	// Extraction params: label="path", label
	for p.peek().kind == tIdent && !(p.peekN(1).kind == tOp && (p.peekN(1).val == "|" || p.peekN(1).val == "!=" || p.peekN(1).val == "|=")) {
		if ps.Fields == nil {
			ps.Fields = map[string]string{}
		}
		name := p.next().val
		path := name
		if p.isOp("=") {
			p.next()
			s, err := p.expectString()
			if err != nil {
				return nil, err
			}
			path = s
		}
		ps.Fields[name] = path
		if !p.isOp(",") {
			break
		}
		p.next()
	}
	return ps, nil
}

func (p *parser) parseLabelFormat() (Stage, error) {
	p.next()
	lf := &LabelFormat{}
	for {
		dst, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		if err := p.expectOp("="); err != nil {
			return nil, err
		}
		nt := p.next()
		switch nt.kind {
		case tString:
			lf.Items = append(lf.Items, LabelFormatItem{Dst: dst, Template: nt.val})
		case tIdent:
			lf.Items = append(lf.Items, LabelFormatItem{Dst: dst, Src: nt.val})
		default:
			return nil, fmt.Errorf("label_format: unexpected %q", nt.val)
		}
		if !p.isOp(",") {
			break
		}
		p.next()
	}
	return lf, nil
}

func (p *parser) parseDropKeep(keep bool) (Stage, error) {
	p.next()
	dk := &DropKeep{Keep: keep}
	for {
		name, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		if p.isOp("=") || p.isOp("!=") || p.isOp("=~") || p.isOp("!~") {
			p.i--
			m, err := p.parseMatcher()
			if err != nil {
				return nil, err
			}
			dk.Matchers = append(dk.Matchers, m)
		} else {
			dk.Names = append(dk.Names, name)
		}
		if !p.isOp(",") {
			break
		}
		p.next()
	}
	return dk, nil
}

func (p *parser) parseUnwrap() (Stage, error) {
	p.next()
	u := &Unwrap{}
	pk := p.peek()
	if pk.kind == tIdent && (pk.val == "duration" || pk.val == "duration_seconds" || pk.val == "bytes") && p.peekN(1).kind == tOp && p.peekN(1).val == "(" {
		u.Conv = p.next().val
		p.next()
		name, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		u.Label = name
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
		return u, nil
	}
	name, err := p.expectIdent()
	if err != nil {
		return nil, err
	}
	u.Label = name
	return u, nil
}

func (p *parser) parsePredOr() (Pred, error) {
	l, err := p.parsePredAnd()
	if err != nil {
		return nil, err
	}
	for p.isIdent("or") {
		p.next()
		r, err := p.parsePredAnd()
		if err != nil {
			return nil, err
		}
		l = &PredOr{l, r}
	}
	return l, nil
}

func (p *parser) parsePredAnd() (Pred, error) {
	l, err := p.parsePredAtom()
	if err != nil {
		return nil, err
	}
	for p.isIdent("and") || p.isOp(",") {
		// A comma followed by a non-ident ends the stage (e.g. inside label lists).
		if p.isOp(",") && p.peekN(1).kind != tIdent {
			break
		}
		p.next()
		r, err := p.parsePredAtom()
		if err != nil {
			return nil, err
		}
		l = &PredAnd{l, r}
	}
	return l, nil
}

func (p *parser) parsePredAtom() (Pred, error) {
	if p.isOp("(") {
		p.next()
		e, err := p.parsePredOr()
		if err != nil {
			return nil, err
		}
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
		return e, nil
	}
	name, err := p.expectIdent()
	if err != nil {
		return nil, err
	}
	op := p.next()
	if op.kind != tOp {
		return nil, fmt.Errorf("parse error at %d: expected comparison, got %q", op.pos, op.val)
	}
	c := &PredCmp{Label: name, Op: op.val}
	v := p.next()
	switch v.kind {
	case tString:
		c.Str, c.Kind = v.val, "string"
		if op.val != "=" && op.val != "!=" && op.val != "=~" && op.val != "!~" {
			return nil, fmt.Errorf("operator %s requires a numeric value", op.val)
		}
	case tNumber:
		c.Num, c.Kind = mustFloat(v.val), "number"
	case tDuration:
		if d, err := parseDur(v.val); err == nil {
			c.Num, c.Kind = d.Seconds(), "duration"
		} else if b, err := parseBytes(v.val); err == nil {
			c.Num, c.Kind = b, "bytes"
		} else {
			return nil, fmt.Errorf("invalid value %q", v.val)
		}
	default:
		return nil, fmt.Errorf("parse error at %d: unexpected %q", v.pos, v.val)
	}
	if c.Op == "==" {
		c.Op = "="
	}
	return c, nil
}

func mustFloat(s string) float64 { f, _ := strconv.ParseFloat(s, 64); return f }

func parseBytes(s string) (float64, error) {
	u := strings.ToUpper(s)
	mult := 1.0
	for _, x := range []struct {
		s string
		m float64
	}{{"KIB", 1 << 10}, {"MIB", 1 << 20}, {"GIB", 1 << 30}, {"TIB", 1 << 40}, {"KB", 1e3}, {"MB", 1e6}, {"GB", 1e9}, {"TB", 1e12}, {"B", 1}} {
		if strings.HasSuffix(u, x.s) {
			mult = x.m
			u = strings.TrimSuffix(u, x.s)
			break
		}
	}
	f, err := strconv.ParseFloat(u, 64)
	if err != nil {
		return 0, err
	}
	return f * mult, nil
}
