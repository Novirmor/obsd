// Package logql implements the LogQL subset used by Grafana: stream
// selectors, line filters, json/logfmt/regexp parsers, label filters,
// line_format/label_format, drop/keep, unwrap, range aggregations, vector
// aggregations and arithmetic.
package logql

import (
	"fmt"
	"strconv"
	"time"

	"github.com/prometheus/common/model"
)

// ---- AST ----

type parser struct {
	toks []token
	i    int
}

func (p *parser) peek() token { return p.toks[p.i] }

func (p *parser) peekN(n int) token {
	if p.i+n < len(p.toks) {
		return p.toks[p.i+n]
	}
	return token{kind: tEOF}
}

func (p *parser) next() token { t := p.toks[p.i]; p.i++; return t }

func (p *parser) isOp(v string) bool {
	t := p.peek()
	return t.kind == tOp && t.val == v
}

func (p *parser) isIdent(v string) bool {
	t := p.peek()
	return t.kind == tIdent && t.val == v
}

func (p *parser) expectOp(v string) error {
	t := p.next()
	if t.kind != tOp || t.val != v {
		return fmt.Errorf("parse error at %d: expected %q, got %q", t.pos, v, t.val)
	}
	return nil
}

func (p *parser) expectString() (string, error) {
	t := p.next()
	if t.kind != tString {
		return "", fmt.Errorf("parse error at %d: expected string, got %q", t.pos, t.val)
	}
	return t.val, nil
}

func (p *parser) expectIdent() (string, error) {
	t := p.next()
	if t.kind != tIdent {
		return "", fmt.Errorf("parse error at %d: expected identifier, got %q", t.pos, t.val)
	}
	return t.val, nil
}

// Parse parses a LogQL expression.
func Parse(in string) (Expr, error) {
	toks, err := lex(in)
	if err != nil {
		return nil, err
	}
	p := &parser{toks: toks}
	e, err := p.parseBinary(0)
	if err != nil {
		return nil, err
	}
	if t := p.peek(); t.kind != tEOF {
		return nil, fmt.Errorf("parse error at %d: unexpected %q", t.pos, t.val)
	}
	return e, nil
}

var binPrec = map[string]int{
	"or": 1, "and": 2, "unless": 2, "==": 3, "!=": 3, ">": 3, ">=": 3, "<": 3, "<=": 3,
	"+": 4, "-": 4, "*": 5, "/": 5, "%": 5, "^": 6,
}

func (p *parser) binOpToken() (string, bool) {
	t := p.peek()
	if t.kind == tOp || (t.kind == tIdent && (t.val == "or" || t.val == "and" || t.val == "unless")) {
		if _, ok := binPrec[t.val]; ok {
			return t.val, true
		}
	}
	return "", false
}

func (p *parser) parseBinary(minPrec int) (Expr, error) {
	lhs, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for {
		op, ok := p.binOpToken()
		if !ok || binPrec[op] < minPrec {
			return lhs, nil
		}
		prec := binPrec[op]
		p.next()
		rb := false
		if p.isIdent("bool") {
			p.next()
			rb = true
		}
		// on/ignoring modifiers are accepted and ignored (one-to-one on all labels).
		if p.isIdent("on") || p.isIdent("ignoring") {
			p.next()
			if _, err := p.parseLabelList(); err != nil {
				return nil, err
			}
		}
		next := prec + 1
		if op == "^" {
			next = prec
		}
		rhs, err := p.parseBinary(next)
		if err != nil {
			return nil, err
		}
		lhs = &BinOp{Op: op, ReturnBool: rb, L: lhs, R: rhs}
	}
}

var rangeOps = map[string]bool{
	"count_over_time": true, "rate": true, "bytes_over_time": true, "bytes_rate": true,
	"sum_over_time": true, "avg_over_time": true, "min_over_time": true, "max_over_time": true, "stddev_over_time": true,
	"stdvar_over_time": true, "quantile_over_time": true, "first_over_time": true, "last_over_time": true,
	"absent_over_time": true, "rate_counter": true,
}

var vectorOps = map[string]bool{
	"sum": true, "avg": true, "min": true, "max": true, "count": true, "stddev": true,
	"stdvar": true, "topk": true, "bottomk": true, "sort": true, "sort_desc": true,
}

func (p *parser) parseUnary() (Expr, error) {
	t := p.peek()
	switch {
	case t.kind == tOp && t.val == "-":
		return p.parseNegation()
	case t.kind == tOp && t.val == "(":
		return p.parseParenExpr()
	case t.kind == tNumber:
		p.next()
		f, _ := strconv.ParseFloat(t.val, 64)
		return &Literal{f}, nil
	case t.kind == tOp && t.val == "{":
		return p.parseLogExpr()
	case t.kind == tIdent && rangeOps[t.val]:
		return p.parseRangeAgg()
	case t.kind == tIdent && vectorOps[t.val]:
		return p.parseVectorAgg()
	case t.kind == tIdent && t.val == "vector":
		return p.parseVectorCall()
	case t.kind == tIdent && t.val == "label_replace":
		return p.parseLabelReplaceCall()
	}
	return nil, fmt.Errorf("parse error at %d: unexpected %q", t.pos, t.val)
}

func (p *parser) parseNegation() (Expr, error) {
	p.next()
	e, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	if l, ok := e.(*Literal); ok {
		return &Literal{-l.Val}, nil
	}
	return &BinOp{Op: "*", L: e, R: &Literal{-1}}, nil
}

func (p *parser) parseParenExpr() (Expr, error) {
	p.next()
	e, err := p.parseBinary(0)
	if err != nil {
		return nil, err
	}
	if err := p.expectOp(")"); err != nil {
		return nil, err
	}
	return e, nil
}

func (p *parser) parseVectorCall() (Expr, error) {
	p.next()
	if err := p.expectOp("("); err != nil {
		return nil, err
	}
	n := p.next()
	f, err := strconv.ParseFloat(n.val, 64)
	if err != nil {
		return nil, fmt.Errorf("vector() expects a number")
	}
	if err := p.expectOp(")"); err != nil {
		return nil, err
	}
	return &VectorLit{f}, nil
}

func (p *parser) parseLabelReplaceCall() (Expr, error) {
	p.next()
	if err := p.expectOp("("); err != nil {
		return nil, err
	}
	inner, err := p.parseBinary(0)
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, 4)
	for i := 0; i < 4; i++ {
		if err := p.expectOp(","); err != nil {
			return nil, err
		}
		s, err := p.expectString()
		if err != nil {
			return nil, err
		}
		args = append(args, s)
	}
	if err := p.expectOp(")"); err != nil {
		return nil, err
	}
	return &LabelReplace{Inner: inner, Dst: args[0], Repl: args[1], Src: args[2], Pattern: args[3]}, nil
}

func (p *parser) parseLabelList() ([]string, error) {
	if err := p.expectOp("("); err != nil {
		return nil, err
	}
	var out []string
	for !p.isOp(")") {
		id, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		out = append(out, id)
		if p.isOp(",") {
			p.next()
		}
	}
	p.next()
	return out, nil
}

func (p *parser) parseGrouping() (*Grouping, error) {
	if p.isIdent("by") || p.isIdent("without") {
		w := p.next().val == "without"
		ls, err := p.parseLabelList()
		if err != nil {
			return nil, err
		}
		return &Grouping{Without: w, Labels: ls}, nil
	}
	return nil, nil
}

func (p *parser) parseVectorAgg() (Expr, error) {
	op := p.next().val
	g, err := p.parseGrouping()
	if err != nil {
		return nil, err
	}
	if err := p.expectOp("("); err != nil {
		return nil, err
	}
	va := &VectorAgg{Op: op, Grouping: g}
	if op == "topk" || op == "bottomk" {
		t := p.next()
		f, err := strconv.ParseFloat(t.val, 64)
		if err != nil {
			return nil, fmt.Errorf("%s: expected numeric parameter", op)
		}
		va.Param, va.HasParam = f, true
		if err := p.expectOp(","); err != nil {
			return nil, err
		}
	}
	inner, err := p.parseBinary(0)
	if err != nil {
		return nil, err
	}
	va.Inner = inner
	if err := p.expectOp(")"); err != nil {
		return nil, err
	}
	if va.Grouping == nil {
		if va.Grouping, err = p.parseGrouping(); err != nil {
			return nil, err
		}
	}
	return va, nil
}

func parseDur(s string) (time.Duration, error) {
	d, err := model.ParseDuration(s)
	if err != nil {
		td, err2 := time.ParseDuration(s)
		if err2 != nil {
			return 0, err
		}
		return td, nil
	}
	return time.Duration(d), nil
}

func (p *parser) parseRangeAgg() (Expr, error) {
	op := p.next().val
	if err := p.expectOp("("); err != nil {
		return nil, err
	}
	ra := &RangeAgg{Op: op}
	if op == "quantile_over_time" {
		t := p.next()
		f, err := strconv.ParseFloat(t.val, 64)
		if err != nil {
			return nil, fmt.Errorf("quantile_over_time: expected numeric parameter")
		}
		ra.Param, ra.HasParam = f, true
		if err := p.expectOp(","); err != nil {
			return nil, err
		}
	}
	paren := false
	if p.isOp("(") {
		p.next()
		paren = true
	}
	le, err := p.parseLogExpr()
	if err != nil {
		return nil, err
	}
	ra.Log = le.(*LogExpr)
	if paren {
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
	}
	if err := p.expectOp("["); err != nil {
		return nil, err
	}
	t := p.next()
	if ra.Range, err = parseDur(t.val); err != nil {
		return nil, fmt.Errorf("invalid range %q", t.val)
	}
	if err := p.expectOp("]"); err != nil {
		return nil, err
	}
	if p.isIdent("offset") {
		p.next()
		t := p.next()
		if ra.Offset, err = parseDur(t.val); err != nil {
			return nil, fmt.Errorf("invalid offset %q", t.val)
		}
	}
	if err := p.expectOp(")"); err != nil {
		return nil, err
	}
	if ra.Grouping, err = p.parseGrouping(); err != nil {
		return nil, err
	}
	return ra, nil
}
