package logql

// The LogQL syntax tree the parser builds and the engine evaluates.

import (
	"time"

	"github.com/prometheus/prometheus/model/labels"
)

type Expr interface{ isExpr() }

// LogExpr is a stream selector followed by a pipeline.
type LogExpr struct {
	Matchers []*labels.Matcher
	Stages   []Stage
}

type Stage interface{ isStage() }

type LineFilter struct {
	Op    string // |= != |~ !~
	Value string
	Or    []string // `|= "a" or "b"`
}

type ParserStage struct {
	Kind   string // json, logfmt, regexp, pattern, unpack
	Param  string
	Fields map[string]string // json/logfmt extraction params: label -> path
}

type LabelFilter struct{ Pred Pred }

type LineFormat struct{ Template string }

type LabelFormat struct {
	Items []LabelFormatItem
}

type LabelFormatItem struct {
	Dst      string
	Src      string // rename
	Template string // or template
}

type DropKeep struct {
	Keep     bool
	Names    []string
	Matchers []*labels.Matcher
}

type Decolorize struct{}

type Unwrap struct {
	Label string
	Conv  string // "", duration, duration_seconds, bytes
}

func (*LineFilter) isStage() {}

func (*ParserStage) isStage() {}

func (*LabelFilter) isStage() {}

func (*LineFormat) isStage() {}

func (*LabelFormat) isStage() {}

func (*DropKeep) isStage() {}

func (*Decolorize) isStage() {}

func (*Unwrap) isStage() {}

// Pred is a label filter predicate.
type Pred interface{ isPred() }

type (
	PredAnd struct{ L, R Pred }
	PredOr  struct{ L, R Pred }
	PredCmp struct {
		Label string
		Op    string // = != =~ !~ > >= < <= ==
		Str   string
		Num   float64
		Kind  string // string, number, duration, bytes
	}
)

func (*PredAnd) isPred() {}

func (*PredOr) isPred() {}

func (*PredCmp) isPred() {}

type RangeAgg struct {
	Op       string
	Param    float64
	HasParam bool
	Log      *LogExpr
	Range    time.Duration
	Offset   time.Duration
	Grouping *Grouping
}

type Grouping struct {
	Without bool
	Labels  []string
}

type VectorAgg struct {
	Op       string
	Grouping *Grouping
	Param    float64
	HasParam bool
	Inner    Expr
}

type BinOp struct {
	Op         string
	ReturnBool bool
	L, R       Expr
}

type Literal struct{ Val float64 }

type VectorLit struct{ Val float64 }

type LabelReplace struct {
	Inner                   Expr
	Dst, Repl, Src, Pattern string
}

func (*LogExpr) isExpr() {}

func (*RangeAgg) isExpr() {}

func (*VectorAgg) isExpr() {}

func (*BinOp) isExpr() {}

func (*Literal) isExpr() {}

func (*VectorLit) isExpr() {}

func (*LabelReplace) isExpr() {}

// ---- lexer ----
