// Package sqlb builds the DuckDB SQL obsd runs. A value of type SQL can only
// come from this package's constructors, so text reaches a query in one of
// two ways:
//
//   - as SQL written in obsd's source: the format string of Fmt or the
//     separator of Join, always a string literal (TestFormatsAreLiterals
//     checks the whole tree);
//   - as a typed value: Str quotes a string, Int, Float and Bool print
//     numbers, Ident checks a name, Expr checks structural text from obsd's
//     schema (column lists, types) for any character that could end it.
//
// A label value, regex or tenant from a request therefore enters SQL only
// through Str. Building SQL with fmt.Sprintf in the query and store
// packages is refused by the same test.
package sqlb

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// SQL is a fragment of DuckDB SQL.
type SQL struct{ s string }

// String returns the SQL text, for database/sql calls and logs.
func (q SQL) String() string { return q.s }

// IsZero reports whether q is the empty fragment.
func (q SQL) IsZero() bool { return q.s == "" }

// Fmt fills a format written in obsd's source with fragments. The format
// must be a string literal and may use only the %s verb (and %%): every
// value goes through a typed constructor first.
func Fmt(format string, args ...SQL) SQL {
	verbs := 0
	for i := 0; i < len(format); i++ {
		if format[i] != '%' {
			continue
		}
		i++
		switch {
		case i < len(format) && format[i] == '%':
		case i < len(format) && format[i] == 's':
			verbs++
		default:
			panic(fmt.Sprintf("sqlb.Fmt: only %%s and %%%% are allowed in %q", format))
		}
	}
	if verbs != len(args) {
		panic(fmt.Sprintf("sqlb.Fmt: %d %%s for %d arguments in %q", verbs, len(args), format))
	}
	a := make([]any, len(args))
	for i, x := range args {
		a[i] = x.s
	}
	return SQL{fmt.Sprintf(format, a...)}
}

// Join concatenates fragments with a separator written in obsd's source.
func Join(parts []SQL, sep string) SQL {
	ss := make([]string, len(parts))
	for i, p := range parts {
		ss[i] = p.s
	}
	return SQL{strings.Join(ss, sep)}
}

// Concat joins fragments with no separator.
func Concat(parts ...SQL) SQL { return Join(parts, "") }

// Str is a string literal: 'text', with single quotes doubled. DuckDB
// reads the SQL text as a C string, so a NUL byte would cut the statement
// short: each one becomes chr(0), concatenated, ('a' || chr(0) || 'b').
func Str(s string) SQL {
	if !strings.Contains(s, "\x00") {
		return SQL{quoteStr(s)}
	}
	parts := strings.Split(s, "\x00")
	for i, p := range parts {
		parts[i] = quoteStr(p)
	}
	return SQL{"(" + strings.Join(parts, " || chr(0) || ") + ")"}
}

func quoteStr(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// StrList is a VARCHAR list literal of the strings.
func StrList(ss []string) SQL {
	parts := make([]SQL, len(ss))
	for i, s := range ss {
		parts[i] = Str(s)
	}
	return Fmt("[%s]", Join(parts, ", "))
}

// Int is an integer literal.
func Int[T ~int | ~int8 | ~int16 | ~int32 | ~int64 | ~uint8 | ~uint16 | ~uint32 | ~uint64](n T) SQL {
	if n < 0 {
		return SQL{strconv.FormatInt(int64(n), 10)}
	}
	return SQL{strconv.FormatUint(uint64(n), 10)}
}

// Float is a float literal in Go's shortest %g form. NaN and infinities
// have no literal form: callers that may see them handle them first.
func Float(f float64) SQL { return SQL{strconv.FormatFloat(f, 'g', -1, 64)} }

// Bool is true or false.
func Bool(b bool) SQL { return SQL{strconv.FormatBool(b)} }

var identRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$`)

// Ident is a table, column or function name, optionally qualified
// (memory.main.hot_logs_3). It panics on any other text: names come from
// obsd's schema and counters, never from a request.
func Ident(name string) SQL {
	if !identRE.MatchString(name) {
		panic(fmt.Sprintf("sqlb.Ident: %q is not an identifier", name))
	}
	return SQL{name}
}

var exprRE = regexp.MustCompile(`^[A-Za-z0-9_ ,.()\[\]]*$`)

// Expr is structural SQL taken from obsd's schema or code at run time: a
// column list, a column type, a partition spec. It may hold only letters,
// digits, underscores, spaces, commas, dots, parentheses and brackets, so
// it cannot carry a literal, an operator, a comment or a second statement;
// anything else panics. Values from a request never go through Expr.
func Expr(s string) SQL {
	if !exprRE.MatchString(s) {
		panic(fmt.Sprintf("sqlb.Expr: %q holds characters outside a plain SQL expression", s))
	}
	return SQL{s}
}

// QuotedIdent is a double-quoted identifier for any text, with embedded
// double quotes doubled as DuckDB requires. obsd uses it to name a table
// that does not exist, so a query fails at bind time with the text (an
// error message) in DuckDB's error.
func QuotedIdent(s string) SQL { return SQL{`"` + strings.ReplaceAll(s, `"`, `""`) + `"`} }
