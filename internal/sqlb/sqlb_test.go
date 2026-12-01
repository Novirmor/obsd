package sqlb

import (
	"math"
	"strings"
	"testing"
)

func mustPanic(t *testing.T, name string, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Errorf("%s did not panic", name)
		}
	}()
	f()
}

func TestConstructors(t *testing.T) {
	cases := map[string]SQL{
		`'it''s'`: Str("it's"),
		`('a' || chr(0) || 'b''c' || chr(0) || '')`: Str("a\x00b'c\x00"),
		`['a', 'b''c']`:                   StrList([]string{"a", "b'c"}),
		`-42`:                             Int(int64(-42)),
		`18446744073709551615`:            Int(uint64(math.MaxUint64)),
		`0.25`:                            Float(0.25),
		`1e+21`:                           Float(1e21),
		`true`:                            Bool(true),
		`memory.main.hot_logs_3`:          Ident("memory.main.hot_logs_3"),
		`STRUCT(o INTEGER, l UINTEGER)[]`: Expr("STRUCT(o INTEGER, l UINTEGER)[]"),
		`"say ""hi"""`:                    QuotedIdent(`say "hi"`),
		`SELECT 'x' FROM t WHERE a = 1`:   Fmt("SELECT %s FROM t WHERE a = %s", Str("x"), Int(1)),
		`a, b`:                            Join([]SQL{Ident("a"), Ident("b")}, ", "),
		`100%`:                            Fmt("%s%%", Int(100)),
	}
	for want, got := range cases {
		if got.String() != want {
			t.Errorf("got %q, want %q", got.String(), want)
		}
	}
}

func TestRejects(t *testing.T) {
	mustPanic(t, "Fmt with %d", func() { Fmt("x = %d", Int(1)) })
	mustPanic(t, "Fmt with too few arguments", func() { Fmt("%s %s", Int(1)) })
	mustPanic(t, "Ident with a quote", func() { Ident("t'; DROP TABLE x") })
	mustPanic(t, "Ident with a space", func() { Ident("a b") })
	for _, bad := range []string{"a; DROP", "a -- c", "a = 'x'", "a/*", `a"`} {
		mustPanic(t, "Expr "+bad, func() { Expr(bad) })
	}
}

// A remote error message becomes a table name in a failing query. Before
// QuotedIdent it was quoted with Go's %q, whose \" does not escape a
// quote for DuckDB, so a message with a quote could end the identifier.
func TestQuotedIdentKeepsTextInside(t *testing.T) {
	msg := `502: "x" FROM t; DROP TABLE lake.logs; --`
	got := QuotedIdent(msg).String()
	inner := got[1 : len(got)-1]
	if strings.Count(strings.ReplaceAll(inner, `""`, ""), `"`) != 0 {
		t.Fatalf("an unescaped quote leaves the identifier: %s", got)
	}
}
