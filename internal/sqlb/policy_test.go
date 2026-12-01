package sqlb_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// sqlWord matches SQL written in upper case, as obsd's source writes it.
var sqlWord = regexp.MustCompile(`\b(SELECT|FROM|WHERE|JOIN|UNION|INSERT|CREATE|DROP|ALTER|ATTACH|DELETE|CALL|WITH|SET|INSTALL|LOAD|GROUP BY|ORDER BY|VALUES)\b`)

// Packages whose SQL must go through sqlb.
var sqlPackages = []string{"internal/query/", "internal/store/"}

// TestFormatsAreLiterals keeps the two ways into SQL closed: sqlb.Fmt and
// sqlb.Join take their SQL text as a string literal, and the query and
// store packages build no SQL with fmt or string concatenation.
func TestFormatsAreLiterals(t *testing.T) {
	root := filepath.Join("..", "..")
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			if rel == ".git" || rel == "bench" || rel == "test/compliance" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		inSQLPkg := false
		for _, p := range sqlPackages {
			inSQLPkg = inSQLPkg || strings.HasPrefix(rel, p)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.CallExpr:
				checkCall(t, fset, x, inSQLPkg)
			case *ast.BinaryExpr:
				if inSQLPkg && x.Op == token.ADD && (sqlLit(x.X) || sqlLit(x.Y)) {
					t.Errorf("%s: SQL built with +; use sqlb", fset.Position(x.Pos()))
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func checkCall(t *testing.T, fset *token.FileSet, c *ast.CallExpr, inSQLPkg bool) {
	sel, ok := c.Fun.(*ast.SelectorExpr)
	if !ok {
		return
	}
	pkg, ok := sel.X.(*ast.Ident)
	if !ok {
		return
	}
	switch {
	case pkg.Name == "sqlb" && sel.Sel.Name == "Fmt" && len(c.Args) > 0:
		if !isStringLit(c.Args[0]) {
			t.Errorf("%s: sqlb.Fmt format must be a string literal", fset.Position(c.Pos()))
		}
	case pkg.Name == "sqlb" && sel.Sel.Name == "Join" && len(c.Args) == 2:
		if !isStringLit(c.Args[1]) {
			t.Errorf("%s: sqlb.Join separator must be a string literal", fset.Position(c.Pos()))
		}
	case inSQLPkg && pkg.Name == "fmt" && strings.HasPrefix(sel.Sel.Name, "S") || inSQLPkg && pkg.Name == "fmt" && sel.Sel.Name == "Fprintf":
		for _, a := range c.Args {
			if sqlLit(a) {
				t.Errorf("%s: SQL built with fmt.%s; use sqlb.Fmt", fset.Position(c.Pos()), sel.Sel.Name)
				return
			}
		}
	}
}

func isStringLit(e ast.Expr) bool {
	b, ok := e.(*ast.BasicLit)
	return ok && b.Kind == token.STRING
}

func sqlLit(e ast.Expr) bool {
	b, ok := e.(*ast.BasicLit)
	if !ok || b.Kind != token.STRING {
		return false
	}
	s, err := strconv.Unquote(b.Value)
	return err == nil && sqlWord.MatchString(s)
}
