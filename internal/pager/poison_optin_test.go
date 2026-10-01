package pager

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestEveryPagerTestOptsIntoPoison makes the poison opt-in structural:
// every Options literal in the package's tests — the benchmarks
// excepted, which measure the production allocator — names
// poisonRecycled, so a test cannot run unpoisoned by omission and
// pass a zero-assuming caller by scheduling luck.
func TestEveryPagerTestOptsIntoPoison(t *testing.T) {
	files, err := filepath.Glob("*_test.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	checked := 0
	for _, name := range files {
		if strings.HasSuffix(name, "_bench_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		f, err := parser.ParseFile(fset, name, src, 0)
		if err != nil {
			t.Fatal(err)
		}
		n, missing := optionsLiteralsMissingPoison(f)
		checked += n
		for _, pos := range missing {
			t.Errorf("%s: an Options literal without poisonRecycled", fset.Position(pos))
		}
	}
	if checked == 0 {
		t.Fatal("premise: no Options literal found")
	}
}

// optionsLiteralsMissingPoison counts the Options values f builds —
// composite literals written as Options or pager.Options, taken by
// address or not, the type-elided elements of slices, arrays and
// maps of Options or *Options at any nesting, a variable declared
// with the type and no value, and new(Options) — and returns the
// positions of those lacking the poisonRecycled key (a zero value
// lacks it by construction). One spelling is outside reach without
// type information: an Options field left zero inside an enclosing
// struct's literal.
func optionsLiteralsMissingPoison(f *ast.File) (n int, missing []token.Pos) {
	isOptions := func(e ast.Expr) bool {
		switch t := e.(type) {
		case *ast.Ident:
			return t.Name == "Options"
		case *ast.SelectorExpr:
			return t.Sel.Name == "Options"
		}
		return false
	}
	// elemOf is a container type's element type, pointers unwrapped;
	// nil for a type that is not a container.
	elemOf := func(e ast.Expr) ast.Expr {
		var elem ast.Expr
		switch t := e.(type) {
		case *ast.ArrayType:
			elem = t.Elt
		case *ast.MapType:
			elem = t.Value
		default:
			return nil
		}
		if star, ok := elem.(*ast.StarExpr); ok {
			elem = star.X
		}
		return elem
	}
	elided := map[*ast.CompositeLit]ast.Expr{} // the effective type of a type-elided literal
	ast.Inspect(f, func(node ast.Node) bool {
		switch v := node.(type) {
		case *ast.ValueSpec:
			if len(v.Values) == 0 && v.Type != nil && isOptions(v.Type) {
				for _, name := range v.Names {
					n++
					missing = append(missing, name.Pos())
				}
			}
			return true
		case *ast.CallExpr:
			if fn, ok := v.Fun.(*ast.Ident); ok && fn.Name == "new" && len(v.Args) == 1 && isOptions(v.Args[0]) {
				n++
				missing = append(missing, v.Pos())
			}
			return true
		case *ast.CompositeLit:
			typ := v.Type
			if typ == nil {
				typ = elided[v]
			}
			if elem := elemOf(typ); elem != nil {
				for _, e := range v.Elts {
					if kv, ok := e.(*ast.KeyValueExpr); ok {
						e = kv.Value
					}
					if inner, ok := e.(*ast.CompositeLit); ok && inner.Type == nil {
						elided[inner] = elem
					}
				}
				return true
			}
			if !isOptions(typ) {
				return true
			}
			n++
			for _, e := range v.Elts {
				if kv, ok := e.(*ast.KeyValueExpr); ok {
					if k, ok := kv.Key.(*ast.Ident); ok && k.Name == "poisonRecycled" {
						return true
					}
				}
			}
			missing = append(missing, v.Pos())
		}
		return true
	})
	return n, missing
}

// TestPoisonOptInLintReach pins the lint over every spelling of an
// Options value it must see, with the key and without.
func TestPoisonOptInLintReach(t *testing.T) {
	const src = `package x
var (
	a = Options{poisonRecycled: true}
	b = Options{MaxSize: 1}
	c = &Options{poisonRecycled: true, MaxSize: 1}
	d = &Options{}
	e = []Options{{poisonRecycled: true}, {MaxSize: 2}}
	f = map[string]Options{"k": {poisonRecycled: true}, "m": {}}
	g = pager.Options{poisonRecycled: true}
	h = pager.Options{MaxSize: 3}
	i = [1]Options{{}}
	j = []*Options{{poisonRecycled: true}}
	k = [][]Options{{{}}}
	m = new(Options)
	o = []map[string]Options{{"a": {poisonRecycled: true}}}
)
var l Options
`
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "x.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	n, missing := optionsLiteralsMissingPoison(file)
	if n != 16 {
		t.Fatalf("saw %d Options values, want 16", n)
	}
	var lines []int
	for _, pos := range missing {
		lines = append(lines, fset.Position(pos).Line)
	}
	want := []int{4, 6, 7, 8, 10, 11, 13, 14, 17}
	if len(lines) != len(want) {
		t.Fatalf("missing at lines %v, want %v", lines, want)
	}
	for i := range want {
		if lines[i] != want[i] {
			t.Fatalf("missing at lines %v, want %v", lines, want)
		}
	}
}
