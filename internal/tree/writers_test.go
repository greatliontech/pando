package tree

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// treeReaders are the exported methods of Tree that write no page:
// the reviewed boundary of the read-only guard. A method not named
// here must ask writable before anything else; a name here that no
// method carries fails the lint, so the list cannot go stale.
var treeReaders = map[string]bool{
	"Cursor": true, "Dirty": true, "Get": true, "Poisoned": true,
	"Reach": true, "ReachRecords": true, "ResetReader": true, "ResetWriter": true, "Root": true,
	"SetRoot": true, "Touch": true,
}

// treeFuncs are the package's exported functions: the constructors
// that bind a handle, and the registry's record codec and fixed
// layouts — none writes a page. A new exported function fails the
// lint until it is named here. The lint sees the package's surface as
// exported methods of Tree and exported functions; an exported method
// on another type reaching the tree's write helpers is outside its
// sight, and the reviewed boundary stands in for that.
var treeFuncs = map[string]bool{
	"NewReader": true, "NewWriter": true,
	"DecodeRegRecord": true, "EncodeRegRecord": true, "RegistryConfig": true, "RegistryLayouts": true,
}

// TestEveryExportedMutationAsksTheGuard makes the read-only guard's
// coverage structural: every exported method of Tree is either a
// reader named above, or asks writable before anything else —
// directly, or by handing its whole body to a Tree method that does.
// A new entry point that writes pages cannot be added without either
// naming itself a reader — the list is the reviewed boundary — or
// asking the guard first.
func TestEveryExportedMutationAsksTheGuard(t *testing.T) {
	names, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	var files []*ast.File
	for _, name := range names {
		if strings.HasSuffix(name, "_test.go") {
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
		files = append(files, f)
	}
	guarded, bad := unguardedTreeMutations(files, treeReaders, treeFuncs)
	for _, name := range bad {
		t.Errorf("exported %s is not a named reader and does not ask writable first", name)
	}
	if guarded < 7 {
		t.Fatalf("premise: %d exported Tree methods matched the guard, want at least seven", guarded)
	}
}

// unguardedTreeMutations returns how many exported methods of Tree the
// files declare that match the guard, and the names of the exported
// methods and functions that are neither named readers or functions
// nor guarded: guarded is asking writable as the first statement, or
// handing the whole body to a guarded Tree method (a forwarder,
// followed at most three deep). A named reader or function no
// declaration carries is reported too.
func unguardedTreeMutations(files []*ast.File, readers, funcs map[string]bool) (guardedCount int, bad []string) {
	methods := map[string]*ast.FuncDecl{}
	declared := map[string]bool{}
	for _, f := range files {
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			if fn.Recv == nil {
				if fn.Name.IsExported() {
					declared["func "+fn.Name.Name] = true
					if !funcs[fn.Name.Name] {
						bad = append(bad, "function "+fn.Name.Name)
					}
				}
				continue
			}
			// A Tree method is one on a named *Tree receiver; a value
			// receiver copies the writer and an unnamed one cannot ask
			// the guard, so an exported method of either shape is
			// reported outright.
			recv := fn.Recv.List[0].Type
			if star, ok := recv.(*ast.StarExpr); ok {
				recv = star.X
			}
			if id, ok := recv.(*ast.Ident); !ok || id.Name != "Tree" {
				continue
			}
			if _, isPtr := fn.Recv.List[0].Type.(*ast.StarExpr); !isPtr || len(fn.Recv.List[0].Names) == 0 {
				if fn.Name.IsExported() {
					bad = append(bad, "Tree method "+fn.Name.Name+" (receiver not a named *Tree)")
				}
				continue
			}
			methods[fn.Name.Name] = fn
		}
	}
	for name := range readers {
		if _, ok := methods[name]; !ok {
			bad = append(bad, "named reader "+name+" (no such method)")
		}
	}
	for name := range funcs {
		if !declared["func "+name] {
			bad = append(bad, "named function "+name+" (no such function)")
		}
	}
	var guarded func(name string, depth int) bool
	guarded = func(name string, depth int) bool {
		fn, ok := methods[name]
		if !ok || depth > 3 {
			return false
		}
		if asksWritableFirst(fn) {
			return true
		}
		if callee, ok := forwardsTo(fn); ok {
			return guarded(callee, depth+1)
		}
		return false
	}
	for name, fn := range methods {
		if !fn.Name.IsExported() || readers[name] {
			continue
		}
		if guarded(name, 0) {
			guardedCount++
			continue
		}
		bad = append(bad, "Tree method "+name)
	}
	sort.Strings(bad)
	return guardedCount, bad
}

// asksWritableFirst reports whether fn's first statement is the
// guard's refusal: `if err := t.writable(); err != nil { … return …
// err … }` — the call on the receiver, the error compared against nil
// with !=, and the branch ending in a return that carries it, so a
// guard whose answer is ignored or swallowed does not pass.
func asksWritableFirst(fn *ast.FuncDecl) bool {
	if len(fn.Body.List) == 0 {
		return false
	}
	ifs, ok := fn.Body.List[0].(*ast.IfStmt)
	if !ok || ifs.Init == nil {
		return false
	}
	as, ok := ifs.Init.(*ast.AssignStmt)
	if !ok || len(as.Rhs) != 1 || len(as.Lhs) != 1 {
		return false
	}
	call, ok := as.Rhs[0].(*ast.CallExpr)
	if !ok {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "writable" || !isReceiver(fn, sel.X) {
		return false
	}
	errName, ok := as.Lhs[0].(*ast.Ident)
	if !ok {
		return false
	}
	cond, ok := ifs.Cond.(*ast.BinaryExpr)
	if !ok || cond.Op != token.NEQ {
		return false
	}
	lhs, ok := cond.X.(*ast.Ident)
	rhs, ok2 := cond.Y.(*ast.Ident)
	if !ok || !ok2 || lhs.Name != errName.Name || rhs.Name != "nil" {
		return false
	}
	return returnsIdent(ifs.Body, errName.Name)
}

// isReceiver reports whether e names fn's receiver.
func isReceiver(fn *ast.FuncDecl, e ast.Expr) bool {
	id, ok := e.(*ast.Ident)
	return ok && fn.Recv != nil && len(fn.Recv.List[0].Names) > 0 && id.Name == fn.Recv.List[0].Names[0].Name
}

// returnsIdent reports whether the block's last statement is a return
// carrying the named identifier among its results.
func returnsIdent(b *ast.BlockStmt, name string) bool {
	if len(b.List) == 0 {
		return false
	}
	ret, ok := b.List[len(b.List)-1].(*ast.ReturnStmt)
	if !ok {
		return false
	}
	for _, r := range ret.Results {
		if id, ok := r.(*ast.Ident); ok && id.Name == name {
			return true
		}
	}
	return false
}

// forwardsTo reports the Tree method fn hands its whole body to: a
// one-statement body returning a single call on the receiver, or a
// two-statement body assigning from one and returning the last
// assigned name — the error — so a forwarder that swallows the
// guard's refusal does not pass.
func forwardsTo(fn *ast.FuncDecl) (string, bool) {
	var call *ast.CallExpr
	switch len(fn.Body.List) {
	case 1:
		ret, ok := fn.Body.List[0].(*ast.ReturnStmt)
		if !ok || len(ret.Results) != 1 {
			return "", false
		}
		call, _ = ret.Results[0].(*ast.CallExpr)
	case 2:
		as, ok := fn.Body.List[0].(*ast.AssignStmt)
		if !ok || len(as.Rhs) != 1 || len(as.Lhs) == 0 {
			return "", false
		}
		last, ok := as.Lhs[len(as.Lhs)-1].(*ast.Ident)
		if !ok || last.Name == "_" || !returnsIdent(fn.Body, last.Name) {
			return "", false
		}
		call, _ = as.Rhs[0].(*ast.CallExpr)
	default:
		return "", false
	}
	if call == nil {
		return "", false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || !isReceiver(fn, sel.X) {
		return "", false
	}
	return sel.Sel.Name, true
}

// TestGuardLintReach pins the lint over every shape it must judge: the
// guard first, after other work, with its answer ignored, swallowed
// or taken from another value; a forwarder to a guarded method (two
// deep too), to a reader, doing work first, or swallowing the error;
// a named reader; an unexported method the lint leaves alone; a
// forwarder cycling on itself; a value or unnamed receiver; the
// guard's comparison reversed (rejected, fail-closed); an exported
// function named or not; a named reader or function no declaration
// carries.
func TestGuardLintReach(t *testing.T) {
	const src = `package x
type Tree struct{}
type Other struct{}
func (o *Other) writable() error { return nil }
func (t *Tree) writable() error { return nil }
func (t *Tree) gate() error { return nil }
func (t *Tree) Good(k []byte) error { if err := t.writable(); err != nil { return err }; return nil }
func (t *Tree) GoodPair(k []byte) (bool, error) { if err := t.writable(); err != nil { return false, err }; return true, nil }
func (t *Tree) Late(k []byte) error { if err := t.gate(); err != nil { return err }; if err := t.writable(); err != nil { return err }; return nil }
func (t *Tree) Ignored() error { if err := t.writable(); err == nil { return nil }; return nil }
func (t *Tree) Swallowed() error { if err := t.writable(); err != nil { return nil }; return nil }
func (t *Tree) Other(o *Other) error { if err := o.writable(); err != nil { return err }; return nil }
func (t *Tree) Forward(k []byte) error { return t.Good(k) }
func (t *Tree) ForwardTwice(k []byte) error { return t.Forward(k) }
func (t *Tree) ForwardPair(k []byte) (bool, error) { ok, err := t.GoodPair(k); return ok, err }
func (t *Tree) ForwardSwallow(k []byte) bool { ok, _ := t.GoodPair(k); return ok }
func (t *Tree) ForwardReader() int { return t.Len() }
func (t *Tree) ForwardLate(k []byte) error { t.gate(); return t.Good(k) }
func (t *Tree) Loop(k []byte) error { return t.Loop(k) }
func (t Tree) ByValue(k []byte) error { if err := t.writable(); err != nil { return err }; return nil }
func (*Tree) Unnamed(k []byte) error { return nil }
func (t *Tree) Reversed(k []byte) error { if err := t.writable(); nil != err { return err }; return nil }
func (t *Tree) Len() int { return 0 }
func (t *Tree) helper() error { return nil }
func NewX() *Tree { return nil }
func Stray(t *Tree) {}
`
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "x.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	guarded, bad := unguardedTreeMutations([]*ast.File{f}, map[string]bool{"Len": true, "Gone": true}, map[string]bool{"NewX": true, "Vanished": true})
	if guarded != 5 {
		t.Fatalf("%d guarded, want 5 (Good, GoodPair, Forward, ForwardTwice, ForwardPair)", guarded)
	}
	want := []string{
		"Tree method ByValue (receiver not a named *Tree)", "Tree method ForwardLate",
		"Tree method ForwardReader", "Tree method ForwardSwallow", "Tree method Ignored",
		"Tree method Late", "Tree method Loop", "Tree method Other", "Tree method Reversed",
		"Tree method Swallowed", "Tree method Unnamed (receiver not a named *Tree)",
		"function Stray", "named function Vanished (no such function)", "named reader Gone (no such method)",
	}
	if strings.Join(bad, ",") != strings.Join(want, ",") {
		t.Fatalf("unguarded %v, want %v", bad, want)
	}
}
