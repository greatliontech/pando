package pando

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/tree"
)

// TestLayoutNamesPersistTheirPageType pins the registry record's
// layout bytes against the file-format contract: a tree created under
// a public layout name persists exactly the page type byte the
// format assigns that layout, every leaf and branch name, and a
// handle reads the same names back. A row in the layout table
// serving one layout under another's name is the fault this sees;
// a row dropped from the table surfaces as the unknown name.
func TestLayoutNamesPersistTheirPageType(t *testing.T) {
	leafBytes := map[LeafLayout]byte{
		LeafInterleaved: node.PageLeafInterleaved,
		LeafSegregated:  node.PageLeafSegregated,
	}
	branchBytes := map[BranchLayout]byte{
		BranchPlain:      node.PageBranchPlain,
		BranchSegregated: node.PageBranchSegBase,
		BranchBuffered:   node.PageBranchSegBuffer,
	}
	db, _ := openTemp(t, Options{})
	defer db.Close()
	for leaf, lb := range leafBytes {
		for branch, bb := range branchBytes {
			name := fmt.Sprintf("l%d-b%d", leaf, branch)
			cfg := TreeConfig{Leaf: leaf, Branch: branch}
			if err := db.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.CreateTree(name, cfg)
				if err != nil {
					return err
				}
				return tr.Put([]byte("k"), []byte("v"))
			}); err != nil {
				t.Fatal(err)
			}
			if err := db.View(func(tx *Tx) error {
				raw, ok, err := tx.reg().Get([]byte(name))
				if err != nil || !ok {
					return fmt.Errorf("registry read of %s: %v %v", name, ok, err)
				}
				rec, err := tree.DecodeRegRecord(raw)
				if err != nil {
					return err
				}
				if rec.LeafType != lb || rec.BranchType != bb {
					return fmt.Errorf("%s persisted layout bytes %#x/%#x, the format assigns %#x/%#x", name, rec.LeafType, rec.BranchType, lb, bb)
				}
				// One entry: the root is a leaf page, and its type
				// byte is the record's — the record names the
				// layout that wrote the tree's pages.
				if got := tx.r.Run(rec.Root, 1)[0]; got != rec.LeafType {
					return fmt.Errorf("%s root page type %#x, the record says %#x", name, got, rec.LeafType)
				}
				tr, err := tx.Tree(name)
				if err != nil {
					return err
				}
				if got := tr.Config(); got.Leaf != leaf || got.Branch != branch {
					return fmt.Errorf("%s reads back layouts %d/%d, created %d/%d", name, got.Leaf, got.Branch, leaf, branch)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// TestUnknownLayoutByteIsCorrupt pins the reader's refusal: a registry
// record whose layout byte names no layout — zero, the other class's
// byte, a non-node page type, or a byte beyond every type — resolves
// as ErrCorrupt rather than being served under a real layout's
// decoder. One byte is wrong at a time, so each refusal is its own
// column's.
func TestUnknownLayoutByteIsCorrupt(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	valid := tree.RegRecord{GroupTarget: 16, LeafType: node.PageLeafInterleaved, BranchType: node.PageBranchPlain}
	cases := map[string]tree.RegRecord{}
	for _, b := range []byte{0x00, node.PageBranchPlain, node.PageOverflowHead, 0xFF} {
		rec := valid
		rec.LeafType = b
		cases[fmt.Sprintf("leaf-%#x", b)] = rec
	}
	for _, b := range []byte{0x00, node.PageLeafInterleaved, node.PageOverflowHead, 0xFF} {
		rec := valid
		rec.BranchType = b
		cases[fmt.Sprintf("branch-%#x", b)] = rec
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for name, rec := range cases {
			if err := tx.reg().Put([]byte(name), tree.EncodeRegRecord(rec)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for name := range cases {
		err := db.View(func(tx *Tx) error { _, err := tx.Tree(name); return err })
		if !errors.Is(err, tree.ErrCorrupt) {
			t.Errorf("%s resolved with %v, want ErrCorrupt", name, err)
		}
	}
}

// TestLayoutTableMatchesNodeTypes pins exact set and cardinality parity
// between the root package's layoutRows() table and internal/node's
// canonical LeafTypes()/BranchTypes() enumerations.
func TestLayoutTableMatchesNodeTypes(t *testing.T) {
	rows := layoutRows()
	wantLeaves := node.LeafTypes()
	if len(rows.leaf) != len(wantLeaves) {
		t.Fatalf("leaf row count = %d, node.LeafTypes = %d", len(rows.leaf), len(wantLeaves))
	}
	var gotLeaves []byte
	for _, r := range rows.leaf {
		gotLeaves = append(gotLeaves, r.impl.Type())
	}
	slices.Sort(gotLeaves)
	sortedWantLeaves := slices.Clone(wantLeaves[:])
	slices.Sort(sortedWantLeaves)
	if !slices.Equal(gotLeaves, sortedWantLeaves) {
		t.Fatalf("leaf types = %x, want %x", gotLeaves, sortedWantLeaves)
	}

	wantBranches := node.BranchTypes()
	if len(rows.branch) != len(wantBranches) {
		t.Fatalf("branch row count = %d, node.BranchTypes = %d", len(rows.branch), len(wantBranches))
	}
	var gotBranches []byte
	for _, r := range rows.branch {
		gotBranches = append(gotBranches, r.impl.Type())
	}
	slices.Sort(gotBranches)
	sortedWantBranches := slices.Clone(wantBranches[:])
	slices.Sort(sortedWantBranches)
	if !slices.Equal(gotBranches, sortedWantBranches) {
		t.Fatalf("branch types = %x, want %x", gotBranches, sortedWantBranches)
	}
}
