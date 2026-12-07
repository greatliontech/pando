//go:build !race

package pando

import (
	"context"
	"testing"

	"github.com/greatliontech/pando/internal/tree"
)

// TestRetainedHandleRefusesUntilReissued pins the production
// lifecycle's documented window (REQ-batch-handle-lifetime): a tree
// handle kept out of an update closure refuses by panic between
// closures, and while a later update holds the committer's one write
// transaction with the handle reissued, the stale reference reads
// that closure's state — the window the race build closes. The write
// transaction is one object, so the reissue is certain.
func TestRetainedHandleRefusesUntilReissued(t *testing.T) {
	db, _ := openTemp(t, Options{})
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	var kept *Tree
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t")
		kept = tr
		return err
	}); err != nil {
		t.Fatal(err)
	}
	panicked := func(use func()) (p bool) {
		defer func() { p = recover() != nil }()
		use()
		return false
	}
	if !panicked(func() { kept.Get([]byte("k")) }) {
		t.Fatal("a handle retained past its closure served before any reissue")
	}
	revived := false
	if err := db.Update(context.Background(), func(tx *Tx) error {
		if _, err := tx.Tree("t"); err != nil {
			return err
		}
		revived = !panicked(func() { kept.Get([]byte("k")) })
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !revived {
		t.Fatal("the retained handle refused inside the closure that reissued its object — the window this test pins is gone, pin the new contract instead")
	}
	if !panicked(func() { kept.Get([]byte("k")) }) {
		t.Fatal("a retained handle served between closures after its reissue")
	}
}

// TestUpdateHandlesAreReissued pins the production pooling itself
// (REQ-batch-handle-lifetime's note): consecutive update closures
// are handed the committer's one write transaction and, for the same
// tree, the same handle object — no handle allocation per closure.
func TestUpdateHandlesAreReissued(t *testing.T) {
	db, _ := openTemp(t, Options{})
	if err := db.Update(context.Background(), func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	var txs [3]*Tx
	var handles [3]*Tree
	var trees [3]*tree.Tree
	for i := range txs {
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			txs[i], handles[i], trees[i] = tx, tr, tr.t
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i < 3; i++ {
		if txs[i] != txs[0] {
			t.Fatalf("update closure %d was handed a different transaction", i)
		}
		if handles[i] != handles[0] {
			t.Fatalf("update closure %d was handed a different handle for one tree", i)
		}
		if trees[i] != trees[0] {
			t.Fatalf("update closure %d was handed a different tree object for one tree", i)
		}
	}
}

// TestHandlePoolReusesTheLastFreed pins the pool's floor: a handle
// and its tree object freed by one discard are the ones the next
// allocation hands out, with one object free — an allocator that
// reuses only above some occupancy would strand the last one and
// allocate afresh in its place, which no closure could see while the
// pool holds more.
func TestHandlePoolReusesTheLastFreed(t *testing.T) {
	tx := &Tx{open: map[string]*Tree{}}
	h := tx.allocHandle()
	h.t = tx.allocTree()
	tr := h.t
	tx.open["x"] = h
	tx.discard("x")
	if len(tx.freeH) != 1 || len(tx.freeT) != 1 {
		t.Fatalf("one discard pooled %d handles and %d trees, want 1 and 1", len(tx.freeH), len(tx.freeT))
	}
	if got := tx.allocHandle(); got != h {
		t.Fatal("the next handle allocation did not reuse the one freed")
	}
	if got := tx.allocTree(); got != tr {
		t.Fatal("the next tree allocation did not reuse the one freed")
	}
	if len(tx.freeH) != 0 || len(tx.freeT) != 0 {
		t.Fatalf("reuse left %d handles and %d trees pooled, want none", len(tx.freeH), len(tx.freeT))
	}
}
