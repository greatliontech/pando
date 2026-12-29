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

// TestHandleAndCursorFreelistsObeyCap verifies that discarding more than
// txMaxFreeHandles simultaneously open tree handles and cursors (and Scrub's
// scratch tree) caps freeH, freeT, freeC, and freeTC at txMaxFreeHandles and
// drops oversized tx.open map storage on release.
func TestHandleAndCursorFreelistsObeyCap(t *testing.T) {
	const burst = 160
	db, _ := openTemp(t, Options{})
	defer db.Close()

	if err := db.Update(context.Background(), func(tx *Tx) error {
		for i := range burst {
			tr, err := tx.CreateTree(
				string([]byte{'t', byte('a' + i/26), byte('a' + i%26)}),
				TreeConfig{},
			)
			if err != nil {
				return err
			}
			if err := tr.Put([]byte("k"), []byte("v")); err != nil {
				return err
			}
			cur := tr.Cursor()
			_ = cur.First()
		}
		if len(tx.open) == 0 {
			t.Fatal("expected burst to spill into tx.open")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	wtx := db.writeTx
	if len(wtx.freeH) != txMaxFreeHandles || len(wtx.freeT) != txMaxFreeHandles {
		t.Fatalf("writeTx handle/tree freelists = (%d, %d), want (%d, %d)",
			len(wtx.freeH), len(wtx.freeT), txMaxFreeHandles, txMaxFreeHandles)
	}
	if len(wtx.freeC) != txMaxFreeHandles || len(wtx.freeTC) != txMaxFreeHandles {
		t.Fatalf("writeTx cursor freelists = (%d, %d), want (%d, %d)",
			len(wtx.freeC), len(wtx.freeTC), txMaxFreeHandles, txMaxFreeHandles)
	}
	if wtx.open != nil {
		t.Fatalf("oversized writeTx.open map (%d entries) was not released", len(wtx.open))
	}

	// Fill a pooled View Tx's freeT to txMaxFreeHandles, then run Scrub and verify
	// Scrub's scratch tree also respects txMaxFreeHandles.
	var viewTx *Tx
	if err := db.View(func(tx *Tx) error {
		viewTx = tx
		names, err := tx.Trees(nil, nil)
		if err != nil {
			return err
		}
		for _, name := range names {
			tr, err := tx.Tree(name)
			if err != nil {
				return err
			}
			cur := tr.Cursor()
			_ = cur.First()
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(viewTx.freeT) != txMaxFreeHandles || len(viewTx.freeH) != txMaxFreeHandles ||
		len(viewTx.freeC) != txMaxFreeHandles || len(viewTx.freeTC) != txMaxFreeHandles {
		t.Fatalf("viewTx freelists after burst = (T=%d H=%d C=%d TC=%d), want all %d",
			len(viewTx.freeT), len(viewTx.freeH), len(viewTx.freeC), len(viewTx.freeTC), txMaxFreeHandles)
	}
	if _, err := db.Scrub(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(viewTx.freeT) > txMaxFreeHandles {
		t.Fatalf("Scrub grew viewTx.freeT to %d, exceeding %d", len(viewTx.freeT), txMaxFreeHandles)
	}

	// Exact boundary for tx.open retention vs release, including mid-tx DropTree
	// after tx.open grew past txMaxFreeHandles, and pendingUnits/snapPending caps.
	dbCap, _ := openTemp(t, Options{})
	defer dbCap.Close()

	// 1 + txMaxRestTrees + txMaxFreeHandles (96) open trees fills tx.open to
	// exactly txMaxFreeHandles: release() clears and retains tx.open != nil.
	const exactMapCapTrees = 1 + txMaxRestTrees + txMaxFreeHandles
	treeNameAt := func(prefix byte, idx int) string {
		return string([]byte{prefix, byte('a' + (idx/26)%26), byte('a' + idx%26), byte('0' + idx/676)})
	}
	if err := dbCap.Update(context.Background(), func(tx *Tx) error {
		for i := range exactMapCapTrees {
			if _, err := tx.CreateTree(treeNameAt('k', i), TreeConfig{}); err != nil {
				return err
			}
		}
		if len(tx.open) != txMaxFreeHandles || tx.openOversized {
			t.Fatalf("at exact cap: len(tx.open)=%d openOversized=%v, want %d and false",
				len(tx.open), tx.openOversized, txMaxFreeHandles)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if dbCap.writeTx.open == nil || len(dbCap.writeTx.open) != 0 {
		t.Fatalf("exact-cap tx.open should be retained empty, got nil=%v len=%d",
			dbCap.writeTx.open == nil, len(dbCap.writeTx.open))
	}
	if dbCap.writeTx.pendingUnits != nil {
		t.Fatalf("oversized pendingUnits (cap=%d) was not released", cap(dbCap.writeTx.pendingUnits))
	}

	// Opening > 96 trees (spilling > txMaxFreeHandles into tx.open) and dropping
	// them BEFORE closure return (plus taking a savepoint over > 64 pendingUnits)
	// must still nil tx.open, tx.pendingUnits, and tx.snapPending on release().
	const overMapCapTrees = exactMapCapTrees + 1
	if err := dbCap.Update(context.Background(), func(tx *Tx) error {
		for i := range overMapCapTrees {
			if _, err := tx.CreateTree(treeNameAt('m', i), TreeConfig{}); err != nil {
				return err
			}
		}
		if !tx.openOversized {
			t.Fatalf("expected openOversized=true at len(tx.open)=%d", len(tx.open))
		}
		_ = tx.snap()
		for i := range overMapCapTrees {
			if err := tx.DropTree(treeNameAt('m', i)); err != nil {
				return err
			}
		}
		if len(tx.open) != 0 {
			t.Fatalf("expected len(tx.open)==0 after dropping all burst trees, got %d", len(tx.open))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if dbCap.writeTx.open != nil || dbCap.writeTx.openOversized {
		t.Fatalf("mid-tx dropped oversized tx.open retained: open=%v openOversized=%v",
			dbCap.writeTx.open, dbCap.writeTx.openOversized)
	}
	if dbCap.writeTx.pendingUnits != nil || dbCap.writeTx.snapPending != nil {
		t.Fatalf("oversized pendingUnits/snapPending retained: cap=(%d, %d)",
			cap(dbCap.writeTx.pendingUnits), cap(dbCap.writeTx.snapPending))
	}

	// Standalone Tx.release() safety when tx.open has > txMaxFreeHandles entries directly.
	rawTx := &Tx{open: make(map[string]*Tree, txMaxFreeHandles+1)}
	for i := range txMaxFreeHandles + 1 {
		h := rawTx.allocHandle()
		h.t = rawTx.allocTree()
		rawTx.open[treeNameAt('r', i)] = h
	}
	rawTx.release()
	if rawTx.open != nil {
		t.Fatalf("standalone Tx.release failed to drop oversized open map: len=%d", len(rawTx.open))
	}

	// Cursor slice cap on discardHandle: <= txMaxFreeHandles retains h.cursors
	// backing array, whereas > txMaxFreeHandles nils h.cursors (cap == 0).
	dbCap.writeTx.freeH = nil
	var withinCapHandle *Tree
	if err := dbCap.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree(treeNameAt('k', 0))
		if err != nil {
			return err
		}
		withinCapHandle = tr
		for range txMaxFreeHandles {
			_ = tr.Cursor()
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if cap(withinCapHandle.cursors) < txMaxFreeHandles || len(withinCapHandle.cursors) != 0 {
		t.Fatalf("within-cap cursors slice = (len=%d, cap=%d), want len=0, cap>=%d",
			len(withinCapHandle.cursors), cap(withinCapHandle.cursors), txMaxFreeHandles)
	}

	var overCapHandle *Tree
	if err := dbCap.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree(treeNameAt('k', 0))
		if err != nil {
			return err
		}
		overCapHandle = tr
		for range txMaxFreeHandles + 1 {
			_ = tr.Cursor()
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if overCapHandle.cursors != nil || cap(overCapHandle.cursors) != 0 {
		t.Fatalf("oversized cursors slice retained on discardHandle: nil=%v cap=%d",
			overCapHandle.cursors == nil, cap(overCapHandle.cursors))
	}
}
