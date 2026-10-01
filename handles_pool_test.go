//go:build !race

package pando

import "testing"

// TestRetainedHandleRefusesUntilReissued pins the production
// lifecycle's documented window (REQ-batch-handle-lifetime): a tree
// handle kept out of an update closure refuses by panic between
// closures, and while a later update holds the committer's one write
// transaction with the handle reissued, the stale reference reads
// that closure's state — the window the race build closes. The write
// transaction is one object, so the reissue is certain.
func TestRetainedHandleRefusesUntilReissued(t *testing.T) {
	db, _ := openTemp(t, Options{})
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	var kept *Tree
	if err := db.Update(func(tx *Tx) error {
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
	if err := db.Update(func(tx *Tx) error {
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
	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	var txs [2]*Tx
	var handles [2]*Tree
	for i := range txs {
		if err := db.Update(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			txs[i], handles[i] = tx, tr
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	if txs[0] != txs[1] {
		t.Fatal("consecutive update closures were handed different transactions")
	}
	if handles[0] != handles[1] {
		t.Fatal("consecutive update closures were handed different handles for one tree")
	}
}
