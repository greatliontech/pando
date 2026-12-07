//go:build race

package pando

import (
	"context"
	"fmt"
	"testing"
)

// TestRetainedHandlesRefuseEveryLaterUse pins the race build's
// lifecycle (REQ-batch-handle-lifetime): a transaction and a tree
// handle kept out of a read closure, and out of an update closure,
// refuse by panic between later closures and inside them — inside
// later reads and later updates alike, where production would have
// reissued the pooled objects behind the stale references — and a
// tree dropped and recreated within one closure hands the recreation
// a fresh handle, the dropped one refusing. Every check inside a
// closure reports through the closure's error: the closures run on
// the committer, where a test failure would end the committer instead.
func TestRetainedHandlesRefuseEveryLaterUse(t *testing.T) {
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
	var keptView *Tree
	var keptViewTx *Tx
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		keptView, keptViewTx = tr, tx
		return err
	}); err != nil {
		t.Fatal(err)
	}
	var keptUpd *Tree
	var keptUpdTx *Tx
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t")
		keptUpd, keptUpdTx = tr, tx
		return err
	}); err != nil {
		t.Fatal(err)
	}
	refuses := func(use func()) (refused bool) {
		defer func() { refused = recover() != nil }()
		use()
		return false
	}
	all := func(where string) error {
		for _, c := range []struct {
			name string
			use  func()
		}{
			{"view tree handle", func() { keptView.Get([]byte("k")) }},
			{"view transaction", func() { keptViewTx.Tree("t") }},
			{"update tree handle", func() { keptUpd.Get([]byte("k")) }},
			{"update transaction", func() { keptUpdTx.Tree("t") }},
		} {
			if !refuses(c.use) {
				return fmt.Errorf("%s served %s", c.name, where)
			}
		}
		return nil
	}
	// The objects themselves are fresh: a later update closure is
	// handed neither the kept transaction nor the kept handle.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		if tx == keptUpdTx || tr == keptUpd {
			return fmt.Errorf("a later update closure was handed a kept object")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for round := 0; round < 32; round++ {
		if err := all("between closures"); err != nil {
			t.Fatal(err)
		}
		if err := db.View(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			if _, _, err := tr.Get([]byte("k")); err != nil {
				return err
			}
			return all("inside a later read")
		}); err != nil {
			t.Fatal(err)
		}
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			if err := tr.Put([]byte(fmt.Sprintf("r%d", round)), []byte("v")); err != nil {
				return err
			}
			return all("inside a later update")
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Dropped and recreated within one closure: the drop releases the
	// handle into the transaction's own freelist in production, and
	// the recreation would be handed it back; under the race build
	// the freelist stays empty, the recreation is fresh and the
	// dropped handle refuses.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		dropped, err := tx.Tree("t")
		if err != nil {
			return err
		}
		if err := tx.DropTree("t"); err != nil {
			return err
		}
		fresh, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		if fresh == dropped {
			return fmt.Errorf("the recreated tree was handed the dropped handle")
		}
		if !refuses(func() { dropped.Get([]byte("k")) }) {
			return fmt.Errorf("the dropped handle served after the recreation")
		}
		return fresh.Put([]byte("k2"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
}
