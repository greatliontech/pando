package pando

import (
	"bytes"
	"context"
	"fmt"
	"testing"
)

// TestBufferedTreeHoldsTheEmptyKey pins key neutrality at the key the
// merge cursor once lost: under a buffered branch, a tree holding the
// empty key — alone, and beside other keys — serves it through Get,
// First, Last, SeekGE, SeekLT and NextLogical exactly as a plain tree
// does (the plain shape runs as the reference), a nil probe being the
// empty key under either. The merge cursor took a zero-length key for
// "no candidate" and a nil probe for "unbounded".
func TestBufferedTreeHoldsTheEmptyKey(t *testing.T) {
	for _, keys := range [][][]byte{
		{{}},
		{{}, []byte("a")},
		{{}, []byte("a"), []byte("b")},
	} {
		for _, shape := range []TreeConfig{
			{Leaf: LeafSegregated, Branch: BranchBuffered},
			{Leaf: LeafInterleaved, Branch: BranchBuffered},
			{Leaf: LeafSegregated, Branch: BranchPlain},
		} {
			t.Run(fmt.Sprintf("%d-keys/leaf%d-branch%d", len(keys), shape.Leaf, shape.Branch), func(t *testing.T) {
				db, _ := openTemp(t, Options{})
				defer db.Close()
				if err := db.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.CreateTree("t", shape)
					if err != nil {
						return err
					}
					for _, k := range keys {
						if err := tr.Put(k, append([]byte("v"), k...)); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if err := db.View(func(tx *Tx) error {
					tr, err := tx.Tree("t")
					if err != nil {
						return err
					}
					if v, ok, err := tr.Get([]byte{}); err != nil || !ok || string(v) != "v" {
						return fmt.Errorf("get empty = %q,%v,%v", v, ok, err)
					}
					c := tr.Cursor()
					if !c.First() || len(c.Key()) != 0 || c.Key() == nil {
						return fmt.Errorf("first = %v key %v (nil %v)", c.Valid(), c.Key(), c.Key() == nil)
					}
					n := 1
					for c.Next() {
						n++
					}
					if c.Err() != nil || n != len(keys) {
						return fmt.Errorf("forward walk saw %d of %d, err %v", n, len(keys), c.Err())
					}
					if !c.Last() || !bytes.Equal(c.Key(), keys[len(keys)-1]) {
						return fmt.Errorf("last = %v %q", c.Valid(), c.Key())
					}
					n = 1
					for c.Prev() {
						n++
					}
					if c.Err() != nil || n != len(keys) {
						return fmt.Errorf("backward walk saw %d of %d, err %v", n, len(keys), c.Err())
					}
					if !c.SeekGE([]byte{}) || len(c.Key()) != 0 {
						return fmt.Errorf("seekGE empty = %v %q", c.Valid(), c.Key())
					}
					if !c.SeekLT([]byte{0}) || len(c.Key()) != 0 {
						return fmt.Errorf("seekLT {0} = %v %q", c.Valid(), c.Key())
					}
					if c.SeekLT([]byte{}) {
						return fmt.Errorf("seekLT empty landed on %q", c.Key())
					}
					// A nil probe is the empty key, under every branch.
					if c.SeekLT(nil) {
						return fmt.Errorf("seekLT nil landed on %q", c.Key())
					}
					if !c.SeekGE(nil) || len(c.Key()) != 0 {
						return fmt.Errorf("seekGE nil = %v %q", c.Valid(), c.Key())
					}
					c.First()
					if ok := c.NextLogical(); ok != (len(keys) > 1) || (ok && !bytes.Equal(c.Key(), keys[1])) {
						return fmt.Errorf("nextLogical from empty = %v %q", ok, c.Key())
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				// Deleted under a branch root — grown past one leaf first,
				// since a lone-leaf root deletes in place — the buffered
				// branch queues a delete message masking the leaf entry:
				// the empty key is gone from every walk, and the backward
				// walk terminates (a masked empty-key candidate fed back as
				// a nil bound would read as unbounded and loop).
				if err := db.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.Tree("t")
					if err != nil {
						return err
					}
					for i := 0; i < 64; i++ {
						k := append(bytes.Repeat([]byte{byte(0x80 + i)}, 196), byte(i))
						if err := tr.Put(k, []byte("w")); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if err := db.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.Tree("t")
					if err != nil {
						return err
					}
					_, err = tr.Delete([]byte{})
					return err
				}); err != nil {
					t.Fatal(err)
				}
				if err := db.View(func(tx *Tx) error {
					tr, err := tx.Tree("t")
					if err != nil {
						return err
					}
					if _, ok, err := tr.Get([]byte{}); ok || err != nil {
						return fmt.Errorf("deleted empty key: %v,%v", ok, err)
					}
					c := tr.Cursor()
					n := 0
					for ok := c.First(); ok; ok = c.Next() {
						if len(c.Key()) == 0 {
							return fmt.Errorf("forward walk served the deleted empty key")
						}
						n++
					}
					m := 0
					for ok := c.Last(); ok; ok = c.Prev() {
						if len(c.Key()) == 0 {
							return fmt.Errorf("backward walk served the deleted empty key")
						}
						m++
					}
					if want := len(keys) - 1 + 64; c.Err() != nil || n != want || m != want {
						return fmt.Errorf("after delete: forward %d, backward %d, want %d, err %v", n, m, want, c.Err())
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}
