package pando

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"unsafe"

	"github.com/greatliontech/pando/internal/node"
)

// inMapping reports whether every byte of v lies inside a committed
// unit of the pager's mapping — the borrowed-reference contract's
// observable: a copy lives on the heap, outside every unit.
func inMapping(db *DB, v []byte) bool {
	if len(v) == 0 {
		return false
	}
	first := uintptr(unsafe.Pointer(unsafe.SliceData(v)))
	last := first + uintptr(len(v)) - 1
	hw := db.p.HighWater()
	var lo, hi uintptr
	for id := node.UnitID(0); id < hw; id++ {
		u := db.p.Run(id, 1)
		if len(u) == 0 {
			continue
		}
		base := uintptr(unsafe.Pointer(unsafe.SliceData(u)))
		if first >= base && first < base+uintptr(len(u)) {
			lo = base
		}
		if last >= base && last < base+uintptr(len(u)) {
			hi = base + uintptr(len(u))
		}
	}
	return lo != 0 && hi != 0
}

// TestReadsBorrowTheMapping pins the zero-copy contract on a tree with
// no stored-byte transform: an inline value and an overflow value read
// through Get are slices into the memory-mapped file, not copies, and
// the bytes a pinned snapshot borrowed stay valid — unchanged — across
// later commits that retire and reuse the pages the snapshot no longer
// shares, for as long as the snapshot is held.
func TestReadsBorrowTheMapping(t *testing.T) {
	for _, leaf := range []LeafLayout{LeafSegregated, LeafInterleaved} {
		t.Run(fmt.Sprintf("leaf%d", leaf), func(t *testing.T) { testReadsBorrowTheMapping(t, leaf) })
	}
}

func testReadsBorrowTheMapping(t *testing.T, leaf LeafLayout) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	inline := bytes.Repeat([]byte{0x5c}, 100)
	big := bytes.Repeat([]byte{0xa7}, 3*4096+17)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{Leaf: leaf})
		if err != nil {
			return err
		}
		if err := tr.Put([]byte("inline"), inline); err != nil {
			return err
		}
		return tr.Put([]byte("big"), big)
	}); err != nil {
		t.Fatal(err)
	}
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	var gotInline, gotBig []byte
	if err := snap.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		v, ok, err := tr.Get([]byte("inline"))
		if err != nil || !ok {
			return fmt.Errorf("inline: %v %v", ok, err)
		}
		gotInline = v
		v, ok, err = tr.Get([]byte("big"))
		if err != nil || !ok {
			return fmt.Errorf("big: %v %v", ok, err)
		}
		gotBig = v
		// The cursor's values borrow the same way.
		c := tr.Cursor()
		visited := 0
		for ok := c.First(); ok; ok = c.Next() {
			cv, err := c.Value()
			if err != nil {
				return err
			}
			if !inMapping(db, cv) {
				return fmt.Errorf("cursor value for %q was copied", c.Key())
			}
			visited++
		}
		if visited != 2 {
			return fmt.Errorf("cursor visited %d values, want 2", visited)
		}
		return c.Err()
	}); err != nil {
		t.Fatal(err)
	}
	if !inMapping(db, gotInline) {
		t.Fatal("the inline value was copied: its bytes lie outside the mapping")
	}
	if !inMapping(db, gotBig) {
		t.Fatal("the overflow value was copied or is not one contiguous mapped range")
	}
	// Overwrite both keys repeatedly: the old pages retire, and reuse
	// would rewrite them were the snapshot not pinning its state.
	for i := 0; i < 8; i++ {
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			if err := tr.Put([]byte("inline"), bytes.Repeat([]byte{byte(i)}, 100)); err != nil {
				return err
			}
			return tr.Put([]byte("big"), bytes.Repeat([]byte{byte(0x10 + i)}, len(big)))
		}); err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(gotInline, inline) {
		t.Fatal("a borrowed inline value changed under a held snapshot")
	}
	if !bytes.Equal(gotBig, big) {
		t.Fatal("a borrowed overflow value changed under a held snapshot")
	}
}
