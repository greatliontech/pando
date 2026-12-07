package pando

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// TestScopedChurnUnderPin pins the parallel-apply half of pin-aware
// reclamation: scoped batches applied over worker shards record
// their allocations through Fold, so churn born after a long-lived
// public Snapshot recycles (bounded file growth) while every read
// through the snapshot stays byte-stable. A shard-path recording
// fault would either unbound the growth (allocs unknown ->
// conservative blocking) or, worse, corrupt the pinned reads
// (a narrowed interval reusing referenced pages).
func TestScopedChurnUnderPin(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	db, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	names := []string{"a", "b", "c", "d", "e", "f"}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for _, name := range names {
			if _, err := tx.CreateTree(name, TreeConfig{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	val := make([]byte, 700)
	for i := range val {
		val[i] = 0x3C
	}
	seedTrees := func(stamp byte) error {
		done := make(chan error, len(names))
		for _, name := range names {
			go func(name string) {
				// Per-goroutine copy: the six writers must not share
				// a mutable value buffer.
				v := append([]byte(nil), val...)
				v[0] = stamp
				done <- db.UpdateScoped(context.Background(), []string{name}, func(tx *Tx) error {
					tr, err := tx.Tree(name)
					if err != nil {
						return err
					}
					for i := range 60 {
						if err := tr.Put([]byte{byte(i), 'k'}, v); err != nil {
							return err
						}
					}
					return nil
				})
			}(name)
		}
		for range names {
			if err := <-done; err != nil {
				return err
			}
		}
		return nil
	}
	if err := seedTrees(0x01); err != nil {
		t.Fatal(err)
	}

	// A warm pin engages alloc tracking, so the pages seeded next get
	// their alloc seqs recorded through the SHARD path (Fold). The pin
	// whose reads the test checks is taken right after that seeding:
	// its seq sits inside those pages' live intervals, so a recording
	// fault that skews alloc seqs upward makes them look born-after
	// and hands pinned-referenced pages back to the allocator.
	warm, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer warm.Close()
	for i := range 4 {
		if err := seedTrees(byte(0x10 + i)); err != nil {
			t.Fatal(err)
		}
	}
	// The pin-covered seeding must actually cross the shard path:
	// coalescing into a parallel batch is timing-dependent, so retry
	// until one fans out (each retry just COWs the same keys again).
	seeded := false
	for range 50 {
		pb := db.Stats().ParallelBatches
		if err := seedTrees(0x0F); err != nil {
			t.Fatal(err)
		}
		if db.Stats().ParallelBatches > pb {
			seeded = true
			break
		}
	}
	if !seeded {
		t.Fatal("pin-covered seeding never coalesced into a parallel batch")
	}

	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	pinnedVal := append([]byte(nil), val...)
	pinnedVal[0] = 0x0F

	for i := range 2 {
		if err := seedTrees(byte(0x18 + i)); err != nil {
			t.Fatal(err)
		}
	}
	st, _ := os.Stat(path)
	before := st.Size()
	for i := range 40 {
		if err := seedTrees(byte(0x20 + i)); err != nil {
			t.Fatal(err)
		}
		// The pinned state's bytes must never move under reuse —
		// across every tree, since which trees rode the parallel
		// batch is not observable from here.
		if err := snap.View(func(tx *Tx) error {
			for _, name := range names {
				tr, err := tx.Tree(name)
				if err != nil {
					return err
				}
				c := tr.Cursor()
				for k := range 60 {
					if !c.SeekGE([]byte{byte(k), 'k'}) {
						return fmt.Errorf("pinned key vanished (tree %s round %d)", name, i)
					}
					v, err := c.Value()
					if err != nil {
						return err
					}
					if !bytes.Equal(v, pinnedVal) {
						return fmt.Errorf("pinned read changed under scoped churn (tree %s round %d)", name, i)
					}
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	st, _ = os.Stat(path)
	grown := st.Size() - before
	// 40 rounds x 6 scoped trees x ~14 pages of churn each: without
	// shard-path alloc recording every page blocks conservatively and
	// the file grows by the full churn (~11MB probed); with it,
	// growth stays near the blocked-set floor (~72KB observed) — the
	// bound pins the property with headroom, not just the
	// catastrophe.
	if grown > 512<<10 {
		t.Fatalf("file grew %d bytes across scoped churn under a pin — shard allocations are not recorded (conservative blocking)", grown)
	}
	st2 := db.Stats()
	if st2.ReusedUnits == 0 {
		t.Fatal("no reuse under the pin — reclamation was not exercised")
	}
	// The point of this test is the SHARD path: without fanned-out
	// parallel batches it degenerates to the serial-register coverage
	// the pager-tier tests already have.
	if st2.ParallelBatches == 0 {
		t.Fatal("no parallel batches ran — the scoped churn never took the shard path")
	}
}
