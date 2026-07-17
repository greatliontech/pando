package tree

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// buildSmallTree puts enough entries through a writer to force real
// depth, returning the pager and root.
func buildSmallTree(t *testing.T, cfg node.Config, lc layoutCase, n int) (*memPager, *Tree) {
	t.Helper()
	m := newMemPager(cfg.PageSize)
	tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m)
	for i := 0; i < n; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("key-%06d", i)), []byte(fmt.Sprintf("val-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	return m, tr
}

// TestCorruptionBounds: every structural-corruption shape yields an
// error tagged ErrCorrupt — never a panic, never a silent wrong result.
func TestCorruptionBounds(t *testing.T) {
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}

	t.Run("foreign-type-byte", func(t *testing.T) {
		m, tr := buildSmallTree(t, cfg, lc, 2000)
		m.commitAll()
		rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
		// Stomp the root's type byte.
		m.arena[m.off(tr.Root())] = 0x7f
		_, _, err := rd.Get([]byte("key-000100"))
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v, want ErrCorrupt", err)
		}
	})

	t.Run("wrong-layout-type", func(t *testing.T) {
		m, tr := buildSmallTree(t, cfg, lc, 2000)
		m.commitAll()
		// A page of a type the FILE knows but this TREE does not declare.
		m.arena[m.off(tr.Root())] = node.PageLeafSegregated
		rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
		_, _, err := rd.Get([]byte("key-000100"))
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v, want ErrCorrupt", err)
		}
	})

	t.Run("dangling-page-id", func(t *testing.T) {
		m, tr := buildSmallTree(t, cfg, lc, 2000)
		m.commitAll()
		b := m.Page(tr.Root())
		if node.TypeOf(b) != lc.branch.Type() {
			t.Skip("tree too shallow for a branch root")
		}
		// Point the below-first child far beyond the frontier.
		lc.branch.SetChild(&cfg, b, -1, 1<<40)
		rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
		_, _, err := rd.Get([]byte("key-000000"))
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v, want ErrCorrupt", err)
		}
	})

	t.Run("descent-cycle", func(t *testing.T) {
		m, tr := buildSmallTree(t, cfg, lc, 2000)
		m.commitAll()
		b := m.Page(tr.Root())
		if node.TypeOf(b) != lc.branch.Type() {
			t.Skip("tree too shallow for a branch root")
		}
		// Route the below-first child back to the root: a cycle.
		lc.branch.SetChild(&cfg, b, -1, tr.Root())
		rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
		_, _, err := rd.Get([]byte("key-000000"))
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v, want ErrCorrupt", err)
		}
	})

	t.Run("digest-failure-surfaces", func(t *testing.T) {
		ccfg := cfg
		ccfg.Checksums = true
		m, tr := buildSmallTree(t, ccfg, lc, 500)
		m.commitAll()
		m.verifyErr[tr.Root()] = fmt.Errorf("digest mismatch (injected)")
		rd := NewReader(ccfg, lc.leaf, lc.branch, tr.Root(), m)
		_, _, err := rd.Get([]byte("key-000100"))
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v, want ErrCorrupt", err)
		}
	})
}

// TestExtentCorruption covers the overflow cross-checks: length
// mismatch, foreign head type, unreadable run, run-digest failure, and
// a tail-compare extent failure surfacing through the parked-error
// channel instead of a wrong comparison.
func TestExtentCorruption(t *testing.T) {
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64, Checksums: true}

	build := func(t *testing.T) (*memPager, *Tree, []byte, node.PageID) {
		m := newMemPager(cfg.PageSize)
		tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m)
		bigKey := append(bytes.Repeat([]byte{'K'}, 200), []byte("-tail")...)
		bigVal := bytes.Repeat([]byte{0x5a}, 6000)
		if err := tr.Put(bigKey, bigVal); err != nil {
			t.Fatal(err)
		}
		if err := tr.Put([]byte("small"), []byte("v")); err != nil {
			t.Fatal(err)
		}
		// Find the value extent's head: walk the leaf.
		var head node.PageID
		b := m.Page(tr.Root())
		var kb []byte
		tr.leaf.DecodeAll(&cfg, b, &kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
			if ve != nil {
				head = ve.Page
			}
		})
		if head == 0 {
			t.Fatal("no value extent found")
		}
		m.commitAll()
		return m, tr, bigKey, head
	}

	t.Run("length-mismatch", func(t *testing.T) {
		m, tr, bigKey, head := build(t)
		hb := m.arena[m.off(head):]
		le.PutUint64(hb[extLenOff:], 12345)
		rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
		_, _, err := rd.Get(bigKey)
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v, want ErrCorrupt", err)
		}
	})

	t.Run("foreign-head-type", func(t *testing.T) {
		m, tr, bigKey, head := build(t)
		m.arena[m.off(head)] = node.PageLeafInterleaved
		rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
		_, _, err := rd.Get(bigKey)
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v, want ErrCorrupt", err)
		}
	})

	t.Run("run-digest-mismatch", func(t *testing.T) {
		m, tr, bigKey, head := build(t)
		// Flip one content byte in the second follower page.
		m.arena[m.off(head+2)+7] ^= 0xff
		rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
		_, _, err := rd.Get(bigKey)
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v, want ErrCorrupt", err)
		}
	})

	t.Run("tail-compare-failure-parks", func(t *testing.T) {
		m, tr, bigKey, _ := build(t)
		// Corrupt the KEY extent: find it and stomp its head type byte,
		// then probe with a key sharing the full resident prefix so the
		// comparison must tie through the extent.
		var keyHead node.PageID
		b := m.Page(tr.Root())
		var kb []byte
		tr.leaf.DecodeAll(&cfg, b, &kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
			if ke != nil {
				keyHead = ke.Page
			}
		})
		if keyHead == 0 {
			t.Fatal("no key extent found")
		}
		m.arena[m.off(keyHead)] = 0x7f
		rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
		probe := append(bytes.Clone(bigKey[:cfg.InlineT]), []byte("-different-tail")...)
		_, _, err := rd.Get(probe)
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v, want ErrCorrupt", err)
		}
	})
}

// TestByteBalancedSplit is the split regression the sibling engine's
// ledger carries: entries of wildly uneven sizes around the pivot must
// split cleanly — a count-balanced pivot that ignores bytes would
// produce an infeasible half.
func TestByteBalancedSplit(t *testing.T) {
	for _, lc := range layoutCases()[:2] {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16}
			m := newMemPager(cfg.PageSize)
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m)
			oracle := map[string]string{}
			// Alternate tiny and near-threshold entries; interleave the
			// insert order so heavy entries cluster at page boundaries.
			tt := tr.inlineT
			for i := 0; i < 400; i++ {
				var k, v []byte
				if i%2 == 0 {
					k = []byte(fmt.Sprintf("k%03d", i))
					v = []byte("v")
				} else {
					k = append(bytes.Repeat([]byte{'x'}, tt-20), []byte(fmt.Sprintf("%06d", i))...)
					v = bytes.Repeat([]byte{'y'}, tt/2)
				}
				if err := tr.Put(k, v); err != nil {
					t.Fatalf("Put %d: %v", i, err)
				}
				oracle[string(k)] = string(v)
			}
			rng := testRNG()
			checkAgainst(t, tr, oracle, rng)
		})
	}
}

// TestPoisonedAbortOnly: a mutating operation failing mid-flight makes
// the tree abort-only — every later operation refuses until a rollback
// rewinds the state. Committing the half-applied residue (a replaced
// entry already gone, a splice done under a parked comparator error)
// must not be reachable by ignoring the error.
func TestPoisonedAbortOnly(t *testing.T) {
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64, Checksums: true}
	m := newMemPager(cfg.PageSize)
	tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m)
	bigKey := append(bytes.Repeat([]byte{'K'}, 200), []byte("-tail")...)
	if err := tr.Put(bigKey, []byte("v")); err != nil {
		t.Fatal(err)
	}
	m.commitAll()
	root := tr.Root()

	tr = NewWriter(cfg, lc.leaf, lc.branch, root, m)
	// Corrupt the key extent so the next tying operation fails.
	var keyHead node.PageID
	var kb []byte
	tr.leaf.DecodeAll(&cfg, m.Page(root), &kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
		if ke != nil {
			keyHead = ke.Page
		}
	})
	m.arena[m.off(keyHead)] = 0x7f
	probe := append(bytes.Clone(bigKey[:cfg.InlineT]), []byte("-other")...)
	if err := tr.Put(probe, []byte("x")); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Put over corrupt extent: %v, want ErrCorrupt", err)
	}
	if err := tr.Put([]byte("unrelated"), []byte("y")); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Put after poison: %v, want ErrPoisoned", err)
	}
	if _, _, err := tr.Get([]byte("unrelated")); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Get after poison: %v, want ErrPoisoned", err)
	}
	if _, err := tr.Delete([]byte("unrelated")); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Delete after poison: %v, want ErrPoisoned", err)
	}
	// Rollback rewinds and clears.
	tr.SetRoot(root, false)
	if tr.Poisoned() != nil {
		t.Fatal("rollback did not clear the poison")
	}
	if err := tr.Put([]byte("unrelated"), []byte("y")); err != nil {
		t.Fatalf("Put after rollback: %v", err)
	}
}

// TestParkedErrorScopedToOp: a stale parked comparator error (an error
// return that skipped checkTC, a panic unwind) must not fail a later,
// unrelated operation — operations clear the parking slot on entry.
func TestParkedErrorScopedToOp(t *testing.T) {
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	m, tr := buildSmallTree(t, cfg, lc, 100)
	_ = m
	tr.tcErr = fmt.Errorf("stale parked error")
	if _, ok, err := tr.Get([]byte("key-000050")); err != nil || !ok {
		t.Fatalf("Get under stale parked error: ok=%v err=%v", ok, err)
	}
	tr.tcErr = fmt.Errorf("stale parked error")
	if err := tr.Put([]byte("fresh"), []byte("v")); err != nil {
		t.Fatalf("Put under stale parked error: %v", err)
	}
}
