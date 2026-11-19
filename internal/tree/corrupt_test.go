package tree

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// buildSmallTree puts enough entries through a writer to force real
// depth, returning the pager and root.
func buildSmallTree(t *testing.T, cfg node.Config, lc layoutCase, n int) (*memPager, *Tree) {
	t.Helper()
	m := newMemPager()
	tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
	for i := 0; i < n; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("key-%06d", i)), []byte(fmt.Sprintf("val-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	return m, tr
}

// TestCorruptionBounds: every structural-corruption shape the tree
// tier itself detects — a foreign type byte, a dangling id, a cycle,
// a digest failure — yields an error tagged ErrCorrupt, never a
// silent wrong result. In-page rot is the node tier's: its readers
// answer any byte content with a verdict (the node package's rot
// oracle), and the root package pins a page rotted after its
// verification at the public surface.
func TestCorruptionBounds(t *testing.T) {
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}

	t.Run("foreign-type-byte", func(t *testing.T) {
		m, tr := buildSmallTree(t, cfg, lc, 2000)
		m.commitAll()
		rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
		// Stomp the root's type byte.
		m.arenaAt(tr.Root())[0] = 0x7f
		_, _, err := rd.Get([]byte("key-000100"))
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v, want ErrCorrupt", err)
		}
	})

	t.Run("wrong-layout-type", func(t *testing.T) {
		m, tr := buildSmallTree(t, cfg, lc, 2000)
		m.commitAll()
		// A page of a type the FILE knows but this TREE does not declare.
		m.arenaAt(tr.Root())[0] = node.PageLeafSegregated
		rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
		_, _, err := rd.Get([]byte("key-000100"))
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v, want ErrCorrupt", err)
		}
	})

	t.Run("dangling-page-id", func(t *testing.T) {
		m, tr := buildSmallTree(t, cfg, lc, 2000)
		m.commitAll()
		b := m.Unit(tr.Root())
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
		b := m.Unit(tr.Root())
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

	build := func(t *testing.T) (*memPager, *Tree, []byte, node.UnitID) {
		m := newMemPager()
		tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
		bigKey := append(bytes.Repeat([]byte{'K'}, 200), []byte("-tail")...)
		bigVal := bytes.Repeat([]byte{0x5a}, 6000)
		if err := tr.Put(bigKey, bigVal); err != nil {
			t.Fatal(err)
		}
		if err := tr.Put([]byte("small"), []byte("v")); err != nil {
			t.Fatal(err)
		}
		// Find the value extent's head: walk the leaf.
		var head node.UnitID
		b := m.Unit(tr.Root())
		var kb []byte
		decodeAll(tr.leaf, &cfg, b, &kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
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
		hb := m.arenaAt(head)
		le.PutUint64(hb[node.ExtentLenOff:], 12345)
		rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
		_, _, err := rd.Get(bigKey)
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v, want ErrCorrupt", err)
		}
	})

	t.Run("foreign-head-type", func(t *testing.T) {
		m, tr, bigKey, head := build(t)
		m.arenaAt(head)[0] = node.PageLeafInterleaved
		rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
		_, _, err := rd.Get(bigKey)
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v, want ErrCorrupt", err)
		}
	})

	t.Run("run-digest-mismatch", func(t *testing.T) {
		m, tr, bigKey, head := build(t)
		// Flip one content byte in the second follower page.
		m.arenaAt(head + 2)[7] ^= 0xff
		rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
		_, _, err := rd.Get(bigKey)
		if !errors.Is(err, node.ErrCorrupt) || !errors.Is(err, node.ErrDigest) {
			t.Fatalf("got %v, want the digest verdict", err)
		}
	})

	t.Run("tail-compare-failure-parks", func(t *testing.T) {
		m, tr, bigKey, _ := build(t)
		// Corrupt the KEY extent: find it and stomp its head type byte,
		// then probe with a key sharing the full resident prefix so the
		// comparison must tie through the extent.
		var keyHead node.UnitID
		b := m.Unit(tr.Root())
		var kb []byte
		decodeAll(tr.leaf, &cfg, b, &kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
			if ke != nil {
				keyHead = ke.Page
			}
		})
		if keyHead == 0 {
			t.Fatal("no key extent found")
		}
		m.arenaAt(keyHead)[0] = 0x7f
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
			m := newMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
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
	m := newMemPager()
	tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
	bigKey := append(bytes.Repeat([]byte{'K'}, 200), []byte("-tail")...)
	if err := tr.Put(bigKey, []byte("v")); err != nil {
		t.Fatal(err)
	}
	m.commitAll()
	root := tr.Root()

	tr = NewWriter(cfg, lc.leaf, lc.branch, root, m, nil)
	// Corrupt the key extent so the next tying operation fails.
	var keyHead node.UnitID
	var kb []byte
	decodeAll(tr.leaf, &cfg, m.Unit(root), &kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
		if ke != nil {
			keyHead = ke.Page
		}
	})
	m.arenaAt(keyHead)[0] = 0x7f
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

// TestOverflowExtentFailureSurfaces: extent-read failures inside the
// write and merge paths surface as errors, never as silent wrong
// results — the tied-split materialize, the branch-split median, and
// the merge cursor's separator lows all read extents.
func TestOverflowExtentFailureSurfaces(t *testing.T) {
	pad := strings.Repeat("Q", 80)
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}

	// Merge cursor: corrupt an overflow separator's extent head on a
	// buffered tree; every positioning op must fail loudly.
	mb := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mb, nil)
	for i := 0; i < 3000; i++ {
		if err := tr.Put([]byte(pad+fmt.Sprintf("/%06d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if treeDepth(t, tr) < 2 {
		t.Fatal("harness: too shallow")
	}
	// Find an overflow separator extent by walking the root's children.
	var extHead node.UnitID
	var kb []byte
	rb := tr.r.Run(tr.root, tr.runUnits)
	decodeSeps(tr.branch, &tr.cfg, rb, &kb, func(s node.Sep) {
		if s.KeyExt != nil && extHead == 0 {
			extHead = s.KeyExt.Page
		}
	})
	if extHead == 0 {
		// Separators may sit a level down.
		kid := tr.branch.Ptr0(&tr.cfg, rb)
		kb = kb[:0]
		decodeSeps(tr.branch, &tr.cfg, tr.r.Run(kid, tr.runUnits), &kb, func(s node.Sep) {
			if s.KeyExt != nil && extHead == 0 {
				extHead = s.KeyExt.Page
			}
		})
	}
	if extHead == 0 {
		t.Fatal("harness: no overflow separator found")
	}
	mb.arenaAt(extHead)[0] = 0x7f // foreign type byte: extent read fails
	c := tr.Cursor()
	if c.First() && c.Err() == nil {
		// First may succeed if the corrupted separator sits outside the
		// leftmost path; a full scan must hit it.
		for c.Next() {
		}
	}
	if c.Err() == nil {
		t.Fatal("scan over a corrupt separator extent: no error")
	}
	c2 := tr.Cursor()
	if c2.Last() && c2.Err() == nil {
		for c2.Prev() {
		}
	}
	if c2.Err() == nil {
		t.Fatal("backward walk over a corrupt separator extent: no error")
	}

	// Write path: a tied overflow split whose materialize must read a
	// corrupt extent errors and poisons.
	mp := newMemPager()
	wr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mp, nil)
	long := strings.Repeat("W", 200)
	for i := 0; i < 40; i++ {
		if err := wr.Put([]byte(long+fmt.Sprintf("%03da", i)), bytes.Repeat([]byte{'v'}, 60)); err != nil {
			t.Fatal(err)
		}
	}
	// Corrupt every key extent head in the tree, then force splits with
	// further tied inserts until an error surfaces.
	var heads []node.UnitID
	walkExt := func() {
		heads = heads[:0]
		var rec func(id node.UnitID)
		rec = func(id node.UnitID) {
			b := wr.r.Run(id, wr.runUnits)
			var kb2 []byte
			if node.TypeOf(b) == wr.leaf.Type() {
				decodeAll(wr.leaf, &wr.cfg, b, &kb2, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
					if ke != nil {
						heads = append(heads, ke.Page)
					}
				})
				return
			}
			rec(wr.branch.Ptr0(&wr.cfg, b))
			decodeSeps(wr.branch, &wr.cfg, b, &kb2, func(s node.Sep) { rec(s.Ptr) })
		}
		rec(wr.root)
	}
	walkExt()
	if len(heads) == 0 {
		t.Fatal("harness: no key extents")
	}
	for _, h := range heads {
		mp.arenaAt(h)[0] = 0x7f
	}
	var gotErr error
	for i := 0; i < 40 && gotErr == nil; i++ {
		gotErr = wr.Put([]byte(long+fmt.Sprintf("%03db", i)), bytes.Repeat([]byte{'v'}, 60))
	}
	if gotErr == nil {
		t.Fatal("puts over corrupt key extents: no error")
	}
	if wr.Poisoned() == nil {
		t.Fatal("tree not poisoned after an extent failure mid-write")
	}
}

// TestOverflowDescendTieFailureSurfaces: the descend compare itself
// (DescendIdx/SeekGroup through TailCompare) can tie through an
// overflow separator's extent. A failed tail read parks the
// conservative equal; the merge cursor must surface it — a silent
// mis-route would land on a CLEAN plain separator and return a wrong
// result without any error. The fixture mixes plain separators (short
// keys) with overflow ones (a long-shared-prefix cluster), corrupts
// only the overflow separators' extents, and probes with a tying key.
func TestOverflowDescendTieFailureSurfaces(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
	longPrefix := "L" + strings.Repeat("Q", 70)
	mb := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mb, nil)
	for i := 0; i < 1500; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("A%04d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 800; i++ {
		if err := tr.Put([]byte(longPrefix+fmt.Sprintf("%04d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if treeDepth(t, tr) < 2 {
		t.Fatal("harness: too shallow")
	}
	// Corrupt exactly ONE overflow separator's extent — the first at
	// the root. The tie on it mis-routes PAST it, and everything on
	// the mis-routed landing path (the neighbouring separators'
	// boundaries, the leaf extents) stays clean: without the descend
	// guard the wrong result returns with no error at all. Corrupting
	// more would make every landing loud through sepLow and mask the
	// guard under audit.
	corrupted := false
	var kb []byte
	rb := tr.r.Run(tr.root, tr.runUnits)
	decodeSeps(tr.branch, &tr.cfg, rb, &kb, func(s node.Sep) {
		if s.KeyExt != nil && !corrupted {
			mb.arenaAt(s.KeyExt.Page)[0] = 0x7f
			corrupted = true
		}
	})
	if !corrupted {
		t.Fatal("harness: no overflow separator at the root to corrupt")
	}
	// Harness self-check: the probe's resident prefix must equal the
	// corrupted separator's — otherwise the descend never ties and a
	// "no error" failure below would read as a guard regression when
	// it is fixture drift.
	kb = kb[:0]
	tied := false
	decodeSeps(tr.branch, &tr.cfg, rb, &kb, func(s node.Sep) {
		if s.KeyExt != nil && bytes.HasPrefix(s.Key, []byte(longPrefix[:64])) {
			tied = true
		}
	})
	if !tied {
		t.Fatal("harness drift: no root separator shares the probe's resident prefix")
	}
	// A probe tying through the corrupted separators' resident prefix
	// where the tie DECIDES the route: the bare prefix sorts below
	// every long key (their strict prefix), so the true route is the
	// leftmost long-cluster child — but a parked conservative equal
	// routes to the LAST child, whose landing resolves without any
	// further corrupt read (no sepLow at the right edge, clean leaf
	// extents): silently wrong unless the descend guard surfaces it.
	probe := []byte(longPrefix)
	c := tr.Cursor()
	c.SeekGE(probe)
	if c.Err() == nil {
		t.Fatal("SeekGE tying through a corrupt separator extent: no error")
	}
	// The backward arm surfaces loudly through fullSepLow regardless
	// of the tc guards (see TestOverflowBackwardTieFailureSurfaces for
	// the backward pin); asserted here only for the error contract.
	c2 := tr.Cursor()
	c2.SeekLT(probe)
	if c2.Err() == nil {
		t.Fatal("SeekLT tying through a corrupt separator extent: no error")
	}
}

// TestOverflowBackwardTieFailureSurfaces: the backward path's descend
// compares (predCandidate's DescendIdx, leafPred's SeekGroup) also tie
// through overflow extents. The walk must surface an error, never a
// silent wrong or missing predecessor. Probed evidence: removing BOTH
// backward tc guards still passes this test — conservative ties only
// overshoot (equal keeps restarts eligible), and every overshot
// group's decode hits the corrupt restart entry loudly in the scan
// sink — so the guards are early surfacing, not the only barrier;
// this test pins the barrier itself.
func TestOverflowBackwardTieFailureSurfaces(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 4, InlineT: 64}
	longPrefix := "L" + strings.Repeat("Q", 70)
	mb := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mb, nil)
	for i := 0; i < 400; i++ {
		if err := tr.Put([]byte(longPrefix+fmt.Sprintf("%04d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	// Corrupt EVERY long key's extent in the leaves: any group decode
	// or restart tie over them must then fail.
	corrupted := 0
	var walk func(id node.UnitID)
	var kb []byte
	walk = func(id node.UnitID) {
		b := tr.r.Run(id, tr.runUnits)
		if b == nil {
			return
		}
		if node.TypeOf(b) == tr.leaf.Type() {
			decodeAll(tr.leaf, &tr.cfg, b, &kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
				if ke != nil {
					mb.arenaAt(ke.Page)[0] = 0x7f
					corrupted++
				}
			})
			return
		}
		var kids []node.UnitID
		kids = append(kids, tr.branch.Ptr0(&tr.cfg, b))
		kb = kb[:0]
		decodeSeps(tr.branch, &tr.cfg, b, &kb, func(s node.Sep) {
			kids = append(kids, s.Ptr)
		})
		for _, kid := range kids {
			walk(kid)
		}
	}
	walk(tr.root)
	if corrupted < 2 {
		t.Fatalf("harness: %d corrupt leaf key extents, want adjacent overflow restarts", corrupted)
	}
	c := tr.Cursor()
	if c.SeekLT([]byte(longPrefix + "0200")) {
		_ = c.Key()
	}
	if c.Err() == nil {
		t.Fatal("SeekLT over corrupt overflow restarts: no error")
	}
	c2 := tr.Cursor()
	c2.Last()
	if c2.Err() == nil {
		t.Fatal("Last over corrupt overflow restarts: no error")
	}
}

// TestShadowRefusesForeignType pins the shadow site's typing: a page
// whose type byte is not this tree's leaf or branch — a byte the
// file does not know, a sidecar's, the other leaf layout's — is
// refused as corrupt BEFORE a shadow is allocated, never attributed
// to a kind and never handed to a caller as a branch (the range
// delete's descent, the buffered root and drain each shadow first
// and act on the type the shadow reports).
func TestShadowRefusesForeignType(t *testing.T) {
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	for _, tc := range []struct {
		name string
		typ  byte
	}{
		{"unknown byte", 0x7f},
		{"sidecar", node.PageBufferSidecar},
		{"other leaf layout", node.PageLeafSegregated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, tr := buildSmallTree(t, cfg, lc, 2000)
			m.commitAll()
			m.arenaAt(tr.Root())[0] = tc.typ
			next := m.next
			err := tr.DeleteRange([]byte("key-000100"), []byte("key-000200"))
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("bounded delete through a root typed %#x = %v, want ErrCorrupt", tc.typ, err)
			}
			if m.next != next {
				t.Fatalf("the refused shadow allocated: next unit %d, was %d", m.next, next)
			}
		})
	}
	// The writable arm: a unit handed out earlier in the batch is
	// writable whatever it holds — a fresh sidecar, an overflow run,
	// another tree's page — and a committed pointer stomped to name it
	// (checksums off) reaches it without a shadow. The arm must type it
	// like a shadow: refuse, never route on a bare type comparison
	// (which walks a sidecar as a branch and panics).
	t.Run("batch-writable child of foreign type", func(t *testing.T) {
		m, tr := buildSmallTree(t, cfg, lc, 2000)
		m.commitAll()
		fresh, fb := m.AllocRun(1)
		fb[0] = node.PageBufferSidecar
		root := m.arenaAt(tr.Root())
		for i := -1; i < node.Count(root); i++ {
			tr.branch.SetChild(&tr.cfg, root, i, fresh)
		}
		if err := tr.Put([]byte("key-000150"), []byte("x")); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("put through a batch-writable foreign-typed child = %v, want ErrCorrupt", err)
		}
	})
}

// TestMergeCursorRefusesForeignChild: every page the merge cursor
// reads is typed through the tree's one classification — a child
// whose type byte is neither node kind surfaces as corrupt, named,
// never decoded as a branch because it is not a leaf. Pinned on each
// read: the backward step's child walk, the descent, and a seek's
// landing on a page the hint walk reached; and pinned by outcome —
// a child crafted so a garbage decode would succeed makes an untyped
// walk answer "no predecessor" over every key below the bound (ptr0's
// whole leaf), silently.
func TestMergeCursorRefusesForeignChild(t *testing.T) {
	type fixture struct {
		m     *memPager
		tr    *Tree
		cfg   node.Config
		sep0  []byte
		sep1  []byte
		child node.UnitID // ptr0's child
		next  node.UnitID // the first separator's child
	}
	build := func(t *testing.T) fixture {
		t.Helper()
		cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: 1}
		m := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
		for i := 0; i < 2000; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("key-%06d", i)), []byte(fmt.Sprintf("val-%d", i))); err != nil {
				t.Fatal(err)
			}
		}
		bb := node.BranchBuffered{}
		root := m.Unit(tr.Root())
		if node.TypeOf(root) != bb.Type() || bb.SepCount(&cfg, root) < 2 {
			t.Fatal("test premise broken: the root is not a buffered branch over several children")
		}
		var kb []byte
		s0 := sepAt(bb, &cfg, root, 0, &kb)
		sep0, next := bytes.Clone(s0.Key), s0.Ptr
		sep1 := bytes.Clone(sepAt(bb, &cfg, root, 1, &kb).Key)
		return fixture{m: m, tr: tr, cfg: cfg, sep0: sep0, sep1: sep1, child: bb.Ptr0(&cfg, root), next: next}
	}
	named := func(t *testing.T, err error, id node.UnitID, what string) {
		t.Helper()
		want := fmt.Sprintf("page %d type 0x7f", id)
		if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), want) {
			t.Fatalf("%s: err %v, want ErrCorrupt naming %q", what, err, want)
		}
	}
	t.Run("backward-step", func(t *testing.T) {
		f := build(t)
		// The backward step from the first separator probes child 1
		// (no key below the bound there) and then walks into ptr0's
		// child — stomped to a type neither node kind. The refusal
		// must come from typing the child, not from whatever a
		// garbage decode of it happens to dereference next.
		f.m.arenaAt(f.child)[0] = 0x7f
		c := f.tr.Cursor()
		c.SeekLT(f.sep0)
		named(t, c.Err(), f.child, "SeekLT over a foreign child")
	})
	t.Run("descent", func(t *testing.T) {
		f := build(t)
		f.m.arenaAt(f.child)[0] = 0x7f
		c := f.tr.Cursor()
		c.First()
		named(t, c.Err(), f.child, "First over a foreign child")
	})
	t.Run("landing", func(t *testing.T) {
		f := build(t)
		c := f.tr.Cursor()
		if !c.SeekGE(f.sep1) || c.Err() != nil {
			t.Fatalf("seek into the second separator's child: valid %v err %v", c.Valid(), c.Err())
		}
		// A second seek from the cached path lands on the first
		// separator's child — stomped between the seeks.
		f.m.arenaAt(f.next)[0] = 0x7f
		c.SeekGE(f.sep0)
		named(t, c.Err(), f.next, "a seek landing on a foreign child")
	})
	t.Run("silent-wrong-answer", func(t *testing.T) {
		f := build(t)
		bb := node.BranchBuffered{}
		root := f.m.Unit(f.tr.Root())
		// Premise: the root's whole buffered run — the in-page run
		// and any linked sidecar's, as the backward step reads it —
		// holds no message below the first separator, so the step's
		// answer rests on the children alone.
		run, err := f.tr.bufferedRun(f.tr.Root(), root)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < run.Len(); i++ {
			m, err := run.At(i)
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Compare(m.Key, f.sep0) < 0 {
				t.Fatal("test premise broken: the root buffers a key below the first separator")
			}
		}
		// ptr0's child rebuilt as a zero-separator branch over the
		// first separator's child — a page a garbage decode walks
		// through to keys all at or above the bound — under a foreign
		// type byte. An untyped walk answers "no predecessor" with
		// no error, over every key below the bound: ptr0's whole leaf.
		cb := f.m.arenaAt(f.child)
		if bb.Build(&f.cfg, cb, nil, f.next) != 0 {
			t.Fatal("empty branch build")
		}
		cb[0] = 0x7f
		c := f.tr.Cursor()
		if c.SeekLT(f.sep0) || c.Valid() {
			t.Fatal("SeekLT landed on a key through a foreign child")
		}
		named(t, c.Err(), f.child, "SeekLT through a crafted foreign child")
	})
}

// TestSidecarFetchRefusesForeignPage: the tree's read of a linked
// sidecar is the typed read — a linked page whose type byte is not the
// sidecar's surfaces as corrupt, named, before any run is decoded
// from it.
func TestSidecarFetchRefusesForeignPage(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: 1}
	m := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
	bb := node.BranchBuffered{}
	var sid node.UnitID
	for i := 0; i < 200000; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("key-%06d", i)), []byte(fmt.Sprintf("val-%d", i))); err != nil {
			t.Fatal(err)
		}
		if root := m.Unit(tr.Root()); node.TypeOf(root) == bb.Type() {
			if id, has := sidecar(bb, &cfg, root); has {
				sid = id
				break
			}
		}
	}
	if sid == 0 {
		t.Fatal("test premise broken: the root never linked a sidecar")
	}
	m.arenaAt(sid)[0] = 0x7f
	c := tr.Cursor()
	c.First()
	want := fmt.Sprintf("page %d type 0x7f", sid)
	if err := c.Err(); !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), want) {
		t.Fatalf("a scan over a foreign sidecar: err %v, want ErrCorrupt naming %q", err, want)
	}
}

// TestBoundsRecomputeRefusesForeignChild: a branch rebuild recomputes
// its suffix bounds over its children, and a child whose type byte is
// neither node kind is corrupt — refused, named — never a source of
// bounds that would prune or admit the wrong subtrees silently.
func TestBoundsRecomputeRefusesForeignChild(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, SuffixWidth: 8}
	m := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchSegregated{}, 0, m, nil)
	for i := 0; i < 2000; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("key-%06d", i)), []byte(fmt.Sprintf("val-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	sb := node.BranchSegregated{}
	root := m.Unit(tr.Root())
	if node.TypeOf(root) != sb.Type() || sb.SepCount(&cfg, root) < 2 {
		t.Fatal("test premise broken: the root is not a branch over several children")
	}
	var kb []byte
	// Stomp the first separator's child; delete everything from the
	// second separator up, so the root rebuilds over ptr0's child and
	// the stomped one and recomputes its bounds from both.
	victim := sepAt(sb, &cfg, root, 0, &kb).Ptr
	lo := bytes.Clone(sepAt(sb, &cfg, root, 1, &kb).Key)
	m.arenaAt(victim)[0] = 0x7f
	err := tr.DeleteRange(lo, nil)
	want := fmt.Sprintf("page %d type 0x7f", victim)
	if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), want) {
		t.Fatalf("a rebuild over a foreign child: err %v, want ErrCorrupt naming %q", err, want)
	}
}

func TestTreeSentinelsAndBufferedMergeCycle(t *testing.T) {
	for _, nonCorrupt := range []error{ErrUnsorted, ErrCursorInvalidated, ErrRootRejected, errMaintSpace, ErrReadOnly, ErrPoisoned} {
		if errors.Is(nonCorrupt, ErrCorrupt) || errors.Is(nonCorrupt, node.ErrCorrupt) || errors.Is(nonCorrupt, node.ErrDigest) {
			t.Fatalf("non-corruption sentinel %q must not match ErrCorrupt", nonCorrupt)
		}
	}
	for _, corrupt := range []struct {
		err  error
		text string
	}{
		{errCorruptMsgOrder, "pando: corrupt: malformed structure: buffered messages beyond their page's child ranges"},
		{errCorruptDepth, "pando: corrupt: malformed structure: merge descent exceeded depth 64"},
		{errCorruptSeekOrder, "pando: corrupt: malformed structure: seek landed out of probe order"},
	} {
		if corrupt.err.Error() != corrupt.text {
			t.Fatalf("got %q, want %q", corrupt.err.Error(), corrupt.text)
		}
		if !errors.Is(corrupt.err, ErrCorrupt) || !errors.Is(corrupt.err, node.ErrStructure) || !errors.Is(corrupt.err, node.ErrCorrupt) || errors.Is(corrupt.err, node.ErrDigest) {
			t.Fatalf("corrupt sentinel %q failed errors.Is hierarchy", corrupt.err)
		}
	}

	// Verify BranchBuffered mergeCursor rejects a branch child cycle with errCorruptDepth -> ErrCorrupt.
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	bb := node.BranchBuffered{}
	m := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, bb, 0, m, nil)
	for i := range 2000 {
		if err := tr.Put([]byte(fmt.Sprintf("key-%06d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	m.commitAll()
	root := m.Unit(tr.Root())
	if node.TypeOf(root) != bb.Type() {
		t.Fatalf("expected buffered branch root, got type %#x", node.TypeOf(root))
	}
	bb.SetChild(&cfg, root, -1, tr.Root())
	rd := NewReader(cfg, node.LeafInterleaved{}, bb, tr.Root(), m)
	cur := rd.Cursor()
	if cur.First() {
		t.Fatal("expected First() on cyclic buffered branch to fail")
	}
	if err := cur.Err(); !errors.Is(err, errCorruptDepth) || !errors.Is(err, ErrCorrupt) || !errors.Is(err, node.ErrCorrupt) {
		t.Fatalf("mergeCursor cycle err = %v, want errCorruptDepth / ErrCorrupt", err)
	}
}
