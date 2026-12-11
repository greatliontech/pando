package tree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// TestSubtreeBufferedLifecycleAndScrub pins the conservative flagSubtreeBuffered
// (page[1] bit 3, 0x08) invariant across bulk Load, Put, Spill, Drain, Split,
// Delete, DeleteRange, height-2 drain clearance, and Scrub validation (with a
// paired negative control verifying that clearing the parent's bit above a
// buffered child is caught as ErrCorrupt + node.ErrStructure).
func TestSubtreeBufferedLifecycleAndScrub(t *testing.T) {
	scrubCheck := func(t *testing.T, tr *Tree) error {
		t.Helper()
		var faults []error
		err := tr.visit(tr.Root(), 0, &visitFuncs{
			validate: true,
			unreadable: func(_ node.UnitID, ferr error) bool {
				faults = append(faults, ferr)
				return true
			},
		})
		if err != nil {
			return err
		}
		if len(faults) > 0 {
			return faults[0]
		}
		return nil
	}

	for _, tc := range []struct {
		name         string
		fence        bool
		spillDepth   int
		drainFullest bool
	}{
		{"plain-buf", false, 0, false},
		{"fenced-spill2", true, 2, false},
		{"drain-fullest", true, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := node.Config{
				PageSize:     4096,
				GroupTarget:  8,
				Checksums:    true,
				BufferFence:  tc.fence,
				SpillDepth:   tc.spillDepth,
				DrainFullest: tc.drainFullest,
			}
			mp := newMemPager()
			tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, 0, mp, nil)

			// 1. Bulk Load builds a depth >= 3 tree where every 0x05 branch starts quiescent.
			const loadN = 750
			val := bytes.Repeat([]byte("V"), 1500)
			i := 0
			if err := tr.Load(func() ([]byte, []byte, bool, error) {
				if i >= loadN {
					return nil, nil, false, nil
				}
				k := []byte(fmt.Sprintf("k/%06d", i))
				i++
				return k, val, true, nil
			}); err != nil {
				t.Fatalf("Load: %v", err)
			}
			if d := treeDepth(t, tr); d < 3 {
				t.Fatalf("loaded depth = %d, want >= 3", d)
			}
			branchesChecked := 0
			if err := tr.visit(tr.Root(), 0, &visitFuncs{
				node: func(id node.UnitID) {
					b := mp.arenaAt(id)
					if node.TypeOf(b) == node.PageBranchSegBuffer {
						branchesChecked++
						if node.SubtreeBuffered(b) {
							t.Fatalf("loaded branch %d unexpectedly marked SubtreeBuffered", id)
						}
					}
				},
			}); err != nil {
				t.Fatalf("visit after Load: %v", err)
			}
			if branchesChecked < 2 {
				t.Fatalf("checked only %d branches after Load", branchesChecked)
			}
			if err := scrubCheck(t, tr); err != nil {
				t.Fatalf("Scrub after Load: %v", err)
			}

			// 2. Writes mark root SubtreeBuffered and survive spills, drains,
			// splits, deletes, and DeleteRange with Scrub staying green.
			for j := 0; j < 900; j++ {
				k := []byte(fmt.Sprintf("w/%016x", uint64(j)*0x9E3779B97F4A7C15))
				if err := tr.Put(k, []byte("small")); err != nil {
					t.Fatalf("Put %d: %v", j, err)
				}
			}
			if !node.SubtreeBuffered(mp.arenaAt(tr.Root())) {
				t.Fatal("root not marked SubtreeBuffered after buffered puts")
			}
			if err := scrubCheck(t, tr); err != nil {
				t.Fatalf("Scrub after Puts: %v", err)
			}
			for j := 0; j < 200; j += 3 {
				k := []byte(fmt.Sprintf("w/%016x", uint64(j)*0x9E3779B97F4A7C15))
				if _, err := tr.Delete(k); err != nil {
					t.Fatalf("Delete %d: %v", j, err)
				}
			}
			if err := scrubCheck(t, tr); err != nil {
				t.Fatalf("Scrub after Deletes: %v", err)
			}
			if err := tr.DeleteRange([]byte("k/000100"), []byte("k/000300")); err != nil {
				t.Fatalf("DeleteRange: %v", err)
			}
			if err := scrubCheck(t, tr); err != nil {
				t.Fatalf("Scrub after DeleteRange: %v", err)
			}
		})
	}

	// 3. Height-2 branch clears flagSubtreeBuffered when a drain empties it into leaves.
	t.Run("height2-drain-clears-flag", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 8, Checksums: true, BufferFence: true}
		mp := newMemPager()
		tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, 0, mp, nil)
		// Bulk load 16 entries with 600B values -> 2-level tree (1 branch root over leaves).
		i := 0
		if err := tr.Load(func() ([]byte, []byte, bool, error) {
			if i >= 16 {
				return nil, nil, false, nil
			}
			k := []byte(fmt.Sprintf("h2/%04d", i))
			i++
			return k, bytes.Repeat([]byte("A"), 600), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if d := treeDepth(t, tr); d != 2 {
			t.Fatalf("height-2 fixture depth = %d, want 2", d)
		}
		if node.SubtreeBuffered(mp.arenaAt(tr.Root())) {
			t.Fatal("freshly loaded height-2 root marked SubtreeBuffered")
		}
		// Buffer one small write -> root sets SubtreeBuffered.
		if err := tr.Put([]byte("h2/0005/x"), []byte("tiny")); err != nil {
			t.Fatal(err)
		}
		if !node.SubtreeBuffered(mp.arenaAt(tr.Root())) {
			t.Fatal("height-2 root not marked SubtreeBuffered after buffered Put")
		}
		// An oversized value cannot fit the empty branch buffer window, forcing
		// root drain into its leaf children and direct applyOversized to a leaf.
		bigVal := bytes.Repeat([]byte("B"), 5000)
		if err := tr.Put([]byte("h2/0006/big"), bigVal); err != nil {
			t.Fatal(err)
		}
		if d := treeDepth(t, tr); d != 2 {
			t.Fatalf("post-drain depth = %d, want 2", d)
		}
		if node.SubtreeBuffered(mp.arenaAt(tr.Root())) {
			t.Fatal("height-2 root stayed SubtreeBuffered after draining empty into leaves")
		}
		if err := scrubCheck(t, tr); err != nil {
			t.Fatalf("Scrub after height-2 drain: %v", err)
		}
		got, ok, err := tr.Get([]byte("h2/0005/x"))
		if err != nil || !ok || string(got) != "tiny" {
			t.Fatalf("Get drained key = (%q, %v, %v)", got, ok, err)
		}
	})

	// 4. Negative control: a quiescent (flagSubtreeBuffered=0) empty-buffered parent
	// pointing to a buffered child (flagSubtreeBuffered=1) must fail Scrub with
	// ErrCorrupt + node.ErrStructure.
	t.Run("scrub-rejects-quiescent-parent-over-buffered-child", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 8, Checksums: true}
		mp := newMemPager()
		tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, 0, mp, nil)
		// Build depth 3 tree via Load, then push enough messages to drain root
		// into level-1 children while keeping root empty via oversized apply or
		// direct drain.
		i := 0
		if err := tr.Load(func() ([]byte, []byte, bool, error) {
			if i >= 750 {
				return nil, nil, false, nil
			}
			k := []byte(fmt.Sprintf("k/%06d", i))
			i++
			return k, bytes.Repeat([]byte("V"), 1500), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if d := treeDepth(t, tr); d < 3 {
			t.Fatalf("depth = %d, want >= 3", d)
		}
		// Enqueue small writes addressed to the rightmost (partially filled)
		// level-1 branch, then force root drain into that level-1 branch with
		// an oversized put so root is empty-buffered while the level-1 child
		// holds the drained messages (SubtreeBuffered == true).
		for j := 0; j < 10; j++ {
			if err := tr.Put([]byte(fmt.Sprintf("k/00074%d/m", j)), []byte("msg")); err != nil {
				t.Fatal(err)
			}
		}
		if err := tr.Put([]byte("k/000000/big"), bytes.Repeat([]byte("Z"), 5000)); err != nil {
			t.Fatal(err)
		}
		// Positive control: healthy tree passes Scrub, root is empty-buffered
		// yet SubtreeBuffered == true, and at least one level-1 child carries
		// SubtreeBuffered == true.
		rootBuf := mp.arenaAt(tr.Root())
		cnt, err := tr.bb.BufferCount(&cfg, rootBuf)
		if err != nil || cnt != 0 {
			t.Fatalf("root buffer count = (%d, %v), want (0, nil)", cnt, err)
		}
		if !node.SubtreeBuffered(rootBuf) {
			t.Fatal("depth-3 root cleared SubtreeBuffered despite buffered level-1 children")
		}
		bufferedKids := 0
		if err := tr.branch.Children(&cfg, rootBuf, func(kid node.UnitID) {
			if node.SubtreeBuffered(mp.arenaAt(kid)) {
				bufferedKids++
			}
		}); err != nil {
			t.Fatal(err)
		}
		if bufferedKids == 0 {
			t.Fatal("test premise broken: no level-1 child carries SubtreeBuffered == true")
		}
		if err := scrubCheck(t, tr); err != nil {
			t.Fatalf("positive control Scrub failed: %v", err)
		}

		// Negative control: clear bit 3 on the empty-buffered root. Local
		// BranchBuffered.Validate on root still passes, so ONLY the cross-page
		// parent->child invariant catches the corruption.
		node.SetSubtreeBuffered(rootBuf, false)
		if err := tr.branch.Validate(&cfg, rootBuf); err != nil {
			t.Fatalf("test premise broken: empty root with bit 3 clear failed local Validate: %v", err)
		}
		err = scrubCheck(t, tr)
		if !errors.Is(err, ErrCorrupt) || !errors.Is(err, node.ErrStructure) {
			t.Fatalf("Scrub over quiescent parent -> buffered child = %v, want ErrCorrupt+ErrStructure", err)
		}
	})
}

// TestBufferedSidecarLeafEmptyChurnAndCollapse pins three buffered-drain
// invariants:
//  1. Sustained sidecar Put+Delete churn that repeatedly empties and unlinks
//     leaves mid-drain on LeafSegregated + BranchBuffered{SpillDepth: 1,
//     BufferFence: true} does NOT spuriously bump structGen or trip
//     maxReinjects (regression net for BenchmarkBufferedFlushAndDelete/sidecar).
//  2. Genuine multi-level branch/root collapse mid-drain DOES bump structGen,
//     charges at most one reinjection round per distinct structGen advance via
//     noteReinjectRound, and preserves every surviving buffered write.
//  3. drainFullest downward fallback after in-place leaf-split separator
//     splicing shrinks the buffer window preserves exact SuffixBounds coverage
//     across every ancestor and leaf (verified via checkBounds).
func TestBufferedSidecarLeafEmptyChurnAndCollapse(t *testing.T) {
	scrub := func(t *testing.T, tr *Tree) {
		t.Helper()
		var faults []error
		if err := tr.visit(tr.Root(), 0, &visitFuncs{
			validate: true,
			unreadable: func(_ node.UnitID, ferr error) bool {
				faults = append(faults, ferr)
				return true
			},
		}); err != nil {
			t.Fatalf("visit: %v", err)
		}
		if len(faults) > 0 {
			t.Fatalf("scrub fault: %v", faults[0])
		}
	}

	t.Run("sidecar-leaf-empty-churn", func(t *testing.T) {
		cfg := node.Config{
			PageSize:    4096,
			GroupTarget: 8,
			Checksums:   true,
			BufferFence: true,
			SpillDepth:  1,
		}
		mp := newMemPager()
		tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, 0, mp, nil)
		val := bytes.Repeat([]byte("v"), 400)
		oracle := make(map[string][]byte, 8000)

		const seedN = 5000
		for i := 0; i < seedN; i++ {
			k := fmt.Sprintf("bf/%08d", i)
			if err := tr.Put([]byte(k), val); err != nil {
				t.Fatalf("seed Put %d: %v", i, err)
			}
			oracle[k] = val
		}
		if d := treeDepth(t, tr); d < 3 {
			t.Fatalf("seeded depth = %d, want >= 3", d)
		}

		// Delete contiguous leaf-spanning blocks interspersed with fresh Puts so
		// sidecar-extended drains repeatedly empty leaves mid-delivery.
		delCursor := 0
		nextPut := seedN
		for round := 0; round < 200; round++ {
			for j := 0; j < 45 && delCursor < nextPut; j++ {
				k := fmt.Sprintf("bf/%08d", delCursor)
				delCursor++
				ok, err := tr.Delete([]byte(k))
				if err != nil || !ok {
					t.Fatalf("round %d Delete(%s) = (%v, %v)", round, k, ok, err)
				}
				delete(oracle, k)
			}
			for j := 0; j < 45; j++ {
				k := fmt.Sprintf("bf/%08d", nextPut)
				nextPut++
				if err := tr.Put([]byte(k), val); err != nil {
					t.Fatalf("round %d Put(%s): %v", round, k, err)
				}
				oracle[k] = val
			}
			if tr.reinjects > maxReinjects/2 {
				t.Fatalf("round %d reinjects = %d, unexpectedly high", round, tr.reinjects)
			}
		}

		scrub(t, tr)
		gotCount := 0
		cur := tr.Cursor()
		for ok := cur.First(); ok; ok = cur.Next() {
			k := string(cur.Key())
			v, err := cur.Value()
			if err != nil {
				t.Fatalf("Cursor.Value(%s): %v", k, err)
			}
			want, exists := oracle[k]
			if !exists || !bytes.Equal(v, want) {
				t.Fatalf("key %s = %x, exists=%v", k, v, exists)
			}
			gotCount++
		}
		if err := cur.Err(); err != nil {
			t.Fatalf("Cursor.Err: %v", err)
		}
		if gotCount != len(oracle) {
			t.Fatalf("cursor count = %d, want %d", gotCount, len(oracle))
		}
	})

	t.Run("branch-and-root-collapse-bumps-structgen-once-per-event", func(t *testing.T) {
		cfg := node.Config{
			PageSize:    4096,
			GroupTarget: 8,
			Checksums:   true,
			BufferFence: true,
		}
		mp := newMemPager()
		tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, 0, mp, nil)
		val := bytes.Repeat([]byte("X"), 1500)
		const n = 900
		for i := 0; i < n; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("col/%06d", i)), val); err != nil {
				t.Fatalf("Put %d: %v", i, err)
			}
		}
		if d := treeDepth(t, tr); d < 3 {
			t.Fatalf("depth = %d, want >= 3", d)
		}
		startGen := tr.structGen
		// Delete all seeded keys, then sweep oversized Puts+Deletes across the
		// key space so every level-1 branch drains, collapses into its parent,
		// collapses the unary root, and empties t.Root() to 0.
		for i := 0; i < n; i++ {
			opBefore := tr.structGen
			ok, err := tr.Delete([]byte(fmt.Sprintf("col/%06d", i)))
			if err != nil || !ok {
				t.Fatalf("Delete %d = (%v, %v)", i, ok, err)
			}
			if uint64(tr.reinjects) > tr.structGen-opBefore {
				t.Fatalf("Delete %d charged %d reinjects across %d structGen events",
					i, tr.reinjects, tr.structGen-opBefore)
			}
		}
		bigFlush := bytes.Repeat([]byte("Z"), 5000)
		for b := 0; b <= n; b += 50 {
			fk := []byte(fmt.Sprintf("col/%06d/flush", b))
			opBefore := tr.structGen
			if err := tr.Put(fk, bigFlush); err != nil {
				t.Fatalf("oversized drain Put %d: %v", b, err)
			}
			if uint64(tr.reinjects) > tr.structGen-opBefore {
				t.Fatalf("oversized Put %d charged %d reinjects across %d structGen events",
					b, tr.reinjects, tr.structGen-opBefore)
			}
			opBefore = tr.structGen
			if ok, err := tr.Delete(fk); err != nil || !ok {
				t.Fatalf("Delete flush %d = (%v, %v)", b, ok, err)
			}
			if uint64(tr.reinjects) > tr.structGen-opBefore {
				t.Fatalf("Delete flush %d charged %d reinjects across %d structGen events",
					b, tr.reinjects, tr.structGen-opBefore)
			}
		}
		if tr.Root() != 0 {
			t.Fatalf("expected full collapse to Root()==0, got %d (depth=%d)", tr.Root(), treeDepth(t, tr))
		}
		if tr.structGen == startGen {
			t.Fatal("full-tree collapse did not bump structGen")
		}
		for i := 0; i < 20; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("regrow/%04d", i)), []byte("ok")); err != nil {
				t.Fatalf("regrow Put %d: %v", i, err)
			}
		}
		scrub(t, tr)
		for i := 0; i < 20; i++ {
			k := fmt.Sprintf("regrow/%04d", i)
			got, ok, err := tr.Get([]byte(k))
			if err != nil || !ok || string(got) != "ok" {
				t.Fatalf("regrow key %s = (%q, %v, %v)", k, got, ok, err)
			}
		}
	})

	t.Run("drain-fullest-fallback-preserves-suffix-bounds", func(t *testing.T) {
		cfg := node.Config{
			PageSize:     4096,
			GroupTarget:  16,
			SuffixWidth:  8,
			Checksums:    true,
			BufferFence:  true,
			DrainFullest: true,
		}
		mp := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mp, nil)
		mkKey := func(prefix string, sfx uint64) []byte {
			b := make([]byte, len(prefix)+8)
			copy(b, prefix)
			binary.BigEndian.PutUint64(b[len(prefix):], sfx)
			return b
		}

		// 60 narrow bands with 300-byte shared prefixes inside each band: a single
		// non-deep leaf-split separator splice promotes ~305 bytes into the
		// draining leaf-parent branch, shrinking its buffer window by more than
		// the narrow fullest band freed and forcing drainFullest's downward
		// fallback under SuffixWidth=8.
		long := strings.Repeat("x", 300)
		for g := 0; g < 60; g++ {
			for i := 0; i < 10; i++ {
				k := mkKey(fmt.Sprintf("%03d/%s%06d/", g, long, i), uint64(10+(i%40)))
				if err := tr.Put(k, []byte("v")); err != nil {
					t.Fatalf("seed Put (%d,%d): %v", g, i, err)
				}
			}
		}
		var highKeys [][]byte
		n := 0
		for r := 0; r < 120; r++ {
			for g := 0; g < 60; g++ {
				n++
				sfx := uint64(20 + (n % 50))
				if g == 59 && r%3 == 0 {
					sfx = 999
				}
				k := mkKey(fmt.Sprintf("%03d/y%05d/", g, n), sfx)
				if err := tr.Put(k, []byte(fmt.Sprintf("w%d", n))); err != nil {
					t.Fatalf("Put (%d,%d): %v", r, g, err)
				}
				if sfx == 999 {
					highKeys = append(highKeys, k)
				}
			}
		}

		scrub(t, tr)
		checkBounds(t, tr, cfg.SuffixWidth)
		var loSfx, hiSfx [8]byte
		binary.BigEndian.PutUint64(loSfx[:], 990)
		binary.BigEndian.PutUint64(hiSfx[:], 1000)
		cur := tr.Cursor()
		cur.SetSuffixBounds(loSfx[:], hiSfx[:])
		foundHigh := 0
		for ok := cur.First(); ok; ok = cur.Next() {
			foundHigh++
		}
		if err := cur.Err(); err != nil {
			t.Fatalf("suffix cursor Err: %v", err)
		}
		if foundHigh != len(highKeys) {
			t.Fatalf("suffix-bounded cursor found %d keys in [990,1000], want %d", foundHigh, len(highKeys))
		}
	})
}
