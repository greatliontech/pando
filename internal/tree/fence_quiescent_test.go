package tree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sort"
	"testing"

	"github.com/greatliontech/pando/internal/node"
	"pgregory.net/rapid"
)

// pageCountReader wraps a PageReader and records every Frame/Run read by
// UnitID so tests can assert exact page-level bypasses (not just total reads).
type pageCountReader struct {
	PageReader
	total int
	reads map[node.UnitID]int
}

func newPageCountReader(pr PageReader) *pageCountReader {
	return &pageCountReader{PageReader: pr, reads: make(map[node.UnitID]int)}
}

func (r *pageCountReader) reset() {
	r.total = 0
	clear(r.reads)
}

func (r *pageCountReader) Run(first node.UnitID, n int) []byte {
	r.total++
	r.reads[first]++
	return r.PageReader.Run(first, n)
}

func (r *pageCountReader) Frame(first node.UnitID, n int) ([]byte, error) {
	r.total++
	r.reads[first]++
	return r.PageReader.Frame(first, n)
}

// TestTreeGetRoutingFenceProbe verifies first-descent routing-fence capture
// and hintProbe short-circuits across all plain layouts and quiescent
// BranchBuffered trees: lazy SepAt on probe #1, single-leaf probe #2 HIT and
// MISS (including leaf-edge gaps [fenceLo, firstKey) and (lastKey, fenceHi)),
// out-of-fence skip without reading the old hinted leaf, overflow-separator
// disarm, 0-separator pass-through branches, empty keys, and ReleasePages.
func TestTreeGetRoutingFenceProbe(t *testing.T) {
	for _, lc := range allTreeLayouts() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 8, Checksums: true, BufferFence: true}
			mp := newMemPager()
			wt := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)

			// Keys spaced by 10 create guaranteed interior and leaf-edge gaps
			// between stored keys and enclosing branch separators.
			const nKeys = 450
			keys := make([][]byte, nKeys)
			vals := make([][]byte, nKeys)
			for i := 0; i < nKeys; i++ {
				keys[i] = fmt.Appendf(nil, "k/%06d/pad_for_multi_leaf_split", i*10)
				vals[i] = fmt.Appendf(nil, "v/%06d/%s", i*10, bytes.Repeat([]byte{'x'}, 120))
			}
			idx := 0
			if err := wt.Load(func() ([]byte, []byte, bool, error) {
				if idx >= nKeys {
					return nil, nil, false, nil
				}
				k, v := keys[idx], vals[idx]
				idx++
				return k, v, true, nil
			}); err != nil {
				t.Fatalf("Load: %v", err)
			}
			mp.commitAll()
			if d := treeDepth(t, wt); d < 2 {
				t.Fatalf("depth = %d, want >= 2", d)
			}

			pr := newPageCountReader(mp)
			rd := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), pr)

			// Probe #1 (middle key): full descent, lazy fence pending (SepAt not yet run).
			midIdx := nKeys / 2
			got, ok, err := rd.Get(keys[midIdx])
			if err != nil || !ok || !bytes.Equal(got, vals[midIdx]) {
				t.Fatalf("Get(%q) = (%q, %v, %v)", keys[midIdx], got, ok, err)
			}
			if pr.total < 2 {
				t.Fatalf("first Get read %d pages, want >= 2", pr.total)
			}
			if rd.hintID == 0 || rd.hintBounds || rd.hintFenceState != hintFencePending {
				t.Fatalf("after 1st descent: hintID=%d hintBounds=%v state=%d", rd.hintID, rd.hintBounds, rd.hintFenceState)
			}
			hintLeaf := rd.hintID

			// Probe #2 HIT (same leaf, adjacent key): materializes routing fence from
			// recorded branch UnitID(s) once, then reads hintLeaf.
			pr.reset()
			got, ok, err = rd.Get(keys[midIdx+1])
			if err != nil || !ok || !bytes.Equal(got, vals[midIdx+1]) {
				t.Fatalf("Get(%q) = (%q, %v, %v)", keys[midIdx+1], got, ok, err)
			}
			if !rd.hintBounds || rd.hintFenceState != hintFenceNone {
				t.Fatalf("fence not armed on probe #2: hintBounds=%v state=%d", rd.hintBounds, rd.hintFenceState)
			}
			if pr.reads[hintLeaf] != 1 {
				t.Fatalf("probe #2 HIT hintLeaf reads = %d, want 1", pr.reads[hintLeaf])
			}
			// Probe #2b HIT (fence already armed): reads ONLY hintLeaf (1 page total, 0 branch reads!).
			pr.reset()
			got, ok, err = rd.Get(keys[midIdx])
			if err != nil || !ok || !bytes.Equal(got, vals[midIdx]) {
				t.Fatalf("Get(%q) #2b = (%q, %v, %v)", keys[midIdx], got, ok, err)
			}
			if pr.total != 1 || pr.reads[hintLeaf] != 1 {
				t.Fatalf("armed probe HIT reads = %d (hintLeaf=%d), want 1 read of hintLeaf only", pr.total, pr.reads[hintLeaf])
			}
			if !rd.hintHasLo || !rd.hintHasHi {
				t.Fatalf("interior leaf missing fence bounds: hasLo=%v hasHi=%v", rd.hintHasLo, rd.hintHasHi)
			}

			// Find stored firstKey and lastKey of hintLeaf so we can probe
			// interior miss AND leaf-edge gaps [fenceLo, firstKey) & (lastKey, fenceHi).
			var firstLeafKey, lastLeafKey []byte
			for _, k := range keys {
				if bytes.Compare(k, rd.hintLo) >= 0 && bytes.Compare(k, rd.hintHi) < 0 {
					if firstLeafKey == nil {
						firstLeafKey = k
					}
					lastLeafKey = k
				}
			}
			if firstLeafKey == nil || lastLeafKey == nil {
				t.Fatalf("no stored keys inside [%q, %q)", rd.hintLo, rd.hintHi)
			}

			// Probe #3: interior miss proven absent in 1 leaf read.
			interiorMiss := fmt.Appendf(nil, "k/%06d/pad_for_multi_leaf_split", midIdx*10+5)
			pr.reset()
			got, ok, err = rd.Get(interiorMiss)
			if err != nil || ok || got != nil {
				t.Fatalf("interior miss Get(%q) = (%q, %v, %v), want absent", interiorMiss, got, ok, err)
			}
			if pr.total != 1 || pr.reads[hintLeaf] != 1 || rd.hintMiss != 0 {
				t.Fatalf("interior miss reads=%d hintLeaf=%d hintMiss=%d, want 1/1/0", pr.total, pr.reads[hintLeaf], rd.hintMiss)
			}

			// Probe #4: upper leaf-edge gap (lastKey, fenceHi) — strictly above
			// lastLeafKey yet strictly below hintHi. Must prove absence in 1 leaf read!
			upperGap := append(slices.Clone(lastLeafKey), 'z')
			if bytes.Compare(upperGap, rd.hintHi) >= 0 {
				t.Fatalf("upperGap %q not < hintHi %q", upperGap, rd.hintHi)
			}
			pr.reset()
			got, ok, err = rd.Get(upperGap)
			if err != nil || ok || got != nil {
				t.Fatalf("upper leaf-edge gap Get(%q) = (%q, %v, %v), want absent", upperGap, got, ok, err)
			}
			if pr.total != 1 || pr.reads[hintLeaf] != 1 || rd.hintMiss != 0 {
				t.Fatalf("upper edge gap reads=%d hintLeaf=%d hintMiss=%d, want 1/1/0", pr.total, pr.reads[hintLeaf], rd.hintMiss)
			}

			// Probe #4b: fenceLo < firstLeafKey (shortened separator); prove lower
			// leaf-edge gap [fenceLo, firstLeafKey) absent in 1 leaf read.
			if bytes.Compare(rd.hintLo, firstLeafKey) >= 0 {
				t.Fatalf("expected shortened separator hintLo %q < firstLeafKey %q", rd.hintLo, firstLeafKey)
			}
			pr.reset()
			got, ok, err = rd.Get(rd.hintLo)
			if err != nil || ok || got != nil {
				t.Fatalf("lower leaf-edge gap Get(hintLo=%q) = (%q, %v, %v), want absent", rd.hintLo, got, ok, err)
			}
			if pr.total != 1 || pr.reads[hintLeaf] != 1 || rd.hintMiss != 0 {
				t.Fatalf("lower edge gap reads=%d hintLeaf=%d hintMiss=%d, want 1/1/0", pr.total, pr.reads[hintLeaf], rd.hintMiss)
			}

			// Probe #5: out-of-fence probes (exact key == hintHi AND key < hintLo)
			// MUST skip reading hintLeaf completely and descend to the real owner leaf.
			hiProbe := slices.Clone(rd.hintHi)
			hiIdx := sort.Search(len(keys), func(i int) bool { return bytes.Compare(keys[i], hiProbe) >= 0 })
			if hiIdx >= len(keys) {
				t.Fatalf("no key >= hintHi %q", hiProbe)
			}
			pr.reset()
			got, ok, err = rd.Get(keys[hiIdx])
			if err != nil || !ok || !bytes.Equal(got, vals[hiIdx]) {
				t.Fatalf("out-of-fence hi Get(%q) = (%q, %v, %v)", keys[hiIdx], got, ok, err)
			}
			if pr.reads[hintLeaf] != 0 {
				t.Fatalf("out-of-fence hi probe still read old hintLeaf %d (%d times)", hintLeaf, pr.reads[hintLeaf])
			}

			// Re-arm on keys[midIdx] and test exact key < hintLo skips old hintLeaf.
			if _, ok, err := rd.Get(keys[midIdx]); err != nil || !ok {
				t.Fatalf("re-arm Get: ok=%v err=%v", ok, err)
			}
			if _, ok, err := rd.Get(keys[midIdx+1]); err != nil || !ok {
				t.Fatalf("re-arm Get #2: ok=%v err=%v", ok, err)
			}
			oldHint := rd.hintID
			loProbe := keys[0]
			if bytes.Compare(loProbe, rd.hintLo) >= 0 {
				t.Fatalf("keys[0] %q not < hintLo %q", loProbe, rd.hintLo)
			}
			pr.reset()
			got, ok, err = rd.Get(loProbe)
			if err != nil || !ok || !bytes.Equal(got, vals[0]) {
				t.Fatalf("out-of-fence lo Get(%q) = (%q, %v, %v)", loProbe, got, ok, err)
			}
			if pr.reads[oldHint] != 0 {
				t.Fatalf("out-of-fence lo probe still read old hintLeaf %d (%d times)", oldHint, pr.reads[oldHint])
			}

			// Probe #5b: uncorrelated miss hysteresis (hintMiss >= 2) skips copying
			// hintStack / arming hintFencePending until correlation returns (a second
			// consecutive landing on the same leaf resets hintMiss=0 and arms the fence).
			if _, ok, err := rd.Get(keys[midIdx]); err != nil || !ok {
				t.Fatalf("hysteresis step 1: ok=%v err=%v", ok, err)
			}
			if _, ok, err := rd.Get(keys[nKeys-1]); err != nil || !ok {
				t.Fatalf("hysteresis step 2: ok=%v err=%v", ok, err)
			}
			if rd.hintMiss < 2 || rd.hintBounds || rd.hintFenceState != hintFenceNone {
				t.Fatalf("after >=2 uncorrelated misses: hintMiss=%d hintBounds=%v state=%d, want >=2/false/none",
					rd.hintMiss, rd.hintBounds, rd.hintFenceState)
			}
			// Another uncorrelated jump stays paused (hintFenceNone):
			if _, ok, err := rd.Get(keys[midIdx]); err != nil || !ok {
				t.Fatalf("hysteresis step 3: ok=%v err=%v", ok, err)
			}
			if rd.hintMiss < 2 || rd.hintBounds || rd.hintFenceState != hintFenceNone {
				t.Fatalf("3rd uncorrelated jump should stay paused: hintMiss=%d hintBounds=%v state=%d",
					rd.hintMiss, rd.hintBounds, rd.hintFenceState)
			}
			// Landing on the SAME leaf again restores correlation (hintMiss=0, hintFencePending),
			// and the following probe on that leaf arms [hintLo, hintHi)!
			if _, ok, err := rd.Get(keys[midIdx+1]); err != nil || !ok {
				t.Fatalf("hysteresis re-correlate: ok=%v err=%v", ok, err)
			}
			if rd.hintMiss != 0 || rd.hintFenceState != hintFencePending {
				t.Fatalf("same-leaf landing did not re-arm pending fence: hintMiss=%d state=%d",
					rd.hintMiss, rd.hintFenceState)
			}
			if _, ok, err := rd.Get(keys[midIdx]); err != nil || !ok {
				t.Fatalf("hysteresis arm probe: ok=%v err=%v", ok, err)
			}
			if !rd.hintBounds || rd.hintFenceState != hintFenceNone {
				t.Fatalf("post-hysteresis probe did not arm hintBounds: hintBounds=%v state=%d",
					rd.hintBounds, rd.hintFenceState)
			}

			// Probe #6: ReleasePages detaches reader cleanly (Tree carries zero
			// borrowed hint page pointers, and ResetReaderBound advances gen).
			rd.ReleasePages()
			if rd.r != nil || rd.w != nil {
				t.Fatal("ReleasePages did not detach reader/writer")
			}
		})
	}

	// Overflow bounding separator disarm: keys > InlineThreshold force overflow
	// separators (KeyExt != nil). Routing fence must disarm cleanly so hits and
	// absences sharing the resident prefix never return false results.
	t.Run("overflow-separator-disarm", func(t *testing.T) {
		for _, lc := range allTreeLayouts() {
			t.Run(lc.name, func(t *testing.T) {
				cfg := node.Config{PageSize: 4096, GroupTarget: 4, Checksums: true}
				mp := newMemPager()
				wt := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
				inlineT := cfg.InlineThreshold()
				pfx := bytes.Repeat([]byte{'O'}, inlineT+32)
				const n = 90
				keys := make([][]byte, n)
				for i := 0; i < n; i++ {
					keys[i] = append(slices.Clone(pfx), fmt.Sprintf("_%04d", i*2)...)
				}
				idx := 0
				if err := wt.Load(func() ([]byte, []byte, bool, error) {
					if idx >= n {
						return nil, nil, false, nil
					}
					k := keys[idx]
					idx++
					return k, fmt.Appendf(nil, "val-%d", idx-1), true, nil
				}); err != nil {
					t.Fatalf("Load overflow keys: %v", err)
				}
				mp.commitAll()
				if d := treeDepth(t, wt); d < 2 {
					t.Fatalf("overflow tree depth = %d, want >= 2", d)
				}

				rd := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), mp)
				// Probe every present key and every interleaved absent key sharing the
				// exact same resident prefix.
				for i := 0; i < n; i++ {
					got, ok, err := rd.Get(keys[i])
					want := fmt.Sprintf("val-%d", i)
					if err != nil || !ok || string(got) != want {
						t.Fatalf("Get(present %d) = (%q, %v, %v), want %q", i, got, ok, err, want)
					}
					miss := append(slices.Clone(pfx), fmt.Sprintf("_%04d", i*2+1)...)
					got, ok, err = rd.Get(miss)
					if err != nil || ok || got != nil {
						t.Fatalf("Get(absent %d) = (%q, %v, %v), want absent", i, got, ok, err)
					}
				}
				// Also verify that probing a leaf bounded by an overflow sep disarmed hintBounds.
				if _, ok, err := rd.Get(keys[n/2]); err != nil || !ok {
					t.Fatalf("warm overflow Get: ok=%v err=%v", ok, err)
				}
				if _, ok, err := rd.Get(keys[n/2]); err != nil || !ok {
					t.Fatalf("warm overflow Get #2: ok=%v err=%v", ok, err)
				}
				if rd.hintBounds || rd.hintFenceState != hintFenceDisarmed {
					t.Fatalf("overflow bounding sep did not disarm fence: hintBounds=%v state=%d", rd.hintBounds, rd.hintFenceState)
				}
			})
		}
	})

	// Exact upper-fence boundary (key == hintHi) when hintHi is an actual
	// present key in the right-neighbor leaf: half-open [lo, hi) MUST treat
	// key == hintHi as out-of-fence (otherwise hintProbe would falsely prove
	// an existing key absent!).
	t.Run("exact-hi-boundary-present", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 4, Checksums: true}
		mp := newMemPager()
		wt := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, 0, mp, nil)
		const n = 400
		// Contiguous keys differing only at their final byte prevent separator
		// shortening: sep(lastLeft, firstRight) == firstRight verbatim.
		keys := make([][]byte, n)
		for i := 0; i < n; i++ {
			keys[i] = fmt.Appendf(nil, "exact/%06d", i)
		}
		idx := 0
		if err := wt.Load(func() ([]byte, []byte, bool, error) {
			if idx >= n {
				return nil, nil, false, nil
			}
			k := keys[idx]
			idx++
			return k, bytes.Repeat([]byte{'e'}, 150), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		mp.commitAll()
		pr := newPageCountReader(mp)
		rd := NewReader(cfg, node.LeafSegregated{}, node.BranchSegregated{}, wt.Root(), pr)
		if _, ok, err := rd.Get(keys[n/2]); err != nil || !ok {
			t.Fatalf("warm Get #1: ok=%v err=%v", ok, err)
		}
		if _, ok, err := rd.Get(keys[n/2]); err != nil || !ok {
			t.Fatalf("warm Get #2: ok=%v err=%v", ok, err)
		}
		if !rd.hintBounds || !rd.hintHasHi {
			t.Fatalf("expected armed fence with hi bound: bounds=%v hasHi=%v", rd.hintBounds, rd.hintHasHi)
		}
		exactHi := slices.Clone(rd.hintHi)
		oldHint := rd.hintID
		pr.reset()
		got, ok, err := rd.Get(exactHi)
		if err != nil || !ok || len(got) != 150 {
			t.Fatalf("Get(exact hintHi=%q) = (len=%d, ok=%v, err=%v), want present (half-open [lo, hi))", exactHi, len(got), ok, err)
		}
		if pr.reads[oldHint] != 0 {
			t.Fatalf("Get(exact hintHi) still read old hintLeaf %d (%d times)", oldHint, pr.reads[oldHint])
		}
	})

	// Empty key "" + verified 0-separator non-root pass-through branch (height >= 3,
	// constructed via DeleteRange): both Tree.Get and Cursor.SeekGE/SeekLT must
	// inherit enclosing routing fences cleanly from ancestors above the 0-sep branch.
	t.Run("empty-key-and-zero-sep-branch", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 4, Checksums: true}
		mp := newMemPager()
		wt := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, 0, mp, nil)
		const loadN = 1300
		val := bytes.Repeat([]byte{'a'}, 1500)
		keys := make([][]byte, 0, loadN+1)
		keys = append(keys, []byte{})
		for i := 0; i < loadN; i++ {
			keys = append(keys, fmt.Appendf(nil, "k/%06d", i*2))
		}
		idx := 0
		if err := wt.Load(func() ([]byte, []byte, bool, error) {
			if idx >= len(keys) {
				return nil, nil, false, nil
			}
			k := keys[idx]
			idx++
			if len(k) == 0 {
				return k, []byte("empty-val"), true, nil
			}
			return k, val, true, nil
		}); err != nil {
			t.Fatalf("Load: %v", err)
		}
		if d := treeDepth(t, wt); d < 3 {
			t.Fatalf("depth = %d, want >= 3", d)
		}
		// Inspect root's separators to isolate an interior child branch [sep0, sep1),
		// then DeleteRange all but the first key beneath that child branch so it
		// becomes a 0-separator pass-through branch (node.Count == 0).
		bs := node.BranchSegregated{}
		var rootSeps []node.Sep
		var kb []byte
		if err := bs.DecodeAll(&cfg, mp.arenaAt(wt.Root()), &kb, func(s node.Sep) {
			rootSeps = append(rootSeps, node.Sep{Key: slices.Clone(s.Key), Ptr: s.Ptr})
		}); err != nil {
			t.Fatalf("DecodeAll root: %v", err)
		}
		if len(rootSeps) < 2 {
			t.Fatalf("root has %d seps, want >= 2", len(rootSeps))
		}
		loBound := rootSeps[0].Key
		hiBound := rootSeps[1].Key
		firstInChild := sort.Search(len(keys), func(i int) bool { return bytes.Compare(keys[i], loBound) >= 0 })
		if firstInChild+2 >= len(keys) || bytes.Compare(keys[firstInChild+1], hiBound) >= 0 {
			t.Fatalf("child branch [%q, %q) has too few keys", loBound, hiBound)
		}
		survivor := keys[firstInChild]
		if err := wt.DeleteRange(keys[firstInChild+1], hiBound); err != nil {
			t.Fatalf("DeleteRange: %v", err)
		}
		mp.commitAll()

		// Explicitly verify a non-root branch page has 0 separators (pass-through).
		zeroSepBranches := 0
		if err := wt.visit(wt.Root(), 0, &visitFuncs{
			node: func(id node.UnitID) {
				if id == wt.Root() {
					return
				}
				b := mp.arenaAt(id)
				if node.TypeOf(b) == bs.Type() && node.Count(b) == 0 {
					zeroSepBranches++
				}
			},
		}); err != nil {
			t.Fatalf("visit: %v", err)
		}
		if zeroSepBranches == 0 {
			t.Fatal("fixture did not produce a 0-separator non-root pass-through branch")
		}

		pr := newPageCountReader(mp)
		rd := NewReader(cfg, node.LeafSegregated{}, node.BranchSegregated{}, wt.Root(), pr)

		// Empty key "" works repeatedly alongside the pass-through subtree.
		for round := 0; round < 3; round++ {
			got, ok, err := rd.Get([]byte{})
			if err != nil || !ok || string(got) != "empty-val" {
				t.Fatalf("round %d Get(\"\") = (%q, %v, %v)", round, got, ok, err)
			}
		}

		// Tree.Get through the 0-sep pass-through branch must inherit BOTH
		// loBound and hiBound from the root (grandparent)!
		if got, ok, err := rd.Get(survivor); err != nil || !ok || !bytes.Equal(got, val) {
			t.Fatalf("Get(survivor #1) = (len=%d, %v, %v)", len(got), ok, err)
		}
		hintLeaf := rd.hintID
		if got, ok, err := rd.Get(survivor); err != nil || !ok || !bytes.Equal(got, val) {
			t.Fatalf("Get(survivor #2) = (len=%d, %v, %v)", len(got), ok, err)
		}
		if !rd.hintBounds || !rd.hintHasLo || !rd.hintHasHi {
			t.Fatalf("0-sep branch did not inherit grandparent fence: bounds=%v hasLo=%v hasHi=%v", rd.hintBounds, rd.hintHasLo, rd.hintHasHi)
		}
		// Deleted key strictly inside [loBound, hiBound) proven absent in 1 leaf read.
		pr.reset()
		if got, ok, err := rd.Get(keys[firstInChild+1]); err != nil || ok || got != nil {
			t.Fatalf("Get(deleted inside 0-sep fence) = (%q, %v, %v)", got, ok, err)
		}
		if pr.total != 1 || pr.reads[hintLeaf] != 1 {
			t.Fatalf("0-sep gap miss reads=%d hintLeaf=%d, want 1/1", pr.total, pr.reads[hintLeaf])
		}
		// Out-of-fence key >= hiBound skips hintLeaf and finds the right-neighbor key!
		rightIdx := sort.Search(len(keys), func(i int) bool { return bytes.Compare(keys[i], hiBound) >= 0 })
		pr.reset()
		if got, ok, err := rd.Get(keys[rightIdx]); err != nil || !ok || !bytes.Equal(got, val) {
			t.Fatalf("Get(right neighbor %q) = (len=%d, %v, %v)", keys[rightIdx], len(got), ok, err)
		}
		if pr.reads[hintLeaf] != 0 {
			t.Fatalf("out-of-fence Get read old 0-sep hintLeaf %d (%d times)", hintLeaf, pr.reads[hintLeaf])
		}

		// Cursor.SeekGE / SeekLT through the 0-sep pass-through branch inherits
		// grandparent fence [loBound, hiBound) cleanly with 0 reads on in-fence seeks.
		c := rd.Cursor()
		if !c.SeekGE(survivor) || !bytes.Equal(c.Key(), survivor) {
			t.Fatalf("Cursor SeekGE(survivor) = (%v, %q, %v)", c.Valid(), c.Key(), c.Err())
		}
		pr.reset()
		if !c.SeekLT(keys[firstInChild+1]) || !bytes.Equal(c.Key(), survivor) {
			t.Fatalf("Cursor SeekLT(deleted inside 0-sep fence) = (%v, %q, %v), want %q", c.Valid(), c.Key(), c.Err(), survivor)
		}
		if pr.total != 0 || c.fenceState != fenceArmed || !c.fenceHasLo || !c.fenceHasHi {
			t.Fatalf("Cursor 0-sep fence: reads=%d state=%d hasLo=%v hasHi=%v", pr.total, c.fenceState, c.fenceHasLo, c.fenceHasHi)
		}
		if !c.SeekGE(keys[firstInChild+1]) || !bytes.Equal(c.Key(), keys[rightIdx]) {
			t.Fatalf("Cursor SeekGE(deleted gap) = (%v, %q, %v), want %q", c.Valid(), c.Key(), c.Err(), keys[rightIdx])
		}
		if !c.SeekLT(survivor) || !bytes.Equal(c.Key(), keys[firstInChild-1]) {
			t.Fatalf("Cursor SeekLT(survivor) = (%v, %q, %v), want %q", c.Valid(), c.Key(), c.Err(), keys[firstInChild-1])
		}
	})
}

// TestCursorRoutingFenceSeek verifies Cursor.SeekGE and Cursor.SeekLT routing
// fences, in-window fast paths (including lower/upper leaf-edge gaps), exact
// fenceLo/fenceHi boundary transitions, EOF/BOF exhaustion re-seek safety
// (stepNextSibling/stepPrevSibling clearing c.leafPage), and overflow-sep disarm.
func TestCursorRoutingFenceSeek(t *testing.T) {
	for _, lc := range allTreeLayouts() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 4, Checksums: true, BufferFence: true}
			mp := newMemPager()
			wt := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
			const nKeys = 450
			keys := make([][]byte, nKeys)
			for i := 0; i < nKeys; i++ {
				keys[i] = fmt.Appendf(nil, "k/%06d/cursor_fence_test_padding", i*10)
			}
			idx := 0
			if err := wt.Load(func() ([]byte, []byte, bool, error) {
				if idx >= nKeys {
					return nil, nil, false, nil
				}
				k := keys[idx]
				idx++
				return k, bytes.Repeat([]byte{'v'}, 100), true, nil
			}); err != nil {
				t.Fatalf("Load: %v", err)
			}
			mp.commitAll()
			if d := treeDepth(t, wt); d < 2 {
				t.Fatalf("depth = %d, want >= 2", d)
			}

			pr := newPageCountReader(mp)
			rd := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), pr)
			c := rd.Cursor()
			if pr.total != 0 {
				t.Fatalf("Cursor() performed %d reads, want 0", pr.total)
			}

			// First SeekGE into an interior leaf: reads root..leaf once.
			mid := nKeys / 2
			if !c.SeekGE(keys[mid]) || !bytes.Equal(c.Key(), keys[mid]) {
				t.Fatalf("1st SeekGE = (%v, %q, %v)", c.Valid(), c.Key(), c.Err())
			}
			if lc.branch.Type() == node.PageBranchSegBuffer && c.mc != nil {
				t.Fatal("quiescent BranchBuffered cursor unexpectedly attached mergeCursor")
			}
			if pr.total != treeDepth(t, wt) {
				t.Fatalf("1st SeekGE read %d pages, want exact depth %d (no double root/leaf read)", pr.total, treeDepth(t, wt))
			}

			// Tier 1: correlated SeekGE inside same decoded window: ZERO page reads,
			// validating and arming the pinned leaf's root-to-leaf fence once.
			pr.reset()
			if !c.SeekGE(keys[mid]) || !bytes.Equal(c.Key(), keys[mid]) {
				t.Fatalf("in-window SeekGE exact = (%v, %q, %v)", c.Valid(), c.Key(), c.Err())
			}
			if pr.total != 0 || c.fenceState != fenceArmed {
				t.Fatalf("in-window SeekGE reads=%d fenceState=%d, want 0/fenceArmed", pr.total, c.fenceState)
			}

			// Tier 2: cross-group seek within the same pinned leaf lazily arms
			// the routing fence [fenceLo, fenceHi) with ZERO page reads.
			// Find a key in the same leaf outside c.ents (probe 1 group away).
			nearIdx := mid - 5
			if nearIdx < 0 {
				nearIdx = mid + 5
			}
			pr.reset()
			if !c.SeekGE(keys[nearIdx]) || !bytes.Equal(c.Key(), keys[nearIdx]) {
				t.Fatalf("same-leaf cross-group SeekGE = (%v, %q, %v)", c.Valid(), c.Key(), c.Err())
			}
			if pr.total != 0 {
				t.Fatalf("same-leaf cross-group SeekGE read %d pages, want 0", pr.total)
			}
			if c.fenceState != fenceArmed || !c.fenceHasLo || !c.fenceHasHi {
				t.Fatalf("cursor fence not armed on cross-group seek: state=%d hasLo=%v hasHi=%v", c.fenceState, c.fenceHasLo, c.fenceHasHi)
			}

			// Collect exact indices belonging to this pinned leaf's [fenceLo, fenceHi).
			leafLo := slices.Clone(c.fenceLo)
			leafHi := slices.Clone(c.fenceHi)
			firstIdx := sort.Search(nKeys, func(i int) bool { return bytes.Compare(keys[i], leafLo) >= 0 })
			lastIdx := sort.Search(nKeys, func(i int) bool { return bytes.Compare(keys[i], leafHi) >= 0 }) - 1
			if lastIdx-firstIdx < 8 {
				t.Fatalf("pinned leaf too small: [%d, %d]", firstIdx, lastIdx)
			}

			// Correlated SeekGE to firstIdx of the SAME leaf: ZERO page reads!
			pr.reset()
			if !c.SeekGE(keys[firstIdx]) || !bytes.Equal(c.Key(), keys[firstIdx]) {
				t.Fatalf("same-leaf SeekGE(firstIdx) = (%v, %q, %v)", c.Valid(), c.Key(), c.Err())
			}
			if pr.total != 0 {
				t.Fatalf("cross-group same-leaf SeekGE read %d pages, want 0", pr.total)
			}
			// Lower leaf-edge gap [fenceLo, firstKey) while grp == 0: ZERO page reads!
			if bytes.Compare(leafLo, keys[firstIdx]) >= 0 {
				t.Fatalf("expected shortened separator leafLo %q < keys[firstIdx] %q", leafLo, keys[firstIdx])
			}
			pr.reset()
			if !c.SeekGE(leafLo) || !bytes.Equal(c.Key(), keys[firstIdx]) {
				t.Fatalf("lower-edge SeekGE(leafLo) = (%v, %q, %v), want %q", c.Valid(), c.Key(), c.Err(), keys[firstIdx])
			}
			if pr.total != 0 {
				t.Fatalf("lower-edge SeekGE read %d pages, want 0", pr.total)
			}

			// SeekGE to lastIdx of pinned leaf (cross-group), then SeekLT in upper gap
			// (lastKey, fenceHi) with grp+win == nGrps: ZERO page reads!
			pr.reset()
			if !c.SeekGE(keys[lastIdx]) || !bytes.Equal(c.Key(), keys[lastIdx]) {
				t.Fatalf("same-leaf SeekGE(lastIdx) = (%v, %q, %v)", c.Valid(), c.Key(), c.Err())
			}
			if pr.total != 0 {
				t.Fatalf("same-leaf SeekGE(lastIdx) read %d pages, want 0", pr.total)
			}
			upperGap := append(slices.Clone(keys[lastIdx]), 'z')
			pr.reset()
			if !c.SeekLT(upperGap) || !bytes.Equal(c.Key(), keys[lastIdx]) {
				t.Fatalf("upper-edge SeekLT = (%v, %q, %v), want %q", c.Valid(), c.Key(), c.Err(), keys[lastIdx])
			}
			if pr.total != 0 {
				t.Fatalf("upper-edge SeekLT read %d pages, want 0", pr.total)
			}
			// In-window SeekLT on exact key inside pinned leaf: ZERO page reads!
			pr.reset()
			if !c.SeekLT(keys[lastIdx]) || !bytes.Equal(c.Key(), keys[lastIdx-1]) {
				t.Fatalf("in-window SeekLT(lastIdx) = (%v, %q, %v), want %q", c.Valid(), c.Key(), c.Err(), keys[lastIdx-1])
			}
			if pr.total != 0 {
				t.Fatalf("in-window SeekLT read %d pages, want 0", pr.total)
			}

			// Upper leaf-edge gap SeekGE(upperGap) must step via nextLeaf() to keys[lastIdx+1]!
			if !c.SeekGE(upperGap) || !bytes.Equal(c.Key(), keys[lastIdx+1]) {
				t.Fatalf("upper-gap SeekGE = (%v, %q, %v), want %q", c.Valid(), c.Key(), c.Err(), keys[lastIdx+1])
			}

			// Return to pinned leaf and verify exact boundary probes:
			//   SeekGE(leafHi) MUST leave pinned leaf and land on keys[lastIdx+1].
			//   SeekLT(leafHi) MUST return keys[lastIdx].
			//   SeekLT(keys[firstIdx]) MUST step via prevLeaf() to keys[firstIdx-1].
			//   SeekLT(leafLo) MUST return keys[firstIdx-1].
			if !c.SeekGE(keys[mid]) {
				t.Fatalf("re-pin SeekGE: %v", c.Err())
			}
			if !c.SeekGE(leafHi) || !bytes.Equal(c.Key(), keys[lastIdx+1]) {
				t.Fatalf("SeekGE(leafHi) = (%v, %q, %v), want %q", c.Valid(), c.Key(), c.Err(), keys[lastIdx+1])
			}
			if !c.SeekGE(keys[mid]) {
				t.Fatalf("re-pin SeekGE: %v", c.Err())
			}
			if !c.SeekLT(leafHi) || !bytes.Equal(c.Key(), keys[lastIdx]) {
				t.Fatalf("SeekLT(leafHi) = (%v, %q, %v), want %q", c.Valid(), c.Key(), c.Err(), keys[lastIdx])
			}
			if !c.SeekGE(keys[mid]) {
				t.Fatalf("re-pin SeekGE: %v", c.Err())
			}
			if !c.SeekLT(keys[firstIdx]) || !bytes.Equal(c.Key(), keys[firstIdx-1]) {
				t.Fatalf("SeekLT(firstIdx) = (%v, %q, %v), want %q", c.Valid(), c.Key(), c.Err(), keys[firstIdx-1])
			}
			if !c.SeekGE(keys[mid]) {
				t.Fatalf("re-pin SeekGE: %v", c.Err())
			}
			if !c.SeekLT(leafLo) || !bytes.Equal(c.Key(), keys[firstIdx-1]) {
				t.Fatalf("SeekLT(leafLo) = (%v, %q, %v), want %q", c.Valid(), c.Key(), c.Err(), keys[firstIdx-1])
			}

			// CRITICAL: EOF exhaustion (Last -> Next -> false) empties c.stack.
			// c.leafPage MUST be cleared so subsequent SeekGE(keys[0]) / SeekLT(keys[last])
			// do not treat empty stack as a lone-root [-∞, +∞) fence!
			if !c.Last() || !bytes.Equal(c.Key(), keys[nKeys-1]) {
				t.Fatalf("Last = (%v, %q, %v)", c.Valid(), c.Key(), c.Err())
			}
			if c.Next() || c.Err() != nil {
				t.Fatalf("Next past Last = (%v, %v), want (false, nil)", c.Valid(), c.Err())
			}
			if !c.SeekGE(keys[0]) || !bytes.Equal(c.Key(), keys[0]) {
				t.Fatalf("SeekGE(keys[0]) after EOF exhaustion = (%v, %q, %v), want %q", c.Valid(), c.Key(), c.Err(), keys[0])
			}
			if !c.Last() || c.Next() {
				t.Fatalf("re-exhaust EOF failed: err=%v", c.Err())
			}
			if !c.SeekLT(keys[1]) || !bytes.Equal(c.Key(), keys[0]) {
				t.Fatalf("SeekLT(keys[1]) after EOF exhaustion = (%v, %q, %v), want %q", c.Valid(), c.Key(), c.Err(), keys[0])
			}

			// CRITICAL: BOF exhaustion (First -> Prev -> false) empties c.stack.
			// Subsequent SeekLT(keys[nKeys-1]) / SeekGE(keys[nKeys-1]) MUST find the real key!
			if !c.First() || !bytes.Equal(c.Key(), keys[0]) {
				t.Fatalf("First = (%v, %q, %v)", c.Valid(), c.Key(), c.Err())
			}
			if c.Prev() || c.Err() != nil {
				t.Fatalf("Prev before First = (%v, %v), want (false, nil)", c.Valid(), c.Err())
			}
			if !c.SeekLT(keys[nKeys-1]) || !bytes.Equal(c.Key(), keys[nKeys-2]) {
				t.Fatalf("SeekLT(last) after BOF exhaustion = (%v, %q, %v), want %q", c.Valid(), c.Key(), c.Err(), keys[nKeys-2])
			}
			if !c.First() || c.Prev() {
				t.Fatalf("re-exhaust BOF failed: err=%v", c.Err())
			}
			if !c.SeekGE(keys[nKeys-1]) || !bytes.Equal(c.Key(), keys[nKeys-1]) {
				t.Fatalf("SeekGE(last) after BOF exhaustion = (%v, %q, %v), want %q", c.Valid(), c.Key(), c.Err(), keys[nKeys-1])
			}

			// Rightmost leaf upper-gap SeekGE returns false (EOF), then re-SeekGE(keys[0]) succeeds!
			pastAll := append(slices.Clone(keys[nKeys-1]), 'z')
			if c.SeekGE(pastAll) || c.Err() != nil {
				t.Fatalf("SeekGE(pastAll) = (%v, %v), want (false, nil)", c.Valid(), c.Err())
			}
			if !c.SeekGE(keys[0]) || !bytes.Equal(c.Key(), keys[0]) {
				t.Fatalf("SeekGE(keys[0]) after pastAll EOF = (%v, %q, %v)", c.Valid(), c.Key(), c.Err())
			}
			// Leftmost leaf SeekLT(keys[0]) returns false (BOF), then re-SeekLT(keys[last]) succeeds!
			if c.SeekLT(keys[0]) || c.Err() != nil {
				t.Fatalf("SeekLT(keys[0]) = (%v, %v), want (false, nil)", c.Valid(), c.Err())
			}
			if !c.SeekLT(keys[nKeys-1]) || !bytes.Equal(c.Key(), keys[nKeys-2]) {
				t.Fatalf("SeekLT(last) after BOF SeekLT = (%v, %q, %v)", c.Valid(), c.Key(), c.Err())
			}

			// Hysteresis: two consecutive out-of-leaf seeks pause loadCursorFence
			// (fenceMiss == 2 -> fenceState stays fenceUnknown on uncorrelated seeks),
			// and correlation returning (same-leaf descent or in-window hit) re-arms it!
			c2 := rd.Cursor()
			if !c2.SeekGE(keys[0]) || !c2.SeekGE(keys[nKeys/2]) || !c2.SeekGE(keys[nKeys-1]) {
				t.Fatalf("uncorrelated hysteresis setup failed: err=%v", c2.Err())
			}
			if c2.fenceMiss != 2 {
				t.Fatalf("after 2 out-of-leaf seeks: fenceMiss=%d, want 2", c2.fenceMiss)
			}
			if !c2.SeekGE(keys[firstIdx]) || c2.fenceState != fenceUnknown {
				t.Fatalf("3rd uncorrelated seek should skip loadCursorFence: valid=%v state=%d", c2.Valid(), c2.fenceState)
			}
			// Landing on the SAME leaf re-arms fenceMiss = 0!
			if !c2.SeekGE(keys[lastIdx]) || c2.fenceMiss != 0 {
				t.Fatalf("same-leaf landing did not re-arm fenceMiss: valid=%v fenceMiss=%d", c2.Valid(), c2.fenceMiss)
			}
			pr.reset()
			if !c2.SeekGE(keys[firstIdx]) || pr.total != 0 || c2.fenceState != fenceArmed {
				t.Fatalf("post-rearm cross-group seek: valid=%v reads=%d state=%d", c2.Valid(), pr.total, c2.fenceState)
			}
			// Also verify First(), Last(), cross-group Next() (nextSlow), and cross-group Prev() (prevSlow)
			// each re-arm fenceMiss = 0 after 2 uncorrelated misses!
			disarm := func() {
				if !c2.SeekGE(keys[0]) || !c2.SeekGE(keys[nKeys/2]) || !c2.SeekGE(keys[nKeys-1]) || c2.fenceMiss != 2 {
					t.Fatalf("disarm helper failed: fenceMiss=%d err=%v", c2.fenceMiss, c2.Err())
				}
			}
			disarm()
			if !c2.First() || c2.fenceMiss != 0 {
				t.Fatalf("First did not reset fenceMiss: valid=%v fenceMiss=%d", c2.Valid(), c2.fenceMiss)
			}
			disarm()
			if !c2.Last() || c2.fenceMiss != 0 {
				t.Fatalf("Last did not reset fenceMiss: valid=%v fenceMiss=%d", c2.Valid(), c2.fenceMiss)
			}
			disarm()
			// Seek to keys[firstIdx] while disarmed (stays fenceMiss == 2), then step Next() across group 0 -> 1.
			if !c2.SeekGE(keys[firstIdx]) || c2.fenceMiss != 2 {
				t.Fatalf("expected fenceMiss=2 after 3rd uncorrelated seek, got %d", c2.fenceMiss)
			}
			for c2.grp == 0 {
				if !c2.Next() {
					t.Fatalf("Next across group 0->1 failed: %v", c2.Err())
				}
			}
			if c2.fenceMiss != 0 {
				t.Fatalf("cross-group Next did not reset fenceMiss: got %d", c2.fenceMiss)
			}
			disarm()
			if !c2.SeekGE(keys[lastIdx]) || c2.fenceMiss != 2 {
				t.Fatalf("expected fenceMiss=2 after uncorrelated seek to lastIdx, got %d", c2.fenceMiss)
			}
			startGrp := c2.grp
			for c2.grp == startGrp {
				if !c2.Prev() {
					t.Fatalf("Prev across group boundary failed: %v", c2.Err())
				}
			}
			if c2.fenceMiss != 0 {
				t.Fatalf("cross-group Prev did not reset fenceMiss: got %d", c2.fenceMiss)
			}

			// Widened multi-group window (c.win > 1) after forward Next() steps:
			// verify Tier 1 SeekGE/SeekLT across group boundaries inside c.ents and
			// Tier 2 SeekLT(upperGap) when c.grp > 0 && c.grp+c.win == c.nGrps && c.win > 1.
			cw := rd.Cursor()
			if !cw.SeekGE(keys[firstIdx]) || cw.nGrps < 6 {
				t.Fatalf("multi-group leaf fixture: valid=%v nGrps=%d, want >= 6", cw.Valid(), cw.nGrps)
			}
			// Step forward until adaptive window widens (c.win > 1) while still inside pinned leaf.
			for cw.win <= 1 {
				if !cw.Next() {
					t.Fatalf("Next while widening window failed: err=%v", cw.Err())
				}
			}
			if cw.win <= 1 || cw.grp <= 0 {
				t.Fatalf("expected widened multi-group window: grp=%d win=%d nGrps=%d", cw.grp, cw.win, cw.nGrps)
			}
			// Tier 1 SeekGE & SeekLT across group boundaries inside the widened c.ents: 0 reads!
			winFirst := slices.Clone(cw.key(0))
			winMid := slices.Clone(cw.key(len(cw.ents) / 2))
			winLast := slices.Clone(cw.key(len(cw.ents) - 1))
			pr.reset()
			if !cw.SeekGE(winLast) || !bytes.Equal(cw.Key(), winLast) {
				t.Fatalf("widened Tier 1 SeekGE(winLast) = (%v, %q, %v)", cw.Valid(), cw.Key(), cw.Err())
			}
			if !cw.SeekLT(winLast) || bytes.Compare(cw.Key(), winLast) >= 0 {
				t.Fatalf("widened Tier 1 SeekLT(winLast) = (%v, %q, %v)", cw.Valid(), cw.Key(), cw.Err())
			}
			if !cw.SeekGE(winMid) || !bytes.Equal(cw.Key(), winMid) {
				t.Fatalf("widened Tier 1 SeekGE(winMid) = (%v, %q, %v)", cw.Valid(), cw.Key(), cw.Err())
			}
			if !cw.SeekGE(winFirst) || !bytes.Equal(cw.Key(), winFirst) {
				t.Fatalf("widened Tier 1 SeekGE(winFirst) = (%v, %q, %v)", cw.Valid(), cw.Key(), cw.Err())
			}
			if pr.total != 0 {
				t.Fatalf("widened Tier 1 seeks read %d pages, want 0", pr.total)
			}
			// Now advance via Next() from keys[firstIdx] to reach a widened window
			// ending at the leaf's last group (c.grp > 0 && c.grp+c.win == c.nGrps && c.win > 1).
			if !cw.SeekGE(keys[firstIdx]) {
				t.Fatalf("re-seek firstIdx: %v", cw.Err())
			}
			for cw.grp+cw.win < cw.nGrps {
				if !cw.Next() {
					t.Fatalf("Next to leaf tail failed: err=%v", cw.Err())
				}
			}
			if cw.grp <= 0 || cw.win <= 1 || cw.grp+cw.win != cw.nGrps {
				t.Fatalf("expected widened tail window: grp=%d win=%d nGrps=%d", cw.grp, cw.win, cw.nGrps)
			}
			pr.reset()
			if !cw.SeekLT(upperGap) || !bytes.Equal(cw.Key(), keys[lastIdx]) {
				t.Fatalf("widened tail Tier 2 SeekLT(upperGap) = (%v, %q, %v), want %q", cw.Valid(), cw.Key(), cw.Err(), keys[lastIdx])
			}
			if pr.total != 0 {
				t.Fatalf("widened tail Tier 2 SeekLT read %d pages, want 0", pr.total)
			}
		})
	}

	// Overflow bounding separator disarm on Cursor: mixed SeekGE/SeekLT across
	// every key & interleaved gap on an overflow-key tree must match oracle 100%.
	t.Run("overflow-separator-cursor", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 4, Checksums: true}
		mp := newMemPager()
		wt := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, 0, mp, nil)
		inlineT := cfg.InlineThreshold()
		pfx := bytes.Repeat([]byte{'Q'}, inlineT+24)
		const n = 80
		keys := make([][]byte, n)
		for i := 0; i < n; i++ {
			keys[i] = append(slices.Clone(pfx), fmt.Sprintf("_%04d", i*2)...)
		}
		idx := 0
		if err := wt.Load(func() ([]byte, []byte, bool, error) {
			if idx >= n {
				return nil, nil, false, nil
			}
			k := keys[idx]
			idx++
			return k, []byte("v"), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		mp.commitAll()
		rd := NewReader(cfg, node.LeafSegregated{}, node.BranchSegregated{}, wt.Root(), mp)
		c := rd.Cursor()
		// Ping-pong SeekGE and SeekLT across present keys and gaps.
		for i := 0; i < n; i++ {
			if !c.SeekGE(keys[i]) || !bytes.Equal(c.Key(), keys[i]) {
				t.Fatalf("overflow SeekGE(%d) = (%v, %q, %v)", i, c.Valid(), c.Key(), c.Err())
			}
			gap := append(slices.Clone(pfx), fmt.Sprintf("_%04d", i*2+1)...)
			if !c.SeekLT(gap) || !bytes.Equal(c.Key(), keys[i]) {
				t.Fatalf("overflow SeekLT(gap %d) = (%v, %q, %v)", i, c.Valid(), c.Key(), c.Err())
			}
			if i+1 < n {
				if !c.SeekGE(gap) || !bytes.Equal(c.Key(), keys[i+1]) {
					t.Fatalf("overflow SeekGE(gap %d) = (%v, %q, %v)", i, c.Valid(), c.Key(), c.Err())
				}
			}
		}
		// Verify probeInLeafFence disarms cleanly on an overflow bounding separator.
		if !c.SeekGE(keys[n/2]) || !bytes.Equal(c.Key(), keys[n/2]) {
			t.Fatalf("overflow SeekGE(mid): valid=%v err=%v", c.Valid(), c.Err())
		}
		if c.probeInLeafFence(keys[n/2]) || c.fenceState != fenceDisarmed {
			t.Fatalf("overflow cursor probeInLeafFence did not disarm: fenceState=%d, want %d", c.fenceState, fenceDisarmed)
		}
		// Corrupt a root overflow separator's KeyExt page and verify descendSeek
		// aborts immediately at the branch on c.t.tcErr without binding a child leaf.
		var kb []byte
		corruptedSep := false
		if err := (node.BranchSegregated{}).DecodeAll(&cfg, mp.arenaAt(wt.Root()), &kb, func(s node.Sep) {
			if s.KeyExt != nil && !corruptedSep {
				mp.arenaAt(s.KeyExt.Page)[0] = 0x7f
				corruptedSep = true
			}
		}); err != nil || !corruptedSep {
			t.Fatalf("root DecodeAll: err=%v corruptedSep=%v", err, corruptedSep)
		}
		cBad := rd.Cursor()
		if cBad.SeekGE(pfx) || cBad.Err() == nil || cBad.leafPage != nil {
			t.Fatalf("SeekGE over corrupt separator extent: valid=%v err=%v leafBound=%v", cBad.Valid(), cBad.Err(), cBad.leafPage != nil)
		}
	})
}

// TestQuiescentBranchBufferedBypass verifies quiescent BranchBuffered read
// bypasses across bulk-loaded quiescent trees, writable-tx safety (delBuffered
// negative control), height-2 drain returning to quiescent, dirty roots with
// quiescent child sub-branches, corrupt root lazy error surfacing, and
// SetSuffixBounds before first seek.
func TestQuiescentBranchBufferedBypass(t *testing.T) {
	for _, leaf := range []Leaf{node.LeafInterleaved{}, node.LeafSegregated{}} {
		t.Run(fmt.Sprintf("leaf_%x", leaf.Type()), func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 8, Checksums: true, BufferFence: true}
			mp := newMemPager()
			wt := NewWriter(cfg, leaf, node.BranchBuffered{}, 0, mp, nil)
			const nKeys = 400
			keys := make([][]byte, nKeys)
			for i := 0; i < nKeys; i++ {
				keys[i] = fmt.Appendf(nil, "q/%06d/quiescent_pad", i*2)
			}
			idx := 0
			if err := wt.Load(func() ([]byte, []byte, bool, error) {
				if idx >= nKeys {
					return nil, nil, false, nil
				}
				k := keys[idx]
				idx++
				return k, bytes.Repeat([]byte{'Q'}, 120), true, nil
			}); err != nil {
				t.Fatalf("Load: %v", err)
			}
			mp.commitAll()
			if node.SubtreeBuffered(mp.arenaAt(wt.Root())) {
				t.Fatal("loaded root unexpectedly SubtreeBuffered")
			}

			// 1. Read-only view caches quiescence on first Get and bypasses to getPlain + hintProbe.
			pr := newPageCountReader(mp)
			rd := NewReader(cfg, leaf, node.BranchBuffered{}, wt.Root(), pr)
			if _, ok, err := rd.Get(keys[200]); err != nil || !ok {
				t.Fatalf("1st Get: ok=%v err=%v", ok, err)
			}
			if rd.quiescentGen != rd.gen || !rd.quiescent {
				t.Fatalf("read-only quiescent cache not set: gen=%d qGen=%d q=%v", rd.gen, rd.quiescentGen, rd.quiescent)
			}
			if _, ok, err := rd.Get(keys[201]); err != nil || !ok {
				t.Fatalf("2nd correlated Get: ok=%v err=%v", ok, err)
			}
			pr.reset()
			if _, ok, err := rd.Get(keys[200]); err != nil || !ok {
				t.Fatalf("3rd correlated Get: ok=%v err=%v", ok, err)
			}
			if pr.total != 1 || pr.reads[rd.hintID] != 1 {
				t.Fatalf("quiescent armed Get reads=%d hintLeaf=%d, want 1/1", pr.total, pr.reads[rd.hintID])
			}
			// Cursor opened after Get inherits cached quiescence immediately (0 reads on Reset, plain path).
			pr.reset()
			c := rd.Cursor()
			if pr.total != 0 || c.bufMode != bufModePlain || c.mc != nil {
				t.Fatalf("cached quiescent Cursor: reads=%d bufMode=%d mc=%v", pr.total, c.bufMode, c.mc)
			}
			if !c.SeekGE(keys[200]) || !bytes.Equal(c.Key(), keys[200]) {
				t.Fatalf("quiescent Cursor SeekGE: valid=%v err=%v", c.Valid(), c.Err())
			}
			pr.reset()
			if !c.SeekGE(keys[201]) || !bytes.Equal(c.Key(), keys[201]) {
				t.Fatalf("quiescent Cursor 2nd SeekGE: valid=%v err=%v", c.Valid(), c.Err())
			}
			if pr.total != 0 {
				t.Fatalf("quiescent Cursor correlated SeekGE read %d pages, want 0", pr.total)
			}

			// 2. CRITICAL NEGATIVE CONTROL (writable-tx delBuffered):
			// Open writable Tree on the quiescent root; Get(k) MUST NOT cache
			// quiescentGen, because Delete(k) calls getBuffered then enqueueRoot
			// mutating root to buffered! Subsequent Get(k) and Cursor().SeekGE(k)
			// in the SAME writable tx MUST observe k as deleted.
			wt2 := NewWriter(cfg, leaf, node.BranchBuffered{}, wt.Root(), mp, nil)
			if _, ok, err := wt2.Get(keys[100]); err != nil || !ok {
				t.Fatalf("writable Get before Delete: ok=%v err=%v", ok, err)
			}
			if wt2.quiescentGen == wt2.gen {
				t.Fatal("writable tree cached quiescentGen — would stale-bypass after delBuffered")
			}
			if ok, err := wt2.Delete(keys[100]); err != nil || !ok {
				t.Fatalf("writable Delete: ok=%v err=%v", ok, err)
			}
			if _, ok, err := wt2.Get(keys[100]); err != nil || ok {
				t.Fatalf("writable Get after Delete = (ok=%v, err=%v), want absent", ok, err)
			}
			cw := wt2.Cursor()
			if !cw.SeekGE(keys[100]) || bytes.Equal(cw.Key(), keys[100]) || !bytes.Equal(cw.Key(), keys[101]) {
				t.Fatalf("writable Cursor SeekGE(deleted) = (%v, %q, %v), want %q", cw.Valid(), cw.Key(), cw.Err(), keys[101])
			}
			if cw.mc == nil {
				t.Fatal("writable Cursor after buffered Delete did not attach mergeCursor")
			}
			// Cursor created on quiescent writable tree is invalidated on Put.
			wt3 := NewWriter(cfg, leaf, node.BranchBuffered{}, wt.Root(), mp, nil)
			cPre := wt3.Cursor()
			if !cPre.First() || cPre.mc != nil {
				t.Fatalf("quiescent writable First: valid=%v mc=%v err=%v", cPre.Valid(), cPre.mc, cPre.Err())
			}
			if wt3.quiescentGen == wt3.gen {
				t.Fatal("writable Cursor.resolveBuffered cached quiescentGen")
			}
			if err := wt3.Put([]byte("q/000001/new_buf_key"), []byte("new-val")); err != nil {
				t.Fatal(err)
			}
			if cPre.Next() || !errors.Is(cPre.Err(), ErrCursorInvalidated) {
				t.Fatalf("old cursor after Put: valid=%v err=%v, want ErrCursorInvalidated", cPre.Valid(), cPre.Err())
			}
			cPost := wt3.Cursor()
			if !cPost.SeekGE([]byte("q/000001/new_buf_key")) || string(cPost.Key()) != "q/000001/new_buf_key" {
				t.Fatalf("new cursor after Put = (%v, %q, %v)", cPost.Valid(), cPost.Key(), cPost.Err())
			}
			if cPost.mc == nil {
				t.Fatal("new cursor after Put did not attach mergeCursor")
			}
		})
	}

	// 3. Height-2 drain clears flagSubtreeBuffered back to 0 -> fresh Reader bypasses mergeCursor.
	t.Run("height2-drain-re-enables-bypass", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 8, Checksums: true, BufferFence: true}
		mp := newMemPager()
		tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, 0, mp, nil)
		i := 0
		if err := tr.Load(func() ([]byte, []byte, bool, error) {
			if i >= 16 {
				return nil, nil, false, nil
			}
			k := fmt.Appendf(nil, "h2/%04d", i)
			i++
			return k, bytes.Repeat([]byte("A"), 600), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := tr.Put([]byte("h2/0005/x"), []byte("tiny")); err != nil {
			t.Fatal(err)
		}
		mp.commitAll()
		// While buffered: Cursor attaches mergeCursor.
		rdDirty := NewReader(cfg, node.LeafSegregated{}, node.BranchBuffered{}, tr.Root(), mp)
		cDirty := rdDirty.Cursor()
		if !cDirty.First() || cDirty.mc == nil {
			t.Fatalf("dirty height-2 cursor: valid=%v mc=%v err=%v", cDirty.Valid(), cDirty.mc, cDirty.Err())
		}
		// Force drain into leaves via oversized put -> root returns to quiescent.
		wtDrain := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, tr.Root(), mp, nil)
		if err := wtDrain.Put([]byte("h2/0006/big"), bytes.Repeat([]byte("B"), 5000)); err != nil {
			t.Fatal(err)
		}
		mp.commitAll()
		if node.SubtreeBuffered(mp.arenaAt(wtDrain.Root())) {
			t.Fatal("height-2 root stayed SubtreeBuffered after drain")
		}
		rdClean := NewReader(cfg, node.LeafSegregated{}, node.BranchBuffered{}, wtDrain.Root(), mp)
		cClean := rdClean.Cursor()
		if !cClean.SeekGE([]byte("h2/0005/x")) || string(cClean.Key()) != "h2/0005/x" {
			t.Fatalf("post-drain SeekGE = (%v, %q, %v)", cClean.Valid(), cClean.Key(), cClean.Err())
		}
		if cClean.mc != nil {
			t.Fatal("post-drain quiescent cursor still attached mergeCursor")
		}
	})

	// 4. Dirty height-3 buffered tree with buffered root + quiescent child sub-branches:
	// Get and mergeCursor must skip quiescent sub-branch buffers
	// and match the full oracle across Get, First, Last, SeekGE, SeekLT, Next, Prev.
	t.Run("dirty-root-with-quiescent-subbranches", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 8, Checksums: true, BufferFence: true}
		mp := newMemPager()
		tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, 0, mp, nil)
		oracle := make(map[string]string)
		const loadN = 1300
		val := string(bytes.Repeat([]byte("V"), 1500))
		i := 0
		if err := tr.Load(func() ([]byte, []byte, bool, error) {
			if i >= loadN {
				return nil, nil, false, nil
			}
			k := fmt.Sprintf("k/%06d", i)
			oracle[k] = val
			i++
			return []byte(k), []byte(val), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if d := treeDepth(t, tr); d < 3 {
			t.Fatalf("depth = %d, want >= 3", d)
		}
		// Buffer 3 small writes (fits in root buffer; child branches remain quiescent!).
		for _, kv := range [][2]string{
			{"k/000010/buf", "b1"},
			{"k/000350/buf", "b2"},
			{"k/000700/buf", "b3"},
		} {
			if err := tr.Put([]byte(kv[0]), []byte(kv[1])); err != nil {
				t.Fatal(err)
			}
			oracle[kv[0]] = kv[1]
		}
		if ok, err := tr.Delete([]byte("k/000400")); err != nil || !ok {
			t.Fatalf("Delete: ok=%v err=%v", ok, err)
		}
		delete(oracle, "k/000400")
		mp.commitAll()

		// Confirm root IS buffered and child branches ARE quiescent.
		if !node.SubtreeBuffered(mp.arenaAt(tr.Root())) {
			t.Fatal("root not SubtreeBuffered")
		}
		var childKids []node.UnitID
		bb := node.BranchBuffered{}
		if err := bb.Children(&cfg, mp.arenaAt(tr.Root()), func(id node.UnitID) {
			childKids = append(childKids, id)
		}); err != nil {
			t.Fatal(err)
		}
		quiescentChildren := 0
		for _, cid := range childKids {
			cb := mp.arenaAt(cid)
			if node.TypeOf(cb) == node.PageBranchSegBuffer && !node.SubtreeBuffered(cb) {
				quiescentChildren++
			}
		}
		if quiescentChildren == 0 {
			t.Fatal("expected quiescent child branches under dirty root")
		}

		sortedKeys := make([]string, 0, len(oracle))
		for k := range oracle {
			sortedKeys = append(sortedKeys, k)
		}
		slices.Sort(sortedKeys)

		rd := NewReader(cfg, node.LeafSegregated{}, node.BranchBuffered{}, tr.Root(), mp)
		for _, k := range sortedKeys {
			got, ok, err := rd.Get([]byte(k))
			if err != nil || !ok || string(got) != oracle[k] {
				t.Fatalf("Get(%q) = (%q, %v, %v)", k, got, ok, err)
			}
		}
		if _, ok, err := rd.Get([]byte("k/000400")); err != nil || ok {
			t.Fatalf("Get(deleted) = (%v, %v)", ok, err)
		}

		// Forward scan, reverse scan, and SeekLT across every boundary.
		c := rd.Cursor()
		var fwd []string
		for ok := c.First(); ok; ok = c.Next() {
			fwd = append(fwd, string(c.Key()))
		}
		if c.Err() != nil || !slices.Equal(fwd, sortedKeys) {
			t.Fatalf("fwd scan mismatch: err=%v len=%d/%d", c.Err(), len(fwd), len(sortedKeys))
		}
		var rev []string
		for ok := c.Last(); ok; ok = c.Prev() {
			rev = append(rev, string(c.Key()))
		}
		slices.Reverse(rev)
		if c.Err() != nil || !slices.Equal(rev, sortedKeys) {
			t.Fatalf("rev scan mismatch: err=%v len=%d/%d", c.Err(), len(rev), len(sortedKeys))
		}
		for idx := 1; idx < len(sortedKeys); idx += 17 {
			if !c.SeekLT([]byte(sortedKeys[idx])) || string(c.Key()) != sortedKeys[idx-1] {
				t.Fatalf("SeekLT(%q) = (%v, %q, %v), want %q", sortedKeys[idx], c.Valid(), c.Key(), c.Err(), sortedKeys[idx-1])
			}
		}
	})

	// 5. Corrupt root on 0x05 Cursor: Cursor() does 0 reads; first seek surfaces
	// ErrCorrupt with 1 read. Also SetSuffixBounds before first seek on both
	// quiescent and dirty 0x05 trees reads root at most once when disjoint.
	t.Run("corrupt-root-and-suffix-before-first-seek", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 8, SuffixWidth: 8, Checksums: true, BufferFence: true}
		mp := newMemPager()
		tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, 0, mp, nil)
		i := 0
		if err := tr.Load(func() ([]byte, []byte, bool, error) {
			if i >= 60 {
				return nil, nil, false, nil
			}
			k := make([]byte, 8+8)
			copy(k, fmt.Sprintf("key/%04d", i))
			binary.BigEndian.PutUint64(k[8:], uint64(100+i))
			i++
			return k, bytes.Repeat([]byte{'s'}, 200), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		mp.commitAll()

		// Quiescent: SetSuffixBounds before first seek (both matching and disjoint).
		pr := newPageCountReader(mp)
		rdQ := NewReader(cfg, node.LeafSegregated{}, node.BranchBuffered{}, tr.Root(), pr)
		cQ := rdQ.Cursor()
		var lo, hi [8]byte
		binary.BigEndian.PutUint64(lo[:], 120)
		binary.BigEndian.PutUint64(hi[:], 129)
		cQ.SetSuffixBounds(lo[:], hi[:])
		if pr.total != 0 {
			t.Fatalf("SetSuffixBounds before first seek read %d pages, want 0", pr.total)
		}
		count := 0
		for ok := cQ.First(); ok; ok = cQ.Next() {
			count++
		}
		if cQ.Err() != nil || count != 10 || cQ.mc != nil {
			t.Fatalf("quiescent suffix scan: count=%d mc=%v err=%v", count, cQ.mc, cQ.Err())
		}

		// Dirty: Put one new buffered entry in [120, 129], verify SetSuffixBounds
		// before first seek propagates to mergeCursor AND disjoint bounds read ONLY 1 page (root).
		wtD := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, tr.Root(), mp, nil)
		extra := make([]byte, 16)
		copy(extra, "key/0099")
		binary.BigEndian.PutUint64(extra[8:], 125)
		if err := wtD.Put(extra, []byte("buf-sfx")); err != nil {
			t.Fatal(err)
		}
		mp.commitAll()
		prD := newPageCountReader(mp)
		rdD := NewReader(cfg, node.LeafSegregated{}, node.BranchBuffered{}, wtD.Root(), prD)
		cD := rdD.Cursor()
		var disLo, disHi [8]byte
		binary.BigEndian.PutUint64(disLo[:], 900)
		binary.BigEndian.PutUint64(disHi[:], 999)
		cD.SetSuffixBounds(disLo[:], disHi[:])
		if cD.First() || cD.Err() != nil {
			t.Fatalf("dirty disjoint suffix First: valid=%v err=%v", cD.Valid(), cD.Err())
		}
		if prD.total != 1 {
			t.Fatalf("dirty disjoint suffix First read %d pages, want 1 (no double root read)", prD.total)
		}
		cD2 := rdD.Cursor()
		cD2.SetSuffixBounds(lo[:], hi[:])
		count = 0
		for ok := cD2.First(); ok; ok = cD2.Next() {
			count++
		}
		if cD2.Err() != nil || count != 11 || cD2.mc == nil {
			t.Fatalf("dirty suffix scan: count=%d mc=%v err=%v", count, cD2.mc, cD2.Err())
		}

		// Corrupt root page: Cursor() does 0 reads; each positioning op fails with ErrCorrupt in 1 read.
		mp.arenaAt(wtD.Root())[0] ^= 0xff
		for _, op := range []string{"First", "Last", "SeekGE", "SeekLT"} {
			prC := newPageCountReader(mp)
			rdC := NewReader(cfg, node.LeafSegregated{}, node.BranchBuffered{}, wtD.Root(), prC)
			cC := rdC.Cursor()
			if prC.total != 0 || cC.Err() != nil {
				t.Fatalf("%s: Cursor() reads=%d err=%v, want 0/nil", op, prC.total, cC.Err())
			}
			var ok bool
			switch op {
			case "First":
				ok = cC.First()
			case "Last":
				ok = cC.Last()
			case "SeekGE":
				ok = cC.SeekGE([]byte("key/0010"))
			case "SeekLT":
				ok = cC.SeekLT([]byte("key/0010"))
			}
			if ok || !errors.Is(cC.Err(), ErrCorrupt) || prC.total != 1 {
				t.Fatalf("%s on corrupt root: ok=%v err=%v reads=%d, want false/ErrCorrupt/1", op, ok, cC.Err(), prC.total)
			}
		}
	})
}

// TestPropCursorReusedSeekOracle drives a single reused Cursor through random
// interleaved First/Last/SeekGE/SeekLT/Next/Prev/NextLogical/SetSuffixBounds
// sequences across all 6 layouts (quiescent & dirty buffered, with and without
// SuffixWidth and overflow keys) against a sorted-slice reference oracle.
func TestPropCursorReusedSeekOracle(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		layouts := allTreeLayouts()
		lc := layouts[rapid.IntRange(0, len(layouts)-1).Draw(t, "layout")]
		sfxW := rapid.SampledFrom([]int{0, 8}).Draw(t, "sfxW")
		dirtyBuf := lc.branch.Type() == node.PageBranchSegBuffer && rapid.Bool().Draw(t, "dirtyBuf")
		withOvf := rapid.Bool().Draw(t, "withOvf")

		cfg := node.Config{
			PageSize:    4096,
			GroupTarget: rapid.SampledFrom([]int{2, 4, 8}).Draw(t, "groupTarget"),
			SuffixWidth: sfxW,
			Checksums:   true,
			BufferFence: true,
		}
		mp := newMemPager()
		wt := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
		inlineT := cfg.InlineThreshold()

		nBase := rapid.IntRange(40, 220).Draw(t, "nBase")
		oracleMap := make(map[string]string, nBase+10)
		baseKeys := make([]string, 0, nBase)
		for i := 0; i < nBase; i++ {
			var k []byte
			switch {
			case sfxW > 0 && i%7 == 0: // genuine < SuffixWidth short key
				k = fmt.Appendf(nil, "s/%03d", i)
			case withOvf && i%11 == 0:
				k = append(bytes.Repeat([]byte{'O'}, inlineT+16), fmt.Sprintf("_%04d", i)...)
			default:
				k = fmt.Appendf(nil, "k/%04d/pad", i*2)
			}
			if sfxW > 0 && i%7 != 0 {
				var sb [8]byte
				binary.BigEndian.PutUint64(sb[:], uint64(i%10))
				k = append(k, sb[:]...)
			}
			ks := string(k)
			if _, dup := oracleMap[ks]; dup {
				continue
			}
			val := fmt.Sprintf("v/%04d/%s", i, bytes.Repeat([]byte{'z'}, 120))
			oracleMap[ks] = val
			baseKeys = append(baseKeys, ks)
		}
		slices.Sort(baseKeys)

		loadIdx := 0
		if err := wt.Load(func() ([]byte, []byte, bool, error) {
			if loadIdx >= len(baseKeys) {
				return nil, nil, false, nil
			}
			ks := baseKeys[loadIdx]
			loadIdx++
			return []byte(ks), []byte(oracleMap[ks]), true, nil
		}); err != nil {
			t.Fatalf("Load: %v", err)
		}
		if dirtyBuf {
			for j := 0; j < 6; j++ {
				k := fmt.Appendf(nil, "k/%04d/pad_buf", j*15+1)
				if sfxW > 0 {
					var sb [8]byte
					binary.BigEndian.PutUint64(sb[:], uint64(j%10))
					k = append(k, sb[:]...)
				}
				v := fmt.Sprintf("bv/%d", j)
				if err := wt.Put(k, []byte(v)); err != nil {
					t.Fatalf("Put buf: %v", err)
				}
				oracleMap[string(k)] = v
			}
			if len(baseKeys) > 10 {
				if _, err := wt.Delete([]byte(baseKeys[len(baseKeys)/2])); err != nil {
					t.Fatalf("Delete buf: %v", err)
				}
				delete(oracleMap, baseKeys[len(baseKeys)/2])
			}
		}
		mp.commitAll()

		allKeys := make([]string, 0, len(oracleMap))
		for k := range oracleMap {
			allKeys = append(allKeys, k)
		}
		slices.Sort(allKeys)

		rd := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), mp)
		c := rd.Cursor()

		var sfxOn bool
		var sfxMin, sfxMax uint64
		var hasSfxMin, hasSfxMax bool
		activeKeys := func() []string {
			if !sfxOn {
				return allKeys
			}
			out := make([]string, 0, len(allKeys))
			for _, k := range allKeys {
				if len(k) < sfxW {
					continue
				}
				sv := binary.BigEndian.Uint64([]byte(k[len(k)-sfxW:]))
				if hasSfxMin && sv < sfxMin {
					continue
				}
				if hasSfxMax && sv > sfxMax {
					continue
				}
				out = append(out, k)
			}
			return out
		}

		// Track oracle cursor position: -1 = invalid.
		pos := -1
		cur := activeKeys()

		checkState := func(step int, op string) {
			t.Helper()
			if c.Err() != nil {
				t.Fatalf("step %d (%s): unexpected cursor error %v", step, op, c.Err())
			}
			if pos < 0 || pos >= len(cur) {
				if c.Valid() {
					t.Fatalf("step %d (%s): got Valid=true key=%q, want invalid", step, op, c.Key())
				}
				return
			}
			if !c.Valid() {
				t.Fatalf("step %d (%s): got Valid=false, want key=%q", step, op, cur[pos])
			}
			if string(c.Key()) != cur[pos] {
				t.Fatalf("step %d (%s): key=%q, want %q", step, op, c.Key(), cur[pos])
			}
			v, err := c.Value()
			if err != nil || string(v) != oracleMap[cur[pos]] {
				t.Fatalf("step %d (%s): val=(%q, %v), want %q", step, op, v, err, oracleMap[cur[pos]])
			}
		}

		makeProbe := func(step int) []byte {
			kind := rapid.IntRange(0, 5).Draw(t, fmt.Sprintf("pk_%d", step))
			switch kind {
			case 0:
				return []byte{}
			case 1:
				return []byte{0xff, 0xff, 0xff}
			case 2:
				// Exact existing key (correlated or random).
				if len(allKeys) == 0 {
					return []byte("a")
				}
				return []byte(allKeys[rapid.IntRange(0, len(allKeys)-1).Draw(t, fmt.Sprintf("pi_%d", step))])
			case 3:
				// Slightly past an existing key (exercises gaps + leaf edges).
				if len(allKeys) == 0 {
					return []byte("a")
				}
				base := allKeys[rapid.IntRange(0, len(allKeys)-1).Draw(t, fmt.Sprintf("pg_%d", step))]
				return append([]byte(base), 0x01)
			case 4:
				// Nearby current cursor key to heavily stress in-leaf routing fence hits.
				if pos >= 0 && pos < len(cur) {
					delta := rapid.IntRange(-5, 5).Draw(t, fmt.Sprintf("pd_%d", step))
					target := max(0, min(len(cur)-1, pos+delta))
					b := []byte(cur[target])
					if rapid.Bool().Draw(t, fmt.Sprintf("pt_%d", step)) {
						b = append(b, 0x01)
					}
					return b
				}
				return []byte("k/0050")
			default:
				return []byte(fmt.Sprintf("k/%04d/pad", rapid.IntRange(0, nBase*2+5).Draw(t, fmt.Sprintf("pr_%d", step))))
			}
		}

		steps := rapid.IntRange(60, 140).Draw(t, "steps")
		for step := 0; step < steps; step++ {
			op := rapid.IntRange(0, 7).Draw(t, fmt.Sprintf("op_%d", step))
			switch op {
			case 0: // First
				ok := c.First()
				if len(cur) == 0 {
					pos = -1
				} else {
					pos = 0
				}
				if ok != (pos >= 0) {
					t.Fatalf("step %d First: ok=%v want %v", step, ok, pos >= 0)
				}
				checkState(step, "First")
			case 1: // Last
				ok := c.Last()
				pos = len(cur) - 1
				if ok != (pos >= 0) {
					t.Fatalf("step %d Last: ok=%v want %v", step, ok, pos >= 0)
				}
				checkState(step, "Last")
			case 2, 3: // SeekGE (weighted 2x for correlated seeks)
				probe := makeProbe(step)
				ok := c.SeekGE(probe)
				idx := sort.Search(len(cur), func(i int) bool { return bytes.Compare([]byte(cur[i]), probe) >= 0 })
				if idx < len(cur) {
					pos = idx
				} else {
					pos = -1
				}
				if ok != (pos >= 0) {
					t.Fatalf("step %d SeekGE(%q): ok=%v want %v", step, probe, ok, pos >= 0)
				}
				checkState(step, fmt.Sprintf("SeekGE(%x)", probe))
			case 4, 5: // SeekLT (weighted 2x for correlated seeks)
				probe := makeProbe(step)
				ok := c.SeekLT(probe)
				idx := sort.Search(len(cur), func(i int) bool { return bytes.Compare([]byte(cur[i]), probe) >= 0 }) - 1
				pos = idx
				if ok != (pos >= 0) {
					t.Fatalf("step %d SeekLT(%q): ok=%v want %v", step, probe, ok, pos >= 0)
				}
				checkState(step, fmt.Sprintf("SeekLT(%x)", probe))
			case 6: // Next / Prev
				if rapid.Bool().Draw(t, fmt.Sprintf("dir_%d", step)) {
					ok := c.Next()
					if pos < 0 || pos+1 >= len(cur) {
						pos = -1
					} else {
						pos++
					}
					if ok != (pos >= 0) {
						t.Fatalf("step %d Next: ok=%v want %v", step, ok, pos >= 0)
					}
					checkState(step, "Next")
				} else {
					ok := c.Prev()
					if pos <= 0 {
						pos = -1
					} else {
						pos--
					}
					if ok != (pos >= 0) {
						t.Fatalf("step %d Prev: ok=%v want %v", step, ok, pos >= 0)
					}
					checkState(step, "Prev")
				}
			case 7: // NextLogical or SetSuffixBounds
				if sfxW > 0 && rapid.Bool().Draw(t, fmt.Sprintf("toggleSfx_%d", step)) {
					mode := rapid.IntRange(0, 3).Draw(t, fmt.Sprintf("sfxMode_%d", step))
					switch mode {
					case 0:
						c.SetSuffixBounds(nil, nil)
						sfxOn, hasSfxMin, hasSfxMax = false, false, false
					case 1:
						lo := uint64(rapid.IntRange(0, 9).Draw(t, fmt.Sprintf("slo_%d", step)))
						hi := uint64(rapid.IntRange(0, 9).Draw(t, fmt.Sprintf("shi_%d", step)))
						var lb, hb [8]byte
						binary.BigEndian.PutUint64(lb[:], lo)
						binary.BigEndian.PutUint64(hb[:], hi)
						c.SetSuffixBounds(lb[:], hb[:])
						sfxOn, hasSfxMin, hasSfxMax, sfxMin, sfxMax = true, true, true, lo, hi
					case 2:
						lo := uint64(rapid.IntRange(0, 9).Draw(t, fmt.Sprintf("slo2_%d", step)))
						var lb [8]byte
						binary.BigEndian.PutUint64(lb[:], lo)
						c.SetSuffixBounds(lb[:], nil)
						sfxOn, hasSfxMin, hasSfxMax, sfxMin = true, true, false, lo
					case 3:
						hi := uint64(rapid.IntRange(0, 9).Draw(t, fmt.Sprintf("shi2_%d", step)))
						var hb [8]byte
						binary.BigEndian.PutUint64(hb[:], hi)
						c.SetSuffixBounds(nil, hb[:])
						sfxOn, hasSfxMin, hasSfxMax, sfxMax = true, false, true, hi
					}
					pos = -1
					cur = activeKeys()
					checkState(step, "SetSuffixBounds")
				} else {
					ok := c.NextLogical()
					if pos < 0 {
						// stays invalid
					} else if sfxW == 0 || len(cur[pos]) < sfxW {
						if pos+1 >= len(cur) {
							pos = -1
						} else {
							pos++
						}
					} else {
						prevK := []byte(cur[pos])
						nextPos := -1
						for j := pos + 1; j < len(cur); j++ {
							if !node.SameLogicalKey(prevK, []byte(cur[j]), sfxW) {
								nextPos = j
								break
							}
						}
						pos = nextPos
					}
					if ok != (pos >= 0) {
						t.Fatalf("step %d NextLogical: ok=%v want %v", step, ok, pos >= 0)
					}
					checkState(step, "NextLogical")
				}
			}
		}
	})
}

func TestRoutingFenceRejectsNonNestedAncestorsAndOutOfRangeWindow(t *testing.T) {
	for _, lc := range allTreeLayouts() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 4}
			lf, br := lc.leaf, lc.branch

			// Build a 3-level tree (root sep "m/" -> mid0, mid1 -> l0..l3) with
			// optional corrupt mid0/mid1 separator or out-of-range l0 entry.
			buildFixture := func(mid0Sep, mid1Sep string, l0Keys []string) (*memPager, node.UnitID) {
				mp := newMemPager()
				mkLeaf := func(ks ...string) node.UnitID {
					id, b := mp.AllocRun(1)
					ents := make([]node.Entry, len(ks))
					for i, k := range ks {
						ents[i] = node.Entry{Key: []byte(k), Val: []byte("v:" + k)}
					}
					lf.Build(&cfg, b, ents)
					return id
				}
				l0 := mkLeaf(l0Keys...)
				l1 := mkLeaf("g/1", "h/1")
				l2 := mkLeaf("n/1", "p/1")
				l3 := mkLeaf("u/1", "w/1")

				mid0ID, mid0B := mp.AllocRun(1)
				br.Build(&cfg, mid0B, []node.Sep{{Key: []byte(mid0Sep), Ptr: l1}}, l0)
				mid1ID, mid1B := mp.AllocRun(1)
				br.Build(&cfg, mid1B, []node.Sep{{Key: []byte(mid1Sep), Ptr: l3}}, l2)
				rootID, rootB := mp.AllocRun(1)
				br.Build(&cfg, rootB, []node.Sep{{Key: []byte("m/"), Ptr: mid1ID}}, mid0ID)
				mp.commitAll()
				return mp, rootID
			}

			// Positive control: nested separators ("f/" < "m/" < "t/") arm cleanly and serve exact answers.
			{
				mp, root := buildFixture("f/", "t/", []string{"b/1", "c/1"})
				rd := NewReader(cfg, lf, br, root, mp)
				if v, ok, err := rd.Get([]byte("b/1")); err != nil || !ok || string(v) != "v:b/1" {
					t.Fatalf("positive Get(b/1) = (%q, %v, %v)", v, ok, err)
				}
				if v, ok, err := rd.Get([]byte("p/1")); err != nil || !ok || string(v) != "v:p/1" {
					t.Fatalf("positive Get(p/1) = (%q, %v, %v)", v, ok, err)
				}
				c := rd.Cursor()
				if !c.SeekGE([]byte("b/1")) || !c.SeekLT([]byte("w/")) || string(c.Key()) != "u/1" {
					t.Fatalf("positive Cursor SeekGE->SeekLT = (%v, %q, %v), want u/1", c.Valid(), c.Key(), c.Err())
				}
			}

			// 1. Corrupt mid0 separator "x/" >= root separator "m/":
			//    - Tree.Get("b/1") then Tree.Get("p/1") must disarm hintFence and still find "p/1"!
			//    - Cursor.SeekGE("b/1") then Cursor.SeekLT("w/") must fail closed with ErrCorrupt!
			{
				mp, root := buildFixture("x/", "t/", []string{"b/1", "c/1"})
				rd := NewReader(cfg, lf, br, root, mp)
				if v, ok, err := rd.Get([]byte("b/1")); err != nil || !ok || string(v) != "v:b/1" {
					t.Fatalf("corrupt mid0 initial Get(b/1) = (%q, %v, %v)", v, ok, err)
				}
				for iter := 0; iter < 3; iter++ {
					v, ok, err := rd.Get([]byte("p/1"))
					if err != nil || !ok || string(v) != "v:p/1" {
						t.Fatalf("iter %d Get(p/1) after corrupt mid0 hint = (%q, %v, %v), want v:p/1", iter, v, ok, err)
					}
				}
				c := rd.Cursor()
				if !c.SeekGE([]byte("b/1")) {
					t.Fatalf("corrupt mid0 initial SeekGE(b/1): %v", c.Err())
				}
				if c.SeekLT([]byte("w/")) || !errors.Is(c.Err(), ErrCorrupt) {
					t.Fatalf("corrupt mid0 SeekLT(w/) = (valid=%v, key=%q, err=%v), want ErrCorrupt", c.Valid(), c.Key(), c.Err())
				}
			}

			// 2. Corrupt mid1 separator "c/" < root separator "m/":
			//    - Tree.Get("u/1") then Tree.Get("g/1") must disarm hintFence and still find "g/1"!
			//    - Cursor.SeekGE("u/1") then Cursor.SeekGE("f/") must fail closed with ErrCorrupt!
			{
				mp, root := buildFixture("f/", "c/", []string{"b/1", "c/1"})
				rd := NewReader(cfg, lf, br, root, mp)
				if v, ok, err := rd.Get([]byte("u/1")); err != nil || !ok || string(v) != "v:u/1" {
					t.Fatalf("corrupt mid1 initial Get(u/1) = (%q, %v, %v)", v, ok, err)
				}
				for iter := 0; iter < 3; iter++ {
					v, ok, err := rd.Get([]byte("g/1"))
					if err != nil || !ok || string(v) != "v:g/1" {
						t.Fatalf("iter %d Get(g/1) after corrupt mid1 hint = (%q, %v, %v), want v:g/1", iter, v, ok, err)
					}
				}
				c := rd.Cursor()
				if !c.SeekGE([]byte("u/1")) {
					t.Fatalf("corrupt mid1 initial SeekGE(u/1): %v", c.Err())
				}
				if c.SeekGE([]byte("f/")) || !errors.Is(c.Err(), ErrCorrupt) {
					t.Fatalf("corrupt mid1 SeekGE(f/) = (valid=%v, key=%q, err=%v), want ErrCorrupt", c.Valid(), c.Key(), c.Err())
				}
				// Also reach mid1's childIdx == 0 (Ptr0 -> l2) via sibling Next() when mid1Sep == "m/" == rootSep,
				// exercising childIdx < nsep's s.Key <= lo ancestor containment guard without fallback:
				mpEq, rootEq := buildFixture("f/", "m/", []string{"b/1", "c/1"})
				cEq := NewReader(cfg, lf, br, rootEq, mpEq).Cursor()
				if !cEq.SeekGE([]byte("h/1")) || !cEq.Next() || string(cEq.Key()) != "n/1" {
					t.Fatalf("step into mid1 Ptr0 = (%v, %q, %v), want n/1", cEq.Valid(), cEq.Key(), cEq.Err())
				}
				if cEq.SeekGE([]byte("g/1")) || !errors.Is(cEq.Err(), ErrCorrupt) {
					t.Fatalf("equal mid1Sep==rootSep SeekGE(g/1) = (valid=%v, key=%q, err=%v), want ErrCorrupt", cEq.Valid(), cEq.Key(), cEq.Err())
				}
			}

			// 3. Tier-1 out-of-range leaf entry (l0 under (-inf, "f/") carries ["b/1", "z/1"]):
			//    First() then SeekGE("p/1") (or SeekLT("u/1")) must fail closed with ErrCorrupt!
			{
				mp, root := buildFixture("f/", "t/", []string{"b/1", "z/1"})
				rd := NewReader(cfg, lf, br, root, mp)
				c1 := rd.Cursor()
				if !c1.First() {
					t.Fatalf("First: %v", c1.Err())
				}
				if c1.SeekGE([]byte("p/1")) || !errors.Is(c1.Err(), ErrCorrupt) {
					t.Fatalf("Tier-1 out-of-range leaf SeekGE(p/1) = (valid=%v, key=%q, err=%v), want ErrCorrupt", c1.Valid(), c1.Key(), c1.Err())
				}
				c2 := rd.Cursor()
				if !c2.First() {
					t.Fatalf("First #2: %v", c2.Err())
				}
				if c2.SeekLT([]byte("u/1")) || !errors.Is(c2.Err(), ErrCorrupt) {
					t.Fatalf("Tier-1 out-of-range leaf SeekLT(u/1) = (valid=%v, key=%q, err=%v), want ErrCorrupt", c2.Valid(), c2.Key(), c2.Err())
				}
			}

			// 4. Corrupt 0-length branch separator "" on mid0:
			//    Tree.Get disarms hintFence cleanly; Cursor fails closed with ErrCorrupt!
			{
				mp, root := buildFixture("", "t/", []string{"b/1", "c/1"})
				rd := NewReader(cfg, lf, br, root, mp)
				if _, _, err := rd.Get([]byte("b/1")); err != nil {
					t.Fatalf("0-len sep initial Get: %v", err)
				}
				if v, ok, err := rd.Get([]byte("p/1")); err != nil || !ok || string(v) != "v:p/1" {
					t.Fatalf("0-len sep Get(p/1) = (%q, %v, %v), want v:p/1", v, ok, err)
				}
				c := rd.Cursor()
				if !c.First() {
					t.Fatalf("0-len sep First: %v", c.Err())
				}
				if c.SeekGE([]byte("g/1")) || !errors.Is(c.Err(), ErrCorrupt) {
					t.Fatalf("0-len sep Cursor SeekGE = (valid=%v, key=%q, err=%v), want ErrCorrupt", c.Valid(), c.Key(), c.Err())
				}
			}

			// 5. Corrupt binary-search pivot (inline and overflow sep[2] < sep[0] on 3-sep branch)
			//    and corrupt SepHeads on checksum-valid 0x04 BranchSegregated:
			{
				cfgCS := node.Config{PageSize: 4096, GroupTarget: 4, Checksums: true}
				mp := newMemPager()
				mkLeaf := func(ks ...string) node.UnitID {
					id, b := mp.AllocFrames(1, 1)
					ents := make([]node.Entry, len(ks))
					for i, k := range ks {
						ents[i] = node.Entry{Key: []byte(k), Val: []byte("v:" + k)}
					}
					lf.Build(&cfgCS, b, ents)
					return id
				}
				c0 := mkLeaf("a/1", "e/1")
				c1 := mkLeaf("f/1")
				c2 := mkLeaf("g/1")
				c3 := mkLeaf("z/1")

				// Overflow root pivot at sep[1] (m = (0+2)>>1 = 1) with resident prefix
				// "aa..." < hi = sep[0] = "f/" when First() landed on child 0 via Ptr0.
				// Placing "e/1" in c0 ensures Tier-1 SeekGE("d/1") would stay inside c0
				// ("e/1" >= "d/1") with zero fallback if OvfSepMustBeGreater missed it:
				inlineT := cfgCS.InlineThreshold()
				ovfTailID, ovfHeadB, ovfBodyB := mp.AllocExtent(8)
				clear(ovfHeadB)
				ovfHeadB[0] = node.PageOverflowHead
				binary.LittleEndian.PutUint64(ovfHeadB[node.ExtentLenOff:], 8)
				copy(ovfBodyB[:8], []byte("tail1234"))
				ke := node.KeyExtentRef{Page: ovfTailID, Len: uint32(inlineT + 8)}

				rootID, rootB := mp.AllocFrames(1, 1)
				br.Build(&cfgCS, rootB, []node.Sep{
					{Key: []byte("f/"), Ptr: c1},
					{Key: bytes.Repeat([]byte("a"), inlineT), KeyExt: &ke, Ptr: c2},
					{Key: []byte("z/"), Ptr: c3},
				}, c0)
				mp.commitAll()

				rd := NewReader(cfgCS, lf, br, rootID, mp)
				cur := rd.Cursor()
				if !cur.First() {
					t.Fatalf("ovf-pivot First: %v", cur.Err())
				}
				if cur.SeekGE([]byte("d/1")) || !errors.Is(cur.Err(), ErrCorrupt) {
					t.Fatalf("ovf-pivot SeekGE = (valid=%v, key=%q, err=%v), want ErrCorrupt", cur.Valid(), cur.Key(), cur.Err())
				}

				if br.Type() == node.PageBranchSegBase {
					mp2 := newMemPager()
					mkLeaf2 := func(ks ...string) node.UnitID {
						id, b := mp2.AllocFrames(1, 1)
						ents := make([]node.Entry, len(ks))
						for i, k := range ks {
							ents[i] = node.Entry{Key: []byte(k), Val: []byte("v:" + k)}
						}
						lf.Build(&cfgCS, b, ents)
						return id
					}
					l0 := mkLeaf2("a/1")
					l1 := mkLeaf2("c/1")
					l2 := mkLeaf2("e/1")
					l3 := mkLeaf2("z/1")
					rID, rB := mp2.AllocFrames(1, 1)
					br.Build(&cfgCS, rB, []node.Sep{
						{Key: []byte("b/"), Ptr: l1},
						{Key: []byte("f/"), Ptr: l2},
						{Key: []byte("y/"), Ptr: l3},
					}, l0)
					// Corrupt SepHeads[1] ("f/\x00\x00" -> "d/\x00\x00") on a Checksums:true config!
					// Get("c/1") routes via SepHeads ("b/" < "c/1" < "d/") to child 1 (l1),
					// while SepAt reports ["b/", "f/"), which would falsely claim "e/1" (actually routed to l2!) is absent!
					binary.LittleEndian.PutUint32(rB[20+4:], binary.BigEndian.Uint32([]byte{'d', '/', 0, 0}))
					mp2.commitAll()

					rd2 := NewReader(cfgCS, lf, br, rID, mp2)
					if v, ok, err := rd2.Get([]byte("c/1")); err != nil || !ok || string(v) != "v:c/1" {
						t.Fatalf("corrupt SepHeads Get(c/1) = (%q, %v, %v)", v, ok, err)
					}
					if v, ok, err := rd2.Get([]byte("e/1")); err != nil || !ok || string(v) != "v:e/1" {
						t.Fatalf("corrupt SepHeads Get(e/1) = (%q, %v, %v), want v:e/1 (disarmed hint)", v, ok, err)
					}
					cur2 := rd2.Cursor()
					if !cur2.SeekGE([]byte("c/1")) {
						t.Fatalf("corrupt SepHeads SeekGE(c/1): %v", cur2.Err())
					}
					if cur2.SeekGE([]byte("e/1")) || !errors.Is(cur2.Err(), ErrCorrupt) {
						t.Fatalf("corrupt SepHeads Cursor SeekGE(e/1) = (valid=%v, key=%q, err=%v), want ErrCorrupt", cur2.Valid(), cur2.Key(), cur2.Err())
					}
					// Also test SepHeads[1] > hiP ("f/" -> "h/") with "e/2" present in l1 so
					// SeekGE("d/1") stays in l1 ("e/2" >= "d/1") unless getHead4At(heads, childIdx) != hiP fires:
					l1Hi := mkLeaf2("c/1", "e/2")
					rHiID, rHiB := mp2.AllocFrames(1, 1)
					br.Build(&cfgCS, rHiB, []node.Sep{
						{Key: []byte("b/"), Ptr: l1Hi},
						{Key: []byte("f/"), Ptr: l2},
						{Key: []byte("y/"), Ptr: l3},
					}, l0)
					binary.LittleEndian.PutUint32(rHiB[20+4:], binary.BigEndian.Uint32([]byte{'h', '/', 0, 0}))
					mp2.commitAll()
					cur3 := NewReader(cfgCS, lf, br, rHiID, mp2).Cursor()
					if !cur3.SeekGE([]byte("c/1")) {
						t.Fatalf("corrupt SepHeads>hiP SeekGE(c/1): %v", cur3.Err())
					}
					if cur3.SeekGE([]byte("d/1")) || !errors.Is(cur3.Err(), ErrCorrupt) {
						t.Fatalf("corrupt SepHeads>hiP Cursor SeekGE(d/1) = (valid=%v, key=%q, err=%v), want ErrCorrupt", cur3.Valid(), cur3.Key(), cur3.Err())
					}
				}
			}
		})
	}
}
