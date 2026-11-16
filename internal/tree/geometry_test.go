package tree

import (
	"fmt"
	"math/rand/v2"
	"sort"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// auditConservation walks the tree's full reachable set (node frames,
// sidecar frames, extent runs) and requires every unit the pager ever
// served to be exactly one of reachable or retired-once: a node
// retiring only its head unit leaves tail units neither (a leak), a
// double retire shows as retired-twice, and a retired-but-reachable
// unit is a premature free.
func auditConservation(t *testing.T, tr *Tree, m *memPager) {
	t.Helper()
	reach := map[node.UnitID]bool{}
	err := tr.Reach(
		func(id node.UnitID, units int) {
			for i := 0; i < units; i++ {
				reach[id+node.UnitID(i)] = true
			}
		},
		func(head node.UnitID, units int) {
			for i := 0; i < units; i++ { // ExtentRunUnits counts the head
				reach[head+node.UnitID(i)] = true
			}
		})
	if err != nil {
		t.Fatalf("Reach: %v", err)
	}
	for id := node.UnitID(1); id < m.next; id++ {
		switch {
		case reach[id] && m.retired[id] != 0:
			t.Fatalf("unit %d reachable but retired %d times", id, m.retired[id])
		case !reach[id] && m.retired[id] != 1:
			t.Fatalf("unit %d unreachable and retired %d times, want exactly 1", id, m.retired[id])
		}
	}
}

// getCheck verifies every oracle key through Get (values equal) plus a
// batch of absent probes — the read path that works identically for
// plain and buffered trees.
func getCheck(t *testing.T, tr *Tree, oracle map[string]string, rng *rand.Rand) {
	t.Helper()
	for k, want := range oracle {
		v, ok, err := tr.Get([]byte(k))
		if err != nil || !ok || string(v) != want {
			t.Fatalf("Get(%q) = %q,%v,%v want %q", k, v, ok, err, want)
		}
	}
	for i := 0; i < 50; i++ {
		probe := fmt.Sprintf("absent/%06d", rng.IntN(1_000_000))
		if _, exists := oracle[probe]; exists {
			continue
		}
		if _, ok, err := tr.Get([]byte(probe)); ok || err != nil {
			t.Fatalf("absent Get(%q) = %v,%v", probe, ok, err)
		}
	}
}

// geometryWorkload runs one seeded put/delete workload at the given
// node geometry and returns the final logical contents (sorted
// key=value lines), auditing unit conservation at the end. The seed is
// geometry-independent: the SAME operations run at every exponent.
func geometryWorkload(t *testing.T, lc layoutCase, spillDepth, pageSize int) []string {
	t.Helper()
	cfg := node.Config{PageSize: pageSize, GroupTarget: 8, Checksums: true, SpillDepth: spillDepth}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	m := newMemPager()
	rng := rand.New(rand.NewPCG(0xC0FFEE, 7))
	oracle := map[string]string{}
	root := node.UnitID(0)
	seq := 0
	var counters UnitCounters
	for batch := 0; batch < 4; batch++ {
		tr := NewWriter(cfg, lc.leaf, lc.branch, root, m, &counters)
		for i := 0; i < 400; i++ {
			seq++
			if rng.IntN(100) < 25 && len(oracle) > 0 {
				var ks []string
				for k := range oracle {
					ks = append(ks, k)
				}
				sort.Strings(ks)
				k := ks[rng.IntN(len(ks))]
				if ok, err := tr.Delete([]byte(k)); err != nil || !ok {
					t.Fatalf("Delete(%q): ok=%v err=%v", k, ok, err)
				}
				delete(oracle, k)
				continue
			}
			// Mixed inline and overflow shapes; the value length sweep
			// crosses every unit boundary so multi-unit extent runs
			// coexist with multi-unit node frames. The distribution is
			// geometry-INDEPENDENT (fixed bounds, fixed seed): every
			// arm runs the identical operation sequence, so contents
			// compare across units and exponents.
			k := fmt.Sprintf("key/%06d", rng.IntN(4000))
			v := fmt.Sprintf("val-%09d", seq)
			if rng.IntN(10) == 0 {
				pad := make([]byte, 1500+rng.IntN(8192))
				for j := range pad {
					pad[j] = byte(j)
				}
				v = string(pad)
			}
			if err := tr.Put([]byte(k), []byte(v)); err != nil {
				t.Fatalf("Put(%q): %v", k, err)
			}
			oracle[k] = v
		}
		getCheck(t, tr, oracle, rng)
		root = tr.Root()
		m.commitAll()
	}

	// Exact attribution at this geometry: no rollbacks ran, so the
	// alloc-time counters equal the pager frontier — a node charging
	// fewer units than its frame run breaks the identity.
	if got, want := counters.Snapshot().Total(), uint64(m.next-1); got != want {
		t.Fatalf("attributed %d units, pager served %d", got, want)
	}
	tr := NewReader(cfg, lc.leaf, lc.branch, root, m)
	auditConservation(t, tr, m)
	want := make([]string, 0, len(oracle))
	for k, v := range oracle {
		want = append(want, k+"="+v)
	}
	sort.Strings(want)
	getCheck(t, tr, oracle, rng)
	if _, buffered := lc.branch.(BufferedBranch); buffered {
		// walk is not buffer-aware; getCheck (every key + absent
		// probes) is the content oracle, and the buffered arm's job
		// here is the sidecar lifecycle at the multi-unit geometry.
		return want
	}
	// The tree's own contents via the structural walk: proves the tree
	// holds EXACTLY the oracle (containment both ways plus order), so
	// the cross-exponent comparison compares real tree state, not the
	// geometry-independent oracle against itself.
	var got []string
	walk(t, tr, func(k, v []byte) { got = append(got, string(k)+"="+string(v)) })
	if len(got) != len(want) {
		t.Fatalf("walk surfaced %d entries, oracle holds %d", len(got), len(want))
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("walk entry %d = %q, oracle has %q", i, got[i], want[i])
		}
	}
	return got
}

// TestGeometryEquivalence pins per-tree node geometry's core contract
// (REQ-format-node-geometry): the SAME workload at exponents 0, 1, and
// 2 over one unit size yields identical logical contents, every node
// access covering its whole declared frame, and unit conservation
// holding at every geometry — frames retire as full runs. The buffered
// case runs with a sidecar chain, so spill, drain, and chain retirement
// all execute at the multi-unit geometry.
func TestGeometryEquivalence(t *testing.T) {
	cases := layoutCases()
	cases = append(cases, layoutCase{"ivl-buffered", node.LeafInterleaved{}, node.BranchBuffered{}})
	for _, lc := range cases {
		spill := 0
		if _, ok := lc.branch.(BufferedBranch); ok {
			spill = 2
		}
		t.Run(lc.name, func(t *testing.T) {
			base := geometryWorkload(t, lc, spill, 4096)
			for _, page := range []int{8192, 16384, 32768, 65536} {
				got := geometryWorkload(t, lc, spill, page)
				if len(got) != len(base) {
					t.Fatalf("page %d: %d entries, base has %d", page, len(got), len(base))
				}
				for i := range got {
					if got[i] != base[i] {
						t.Fatalf("page %d entry %d = %q, base has %q", page, i, got[i], base[i])
					}
				}
			}
		})
	}
}

// TestGeometryBulkLoad pins the loader at a multi-unit geometry: frames
// stride runUnits apart inside the load run, the loaded tree reads back
// complete, and conservation holds — the load run's unused tail retires
// whole frames.
func TestGeometryBulkLoad(t *testing.T) {
	for _, lc := range layoutCases() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 8192, GroupTarget: 8, Checksums: true}
			m := newMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
			const n = 5000
			i := 0
			err := tr.Load(func() (k, v []byte, ok bool, err error) {
				if i == n {
					return nil, nil, false, nil
				}
				k = []byte(fmt.Sprintf("key/%08d", i))
				v = []byte(fmt.Sprintf("val/%08d", i))
				i++
				return k, v, true, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			root := tr.Root()
			m.commitAll()
			rd := NewReader(cfg, lc.leaf, lc.branch, root, m)
			count := 0
			walk(t, rd, func(k, v []byte) {
				want := fmt.Sprintf("key/%08d=val/%08d", count, count)
				if string(k)+"="+string(v) != want {
					t.Fatalf("entry %d = %q=%q, want %q", count, k, v, want)
				}
				count++
			})
			if count != n {
				t.Fatalf("loaded tree holds %d entries, want %d", count, n)
			}
			auditConservation(t, rd, m)
		})
	}
}

// geometryRelocShape builds a small extent-free tree at the given
// geometry for the relocation arms: every relocatable item is a node
// or sidecar frame, so the moved counter's unit denomination has an
// exact parity oracle (extent runs would blur it with arbitrary unit
// counts).
func geometryRelocShape(t *testing.T, lc layoutCase, spill int) (*Tree, *memPager, node.Config) {
	t.Helper()
	cfg := node.Config{PageSize: 8192, GroupTarget: 16, SpillDepth: spill}
	m := newMemPager()
	tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
	rng := rand.New(rand.NewPCG(0xE1A7, 3))
	for i := 0; i < 900; i++ {
		k := fmt.Sprintf("k/%08x", rng.Uint32())
		if err := tr.Put([]byte(k), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	m.commitAll()
	return NewWriter(cfg, lc.leaf, lc.branch, tr.Root(), m, nil), m, cfg
}

// TestGeometryRelocation pins the relocation walk's unit denomination
// at a multi-unit geometry (REQ-maint-compact: a relocated node
// charges its WHOLE unit run): with every item a two-unit frame, the
// moved counter is exactly a multiple of the run length, a one-unit
// budget still relocates one oversized frame whole (the escalation
// twin), and the step's one escalation slot survives a space-refused
// admission for a later walk's placeable item.
func TestGeometryRelocation(t *testing.T) {
	cases := append(layoutCases(), layoutCase{"ivl-buffered", node.LeafInterleaved{}, node.BranchBuffered{}})
	for _, lc := range cases {
		spill := 0
		if _, ok := lc.branch.(BufferedBranch); ok {
			spill = 3
		}
		t.Run(lc.name, func(t *testing.T) {
			// Whole-range relocation under a generous budget: every
			// charge is a whole frame.
			tr, _, _ := geometryRelocShape(t, lc, spill)
			allow := func(n, reserveFrames, frameUnits int) bool { return true }
			moved, done, err := tr.Relocate(0, 1<<30, allow)
			if err != nil {
				t.Fatal(err)
			}
			if !done || moved == 0 {
				t.Fatalf("whole-range relocation: moved=%d done=%v", moved, done)
			}
			if moved%tr.runUnits != 0 {
				t.Fatalf("moved %d units is not whole frames (runUnits %d): a node charged less than its run", moved, tr.runUnits)
			}

			// The oversized-item escalation: a budget below one frame
			// still admits exactly one frame whole (REQ-maint-compact:
			// the budget alone never refuses an item larger than the
			// whole budget), then stops.
			tr2, _, _ := geometryRelocShape(t, lc, spill)
			moved, done, err = tr2.Relocate(0, 1, allow)
			if err != nil {
				t.Fatal(err)
			}
			if done || moved != tr2.runUnits {
				t.Fatalf("oversized escalation: moved=%d done=%v, want one whole frame (%d units)", moved, done, tr2.runUnits)
			}
		})
	}
}

// TestGeometryRelocationSlotSurvivesSpaceRefusal pins the escalation
// slot's burn point: a space-refused oversized admission must leave
// the step's one slot for a later walk's placeable item — burning at
// admission would refuse the later item by the budget alone, which
// REQ-maint-compact forbids.
func TestGeometryRelocationSlotSurvivesSpaceRefusal(t *testing.T) {
	lc := layoutCases()[0]
	trA, _, _ := geometryRelocShape(t, lc, 0)
	trB, _, _ := geometryRelocShape(t, lc, 0)
	esc := &RelocEscalation{CanPlace: func(n, reserveFrames, frameUnits int) bool { return false }}
	deny := func(n, reserveFrames, frameUnits int) bool { return false }
	allow := func(n, reserveFrames, frameUnits int) bool { return true }
	movedA, _, err := trA.RelocateRange(0, ^node.UnitID(0), 1, deny, esc)
	if err != nil {
		t.Fatal(err)
	}
	if movedA != 0 {
		t.Fatalf("space-denied walk moved %d", movedA)
	}
	movedB, _, err := trB.RelocateRange(0, ^node.UnitID(0), 1, allow, esc)
	if err != nil {
		t.Fatal(err)
	}
	if movedB != trB.runUnits {
		t.Fatalf("later walk moved %d, want %d: the space-refused admission burned the step's slot", movedB, trB.runUnits)
	}
}

// TestGeometryRelocationSlotSurvivesInBudgetMoves pins the burn
// guard's other half: ORDINARY in-budget moves never touch the step's
// slot — only the admitted oversized item burns it. relocateAll's
// shape: tree A relocates normally under a comfortable budget, tree B
// under the shrunken remainder escalates; B's whole frame must still
// move, which it cannot if A's moves burned the shared slot.
func TestGeometryRelocationSlotSurvivesInBudgetMoves(t *testing.T) {
	lc := layoutCases()[0]
	trA, _, _ := geometryRelocShape(t, lc, 0)
	trB, _, _ := geometryRelocShape(t, lc, 0)
	esc := &RelocEscalation{CanPlace: func(n, reserveFrames, frameUnits int) bool { return true }}
	allow := func(n, reserveFrames, frameUnits int) bool { return true }
	movedA, _, err := trA.RelocateRange(0, ^node.UnitID(0), 4, allow, esc)
	if err != nil {
		t.Fatal(err)
	}
	if movedA == 0 || movedA%trA.runUnits != 0 {
		t.Fatalf("in-budget walk moved %d, want a positive whole-frame count", movedA)
	}
	movedB, _, err := trB.RelocateRange(0, ^node.UnitID(0), 1, allow, esc)
	if err != nil {
		t.Fatal(err)
	}
	if movedB != trB.runUnits {
		t.Fatalf("escalating walk moved %d, want %d: an ordinary in-budget move burned the step's slot", movedB, trB.runUnits)
	}
}

// TestReserveUnits pins the ancestor-reserve tuple at the callback
// boundary: each not-yet-writable ancestor's unwind shadow demands a
// whole runUnits-sized contiguous frame slot (reserveFrames, frameUnits).
func TestReserveUnits(t *testing.T) {
	lc := layoutCases()[0]
	tr, _, _ := geometryRelocShape(t, lc, 0)
	sawChild := false
	_, _, err := tr.Relocate(0, 1<<30, func(n, reserveFrames, frameUnits int) bool {
		if frameUnits != tr.runUnits {
			t.Fatalf("frameUnits = %d, want %d", frameUnits, tr.runUnits)
		}
		if reserveFrames > 0 {
			sawChild = true
		}
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	// Root was shadowed at depth 0 (writable=true), so deny root overlap to
	// observe depth>=1 under an unshadowed root!
	tr2, _, _ := geometryRelocShape(t, lc, 0)
	var childID node.UnitID
	_ = tr2.Reach(func(id node.UnitID, _ int) {
		if id != tr2.Root() && childID == 0 {
			childID = id
		}
	}, func(node.UnitID, int) {})
	_, _, err = tr2.RelocateRange(childID, childID+node.UnitID(tr2.runUnits), 1<<30, func(n, reserveFrames, frameUnits int) bool {
		if frameUnits != tr2.runUnits {
			t.Fatalf("frameUnits = %d, want %d", frameUnits, tr2.runUnits)
		}
		if reserveFrames >= 1 {
			sawChild = true
		}
		return true
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !sawChild {
		t.Fatal("expected reserveFrames >= 1 under unshadowed multi-unit root")
	}
}

// TestGeometryRelocationStraddlingFrame pins whole-run window
// membership: a frame whose head sits one unit BELOW the window still
// has live tail units inside it, and any overlap relocates the whole
// frame — head-only membership would skip it and a defrag window
// straddled at its low edge could never verify reclaimable.
func TestGeometryRelocationStraddlingFrame(t *testing.T) {
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 8192, GroupTarget: 16}
	m := newMemPager()
	tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
	if err := tr.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	m.commitAll()
	tr = NewWriter(cfg, lc.leaf, lc.branch, tr.Root(), m, nil)
	head := tr.Root() // single-leaf tree: the root frame [head, head+2)
	moved, done, err := tr.RelocateRange(head+1, ^node.UnitID(0), 64, func(n, reserveFrames, frameUnits int) bool { return true }, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !done || moved != tr.runUnits {
		t.Fatalf("straddling frame: moved=%d done=%v, want the whole frame (%d units) relocated", moved, done, tr.runUnits)
	}
}

// TestGeometryRelocationStraddlingSidecar is the straddling-frame pin
// for the sidecar-chain arm: a chain page whose head sits one unit
// below the window still relocates whole — the chain walk's membership
// probe is whole-run, exactly the node-frame rule.
func TestGeometryRelocationStraddlingSidecar(t *testing.T) {
	cfg := node.Config{PageSize: 8192, GroupTarget: 16, SpillDepth: 2}
	m := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
	rng := rand.New(rand.NewPCG(0x51DE, 9))
	for i := 0; i < 4000; i++ {
		k := fmt.Sprintf("s/%016x", rng.Uint64())
		if err := tr.Put([]byte(k), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	m.commitAll()
	tr = NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, tr.Root(), m, nil)
	// Find one sidecar frame via the structural walk and the type byte.
	var side node.UnitID
	if err := tr.Reach(func(id node.UnitID, units int) {
		if side == 0 {
			if b := tr.r.Run(id, units); b != nil && node.TypeOf(b) == node.PageBufferSidecar {
				side = id
			}
		}
	}, func(node.UnitID, int) {}); err != nil {
		t.Fatal(err)
	}
	if side == 0 {
		t.Fatal("fixture armed no sidecar; the chain membership path is unexercised")
	}
	// A one-unit window inside the sidecar frame's tail: only the
	// straddling chain page overlaps it.
	moved, _, err := tr.RelocateRange(side+1, side+node.UnitID(tr.runUnits), 64, func(n, reserveFrames, frameUnits int) bool { return true }, nil)
	if err != nil {
		t.Fatal(err)
	}
	if moved < tr.runUnits {
		t.Fatalf("straddling sidecar: moved=%d, want at least the chain frame (%d units)", moved, tr.runUnits)
	}
}
