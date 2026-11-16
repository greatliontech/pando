package tree

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// reachable collects every page id the tree references: interior and
// leaf pages plus whole extent runs (key and value), the exact set
// Drop must retire.
func reachable(t *testing.T, tr *Tree) map[node.UnitID]int {
	t.Helper()
	got, _ := auditWalk(t, tr)
	return got
}

// sepExtentCount counts extent-backed separator keys — the fixture
// vacuity check for the branch remap path.
func sepExtentCount(t *testing.T, tr *Tree) int {
	t.Helper()
	_, seps := auditWalk(t, tr)
	return seps
}

// auditWalk is the canonical audit-side enumeration: TypeOf-dispatch
// over raw pages, deliberately independent of the production visit —
// a shared enumerator would let a production gap hide in its own
// oracle. Returns per-page visit counts and the extent-backed
// separator tally.
func auditWalk(t *testing.T, tr *Tree) (map[node.UnitID]int, int) {
	t.Helper()
	seps := 0
	got := map[node.UnitID]int{}
	var addExtent func(head node.UnitID, contentLen uint64)
	addExtent = func(head node.UnitID, contentLen uint64) {
		n := node.ExtentRunUnits(contentLen)
		for i := 0; i < n; i++ {
			got[head+node.UnitID(i)]++
		}
	}
	var rec func(id node.UnitID, depth int)
	rec = func(id node.UnitID, depth int) {
		if depth > maxDepth {
			t.Fatal("depth")
		}
		got[id]++
		b := tr.r.Run(id, tr.runUnits)
		if b == nil {
			t.Fatalf("unreadable page %d", id)
		}
		var kb []byte
		switch node.TypeOf(b) {
		case tr.leaf.Type():
			decodeAll(tr.leaf, &tr.cfg, b, &kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
				if ke != nil {
					addExtent(ke.Page, uint64(ke.Len)-uint64(tr.inlineT))
				}
				if ve != nil {
					addExtent(ve.Page, ve.Len)
				}
			})
		case tr.branch.Type():
			if tr.bb != nil {
				if sid, has := sidecar(tr.bb, &tr.cfg, b); has {
					// The whole chain is reachable. The next link is
					// read RAW (8 bytes past the 12-byte header) —
					// this walk stays independent of the production
					// accessors on purpose.
					for hops := 0; sid != 0; hops++ {
						if hops > maxDepth {
							t.Fatal("sidecar chain depth")
						}
						got[sid]++
						sb := tr.r.Run(sid, tr.runUnits)
						if sb == nil {
							t.Fatalf("chain page %d unreadable", sid)
						}
						sid = node.UnitID(binary.LittleEndian.Uint64(sb[12:20]))
					}
				}
			}
			kids := []node.UnitID{tr.branch.Ptr0(&tr.cfg, b)}
			decodeSeps(tr.branch, &tr.cfg, b, &kb, func(s node.Sep) {
				if s.KeyExt != nil {
					seps++
					addExtent(s.KeyExt.Page, uint64(s.KeyExt.Len)-uint64(tr.inlineT))
				}
				kids = append(kids, s.Ptr)
			})
			for _, kid := range kids {
				rec(kid, depth+1)
			}
		default:
			t.Fatalf("foreign type %#x", node.TypeOf(b))
		}
	}
	if tr.root != 0 {
		rec(tr.root, 0)
	}
	return got, seps
}

// TestDropConservation: Drop retires exactly the reachable set — every
// interior page, leaf, key extent, and value extent exactly once,
// nothing else — across layouts and the overflow shape.
func TestDropConservation(t *testing.T) {
	for _, lc := range layoutCases() {
		for _, sh := range shapes() {
			t.Run(lc.name+"/"+sh.name, func(t *testing.T) {
				rng := rand.New(rand.NewPCG(0xD09, 7))
				cfg := sh.cfg()
				m := newMemPager()
				tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
				for i := 0; i < 900; i++ {
					if err := tr.Put(sh.key(rng, i), sh.val(rng, i)); err != nil {
						t.Fatal(err)
					}
				}
				m.commitAll()
				// Fresh writer over the committed root: the pre-drop
				// retire set is empty, so afterwards retired == reachable.
				tr2 := NewWriter(cfg, lc.leaf, lc.branch, tr.Root(), m, nil)
				want := reachable(t, tr2)
				before := map[node.UnitID]int{}
				for id, n := range m.retired {
					before[id] = n
				}
				if err := tr2.Drop(); err != nil {
					t.Fatal(err)
				}
				if tr2.Root() != 0 || !tr2.Dirty() {
					t.Fatalf("drop left root=%d dirty=%v", tr2.Root(), tr2.Dirty())
				}
				for id := range want {
					if got := m.retired[id] - before[id]; got != 1 {
						t.Errorf("reachable page %d retired %d times, want 1", id, got)
					}
				}
				for id, n := range m.retired {
					if n-before[id] > 0 && want[id] == 0 {
						t.Errorf("drop retired unreachable page %d", id)
					}
				}
			})
		}
	}
}

// TestDropEmptyAndReadOnly: dropping an empty tree is a no-op; a
// read-only tree refuses.
func TestDropEmptyAndReadOnly(t *testing.T) {
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	m := newMemPager()
	tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
	if err := tr.Drop(); err != nil {
		t.Fatal(err)
	}
	if tr.Dirty() {
		t.Fatal("empty drop marked dirty")
	}
	if err := tr.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	m.commitAll()
	rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
	if err := rd.Drop(); err == nil {
		t.Fatal("read-only drop must refuse")
	}
	_ = fmt.Sprint()
}

// TestDropConservationSidecar: dropping a buffered tree whose pages
// carry sidecar-extended buffers retires the sidecar pages too —
// exactly once, alongside the branches that link them, at every
// chain depth (a drop that retires only chain heads leaks tails).
func TestDropConservationSidecar(t *testing.T) {
	for _, depth := range []int{1, 4} {
		t.Run(fmt.Sprintf("depth=%d", depth), func(t *testing.T) {
			dropConservationSidecar(t, depth)
		})
	}
}

func dropConservationSidecar(t *testing.T, depth int) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: depth}
	m := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
	rng := rand.New(rand.NewPCG(0x51DE, 3))
	for i := 0; i < 9000; i++ {
		k := []byte(fmt.Sprintf("post/%016x", rng.Uint64()))
		if err := tr.Put(k, []byte("sidecar-drop-value")); err != nil {
			t.Fatal(err)
		}
	}
	m.commitAll()
	tr2 := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, tr.Root(), m, nil)
	want := reachable(t, tr2)
	sidecars := 0
	for id := range want {
		if b := m.Unit(id); b != nil && node.TypeOf(b) == node.PageBufferSidecar {
			sidecars++
		}
	}
	if sidecars == 0 {
		t.Fatal("workload armed no sidecars; the fixture exercises nothing")
	}
	before := map[node.UnitID]int{}
	for id, n := range m.retired {
		before[id] = n
	}
	if err := tr2.Drop(); err != nil {
		t.Fatal(err)
	}
	for id := range want {
		if got := m.retired[id] - before[id]; got != 1 {
			t.Errorf("reachable page %d retired %d times, want 1", id, got)
		}
	}
	for id, n := range m.retired {
		if n-before[id] > 0 && want[id] == 0 {
			t.Errorf("drop retired unreachable page %d", id)
		}
	}
}

func TestUnitSetWordAndRegionBoundaries(t *testing.T) {
	var s unitSet
	if s.any(1, 0) || s.any(1, -3) {
		t.Fatal("non-positive run reported set")
	}
	s.set(1, 0)
	s.set(1, -3)
	if s.any(0, 128) {
		t.Fatal("non-positive set mutated bitmap")
	}

	// Single-bit and intra-word boundaries (bits 0, 1, 62, 63 and mid-word span).
	for _, bit := range []node.UnitID{0, 1, 62, 63, 64, 127} {
		var u unitSet
		u.set(bit, 1)
		if !u.any(bit, 1) {
			t.Fatalf("bit %d not set", bit)
		}
		if bit > 0 && u.any(0, int(bit)) {
			t.Fatalf("below bit %d unexpectedly set", bit)
		}
		if u.any(bit+1, 128) {
			t.Fatalf("above bit %d unexpectedly set", bit)
		}
	}

	// Multi-word span (w0+1 < w1) and cross-region span, plus untouched region skip.
	const reg = node.UnitID(unitRegionBits)
	s.set(60, 200) // crosses words 0, 1, 2, 3
	if !s.any(0, 61) || s.any(0, 60) {
		t.Fatal("low edge of multi-word span wrong")
	}
	if !s.any(259, 10) || s.any(260, 10) {
		t.Fatal("high edge of multi-word span wrong")
	}
	if !s.any(128, 64) {
		t.Fatal("interior full word of multi-word span not detected")
	}
	if s.any(reg, int(reg)+500) {
		t.Fatal("untouched regions reported set")
	}

	// Cross-region run spanning region 2 tail -> region 3 full -> region 4 head.
	start := 2*reg + reg - 5
	length := 5 + int(reg) + 7
	s.set(start, length)
	if s.any(start-1, 1) || !s.any(start, 1) {
		t.Fatal("cross-region start boundary wrong")
	}
	end := start + node.UnitID(length)
	if !s.any(end-1, 1) || s.any(end, 1) {
		t.Fatal("cross-region end boundary wrong")
	}
	if !s.any(3*reg+1000, 500) {
		t.Fatal("middle region of cross-region run missing")
	}

	// Touch > maxFreeUnitBlocks regions, then reset: recycled blocks must
	// be capped at maxFreeUnitBlocks and completely zeroed on reuse.
	for r := 0; r < maxFreeUnitBlocks+6; r++ {
		s.set(node.UnitID(r)*reg+13, 70)
	}
	s.reset()
	if len(s.blocks) != 0 || len(s.touched) != 0 || s.cached != nil || len(s.free) != maxFreeUnitBlocks {
		t.Fatalf("reset left blocks=%d touched=%d cached=%v free=%d", len(s.blocks), len(s.touched), s.cached != nil, len(s.free))
	}
	if s.any(0, (maxFreeUnitBlocks+6)*int(reg)) {
		t.Fatal("reset left set bits visible")
	}
	for r := 0; r < maxFreeUnitBlocks; r++ {
		base := node.UnitID(r) * reg
		s.set(base+3, 1)
		if s.any(base, 3) || !s.any(base+3, 1) || s.any(base+4, int(reg)-4) {
			t.Fatalf("recycled block for region %d retained stale bits", r)
		}
	}

	// Top 32 Ki-unit region of uint64 ([0xFFFF_FFFF_FFFF_8000, ^UnitID(0)]):
	// neither (r+1)*unitRegionBits nor first+n may wrap uint64 to 0.
	const topRegStart = ^node.UnitID(0) - reg + 1 // 0xFFFF_FFFF_FFFF_8000
	var top unitSet
	if top.any(topRegStart, 1) || top.any(^node.UnitID(0), 1) || top.any(^node.UnitID(0)-3, 10) {
		t.Fatal("untouched top uint64 region reported set")
	}
	top.set(topRegStart, 1)
	if !top.any(topRegStart, 1) || top.any(topRegStart+1, 16) || top.any(0, 64) {
		t.Fatal("top region start bit wrong")
	}
	top.set(^node.UnitID(0), 1)
	if !top.any(^node.UnitID(0), 1) || top.any(^node.UnitID(0)-1, 1) || top.any(0, 64) {
		t.Fatal("max uint64 bit wrong")
	}
	var top2 unitSet
	top2.set(^node.UnitID(0)-3, 10) // clamps at ^UnitID(0) without wrapping to 0
	if !top2.any(^node.UnitID(0), 1) || !top2.any(^node.UnitID(0)-3, 1) || top2.any(^node.UnitID(0)-4, 1) || top2.any(0, 64) {
		t.Fatal("clamped top-of-uint64 span wrong")
	}
}
