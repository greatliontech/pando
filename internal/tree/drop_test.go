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
		n := 1 + extFollowers(tr.cfg.PageSize, contentLen)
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
				m := newMemPager(cfg.PageSize)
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
	m := newMemPager(cfg.PageSize)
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
	m := newMemPager(cfg.PageSize)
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
