package tree

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// maintShape builds a committed tree with node pages, key extents,
// value extents, and (optionally) sidecar pages, returning the tree
// and its oracle.
func maintShape(t *testing.T, cfg node.Config, lc layoutCase, n int) (*Tree, *memPager, map[string]string) {
	t.Helper()
	m := newMemPager(cfg.PageSize)
	tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
	oracle := map[string]string{}
	rng := rand.New(rand.NewPCG(0xA1B7, 5))
	for i := 0; i < n; i++ {
		var k, v string
		switch i % 5 {
		case 0:
			k = fmt.Sprintf("plain/%06d", i)
			v = fmt.Sprintf("v%d", i)
		case 1: // value extent
			k = fmt.Sprintf("bigv/%06d", i)
			v = fmt.Sprintf("V%d/", i) + string(make([]byte, 900+rng.IntN(4000)))
		case 2: // key extent
			k = fmt.Sprintf("bigk/%06d/", i) + string(bytesOf(120, byte(i)))
			v = fmt.Sprintf("kv%d", i)
		case 3:
			k = fmt.Sprintf("mix/%08x", rng.Uint32())
			v = fmt.Sprintf("m%d", i)
		case 4:
			// A long SHARED prefix diverging late: suffix truncation
			// cannot shorten these separators below the prefix, so
			// branches carry extent-backed separator keys — the branch
			// remap path's only trigger.
			k = "deep/" + string(bytesOf(100, 0x5A)) + fmt.Sprintf("/%06d", i)
			v = fmt.Sprintf("d%d", i)
		}
		if err := tr.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
		oracle[k] = v
	}
	if cfg.Sidecar {
		// Scattered churn arms sidecars (clustered writes drain before
		// spilling); without it the sidecar relocation paths go
		// unexercised — the vacuity checks below demand them.
		for i := 0; i < 6000; i++ {
			k := fmt.Sprintf("post/%016x", rng.Uint64())
			v := fmt.Sprintf("p%d", i)
			if err := tr.Put([]byte(k), []byte(v)); err != nil {
				t.Fatal(err)
			}
			oracle[k] = v
		}
	}
	m.commitAll()
	return NewWriter(cfg, lc.leaf, lc.branch, tr.Root(), m, nil), m, oracle
}

// maintLayouts is layoutCases plus the buffered branch (with sidecar
// policy, so sidecar pages join the walks).
func maintLayouts() []layoutCase {
	return append(layoutCases(), layoutCase{"ivl-buffered", node.LeafInterleaved{}, node.BranchBuffered{}})
}

func bytesOf(n int, b byte) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = b
	}
	return out
}

// TestReachMatchesAudit: the production reachable walk visits exactly
// the audit walk's set — node pages, both extent classes, and sidecar
// pages — with correct run page counts.
func TestReachMatchesAudit(t *testing.T) {
	for _, lc := range maintLayouts() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
			if lc.name == "ivl-buffered" {
				cfg.Sidecar = true
			}
			tr, _, _ := maintShape(t, cfg, lc, 3000)
			want := reachable(t, tr)
			got := map[node.PageID]int{}
			if err := tr.Reach(
				func(id node.PageID) { got[id]++ },
				func(head node.PageID, pages int) {
					for i := 0; i < pages; i++ {
						got[head+node.PageID(i)]++
					}
				},
			); err != nil {
				t.Fatal(err)
			}
			for id, n := range want {
				if got[id] != n {
					t.Errorf("page %d: reach %d, audit %d", id, got[id], n)
				}
			}
			for id := range got {
				if want[id] == 0 {
					t.Errorf("reach visited %d, audit did not", id)
				}
			}
		})
	}
}

// TestRelocateContent: relocation above a boundary vacates exactly the
// above-bound reachable pages (retired once each), preserves every
// key and value, and leaves the tree structurally sound.
func TestRelocateContent(t *testing.T) {
	for _, lc := range maintLayouts() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
			if lc.name == "ivl-buffered" {
				cfg.Sidecar = true
			}
			tr, m, oracle := maintShape(t, cfg, lc, 3000)
			if sepExtentCount(t, tr) == 0 {
				t.Fatal("fixture: no extent-backed separators — the branch remap path is unexercised")
			}
			before := reachable(t, tr)
			var maxID node.PageID
			for id := range before {
				if id > maxID {
					maxID = id
				}
			}
			bound := maxID / 2
			var above int
			for id := range before {
				if id >= bound {
					above++
				}
			}
			if above == 0 {
				t.Fatal("fixture: nothing above the bound")
			}
			retiredBefore := map[node.PageID]int{}
			for id, n := range m.retired {
				retiredBefore[id] = n
			}
			moved, done, err := tr.Relocate(bound, 1<<30, func(int, int) bool { return true })
			if err != nil {
				t.Fatal(err)
			}
			if !done {
				t.Fatal("unbounded relocation did not finish")
			}
			if moved < above {
				t.Fatalf("moved %d, want >= %d (the above-bound reachable set)", moved, above)
			}
			// Every above-bound reachable page vacated exactly once.
			for id, n := range before {
				if id >= bound {
					if got := m.retired[id] - retiredBefore[id]; got != n {
						t.Errorf("above-bound page %d retired %d times, want %d", id, got, n)
					}
				}
			}
			// No reachable references above the bound remain, except
			// fresh allocations (the memPager cannot place low; the
			// placement bound is the real pager's, tested there).
			after := reachable(t, tr)
			for id := range after {
				if id >= bound && id < m.next && before[id] > 0 {
					t.Errorf("old above-bound page %d still reachable", id)
				}
			}
			for k, want := range oracle {
				v, ok, err := tr.Get([]byte(k))
				if err != nil || !ok || string(v) != want {
					t.Fatalf("%q = %q,%v,%v want %q", k, v, ok, err, want)
				}
			}
		})
	}
}

// licensedWriter audits the pre-flight contract: every allocation a
// relocation walk performs must be licensed by a prior canAlloc grant
// (grants license their n pages). An allocation exceeding the
// licensed total is exactly the unproven-placement class — it would
// fall through to frontier growth or eat a reservation in production.
type licensedWriter struct {
	*memPager
	licensed, taken int
}

func (w *licensedWriter) AllocRun(n int) (node.PageID, []byte) {
	w.taken += n
	return w.memPager.AllocRun(n)
}

func (w *licensedWriter) AllocExtent(n uint64) (node.PageID, []byte, []byte) {
	w.taken += node.ExtentRunPages(w.memPager.ps, n)
	return w.memPager.AllocExtent(n)
}

func (w *licensedWriter) Shadow(id node.PageID) (node.PageID, []byte, error) {
	w.taken++
	return w.memPager.Shadow(id)
}

// TestRelocatePartialSteps: relocation under a hostile allocator —
// refusals at arbitrary points, tiny budgets — must stop cleanly
// every time: whatever moved stays reachable, nothing dangles, and
// content answers identically after every partial step. This pins the
// unwind family (frame-state propagation, ancestor reservation, the
// sidecar double-placement pre-flight).
func TestRelocatePartialSteps(t *testing.T) {
	for _, lc := range maintLayouts() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
			if lc.name == "ivl-buffered" {
				cfg.Sidecar = true
			}
			tr, m, oracle := maintShape(t, cfg, lc, 3000)
			var maxID node.PageID
			for id := range reachable(t, tr) {
				if id > maxID {
					maxID = id
				}
			}
			bound := maxID / 2
			if cfg.Sidecar {
				sideAbove := 0
				for id := range reachable(t, tr) {
					if b := tr.r.Page(id); b != nil && id >= bound && node.TypeOf(b) == node.PageBufferSidecar {
						sideAbove++
					}
				}
				if sideAbove == 0 {
					t.Fatal("fixture armed no above-bound sidecars; the sidecar relocation path is unexercised")
				}
			}
			lw := &licensedWriter{memPager: m}
			tr = NewWriter(cfg, lc.leaf, lc.branch, tr.Root(), lw, nil)
			rng := rand.New(rand.NewPCG(0x9A57, 13))
			// A finite simulated pool is the faithful hostile model:
			// grants consume it (so exhaustion strikes at arbitrary
			// walk points), but a granted reservation stays granted —
			// the one property the reservation proof is entitled to.
			// A coin-flip refuser would violate that entitlement and
			// fail spuriously.
			pool := 0
			hostile := func(n, extra int) bool {
				if pool >= n+extra {
					pool -= n
					lw.licensed += n
					return true
				}
				return false
			}
			for step := 0; step < 30; step++ {
				pool += 5 + rng.IntN(56) // the step's freshly drained space
				if _, _, err := tr.Relocate(bound, 40, hostile); err != nil {
					t.Fatalf("step %d: %v", step, err)
				}
				if lw.taken > lw.licensed {
					t.Fatalf("step %d: %d pages allocated with only %d licensed — an unproven placement", step, lw.taken, lw.licensed)
				}
				// Full content audit after EVERY partial step.
				for k, want := range oracle {
					v, ok, err := tr.Get([]byte(k))
					if err != nil || !ok || string(v) != want {
						t.Fatalf("step %d: %q = %q,%v,%v want %q", step, k, v, ok, err, want)
					}
				}
			}
			// Then let it finish and verify the vacated set fully moved.
			moved, done, err := tr.Relocate(bound, 1<<30, func(n, _ int) bool { lw.licensed += n; return true })
			if err != nil || !done {
				t.Fatalf("final: moved=%d done=%v err=%v", moved, done, err)
			}
			after := reachable(t, tr)
			for id := range after {
				if id >= bound && id < m.next && id <= maxID {
					t.Errorf("old above-bound page %d still reachable", id)
				}
			}
		})
	}
}

// TestVisitDepthGuard: a corrupt tree whose branch points back into
// itself must surface ErrCorrupt through every walk — never hang or
// overflow the stack. (No legal tree reaches maxDepth; the guard
// exists exactly for cycles a corrupt pointer creates.)
func TestVisitDepthGuard(t *testing.T) {
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
	tr, m, _ := maintShape(t, cfg, lc, 200)
	// Find a branch and repoint its first child at the ROOT: the walk
	// now cycles root -> ... -> branch -> root.
	root := tr.Root()
	b := m.Page(root)
	if node.TypeOf(b) == tr.leaf.Type() {
		t.Fatal("fixture: root is a leaf — grow the tree")
	}
	tr.branch.SetChild(&tr.cfg, b, -1, root)
	if err := tr.Reach(func(node.PageID) {}, func(node.PageID, int) {}); err == nil {
		t.Fatal("Reach walked a cyclic tree without error")
	} else if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Reach cycle error = %v, want ErrCorrupt", err)
	}
	if err := tr.Drop(); err == nil {
		t.Fatal("Drop walked a cyclic tree without error")
	} else if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Drop cycle error = %v, want ErrCorrupt", err)
	}
}
