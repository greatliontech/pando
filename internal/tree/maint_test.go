package tree

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// maintShape builds a committed tree with node pages, key extents,
// value extents, and (optionally) sidecar pages, returning the tree
// and its oracle.
func maintShape(t *testing.T, cfg node.Config, lc layoutCase, n int) (*Tree, *memPager, map[string]string) {
	t.Helper()
	m := newMemPager()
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
			k = fmt.Sprintf("bigk/%06d/", i) + string(bytes.Repeat([]byte{byte(i)}, 120))
			v = fmt.Sprintf("kv%d", i)
		case 3:
			k = fmt.Sprintf("mix/%08x", rng.Uint32())
			v = fmt.Sprintf("m%d", i)
		case 4:
			// A long SHARED prefix diverging late: suffix truncation
			// cannot shorten these separators below the prefix, so
			// branches carry extent-backed separator keys — the branch
			// remap path's only trigger.
			k = "deep/" + string(bytes.Repeat([]byte{0x5A}, 100)) + fmt.Sprintf("/%06d", i)
			v = fmt.Sprintf("d%d", i)
		}
		if err := tr.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
		oracle[k] = v
	}
	if cfg.SpillDepth > 0 {
		// Scattered churn arms sidecars (clustered writes drain before
		// spilling); without it the sidecar relocation paths go
		// unexercised — the vacuity checks below demand them. If step
		// 6000 lands immediately after a root drain, continue deterministically
		// into the next spill cycle until a sidecar is linked.
		for i := 0; i < 8000; i++ {
			k := fmt.Sprintf("post/%016x", rng.Uint64())
			v := fmt.Sprintf("p%d", i)
			if err := tr.Put([]byte(k), []byte(v)); err != nil {
				t.Fatal(err)
			}
			oracle[k] = v
			if i >= 5999 {
				if _, linked := sidecar(tr.bb, &tr.cfg, m.Run(tr.Root(), tr.runUnits)); linked {
					break
				}
			}
		}
	}
	m.commitAll()
	return NewWriter(cfg, lc.leaf, lc.branch, tr.Root(), m, nil), m, oracle
}

// TestReachMatchesAudit: the production reachable walk visits exactly
// the audit walk's set — node pages, both extent classes, and sidecar
// pages — with correct run page counts.
func TestReachMatchesAudit(t *testing.T) {
	for _, lc := range allTreeLayouts() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
			if _, ok := lc.branch.(node.BranchBuffered); ok {
				cfg.SpillDepth = 3
			}
			tr, _, _ := maintShape(t, cfg, lc, 3000)
			want := reachable(t, tr)
			got := map[node.UnitID]int{}
			if err := tr.Reach(
				func(id node.UnitID, _ int) { got[id]++ },
				func(head node.UnitID, pages int) {
					for i := 0; i < pages; i++ {
						got[head+node.UnitID(i)]++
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
	for _, lc := range allTreeLayouts() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
			if _, ok := lc.branch.(node.BranchBuffered); ok {
				cfg.SpillDepth = 3
			}
			tr, m, oracle := maintShape(t, cfg, lc, 3000)
			if sepExtentCount(t, tr) == 0 {
				t.Fatal("fixture: no extent-backed separators — the branch remap path is unexercised")
			}
			before := reachable(t, tr)
			var maxID node.UnitID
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
			retiredBefore := map[node.UnitID]int{}
			for id, n := range m.retired {
				retiredBefore[id] = n
			}
			moved, done, err := tr.RelocateRange(bound, ^node.UnitID(0), 1<<30, func(int, int, int) bool { return true }, nil)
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

// TestRelocatePartialSteps: relocation under a hostile allocator —
// refusals at arbitrary points, tiny budgets — must stop cleanly
// every time: whatever moved stays reachable, nothing dangles, and
// content answers identically after every partial step. This pins the
// unwind family (frame-state propagation, ancestor reservation, the
// sidecar double-placement pre-flight).
func TestRelocatePartialSteps(t *testing.T) {
	for _, lc := range allTreeLayouts() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
			if _, ok := lc.branch.(node.BranchBuffered); ok {
				cfg.SpillDepth = 3
			}
			tr, m, oracle := maintShape(t, cfg, lc, 3000)
			var maxID node.UnitID
			for id := range reachable(t, tr) {
				if id > maxID {
					maxID = id
				}
			}
			bound := maxID / 2
			if cfg.SpillDepth > 0 {
				sideAbove := 0
				for id := range reachable(t, tr) {
					if b := tr.r.Run(id, tr.runUnits); b != nil && id >= bound && node.TypeOf(b) == node.PageBufferSidecar {
						sideAbove++
					}
				}
				if sideAbove == 0 {
					t.Fatal("fixture armed no above-bound sidecars; the sidecar relocation path is unexercised")
				}
			}
			m.takenUnits = 0
			licensed := 0
			tr = NewWriter(cfg, lc.leaf, lc.branch, tr.Root(), m, nil)
			rng := rand.New(rand.NewPCG(0x9A57, 13))
			// A finite simulated pool is the faithful hostile model:
			// grants consume it (so exhaustion strikes at arbitrary
			// walk points), but a granted reservation stays granted —
			// the one property the reservation proof is entitled to.
			// A coin-flip refuser would violate that entitlement and
			// fail spuriously.
			pool := 0
			hostile := func(n, reserveFrames, frameUnits int) bool {
				if pool >= n+reserveFrames*frameUnits {
					pool -= n
					licensed += n
					return true
				}
				return false
			}
			for step := 0; step < 30; step++ {
				pool += 5 + rng.IntN(56) // the step's freshly drained space
				if _, _, err := tr.RelocateRange(bound, ^node.UnitID(0), 40, hostile, nil); err != nil {
					t.Fatalf("step %d: %v", step, err)
				}
				if m.takenUnits > licensed {
					t.Fatalf("step %d: %d pages allocated with only %d licensed — an unproven placement", step, m.takenUnits, licensed)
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
			moved, done, err := tr.RelocateRange(bound, ^node.UnitID(0), 1<<30, func(n, _, _ int) bool { licensed += n; return true }, nil)
			if err != nil || !done || m.takenUnits > licensed {
				t.Fatalf("final: moved=%d done=%v taken=%d licensed=%d err=%v", moved, done, m.takenUnits, licensed, err)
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
	b := m.Unit(root)
	if node.TypeOf(b) == tr.leaf.Type() {
		t.Fatal("fixture: root is a leaf — grow the tree")
	}
	tr.branch.SetChild(&tr.cfg, b, -1, root)
	if err := tr.Reach(func(node.UnitID, int) {}, func(node.UnitID, int) {}); err == nil {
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

// TestRelocateCircuitSlices pins the resumable walk's machinery: the
// visit-bounded slices, threaded through their resume paths, must
// together perform EXACTLY the single unbounded walk — every node
// visited once (interior seek frames recount nothing; a refused
// pause node counts on resume, not at refusal), the vacated set
// fully moved, content intact after every slice — and a hand-staled
// resume path degrades to re-walking a subtree without error or
// corruption. Space refusals must pause WITH a position (losing it
// restores the whole-tree re-walk the circuit design removes).
func TestRelocateCircuitSlices(t *testing.T) {
	for _, lc := range allTreeLayouts() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
			if _, ok := lc.branch.(node.BranchBuffered); ok {
				cfg.SpillDepth = 3
			}
			// The single-walk comparator on an identical fixture:
			// visited-node total of one unbounded pass.
			trS, mS, _ := maintShape(t, cfg, lc, 3000)
			var maxS node.UnitID
			for id := range reachable(t, trS) {
				if id > maxS {
					maxS = id
				}
			}
			mS.takenUnits = 0
			licensedS := 0
			trS = NewWriter(cfg, lc.leaf, lc.branch, trS.Root(), mS, nil)
			wins := []node.UnitRange{{Lo: maxS / 2, Hi: ^node.UnitID(0)}}
			_, singleVisited, _, doneS, err := trS.RelocateCircuitSlice(wins, 1<<30, 1<<30,
				nil, func(n, _, _ int) bool { licensedS += n; return true }, nil)
			if err != nil || !doneS || mS.takenUnits > licensedS {
				t.Fatalf("comparator walk: done=%v taken=%d licensed=%d err=%v", doneS, mS.takenUnits, licensedS, err)
			}

			// The sliced run on a fresh identical fixture.
			tr, m, oracle := maintShape(t, cfg, lc, 3000)
			var maxID node.UnitID
			for id := range reachable(t, tr) {
				if id > maxID {
					maxID = id
				}
			}
			if maxID != maxS {
				t.Fatalf("fixtures diverged: maxID %d vs %d", maxID, maxS)
			}
			m.takenUnits = 0
			licensed := 0
			tr = NewWriter(cfg, lc.leaf, lc.branch, tr.Root(), m, nil)
			grant := func(n, _, _ int) bool { licensed += n; return true }

			var resume []int
			sumVisited, nSlices := 0, 0
			for {
				nSlices++
				if nSlices > 500 {
					t.Fatal("500 slices without completing — the resume machinery is not progressing")
				}
				_, visited, paused, done, err := tr.RelocateCircuitSlice(wins, 1<<30, 25, resume, grant, nil)
				if err != nil {
					t.Fatalf("slice %d: %v", nSlices, err)
				}
				sumVisited += visited
				// Content audit after EVERY slice.
				for k, want := range oracle {
					v, ok, err := tr.Get([]byte(k))
					if err != nil || !ok || string(v) != want {
						t.Fatalf("slice %d: %q = %q,%v,%v want %q", nSlices, k, v, ok, err, want)
					}
				}
				if done {
					break
				}
				if paused == nil {
					t.Fatalf("slice %d paused without a position — the next slice re-walks the whole tree", nSlices)
				}
				resume = paused
			}
			if sumVisited != singleVisited {
				t.Fatalf("slices visited %d nodes across %d slices; the single walk visits %d — seek frames recount or skip", sumVisited, nSlices, singleVisited)
			}
			after := reachable(t, tr)
			for id := range after {
				if id >= maxID/2 && id < m.next && id <= maxID {
					t.Errorf("old above-bound page %d still reachable", id)
				}
			}

			// The budget-pause leg: pauses driven by the RELOCATION
			// budget (spend refusals inside extent copies included)
			// must also carry a resume position — losing one restores
			// the whole-tree re-walk. Small budget, large visit
			// allowance; every pause must resume until done.
			tr2, m2, _ := maintShape(t, cfg, lc, 3000)
			m2.takenUnits = 0
			licensed2 := 0
			tr2 = NewWriter(cfg, lc.leaf, lc.branch, tr2.Root(), m2, nil)
			grant2 := func(n, _, _ int) bool { licensed2 += n; return true }
			// A BOUNDED window: this harness places at its frontier
			// (no pager exclusion), so an open-ended window would let
			// the walk chase its own placements forever.
			wins2 := []node.UnitRange{{Lo: maxS / 2, Hi: maxS + 1}}
			var res2 []int
			for i := 0; ; i++ {
				if i > 500 {
					t.Fatal("500 budget-bounded slices without completing")
				}
				_, _, p2, d2, err := tr2.RelocateCircuitSlice(wins2, 24, 1<<30, res2, grant2, nil)
				if err != nil {
					t.Fatalf("budget slice %d: %v", i, err)
				}
				if d2 {
					break
				}
				if p2 == nil {
					t.Fatalf("budget slice %d paused without a position — a spend refusal lost the resume path", i)
				}
				res2 = p2
			}

			// The stable-pause leg, creep-immune: an extent run
			// LONGER than the slice budget refuses in spend
			// (moved+n > budget with moved 0 is n > budget) — warmth
			// cannot change a run's length, so the pause position is
			// byte-stable slice after slice: the exact walk-side
			// predicate the driver's wedge hysteresis consumes.
			mW := newMemPager()
			trW := NewWriter(cfg, lc.leaf, lc.branch, 0, mW, nil)
			bigVal := make([]byte, 30000) // an ~8-page extent run
			if err := trW.Put([]byte("wedge/key"), bigVal); err != nil {
				t.Fatal(err)
			}
			var runLo node.UnitID
			runLen := 0
			if err := trW.Reach(func(node.UnitID, int) {}, func(head node.UnitID, pages int) {
				if pages > runLen {
					runLo, runLen = head, pages
				}
			}); err != nil {
				t.Fatal(err)
			}
			if runLen < 2 {
				t.Fatalf("no multi-page run built (len %d)", runLen)
			}
			winsW := []node.UnitRange{{Lo: runLo, Hi: runLo + node.UnitID(runLen)}}
			grantAll := func(n, _, _ int) bool { return true }
			var pw []int
			for i := 0; i < 3; i++ {
				mv, _, p2, d2, err := trW.RelocateCircuitSlice(winsW, runLen-1, 1<<30, pw, grantAll, nil)
				if err != nil || d2 {
					t.Fatalf("wedge slice %d: done=%v err=%v", i, d2, err)
				}
				if mv != 0 {
					t.Fatalf("wedge slice %d moved %d — the oversized run was split?", i, mv)
				}
				if p2 == nil {
					t.Fatalf("wedge slice %d lost its position", i)
				}
				if i > 0 && !slices.Equal(p2, pw) {
					t.Fatalf("wedge slice %d paused at %v, prior %v — position drifts", i, p2, pw)
				}
				pw = p2
			}

			// The staled-path leg: a fresh fixture, one bounded slice,
			// then a corrupted resume — the walk must clamp, re-walk
			// the subtree, and finish clean.
			tr3, m3, oracle3 := maintShape(t, cfg, lc, 3000)
			m3.takenUnits = 0
			licensed3 := 0
			tr3 = NewWriter(cfg, lc.leaf, lc.branch, tr3.Root(), m3, nil)
			grant3 := func(n, _, _ int) bool { licensed3 += n; return true }
			_, _, paused, done, err := tr3.RelocateCircuitSlice(wins, 1<<30, 25, nil, grant3, nil)
			if err != nil || done || paused == nil {
				t.Fatalf("staled-path setup: done=%v paused=%v err=%v", done, paused, err)
			}
			stale := []int{999, 999, 999}
			for i := 0; i < 500; i++ {
				_, _, p2, d2, err := tr3.RelocateCircuitSlice(wins, 1<<30, 25, stale, grant3, nil)
				if err != nil {
					t.Fatalf("staled slice: %v", err)
				}
				if d2 {
					done = true
					break
				}
				stale = p2
			}
			if !done {
				t.Fatal("the staled-path run never completed")
			}
			for k, want := range oracle3 {
				v, ok, err := tr3.Get([]byte(k))
				if err != nil || !ok || string(v) != want {
					t.Fatalf("post-stale: %q = %q,%v,%v want %q", k, v, ok, err, want)
				}
			}
			if m.takenUnits > licensed || m2.takenUnits > licensed2 || m3.takenUnits > licensed3 {
				t.Fatalf("unlicensed slice allocs: (%d/%d, %d/%d, %d/%d)", m.takenUnits, licensed, m2.takenUnits, licensed2, m3.takenUnits, licensed3)
			}
		})
	}
}

// TestRelocateEscalationAdmitsOneOversizedItem pins the budget
// escalation (REQ-maint-compact): with the step slot armed, a walk
// that has relocated nothing admits ONE extent run larger than the
// whole budget — pool-only placement pre-checked — and refuses the
// second such run in the same step; without the slot the strict
// refusal stands (the stable-pause leg above).
func TestRelocateEscalationAdmitsOneOversizedItem(t *testing.T) {
	for _, lc := range layoutCases()[:2] {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 8, InlineT: 32}
			m := newMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
			bigVal := make([]byte, 30000) // ~8-page extent runs
			if err := tr.Put([]byte("esc/a"), bigVal); err != nil {
				t.Fatal(err)
			}
			if err := tr.Put([]byte("esc/b"), bigVal); err != nil {
				t.Fatal(err)
			}
			var runs []struct {
				lo node.UnitID
				n  int
			}
			if err := tr.Reach(func(node.UnitID, int) {}, func(head node.UnitID, pages int) {
				if pages > 1 {
					runs = append(runs, struct {
						lo node.UnitID
						n  int
					}{head, pages})
				}
			}); err != nil {
				t.Fatal(err)
			}
			if len(runs) < 2 {
				t.Fatalf("fixture built %d multi-page runs, want 2", len(runs))
			}
			// Both runs inside the target windows; budget below either.
			var wins []node.UnitRange
			minRun := runs[0].n
			for _, r := range runs {
				wins = append(wins, node.UnitRange{Lo: r.lo, Hi: r.lo + node.UnitID(r.n)})
				if r.n < minRun {
					minRun = r.n
				}
			}
			grantAll := func(n, _, _ int) bool { return true }
			esc := &RelocEscalation{CanPlace: grantAll}
			moved, _, paused, done, err := tr.RelocateCircuitSlice(wins, minRun-1, 1<<30, nil, grantAll, esc)
			if err != nil {
				t.Fatal(err)
			}
			if !esc.used {
				t.Fatal("the escalation slot was never used")
			}
			if moved < minRun {
				t.Fatalf("escalated walk moved %d pages, want at least one whole run (%d)", moved, minRun)
			}
			if done {
				t.Fatal("walk claims completion with a second oversized run still refused")
			}
			if paused == nil {
				t.Fatal("the second refusal lost its pause position")
			}
		})
	}
}

// TestRelocateWindowsInAnyOrder pins the walk's ownership of its
// membership precondition: the chooser hands windows ranked by what
// they reclaim, not by address, and a walk given two windows
// high-first must relocate both runs — the bisection over an
// unsorted list reported the higher window's run outside it.
func TestRelocateWindowsInAnyOrder(t *testing.T) {
	for _, lc := range layoutCases()[:2] {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 8, InlineT: 32}
			m := newMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
			bigVal := make([]byte, 30000) // ~8-page extent runs
			for _, k := range []string{"order/a", "order/b"} {
				if err := tr.Put([]byte(k), bigVal); err != nil {
					t.Fatal(err)
				}
			}
			var wins []node.UnitRange
			total := 0
			if err := tr.Reach(func(node.UnitID, int) {}, func(head node.UnitID, pages int) {
				if pages > 1 {
					wins = append(wins, node.UnitRange{Lo: head, Hi: head + node.UnitID(pages)})
					total += pages
				}
			}); err != nil {
				t.Fatal(err)
			}
			if len(wins) != 2 {
				t.Fatalf("fixture built %d multi-page runs, want 2", len(wins))
			}
			// Premise: the two windows handed high-first.
			if wins[0].Lo < wins[1].Lo {
				wins[0], wins[1] = wins[1], wins[0]
			}
			grantAll := func(n, _, _ int) bool { return true }
			moved, _, paused, done, err := tr.RelocateCircuitSlice(wins, 1<<30, 1<<30, nil, grantAll, nil)
			if err != nil {
				t.Fatal(err)
			}
			if !done || paused != nil {
				t.Fatalf("walk done=%v paused=%v under an unbounded budget", done, paused)
			}
			if moved < total {
				t.Fatalf("moved %d units, want both runs (%d): a window's run was reported outside it", moved, total)
			}
		})
	}
}

// TestEscalationConsultsPooledCheckOnly pins the escalation's cost
// contract (REQ-maint-compact): the over-budget item's placement is
// pre-checked by the pool-only CanPlace EXACTLY once and never by
// the ordinary canAlloc — whose production form pulls the whole log,
// the per-step recurrence the pool-only check exists to avoid.
func TestEscalationConsultsPooledCheckOnly(t *testing.T) {
	lc := layoutCases()[0]
	cfg := node.Config{PageSize: 4096, GroupTarget: 8, InlineT: 32}
	m := newMemPager()
	tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
	if err := tr.Put([]byte("esc/one"), make([]byte, 30000)); err != nil {
		t.Fatal(err)
	}
	var runLo node.UnitID
	runLen := 0
	if err := tr.Reach(func(node.UnitID, int) {}, func(head node.UnitID, pages int) {
		if pages > runLen {
			runLo, runLen = head, pages
		}
	}); err != nil {
		t.Fatal(err)
	}
	if runLen < 2 {
		t.Fatal("no multi-page run built")
	}
	wins := []node.UnitRange{{Lo: runLo, Hi: runLo + node.UnitID(runLen)}}
	canAllocOversized := 0
	canAlloc := func(n, _, _ int) bool {
		if n > runLen-1 {
			canAllocOversized++
		}
		return true
	}
	placeCalls := 0
	esc := &RelocEscalation{CanPlace: func(n, _, _ int) bool { placeCalls++; return true }}
	if _, _, _, _, err := tr.RelocateCircuitSlice(wins, runLen-1, 1<<30, nil, canAlloc, esc); err != nil {
		t.Fatal(err)
	}
	if placeCalls != 1 {
		t.Fatalf("the over-budget item consulted CanPlace %d times, want exactly 1", placeCalls)
	}
	if canAllocOversized != 0 {
		t.Fatalf("the over-budget item reached the ordinary canAlloc %d times — the pulling probe the pool-only check must replace", canAllocOversized)
	}
}

// TestReaderRefusesEveryMutation pins the one read-only guard over
// every entry point that writes pages: on a handle built as a reader
// each refuses with ErrReadOnly — the relocation walk included, which
// used to dereference the absent writer — and the tree is unchanged.
func TestReaderRefusesEveryMutation(t *testing.T) {
	for _, lc := range layoutCases()[:2] {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 8, InlineT: 32}
			m := newMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
			if err := tr.Put([]byte("k"), []byte("v")); err != nil {
				t.Fatal(err)
			}
			root := tr.Root()
			m.commitAll()
			rd := NewReader(cfg, lc.leaf, lc.branch, root, m)
			grant := func(n, _, _ int) bool { return true }
			for _, op := range []struct {
				name string
				call func() error
			}{
				{"Put", func() error { return rd.Put([]byte("k2"), []byte("v")) }},
				{"Delete", func() error { _, err := rd.Delete([]byte("k")); return err }},
				{"DeleteRange", func() error { return rd.DeleteRange(nil, nil) }},
				{"Load", func() error { return rd.Load(sortedSource(map[string]string{"a": "b"})) }},
				{"Drop", rd.Drop},
				{"RelocateRange", func() error { _, _, err := rd.RelocateRange(0, ^node.UnitID(0), 1<<30, grant, nil); return err }},
				{"RelocateCircuitSlice", func() error {
					_, _, _, _, err := rd.RelocateCircuitSlice([]node.UnitRange{{Lo: 0, Hi: ^node.UnitID(0)}}, 1<<30, 1<<30, nil, grant, nil)
					return err
				}},
			} {
				if err := op.call(); !errors.Is(err, ErrReadOnly) {
					t.Fatalf("%s on a reader: %v, want ErrReadOnly", op.name, err)
				}
			}
			if rd.Root() != root {
				t.Fatalf("a refused mutation moved the root: %d, was %d", rd.Root(), root)
			}
			v, ok, err := rd.Get([]byte("k"))
			if err != nil || !ok || string(v) != "v" {
				t.Fatalf("the reader's state after the refusals: %q %v %v", v, ok, err)
			}
			// An empty reader refuses too — the guard precedes the
			// empty-tree early return, so a reader never answers a
			// completed walk.
			empty := NewReader(cfg, lc.leaf, lc.branch, 0, m)
			_, _, _, done, err := empty.RelocateCircuitSlice([]node.UnitRange{{Lo: 0, Hi: ^node.UnitID(0)}}, 1<<30, 1<<30, nil, grant, nil)
			if !errors.Is(err, ErrReadOnly) || done {
				t.Fatalf("an empty reader's relocation: done=%v err=%v, want ErrReadOnly and not done", done, err)
			}
		})
	}
}

// TestRelocateCircuitSliceGateCacheInvalidationAndPoison verifies that
// RelocateCircuitSlice:
//  1. refuses a poisoned writer via t.gate() with ErrPoisoned;
//  2. invalidates t.wcValid and t.hintBounds when relocating pages so
//     subsequent rightmost Puts and SeekGE probes never target retired IDs;
//  3. poisons the Tree and invalidates caches when rw.node fails mid-slice.
func TestRelocateCircuitSliceGateCacheInvalidationAndPoison(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	grant := func(n, _, _ int) bool { return true }

	m := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchSegregated{}, 0, m, nil)
	oracle := map[string]string{}
	for i := 0; i < 200; i++ {
		k := fmt.Sprintf("k/%06d", i)
		v := fmt.Sprintf("val-%06d-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", i)
		if err := tr.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
		oracle[k] = v
	}
	m.commitAll()
	tr = NewWriter(cfg, node.LeafInterleaved{}, node.BranchSegregated{}, tr.Root(), m, nil)

	// Append past the next rightmost leaf split so tr.root is writable in this
	// batch and wcValid = true, while the leftmost committed leaf stays
	// unshadowed; then prime hintBounds via two correlated Gets on that leaf.
	nextIdx := 200
	for ; !tr.wcValid && nextIdx < 1000; nextIdx++ {
		k := fmt.Sprintf("k/%06d", nextIdx)
		v := fmt.Sprintf("val-%06d-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", nextIdx)
		if err := tr.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
		oracle[k] = v
	}
	if _, ok, err := tr.Get([]byte("k/000001")); err != nil || !ok {
		t.Fatalf("Get warm 1: ok=%v err=%v", ok, err)
	}
	if _, ok, err := tr.Get([]byte("k/000002")); err != nil || !ok {
		t.Fatalf("Get warm 2: ok=%v err=%v", ok, err)
	}
	if !tr.wcValid || !tr.hintBounds {
		t.Fatalf("fixture caches not armed after %d puts: wcValid=%v hintBounds=%v", nextIdx, tr.wcValid, tr.hintBounds)
	}

	segr := node.BranchSegregated{}
	leftLeaf := segr.Ptr0(&cfg, m.arenaAt(tr.Root()))
	moved, _, _, done, err := tr.RelocateCircuitSlice([]node.UnitRange{{Lo: leftLeaf, Hi: leftLeaf + 1}}, 1<<30, 0, nil, grant, nil)
	if err != nil || !done || moved != 1 {
		t.Fatalf("RelocateCircuitSlice = (moved=%d, done=%v, err=%v), want moved=1 done=true", moved, done, err)
	}
	if tr.wcValid || tr.hintBounds {
		t.Fatalf("RelocateCircuitSlice left stale caches: wcValid=%v hintBounds=%v", tr.wcValid, tr.hintBounds)
	}
	for i := nextIdx; i < nextIdx+50; i++ {
		k := fmt.Sprintf("k/%06d", i)
		v := fmt.Sprintf("val-%06d-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", i)
		if err := tr.Put([]byte(k), []byte(v)); err != nil {
			t.Fatalf("post-relocate Put(%s): %v", k, err)
		}
		oracle[k] = v
	}
	for k, want := range oracle {
		got, ok, gerr := tr.Get([]byte(k))
		if gerr != nil || !ok || string(got) != want {
			t.Fatalf("post-relocate Get(%s) = (%q, %v, %v), want %q", k, got, ok, gerr, want)
		}
	}

	// 2. Already-writable batch leaf holding an in-window overflow extent:
	// the already-writable leaf itself is NOT counted in moved (only its
	// 3-unit extent run is relocated and remapped).
	m2 := newMemPager()
	tr2 := NewWriter(cfg, node.LeafInterleaved{}, node.BranchSegregated{}, 0, m2, nil)
	bigVal := string(bytes.Repeat([]byte{'E'}, 9000)) // 3-unit overflow extent (head + 3 followers = 4 units total)
	if err := tr2.Put([]byte("ext-k"), []byte(bigVal)); err != nil {
		t.Fatal(err)
	}
	wantExtUnits := node.ExtentRunUnits(uint64(len(bigVal)))
	moved2, _, _, done2, err2 := tr2.RelocateCircuitSlice([]node.UnitRange{{Lo: 0, Hi: ^node.UnitID(0)}}, 1<<30, 0, nil, grant, nil)
	if err2 != nil || !done2 || moved2 != wantExtUnits {
		t.Fatalf("batch-writable leaf + extent relocate = (moved=%d, done=%v, err=%v), want moved=%d", moved2, done2, err2, wantExtUnits)
	}
	if got, ok, gerr := tr2.Get([]byte("ext-k")); gerr != nil || !ok || string(got) != bigVal {
		t.Fatalf("Get(ext-k) after remap = (len=%d, ok=%v, err=%v)", len(got), ok, gerr)
	}

	// 3. Collateral child shadow under an already-writable root that pauses
	// with moved == 0 (budget=1 < extent run): rw.mutated must still mark
	// dirty, advance gen (invalidating open cursors), and clear caches.
	m3 := newMemPager()
	tr3 := NewWriter(cfg, node.LeafInterleaved{}, node.BranchSegregated{}, 0, m3, nil)
	if err := tr3.Put([]byte("a/ext"), []byte(bigVal)); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 200; i++ {
		k := fmt.Sprintf("z/%06d", i)
		if err := tr3.Put([]byte(k), []byte("val-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")); err != nil {
			t.Fatal(err)
		}
	}
	m3.commitAll()
	tr3 = NewWriter(cfg, node.LeafInterleaved{}, node.BranchSegregated{}, tr3.Root(), m3, nil)
	for i := 200; !tr3.wcValid && i < 1000; i++ {
		k := fmt.Sprintf("z/%06d", i)
		if err := tr3.Put([]byte(k), []byte("val-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")); err != nil {
			t.Fatal(err)
		}
	}
	// Clear dirty while keeping tr3.root batch-writable and re-arm wcValid +
	// hintBounds + a live Cursor on the committed leftmost leaf.
	tr3.dirty = false
	for i := 1000; !tr3.wcValid && i < 1800; i++ {
		k := fmt.Sprintf("z/%06d", i)
		if err := tr3.Put([]byte(k), []byte("val-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")); err != nil {
			t.Fatal(err)
		}
	}
	tr3.dirty = false
	if _, ok, err := tr3.Get([]byte("a/ext")); err != nil || !ok {
		t.Fatal(err)
	}
	if _, ok, err := tr3.Get([]byte("a/ext")); err != nil || !ok {
		t.Fatal(err)
	}
	cur3 := tr3.Cursor()
	if !cur3.First() {
		t.Fatal("cur3.First failed")
	}
	if !tr3.wcValid || !tr3.hintBounds || tr3.Dirty() {
		t.Fatalf("collateral fixture premise: wcValid=%v hintBounds=%v dirty=%v", tr3.wcValid, tr3.hintBounds, tr3.Dirty())
	}
	left3 := segr.Ptr0(&cfg, m3.arenaAt(tr3.Root()))
	var extPage node.UnitID
	_ = (node.LeafInterleaved{}).ExtentRefs(&cfg, m3.arenaAt(left3), func(node.KeyExtentRef) {}, func(ve node.ExtentRef) {
		extPage = ve.Page
	})
	if extPage == 0 {
		t.Fatal("failed to locate overflow extent on left3")
	}
	moved3, _, _, done3, err3 := tr3.RelocateCircuitSlice([]node.UnitRange{{Lo: extPage, Hi: extPage + 1}}, 1, 0, nil, grant, nil)
	if err3 != nil || done3 || moved3 != 0 {
		t.Fatalf("collateral pause = (moved=%d, done=%v, err=%v), want moved=0 done=false", moved3, done3, err3)
	}
	if !tr3.Dirty() || tr3.wcValid || tr3.hintBounds {
		t.Fatalf("collateral shadow with moved=0 missed invalidation: dirty=%v wcValid=%v hintBounds=%v", tr3.Dirty(), tr3.wcValid, tr3.hintBounds)
	}
	if cur3.Next() || cur3.Err() != nil {
		// Cursor generation invalidated cleanly without panicking or reading retired left3.
	}

	// 4. Arm BOTH wcValid and hintBounds, then corrupt a child leaf's type
	// byte so rw.node fails mid-walk with moved == 0: error path must clear
	// wcValid + hintBounds and poison the Tree, and t.gate() must refuse
	// subsequent RelocateCircuitSlice calls with ErrPoisoned.
	m.commitAll()
	tr = NewWriter(cfg, node.LeafInterleaved{}, node.BranchSegregated{}, tr.Root(), m, nil)
	for i := nextIdx + 50; !tr.wcValid && i < nextIdx+800; i++ {
		k := fmt.Sprintf("k/%06d", i)
		v := fmt.Sprintf("val-%06d-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", i)
		if err := tr.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok, err := tr.Get([]byte("k/000001")); err != nil || !ok {
		t.Fatal(err)
	}
	if _, ok, err := tr.Get([]byte("k/000002")); err != nil || !ok {
		t.Fatal(err)
	}
	if !tr.wcValid || !tr.hintBounds {
		t.Fatalf("error-path caches not armed: wcValid=%v hintBounds=%v", tr.wcValid, tr.hintBounds)
	}
	child := segr.Ptr0(&cfg, m.arenaAt(tr.Root()))
	m.arenaAt(child)[0] = 0xFE
	_, _, _, _, rerr := tr.RelocateCircuitSlice([]node.UnitRange{{Lo: child, Hi: child + 1}}, 1<<30, 0, nil, grant, nil)
	if !errors.Is(rerr, ErrCorrupt) {
		t.Fatalf("corrupt RelocateCircuitSlice = %v, want ErrCorrupt", rerr)
	}
	if tr.wcValid || tr.hintBounds {
		t.Fatalf("failed RelocateCircuitSlice left stale caches: wcValid=%v hintBounds=%v", tr.wcValid, tr.hintBounds)
	}
	if tr.Poisoned() == nil {
		t.Fatal("failed RelocateCircuitSlice did not poison Tree")
	}
	_, _, _, _, gerr := tr.RelocateCircuitSlice([]node.UnitRange{{Lo: 0, Hi: ^node.UnitID(0)}}, 1<<30, 0, nil, grant, nil)
	if !errors.Is(gerr, ErrPoisoned) {
		t.Fatalf("RelocateCircuitSlice on poisoned Tree = %v, want ErrPoisoned", gerr)
	}

	// 5. Below-window unshadowed BranchBuffered node with both an in-window sidecar
	// and an in-window separator KeyExt: when sidecar relocation runs out of budget
	// (rw.stopped = true), remapExtents must NOT allocate a dead COW shadow for the
	// branch (takenUnits == 0 when paused before the first sidecar move), while still
	// failing closed with ErrCorrupt if the separator KeyExt is corrupt or duplicate.
	t.Run("stopped-sidecar-skips-dead-sepext-branch-shadow", func(t *testing.T) {
		bcfg := node.Config{
			PageSize:    4096,
			GroupTarget: 8,
			LeafType:    node.PageLeafInterleaved,
			BranchType:  node.PageBranchSegBuffer,
			Checksums:   true,
			SpillDepth:  2,
		}
		bcfg.InlineT = node.DeriveInlineT(&bcfg)
		ll := node.LeafInterleaved{}
		bb := node.BranchBuffered{}

		buildFixture := func(mode string) (*memPager, *Tree, node.UnitID, node.UnitRange) {
			mp := newMemPager()
			longSepM := append([]byte("m/sep-"), bytes.Repeat([]byte{'m'}, bcfg.InlineT+200)...)
			longSepZ := append([]byte("z/sep-"), bytes.Repeat([]byte{'z'}, bcfg.InlineT+200)...)

			l0, l0Buf := mp.AllocFrames(1, 1)
			clear(l0Buf)
			ll.Build(&bcfg, l0Buf, []node.Entry{{Key: []byte("a/0"), Val: []byte("va")}})
			lMid, lMidBuf := mp.AllocFrames(1, 1)
			clear(lMidBuf)
			ll.Build(&bcfg, lMidBuf, []node.Entry{{Key: append(bytes.Clone(longSepM), '1'), Val: []byte("vm")}})
			l1, l1Buf := mp.AllocFrames(1, 1)
			clear(l1Buf)
			ll.Build(&bcfg, l1Buf, []node.Entry{{Key: append(bytes.Clone(longSepZ), '1'), Val: []byte("vz")}})
			bRoot, bRootBuf := mp.AllocFrames(1, 1)
			clear(bRootBuf)

			// Window starts strictly above l0, lMid, l1, and bRoot so the branch itself
			// is below-window and unshadowed, while its sidecar and separator KeyExt sit in-window.
			winLo := mp.next
			sideID, sideBuf := mp.AllocFrames(1, 1)
			clear(sideBuf)
			node.InitSidecar(&bcfg, sideBuf)

			tail := longSepZ[bcfg.InlineT:]
			seed := NewWriter(bcfg, ll, bb, 0, mp, nil)
			sepExtHead := seed.writeExtent(tail)
			win := node.UnitRange{Lo: winLo, Hi: mp.next}

			switch mode {
			case "valid":
				bb.Build(&bcfg, bRootBuf, []node.Sep{{
					Key:    longSepZ[:bcfg.InlineT],
					KeyExt: &node.KeyExtentRef{Page: sepExtHead, Len: uint32(len(longSepZ))},
					Ptr:    l1,
				}}, l0)
			case "dup-sepext":
				bb.Build(&bcfg, bRootBuf, []node.Sep{
					{
						Key:    longSepM[:bcfg.InlineT],
						KeyExt: &node.KeyExtentRef{Page: sepExtHead, Len: uint32(len(longSepM))},
						Ptr:    lMid,
					},
					{
						Key:    longSepZ[:bcfg.InlineT],
						KeyExt: &node.KeyExtentRef{Page: sepExtHead, Len: uint32(len(longSepZ))},
						Ptr:    l1,
					},
				}, l0)
			case "corrupt-len":
				bb.Build(&bcfg, bRootBuf, []node.Sep{{
					Key:    longSepZ[:bcfg.InlineT],
					KeyExt: &node.KeyExtentRef{Page: sepExtHead, Len: uint32(bcfg.InlineT)},
					Ptr:    l1,
				}}, l0)
			}
			if ok, serr := bb.SetSidecar(&bcfg, bRootBuf, sideBuf, sideID); serr != nil || !ok {
				t.Fatalf("SetSidecar: ok=%v err=%v", ok, serr)
			}
			node.SetSubtreeBuffered(bRootBuf, true)
			mp.commitAll()
			mp.takenUnits = 0

			trB := &Tree{}
			trB.ResetWriterBound(bcfg, ll, bb, bb, bRoot, mp, nil)
			return mp, trB, bRoot, win
		}

		// (a) Valid separator KeyExt paused on sidecar budget exhaustion before first sidecar move:
		// zero units allocated (no wasted branch shadow), branch unretired, pause path recorded.
		mp, trB, bRoot, win := buildFixture("valid")
		moved, _, paused, done, err := trB.RelocateCircuitSlice(
			[]node.UnitRange{win}, 0, 0, nil, grant, &RelocEscalation{used: true},
		)
		if err != nil || done || paused == nil || moved != 0 {
			t.Fatalf("paused sidecar slice = (moved=%d, paused=%v, done=%v, err=%v), want (0, non-nil, false, nil)",
				moved, paused, done, err)
		}
		if mp.takenUnits != 0 || trB.Dirty() || trB.Root() != bRoot || mp.retired[bRoot] != 0 {
			t.Fatalf("remapExtents allocated wasted branch shadow while stopped: takenUnits=%d dirty=%v root=%d (was %d) retired=%d",
				mp.takenUnits, trB.Dirty(), trB.Root(), bRoot, mp.retired[bRoot])
		}
		// Resuming with budget relocates both the sidecar and the separator KeyExt cleanly.
		moved2, _, paused2, done2, err2 := trB.RelocateCircuitSlice(
			[]node.UnitRange{win}, 16, 0, paused, grant, nil,
		)
		if err2 != nil || !done2 || paused2 != nil || moved2 < 2 {
			t.Fatalf("resumed slice = (moved=%d, paused=%v, done=%v, err=%v), want (>=2, nil, true, nil)",
				moved2, paused2, done2, err2)
		}

		// (b) Corrupt or duplicate separator KeyExt MUST still fail closed with ErrCorrupt
		// even when sidecar relocation already set rw.stopped = true!
		for _, badMode := range []string{"dup-sepext", "corrupt-len"} {
			mpBad, trBad, _, badWin := buildFixture(badMode)
			_, _, _, _, berr := trBad.RelocateCircuitSlice(
				[]node.UnitRange{badWin}, 0, 0, nil, grant, &RelocEscalation{used: true},
			)
			if !errors.Is(berr, ErrCorrupt) || trBad.Poisoned() == nil {
				t.Fatalf("%s while stopped err = %v (poisoned=%v), want ErrCorrupt", badMode, berr, trBad.Poisoned())
			}
			if mpBad.takenUnits != 0 {
				t.Fatalf("%s allocated %d units before failing closed, want 0", badMode, mpBad.takenUnits)
			}
		}
	})
}

func TestReleasePagesScrubsEncryptedJudgedScratch(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, Encrypted: true}
	m := newMemPager()
	wt := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m, nil)
	if err := wt.Put([]byte("k"), bytes.Repeat([]byte{0xAB}, 5000)); err != nil {
		t.Fatal(err)
	}
	sideID, sideBuf := m.AllocFrames(1, 1)
	node.InitSidecar(&cfg, sideBuf)
	copy(sideBuf[32:], []byte("SECRET-SIDECAR"))
	m.commitAll()

	var extHead node.UnitID
	var extLen uint64
	if err := (node.LeafInterleaved{}).ExtentRefs(&cfg, m.arenaAt(wt.Root()), nil, func(ref node.ExtentRef) {
		extHead, extLen = ref.Page, ref.Len
	}); err != nil {
		t.Fatal(err)
	}
	if extHead == 0 {
		t.Fatal("expected overflow extent in test fixture")
	}

	assertZero := func(t *testing.T, name string, b []byte) {
		t.Helper()
		full := b[:cap(b)]
		if len(full) == 0 {
			t.Fatalf("%s capacity was not allocated before ReleasePages", name)
		}
		for i, v := range full {
			if v != 0 {
				t.Fatalf("%s backing byte %d = %#x after ReleasePages, want 0", name, i, v)
			}
		}
	}

	t.Run("node", func(t *testing.T) {
		tr := NewReader(cfg, node.LeafInterleaved{}, node.BranchPlain{}, wt.Root(), m)
		if _, _, err := tr.judgedPage(wt.Root(), 0); err != nil {
			t.Fatal(err)
		}
		tr.ReleasePages()
		assertZero(t, "jbufs[0]", tr.jbufs[0])
	})

	t.Run("sidecar", func(t *testing.T) {
		tr := NewReader(cfg, node.LeafInterleaved{}, node.BranchPlain{}, wt.Root(), m)
		if _, err := tr.judgedCopy(&tr.sbuf, sideID, 1); err != nil {
			t.Fatal(err)
		}
		tr.ReleasePages()
		assertZero(t, "sbuf", tr.sbuf)
	})

	t.Run("extent", func(t *testing.T) {
		tr := NewReader(cfg, node.LeafInterleaved{}, node.BranchPlain{}, wt.Root(), m)
		if _, err := tr.judgedExtent(extHead, extLen); err != nil {
			t.Fatal(err)
		}
		tr.ReleasePages()
		assertZero(t, "extHeadBuf", tr.extHeadBuf)
		assertZero(t, "extBodyBuf", tr.extBodyBuf)
	})
}

func TestRelocateAndUpsertSurfaceParkedExtentRetirementFault(t *testing.T) {
	grant := func(_, _, _ int) bool { return true }

	t.Run("relocate-copyItemRuns-checks-parked-retireExtent", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 16, Checksums: true}
		m := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchSegregated{}, 0, m, nil)
		val := bytes.Repeat([]byte{'R'}, 9000) // 1 head + 3 followers = 4 units
		if err := tr.Put([]byte("ext-a"), val); err != nil {
			t.Fatal(err)
		}
		if err := tr.Put([]byte("ext-b"), val); err != nil {
			t.Fatal(err)
		}
		m.commitAll()

		var extHeads []node.UnitID
		if err := (node.LeafInterleaved{}).ExtentRefs(&cfg, m.arenaAt(tr.Root()), nil, func(ve node.ExtentRef) {
			extHeads = append(extHeads, ve.Page)
		}); err != nil || len(extHeads) != 2 {
			t.Fatalf("ExtentRefs: heads=%v err=%v", extHeads, err)
		}

		// Simulate writeExtent reusing a follower unit on the 2nd relocated item
		// after item 0 has already relocated into rw.remap and judgedExtent has
		// authenticated item 1: Readable(extHeads[1], 4) turns false when retireExtent
		// runs, parking ErrCorrupt in tr.tcErr.
		tr = NewWriter(cfg, node.LeafInterleaved{}, node.BranchSegregated{}, tr.Root(), m, nil)
		allocs := 0
		m.onAllocExtent = func() {
			allocs++
			if allocs == 2 {
				m.allocEnd[extHeads[1]] = extHeads[1] + 1
			}
		}
		_, _, _, _, err := tr.RelocateCircuitSlice([]node.UnitRange{{Lo: 0, Hi: ^node.UnitID(0)}}, 1<<30, 0, nil, grant, nil)
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("RelocateCircuitSlice with refused extent retirement = %v, want ErrCorrupt", err)
		}
		if tr.Poisoned() == nil {
			t.Fatal("RelocateCircuitSlice did not poison Tree on refused extent retirement")
		}
	})

	t.Run("upsertLeaf-checks-parked-retireFreed-before-insert", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 16, Checksums: true}
		m := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m, nil)
		val := bytes.Repeat([]byte{'U'}, 9000)
		if err := tr.Put([]byte("k"), val); err != nil {
			t.Fatal(err)
		}
		m.commitAll()

		var extHead node.UnitID
		if err := (node.LeafInterleaved{}).ExtentRefs(&cfg, m.arenaAt(tr.Root()), nil, func(ve node.ExtentRef) {
			extHead = ve.Page
		}); err != nil || extHead == 0 {
			t.Fatalf("ExtentRefs: head=%d err=%v", extHead, err)
		}

		tr = NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, tr.Root(), m, nil)
		m.allocEnd[extHead] = extHead + 1
		err := tr.Put([]byte("k"), []byte("inline-replacement"))
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("Put overwrite with unreadable old extent = %v, want ErrCorrupt", err)
		}
		if tr.Poisoned() == nil {
			t.Fatal("Put overwrite did not poison Tree on refused retirement")
		}
		if got := node.Count(m.arenaAt(tr.Root())); got != 0 {
			t.Fatalf("upsertLeaf executed Insert after parked retirement fault: count=%d, want 0", got)
		}
	})
}

// TestKeyOverflowExtentRetireAndRelocate exercises key-overflow extents (> InlineT)
// across overwrite, Delete, DeleteRange, RelocateRange, and Drop, verifying
// retireKeyExtent and onKeyExt unit conservation.
func TestKeyOverflowExtentRetireAndRelocate(t *testing.T) {
	mp := newMemPager()
	cfg := node.Config{
		PageSize:    4096,
		GroupTarget: 4,
		Checksums:   true,
	}
	cfg.InlineT = node.DeriveInlineT(&cfg)

	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mp, nil)
	makeBigKey := func(i int) []byte {
		hdr := fmt.Appendf(nil, "bigkey-%03d-", i)
		return append(hdr, bytes.Repeat([]byte{byte('a' + (i % 26))}, 5200)...)
	}

	for i := 0; i < 16; i++ {
		if err := tr.Put(makeBigKey(i), fmt.Appendf(nil, "val-%03d-v1", i)); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	if err := tr.Put(makeBigKey(0), []byte("val-000-v2")); err != nil {
		t.Fatalf("overwrite big key 0: %v", err)
	}
	if existed, err := tr.Delete(makeBigKey(1)); err != nil || !existed {
		t.Fatalf("Delete big key 1 = (%v, %v), want (true, nil)", existed, err)
	}
	if err := tr.DeleteRange(makeBigKey(2), makeBigKey(6)); err != nil {
		t.Fatalf("DeleteRange big keys [2,6): %v", err)
	}

	moved, done, err := tr.RelocateRange(2, mp.next, 64, func(_, _, _ int) bool { return true }, nil)
	if err != nil || !done || moved == 0 {
		t.Fatalf("RelocateRange = (moved=%d, done=%v, err=%v), want (>0, true, nil)", moved, done, err)
	}

	for i := 0; i < 16; i++ {
		got, ok, err := tr.Get(makeBigKey(i))
		if err != nil {
			t.Fatalf("Get(%d): %v", i, err)
		}
		if i >= 1 && i < 6 {
			if ok {
				t.Fatalf("key %d survived deletion", i)
			}
			continue
		}
		want := fmt.Appendf(nil, "val-%03d-v1", i)
		if i == 0 {
			want = []byte("val-000-v2")
		}
		if !ok || !bytes.Equal(got, want) {
			t.Fatalf("key %d = (%q, %v), want (%q, true)", i, got, ok, want)
		}
	}

	if err := tr.Drop(); err != nil {
		t.Fatalf("Drop: %v", err)
	}
	for u := node.UnitID(1); u < mp.next; u++ {
		if _, allocated := mp.allocEnd[u]; !allocated {
			continue
		}
		if mp.retired[u] != 1 {
			t.Fatalf("unit %d retired %d times, want 1", u, mp.retired[u])
		}
	}
}
