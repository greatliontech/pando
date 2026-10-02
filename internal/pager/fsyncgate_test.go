package pager

import (
	"bytes"
	"errors"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// TestFailedBarrierFaultsAnchoredEngine pins REQ-format-failed-barrier
// in anchored sync: a checkpoint's data barrier fails and drops every
// unsynced page from the writeback set. From then on every commit
// and checkpoint refuses with ErrFaulted, Close reports it, and
// recovery — after power loss, and after a same-boot reopen alike —
// lands on the last RETURNED checkpoint's state with every older
// generation intact. A retried checkpoint that returned success
// would have sealed a state the platter never held.
func TestFailedBarrierFaultsAnchoredEngine(t *testing.T) {
	for _, sameBoot := range []bool{false, true} {
		t.Run(map[bool]string{false: "power-loss", true: "same-boot"}[sameBoot], func(t *testing.T) {
			v := newMemVFS()
			p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 4096, MaxSize: 1 << 24, VFS: v, Anchored: true})
			if err != nil {
				t.Fatal(err)
			}
			genRoots := map[node.UnitID]int{}
			for gen := 1; gen <= 2; gen++ {
				root, err := commitGen(t, p, gen)
				if err != nil {
					t.Fatal(err)
				}
				genRoots[root] = gen
			}
			if err := p.Checkpoint(); err != nil { // the anchor: gen 2
				t.Fatal(err)
			}
			root3, err := commitGen(t, p, 3)
			if err != nil {
				t.Fatal(err)
			}
			genRoots[root3] = 3
			v.failSyncs = 1
			if err := p.Checkpoint(); !errors.Is(err, ErrFaulted) {
				t.Fatalf("checkpoint under the fault = %v, want ErrFaulted", err)
			}
			// Healed or not, the engine stays refused: a retry cannot
			// vouch for the dropped pages.
			if err := p.Checkpoint(); !errors.Is(err, ErrFaulted) {
				t.Fatalf("retried checkpoint = %v, want ErrFaulted", err)
			}
			if _, err := commitGen(t, p, 4); !errors.Is(err, ErrFaulted) {
				t.Fatalf("commit after the fault = %v, want ErrFaulted", err)
			}
			if err := p.Close(); !errors.Is(err, ErrFaulted) {
				t.Fatalf("close after the fault = %v, want ErrFaulted", err)
			}
			nv := v
			if !sameBoot {
				nv = v.reboot()
			}
			p2, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 4096, MaxSize: 1 << 24, VFS: nv, Anchored: true})
			if err != nil {
				t.Fatalf("recovery failed: %v", err)
			}
			defer p2.Close()
			if gen := checkState(t, p2, genRoots); gen != 2 {
				t.Fatalf("recovered gen %d, want the last returned checkpoint's 2", gen)
			}
			if err := p2.Faulted(); err != nil {
				t.Fatalf("reopened engine still faulted: %v", err)
			}
		})
	}
}

// TestOpenWritesAdoptedSlotBack pins REQ-format-adopted-meta in
// every-commit sync: a commit's slot barrier fails after its data
// barrier returned, so the page cache holds a meta the platter never
// received; the process ends and the engine reopens in the same boot,
// adopting that slot. The next commit reuses the units that state
// freed — units the platter's newest meta still references — and
// power fails after that commit's data barrier and before its slot
// barrier. Recovery must be the adopted state, which the reopen made
// durable, with its pages intact; without the write-back it would be
// the platter's older meta over pages the reuse overwrote. The crash
// point is measured on a golden run of the same scenario (the commit's
// operation count minus the slot write and its barrier), and the reuse
// is asserted on the platter, so neither a miscount nor a placement
// that did not reuse can pass as the scenario.
func TestOpenWritesAdoptedSlotBack(t *testing.T) {
	// The golden run learns how many operations gen 4's commit costs.
	delta := adoptedSlotScenario(t, -1)
	if delta < 4 {
		t.Fatalf("gen 4's commit took %d operations; the scenario needs at least two page writes, a barrier, and a slot write", delta)
	}
	adoptedSlotScenario(t, delta-2)
}

// adoptedSlotScenario runs the scenario; crashOffset < 0 runs it to
// completion and returns gen 4's commit operation count, otherwise
// the crash lands crashOffset operations into gen 4's commit and the
// recovery is verified.
func adoptedSlotScenario(t *testing.T, crashOffset int) int {
	t.Helper()
	v := newMemVFS()
	open := func(v *memVFS) *Pager {
		t.Helper()
		p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 4096, MaxSize: 1 << 24, VFS: v})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	p := open(v)
	root1, err := commitGen(t, p, 1)
	if err != nil {
		t.Fatal(err)
	}
	root2, err := commitGen(t, p, 2)
	if err != nil {
		t.Fatal(err)
	}
	// Gen 3 retires gen 2's pages and writes its own; its data barrier
	// returns, its slot barrier fails and drops the slot page.
	p.Retire(root2, root2+1)
	id, buf := p.AllocRun(2)
	copy(buf[:p.UnitSize()], payload(p.UnitSize(), 3, 0))
	copy(buf[p.UnitSize():], payload(p.UnitSize(), 3, 1))
	v.skipSyncs, v.failSyncs = 1, 1
	if err := p.Commit(id); err == nil {
		t.Fatal("the slot barrier did not fail under the fault")
	}
	p.Abort()
	p.Close()
	// The same boot: the page cache is intact, the platter holds gens
	// 1 and 2. The reopen adopts the cached gen-3 slot.
	p = open(v)
	root3 := p.Root()
	if root3 != id {
		t.Fatalf("reopen adopted root %d, want the cached gen-3 root %d", root3, id)
	}
	// The next commit reuses gen 2's retired run.
	id4, buf4 := p.AllocRun(2)
	if id4 != root2 {
		t.Fatalf("gen 4 placed at %d, want gen 2's retired run %d", id4, root2)
	}
	copy(buf4[:p.UnitSize()], payload(p.UnitSize(), 4, 0))
	copy(buf4[p.UnitSize():], payload(p.UnitSize(), 4, 1))
	before := v.ops
	if crashOffset < 0 {
		if err := p.Commit(id4); err != nil {
			t.Fatal(err)
		}
		p.Close()
		return v.ops - before
	}
	v.crashAt = before + crashOffset
	if err := p.Commit(id4); err == nil {
		t.Fatal("the crash did not land inside the commit")
	}
	nv := v.reboot()
	p = open(nv)
	defer p.Close()
	if got := p.Root(); got != root3 {
		t.Fatalf("recovered root %d, want the reopened gen-3 root %d (gen 1 at %d, gen 2 at %d)", got, root3, root1, root2)
	}
	for idx := 0; idx < 2; idx++ {
		if got := p.Unit(root3 + node.UnitID(idx)); !bytes.Equal(got, payload(p.UnitSize(), 3, idx)) {
			t.Fatalf("gen 3 page %d altered after recovery", idx)
		}
	}
	// The scenario really happened: gen 4's data barrier returned over
	// gen 2's run, so the platter holds gen 4's payload there — the
	// pages a recovery on the platter's older meta would have served.
	for idx := 0; idx < 2; idx++ {
		if got := p.Unit(root2 + node.UnitID(idx)); !bytes.Equal(got, payload(p.UnitSize(), 4, idx)) {
			t.Fatalf("gen 2's run does not hold gen 4's payload at page %d: the crash landed before gen 4's data barrier", idx)
		}
	}
	return 0
}

// TestFailedSlotBarrierFaultsEveryCommitEngine pins
// REQ-format-failed-barrier's every-commit arm: a commit's data
// barrier returns and its slot barrier fails. The engine refuses every
// further commit and Close reports the fault — the aborted batch's
// successor would reuse the same units, and a same-boot reopen
// adopting the cached, evictable slot over them would be the
// corruption. Recovery after power loss is the platter's newest state;
// after a same-boot reopen it is the cached slot's state, made durable
// by the write-back, with its pages intact.
func TestFailedSlotBarrierFaultsEveryCommitEngine(t *testing.T) {
	for _, sameBoot := range []bool{false, true} {
		t.Run(map[bool]string{false: "power-loss", true: "same-boot"}[sameBoot], func(t *testing.T) {
			v := newMemVFS()
			p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 4096, MaxSize: 1 << 24, VFS: v})
			if err != nil {
				t.Fatal(err)
			}
			genRoots := map[node.UnitID]int{}
			for gen := 1; gen <= 2; gen++ {
				root, err := commitGen(t, p, gen)
				if err != nil {
					t.Fatal(err)
				}
				genRoots[root] = gen
			}
			id, buf := p.AllocRun(2)
			copy(buf[:p.UnitSize()], payload(p.UnitSize(), 3, 0))
			copy(buf[p.UnitSize():], payload(p.UnitSize(), 3, 1))
			v.skipSyncs, v.failSyncs = 1, 1
			if err := p.Commit(id); !errors.Is(err, ErrFaulted) {
				t.Fatalf("commit with a failed slot barrier = %v, want ErrFaulted", err)
			}
			genRoots[id] = 3
			p.Abort()
			if _, err := commitGen(t, p, 4); !errors.Is(err, ErrFaulted) {
				t.Fatalf("commit after the fault = %v, want ErrFaulted", err)
			}
			if err := p.Close(); !errors.Is(err, ErrFaulted) {
				t.Fatalf("close after the fault = %v, want ErrFaulted", err)
			}
			nv, want := v.reboot(), 2
			if sameBoot {
				nv, want = v, 3
			}
			p2, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 4096, MaxSize: 1 << 24, VFS: nv})
			if err != nil {
				t.Fatalf("recovery failed: %v", err)
			}
			defer p2.Close()
			if gen := checkState(t, p2, genRoots); gen != want {
				t.Fatalf("recovered gen %d, want %d", gen, want)
			}
			if err := p2.Faulted(); err != nil {
				t.Fatalf("reopened engine still faulted: %v", err)
			}
		})
	}
}
