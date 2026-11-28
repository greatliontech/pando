package tree

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// chainOf walks a branch page's sidecar chain, returning the ids
// newest-first (production accessors — the raw-walk independence
// lives in drop_test's auditWalk; this helper drives fixtures).
func chainOf(t *testing.T, tr *Tree, b []byte) []node.UnitID {
	t.Helper()
	var ids []node.UnitID
	sid, has := sidecar(tr.bb, &tr.cfg, b)
	for has {
		if len(ids) > maxSidecarWalk {
			t.Fatal("chain walk runaway")
		}
		ids = append(ids, sid)
		sb, err := tr.sidecarPage(sid)
		if err != nil {
			t.Fatal(err)
		}
		sid = node.SidecarNext(sb)
		has = sid != 0
	}
	return ids
}

// branchChains scans the whole arena for buffered branch pages that
// are REACHABLE from the tree's root (retired predecessors keep their
// bytes in the memPager, so a raw arena scan would report stale
// chains) and returns each page's chain.
func branchChains(t *testing.T, tr *Tree) map[node.UnitID][]node.UnitID {
	t.Helper()
	out := map[node.UnitID][]node.UnitID{}
	var rec func(id node.UnitID, depth int)
	rec = func(id node.UnitID, depth int) {
		if depth > maxDepth {
			t.Fatal("depth")
		}
		b := tr.r.Run(id, tr.runUnits)
		if b == nil {
			t.Fatalf("page %d unreadable", id)
		}
		if node.TypeOf(b) != tr.branch.Type() {
			return
		}
		out[id] = chainOf(t, tr, b)
		kids := []node.UnitID{tr.branch.Ptr0(&tr.cfg, b)}
		var kb []byte
		decodeSeps(tr.branch, &tr.cfg, b, &kb, func(s node.Sep) {
			kids = append(kids, s.Ptr)
		})
		for _, kid := range kids {
			rec(kid, depth+1)
		}
	}
	if tr.Root() != 0 {
		rec(tr.Root(), 0)
	}
	return out
}

// TestSidecarChainBound pins the depth clause
// (REQ-format-buffer-sidecar): under scattered churn at SpillDepth=3
// the chain forms (>= 2 pages somewhere — the fixture's vacuity
// check) and NEVER exceeds the bound, at every commit boundary.
func TestSidecarChainBound(t *testing.T) {
	const depth = 3
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: depth}
	m := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
	rng := rand.New(rand.NewPCG(0xC4A1, 9))
	deepest := 0
	for commit := 0; commit < 40; commit++ {
		for i := 0; i < 400; i++ {
			k := fmt.Appendf(nil, "c/%016x", rng.Uint64())
			if err := tr.Put(k, bytes.Repeat([]byte{0xB7}, 48)); err != nil {
				t.Fatal(err)
			}
		}
		m.commitAll()
		for id, chain := range branchChains(t, tr) {
			if len(chain) > depth {
				t.Fatalf("commit %d: branch %d carries a %d-page chain, bound %d", commit, id, len(chain), depth)
			}
			if len(chain) > deepest {
				deepest = len(chain)
			}
		}
	}
	if deepest < 2 {
		t.Fatalf("no chain formed (deepest %d) — the fixture exercises nothing", deepest)
	}
}

// TestDrainRetiresWholeChain pins the drain's disposal: when a
// chained buffer drains, EVERY chain page retires — a drain retiring
// only the head leaks the tail from reclamation.
func TestDrainRetiresWholeChain(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: 3}
	m := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
	rng := rand.New(rand.NewPCG(0xD5A1, 4))
	put := func(n int) {
		for i := 0; i < n; i++ {
			k := fmt.Appendf(nil, "d/%016x", rng.Uint64())
			if err := tr.Put(k, bytes.Repeat([]byte{0xB9}, 48)); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Build until some branch carries a full-depth chain, snapshot its
	// ids, then churn until that branch's chain has turned over (a
	// drain reset it or replaced its pages); every snapshotted page
	// must be retired by then.
	var watched []node.UnitID
	for round := 0; round < 200 && watched == nil; round++ {
		put(400)
		m.commitAll()
		for _, chain := range branchChains(t, tr) {
			if len(chain) >= 3 {
				watched = append([]node.UnitID(nil), chain...)
				break
			}
		}
	}
	if watched == nil {
		t.Fatal("no full-depth chain formed — the fixture exercises nothing")
	}
	for round := 0; round < 400; round++ {
		put(400)
		m.commitAll()
		live := map[node.UnitID]bool{}
		for _, chain := range branchChains(t, tr) {
			for _, id := range chain {
				live[id] = true
			}
		}
		allGone := true
		for _, id := range watched {
			if live[id] {
				allGone = false
				break
			}
		}
		if !allGone {
			continue
		}
		for _, id := range watched {
			if m.retired[id] == 0 {
				t.Fatalf("chain page %d left the live set without retirement — a leaked tail", id)
			}
		}
		return
	}
	t.Fatal("watched chain never turned over — the fixture exercises nothing")
}
