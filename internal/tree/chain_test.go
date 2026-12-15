package tree

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// A rejected spill must make no allocation, even on a committed chain
// whose head would need a shadow for a successful merge.
func TestOversizedPutAvoidsSpill(t *testing.T) {
	for _, size := range []int{4096, 8192} {
		for _, state := range []string{"empty", "pending", "bands", "linked", "rotted", "digest"} {
			t.Run(fmt.Sprintf("%d/%s", size, state), func(t *testing.T) {
				cfg := node.Config{PageSize: size, GroupTarget: 16, SpillDepth: 8, BufferFence: true, DrainFullest: true}
				mp := newMemPager()
				ll, bl := node.LeafInterleaved{}, node.BranchBuffered{}
				units := size / node.UnitSize
				leaf := func(key string) node.UnitID {
					id, b := mp.AllocRun(units)
					if ll.Build(&cfg, b, []node.Entry{{Key: []byte(key), Val: []byte("leaf")}}) != 1 {
						t.Fatal("build leaf")
					}
					return id
				}
				root, b := mp.AllocRun(units)
				if bl.Build(&cfg, b, []node.Sep{{Key: []byte("m"), Ptr: leaf("m")}}, leaf("a")) != 1 {
					t.Fatal("build root")
				}
				older := node.Msg{Op: opPut, Key: []byte("b"), Val: []byte("older")}
				var sid node.UnitID
				var side []byte
				if state == "linked" || state == "rotted" || state == "digest" {
					sid, side = mp.AllocRun(units)
					node.InitSidecar(&cfg, side)
					if !setSidecar(bl, &cfg, b, side, sid) || !appendMessage(bl, &cfg, b, older) ||
						!spillMessage(bl, &cfg, b, side, &node.Scratch{}, node.Msg{Op: opPut, Key: []byte("a"), Val: []byte("pending")}) {
						t.Fatal("prepare sidecar")
					}
				} else if state == "bands" {
					older.Key = []byte("z")
					if !appendMessage(bl, &cfg, b, older) || !appendMessage(bl, &cfg, b, node.Msg{Op: opPut, Key: []byte{}}) {
						t.Fatal("prepare both bands")
					}
				} else if state == "pending" && !appendMessage(bl, &cfg, b, older) {
					t.Fatal("prepare in-page run")
				}
				mp.commitAll()
				if state == "rotted" {
					side[size-1] = 0xff // used bytes beyond the run's offset table
				} else if state == "digest" {
					mp.judgeErr = map[node.UnitID]error{sid: fmt.Errorf("%w: injected", node.ErrDigest)}
				}
				next := mp.next
				var counts UnitCounters
				tr := NewWriter(cfg, ll, bl, root, mp, &counts)
				large := bytes.Repeat([]byte{0xc3}, size)
				if state == "bands" {
					// Leave exactly seven bytes after the put: room for the
					// empty key's record and offset, not an eight-byte link.
					const overhead = 12 + 8 + 4 + 1 + 8 + 50 + 4 + 2 + 5 + 1
					large = large[:size-overhead-7]
				}
				err := tr.Put([]byte("a"), large)
				if got := counts.Snapshot().Sidecar; got != 0 {
					t.Fatalf("allocated %d sidecar units for an impossible spill", got)
				}
				if state == "rotted" || state == "digest" {
					var want error = node.ErrStructure
					if state == "digest" {
						want = node.ErrDigest
					}
					if !errors.Is(err, node.ErrCorrupt) || !errors.Is(err, want) || mp.retired[sid] != 0 || mp.next != next+node.UnitID(units) {
						t.Fatalf("bad head: err=%v retired=%d units allocated=%d, want root shadow only", err, mp.retired[sid], mp.next-next)
					}
					if !bytes.Equal(mp.Run(tr.Root(), units), b) {
						t.Fatal("bad head reached drain before the spill refused it")
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				if state == "bands" {
					head := mp.Run(tr.Root(), units)
					if _, has := sidecar(bl, &cfg, head); has || bufferCount(bl, &cfg, head) != 2 || len(bufferAt(bl, &cfg, head, 0).Key) != 0 {
						t.Fatal("expected only the larger band to drain")
					}
				}
				if sid != 0 {
					for i := range units {
						if mp.retired[sid+node.UnitID(i)] != 1 {
							t.Fatalf("drain did not retire head unit %d exactly once", i)
						}
					}
				}
				if got, ok, err := tr.Get([]byte("a")); err != nil || !ok || !bytes.Equal(got, large) {
					t.Fatalf("oversized value: %v, %v, %d bytes", err, ok, len(got))
				}
				if got, ok, err := tr.Get(older.Key); err != nil || ok != (state != "empty") || ok && !bytes.Equal(got, older.Val) {
					t.Fatalf("earlier write: %v, %v, %q", err, ok, got)
				}
			})
		}
	}
}

// The last eight bytes of an unlinked window can hold message data.
// Arming a sidecar there must not destroy the very run being replayed.
func TestFirstSpillLinkBoundary(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: 1, BufferFence: true}
	for _, shrink := range []int{0, 7, 8} {
		t.Run(fmt.Sprint(shrink), func(t *testing.T) {
			mp := newMemPager()
			bl, ll := node.BranchBuffered{}, node.LeafInterleaved{}
			leaf, data := mp.AllocRun(1)
			if ll.Build(&cfg, data, []node.Entry{{Key: []byte("a")}}) != 1 {
				t.Fatal("build leaf")
			}
			root, page := mp.AllocRun(1)
			bl.Build(&cfg, page, nil, leaf)
			older := node.Msg{Op: opPut, Key: []byte("a"), Val: bytes.Repeat([]byte{0x55}, cfg.PageSize)}
			for !appendMessage(bl, &cfg, page, older) {
				if len(older.Val) == 0 {
					t.Fatal("no window")
				}
				older.Val = older.Val[:len(older.Val)-1]
			}
			resetBuffer(bl, &cfg, page)
			older.Val = older.Val[:len(older.Val)-shrink]
			incoming := node.Msg{Op: opPut, Key: []byte("a"), Val: []byte("later")}
			if !appendMessage(bl, &cfg, page, older) || appendMessage(bl, &cfg, page, incoming) {
				t.Fatal("prepare full window")
			}
			before, next := bytes.Clone(page), mp.next
			tr := NewWriter(cfg, ll, bl, root, mp, nil)
			ok, _, err := tr.spillAdopt(root, page, incoming)
			if err != nil || ok != (shrink == 8) {
				t.Fatalf("spill=%v, err=%v", ok, err)
			}
			if !ok {
				if !bytes.Equal(before, page) || next != mp.next {
					t.Fatal("failed replay allocated or modified the original run")
				}
				return
			}
			msgs, err := tr.collectAllMsgs(root, page)
			if err != nil || len(msgs) != 2 || !bytes.Equal(msgs[0].Val, older.Val) || !bytes.Equal(msgs[1].Val, incoming.Val) || mp.next != next+1 {
				t.Fatalf("replayed %d messages with %d new units: %v", len(msgs), mp.next-next, err)
			}
		})
	}
}

// Exercise the three outcomes when a committed head is already linked:
// replace it on merge, keep it on prepend, or leave both pages untouched
// for a drain at the depth limit.
func TestSpillCommittedHead(t *testing.T) {
	for _, tc := range []struct {
		name        string
		depth, size int
	}{
		{"merge", 1, 200},
		{"prepend", 2, 3000},
		{"drain", 1, 3000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 8192, GroupTarget: 16, SpillDepth: tc.depth}
			mp := newMemPager()
			bl := node.BranchBuffered{}
			leaf, data := mp.AllocRun(2)
			if (node.LeafInterleaved{}).Build(&cfg, data, []node.Entry{{Key: []byte("k")}}) != 1 {
				t.Fatal("build leaf")
			}
			sid, side := mp.AllocRun(2)
			node.InitSidecar(&cfg, side)
			root, page := mp.AllocRun(2)
			bl.Build(&cfg, page, nil, leaf)
			msg := func(fill byte, n int) node.Msg {
				return node.Msg{Op: opPut, Key: []byte("k"), Val: bytes.Repeat([]byte{fill}, n)}
			}
			pending, incoming := msg('b', 6000), msg('c', 3000)
			if !setSidecar(bl, &cfg, page, side, sid) || !appendMessage(bl, &cfg, page, msg('a', tc.size)) ||
				!spillMessage(bl, &cfg, page, side, &node.Scratch{}, pending) || appendMessage(bl, &cfg, page, incoming) {
				t.Fatal("prepare full window")
			}
			mp.commitAll()
			old := bytes.Clone(side)
			var counts UnitCounters
			tr := NewWriter(cfg, node.LeafInterleaved{}, bl, root, mp, &counts)
			id, buf, _, err := tr.writableNode(root)
			if err != nil {
				t.Fatal(err)
			}
			next := mp.next
			ok, _, err := tr.spillAdopt(id, buf, incoming)
			if err != nil || ok != (tc.name != "drain") || !bytes.Equal(side, old) {
				t.Fatalf("spill=%v err=%v committed head changed=%v", ok, err, !bytes.Equal(side, old))
			}
			wantRetired := 0
			if tc.name == "merge" {
				wantRetired = 1
			}
			for i := range 2 {
				if got := mp.retired[sid+node.UnitID(i)]; got != wantRetired {
					t.Fatalf("head unit %d retired %d times", i, got)
				}
			}
			got := counts.Snapshot().Sidecar
			if !ok {
				if got != 0 || mp.next != next || !bytes.Equal(buf, page) {
					t.Fatal("refusal allocated or changed the branch")
				}
				return
			}
			chain := chainOf(t, tr, buf)
			if got != 2 || mp.next != next+2 || len(chain) != tc.depth || chain[0] != next || tc.name == "prepend" && chain[1] != sid {
				t.Fatalf("chain %v, %d units, expected one new head at %d", chain, got, next)
			}
			msgs, err := tr.collectAllMsgs(id, buf)
			if err != nil || len(msgs) != 3 || !bytes.Equal(msgs[0].Val, msg('a', tc.size).Val) ||
				!bytes.Equal(msgs[1].Val, pending.Val) || !bytes.Equal(msgs[2].Val, incoming.Val) {
				t.Fatalf("lost same-key arrival order: %d messages, %v", len(msgs), err)
			}
		})
	}
}

// A committed head may merge successfully even though its tail leads
// back to it. Retiring that head would free a still-reachable page.
func TestSpillRefusesCyclicTail(t *testing.T) {
	for _, length := range []int{1, 2} {
		t.Run(fmt.Sprint(length), func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: 3}
			mp := newMemPager()
			bl, ll := node.BranchBuffered{}, node.LeafInterleaved{}
			leaf, data := mp.AllocRun(1)
			if ll.Build(&cfg, data, []node.Entry{{Key: []byte("a")}}) != 1 {
				t.Fatal("build leaf")
			}
			root, page := mp.AllocRun(1)
			bl.Build(&cfg, page, nil, leaf)
			tr := NewWriter(cfg, ll, bl, root, mp, nil)
			for _, n := range []int{2000, 2055} {
				if err := tr.Put([]byte("a"), bytes.Repeat([]byte{1}, n)); err != nil {
					t.Fatal(err)
				}
			}
			sid, linked := sidecar(bl, &cfg, page)
			if !linked {
				t.Fatal("missing initial spill")
			}
			tail := mp.Run(sid, 1)
			if length == 2 {
				next, older := mp.AllocRun(1)
				node.InitSidecar(&cfg, older)
				node.SetSidecarNext(tail, next)
				tail = older
			}
			mp.commitAll()
			node.SetSidecarNext(tail, sid)
			tr = NewWriter(cfg, ll, bl, root, mp, nil)
			err := tr.Put([]byte("a"), bytes.Repeat([]byte{2}, 2001))
			if !errors.Is(err, node.ErrStructure) || mp.retired[sid] != 0 {
				t.Fatalf("cyclic tail: err=%v, retired head %d times", err, mp.retired[sid])
			}
		})
	}
}

// The complete inherited chain must be valid before a replacement
// takes ownership or a drain retires even its first unit.
func TestInheritedChain(t *testing.T) {
	for _, fault := range []string{"none", "depth", "overlap", "offset", "digest"} {
		t.Run(fault, func(t *testing.T) {
			cfg := node.Config{PageSize: 8192, GroupTarget: 16, SpillDepth: 3}
			mp := newMemPager()
			bl, ll := node.BranchBuffered{}, node.LeafInterleaved{}
			leaf, data := mp.AllocRun(2)
			if ll.Build(&cfg, data, []node.Entry{{Key: []byte("a")}}) != 1 {
				t.Fatal("build leaf")
			}
			root, page := mp.AllocRun(2)
			bl.Build(&cfg, page, nil, leaf)
			sid, head := mp.AllocRun(2)
			node.InitSidecar(&cfg, head)
			if !setSidecar(bl, &cfg, page, head, sid) ||
				!appendMessage(bl, &cfg, page, node.Msg{Op: opPut, Key: []byte("a"), Val: make([]byte, 6000)}) {
				t.Fatal("prepare branch")
			}
			// A single allocation lets the fake mapping expose two
			// individually valid frames even if they overlap by a unit.
			mid, _ := mp.AllocRun(4)
			last := mid + 2
			if fault == "overlap" {
				last--
			}
			middle, tail := mp.Run(mid, 2), mp.Run(last, 2)
			node.InitSidecar(&cfg, middle)
			node.InitSidecar(&cfg, tail)
			node.SetSidecarNext(head, mid)
			node.SetSidecarNext(middle, last)
			mp.commitAll()
			tr := NewWriter(cfg, ll, bl, root, mp, nil)
			if fault == "digest" {
				// Fail after the branch shadow's ownership check:
				// the spill must reverify the inherited frames.
				nid, _, _, err := tr.writableNode(root)
				if err != nil {
					t.Fatal(err)
				}
				tr.SetRoot(nid, true, 2)
			}
			switch fault {
			case "depth":
				tr.cfg.SpillDepth = 2
			case "offset":
				// Two valid equal-sized records, the table aliases the first.
				copy(tail[20:], []byte{1, 1, 0, 0, 0, 'a', 1, 1, 0, 0, 0, 'b'})
				copy(tail[len(tail)-8:], []byte{0, 0, 0, 0, 2, 0, 12, 0})
			case "digest":
				mp.judgeErr = map[node.UnitID]error{last: fmt.Errorf("%w: injected", node.ErrDigest)}
			}
			err := tr.Put([]byte("a"), make([]byte, 3000))
			if fault == "none" {
				if err != nil {
					t.Fatal(err)
				}
				chain := chainOf(t, tr, mp.Run(tr.Root(), 2))
				if len(chain) != 3 || chain[0] == sid || chain[1] != mid || chain[2] != last || mp.retired[sid] != 1 {
					t.Fatalf("replacement lost tail: %v", chain)
				}
				auditConservation(t, tr, mp)
				return
			}
			var want error = node.ErrStructure
			if fault == "digest" {
				want = node.ErrDigest
			}
			if !errors.Is(err, want) {
				t.Fatalf("replacement: %v, want %v", err, want)
			}
			if err := tr.retireChain(tr.Root(), sid); !errors.Is(err, want) {
				t.Fatalf("retirement: %v, want %v", err, want)
			}
			for id := sid; id < mid+4; id++ {
				if mp.retired[id] != 0 {
					t.Fatalf("retired unit %d from malformed chain", id)
				}
			}
			if fault == "overlap" {
				tr = NewWriter(cfg, ll, bl, root, mp, nil)
				if err := tr.DeleteRange(nil, nil); !errors.Is(err, node.ErrStructure) || mp.retired[last] > 1 {
					t.Fatalf("whole-tree delete: err=%v shared unit retired %d times", err, mp.retired[last])
				}
			}
		})
	}
}

// A tail may look like an empty sidecar while occupying the last
// unit of the branch being shadowed. Its header lies inside a value.
func TestSidecarOverlapsBranch(t *testing.T) {
	cfg := node.Config{PageSize: 8192, GroupTarget: 16, SpillDepth: 3}
	mp := newMemPager()
	bl, ll := node.BranchBuffered{}, node.LeafInterleaved{}
	leaf, data := mp.AllocRun(2)
	if ll.Build(&cfg, data, []node.Entry{{Key: []byte("a")}}) != 1 {
		t.Fatal("build leaf")
	}
	root, storage := mp.AllocRun(3)
	page := storage[:cfg.PageSize]
	bl.Build(&cfg, page, nil, leaf)
	sid, head := mp.AllocRun(2)
	node.InitSidecar(&cfg, head)
	if !setSidecar(bl, &cfg, page, head, sid) ||
		!appendMessage(bl, &cfg, page, node.Msg{Op: opPut, Key: []byte("a"), Val: make([]byte, 6000)}) {
		t.Fatal("prepare branch")
	}
	tail := storage[node.UnitSize:]
	tail[0] = node.PageBufferSidecar
	clear(tail[len(tail)-4:])
	if err := node.ValidateSidecarMessages(&cfg, tail, nil); err != nil {
		t.Fatal(err)
	}
	if err := bl.Validate(&cfg, page); err != nil {
		t.Fatal(err)
	}
	mp.commitAll()
	node.SetSidecarNext(head, root+1)
	tr := NewWriter(cfg, ll, bl, root, mp, nil)
	if err := tr.Put([]byte("a"), make([]byte, 3000)); !errors.Is(err, node.ErrStructure) || mp.retired[root+1] != 0 {
		t.Fatalf("branch overlaps its tail: err=%v shared unit retired %d times", err, mp.retired[root+1])
	}
}

func copyRun(v runView) ([]node.Msg, error) {
	out := make([]node.Msg, v.Len())
	for i := range out {
		m, err := v.At(i)
		if err != nil {
			return nil, err
		}
		out[i] = node.Msg{Op: m.Op, Key: bytes.Clone(m.Key), Val: bytes.Clone(m.Val)}
	}
	return out, nil
}

func (t *Tree) collectAllMsgs(id node.UnitID, buf []byte) ([]node.Msg, error) {
	v, err := t.bufferedRunInto(id, buf, nil)
	if err != nil {
		return nil, err
	}
	return copyRun(v)
}

// chainOf walks a branch page's sidecar chain, returning the ids
// newest-first (production accessors — the raw-walk independence
// lives in drop_test's auditWalk; this helper drives fixtures).
func chainOf(t *testing.T, tr *Tree, b []byte) []node.UnitID {
	t.Helper()
	var ids []node.UnitID
	sid, has := sidecar(tr.bb, &tr.cfg, b)
	for has {
		if len(ids) > node.MaxSpillDepth+1 {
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
