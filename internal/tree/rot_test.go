package tree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// The tree's readers over rotten pages: every read, cursor step and
// seek over a tree whose committed pages rot answers with a verdict
// or an honest miss, never a panic and never a valid wrong position.

// rotTree builds a committed tree of n keys under the layout case —
// a buffered branch when buffered is set, with sidecar chains when
// chained is — and returns the pager it lives in with a reader over
// it. The sidecar-free buffered tree is the one whose merge cursor
// reads the in-page runs directly; a chained tree reads merged views.
func rotTree(t *testing.T, lc layoutCase, buffered, chained bool, n int) (*memPager, *Tree) {
	t.Helper()
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	br := lc.branch
	if buffered {
		cfg.BufferFence = true
		if chained {
			cfg.SpillDepth = 2
		}
		br = node.BranchBuffered{}
	}
	m := newMemPager()
	tr := NewWriter(cfg, lc.leaf, br, 0, m, nil)
	for i := 0; i < n; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("k%06d", i*3)), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if buffered {
		// Every branch's run holds messages, so a rot on the run's
		// first bytes meets a message the merge cursor reads.
		bb := node.BranchBuffered{}
		for id := node.UnitID(1); id < m.next; id++ {
			if page := m.arenaAt(id); node.TypeOf(page) == bb.Type() {
				for i := 0; i < 3; i++ {
					appendMessage(bb, &cfg, page, node.Msg{Op: opPut, Key: []byte(fmt.Sprintf("k%06d", i*3+1)), Val: []byte("m")})
				}
			}
		}
	}
	m.commitAll()
	return m, NewReader(cfg, lc.leaf, br, tr.Root(), m)
}

// driveReaders runs every reader over the tree — point reads, a
// forward and a backward scan, seeks both ways. A reader over rotten
// bytes answers a verdict, an honest miss, or content that parses
// but is wrong (the once-per-version verification's accepted
// exposure); what it never does is report a valid position beside a
// verdict, or panic.
func driveReaders(t *testing.T, rd *Tree) {
	for _, k := range [][]byte{[]byte("k000000"), []byte("k003000"), []byte("k005997"), []byte("zzz")} {
		rd.Get(k)
	}
	// A fresh cursor per reader: a verdict is sticky, and one cursor
	// would leave every later reader of the trial undriven. A valid
	// position never coexists with a verdict, and none follows one.
	check := func(c *Cursor) {
		if c.Valid() && c.Err() != nil {
			t.Fatalf("a valid position at %q beside the verdict %v", c.Key(), c.Err())
		}
	}
	c := rd.Cursor()
	for ok, i := c.First(), 0; ok && c.Valid() && i < 300; ok, i = c.Next(), i+1 {
		check(c)
	}
	check(c)
	c = rd.Cursor()
	for ok, i := c.Last(), 0; ok && c.Valid() && i < 300; ok, i = c.Prev(), i+1 {
		check(c)
	}
	check(c)
	for _, k := range [][]byte{[]byte("k001500"), []byte("k004501"), []byte("a"), []byte("zzz")} {
		c = rd.Cursor()
		c.SeekGE(k)
		check(c)
		c.Next()
		check(c)
		c = rd.Cursor()
		c.SeekLT(k)
		check(c)
		c.Prev()
		check(c)
	}
}

// TestTreeReadersSurviveRot rots random bytes of random committed
// pages — branch pages, headers, tables and the buffered window
// weighted — and drives every reader over the result.
func TestTreeReadersSurviveRot(t *testing.T) {
	for _, lc := range layoutCases() {
		for _, v := range []struct {
			name              string
			buffered, chained bool
		}{{"", false, false}, {"/buffered", true, false}, {"/chained", true, true}} {
			name := lc.name + v.name
			t.Run(name, func(t *testing.T) {
				m, rd := rotTree(t, lc, v.buffered, v.chained, 4000)
				r := rand.New(rand.NewPCG(7, uint64(len(name))))
				// Branch pages are few and route everything: half the
				// trials rot one of them.
				var branches []node.UnitID
				for id := node.UnitID(1); id < m.next; id++ {
					if typ := node.TypeOf(m.arenaAt(id)); typ == rd.branch.Type() {
						branches = append(branches, id)
					}
				}
				pages := int(m.next) - 1
				saved := make([]byte, 4096)
				for trial := 0; trial < 120; trial++ {
					id := node.UnitID(1 + r.IntN(pages))
					if trial%2 == 0 && len(branches) > 0 {
						id = branches[r.IntN(len(branches))]
					}
					page := m.arenaAt(id)
					copy(saved, page)
					for k, n := 0, 1+r.IntN(4); k < n; k++ {
						var off int
						switch r.IntN(4) {
						case 0:
							off = r.IntN(64)
						case 1:
							off = 4095 - r.IntN(64)
						case 2:
							// A buffered branch's run begins at the data
							// end: its first messages' headers lie there.
							if de := int(page[6]) | int(page[7])<<8; de >= 12 && de < 4095-64 {
								off = de + r.IntN(64)
							} else {
								off = r.IntN(4096)
							}
						default:
							off = r.IntN(4096)
						}
						page[off] = byte(r.IntN(256))
					}
					func() {
						defer func() {
							if p := recover(); p != nil {
								t.Fatalf("trial %d page %d: a reader panicked on rotten bytes: %v\n%s", trial, id, p, debug.Stack())
							}
						}()
						driveReaders(t, rd)
					}()
					copy(page, saved)
				}
			})
		}
	}
}

// TestMergeCursorAnswersARottedMessageWithAVerdict pins the merge
// cursor's read of a buffered run on a committed page: a message
// whose length rotted past its run fails the cursor with the
// structure's verdict, never a panic.
func TestMergeCursorAnswersARottedMessageWithAVerdict(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	mb := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mb, nil)
	for i := 0; i < 4000; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	rootBuf := mb.arenaAt(tr.root)
	bb := node.BranchBuffered{}
	if node.TypeOf(rootBuf) != bb.Type() {
		t.Fatal("harness: root not a buffered branch")
	}
	resetBuffer(bb, &tr.cfg, rootBuf)
	for i := 0; i < 3; i++ {
		if !appendMessage(bb, &tr.cfg, rootBuf, node.Msg{Op: opPut, Key: []byte(fmt.Sprintf("m%d", i)), Val: []byte("x")}) {
			t.Fatal("harness: append refused")
		}
	}
	tr.gen++
	at := bytes.Index(rootBuf, []byte("m0"))
	if at < 5 {
		t.Fatal("harness: the message was not found on the page")
	}
	rootBuf[at-4], rootBuf[at-3] = 0xFF, 0xFF // the message's KLen
	c := tr.Cursor()
	for ok := c.First(); ok && c.Valid(); ok = c.Next() {
	}
	if !errors.Is(c.Err(), ErrCorrupt) {
		t.Fatalf("a scan over a rotted buffered message: valid=%v err=%v, want ErrCorrupt", c.Valid(), c.Err())
	}
}

// TestCursorStopsOnARottedKidList pins the cursor's routing when a
// branch's children cannot be decoded: Last reports no position and
// the structure's verdict, never a valid position in a wrong leaf.
func TestCursorStopsOnARottedKidList(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	mb := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mb, nil)
	for i := 0; i < 4000; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	root := mb.arenaAt(tr.root)
	n := node.Count(root)
	if node.TypeOf(root) != (node.BranchPlain{}).Type() || n < 2 {
		t.Fatalf("harness: root type %#x with %d separators", node.TypeOf(root), n)
	}
	last := 20 + 4*(n-1) // the plain directory's last record: branchStart + 4*(n-1)
	root[last], root[last+1] = 0xFF, 0xFF
	tr.gen++
	c := tr.Cursor()
	if c.Last() || c.Valid() || !errors.Is(c.Err(), ErrCorrupt) {
		t.Fatalf("Last over a rotted kid list: valid=%v key=%q err=%v, want no position and ErrCorrupt", c.Valid(), c.Key(), c.Err())
	}
}

// TestSidecarShadowOverARottedPageIsAVerdict pins validation at the
// sidecar's shadow: a chain page whose run rotted after its
// verification is refused when a spill takes its copy, named with
// the page, never indexed by the spill.
func TestSidecarShadowOverARottedPageIsAVerdict(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: 2}
	mb := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mb, nil)
	for i := 0; i < 4000; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	rootBuf := mb.arenaAt(tr.root)
	bb := node.BranchBuffered{}
	resetBuffer(bb, &tr.cfg, rootBuf)
	sid, sideBuf := mb.AllocRun(1)
	clear(sideBuf)
	node.InitSidecar(&tr.cfg, sideBuf)
	if !setSidecar(bb, &tr.cfg, rootBuf, sideBuf, sid) {
		t.Fatal("harness: SetSidecar refused")
	}
	mb.commitAll()
	// The chain page's used bytes rotted past its table: the readers
	// bound each message they read, the writer's copy is refused.
	le := uint16(0xFFF0)
	sideBuf[4096-2], sideBuf[4096-1] = byte(le), byte(le>>8)
	tr.gen++
	_, _, err := tr.spillHeadAdopt(tr.root, rootBuf, sid, node.Msg{Op: opPut, Key: []byte("k")})
	if !errors.Is(err, ErrCorrupt) || !errors.Is(err, node.ErrStructure) {
		t.Fatalf("a spill's shadow of a rotted sidecar = %v, want ErrCorrupt carrying ErrStructure", err)
	}
	if !strings.Contains(err.Error(), fmt.Sprintf("page %d:", sid)) {
		t.Fatalf("the verdict does not name the committed chain page %d: %v", sid, err)
	}
}

// TestSidecarShadowRefusesAForeignType pins the spill's shadow over a
// chain page that is not one — the branch's link stomped to a page of
// another type (checksums off: the type byte is the only guard) —
// refused as corrupt before any allocation, as writableNode refuses a
// foreign node page.
func TestSidecarShadowRefusesAForeignType(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: 2}
	for _, tc := range []struct {
		name string
		typ  byte
	}{
		{"unknown byte", 0x7f},
		{"leaf", node.PageLeafInterleaved},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mb := newMemPager()
			tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mb, nil)
			for i := 0; i < 4000; i++ {
				if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), []byte("v")); err != nil {
					t.Fatal(err)
				}
			}
			rootBuf := mb.arenaAt(tr.root)
			bb := node.BranchBuffered{}
			resetBuffer(bb, &tr.cfg, rootBuf)
			sid, sideBuf := mb.AllocRun(1)
			clear(sideBuf)
			node.InitSidecar(&tr.cfg, sideBuf)
			if !setSidecar(bb, &tr.cfg, rootBuf, sideBuf, sid) {
				t.Fatal("harness: SetSidecar refused")
			}
			mb.commitAll()
			sideBuf[0] = tc.typ
			tr.gen++
			next := mb.next
			_, _, err := tr.spillHeadAdopt(tr.root, rootBuf, sid, node.Msg{Op: opPut, Key: []byte("k")})
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("a spill's shadow of a page typed %#x = %v, want ErrCorrupt", tc.typ, err)
			}
			if mb.next != next {
				t.Fatalf("the refused shadow allocated: next unit %d, was %d", mb.next, next)
			}
		})
	}
}

// TestAChainLinkedAtUnitZeroIsRefused pins the one chain walk's
// answer to a branch whose sidecar flag is set with no page behind
// it — the head id field zero: a malformed BRANCH, named as such. A
// walk that retires by the chain (the drop) is refused with the
// structure's verdict naming the branch and the link; a walk with an
// unreadable hook (the scrub) is handed the branch's id with that
// verdict — never unit 0, which names nothing — and continues past
// the branch, except at the root, whose own structure refusing fails
// the walk with the verdict (nothing under it is reached); and a
// walk's visit hook sees a chain page's id before its read, the
// read's outcome notwithstanding.
func TestAChainLinkedAtUnitZeroIsRefused(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: 2}
	build := func(t *testing.T) (*memPager, *Tree, int) {
		mb := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mb, nil)
		for i := 0; i < 4000; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), []byte("v")); err != nil {
				t.Fatal(err)
			}
		}
		rootBuf := mb.arenaAt(tr.root)
		bb := node.BranchBuffered{}
		resetBuffer(bb, &tr.cfg, rootBuf)
		sid, sideBuf := mb.AllocRun(1)
		clear(sideBuf)
		node.InitSidecar(&tr.cfg, sideBuf)
		if !setSidecar(bb, &tr.cfg, rootBuf, sideBuf, sid) {
			t.Fatal("harness: SetSidecar refused")
		}
		mb.commitAll()
		// The head id field zeroed: the flag stands, the chain names
		// no page.
		var want [8]byte
		binary.LittleEndian.PutUint64(want[:], uint64(sid))
		at := bytes.Index(rootBuf, want[:])
		if at < 0 {
			t.Fatal("harness: the sidecar id field was not found")
		}
		clear(rootBuf[at : at+8])
		tr.gen++
		return mb, tr, at
	}
	t.Run("drop", func(t *testing.T) {
		_, tr, _ := build(t)
		err := tr.Drop()
		if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "linked at unit 0") || !strings.Contains(err.Error(), fmt.Sprintf("page %d:", tr.root)) {
			t.Fatalf("a drop over a chain linked at unit 0 = %v, want ErrCorrupt naming the branch %d and the link", err, tr.root)
		}
	})
	t.Run("reach-below-root", func(t *testing.T) {
		// A three-level tree, the zero head on the root's first child:
		// the walk hands the hook that child's id with the verdict
		// naming it and the link, once, and goes on — the child's own
		// children and the root's other children are reached.
		mb := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mb, nil)
		for i := 0; i < 60000; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), bytes.Repeat([]byte{'v'}, 100)); err != nil {
				t.Fatal(err)
			}
		}
		bb := node.BranchBuffered{}
		rootBuf := mb.arenaAt(tr.root)
		child := bb.Ptr0(&tr.cfg, rootBuf)
		childBuf := mb.arenaAt(child)
		if node.TypeOf(childBuf) != bb.Type() {
			t.Fatal("harness: the root's first child is not a branch; the tree is two levels deep")
		}
		resetBuffer(bb, &tr.cfg, childBuf)
		sid, sideBuf := mb.AllocRun(1)
		clear(sideBuf)
		node.InitSidecar(&tr.cfg, sideBuf)
		if !setSidecar(bb, &tr.cfg, childBuf, sideBuf, sid) {
			t.Fatal("harness: SetSidecar refused")
		}
		mb.commitAll()
		// The sound tree's frame count: every node frame and the one
		// sidecar frame.
		var sound int
		if err := tr.ScrubRecordsContext(
			nil,
			func(node.UnitID, int) error { sound++; return nil },
			func(node.UnitID, int) {}, func(node.UnitID, []byte) {}, nil); err != nil {
			t.Fatal(err)
		}
		var want [8]byte
		binary.LittleEndian.PutUint64(want[:], uint64(sid))
		at := bytes.Index(childBuf, want[:])
		if at < 0 {
			t.Fatal("harness: the sidecar id field was not found")
		}
		clear(childBuf[at : at+8])
		tr.gen++
		var handed []node.UnitID
		var frames int
		err := tr.ScrubRecordsContext(
			nil,
			func(node.UnitID, int) error { frames++; return nil },
			func(node.UnitID, int) {},
			func(node.UnitID, []byte) {},
			func(id node.UnitID, err error) bool {
				if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "linked at unit 0") || !strings.Contains(err.Error(), fmt.Sprintf("page %d:", child)) {
					t.Fatalf("the unreadable hook was handed %v, want ErrCorrupt naming the branch %d and the link", err, child)
				}
				handed = append(handed, id)
				return true
			})
		if err != nil {
			t.Fatalf("a reach over a child branch whose chain is linked at unit 0 = %v, want nil", err)
		}
		if len(handed) != 1 || handed[0] != child {
			t.Fatalf("the hook was handed %v, want the branch %d once", handed, child)
		}
		// Every frame but the unreachable sidecar's is still verified:
		// the walk went on with what parsed.
		if frames != sound-1 {
			t.Fatalf("the walk verified %d frames, want %d: every frame of the sound tree but the sidecar the zero head no longer names", frames, sound-1)
		}
	})
	t.Run("cycle", func(t *testing.T) {
		// The root's sidecar linked to itself: pairwise overlap trips on
		// the cycle's page, the page is handed to the hook, the walk goes on.
		mb, tr, at := build(t)
		rootBuf := mb.arenaAt(tr.root)
		bb := node.BranchBuffered{}
		if sid, has, err := bb.Sidecar(&tr.cfg, rootBuf); err != nil || !has || sid != 0 {
			t.Fatalf("harness: the zeroed head reads %d %v %v, want flagged at 0", sid, has, err)
		}
		// The head re-linked to a fresh sidecar whose next is itself.
		sid, sideBuf := mb.AllocRun(1)
		clear(sideBuf)
		node.InitSidecar(&tr.cfg, sideBuf)
		if !node.SetSidecarNext(sideBuf, sid) {
			t.Fatal("harness: the link refused")
		}
		binary.LittleEndian.PutUint64(rootBuf[at:], uint64(sid))
		mb.commitAll()
		var handed []node.UnitID
		err := tr.ScrubRecordsContext(
			nil,
			func(node.UnitID, int) error { return nil },
			func(node.UnitID, int) {},
			func(node.UnitID, []byte) {},
			func(id node.UnitID, err error) bool {
				if !errors.Is(err, ErrCorrupt) || !errors.Is(err, node.ErrStructure) || !strings.Contains(err.Error(), "overlaps") {
					t.Fatalf("the unreadable hook was handed %v, want the overlap verdict", err)
				}
				handed = append(handed, id)
				return true
			})
		if err != nil {
			t.Fatalf("a reach over a sidecar cycle with a continuing hook = %v, want nil", err)
		}
		if len(handed) != 1 || handed[0] != sid {
			t.Fatalf("the hook was handed %v, want the cycle's page %d once", handed, sid)
		}
	})
	t.Run("spill-depth", func(t *testing.T) {
		// A distinct three-page chain under SpillDepth=2: the third page
		// trips the SpillDepth bound, is handed to the hook, and the walk
		// continues past the chain.
		mb, tr, at := build(t)
		rootBuf := mb.arenaAt(tr.root)
		s0, b0 := mb.AllocRun(1)
		s1, b1 := mb.AllocRun(1)
		s2, b2 := mb.AllocRun(1)
		for _, sb := range [][]byte{b0, b1, b2} {
			clear(sb)
			node.InitSidecar(&tr.cfg, sb)
		}
		if !node.SetSidecarNext(b0, s1) || !node.SetSidecarNext(b1, s2) {
			t.Fatal("harness: chain link refused")
		}
		binary.LittleEndian.PutUint64(rootBuf[at:], uint64(s0))
		mb.commitAll()
		var handed []node.UnitID
		err := tr.ScrubRecordsContext(
			nil,
			func(node.UnitID, int) error { return nil },
			func(node.UnitID, int) {},
			func(node.UnitID, []byte) {},
			func(id node.UnitID, err error) bool {
				if !errors.Is(err, ErrCorrupt) || !errors.Is(err, node.ErrStructure) || !strings.Contains(err.Error(), "exceeds depth 2") {
					t.Fatalf("the unreadable hook was handed %v, want SpillDepth verdict", err)
				}
				handed = append(handed, id)
				return true
			})
		if err != nil {
			t.Fatalf("a reach over an over-depth chain with a continuing hook = %v, want nil", err)
		}
		if len(handed) != 1 || handed[0] != s2 {
			t.Fatalf("the hook was handed %v, want the excess page %d once", handed, s2)
		}
	})
	t.Run("reach-at-root", func(t *testing.T) {
		// The malformed branch is the ROOT here: the walk fails with
		// the verdict naming it, the hook — a non-root page's — never
		// handed anything.
		_, tr, _ := build(t)
		var handed []node.UnitID
		err := tr.ScrubRecordsContext(
			nil,
			func(node.UnitID, int) error { return nil },
			func(node.UnitID, int) {},
			func(node.UnitID, []byte) {},
			func(id node.UnitID, err error) bool {
				handed = append(handed, id)
				return true
			})
		if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "linked at unit 0") || !strings.Contains(err.Error(), fmt.Sprintf("page %d:", tr.root)) {
			t.Fatalf("a reach over a root whose chain is linked at unit 0 = %v, want ErrCorrupt naming the root %d and the link", err, tr.root)
		}
		if len(handed) != 0 {
			t.Fatalf("the hook was handed %v, want nothing: the root's structure fails the walk", handed)
		}
	})
	t.Run("visit-before-read", func(t *testing.T) {
		// A chain whose second page cannot be read: the visit hook
		// sees its id before the read fails, the unreadable hook ends
		// the chain, the walk returns nil.
		mb, tr, _ := build(t)
		sid, sideBuf := mb.AllocRun(1)
		clear(sideBuf)
		node.InitSidecar(&tr.cfg, sideBuf)
		const beyond = node.UnitID(1 << 40)
		if !node.SetSidecarNext(sideBuf, beyond) {
			t.Fatal("harness: the link refused")
		}
		mb.commitAll()
		var visited []node.UnitID
		err := tr.walkChain(sid, chainHooks{
			visit:      func(id node.UnitID) { visited = append(visited, id) },
			page:       func(node.UnitID, []byte) bool { return true },
			unreadable: func(id node.UnitID, err error) bool { return id == beyond && errors.Is(err, ErrCorrupt) },
		})
		if err != nil {
			t.Fatalf("a chain ending at an unreadable page with a continuing hook = %v, want nil", err)
		}
		if len(visited) != 2 || visited[0] != sid || visited[1] != beyond {
			t.Fatalf("visited %v, want the head and then the unreadable page, each before its read", visited)
		}
	})
}

// TestKeyExtentRunUnitsClampsBelowTheThreshold pins the reach walks'
// unit count for a key reference whose length rotted to or below
// the inline threshold: the head alone. The wrapped subtraction
// cancels back to one unit only while the threshold is below the
// 4 KiB unit size; at a multi-unit frame — a 16 KiB node over 4 KiB
// units, its threshold above 4 KiB — it names a count no walk could
// finish.
func TestKeyExtentRunUnitsClampsBelowTheThreshold(t *testing.T) {
	tr := &Tree{inlineT: 8150}
	if raw := node.ExtentRunUnits(uint64(1) - uint64(tr.inlineT)); raw < 1<<40 {
		t.Fatalf("fixture: the unclamped count at this geometry is %d, not the wrapped count the clamp exists for", raw)
	}
	for _, l := range []uint32{0, 1, 8150} {
		if got := tr.keyExtRunUnits(node.KeyExtentRef{Page: 7, Len: l}); got != 1 {
			t.Fatalf("Len %d: %d units, want the head alone", l, got)
		}
	}
	if got := tr.keyExtRunUnits(node.KeyExtentRef{Page: 7, Len: 8150 + 4097}); got != 3 {
		t.Fatalf("a well-formed reference: %d units, want 3", got)
	}
}

// TestRetirementRefusesARottedExtentLength pins the retirement's
// bound: an extent reference whose length rotted after its
// verification — a value's to a count past the readable extent, a
// key's to or below the inline threshold — is refused as the
// structure's verdict by the write that would retire it, and the
// write returns rather than enumerating the units.
func TestRetirementRefusesARottedExtentLength(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	t.Run("value-extent-past-the-readable-extent", func(t *testing.T) {
		m := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m, nil)
		big := bytes.Repeat([]byte{'v'}, 6000) // past the inline threshold: an extent
		if err := tr.Put([]byte("k"), big); err != nil {
			t.Fatal(err)
		}
		m.commitAll()
		leaf := m.arenaAt(tr.Root())
		var head node.UnitID
		if err := (node.LeafInterleaved{}).ExtentRefs(&tr.cfg, leaf, func(node.KeyExtentRef) {}, func(ve node.ExtentRef) { head = ve.Page }); err != nil || head == 0 {
			t.Fatalf("fixture: no value extent on the leaf (err %v)", err)
		}
		at := bytes.Index(leaf, []byte{byte(head), byte(head >> 8), byte(head >> 16), byte(head >> 24), 0, 0, 0, 0})
		if at < 0 {
			t.Fatal("fixture: the reference was not found on the leaf")
		}
		leaf[at+15] = 0x40 // Len's top byte: 2^62 bytes, a run no retirement could finish
		tr.gen++
		_, err := tr.Delete([]byte("k"))
		if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "is not readable") {
			t.Fatalf("a delete retiring a value extent of a rotted length = %v, want ErrCorrupt from the readability bound", err)
		}
	})
	t.Run("value-extent-under-a-range-delete", func(t *testing.T) {
		m := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m, nil)
		big := bytes.Repeat([]byte{'v'}, 6000)
		if err := tr.Put([]byte("k"), big); err != nil {
			t.Fatal(err)
		}
		m.commitAll()
		leaf := m.arenaAt(tr.Root())
		var head node.UnitID
		if err := (node.LeafInterleaved{}).ExtentRefs(&tr.cfg, leaf, func(node.KeyExtentRef) {}, func(ve node.ExtentRef) { head = ve.Page }); err != nil || head == 0 {
			t.Fatalf("fixture: no value extent on the leaf (err %v)", err)
		}
		at := bytes.Index(leaf, []byte{byte(head), byte(head >> 8), byte(head >> 16), byte(head >> 24), 0, 0, 0, 0})
		if at < 0 {
			t.Fatal("fixture: the reference was not found on the leaf")
		}
		leaf[at+15] = 0x40
		tr.gen++
		// The whole-tree drop retires through the visit's hooks, which
		// return nothing: the verdict parked there must still refuse
		// the range delete.
		if err := tr.DeleteRange(nil, nil); !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "is not readable") {
			t.Fatalf("a range delete retiring a value extent of a rotted length = %v, want ErrCorrupt from the readability bound", err)
		}
	})
	t.Run("value-extent-and-head-rotted-alike", func(t *testing.T) {
		m := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m, nil)
		big := bytes.Repeat([]byte{'v'}, 6000)
		if err := tr.Put([]byte("k"), big); err != nil {
			t.Fatal(err)
		}
		m.commitAll()
		leaf := m.arenaAt(tr.Root())
		var head node.UnitID
		if err := (node.LeafInterleaved{}).ExtentRefs(&tr.cfg, leaf, func(node.KeyExtentRef) {}, func(ve node.ExtentRef) { head = ve.Page }); err != nil || head == 0 {
			t.Fatalf("fixture: no value extent on the leaf (err %v)", err)
		}
		at := bytes.Index(leaf, []byte{byte(head), byte(head >> 8), byte(head >> 16), byte(head >> 24), 0, 0, 0, 0})
		if at < 0 {
			t.Fatal("fixture: the reference was not found on the leaf")
		}
		// Both the reference and the head name the top of the length's
		// range: rounded to units it wraps to no follower at all, and
		// the read must refuse rather than reslice the empty run to it.
		length := ^uint64(0)
		for i := 0; i < 8; i++ {
			leaf[at+8+i] = byte(length >> (8 * i))
			m.arenaAt(head)[16+i] = byte(length >> (8 * i))
		}
		tr.gen++
		rd := NewReader(cfg, node.LeafInterleaved{}, node.BranchPlain{}, tr.Root(), m)
		if _, _, err := rd.Get([]byte("k")); !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "past its run of") {
			t.Fatalf("a get over an extent whose head and reference rotted alike = %v, want ErrCorrupt from the run's length bound", err)
		}
	})
	t.Run("key-extent-below-the-threshold", func(t *testing.T) {
		m := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m, nil)
		long := bytes.Repeat([]byte{'q'}, 3000)
		if err := tr.Put(long, []byte("v")); err != nil {
			t.Fatal(err)
		}
		m.commitAll()
		leaf := m.arenaAt(tr.Root())
		var head node.UnitID
		if err := (node.LeafInterleaved{}).ExtentRefs(&tr.cfg, leaf, func(ke node.KeyExtentRef) { head = ke.Page }, func(node.ExtentRef) {}); err != nil || head == 0 {
			t.Fatalf("fixture: no key extent on the leaf (err %v)", err)
		}
		at := bytes.Index(leaf, []byte{byte(head), byte(head >> 8), byte(head >> 16), byte(head >> 24), 0, 0, 0, 0})
		if at < 0 {
			t.Fatal("fixture: the reference was not found on the leaf")
		}
		leaf[at+8], leaf[at+9], leaf[at+10], leaf[at+11] = 1, 0, 0, 0 // Len 1: no tail
		tr.gen++
		_, err := tr.Delete(long)
		if !errors.Is(err, ErrCorrupt) || !errors.Is(err, node.ErrStructure) {
			t.Fatalf("a delete over a key extent below the threshold = %v, want ErrCorrupt carrying ErrStructure", err)
		}
	})
}

// TestAMalformedLeafHandsOutNoPage pins the reach walk's order over a
// leaf the verdict accepted whose extent references refuse — its
// restart count rotted past the content: the leaf is reported to the
// unreadable hook with its id and never handed to the leaf hook, and
// the walk goes on to its siblings.
func TestAMalformedLeafHandsOutNoPage(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	mb := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mb, nil)
	for i := 0; i < 2000; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), bytes.Repeat([]byte{'v'}, 100)); err != nil {
			t.Fatal(err)
		}
	}
	mb.commitAll()
	rootBuf := mb.arenaAt(tr.root)
	if node.TypeOf(rootBuf) != (node.BranchPlain{}).Type() {
		t.Fatal("harness: the root is a leaf")
	}
	leaf := node.BranchPlain{}.Ptr0(&tr.cfg, rootBuf)
	leafBuf := mb.arenaAt(leaf)
	leafBuf[4], leafBuf[5] = 0xFF, 0xFF // the restart count, past the content
	tr.gen++
	var served, handed []node.UnitID
	err := tr.ScrubRecordsContext(
		nil,
		func(node.UnitID, int) error { return nil },
		func(node.UnitID, int) {},
		func(id node.UnitID, _ []byte) { served = append(served, id) },
		func(id node.UnitID, err error) bool {
			if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), fmt.Sprintf("page %d:", leaf)) {
				t.Fatalf("the unreadable hook was handed %v, want ErrCorrupt naming the leaf %d", err, leaf)
			}
			handed = append(handed, id)
			return true
		})
	if err != nil {
		t.Fatalf("a reach over a malformed leaf with a continuing hook = %v, want nil", err)
	}
	if len(handed) != 1 || handed[0] != leaf {
		t.Fatalf("the hook was handed %v, want the leaf %d once", handed, leaf)
	}
	if len(served) < 2 {
		t.Fatalf("the leaf hook saw %d leaves, want the malformed leaf's siblings", len(served))
	}
	for _, id := range served {
		if id == leaf {
			t.Fatalf("the malformed leaf %d was handed to the leaf hook", leaf)
		}
	}

	// Also verify the non-validating ReachDedupContext path (validate == false,
	// used by SweepLeaked and CloneTo): ExtentRefs must refuse leaf BEFORE
	// leafErr sees the malformed page bytes.
	var dedupServed []node.UnitID
	derr := tr.ReachDedupContext(
		nil,
		func(node.UnitID, int) error { return nil },
		func(node.UnitID, int) error { return nil },
		func(id node.UnitID, _ []byte) error {
			dedupServed = append(dedupServed, id)
			return nil
		},
		nil,
		nil,
	)
	if !errors.Is(derr, ErrCorrupt) || !strings.Contains(derr.Error(), fmt.Sprintf("page %d:", leaf)) {
		t.Fatalf("ReachDedupContext over malformed leaf = %v, want ErrCorrupt naming leaf %d", derr, leaf)
	}
	for _, id := range dedupServed {
		if id == leaf {
			t.Fatalf("ReachDedupContext handed malformed leaf %d to leafErr", leaf)
		}
	}
}

// TestDropLenientRetiresAMalformedPageItself: a leaf the judge
// accepted but the walk cannot parse is retired itself under a
// lenient drop — its own frame is this tree's, vouched for by the
// judge — while what it named (its extents) is left to the sweep,
// reported with no units; its siblings and the root are retired as a
// strict drop retires them, and the tree is left empty.
func TestDropLenientRetiresAMalformedPageItself(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	mb := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mb, nil)
	for i := 0; i < 2000; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), bytes.Repeat([]byte{'v'}, 100)); err != nil {
			t.Fatal(err)
		}
	}
	mb.commitAll()
	rootBuf := mb.arenaAt(tr.root)
	if node.TypeOf(rootBuf) != (node.BranchPlain{}).Type() {
		t.Fatal("harness: the root is a leaf")
	}
	root := tr.root
	leaf := node.BranchPlain{}.Ptr0(&tr.cfg, rootBuf)
	leafBuf := mb.arenaAt(leaf)
	leafBuf[4], leafBuf[5] = 0xFF, 0xFF // the restart count, past the content
	tr.gen++
	before := map[node.UnitID]int{}
	for id, n := range mb.retired {
		before[id] = n
	}
	var faults []node.UnitID
	var units int
	if err := tr.DropLenient(func(id node.UnitID, u int, err error) {
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("the skip hook was handed %v, want ErrCorrupt", err)
		}
		faults = append(faults, id)
		units += u
	}); err != nil {
		t.Fatalf("a lenient drop over a malformed leaf = %v, want nil", err)
	}
	if len(faults) != 1 || faults[0] != leaf || units != 0 {
		t.Fatalf("faults %v with %d units, want the leaf %d once with no units", faults, units, leaf)
	}
	if tr.root != 0 {
		t.Fatalf("the tree's root after the lenient drop is %d, want 0", tr.root)
	}
	for _, id := range []node.UnitID{root, leaf} {
		if mb.retired[id]-before[id] != 1 {
			t.Fatalf("page %d retired %d times by the lenient drop, want once", id, mb.retired[id]-before[id])
		}
	}
}

// TestDropLenientSkipsWhatTheJudgeRejectsAndTheRoot: a frame the
// judge rejects is skipped with its run's units and everything
// beneath it, never retired, the rest of the tree retired; a root the
// judge rejects skips the whole tree with the root's units.
func TestDropLenientSkipsWhatTheJudgeRejectsAndTheRoot(t *testing.T) {
	build := func(t *testing.T) (*Tree, *memPager, node.UnitID, node.UnitID) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 16}
		mb := newMemPager()
		mb.judgeErr = map[node.UnitID]error{}
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mb, nil)
		for i := 0; i < 2000; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), bytes.Repeat([]byte{'v'}, 100)); err != nil {
				t.Fatal(err)
			}
		}
		mb.commitAll()
		rootBuf := mb.arenaAt(tr.root)
		if node.TypeOf(rootBuf) != (node.BranchPlain{}).Type() {
			t.Fatal("harness: the root is a leaf")
		}
		return tr, mb, tr.root, node.BranchPlain{}.Ptr0(&tr.cfg, rootBuf)
	}
	t.Run("leaf", func(t *testing.T) {
		tr, mb, root, leaf := build(t)
		mb.judgeErr[leaf] = fmt.Errorf("%w: injected", node.ErrDigest) // the leaf rotted after its verification
		tr.gen++
		var faults []node.UnitID
		var units int
		if err := tr.DropLenient(func(id node.UnitID, u int, err error) {
			if !errors.Is(err, node.ErrDigest) {
				t.Fatalf("the skip hook was handed %v, want the digest verdict", err)
			}
			faults = append(faults, id)
			units += u
		}); err != nil {
			t.Fatal(err)
		}
		if len(faults) != 1 || faults[0] != leaf || units != tr.runUnits {
			t.Fatalf("faults %v with %d units, want the leaf %d once with its run of %d", faults, units, leaf, tr.runUnits)
		}
		if mb.retired[leaf] != 0 || mb.retired[root] != 1 {
			t.Fatalf("retired: leaf %d times, root %d times; want the leaf never, the root once", mb.retired[leaf], mb.retired[root])
		}
	})
	t.Run("root", func(t *testing.T) {
		tr, mb, root, leaf := build(t)
		mb.judgeErr[root] = fmt.Errorf("%w: injected", node.ErrDigest)
		tr.gen++
		var faults []node.UnitID
		var units int
		if err := tr.DropLenient(func(id node.UnitID, u int, err error) {
			faults = append(faults, id)
			units += u
		}); err != nil {
			t.Fatal(err)
		}
		if len(faults) != 1 || faults[0] != root || units != tr.runUnits {
			t.Fatalf("faults %v with %d units, want the root %d once with its run", faults, units, root)
		}
		if mb.retired[root] != 0 || mb.retired[leaf] != 0 || tr.root != 0 {
			t.Fatalf("a rejected root: retired root %d leaf %d, tree root %d; want nothing retired and the tree empty", mb.retired[root], mb.retired[leaf], tr.root)
		}
	})
}

// TestDropLenientRetiresEachFrameOnceUnderACycle: a child pointer
// rotted back to the root (a cycle the judge cannot see on a store
// without checksums) is reported once as a frame reached twice, with
// no units, and every frame is retired exactly once — never again on
// the cycle's lap, never descended twice.
func TestDropLenientRetiresEachFrameOnceUnderACycle(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	mb := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mb, nil)
	for i := 0; i < 2000; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), bytes.Repeat([]byte{'v'}, 100)); err != nil {
			t.Fatal(err)
		}
	}
	mb.commitAll()
	root := tr.root
	rootBuf := mb.arenaAt(root)
	if node.TypeOf(rootBuf) != (node.BranchPlain{}).Type() {
		t.Fatal("harness: the root is a leaf")
	}
	// The root's second child pointer rotted to the root itself.
	kids, err := tr.branch.AppendChildren(&tr.cfg, rootBuf, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(kids) < 3 {
		t.Fatalf("harness: the root has %d children, want 3 or more", len(kids))
	}
	victim := kids[1]
	var want [8]byte
	binary.LittleEndian.PutUint64(want[:], uint64(victim))
	at := bytes.Index(rootBuf, want[:])
	if at < 0 {
		t.Fatal("harness: the child pointer was not found on the root")
	}
	binary.LittleEndian.PutUint64(rootBuf[at:], uint64(root))
	tr.gen++
	var faults []node.UnitID
	units := 0
	if err := tr.DropLenient(func(id node.UnitID, u int, err error) {
		if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "reached twice") {
			t.Fatalf("the skip hook was handed %v, want a frame reached twice", err)
		}
		faults = append(faults, id)
		units += u
	}); err != nil {
		t.Fatal(err)
	}
	if len(faults) != 1 || faults[0] != root || units != 0 {
		t.Fatalf("faults %v with %d units, want the root %d once as reached twice, no units", faults, units, root)
	}
	for id, n := range mb.retired {
		if n != 1 {
			t.Fatalf("page %d retired %d times, want once", id, n)
		}
	}
	if mb.retired[root] != 1 || mb.retired[kids[0]] != 1 || mb.retired[kids[2]] != 1 {
		t.Fatalf("retired: root %d, first child %d, third child %d; want each once", mb.retired[root], mb.retired[kids[0]], mb.retired[kids[2]])
	}
	if mb.retired[victim] != 0 {
		t.Fatalf("the child the rotted pointer no longer names was retired %d times, want never (the sweep's)", mb.retired[victim])
	}
}

// TestDropLenientNeverRetiresARejectedSidecar: a sidecar page the
// judge rejects is skipped with its run and never retired (the chain
// ends there), and a chain page linked back to itself is retired once
// and reported once as reached twice — the branch and its children
// retired as a strict drop retires them.
func TestDropLenientNeverRetiresARejectedSidecar(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: 2}
	build := func(t *testing.T) (*memPager, *Tree, node.UnitID) {
		mb := newMemPager()
		mb.judgeErr = map[node.UnitID]error{}
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mb, nil)
		for i := 0; i < 4000; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), []byte("v")); err != nil {
				t.Fatal(err)
			}
		}
		rootBuf := mb.arenaAt(tr.root)
		bb := node.BranchBuffered{}
		resetBuffer(bb, &tr.cfg, rootBuf)
		sid, sideBuf := mb.AllocRun(1)
		clear(sideBuf)
		node.InitSidecar(&tr.cfg, sideBuf)
		if !setSidecar(bb, &tr.cfg, rootBuf, sideBuf, sid) {
			t.Fatal("harness: SetSidecar refused")
		}
		mb.commitAll()
		tr.gen++
		return mb, tr, sid
	}
	t.Run("rejected", func(t *testing.T) {
		mb, tr, sid := build(t)
		mb.judgeErr[sid] = fmt.Errorf("%w: injected", node.ErrDigest)
		var faults []node.UnitID
		units := 0
		if err := tr.DropLenient(func(id node.UnitID, u int, err error) {
			faults = append(faults, id)
			units += u
		}); err != nil {
			t.Fatal(err)
		}
		if len(faults) != 1 || faults[0] != sid || units != tr.runUnits {
			t.Fatalf("faults %v with %d units, want the sidecar %d once with its run", faults, units, sid)
		}
		if mb.retired[sid] != 0 {
			t.Fatalf("the rejected sidecar was retired %d times, want never", mb.retired[sid])
		}
		if mb.retired[tr.Root()] != 0 && tr.root != 0 {
			t.Fatal("the tree was not emptied")
		}
	})
	t.Run("cycle", func(t *testing.T) {
		mb, tr, sid := build(t)
		if !node.SetSidecarNext(mb.arenaAt(sid), sid) {
			t.Fatal("harness: the sidecar's link could not be set")
		}
		var faults []node.UnitID
		units := 0
		if err := tr.DropLenient(func(id node.UnitID, u int, err error) {
			if !strings.Contains(err.Error(), "reached twice") {
				t.Fatalf("the skip hook was handed %v, want a frame reached twice", err)
			}
			faults = append(faults, id)
			units += u
		}); err != nil {
			t.Fatal(err)
		}
		if len(faults) != 1 || faults[0] != sid || units != 0 {
			t.Fatalf("faults %v with %d units, want the sidecar %d once as reached twice, no units", faults, units, sid)
		}
		if mb.retired[sid] != 1 {
			t.Fatalf("the self-linked sidecar was retired %d times, want once", mb.retired[sid])
		}
	})
}

// TestDropLenientReportsARejectedFrameOnce: two child pointers at one
// rejected frame — the second rotted onto it — report the frame once
// with its run, never twice.
func TestDropLenientReportsARejectedFrameOnce(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	mb := newMemPager()
	mb.judgeErr = map[node.UnitID]error{}
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mb, nil)
	for i := 0; i < 2000; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), bytes.Repeat([]byte{'v'}, 100)); err != nil {
			t.Fatal(err)
		}
	}
	mb.commitAll()
	rootBuf := mb.arenaAt(tr.root)
	kids, err := tr.branch.AppendChildren(&tr.cfg, rootBuf, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(kids) < 3 {
		t.Fatalf("harness: the root has %d children, want 3 or more", len(kids))
	}
	var want [8]byte
	binary.LittleEndian.PutUint64(want[:], uint64(kids[2]))
	at := bytes.Index(rootBuf, want[:])
	if at < 0 {
		t.Fatal("harness: the child pointer was not found on the root")
	}
	binary.LittleEndian.PutUint64(rootBuf[at:], uint64(kids[1]))
	mb.judgeErr[kids[1]] = fmt.Errorf("%w: injected", node.ErrDigest)
	tr.gen++
	var faults []node.UnitID
	units := 0
	if err := tr.DropLenient(func(id node.UnitID, u int, err error) {
		faults = append(faults, id)
		units += u
	}); err != nil {
		t.Fatal(err)
	}
	if len(faults) != 1 || faults[0] != kids[1] || units != tr.runUnits {
		t.Fatalf("faults %v with %d units, want the rejected frame %d once with its run", faults, units, kids[1])
	}
}

// TestDropLenientHighUint64CorruptPointers: child pointers corrupted to
// the top 32 Ki-unit region of uint64 (0xFFFF_FFFF_FFFF_8000 and
// duplicate all-0xFF 0xFFFF_FFFF_FFFF_FFFF) terminate immediately and
// report each distinct unreadable frame once.
func TestDropLenientHighUint64CorruptPointers(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	mb := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mb, nil)
	for i := 0; i < 2000; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), bytes.Repeat([]byte{'v'}, 100)); err != nil {
			t.Fatal(err)
		}
	}
	mb.commitAll()
	rootBuf := mb.arenaAt(tr.root)
	kids, err := tr.branch.AppendChildren(&tr.cfg, rootBuf, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(kids) < 4 {
		t.Fatalf("harness: root has %d children, want >= 4", len(kids))
	}
	const topRegStart = ^node.UnitID(0) - node.UnitID(unitRegionBits) + 1
	const maxUnit = ^node.UnitID(0)
	tr.branch.SetChild(&tr.cfg, rootBuf, 0, topRegStart)
	tr.branch.SetChild(&tr.cfg, rootBuf, 1, maxUnit)
	tr.branch.SetChild(&tr.cfg, rootBuf, 2, maxUnit) // duplicate 0xFF..FF pointer
	tr.gen++

	var faults []node.UnitID
	units := 0
	if err := tr.DropLenient(func(id node.UnitID, u int, _ error) {
		faults = append(faults, id)
		units += u
	}); err != nil {
		t.Fatal(err)
	}
	if len(faults) != 2 || faults[0] != topRegStart || faults[1] != maxUnit || units != 2*tr.runUnits {
		t.Fatalf("faults=%v units=%d, want [%#x %#x] and %d units", faults, units, topRegStart, maxUnit, 2*tr.runUnits)
	}
}

// TestDropRefusesAUnitNamedTwice: two value extent references rotted
// onto one run (a store without checksums: the judge cannot see it)
// name the run's units twice — the strict drop refuses with the
// verdict and retires nothing twice; the lenient drop retires the run
// once and reports the second naming with no units.
func TestDropRefusesAUnitNamedTwice(t *testing.T) {
	build := func(t *testing.T) (*memPager, *Tree, node.UnitID, node.UnitID) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 16}
		mb := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mb, nil)
		big := bytes.Repeat([]byte{'v'}, 3000)
		for _, k := range []string{"a", "b"} {
			if err := tr.Put([]byte(k), big); err != nil {
				t.Fatal(err)
			}
		}
		mb.commitAll()
		leafBuf := mb.arenaAt(tr.root)
		if node.TypeOf(leafBuf) != (node.LeafInterleaved{}).Type() {
			t.Fatal("harness: the root is not a leaf")
		}
		var refs []node.ExtentRef
		if err := tr.leaf.ExtentRefs(&tr.cfg, leafBuf, func(node.KeyExtentRef) {}, func(r node.ExtentRef) { refs = append(refs, r) }); err != nil {
			t.Fatal(err)
		}
		if len(refs) != 2 || refs[0].Page == refs[1].Page {
			t.Fatalf("harness: refs %+v, want two distinct extent runs", refs)
		}
		// The second reference's page rotted to the first's.
		var want [8]byte
		binary.LittleEndian.PutUint64(want[:], uint64(refs[1].Page))
		at := bytes.Index(leafBuf, want[:])
		if at < 0 {
			t.Fatal("harness: the second reference's page was not found on the leaf")
		}
		binary.LittleEndian.PutUint64(leafBuf[at:], uint64(refs[0].Page))
		tr.gen++
		return mb, tr, refs[0].Page, refs[1].Page
	}
	t.Run("strict", func(t *testing.T) {
		mb, tr, shared, orphan := build(t)
		err := tr.Drop()
		if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "named twice") {
			t.Fatalf("a strict drop over a run named twice = %v, want the verdict", err)
		}
		if mb.retired[shared] > 1 || mb.retired[orphan] != 0 {
			t.Fatalf("retired: the shared run %d times, the orphan %d; want at most once and never", mb.retired[shared], mb.retired[orphan])
		}
	})
	t.Run("lenient", func(t *testing.T) {
		mb, tr, shared, orphan := build(t)
		var faults []node.UnitID
		units := 0
		if err := tr.DropLenient(func(id node.UnitID, u int, err error) {
			if !strings.Contains(err.Error(), "named twice") {
				t.Fatalf("the skip hook was handed %v, want a unit named twice", err)
			}
			faults = append(faults, id)
			units += u
		}); err != nil {
			t.Fatal(err)
		}
		if len(faults) != 1 || faults[0] != shared || units != 0 {
			t.Fatalf("faults %v with %d units, want the shared run's head %d once with no units", faults, units, shared)
		}
		if mb.retired[shared] != 1 || mb.retired[orphan] != 0 {
			t.Fatalf("retired: the shared run %d times, the orphan %d; want once and never", mb.retired[shared], mb.retired[orphan])
		}
	})
}

// TestDropOfATailTreeAllocatesByItsOwnSize: the retirement set of a
// drop is paged, so dropping a small tree whose pages sit at the tail
// of a large file allocates by the tree's size, never by the file's
// — a dense bitmap over the highest id would zero one bit per unit
// below it (REQ-reclaim-drop-tree's cost clause).
func TestDropOfATailTreeAllocatesByItsOwnSize(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	mb := newMemPager()
	// The small tree's pages sit past sixteen million units of file:
	// the frontier advanced, the arena below never touched.
	mb.next += 1 << 24
	small := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mb, nil)
	for i := 0; i < 50; i++ {
		if err := small.Put([]byte(fmt.Sprintf("s%06d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	mb.commitAll()
	root := small.Root()
	var ms0, ms1 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms0)
	w := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, root, mb, nil)
	if err := w.Drop(); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&ms1)
	allocated := ms1.TotalAlloc - ms0.TotalAlloc
	// A dense bitmap over sixteen million units would be 2 MiB plus
	// its growth; the paged set holds one 4 KiB block for the tail's
	// region beside the walk's own scratch.
	if allocated > 128<<10 {
		t.Fatalf("dropping a 50-key tree at the tail of a %d-unit file allocated %d bytes, want it bounded by the tree, not the file", mb.next, allocated)
	}
}

// TestUnitSetPagesByRegion pins the drop walk's retirement set: a run
// set across a region boundary lands in both regions' blocks, no bit
// aliases another region's, and an untouched region reports nothing
// — the cached block answers only for its own region.
func TestUnitSetPagesByRegion(t *testing.T) {
	var s unitSet
	const edge = node.UnitID(unitRegionBits)
	s.set(edge-8, 16) // eight units below the boundary, eight above
	for _, c := range []struct {
		id   node.UnitID
		want bool
	}{
		{edge - 9, false}, {edge - 8, true}, {edge - 1, true}, {edge, true}, {edge + 7, true}, {edge + 8, false},
		{0, false}, {7, false}, {2 * edge, false}, {2*edge - 1, false},
	} {
		if got := s.any(c.id, 1); got != c.want {
			t.Fatalf("any(%d) = %v, want %v", c.id, got, c.want)
		}
	}
	if len(s.blocks) != 2 {
		t.Fatalf("blocks allocated: %d, want the two regions the run touched", len(s.blocks))
	}
	if s.any(edge-8, 16) != true || s.any(edge+8, 4) != false || s.any(edge-12, 4) != false {
		t.Fatal("a run's answer disagrees with its units'")
	}
}

// TestBufferedMessageEncodingVerdicts verifies that both unknown Op bytes and
// Delete messages with VLen > 0 are rejected with ErrCorrupt + ErrStructure
// across in-page buffered branch runs (0x05) and linked sidecar runs (0x07)
// on ScrubRecordsContext, Get, forward/reverse/suffix-filtered Cursor walks, cold
// shadow writes (Put, spillAdopt, RelocateRange), drains, DeleteRange, and direct apply
// helpers.
func TestBufferedMessageEncodingVerdicts(t *testing.T) {
	badMsgs := []struct {
		name string
		msg  node.Msg
	}{
		{"unknown-op", node.Msg{Op: 0x99, Key: []byte("k/000025/00000002"), Val: []byte("x")}},
		{"del-with-val", node.Msg{Op: opDel, Key: []byte("k/000025/00000002"), Val: []byte("nonempty")}},
	}
	for _, bm := range badMsgs {
		for _, inSidecar := range []bool{false, true} {
			loc := "in-page"
			if inSidecar {
				loc = "sidecar"
			}
			t.Run(bm.name+"/"+loc, func(t *testing.T) {
				build := func() (*memPager, node.Config, node.UnitID, node.UnitID) {
					cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: 2, SuffixWidth: 8}
					m := newMemPager()
					tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
					for i := 0; i < 300; i++ {
						k := fmt.Sprintf("k/%06d/00000001", i)
						if err := tr.Put([]byte(k), bytes.Repeat([]byte{'v'}, 48)); err != nil {
							t.Fatal(err)
						}
					}
					bb := node.BranchBuffered{}
					rootID := tr.Root()
					rootBuf := m.arenaAt(rootID)
					if node.TypeOf(rootBuf) != bb.Type() {
						t.Fatal("fixture: root is not a buffered branch")
					}
					if _, _, err := bb.ResetBuffer(&cfg, rootBuf); err != nil {
						t.Fatal(err)
					}
					faultID := rootID
					if inSidecar {
						sid, sbuf := m.AllocRun(1)
						node.InitSidecar(&cfg, sbuf)
						if ok, err := bb.SetSidecar(&cfg, rootBuf, sbuf, sid); err != nil || !ok {
							t.Fatalf("SetSidecar: ok=%v err=%v", ok, err)
						}
						if ok, err := bb.AppendMessage(&cfg, rootBuf, bm.msg); err != nil || !ok {
							t.Fatalf("AppendMessage before spill: ok=%v err=%v", ok, err)
						}
						var sc node.Scratch
						if ok, err := bb.SpillMessage(&cfg, rootBuf, sbuf, &sc, node.Msg{
							Op:  opPut,
							Key: []byte("k/000290/00000003"),
							Val: []byte("ok"),
						}); err != nil || !ok {
							t.Fatalf("SpillMessage: ok=%v err=%v", ok, err)
						}
						faultID = sid
					} else {
						if ok, err := bb.AppendMessage(&cfg, rootBuf, bm.msg); err != nil || !ok {
							t.Fatalf("AppendMessage: ok=%v err=%v", ok, err)
						}
					}
					m.commitAll()
					return m, cfg, rootID, faultID
				}

				// 1. ScrubRecordsContext catches the invalid message and names faultID.
				m, cfg, rootID, faultID := build()
				rd := NewReader(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, rootID, m)
				var faulted []node.UnitID
				serr := rd.ScrubRecordsContext(
					nil,
					func(node.UnitID, int) error { return nil },
					func(node.UnitID, int) {},
					nil,
					func(id node.UnitID, err error) bool {
						if !errors.Is(err, ErrCorrupt) || !errors.Is(err, node.ErrStructure) {
							t.Errorf("unreadable(%d) = %v, want ErrCorrupt+ErrStructure", id, err)
						}
						faulted = append(faulted, id)
						return true
					},
				)
				if inSidecar {
					if serr != nil || len(faulted) != 1 || faulted[0] != faultID {
						t.Fatalf("ScrubRecordsContext sidecar = (%v, %v), want (nil, [%d])", serr, faulted, faultID)
					}
				} else {
					if !errors.Is(serr, ErrCorrupt) || !errors.Is(serr, node.ErrStructure) || !strings.Contains(serr.Error(), fmt.Sprintf("page %d:", faultID)) {
						t.Fatalf("ScrubRecordsContext root branch = %v, want ErrCorrupt naming page %d", serr, faultID)
					}
				}

				// 2. Point Get on the affected key refuses with ErrCorrupt + ErrStructure.
				if _, _, gerr := rd.Get(bm.msg.Key); !errors.Is(gerr, ErrCorrupt) || !errors.Is(gerr, node.ErrStructure) {
					t.Fatalf("Get(%q) = %v, want ErrCorrupt+ErrStructure", bm.msg.Key, gerr)
				}

				// 3. Forward, reverse, and suffix-bounded Cursor walks refuse with ErrCorrupt.
				c := rd.Cursor()
				for c.First(); c.Valid(); c.Next() {
				}
				if !errors.Is(c.Err(), ErrCorrupt) {
					t.Fatalf("forward Cursor.Err() = %v, want ErrCorrupt", c.Err())
				}
				rc := rd.Cursor()
				for rc.Last(); rc.Valid(); rc.Prev() {
				}
				if !errors.Is(rc.Err(), ErrCorrupt) {
					t.Fatalf("reverse Cursor.Err() = %v, want ErrCorrupt", rc.Err())
				}
				sc := rd.Cursor()
				sc.SetSuffixBounds([]byte("00000001"), []byte("00000009"))
				for sc.First(); sc.Valid(); sc.Next() {
				}
				if !errors.Is(sc.Err(), ErrCorrupt) {
					t.Fatalf("suffix Cursor.Err() = %v, want ErrCorrupt", sc.Err())
				}

				// 4. Cold write shadow (Put / spill) and Relocate refuse to launder the page.
				mw, wcfg, wRoot, _ := build()
				wr := NewWriter(wcfg, node.LeafInterleaved{}, node.BranchBuffered{}, wRoot, mw, nil)
				var werr error
				for i := 0; i < 80; i++ {
					werr = wr.Put([]byte(fmt.Sprintf("z/%06d/00000001", i)), bytes.Repeat([]byte{'w'}, 64))
					if werr != nil {
						break
					}
				}
				if !errors.Is(werr, ErrCorrupt) || !errors.Is(werr, node.ErrStructure) {
					t.Fatalf("cold Put/spill = %v, want ErrCorrupt+ErrStructure", werr)
				}

				mr, rcfg, rRoot, rFault := build()
				rel := NewWriter(rcfg, node.LeafInterleaved{}, node.BranchBuffered{}, rRoot, mr, nil)
				_, _, rerr := rel.RelocateRange(rFault, rFault+1, 64, func(int, int, int) bool { return true }, nil)
				if !errors.Is(rerr, ErrCorrupt) || !errors.Is(rerr, node.ErrStructure) || !strings.Contains(rerr.Error(), fmt.Sprintf("page %d:", rFault)) {
					t.Fatalf("Relocate(%d) = %v, want ErrCorrupt naming page %d", rFault, rerr, rFault)
				}

				// 5. Hot writable drain and DeleteRange also refuse via runView.At.
				md := newMemPager()
				dcfg := node.Config{PageSize: 4096, GroupTarget: 16}
				dtr := NewWriter(dcfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, md, nil)
				for i := 0; i < 300; i++ {
					if err := dtr.Put([]byte(fmt.Sprintf("k/%06d/00000001", i)), bytes.Repeat([]byte{'v'}, 48)); err != nil {
						t.Fatal(err)
					}
				}
				bb := node.BranchBuffered{}
				hotRoot := md.arenaAt(dtr.Root())
				if ok, err := bb.AppendMessage(&dcfg, hotRoot, bm.msg); err != nil || !ok {
					t.Fatalf("hot AppendMessage: ok=%v err=%v", ok, err)
				}
				if _, derr := dtr.drain(nil, dtr.Root(), hotRoot); !errors.Is(derr, ErrCorrupt) {
					t.Fatalf("hot drain = %v, want ErrCorrupt", derr)
				}

				mdr := newMemPager()
				drTr := NewWriter(dcfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mdr, nil)
				for i := 0; i < 300; i++ {
					if err := drTr.Put([]byte(fmt.Sprintf("k/%06d/00000001", i)), bytes.Repeat([]byte{'v'}, 48)); err != nil {
						t.Fatal(err)
					}
				}
				if ok, err := bb.AppendMessage(&dcfg, mdr.arenaAt(drTr.Root()), bm.msg); err != nil || !ok {
					t.Fatalf("hot DeleteRange AppendMessage: ok=%v err=%v", ok, err)
				}
				if drErr := drTr.DeleteRange([]byte("k/000000/00000001"), []byte("k/000100/00000001")); !errors.Is(drErr, ErrCorrupt) {
					t.Fatalf("hot DeleteRange = %v, want ErrCorrupt", drErr)
				}
			})
		}

		// Direct apply helpers defend their own message boundary too.
		mp := newMemPager()
		pcfg := node.Config{PageSize: 4096, GroupTarget: 16}
		ptr := NewWriter(pcfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mp, nil)
		if err := ptr.Put([]byte("seed"), []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := ptr.applyMsgPlain(bm.msg); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("applyMsgPlain(%s) = %v, want ErrCorrupt", bm.name, err)
		}
		if err := ptr.applyMsgAtLeaf(nil, ptr.Root(), mp.arenaAt(ptr.Root()), bm.msg); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("applyMsgAtLeaf(%s) = %v, want ErrCorrupt", bm.name, err)
		}
	}
}

// The tests' pre-verdict shapes over the layouts: every reader and
// writer answers a structure verdict as an error now; a test over a
// well-formed page never meets one, so these shims take the old shape
// and fail loudly on a verdict.

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func decodeAll(l Leaf, c *node.Config, page []byte, kb *[]byte, sink func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef)) {
	must(l.DecodeAll(c, page, kb, sink))
}

func decodeSeps(b Branch, c *node.Config, page []byte, kb *[]byte, sink func(s node.Sep)) {
	must(b.DecodeAll(c, page, kb, sink))
}

func descend(b Branch, c *node.Config, page []byte, key []byte, tc node.TailCompare) node.UnitID {
	id, err := b.Descend(c, page, key, tc)
	must(err)
	return id
}

func sepAt(b Branch, c *node.Config, page []byte, i int, kb *[]byte) node.Sep {
	s, err := b.SepAt(c, page, i, kb)
	must(err)
	return s
}

func appendMessage(l BufferedBranch, c *node.Config, page []byte, m node.Msg) bool {
	ok, err := l.AppendMessage(c, page, m)
	must(err)
	return ok
}

func bufferCount(l BufferedBranch, c *node.Config, page []byte) int {
	n, err := l.BufferCount(c, page)
	must(err)
	return n
}

func bufferAt(l BufferedBranch, c *node.Config, page []byte, i int) node.Msg {
	m, err := l.BufferAt(c, page, i)
	must(err)
	return m
}

func sidecar(l BufferedBranch, c *node.Config, page []byte) (node.UnitID, bool) {
	id, ok, err := l.Sidecar(c, page)
	must(err)
	return id, ok
}

func resetBuffer(l BufferedBranch, c *node.Config, page []byte) (node.UnitID, bool) {
	id, ok, err := l.ResetBuffer(c, page)
	must(err)
	return id, ok
}

func setSidecar(l node.BranchBuffered, c *node.Config, page []byte, side []byte, id node.UnitID) bool {
	ok, err := l.SetSidecar(c, page, side, id)
	must(err)
	return ok
}

func spillMessage(l BufferedBranch, c *node.Config, page []byte, side []byte, sc *node.Scratch, m node.Msg) bool {
	ok, err := l.SpillMessage(c, page, side, sc, m)
	must(err)
	return ok
}

func sidecarCount(c *node.Config, side []byte) int {
	n, err := node.SidecarCount(c, side)
	must(err)
	return n
}
