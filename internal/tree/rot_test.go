package tree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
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
	m := newMemPager(cfg.PageSize)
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
	mb := newMemPager(cfg.PageSize)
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
	mb := newMemPager(cfg.PageSize)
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
	mb := newMemPager(cfg.PageSize)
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
	_, _, err := tr.writableSidecar(tr.root, rootBuf, sid)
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
			mb := newMemPager(cfg.PageSize)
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
			_, _, err := tr.writableSidecar(tr.root, rootBuf, sid)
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
		mb := newMemPager(cfg.PageSize)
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
		mb := newMemPager(cfg.PageSize)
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
		if err := tr.ReachRecords(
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
		err := tr.ReachRecords(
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
		// The root's sidecar linked to itself: the walk bound trips, the
		// page it trips at is handed to the hook, the walk goes on.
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
		err := tr.ReachRecords(
			func(node.UnitID, int) error { return nil },
			func(node.UnitID, int) {},
			func(node.UnitID, []byte) {},
			func(id node.UnitID, err error) bool {
				if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "exceeds") {
					t.Fatalf("the unreadable hook was handed %v, want the bound's verdict", err)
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
	t.Run("reach-at-root", func(t *testing.T) {
		// The malformed branch is the ROOT here: the walk fails with
		// the verdict naming it, the hook — a non-root page's — never
		// handed anything.
		_, tr, _ := build(t)
		var handed []node.UnitID
		err := tr.ReachRecords(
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
// unit size; at a multi-unit frame — a 4 KiB node over 1 KiB units,
// its threshold near 2 KiB — it names a count no walk could finish.
func TestKeyExtentRunUnitsClampsBelowTheThreshold(t *testing.T) {
	tr := &Tree{unitSize: 1024, inlineT: 1990}
	if raw := node.ExtentRunUnits(tr.unitSize, uint64(1)-uint64(tr.inlineT)); raw < 1<<40 {
		t.Fatalf("fixture: the unclamped count at this geometry is %d, not the wrapped count the clamp exists for", raw)
	}
	for _, l := range []uint32{0, 1, 1990} {
		if got := tr.keyExtRunUnits(node.KeyExtentRef{Page: 7, Len: l}); got != 1 {
			t.Fatalf("Len %d: %d units, want the head alone", l, got)
		}
	}
	if got := tr.keyExtRunUnits(node.KeyExtentRef{Page: 7, Len: 1990 + 1025}); got != 3 {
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
		m := newMemPager(cfg.PageSize)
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
		m := newMemPager(cfg.PageSize)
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
		m := newMemPager(cfg.PageSize)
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
		m := newMemPager(cfg.PageSize)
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
	mb := newMemPager(cfg.PageSize)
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
	err := tr.ReachRecords(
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
}
