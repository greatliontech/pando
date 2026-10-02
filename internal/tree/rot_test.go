package tree

import (
	"bytes"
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
