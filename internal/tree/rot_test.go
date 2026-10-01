package tree

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime/debug"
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
