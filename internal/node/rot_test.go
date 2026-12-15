package node

import (
	"bytes"
	"errors"
	"fmt"
	"runtime/debug"
	"testing"
)

// The reader's answer to rot: for every byte content of a page, every
// reader returns — a value or a structure verdict — without a panic
// and without a read outside the page it was given. The pages here
// are capacity-capped at their length, so a read the bounds missed
// panics instead of silently reading a neighbour; the test harness
// turns that panic into the failure.

// cappedPage is a page slice whose capacity is its length, as the
// pager serves committed runs.
func cappedPage(src []byte) []byte {
	p := make([]byte, len(src), len(src))
	copy(p, src)
	return p
}

// readEverything drives every reader of the layout page carries over
// page (and, for a buffered branch, over side as its one-page chain),
// ignoring verdicts: the oracle is that each call returns.
func readEverything(c *Config, page, side []byte) {
	tc := func(KeyExtentRef, []byte) int { return 0 }
	msgCheck := func(m Msg) error {
		if m.Op != 1 && m.Op != 2 {
			return StructError("bad message op")
		}
		return nil
	}
	probes := [][]byte{nil, []byte("k00007"), []byte("zzz"), []byte("k")}
	var kb []byte
	var loScratch, hiScratch [32]byte
	sinkE := func([]byte, []byte, *KeyExtentRef, *ExtentRef) {}
	sinkS := func(Sep) {}
	switch TypeOf(page) {
	case PageLeafInterleaved, PageLeafSegregated:
		var l leaf = LeafInterleaved{}
		var w extentWalker = LeafInterleaved{}
		if TypeOf(page) == PageLeafSegregated {
			l, w = LeafSegregated{}, LeafSegregated{}
		}
		for _, k := range probes {
			l.Search(c, page, k, &kb, tc)
			l.SeekGroup(c, page, k, tc)
		}
		l.DecodeAll(c, page, &kb, sinkE)
		// The version-run walk reaches its deltas when the probe key
		// matches the group's restart logical key: read each group's
		// restart key first so every non-overflow group exercises its
		// delta header loop.
		for _, j := range []int{0, 1, Groups(page) - 1, 7} {
			var gk []byte
			l.DecodeGroup(c, page, j, &kb, func(k, _ []byte, _ *KeyExtentRef, _ *ExtentRef) {
				if gk == nil {
					gk = append([]byte(nil), k...)
				}
			})
			l.VersionRunEnd(c, page, j, gk)
			l.VersionRunEnd(c, page, j, []byte("k00000"))
		}
		w.ExtentRefs(c, page, func(KeyExtentRef) {}, func(ExtentRef) {})
		w.RemapExtents(c, cappedPage(page), func(id UnitID) (UnitID, bool) { return id + 1, true })
		AppendBranchChildren(c, page, nil)
	case PageBranchPlain, PageBranchSegBase, PageBranchSegBuffer:
		var b branch = BranchPlain{}
		switch TypeOf(page) {
		case PageBranchSegBase:
			b = BranchSegregated{}
		case PageBranchSegBuffer:
			b = BranchBuffered{}
		}
		for _, k := range probes {
			b.Descend(c, page, k, tc)
			b.DescendIdx(c, page, k, tc)
		}
		b.Ptr0(c, page)
		scnt := b.SepCount(c, page)
		for _, ci := range []int{-1, 0, 1, scnt, scnt + 1} {
			b.ChildAt(c, page, ci)
			StepPlainChildFence(c, page, ci, nil, false, nil, false)
			StepSegregatedChildFence(c, page, ci, nil, false, nil, false)
			StepBufferedChildFence(c, page, ci, nil, false, nil, false)
			lo := append(loScratch[:0], "a"...)
			hi := append(hiScratch[:0], "zzz"...)
			StepPlainChildFence(c, page, ci, lo, true, hi, true)
			lo = append(loScratch[:0], "a"...)
			hi = append(hiScratch[:0], "zzz"...)
			StepSegregatedChildFence(c, page, ci, lo, true, hi, true)
			lo = append(loScratch[:0], "a"...)
			hi = append(hiScratch[:0], "zzz"...)
			StepBufferedChildFence(c, page, ci, lo, true, hi, true)
		}
		for _, i := range []int{0, 1, scnt - 1, 5} {
			b.SepAt(c, page, i, &kb)
		}
		b.DecodeAll(c, page, &kb, sinkS)
		b.AppendChildren(c, page, nil)
		AppendBranchChildren(c, page, nil)
		b.SepExtentRefs(c, page, func(KeyExtentRef) {})
		b.RemapSepExtents(c, cappedPage(page), func(id UnitID) (UnitID, bool) { return id + 1, true })
		if TypeOf(page) == PageBranchSegBuffer {
			bb := BranchBuffered{}
			bb.VerifyQuiescent(c, page, false)
			bb.VerifyQuiescent(c, page, true)
			bb.ValidateMessages(c, page, msgCheck)
			var m0, m1 Msg
			bb.BufferEndpoints(c, page, &m0, &m1)
			n, _ := bb.BufferCount(c, page)
			for _, i := range []int{0, 1, n - 1, 9} {
				bb.BufferAt(c, page, i)
			}
			for _, k := range probes {
				bb.BufferRead(c, page, k)
				bb.BufferSeek(c, page, n, k, nil, nil, nil)
				bb.BufferSeek(c, page, n, k, msgCheck, &m0, &m1)
				bb.CanSpill(c, page, side, Msg{Op: 1, Key: k, Val: []byte("v")})
			}
			bb.Sidecar(c, page)
			var sc Scratch
			sc.ensure(c)
			bb.MergedRun(c, page, []ChainPage{{ID: 9, Buf: side}}, &sc, nil)
			bb.MergedRun(c, page, nil, &sc, nil)
		}
	case PageBufferSidecar:
		AppendBranchChildren(c, page, nil)
		ValidateSidecarMessages(c, page, msgCheck)
		var m0, m1 Msg
		SidecarEndpoints(c, page, &m0, &m1)
		scnt, _ := SidecarCount(c, page)
		SidecarNext(page)
		for _, k := range probes {
			SidecarRead(c, page, k)
			SidecarSeek(c, page, scnt, k, nil, nil, nil)
			SidecarSeek(c, page, scnt, k, msgCheck, &m0, &m1)
		}
	}
}

// builtPages returns well-formed pages of every layout — one per
// corpus shape, one carrying overflow forms — with a populated
// sidecar for the last buffered branch (returned as side): the rot
// trials start from these, and they seed the fuzzer.
func builtPages(c *Config) (pages [][]byte, side []byte) {
	// Overflow forms: key and value extents in both leaves, marked
	// separators in every branch.
	for _, l := range leafLayouts() {
		page := make([]byte, c.PageSize)
		es := ovfFixture(c, extStore{})
		for i := range es {
			if i%5 == 0 { // group restarts among them
				es[i].ValExt = &ExtentRef{Page: UnitID(i + 1), Len: uint64(len(es[i].Val) + 4096)}
				es[i].Val = nil
			}
		}
		l.Build(c, page, es)
		pages = append(pages, page)
	}
	long := bytes.Repeat([]byte{'k'}, c.inlineT()+40)
	ovfSeps := []Sep{
		{Key: append([]byte("a"), long...), Ptr: 1, KeyExt: &KeyExtentRef{Page: 7, Len: uint32(len(long) + 1)}},
		{Key: []byte("m"), Ptr: 2},
		{Key: append([]byte("z"), long...), Ptr: 3, KeyExt: &KeyExtentRef{Page: 8, Len: uint32(len(long) + 1)}},
	}
	for _, b := range []branch{BranchPlain{}, BranchSegregated{}, BranchBuffered{}} {
		page := make([]byte, c.PageSize)
		b.Build(c, page, ovfSeps, 1)
		pages = append(pages, page)
	}
	for _, cp := range corpora() {
		if cp.SuffixWidth != c.SuffixWidth {
			continue
		}
		for _, l := range leafLayouts() {
			page := make([]byte, c.PageSize)
			l.Build(c, page, cp.Entries)
			pages = append(pages, page)
		}
	}
	// > 64 short separators (96 = 95 Built + 1 interior InsertSep) exercising
	// out-of-order validatePlainCellsTail64 / markPlainSpan64 and quiescent
	// BranchBuffered fence steppers.
	seps95 := make([]Sep, 0, 95)
	splicedSep := Sep{Key: []byte("s0002"), Ptr: 2}
	for i := 0; i < 96; i++ {
		if i == 1 {
			continue
		}
		seps95 = append(seps95, Sep{Key: []byte(fmt.Sprintf("s%04d", i*2)), Ptr: UnitID(i + 1)})
	}
	for _, b := range []branch{BranchPlain{}, BranchSegregated{}, BranchBuffered{}} {
		page := make([]byte, c.PageSize)
		b.Build(c, page, seps95, 1)
		if ok, err := b.InsertSep(c, page, splicedSep, nil); err != nil || !ok {
			panic(fmt.Sprintf("%T InsertSep: ok=%v err=%v", b, ok, err))
		}
		pages = append(pages, page)
	}
	seps := make([]Sep, 0, 40)
	for i := 0; i < 40; i++ {
		seps = append(seps, Sep{Key: []byte(fmt.Sprintf("k%05d", i*3)), Ptr: UnitID(i + 1)})
	}
	for _, b := range []branch{BranchPlain{}, BranchSegregated{}, BranchBuffered{}} {
		page := make([]byte, c.PageSize)
		b.Build(c, page, seps, 1)
		pages = append(pages, page)
	}
	bb := BranchBuffered{}
	bpage := pages[len(pages)-1]
	side = make([]byte, c.PageSize)
	InitSidecar(c, side)
	setSidecar(bb, c, bpage, side, 9)
	var sc Scratch
	sc.ensure(c)
	for i := 0; i < 400; i++ { // past the window: the rest spills into the sidecar
		m := Msg{Op: 1, Key: []byte(fmt.Sprintf("k%05d", i*2)), Val: []byte("v")}
		if !appendMessage(bb, c, bpage, m) {
			spillMessage(bb, c, bpage, side, &sc, m)
		}
	}
	pages = append(pages, side)
	return pages, side
}

// TestDecodersSurviveRot rots every built page in random bytes —
// header and table bytes with extra weight — and drives every reader
// over the result: no panic, no read outside the page.
func TestDecodersSurviveRot(t *testing.T) {
	for _, w := range []int{0, 8} {
		c := testConfig(w)
		c.BufferFence = true
		c.SpillDepth = 2
		pages, side := builtPages(c)
		r := rnd(uint64(w) + 1)
		for pi, src := range pages {
			for trial := 0; trial < 300; trial++ {
				page := cappedPage(src)
				chain := cappedPage(side)
				if trial%3 == 0 { // the chain page rots too, under the merged run
					chain[r.IntN(64)] = byte(r.IntN(256))
					chain[c.contentEnd()-1-r.IntN(64)] = byte(r.IntN(256))
				}
				n := 1 + r.IntN(4)
				for k := 0; k < n; k++ {
					var off int
					switch r.IntN(3) {
					case 0:
						off = r.IntN(64) // the header and the content start
					case 1:
						off = c.contentEnd() - 1 - r.IntN(64) // the tables at the content end
					default:
						off = r.IntN(c.PageSize)
					}
					page[off] = byte(r.IntN(256))
				}
				func() {
					defer func() {
						if p := recover(); p != nil {
							t.Fatalf("page %d (type %#x) trial %d: a reader panicked on rotten bytes: %v\n%s", pi, src[0], trial, p, debug.Stack())
						}
					}()
					readEverything(c, page, chain)
				}()
			}
		}
	}
}

// TestDecodersRejectTheObservedRot pins the rot that was first
// observed to crash a reader: a leaf's restart count rotted past the
// content, which the search once indexed at a negative offset. Every
// leaf reader answers it as the structure's verdict.
func TestDecodersRejectTheObservedRot(t *testing.T) {
	c := testConfig(0)
	for _, l := range leafLayouts() {
		page := make([]byte, c.PageSize, c.PageSize)
		l.Build(c, page, corpora()[0].Entries)
		le.PutUint16(page[4:], 0xFFFF)
		var kb []byte
		if _, _, _, _, err := l.Search(c, page, []byte("x"), &kb, nil); !errors.Is(err, ErrStructure) {
			t.Fatalf("%s: search over a rotted restart count = %v, want ErrStructure", leafName(l), err)
		}
		if err := l.DecodeAll(c, page, &kb, func([]byte, []byte, *KeyExtentRef, *ExtentRef) {}); !errors.Is(err, ErrStructure) {
			t.Fatalf("%s: decode over a rotted restart count = %v, want ErrStructure", leafName(l), err)
		}
		if _, err := l.SeekGroup(c, page, []byte("x"), nil); !errors.Is(err, ErrStructure) {
			t.Fatalf("%s: seek over a rotted restart count = %v, want ErrStructure", leafName(l), err)
		}
	}
}

// FuzzDecodersNeverPanic is the same oracle under the fuzzer: any
// bytes, typed as any layout, through every reader.
func FuzzDecodersNeverPanic(f *testing.F) {
	c := testConfig(0)
	c.BufferFence = true
	c.SpillDepth = 2
	pages, side := builtPages(c)
	for _, p := range pages {
		f.Add(p[0], p[:512])
		f.Add(p[0], p)
	}
	types := []byte{PageLeafInterleaved, PageLeafSegregated, PageBranchPlain, PageBranchSegBase, PageBranchSegBuffer, PageBufferSidecar}
	f.Fuzz(func(t *testing.T, typ byte, data []byte) {
		page := make([]byte, c.PageSize, c.PageSize)
		copy(page, data)
		page[0] = types[int(typ)%len(types)]
		readEverything(c, page, cappedPage(side))
	})
}

// TestBufferWindowBelowTheContentIsAVerdict pins the window check the
// rot trials cannot reach by panic: a data end rotted below the
// content start puts the window over the header, which every buffer
// read answers as the structure's verdict rather than parsing the
// header as messages.
func TestBufferWindowBelowTheContentIsAVerdict(t *testing.T) {
	c := testConfig(0)
	pages, _ := builtPages(c)
	page := cappedPage(pages[len(pages)-2]) // the buffered branch
	le.PutUint16(page[6:], 0)
	bb := BranchBuffered{}
	if _, _, err := bb.BufferRead(c, page, []byte("k00002")); !errors.Is(err, ErrStructure) {
		t.Fatalf("a read over a window below the content = %v, want ErrStructure", err)
	}
	if _, err := bb.BufferCount(c, page); !errors.Is(err, ErrStructure) {
		t.Fatalf("a count over a window below the content = %v, want ErrStructure", err)
	}
}

// TestSearchReboundsTheRestartItRereads pins the guard for bytes that
// change between two reads of the same field: the search compares a
// restart's key through the tail comparator, and re-reads the
// restart's header when it lands on it. A comparator that rots the
// key length between the two reads — the mapping refaulting rotten
// bytes, made deterministic — meets the re-read's own bound and a
// verdict, never the first read's trust.
func TestSearchReboundsTheRestartItRereads(t *testing.T) {
	c := testConfig(0)
	for _, l := range leafLayouts() {
		store := extStore{}
		full := bytes.Repeat([]byte{'k'}, c.inlineT()+40)
		e := store.addKey(c, full, []byte("v"), 1)
		page := cappedPage(make([]byte, c.PageSize))
		if l.Build(c, page, []Entry{e}) != 1 {
			t.Fatalf("%s: the overflow entry did not build", leafName(l))
		}
		var off int
		if _, ok := l.(LeafSegregated); ok {
			_, _, lim, _, _, ok := segLeafTable(c, page)
			if !ok {
				t.Fatal("segLeafTable failed")
			}
			off = segRestartOff(page, lim, 0)
		} else {
			off = restartOff(c, page, 0)
		}
		rotting := func(ref KeyExtentRef, tail []byte) int {
			le.PutUint16(page[off+1:], 0xFFFF) // the restart's KeyLen, after the compare read it
			return store.tc(ref, tail)
		}
		var kb []byte
		_, _, _, _, err := l.Search(c, page, full, &kb, rotting)
		if !errors.Is(err, ErrStructure) {
			t.Fatalf("%s: a search whose restart rotted between its two reads = %v, want ErrStructure", leafName(l), err)
		}
	}
}

// TestFenceBandLongerThanItsBlockIsAVerdict pins the fence guard the
// rot trials cannot reach by panic: a band length past the block
// would compare against the sidecar id's and the pointer array's
// bytes and could skip a buffered key silently; the read answers it
// as the structure's verdict.
func TestFenceBandLongerThanItsBlockIsAVerdict(t *testing.T) {
	c := testConfig(0)
	c.BufferFence = true
	pages, _ := builtPages(c)
	page := cappedPage(pages[len(pages)-2]) // the buffered branch, fenced and armed
	g, ok, err := bufGeometry(c, page)
	must(err)
	if !ok || !g.fenced || !armed(page) {
		t.Fatal("fixture: the buffered branch carries no armed fence")
	}
	page[g.fenceOff()] = fenceLen + 1
	bb := BranchBuffered{}
	if _, _, err := bb.BufferRead(c, page, []byte("k00002")); !errors.Is(err, ErrStructure) {
		t.Fatalf("a read under a fence band longer than its block = %v, want ErrStructure", err)
	}
}

// TestRunAtReboundsTheCountItRereads pins the message read's own
// bound: a run count rotted after the window check — between two
// reads of the same field — meets the read's re-check and answers
// false, never a table slot below the window.
func TestRunAtReboundsTheCountItRereads(t *testing.T) {
	c := testConfig(0)
	pages, _ := builtPages(c)
	page := cappedPage(pages[len(pages)-2])
	g, ok, err := bufWindow(c, page)
	must(err)
	if !ok {
		t.Fatal("fixture: no window")
	}
	le.PutUint16(page[g.hi-4:], 0xFFFF) // the count, after bufWindow checked it
	// The index a search over that count would probe first: its table
	// slot lies far below the window.
	if _, ok := runAt(page, g.lo, g.hi, 0xFFFF/2); ok {
		t.Fatal("a message read under a count rotted past the window answered a message")
	}
	// The search over the run reads the count itself: the rotted
	// count fails it before any slot is probed.
	if _, _, sound := runSearch(page, g.lo, g.hi, []byte("k00002")); sound {
		t.Fatal("a run search under a count rotted past the window probed its slots")
	}
	// The whole read meets the count at the window check, its first
	// read: the verdict there, before any message is reached.
	if _, _, err := (BranchBuffered{}).BufferRead(c, page, []byte("k00002")); !errors.Is(err, ErrStructure) {
		t.Fatalf("a read over a count past the window = %v, want ErrStructure", err)
	}
}
