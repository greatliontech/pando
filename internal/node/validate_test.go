package node

import (
	"errors"
	"fmt"
	"runtime/debug"
	"strings"
	"testing"
)

// The validators' contract, both directions: a built page validates
// and every writer preserves validity (never stricter than the
// writers' own output); and a page Validate accepts is one every
// writer runs over without a panic (never weaker than the writers'
// need). The shape rots that must be refused are pinned by name.

// Equal-sized aliases preserve the summed length; a pointer into a
// value can even name a syntactically valid record of the right size.
func TestValidateRunOffsets(t *testing.T) {
	t.Run("payload meets directory", func(t *testing.T) {
		cfg := &Config{PageSize: 4096}
		side := make([]byte, cfg.PageSize)
		InitSidecar(cfg, side)
		hi := cfg.contentEnd()
		// One record, a two-byte offset and the four-byte trailer.
		used := hi - sidecarRunLo - 6
		msg := Msg{Op: 1, Key: []byte("a"), Val: make([]byte, used-6)}
		if !runAppend(side, sidecarRunLo, hi, msg) {
			t.Fatal("exact fit refused")
		}
		if err := ValidateSidecarMessages(cfg, side, nil); err != nil {
			t.Fatal(err)
		}
		// Both lengths still agree, but the value now claims the first
		// byte of its own offset. The offset itself is still zero.
		le.PutUint16(side[sidecarRunLo+3:], uint16(len(msg.Val)+1))
		le.PutUint16(side[hi-2:], uint16(used+1))
		if err := ValidateSidecarMessages(cfg, side, nil); !errors.Is(err, ErrStructure) {
			t.Fatalf("directory overlap accepted: %v", err)
		}
	})
	for _, tc := range []struct {
		name          string
		first, second uint16
	}{
		{"duplicate", 0, 0},
		{"interior", 0, 6},
		{"reversed arrivals", 12, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &Config{PageSize: 4096}
			side := make([]byte, cfg.PageSize)
			InitSidecar(cfg, side)
			hi := cfg.contentEnd()
			for _, v := range []byte{'a', 'b'} {
				if !runAppend(side, sidecarRunLo, hi, Msg{Op: 1, Key: []byte("a"), Val: []byte{1, 1, 0, 6, 0, v}}) {
					t.Fatal("append")
				}
			}
			if err := ValidateSidecarMessages(cfg, side, nil); err != nil {
				t.Fatal(err)
			}
			le.PutUint16(side[hi-6:], tc.first)
			le.PutUint16(side[hi-8:], tc.second)
			if err := ValidateSidecarMessages(cfg, side, nil); !errors.Is(err, ErrStructure) {
				t.Fatalf("invalid offset accepted: %v", err)
			}
		})
	}
}

// The directory alone fits, but following both offsets would make
// the drain copy more message bytes than the page can contain.
func TestCollectRunPayloadBound(t *testing.T) {
	cfg := &Config{PageSize: 4096}
	side := make([]byte, cfg.PageSize)
	InitSidecar(cfg, side)
	hi := cfg.contentEnd()
	if !runAppend(side, sidecarRunLo, hi, Msg{Op: 1, Key: []byte("a"), Val: make([]byte, 3000)}) {
		t.Fatal("append")
	}
	if _, err := appendSidecarRun(nil, cfg, side); err != nil {
		t.Fatal(err)
	}
	le.PutUint16(side[hi-4:], 2)
	le.PutUint16(side[hi-8:], 0)
	if _, err := appendSidecarRun(nil, cfg, side); !errors.Is(err, ErrStructure) {
		t.Fatalf("oversubscribed payload: %v", err)
	}
}

// validateAny dispatches on the page's type byte.
func validateAny(c *Config, page []byte) error {
	switch TypeOf(page) {
	case PageLeafInterleaved:
		return LeafInterleaved{}.Validate(c, page)
	case PageLeafSegregated:
		return LeafSegregated{}.Validate(c, page)
	case PageBranchPlain:
		return BranchPlain{}.Validate(c, page)
	case PageBranchSegBase:
		return BranchSegregated{}.Validate(c, page)
	case PageBranchSegBuffer:
		return BranchBuffered{}.Validate(c, page)
	case PageBufferSidecar:
		return ValidateSidecarMessages(c, page, nil)
	}
	return fmt.Errorf("%w: unknown type %#x", ErrStructure, TypeOf(page))
}

// writeEverything drives every writer of the page's layout over it
// (and over side for a buffered branch), ignoring refusals: the
// oracle is that each returns.
func writeEverything(c *Config, page, side []byte) {
	tc := func(KeyExtentRef, []byte) int { return 0 }
	var sc Scratch
	sc.ensure(c)
	switch TypeOf(page) {
	case PageLeafInterleaved, PageLeafSegregated:
		var l leaf = LeafInterleaved{}
		var w extentWalker = LeafInterleaved{}
		if TypeOf(page) == PageLeafSegregated {
			l, w = LeafSegregated{}, LeafSegregated{}
		}
		for _, k := range []string{"k00007", "k00008", "a", "zzz", "k01500"} {
			l.Insert(c, page, &sc, Entry{Key: []byte(k), Val: []byte("v")}, tc)
			l.Delete(c, page, &sc, []byte(k), tc)
		}
		w.RemapExtents(c, page, func(id UnitID) (UnitID, bool) { return id + 1, true })
	case PageBranchPlain, PageBranchSegBase, PageBranchSegBuffer:
		var b branch = BranchPlain{}
		switch TypeOf(page) {
		case PageBranchSegBase:
			b = BranchSegregated{}
		case PageBranchSegBuffer:
			b = BranchBuffered{}
		}
		for i, k := range []string{"k00004", "k00000", "zzz", "k00061"} {
			b.InsertSep(c, page, Sep{Key: []byte(k), Ptr: UnitID(100 + i)}, tc)
		}
		b.RemapSepExtents(c, page, func(id UnitID) (UnitID, bool) { return id + 1, true })
		if TypeOf(page) == PageBranchSegBuffer {
			bb := BranchBuffered{}
			// Exercise ArmSidecar directly over the incoming Validate-accepted
			// unlinked 0x05 run before subsequent writers reset or link page.
			armPage := cappedPage(page)
			armedSide0 := make([]byte, c.PageSize, c.PageSize)
			InitSidecar(c, armedSide0)
			bb.ArmSidecar(c, armPage, armedSide0, 13, &sc, Msg{Op: 1, Key: []byte("k2"), Val: []byte("z")})
			for i := 0; i < 8; i++ {
				m := Msg{Op: 1, Key: []byte(fmt.Sprintf("k%05d", i*7)), Val: []byte("x")}
				if ok, _ := bb.AppendMessage(c, page, m); !ok {
					bb.SpillMessage(c, page, side, &sc, m)
				}
			}
			// The spill's merge over the page's own run: the run moves
			// whole into a fresh sidecar (the one it had is full), so a
			// run whose order rotted meets the merge here.
			fresh := make([]byte, c.PageSize, c.PageSize)
			InitSidecar(c, fresh)
			bb.ResetBuffer(c, page)
			bb.SetSidecar(c, page, fresh, 9)
			for i := 0; i < 400; i++ {
				m := Msg{Op: 1, Key: []byte(fmt.Sprintf("k%05d", i*2+1)), Val: []byte("x")}
				if ok, _ := bb.AppendMessage(c, page, m); !ok {
					if ok, _ := bb.SpillMessage(c, page, fresh, &sc, m); !ok {
						break
					}
				}
			}
			bb.RelinkSidecar(c, page, 11)
			bb.ResetBuffer(c, page)
			bb.AppendMessage(c, page, Msg{Op: 1, Key: []byte("k"), Val: []byte("y")})
			armedSide := make([]byte, c.PageSize, c.PageSize)
			InitSidecar(c, armedSide)
			bb.ArmSidecar(c, page, armedSide, 13, &sc, Msg{Op: 1, Key: []byte("k2"), Val: []byte("z")})
		}
	case PageBufferSidecar:
		SetSidecarNext(page, 5)
	}
}

// TestBuiltPagesValidateAndWritersPreserveIt pins the never-stricter
// direction: every built page validates, and a sequence of writer
// operations leaves it validating.
func TestBuiltPagesValidateAndWritersPreserveIt(t *testing.T) {
	for _, w := range []int{0, 8} {
		c := testConfig(w)
		c.BufferFence = true
		c.SpillDepth = 2
		pages, side := builtPages(c)
		for pi, src := range pages {
			page := cappedPage(src)
			if err := validateAny(c, page); err != nil {
				t.Fatalf("width %d page %d (type %#x): a built page does not validate: %v", w, pi, src[0], err)
			}
			chain := cappedPage(side)
			writeEverything(c, page, chain)
			if err := validateAny(c, page); err != nil {
				t.Fatalf("width %d page %d (type %#x): the writers broke validity: %v", w, pi, src[0], err)
			}
			if TypeOf(page) == PageBranchSegBuffer {
				if err := ValidateSidecarMessages(c, chain, nil); err != nil {
					t.Fatalf("width %d: the writers broke the sidecar's validity: %v", w, err)
				}
				if !linked(src) {
					armPage := cappedPage(src)
					armedSide := make([]byte, c.PageSize, c.PageSize)
					InitSidecar(c, armedSide)
					var sc Scratch
					if ok, err := (BranchBuffered{}).ArmSidecar(c, armPage, armedSide, 77, &sc, Msg{Op: 1, Key: []byte("k0000999"), Val: []byte("v")}); err != nil {
						t.Fatalf("width %d page %d: ArmSidecar err: %v", w, pi, err)
					} else if ok {
						if err := validateAny(c, armPage); err != nil {
							t.Fatalf("width %d page %d: ArmSidecar broke branch validity: %v", w, pi, err)
						}
						if err := ValidateSidecarMessages(c, armedSide, nil); err != nil {
							t.Fatalf("width %d page %d: ArmSidecar broke sidecar validity: %v", w, pi, err)
						}
					}
				}
			}
		}
	}
}

// TestValidateRejectsEachShapeRot pins, by name, the structural
// facts the writers rely on beyond the readers' bounds: each rot is
// one the readers would parse, and Validate refuses.
func TestValidateRejectsEachShapeRot(t *testing.T) {
	c := testConfig(0)
	c.BufferFence = true
	c.SpillDepth = 2
	pages, side := builtPages(c)
	byType := map[byte][]byte{}    // the last built page of each type: the corpus shape
	ovfByType := map[byte][]byte{} // the first: the overflow-bearing one
	for _, p := range pages {
		byType[p[0]] = p
		if _, ok := ovfByType[p[0]]; !ok {
			ovfByType[p[0]] = p
		}
	}
	ce := c.contentEnd()
	for _, arm := range []struct {
		name string
		typ  byte
		rot  func(p []byte)
	}{
		{"ivl/data-end-off-by-one", PageLeafInterleaved, func(p []byte) { le.PutUint16(p[6:], uint16(pageDataEnd(p)+1)) }},
		{"ivl/count-off-by-one", PageLeafInterleaved, func(p []byte) { le.PutUint16(p[2:], uint16(pageCount(p)+1)) }},
		{"ivl/second-group-not-contiguous", PageLeafInterleaved, func(p []byte) {
			le.PutUint16(p[ce-restartSize*2:], uint16(restartOff(c, p, 1)+1))
		}},
		{"ivl/delta-shares-more-than-its-predecessor", PageLeafInterleaved, func(p []byte) {
			off := restartOff(c, p, 0)
			kl := int(le.Uint16(p[off+1:]))
			vl := int(le.Uint32(p[off+3:]))
			le.PutUint16(p[off+7+kl+vl+1:], uint16(kl+1)) // the first delta's Shared
		}},
		{"seg/vbase-not-the-first-value", PageLeafSegregated, func(p []byte) { putVBase(p, vbase(p)+1) }},
		{"seg/value-offsets-unordered", PageLeafSegregated, func(p []byte) {
			_, _, lim, _, _, _ := segLeafTable(c, p)
			off := segRestartOff(p, lim, 1)
			le.PutUint16(p[off+3:], uint16(vbase(p))) // group 1's restart value back at the base
		}},
		{"seg/data-end-past-vbase", PageLeafSegregated, func(p []byte) { le.PutUint16(p[6:], uint16(vbase(p)+1)) }},
		{"seg/restart-head-mismatch", PageLeafSegregated, func(p []byte) {
			_, _, _, headsBase, _, _ := segLeafTable(c, p)
			p[headsBase] ^= 0xff
		}},
		{"seg/restart-meta-pad-nonzero", PageLeafSegregated, func(p []byte) {
			_, _, lim, _, _, _ := segLeafTable(c, p)
			p[lim+3] = 1
		}},
		{"plain/cell-top-below-the-directory", PageBranchPlain, func(p []byte) { putCellTop(p, branchStart(c)) }},
		{"plain/data-end-not-the-directory-end", PageBranchPlain, func(p []byte) { le.PutUint16(p[6:], uint16(pageDataEnd(p)+4)) }},
		{"segb/slots-unordered", PageBranchSegBase, func(p []byte) {
			dirBase := segbDirBase(c, pageCount(p))
			off3, _ := segbSlotAt(p, dirBase, 3)
			le.PutUint16(p[dirBase+2:], uint16(off3)) // slot 1 starts past its own end (slot 2's start)
		}},
		{"segb/data-end-not-the-heap-end", PageBranchSegBase, func(p []byte) { le.PutUint16(p[6:], uint16(pageDataEnd(p)-1)) }},
		{"segb/sep-head-mismatch", PageBranchSegBase, func(p []byte) {
			p[branchStart(c)] ^= 0xff
		}},
		{"buffered/run-not-packed", PageBranchSegBuffer, func(p []byte) {
			g, _, _ := bufGeometry(c, p)
			le.PutUint16(p[g.hi-2:], uint16(int(le.Uint16(p[g.hi-2:]))+1)) // used, one past the messages
		}},
		{"buffered/fence-band-too-long", PageBranchSegBuffer, func(p []byte) {
			g, _, _ := bufGeometry(c, p)
			p[g.fenceOff()] = fenceLen + 1
		}},
		{"buffered/linked-without-a-window", PageBranchSegBuffer, func(p []byte) {
			le.PutUint16(p[6:], uint16(ce)) // the data end at the content end: no window
		}},
		{"buffered/active-buffer-without-subtree-flag", PageBranchSegBuffer, func(p []byte) {
			p[1] &^= flagSubtreeBuffered
		}},
		{"segb/sentinel-marked", PageBranchSegBase, func(p []byte) {
			n := pageCount(p)
			dirBase := segbDirBase(c, n)
			le.PutUint16(p[dirBase+2*n:], le.Uint16(p[dirBase+2*n:])|ovfMark)
		}},
		{"buffered/run-out-of-key-order", PageBranchSegBuffer, func(p []byte) {
			g, _, _ := bufGeometry(c, p)
			off := int(le.Uint16(p[g.hi-6:])) // slot 0: the run's first message
			p[g.lo+off+5] = 'z'               // its key's first byte, past every later key
		}},
		{"ivl/overflow-restart-not-a-singleton", PageLeafInterleaved, func(p []byte) {
			j, found := ivlOverflowGroup(c, p)
			if !found {
				panic("fixture: the overflow page carries no overflow restart")
			}
			p[c.contentEnd()-restartSize*(j+1)+2] = 2 // the group's count
		}},
		{"ivl/extent-value-not-a-reference", PageLeafInterleaved, func(p []byte) {
			off, found := ivlFirstValExt(c, p)
			if !found {
				panic("fixture: the overflow page carries no value extent")
			}
			le.PutUint32(p[off+3:], valExtSize+1) // the restart's ValueLen
		}},
		{"ivl/key-extent-below-the-threshold", PageLeafInterleaved, func(p []byte) {
			j, found := ivlOverflowGroup(c, p)
			if !found {
				panic("fixture: the overflow page carries no overflow restart")
			}
			off := restartOff(c, p, j)
			kl := int(le.Uint16(p[off+1:]))
			le.PutUint32(p[off+7+kl+8:], 1) // the reference's Len: no tail
		}},
		{"segb/marked-span-too-short", PageBranchSegBase, func(p []byte) {
			dirBase := segbDirBase(c, pageCount(p))
			if le.Uint16(p[dirBase:])&ovfMark == 0 {
				panic("fixture: slot 0 is not marked on the overflow page")
			}
			end, _ := segbSlotAt(p, dirBase, 1)
			le.PutUint16(p[dirBase:], uint16(end-keyExtSize+1)|ovfMark) // 11 bytes of span
		}},
		{"segb/marked-span-short-suffix-for-head4", PageBranchSegBase, func(p []byte) {
			dirBase := segbDirBase(c, pageCount(p))
			if le.Uint16(p[dirBase:])&ovfMark == 0 {
				panic("fixture: slot 0 is not marked on the overflow page")
			}
			end, _ := segbSlotAt(p, dirBase, 1)
			// 3 resident bytes (< head4Size=4) + 12B keyExt = 15B span.
			newOff := end - keyExtSize - 3
			le.PutUint16(p[dirBase:], uint16(newOff)|ovfMark)
			_, _, _, hb, _, _, _, _ := segbDirAt(c, p, head4Size)
			putHead4(p[branchStart(c):], p[hb+newOff:hb+end-keyExtSize])
		}},
		{"sidecar/message-offset-past-used", PageBufferSidecar, func(p []byte) {
			_, used := runMeta(p, ce)
			le.PutUint16(p[ce-4-2:], uint16(used)) // slot 0 past the messages
		}},
		{"ivl/ext-count-nonzero-on-inline", PageLeafInterleaved, func(p []byte) {
			le.PutUint16(p[10:], 1)
		}},
		{"ivl/extent-count-zeroed", PageLeafInterleaved, func(p []byte) {
			le.PutUint16(p[10:], 0)
		}},
		{"ivl/extent-count-off-by-one", PageLeafInterleaved, func(p []byte) {
			le.PutUint16(p[10:], uint16(ExtentCount(p)+1))
		}},
		{"seg/ext-count-nonzero-on-inline", PageLeafSegregated, func(p []byte) {
			le.PutUint16(p[10:], 1)
		}},
		{"seg/extent-count-zeroed", PageLeafSegregated, func(p []byte) {
			le.PutUint16(p[10:], 0)
		}},
		{"seg/extent-count-off-by-one", PageLeafSegregated, func(p []byte) {
			le.PutUint16(p[10:], uint16(ExtentCount(p)+1))
		}},
		{"plain/ext-or-zero-nonzero", PageBranchPlain, func(p []byte) {
			le.PutUint16(p[10:], 1)
		}},
		{"segb/ext-or-zero-nonzero", PageBranchSegBase, func(p []byte) {
			le.PutUint16(p[10:], 1)
		}},
		{"buffered/ext-or-zero-nonzero", PageBranchSegBuffer, func(p []byte) {
			le.PutUint16(p[10:], 1)
		}},
		{"sidecar/ext-or-zero-nonzero", PageBufferSidecar, func(p []byte) {
			le.PutUint16(p[10:], 1)
		}},
	} {
		t.Run(arm.name, func(t *testing.T) {
			src, ok := byType[arm.typ]
			if !ok {
				t.Fatalf("fixture: no built page of type %#x", arm.typ)
			}
			if arm.typ == PageBufferSidecar {
				src = side
			}
			if strings.Contains(arm.name, "overflow") || strings.Contains(arm.name, "extent") || strings.Contains(arm.name, "marked-span") || strings.Contains(arm.name, "threshold") {
				src = ovfByType[arm.typ]
			}
			page := cappedPage(src)
			if err := validateAny(c, page); err != nil {
				t.Fatalf("fixture: the built page does not validate: %v", err)
			}
			if arm.typ == PageBufferSidecar {
				if cnt, _ := runMeta(page, ce); cnt == 0 {
					t.Fatal("fixture: the sidecar holds no message")
				}
			}
			arm.rot(page)
			if err := validateAny(c, page); !errors.Is(err, ErrStructure) {
				t.Fatalf("Validate over the rot = %v, want ErrStructure", err)
			}
		})
	}
}

// TestValidatedPagesAreWriterSafe pins the never-weaker direction:
// a rotten page Validate accepts is one every writer runs over
// without a panic or a read outside the page.
func TestValidatedPagesAreWriterSafe(t *testing.T) {
	for _, w := range []int{0, 8} {
		c := testConfig(w)
		c.BufferFence = true
		c.SpillDepth = 2
		pages, side := builtPages(c)
		r := rnd(uint64(w) + 11)
		accepted := map[byte]int{}
		for pi, src := range pages {
			for trial := 0; trial < 400; trial++ {
				page := cappedPage(src)
				chain := cappedPage(side)
				if trial%3 == 0 { // the chain page rots too
					chain[c.contentEnd()-1-r.IntN(64)] = byte(r.IntN(256))
					chain[sidecarRunLo+r.IntN(64)] = byte(r.IntN(256))
				}
				for k, n := 0, 1+r.IntN(3); k < n; k++ {
					var off int
					switch r.IntN(3) {
					case 0:
						off = r.IntN(64)
					case 1:
						off = c.contentEnd() - 1 - r.IntN(64)
					default:
						off = r.IntN(c.PageSize)
					}
					page[off] = byte(r.IntN(256))
				}
				if validateAny(c, page) != nil || ValidateSidecarMessages(c, chain, nil) != nil {
					continue
				}
				accepted[src[0]]++
				func() {
					defer func() {
						if p := recover(); p != nil {
							t.Fatalf("width %d page %d (type %#x) trial %d: a writer panicked over a validated page: %v\n%s", w, pi, src[0], trial, p, debug.Stack())
						}
					}()
					writeEverything(c, page, chain)
				}()
			}
		}
		for _, typ := range []byte{PageLeafInterleaved, PageLeafSegregated, PageBranchPlain, PageBranchSegBase, PageBranchSegBuffer, PageBufferSidecar} {
			if accepted[typ] < 20 {
				t.Fatalf("width %d: only %d rotten pages of type %#x were accepted — the oracle barely drove its writers", w, accepted[typ], typ)
			}
		}
	}
}

// FuzzValidatedPagesAreWriterSafe is the same oracle under the
// fuzzer: any bytes typed as any layout, through Validate, then
// through every writer when accepted.
func FuzzValidatedPagesAreWriterSafe(f *testing.F) {
	c := testConfig(0)
	c.BufferFence = true
	c.SpillDepth = 2
	pages, side := builtPages(c)
	for _, p := range pages {
		f.Add(p[0], p)
	}
	types := []byte{PageLeafInterleaved, PageLeafSegregated, PageBranchPlain, PageBranchSegBase, PageBranchSegBuffer, PageBufferSidecar}
	f.Fuzz(func(t *testing.T, typ byte, data []byte) {
		page := make([]byte, c.PageSize, c.PageSize)
		copy(page, data)
		page[0] = types[int(typ)%len(types)]
		if validateAny(c, page) != nil {
			return
		}
		writeEverything(c, page, cappedPage(side))
	})
}

// ivlOverflowGroup finds the first group whose restart is an overflow key.
func ivlOverflowGroup(c *Config, p []byte) (int, bool) {
	for j := 0; j < pageRestarts(p); j++ {
		if p[restartOff(c, p, j)]&entryKeyExt != 0 {
			return j, true
		}
	}
	return 0, false
}

// ivlFirstValExt finds the first restart whose value is an extent.
func ivlFirstValExt(c *Config, p []byte) (int, bool) {
	for j := 0; j < pageRestarts(p); j++ {
		off := restartOff(c, p, j)
		if p[off]&entryValExt != 0 {
			return off, true
		}
	}
	return 0, false
}

// TestEmptyBuildsValidate pins the emptied-page conventions through
// Build: a leaf or branch built from nothing validates.
func TestEmptyBuildsValidate(t *testing.T) {
	c := testConfig(0)
	for _, l := range leafLayouts() {
		page := make([]byte, c.PageSize)
		l.Build(c, page, nil)
		if err := validateAny(c, page); err != nil {
			t.Fatalf("%s: an empty build does not validate: %v", leafName(l), err)
		}
	}
	// Empty segregated leaf with non-zero PrefixLen must fail validation.
	emptySeg := make([]byte, c.PageSize)
	(LeafSegregated{}).Build(c, emptySeg, nil)
	le.PutUint16(emptySeg[c.contentEnd()-segPrefixLenSize:], 1)
	if err := (LeafSegregated{}).Validate(c, emptySeg); !errors.Is(err, ErrStructure) {
		t.Fatalf("empty segregated leaf with PrefixLen=1 = %v, want ErrStructure", err)
	}
	for _, b := range []branch{BranchPlain{}, BranchSegregated{}, BranchBuffered{}} {
		page := make([]byte, c.PageSize)
		b.Build(c, page, nil, 1)
		if err := validateAny(c, page); err != nil {
			t.Fatalf("type %#x: an empty build does not validate: %v", page[0], err)
		}
	}
	// Segregated/buffered branches must reject PrefixLen != 0 when Count < 2
	// (REQ-format-segregated-branch) on both Validate and reader/splice paths.
	for _, b := range []branch{BranchSegregated{}, BranchBuffered{}} {
		for _, seps := range [][]Sep{nil, {{Key: []byte("solo"), Ptr: 2}}} {
			page := make([]byte, c.PageSize)
			b.Build(c, page, seps, 1)
			le.PutUint16(page[4:], 1) // illegal PrefixLen=1 for Count < 2
			if err := validateAny(c, page); !errors.Is(err, ErrStructure) {
				t.Fatalf("type %#x Count=%d PrefixLen=1 Validate = %v, want ErrStructure", page[0], len(seps), err)
			}
			if _, err := b.Descend(c, page, []byte("a"), nil); !errors.Is(err, ErrStructure) {
				t.Fatalf("type %#x Count=%d PrefixLen=1 Descend = %v, want ErrStructure", page[0], len(seps), err)
			}
			var kb []byte
			if len(seps) == 1 {
				if _, err := b.SepAt(c, page, 0, &kb); !errors.Is(err, ErrStructure) {
					t.Fatalf("type %#x Count=1 PrefixLen=1 SepAt = %v, want ErrStructure", page[0], err)
				}
			}
			if _, err := b.InsertSep(c, page, Sep{Key: []byte("next"), Ptr: 3}, nil); !errors.Is(err, ErrStructure) {
				t.Fatalf("type %#x Count=%d PrefixLen=1 InsertSep = %v, want ErrStructure", page[0], len(seps), err)
			}
			if bb, ok := b.(BranchBuffered); ok {
				// Buffer APIs must reject Count < 2 && PrefixLen != 0 directly
				// via bufBase/bufWindow/bufGeometry rather than reading a
				// PrefixLen-shifted window.
				if _, err := bb.BufferCount(c, page); !errors.Is(err, ErrStructure) {
					t.Fatalf("0x5 Count=%d PrefixLen=1 BufferCount = %v, want ErrStructure", len(seps), err)
				}
				if _, _, err := bb.BufferRead(c, page, []byte("a")); !errors.Is(err, ErrStructure) {
					t.Fatalf("0x5 Count=%d PrefixLen=1 BufferRead = %v, want ErrStructure", len(seps), err)
				}
				if _, err := bb.BufferAt(c, page, 0); !errors.Is(err, ErrStructure) {
					t.Fatalf("0x5 Count=%d PrefixLen=1 BufferAt = %v, want ErrStructure", len(seps), err)
				}
				if _, _, err := bb.ResetBuffer(c, cappedPage(page)); !errors.Is(err, ErrStructure) {
					t.Fatalf("0x5 Count=%d PrefixLen=1 ResetBuffer = %v, want ErrStructure", len(seps), err)
				}
				// Sidecar link check on a Count < 2 && PrefixLen != 0 page.
				linkedPg := cappedPage(page)
				linkedPg[1] |= flagBufferSidecar
				if _, _, err := bb.Sidecar(c, linkedPg); !errors.Is(err, ErrStructure) {
					t.Fatalf("0x5 Count=%d PrefixLen=1 Sidecar = %v, want ErrStructure", len(seps), err)
				}
				// InsertSep with non-zero u16 at the shifted runCount slot:
				// without bufBase rejection, BufferCount would report cnt=1 and
				// InsertSep would silently return (false, nil) instead of ErrStructure.
				shiftedHi := segbPtrBase(c.contentEnd(), 1, len(seps))
				nonZeroCnt := cappedPage(page)
				le.PutUint16(nonZeroCnt[shiftedHi-4:], 1)
				if _, err := bb.InsertSep(c, nonZeroCnt, Sep{Key: []byte("next"), Ptr: 3}, nil); !errors.Is(err, ErrStructure) {
					t.Fatalf("0x5 Count=%d PrefixLen=1 shifted-cnt InsertSep = %v, want ErrStructure", len(seps), err)
				}
			}
		}
	}
}

// TestConfigValidateSpillDepth pins the single bound: Validate refuses
// a spill depth outside [0, MaxSpillDepth] — the internal tier's only
// guard (the public TreeConfig type is a byte, unrepresentable there).
func TestConfigValidateSpillDepth(t *testing.T) {
	base := Config{PageSize: 4096, GroupTarget: 16}
	for _, d := range []int{-1, MaxSpillDepth + 1} {
		c := base
		c.SpillDepth = d
		if err := c.Validate(); err == nil {
			t.Fatalf("Validate accepted spill depth %d", d)
		}
	}
	for _, d := range []int{0, 1, MaxSpillDepth} {
		c := base
		c.SpillDepth = d
		if err := c.Validate(); err != nil {
			t.Fatalf("Validate refused legal spill depth %d: %v", d, err)
		}
	}
}

// TestConfigValidatePageSize pins the geometry rule
// (REQ-format-node-geometry): PageSize is a power of two in [4 KiB,
// 64 KiB] (UnitSize x 2^NodeSizeExp for exponents 0..4), and
// FrameUnits counts 4 KiB allocation units.
func TestConfigValidatePageSize(t *testing.T) {
	ok := []Config{
		{PageSize: 4096, GroupTarget: 16},
		{PageSize: 8192, GroupTarget: 16},
		{PageSize: 16384, GroupTarget: 16},
		{PageSize: 32768, GroupTarget: 16},
		{PageSize: 65536, GroupTarget: 16},
	}
	for _, c := range ok {
		if err := c.Validate(); err != nil {
			t.Fatalf("Validate(%d): %v", c.PageSize, err)
		}
	}
	bad := []Config{
		{PageSize: 0, GroupTarget: 16},
		{PageSize: 1024, GroupTarget: 16},   // below the 4 KiB unit size
		{PageSize: 2048, GroupTarget: 16},   // below the 4 KiB unit size
		{PageSize: 6144, GroupTarget: 16},   // not a power of two
		{PageSize: 131072, GroupTarget: 16}, // above the 64 KiB cap
	}
	for _, c := range bad {
		if err := c.Validate(); err == nil {
			t.Fatalf("Validate accepted page size %d", c.PageSize)
		}
	}
	if got := (&Config{PageSize: 4096}).FrameUnits(); got != 1 {
		t.Fatalf("4 KiB FrameUnits = %d, want 1", got)
	}
	if got := (&Config{PageSize: 8192}).FrameUnits(); got != 2 {
		t.Fatalf("8 KiB FrameUnits = %d, want 2", got)
	}
	if got := (&Config{PageSize: 65536}).FrameUnits(); got != 16 {
		t.Fatalf("64 KiB FrameUnits = %d, want 16", got)
	}
}

// The tests' pre-verdict shapes: every reader and writer answers a
// structure verdict as an error now; a test over a well-formed page
// never meets one, so these shims take the old shape and fail loudly
// on a verdict. The verdict tests call the fallible forms directly.

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func search(l leaf, c *Config, page []byte, key []byte, kb *[]byte, tc TailCompare) ([]byte, *ExtentRef, bool) {
	v, ve, hasVE, ok, err := l.Search(c, page, key, kb, tc)
	must(err)
	if hasVE {
		return v, &ve, ok
	}
	return v, nil, ok
}

func insert(l leaf, c *Config, page []byte, sc *Scratch, e Entry, tc TailCompare) bool {
	ok, err := l.Insert(c, page, sc, e, tc)
	must(err)
	return ok
}

func del(l leaf, c *Config, page []byte, sc *Scratch, key []byte, tc TailCompare) ([]ExtentRef, bool) {
	freed, ok, err := l.Delete(c, page, sc, key, tc)
	must(err)
	return freed, ok
}

func decodeAll(l leaf, c *Config, page []byte, kb *[]byte, sink func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef)) {
	must(l.DecodeAll(c, page, kb, sink))
}

func seekGroup(l leaf, c *Config, page []byte, key []byte, tc TailCompare) int {
	j, err := l.SeekGroup(c, page, key, tc)
	must(err)
	return j
}

func decodeGroup(l leaf, c *Config, page []byte, j int, kb *[]byte, sink func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef)) {
	must(l.DecodeGroup(c, page, j, kb, sink))
}

type leafWalker interface {
	leaf
	extentWalker
}

type extentWalker interface {
	RemapExtents(c *Config, page []byte, remap func(UnitID) (UnitID, bool)) (int, error)
	ExtentRefs(c *Config, page []byte, keyExt func(KeyExtentRef), valExt func(ExtentRef)) error
}

func remapExtents(l extentWalker, c *Config, page []byte, remap func(UnitID) (UnitID, bool)) int {
	n, err := l.RemapExtents(c, page, remap)
	must(err)
	return n
}

func extentRefs(l extentWalker, c *Config, page []byte, keyExt func(KeyExtentRef), valExt func(ExtentRef)) {
	must(l.ExtentRefs(c, page, keyExt, valExt))
}

func descend(b branch, c *Config, page []byte, key []byte, tc TailCompare) UnitID {
	id, err := b.Descend(c, page, key, tc)
	must(err)
	return id
}

func descendIdx(b branch, c *Config, page []byte, key []byte, tc TailCompare) (int, UnitID) {
	i, id, err := b.DescendIdx(c, page, key, tc)
	must(err)
	return i, id
}

func sepAt(b branch, c *Config, page []byte, i int, kb *[]byte) Sep {
	s, err := b.SepAt(c, page, i, kb)
	must(err)
	return s
}

func decodeSeps(b branch, c *Config, page []byte, kb *[]byte, sink func(s Sep)) {
	must(b.DecodeAll(c, page, kb, sink))
}

func insertSep(b branch, c *Config, page []byte, s Sep, tc TailCompare) bool {
	ok, err := b.InsertSep(c, page, s, tc)
	must(err)
	return ok
}

func remapSepExtents(b branch, c *Config, page []byte, remap func(UnitID) (UnitID, bool)) int {
	n, err := b.RemapSepExtents(c, page, remap)
	must(err)
	return n
}

func sepExtentRefs(b branch, c *Config, page []byte, keyExt func(KeyExtentRef)) {
	must(b.SepExtentRefs(c, page, keyExt))
}

func children(b branch, c *Config, page []byte, f func(UnitID)) {
	kids, err := b.AppendChildren(c, page, nil)
	must(err)
	for _, id := range kids {
		f(id)
	}
}

func appendMessage(l BranchBuffered, c *Config, page []byte, m Msg) bool {
	ok, err := l.AppendMessage(c, page, m)
	must(err)
	return ok
}

func bufferCount(l BranchBuffered, c *Config, page []byte) int {
	n, err := l.BufferCount(c, page)
	must(err)
	return n
}

func bufferAt(l BranchBuffered, c *Config, page []byte, i int) Msg {
	m, err := l.BufferAt(c, page, i)
	must(err)
	return m
}

func mergedRun(l BranchBuffered, c *Config, page []byte, chain []ChainPage, sc *Scratch, dst []Msg) []Msg {
	out, err := l.MergedRun(c, page, chain, sc, dst)
	must(err)
	return out
}

func bufferRead(l BranchBuffered, c *Config, page []byte, key []byte) (Msg, bool) {
	m, ok, err := l.BufferRead(c, page, key)
	must(err)
	return m, ok
}

func sidecar(l BranchBuffered, c *Config, page []byte) (UnitID, bool) {
	id, ok, err := l.Sidecar(c, page)
	must(err)
	return id, ok
}

func resetBuffer(l BranchBuffered, c *Config, page []byte) (UnitID, bool) {
	id, ok, err := l.ResetBuffer(c, page)
	must(err)
	return id, ok
}

func setSidecar(l BranchBuffered, c *Config, page []byte, side []byte, id UnitID) bool {
	ok, err := l.SetSidecar(c, page, side, id)
	must(err)
	return ok
}

func relinkSidecar(l BranchBuffered, c *Config, page []byte, id UnitID) bool {
	ok, err := l.RelinkSidecar(c, page, id)
	must(err)
	return ok
}

func spillMessage(l BranchBuffered, c *Config, page []byte, side []byte, sc *Scratch, m Msg) bool {
	ok, err := l.SpillMessage(c, page, side, sc, m)
	must(err)
	return ok
}

func sidecarCount(c *Config, side []byte) int {
	n, err := SidecarCount(c, side)
	must(err)
	return n
}

func sidecarRead(c *Config, side []byte, key []byte) (Msg, bool) {
	m, ok, err := SidecarRead(c, side, key)
	must(err)
	return m, ok
}

func mergedSeps(c *Config, b branch, page []byte, sc *Scratch, s *Sep, tc TailCompare) []Sep {
	out, err := MergedSeps(c, b, page, sc, s, tc)
	must(err)
	return out
}

func mergedEntries(c *Config, l leaf, page []byte, sc *Scratch, e *Entry, tc TailCompare) []Entry {
	out, err := MergedEntries(c, l, page, sc, e, tc)
	must(err)
	return out
}

// The window and offset helpers in their pre-struct shapes, for the
// tests that read a page's geometry piecewise.
func windowOf(c *Config, page []byte) (lo, hi int, ok bool, err error) {
	g, ok, err := bufWindow(c, page)
	return g.lo, g.hi, ok, err
}

func geometryOf(c *Config, page []byte) (lo, hi int, ok bool, err error) {
	g, ok, err := bufGeometry(c, page)
	return g.lo, g.hi, ok, err
}

func fenceOffOf(c *Config, page []byte) int {
	g, _, err := bufGeometry(c, page)
	must(err)
	return g.fenceOff()
}

func sidOffOf(c *Config, page []byte) int {
	g, _, err := bufGeometry(c, page)
	must(err)
	return g.sidOff()
}
