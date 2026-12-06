package node

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"testing"
)

func TestLeafBranchEnumerationsGroupCapAndScratchRelease(t *testing.T) {
	lt := LeafTypes()
	if lt != [2]byte{PageLeafInterleaved, PageLeafSegregated} {
		t.Fatalf("LeafTypes() = %v", lt)
	}
	bt := BranchTypes()
	if bt != [3]byte{PageBranchPlain, PageBranchSegBase, PageBranchSegBuffer} {
		t.Fatalf("BranchTypes() = %v", bt)
	}

	for _, tc := range []struct {
		gt   int
		want int
	}{
		{1, 4},
		{16, 64},
		{63, 252},
		{64, 255},
		{128, 255},
	} {
		c := &Config{PageSize: 4096, GroupTarget: tc.gt}
		if got := GroupCap(c); got != tc.want {
			t.Fatalf("GroupCap(%d) = %d, want %d", tc.gt, got, tc.want)
		}
	}

	var sc Scratch
	sc.ents = []Entry{{Key: []byte("k"), Val: []byte("v")}}
	sc.seps = []Sep{{Key: []byte("s"), Ptr: 7}}
	sc.msgs = []Msg{{Key: []byte("m"), Val: []byte("v")}}
	sc.merged = []Msg{{Key: []byte("mm"), Val: []byte("vv")}}
	entsBacking := sc.ents[:1]
	sepsBacking := sc.seps[:1]
	msgsBacking := sc.msgs[:1]
	mergedBacking := sc.merged[:1]

	sc.ReleasePages()
	if len(sc.ents) != 0 || len(sc.seps) != 0 || len(sc.msgs) != 0 || len(sc.merged) != 0 {
		t.Fatal("ReleasePages did not reset scratch lengths to 0")
	}
	if entsBacking[0].Key != nil || entsBacking[0].Val != nil {
		t.Fatal("ReleasePages retained Entry slice references in backing array")
	}
	if sepsBacking[0].Key != nil {
		t.Fatal("ReleasePages retained Sep slice references in backing array")
	}
	if msgsBacking[0].Key != nil || msgsBacking[0].Val != nil {
		t.Fatal("ReleasePages retained Msg slice references in backing array")
	}
	if mergedBacking[0].Key != nil || mergedBacking[0].Val != nil {
		t.Fatal("ReleasePages retained merged Msg slice references in backing array")
	}
}

func TestLeafGroupCountsClipAndBuildLeafGroupsMatrix(t *testing.T) {
	cfg := &Config{PageSize: 4096, GroupTarget: 4, Checksums: true}
	cfg.InlineT = DeriveInlineT(cfg)

	entries := make([]Entry, 14)
	for i := range entries {
		entries[i] = Entry{
			Key: fmt.Appendf(nil, "prefix/item-%04d", i),
			Val: fmt.Appendf(nil, "val-%04d", i),
		}
	}
	customGroups := []uint8{3, 5, 2, 4}

	for _, leafType := range LeafTypes() {
		page := make([]byte, cfg.PageSize)
		used := BuildLeafGroups(cfg, leafType, page, entries, customGroups)
		if used <= 0 || used > cfg.PageSize {
			t.Fatalf("leafType=%#x BuildLeafGroups used=%d", leafType, used)
		}

		gotGroups, ok := LeafGroupCounts(cfg, page, nil)
		if !ok || !slices.Equal(gotGroups, customGroups) {
			t.Fatalf("leafType=%#x LeafGroupCounts = (%v, %v), want (%v, true)", leafType, gotGroups, ok, customGroups)
		}

		// Clip across interior boundaries [2, 11): surviving counts from {3,5,2,4} -> {1,5,2,1}.
		clipped := ClipGroupCounts(nil, gotGroups, 2, 11)
		wantClipped := []uint8{1, 5, 2, 1}
		if !slices.Equal(clipped, wantClipped) {
			t.Fatalf("ClipGroupCounts = %v, want %v", clipped, wantClipped)
		}
		if empty := ClipGroupCounts(clipped, gotGroups, 5, 5); len(empty) != 0 {
			t.Fatalf("ClipGroupCounts empty = %v, want empty", empty)
		}

		subPage := make([]byte, cfg.PageSize)
		subEntries := entries[2:11]
		if subUsed := BuildLeafGroups(cfg, leafType, subPage, subEntries, clipped); subUsed <= 0 {
			t.Fatalf("leafType=%#x sub BuildLeafGroups used=%d", leafType, subUsed)
		}
		var sc Scratch
		decoded, err := MergedEntries(cfg, mustLeafLayout(leafType), subPage, &sc, nil, nil)
		if err != nil {
			t.Fatalf("leafType=%#x MergedEntries: %v", leafType, err)
		}
		if len(decoded) != len(subEntries) {
			t.Fatalf("decoded len = %d, want %d", len(decoded), len(subEntries))
		}
		for i := range subEntries {
			if !bytes.Equal(decoded[i].Key, subEntries[i].Key) || !bytes.Equal(decoded[i].Val, subEntries[i].Val) {
				t.Fatalf("entry %d = (%q,%q), want (%q,%q)", i, decoded[i].Key, decoded[i].Val, subEntries[i].Key, subEntries[i].Val)
			}
		}

		// Corrupting page entry count or setting a zero restart count must fail LeafGroupCounts.
		corruptSum := append([]byte(nil), subPage...)
		binary.LittleEndian.PutUint16(corruptSum[2:4], 99)
		if _, ok := LeafGroupCounts(cfg, corruptSum, nil); ok {
			t.Fatalf("leafType=%#x LeafGroupCounts accepted mismatched pageCount", leafType)
		}
		if _, ok := LeafGroupCounts(cfg, subPage[:10], nil); ok {
			t.Fatalf("leafType=%#x LeafGroupCounts accepted truncated page", leafType)
		}
	}

	if got := BuildLeafGroups(cfg, 0xFF, make([]byte, cfg.PageSize), entries, customGroups); got != 0 {
		t.Fatalf("BuildLeafGroups(invalid type) = %d, want 0", got)
	}
}

func mustLeafLayout(t byte) leaf {
	switch t {
	case PageLeafInterleaved:
		return LeafInterleaved{}
	case PageLeafSegregated:
		return LeafSegregated{}
	default:
		panic("unexpected leaf type")
	}
}

func TestWidenSuffixBoundsKeyAndPairMatrix(t *testing.T) {
	cfg := &Config{PageSize: 4096, SuffixWidth: 8, GroupTarget: 16}
	page := make([]byte, cfg.PageSize)
	// Initialize empty suffix interval: min = all-FF, max = all-00.
	for i := 0; i < boundLen; i++ {
		page[suffixBoundsOff+i] = 0xFF
		page[suffixBoundsOff+boundLen+i] = 0x00
	}

	// Key shorter than SuffixWidth contributes nothing.
	WidenSuffixBoundsKey(cfg, page, []byte("short"))
	mn, mx := SuffixBoundsU64(cfg, page)
	if mn != ^uint64(0) || mx != 0 {
		t.Fatalf("after short key: bounds = (%#x, %#x), want empty (^0, 0)", mn, mx)
	}

	// Empty-interval child pair contributes nothing.
	WidenSuffixBoundsPair(cfg, page, [boundLen]byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}, [boundLen]byte{})
	mn, mx = SuffixBoundsU64(cfg, page)
	if mn != ^uint64(0) || mx != 0 {
		t.Fatalf("after empty pair: bounds = (%#x, %#x), want empty (^0, 0)", mn, mx)
	}

	// Widen with a concrete suffixed key, then widen further via WidenSuffixBoundsPair.
	var k1 [12]byte
	copy(k1[:4], "row/")
	binary.BigEndian.PutUint64(k1[4:], 0x0000_0020_0000_0000)
	WidenSuffixBoundsKey(cfg, page, k1[:])
	mn, mx = SuffixBoundsU64(cfg, page)
	if mn != 0x0000_0020_0000_0000 || mx != 0x0000_0020_0000_0000 {
		t.Fatalf("after k1: bounds = (%#x, %#x)", mn, mx)
	}

	var childMin, childMax [boundLen]byte
	binary.BigEndian.PutUint64(childMin[:], 0x0000_0010_0000_0005)
	binary.BigEndian.PutUint64(childMax[:], 0x0000_0090_0000_00AA)
	WidenSuffixBoundsPair(cfg, page, childMin, childMax)
	mn, mx = SuffixBoundsU64(cfg, page)
	if mn != 0x0000_0010_0000_0005 || mx != 0x0000_0090_0000_00AA {
		t.Fatalf("after child pair: bounds = (%#x, %#x), want (0x1000000005, 0x90000000aa)", mn, mx)
	}

	// Narrower child pair must not shrink existing bounds.
	var innerMin, innerMax [boundLen]byte
	binary.BigEndian.PutUint64(innerMin[:], 0x0000_0030_0000_0000)
	binary.BigEndian.PutUint64(innerMax[:], 0x0000_0040_0000_0000)
	WidenSuffixBoundsPair(cfg, page, innerMin, innerMax)
	mn2, mx2 := SuffixBoundsU64(cfg, page)
	if mn2 != mn || mx2 != mx {
		t.Fatalf("narrower pair mutated bounds: (%#x, %#x) != (%#x, %#x)", mn2, mx2, mn, mx)
	}

	// SuffixWidth == 0 reports (^0, 0).
	noSfx := &Config{PageSize: 4096, SuffixWidth: 0}
	if a, b := SuffixBoundsU64(noSfx, page); a != ^uint64(0) || b != 0 {
		t.Fatalf("SuffixBoundsU64(SuffixWidth=0) = (%#x, %#x), want (^0, 0)", a, b)
	}
}
