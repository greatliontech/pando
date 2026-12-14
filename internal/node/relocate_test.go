package node

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

// TestRemapExtentsProperty pins the remap walks to the decode walks:
// remapping every ref by a fixed shift must be visible to DecodeAll
// exactly, and remapping back must restore the page byte-identically —
// the walks touch nothing but ref Page fields.
func TestRemapExtentsProperty(t *testing.T) {
	c := &Config{PageSize: 4096, GroupTarget: 4, InlineT: 32}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(0xE87, 11))
	const shift = 100000

	entries := func(n int) []Entry {
		es := make([]Entry, 0, n)
		for i := 0; i < n; i++ {
			k := []byte(fmt.Sprintf("key/%06d/%08x", i, rng.Uint32()))
			e := Entry{Key: k}
			switch i % 3 {
			case 0: // inline value
				e.Val = []byte(fmt.Sprintf("val-%d", i))
			case 1: // value extent
				e.ValExt = &ExtentRef{Page: UnitID(1000 + i), Len: uint64(200 + i)}
			case 2: // key extent + value extent
				long := append(k, bytes.Repeat([]byte{byte(i)}, 60)...)
				e.Key = long
				e.KeyExt = &KeyExtentRef{Page: UnitID(5000 + i), Len: uint32(len(long))}
				e.ValExt = &ExtentRef{Page: UnitID(9000 + i), Len: uint64(100 + i)}
			}
			es = append(es, e)
		}
		return es
	}

	t.Run("leaves", func(t *testing.T) {
		for _, l := range []leafWalker{LeafInterleaved{}, LeafSegregated{}} {
			page := make([]byte, c.PageSize)
			es := entries(24)
			n := l.Build(c, page, es)
			if n == 0 {
				t.Fatal("build placed nothing")
			}
			orig := append([]byte(nil), page...)
			fwd := func(id UnitID) (UnitID, bool) { return id + shift, true }
			var want int
			for _, e := range es[:n] {
				if e.KeyExt != nil {
					want++
				}
				if e.ValExt != nil {
					want++
				}
			}
			if got := remapExtents(l, c, page, fwd); got != want {
				t.Fatalf("%T: remapped %d refs, want %d", l, got, want)
			}
			// Every decoded ref shifted; content identical.
			var kb []byte
			i := 0
			decodeAll(l, c, page, &kb, func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef) {
				e := es[i]
				wantK := e.Key
				if e.KeyExt != nil {
					wantK = e.Key[:32] // resident prefix (InlineT)
				}
				if !bytes.Equal(k, wantK) {
					t.Fatalf("%T entry %d: key changed", l, i)
				}
				if (ke != nil) != (e.KeyExt != nil) || (ve != nil) != (e.ValExt != nil) {
					t.Fatalf("%T entry %d: ref shape changed", l, i)
				}
				if ke != nil && (ke.Page != e.KeyExt.Page+shift || ke.Len != e.KeyExt.Len) {
					t.Fatalf("%T entry %d: keyExt %+v", l, i, ke)
				}
				if ve != nil && (ve.Page != e.ValExt.Page+shift || ve.Len != e.ValExt.Len) {
					t.Fatalf("%T entry %d: valExt %+v", l, i, ve)
				}
				i++
			})
			if i != n {
				t.Fatalf("%T: decoded %d entries, want %d", l, i, n)
			}
			// Involution: shifting back restores the exact bytes.
			back := func(id UnitID) (UnitID, bool) { return id - shift, true }
			remapExtents(l, c, page, back)
			if !bytes.Equal(page, orig) {
				t.Fatalf("%T: remap is not an involution", l)
			}
		}
	})

	t.Run("branches", func(t *testing.T) {
		for _, br := range []branch{BranchPlain{}, BranchSegregated{}, BranchBuffered{}} {
			page := make([]byte, c.PageSize)
			seps := make([]Sep, 0, 12)
			for i := 0; i < 12; i++ {
				k := []byte(fmt.Sprintf("sep/%06d", i*7))
				s := Sep{Key: k, Ptr: UnitID(50 + i)}
				if i%2 == 1 {
					long := append(k, bytes.Repeat([]byte{0xAA}, 50)...)
					s.Key = long
					s.KeyExt = &KeyExtentRef{Page: UnitID(7000 + i), Len: uint32(len(long))}
				}
				seps = append(seps, s)
			}
			n := br.Build(c, page, seps, UnitID(49))
			if n == 0 {
				t.Fatal("build placed nothing")
			}
			orig := append([]byte(nil), page...)
			fwd := func(id UnitID) (UnitID, bool) { return id + shift, true }
			var want int
			for _, s := range seps[:n] {
				if s.KeyExt != nil {
					want++
				}
			}
			if got := remapSepExtents(br, c, page, fwd); got != want {
				t.Fatalf("%T: remapped %d refs, want %d", br, got, want)
			}
			var kb []byte
			i := 0
			decodeSeps(br, c, page, &kb, func(s Sep) {
				e := seps[i]
				if (s.KeyExt != nil) != (e.KeyExt != nil) {
					t.Fatalf("%T sep %d: ref shape changed", br, i)
				}
				if s.KeyExt != nil && (s.KeyExt.Page != e.KeyExt.Page+shift || s.KeyExt.Len != e.KeyExt.Len) {
					t.Fatalf("%T sep %d: keyExt %+v", br, i, s.KeyExt)
				}
				if s.Ptr != e.Ptr {
					t.Fatalf("%T sep %d: ptr changed", br, i)
				}
				i++
			})
			if i != n {
				t.Fatalf("%T: decoded %d seps, want %d", br, i, n)
			}
			back := func(id UnitID) (UnitID, bool) { return id - shift, true }
			remapSepExtents(br, c, page, back)
			if !bytes.Equal(page, orig) {
				t.Fatalf("%T: remap is not an involution", br)
			}
		}
	})
}

// TestExtentRefsProperty pins the read-only reference scan to the
// decode walks: over generated pages of every layout, ExtentRefs /
// SepExtentRefs must enumerate exactly the references DecodeAll
// surfaces — same pages, same lengths, same SEQUENCE (visit promises
// entry order) — while never touching the page (byte-identical
// before and after). The scan
// shares its traversal with RemapExtents, so the remap property test
// and this one pin the shared walk from both sides.
func TestExtentRefsProperty(t *testing.T) {
	c := &Config{PageSize: 4096, GroupTarget: 4, InlineT: 32}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(0x5EF5, 7))

	entries := func(n int) []Entry {
		es := make([]Entry, 0, n)
		for i := 0; i < n; i++ {
			k := []byte(fmt.Sprintf("key/%06d/%08x", i, rng.Uint32()))
			e := Entry{Key: k}
			// Overflow keys force restarts, so they are SPACED (every
			// 8th) wider than GroupTarget and most other entries carry
			// value extents: plain restart groups then hold RUNS of
			// delta refs, and the sequence pin covers intra-group
			// order, not just group order.
			switch {
			case i%8 == 5:
				long := append(k, bytes.Repeat([]byte{byte(i)}, 60)...)
				e.Key = long
				e.KeyExt = &KeyExtentRef{Page: UnitID(5000 + i), Len: uint32(len(long))}
				e.ValExt = &ExtentRef{Page: UnitID(9000 + i), Len: uint64(100 + i)}
			case i%8 == 0:
				e.Val = []byte(fmt.Sprintf("val-%d", i))
			default:
				e.ValExt = &ExtentRef{Page: UnitID(1000 + i), Len: uint64(200 + i)}
			}
			es = append(es, e)
		}
		return es
	}
	type ref struct {
		page UnitID
		l    uint64
		key  bool
	}

	t.Run("leaves", func(t *testing.T) {
		for _, l := range []leafWalker{LeafInterleaved{}, LeafSegregated{}} {
			for trial := 0; trial < 8; trial++ {
				page := make([]byte, c.PageSize)
				n := l.Build(c, page, entries(6+trial*4))
				if n == 0 {
					t.Fatal("build placed nothing")
				}
				orig := append([]byte(nil), page...)
				var kb []byte
				// SEQUENCE equality, not multiset: visit promises refs
				// in entry order, and the scan must deliver exactly
				// the decode's order.
				var want []ref
				decodeAll(l, c, page, &kb, func(_, _ []byte, ke *KeyExtentRef, ve *ExtentRef) {
					if ke != nil {
						want = append(want, ref{ke.Page, uint64(ke.Len), true})
					}
					if ve != nil {
						want = append(want, ref{ve.Page, ve.Len, false})
					}
				})
				var got []ref
				extentRefs(l, c, page,
					func(ke KeyExtentRef) { got = append(got, ref{ke.Page, uint64(ke.Len), true}) },
					func(ve ExtentRef) { got = append(got, ref{ve.Page, ve.Len, false}) })
				if len(got) != len(want) {
					t.Fatalf("%T trial %d: %d refs scanned, decode surfaces %d", l, trial, len(got), len(want))
				}
				for i := range want {
					if got[i] != want[i] {
						t.Fatalf("%T trial %d: ref %d scanned as %+v, decode surfaces %+v", l, trial, i, got[i], want[i])
					}
				}
				if !bytes.Equal(page, orig) {
					t.Fatalf("%T trial %d: the scan mutated the page", l, trial)
				}
			}
		}
	})

	t.Run("branches", func(t *testing.T) {
		seps := func(n int) []Sep {
			ss := make([]Sep, 0, n)
			for i := 0; i < n; i++ {
				k := []byte(fmt.Sprintf("sep/%06d", i*7))
				s := Sep{Key: k, Ptr: UnitID(100 + i)}
				if i%3 == 2 {
					long := append(k, bytes.Repeat([]byte{byte(i)}, 50)...)
					s.Key = long
					s.KeyExt = &KeyExtentRef{Page: UnitID(7000 + i), Len: uint32(len(long))}
				}
				ss = append(ss, s)
			}
			return ss
		}
		for _, b := range []branch{BranchPlain{}, BranchSegregated{}, BranchBuffered{}} {
			for trial := 0; trial < 8; trial++ {
				page := make([]byte, c.PageSize)
				// n ≡ 0 mod 3 puts an overflow separator at the LAST
				// slot (i%3==2 at i=n-1), covering the sentinel
				// arithmetic segbSlot(c, page, i+1) at the boundary.
				ss := seps(6 + trial*3)
				n := b.Build(c, page, ss, 1)
				if n != len(ss) {
					t.Fatalf("build placed %d of %d — the last-slot overflow coverage claim is void", n, len(ss))
				}
				orig := append([]byte(nil), page...)
				var kb []byte
				var want []ref
				decodeSeps(b, c, page, &kb, func(s Sep) {
					if s.KeyExt != nil {
						want = append(want, ref{s.KeyExt.Page, uint64(s.KeyExt.Len), true})
					}
				})
				var got []ref
				sepExtentRefs(b, c, page, func(ke KeyExtentRef) { got = append(got, ref{ke.Page, uint64(ke.Len), true}) })
				if len(got) != len(want) {
					t.Fatalf("%T trial %d: %d refs scanned, decode surfaces %d", b, trial, len(got), len(want))
				}
				for i := range want {
					if got[i] != want[i] {
						t.Fatalf("%T trial %d: ref %d scanned as %+v, decode surfaces %+v", b, trial, i, got[i], want[i])
					}
				}
				if !bytes.Equal(page, orig) {
					t.Fatalf("%T trial %d: the scan mutated the page", b, trial)
				}
			}
		}
	})
}

// TestChildrenProperty is the children-vs-decode differential: for
// every branch layout, the header-only child walk yields exactly the
// pointer SEQUENCE the full decode surfaces — Ptr0 first, then each
// separator's pointer in order. Order is load-bearing (the relocation
// walk's resume indices address children positionally), so the pin is
// sequence equality, not multiset equality; the walk must also leave
// the page bytes untouched.
func TestChildrenProperty(t *testing.T) {
	c := &Config{PageSize: 4096, GroupTarget: 4, InlineT: 32}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	seps := func(n int) []Sep {
		ss := make([]Sep, 0, n)
		for i := 0; i < n; i++ {
			k := []byte(fmt.Sprintf("sep/%06d", i*7))
			s := Sep{Key: k, Ptr: UnitID(100 + i)}
			if i%3 == 2 {
				long := append(k, bytes.Repeat([]byte{byte(i)}, 50)...)
				s.Key = long
				s.KeyExt = &KeyExtentRef{Page: UnitID(7000 + i), Len: uint32(len(long))}
			}
			ss = append(ss, s)
		}
		return ss
	}
	for _, b := range []branch{BranchPlain{}, BranchSegregated{}, BranchBuffered{}} {
		for trial := 0; trial < 8; trial++ {
			page := make([]byte, c.PageSize)
			// n ≡ 0 mod 3 puts an overflow separator at the LAST slot,
			// covering the pointer offset past a trailing key-extent
			// record (plain) and the sentinel boundary (segregated).
			ss := seps(6 + trial*3)
			n := b.Build(c, page, ss, UnitID(42+trial))
			if n != len(ss) {
				t.Fatalf("build placed %d of %d — the last-slot overflow coverage claim is void", n, len(ss))
			}
			orig := append([]byte(nil), page...)
			var kb []byte
			want := []UnitID{b.Ptr0(c, page)}
			decodeSeps(b, c, page, &kb, func(s Sep) { want = append(want, s.Ptr) })
			var got []UnitID
			children(b, c, page, func(kid UnitID) { got = append(got, kid) })
			if len(got) != len(want) {
				t.Fatalf("%T trial %d: %d children walked, decode surfaces %d", b, trial, len(got), len(want))
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("%T trial %d: child %d walked as %d, decode surfaces %d", b, trial, i, got[i], want[i])
				}
			}
			if !bytes.Equal(page, orig) {
				t.Fatalf("%T trial %d: the child walk mutated the page", b, trial)
			}
		}
	}
}

// TestLeafExtentWalksRefuseForeign: each leaf layout's extent walk and
// remap on the OTHER layout's page — built with a key extent and two
// value extents — enumerate nothing and rewrite nothing, byte-untouched;
// the owner's walk is the control.
func TestLeafExtentWalksRefuseForeign(t *testing.T) {
	type leafExt = leafWalker
	layouts := []leafExt{LeafInterleaved{}, LeafSegregated{}}
	cfg := testConfig(0)
	cfg.InlineT = 64
	for _, owner := range layouts {
		store := extStore{}
		full := append(bytes.Repeat([]byte{0x51}, cfg.inlineT()), []byte("tail-bytes")...)
		ovf := store.addKey(cfg, full, nil, 0xEE)
		ovf.ValExt = &ExtentRef{Page: 0xEF, Len: 777}
		es := []Entry{{Key: []byte("aaa"), ValExt: &ExtentRef{Page: 0xE0, Len: 42}}, ovf}
		page := make([]byte, cfg.PageSize)
		if owner.Build(cfg, page, es) != 2 {
			t.Fatalf("%#x: build failed", owner.Type())
		}
		refs := 0
		extentRefs(owner, cfg, page, func(KeyExtentRef) { refs++ }, func(ExtentRef) { refs++ })
		if refs != 3 {
			t.Fatalf("%#x: control enumerated %d refs, want 3", owner.Type(), refs)
		}
		for _, other := range layouts {
			if other.Type() == owner.Type() {
				continue
			}
			snap := bytes.Clone(page)
			n := 0
			extentRefs(other, cfg, page, func(KeyExtentRef) { n++ }, func(ExtentRef) { n++ })
			if n != 0 {
				t.Fatalf("%#x walked %d refs on a %#x page", other.Type(), n, owner.Type())
			}
			if r := remapExtents(other, cfg, page, func(id UnitID) (UnitID, bool) { return id + 1, true }); r != 0 {
				t.Fatalf("%#x remapped %d refs on a %#x page", other.Type(), r, owner.Type())
			}
			if !bytes.Equal(page, snap) {
				t.Fatalf("%#x's refused walk mutated a %#x page", other.Type(), owner.Type())
			}
		}
	}
}

func TestSepExtentWalksInlineSpanAndCellBounds(t *testing.T) {
	cfg := testConfig(0)
	seps := []Sep{
		{Key: []byte("alpha"), Ptr: 10},
		{Key: []byte("bravo"), Ptr: 20},
		{Key: []byte("charlie"), Ptr: 30},
	}

	// 1. BranchPlain (0x03): inline cell off < dirEnd and off + kl + 8 > ce rejected by SepExtentRefs & RemapSepExtents.
	plain := BranchPlain{}
	pPage := make([]byte, cfg.PageSize)
	if plain.Build(cfg, pPage, seps, 1) != 3 {
		t.Fatal("BranchPlain.Build failed")
	}
	if err := plain.SepExtentRefs(cfg, pPage, func(KeyExtentRef) {}); err != nil {
		t.Fatalf("BranchPlain positive control failed: %v", err)
	}
	bs := branchStart(cfg)
	_, dirEnd, ce, _ := plainDir(cfg, pPage)

	badLow := bytes.Clone(pPage)
	le.PutUint16(badLow[bs+plainDirEntry*1:], uint16(dirEnd-1))
	if err := plain.SepExtentRefs(cfg, badLow, func(KeyExtentRef) {}); !errors.Is(err, ErrStructure) {
		t.Fatalf("BranchPlain.SepExtentRefs accepted off < dirEnd: %v", err)
	}
	if _, err := plain.RemapSepExtents(cfg, badLow, func(id UnitID) (UnitID, bool) { return id, false }); !errors.Is(err, ErrStructure) {
		t.Fatalf("BranchPlain.RemapSepExtents accepted off < dirEnd: %v", err)
	}

	badHigh := bytes.Clone(pPage)
	_, kl1, _ := plainRecord(cfg, badHigh, 1)
	le.PutUint16(badHigh[bs+plainDirEntry*1:], uint16(ce-(kl1+8)+1))
	if err := plain.SepExtentRefs(cfg, badHigh, func(KeyExtentRef) {}); !errors.Is(err, ErrStructure) {
		t.Fatalf("BranchPlain.SepExtentRefs accepted off+kl+8 > ce: %v", err)
	}
	if _, err := plain.RemapSepExtents(cfg, badHigh, func(id UnitID) (UnitID, bool) { return id, false }); !errors.Is(err, ErrStructure) {
		t.Fatalf("BranchPlain.RemapSepExtents accepted off+kl+8 > ce: %v", err)
	}

	// 2. BranchSegregated (0x04) & BranchBuffered (0x05): inline slot off > end and end > heapEnd rejected.
	type segbWalker interface {
		branch
		SepExtentRefs(c *Config, page []byte, keyExt func(KeyExtentRef)) error
		RemapSepExtents(c *Config, page []byte, remap func(UnitID) (UnitID, bool)) (int, error)
	}
	for _, tc := range []struct {
		name       string
		b          segbWalker
		headStride int
	}{
		{"segregated", BranchSegregated{}, head4Size},
		{"buffered", BranchBuffered{}, 0},
	} {
		sPage := make([]byte, cfg.PageSize)
		if tc.b.Build(cfg, sPage, seps, 1) != 3 {
			t.Fatalf("%s Build failed", tc.name)
		}
		if err := tc.b.SepExtentRefs(cfg, sPage, func(KeyExtentRef) {}); err != nil {
			t.Fatalf("%s positive control failed: %v", tc.name, err)
		}
		_, _, dirBase, _, _, _, _, _ := segbDirAt(cfg, sPage, tc.headStride)

		// Verify end > heapEnd is caught immediately on slot 1 BEFORE slot 2 is ever visited:
		// make slot 0 a valid overflow separator (so RemapSepExtents/SepExtentRefs would invoke the callback on slot 0,
		// and if slot 1's end > heapEnd were not checked at slot 1, slot 2 with valid-looking marked cut would also fire!).
		cfgOvf := testConfig(0)
		cfgOvf.InlineT = 64
		it := cfgOvf.inlineT()
		ovfKey2 := append(bytes.Repeat([]byte("z"), it), "tail2"...)
		mixedSeps := []Sep{
			{Key: []byte("aaa"), Ptr: 10},
			{Key: []byte("mmm"), Ptr: 20},
			{Key: ovfKey2, Ptr: 30, KeyExt: &KeyExtentRef{Page: 303, Len: uint32(len(ovfKey2))}},
		}
		mPage := make([]byte, cfgOvf.PageSize)
		if tc.b.Build(cfgOvf, mPage, mixedSeps, 1) != 3 {
			t.Fatalf("%s mixed Build failed", tc.name)
		}
		_, _, mDirBase, mHB, mHeapEnd, _, _, _ := segbDirAt(cfgOvf, mPage, tc.headStride)
		mPLen := pagePrefix(mPage)
		// Craft slot 1 as a marked overflow separator whose span [off1, end1) straddles mHeapEnd
		// (off1 = mHeapEnd - (it - mPLen), end1 = mHeapEnd + keyExtSize > mHeapEnd) with a forged
		// KeyExtentRef at mHB+mHeapEnd (outside the suffix heap!). Without the per-slot end > heapEnd
		// guard, slot 1 would invoke the callback (and RemapSepExtents would overwrite 8 bytes past
		// DataEnd in-place!) before slot 2 detects off2 > mHeapEnd.
		badEnd := bytes.Clone(mPage)
		forgedOff1 := mHeapEnd - (it - mPLen)
		forgedEnd1 := mHeapEnd + keyExtSize
		putKeyExt(badEnd[mHB+mHeapEnd:], KeyExtentRef{Page: 999, Len: uint32(it + 10)})
		le.PutUint16(badEnd[mDirBase+2*1:], uint16(forgedOff1|ovfMark))
		le.PutUint16(badEnd[mDirBase+2*2:], uint16(forgedEnd1|ovfMark))
		var seenPages []UnitID
		if err := tc.b.SepExtentRefs(cfgOvf, badEnd, func(ke KeyExtentRef) { seenPages = append(seenPages, ke.Page) }); !errors.Is(err, ErrStructure) {
			t.Fatalf("%s SepExtentRefs accepted overflow end > heapEnd: %v", tc.name, err)
		}
		for _, pg := range seenPages {
			if pg == 999 || pg == 303 {
				t.Fatalf("%s SepExtentRefs visited out-of-heap extent %d before rejecting end > heapEnd!", tc.name, pg)
			}
		}
		beforeRemap := bytes.Clone(badEnd)
		if _, err := tc.b.RemapSepExtents(cfgOvf, badEnd, func(id UnitID) (UnitID, bool) {
			if id == 999 {
				return 7777, true
			}
			return id, false
		}); !errors.Is(err, ErrStructure) {
			t.Fatalf("%s RemapSepExtents accepted overflow end > heapEnd: %v", tc.name, err)
		}
		if !bytes.Equal(badEnd[mHB+mHeapEnd:mHB+mHeapEnd+keyExtSize], beforeRemap[mHB+mHeapEnd:mHB+mHeapEnd+keyExtSize]) {
			t.Fatalf("%s RemapSepExtents overwrote bytes past DataEnd on corrupt slot 1!", tc.name)
		}

		// Reversed interior offset (slot 1 > slot 2, both <= heapEnd) -> off > end!
		badOrder := bytes.Clone(sPage)
		off2, _ := segbSlotAt(badOrder, dirBase, 2)
		le.PutUint16(badOrder[dirBase+2*1:], uint16(off2+1))
		if err := tc.b.SepExtentRefs(cfg, badOrder, func(KeyExtentRef) {}); !errors.Is(err, ErrStructure) {
			t.Fatalf("%s SepExtentRefs accepted inline off > end: %v", tc.name, err)
		}
		if _, err := tc.b.RemapSepExtents(cfg, badOrder, func(id UnitID) (UnitID, bool) { return id, false }); !errors.Is(err, ErrStructure) {
			t.Fatalf("%s RemapSepExtents accepted inline off > end: %v", tc.name, err)
		}
	}
}

func TestAppendChildrenAndHasMarkedSeps(t *testing.T) {
	for _, sw := range []int{0, 12} {
		cfg := testConfig(sw)
		cfg.InlineT = 48
		it := cfg.inlineT()
		for _, bc := range []struct {
			name string
			br   branch
		}{
			{"plain", BranchPlain{}},
			{"segregated", BranchSegregated{}},
			{"buffered", BranchBuffered{}},
		} {
			for n := 0; n <= 9; n++ {
				for markIdx := -1; markIdx < n; markIdx++ {
					seps := make([]Sep, n)
					for i := 0; i < n; i++ {
						if i == markIdx {
							k := append(bytes.Repeat([]byte{byte('a' + i)}, it), "tail"...)
							seps[i] = Sep{
								Key:    k,
								Ptr:    UnitID(100 + i),
								KeyExt: &KeyExtentRef{Page: UnitID(900 + i), Len: uint32(len(k))},
							}
						} else {
							seps[i] = Sep{
								Key: []byte{byte('a' + i), 'x', byte('0' + i)},
								Ptr: UnitID(100 + i),
							}
						}
					}
					page := make([]byte, cfg.PageSize)
					if got := bc.br.Build(cfg, page, seps, 77); got != n {
						t.Fatalf("%s sw=%d n=%d mark=%d: Build=%d", bc.name, sw, n, markIdx, got)
					}
					if got, want := HasMarkedSeps(cfg, page), markIdx >= 0; got != want {
						t.Fatalf("%s sw=%d n=%d mark=%d: HasMarkedSeps=%v, want %v", bc.name, sw, n, markIdx, got, want)
					}
					var wantKids []UnitID
					if err := bc.br.Children(cfg, page, func(id UnitID) { wantKids = append(wantKids, id) }); err != nil {
						t.Fatalf("%s sw=%d n=%d: Children err=%v", bc.name, sw, n, err)
					}
					// Empty dst (growth path).
					got1, err := bc.br.AppendChildren(cfg, page, nil)
					if err != nil || !slicesEqualUnitID(got1, wantKids) {
						t.Fatalf("%s sw=%d n=%d: AppendChildren(nil)=(%v, %v), want %v", bc.name, sw, n, got1, err, wantKids)
					}
					// Pre-populated dst with spare capacity (in-place path) and tight capacity (copy-grow path).
					prefix := []UnitID{991, 992}
					inPlaceBuf := make([]UnitID, len(prefix), len(prefix)+len(wantKids)+4)
					copy(inPlaceBuf, prefix)
					got2, err := bc.br.AppendChildren(cfg, page, inPlaceBuf)
					wantPrefixed := append(append([]UnitID(nil), prefix...), wantKids...)
					if err != nil || !slicesEqualUnitID(got2, wantPrefixed) {
						t.Fatalf("%s sw=%d n=%d: AppendChildren(inPlace)=(%v, %v), want %v", bc.name, sw, n, got2, err, wantPrefixed)
					}
					tightBuf := append([]UnitID(nil), prefix...)
					got3, err := bc.br.AppendChildren(cfg, page, tightBuf)
					if err != nil || !slicesEqualUnitID(got3, wantPrefixed) {
						t.Fatalf("%s sw=%d n=%d: AppendChildren(tight)=(%v, %v), want %v", bc.name, sw, n, got3, err, wantPrefixed)
					}
				}
			}

			// Foreign page leaves dst untouched and nil error.
			foreign := make([]byte, cfg.PageSize)
			foreign[0] = PageLeafInterleaved
			seed := []UnitID{42}
			gotForeign, err := bc.br.AppendChildren(cfg, foreign, seed)
			if err != nil || !slicesEqualUnitID(gotForeign, seed) {
				t.Fatalf("%s foreign AppendChildren=(%v, %v)", bc.name, gotForeign, err)
			}

			// Short page & excessive count: HasMarkedSeps returns true conservatively; AppendChildren fails preserving dst.
			short := make([]byte, cfg.PageSize-1)
			short[0] = bc.br.Type()
			if !HasMarkedSeps(cfg, short) {
				t.Fatalf("%s HasMarkedSeps(short)=false, want conservative true", bc.name)
			}
			if gotShort, err := bc.br.AppendChildren(cfg, short, seed); !errors.Is(err, ErrStructure) || !slicesEqualUnitID(gotShort, seed) {
				t.Fatalf("%s short AppendChildren=(%v, %v)", bc.name, gotShort, err)
			}
			hugeCnt := make([]byte, cfg.PageSize)
			hugeCnt[0] = bc.br.Type()
			le.PutUint16(hugeCnt[2:4], 0x7fff)
			if !HasMarkedSeps(cfg, hugeCnt) {
				t.Fatalf("%s HasMarkedSeps(hugeCnt)=false, want conservative true", bc.name)
			}
			if gotHuge, err := bc.br.AppendChildren(cfg, hugeCnt, seed); !errors.Is(err, ErrStructure) || !slicesEqualUnitID(gotHuge, seed) {
				t.Fatalf("%s hugeCnt AppendChildren=(%v, %v)", bc.name, gotHuge, err)
			}
			if bc.br.Type() != PageBranchPlain {
				// Malformed 0x04/0x05 layout headers (n==1 with p>0, marked sentinel, DataEnd mismatch)
				// must also return conservative true from HasMarkedSeps.
				onePage := make([]byte, cfg.PageSize)
				if bc.br.Build(cfg, onePage, []Sep{{Key: []byte("k1"), Ptr: 10}}, 5) != 1 {
					t.Fatalf("%s Build 1 sep failed", bc.name)
				}
				badP := bytes.Clone(onePage)
				putPagePrefix(badP, 2)
				if !HasMarkedSeps(cfg, badP) {
					t.Fatalf("%s HasMarkedSeps(n=1,p=2)=false, want conservative true", bc.name)
				}
				badDE := bytes.Clone(onePage)
				le.PutUint16(badDE[6:8], uint16(pageDataEnd(badDE)+1))
				if !HasMarkedSeps(cfg, badDE) {
					t.Fatalf("%s HasMarkedSeps(badDataEnd)=false, want conservative true", bc.name)
				}
				badSent := bytes.Clone(onePage)
				dBase := segbPageDirBase(cfg, badSent)
				le.PutUint16(badSent[dBase+2:], le.Uint16(badSent[dBase+2:])|ovfMark)
				if !HasMarkedSeps(cfg, badSent) {
					t.Fatalf("%s HasMarkedSeps(markedSentinel)=false, want conservative true", bc.name)
				}
				if gotSent, err := bc.br.AppendChildren(cfg, badSent, seed); !errors.Is(err, ErrStructure) || !slicesEqualUnitID(gotSent, seed) {
					t.Fatalf("%s badSent AppendChildren=(%v, %v)", bc.name, gotSent, err)
				}
			}
		}

		// BranchPlain corrupt cell at index 1 rolls dst back to entry prefix (no partial Ptr0/child0 leak).
		pPage := make([]byte, cfg.PageSize)
		plain := BranchPlain{}
		if plain.Build(cfg, pPage, []Sep{{Key: []byte("aa"), Ptr: 11}, {Key: []byte("bb"), Ptr: 22}}, 10) != 2 {
			t.Fatal("BranchPlain.Build failed")
		}
		bs := branchStart(cfg)
		_, dirEnd, _, _ := plainDir(cfg, pPage)
		le.PutUint16(pPage[bs+plainDirEntry*1:], uint16(dirEnd-1))
		seed := []UnitID{55, 66}
		gotBad, err := plain.AppendChildren(cfg, pPage, seed)
		if !errors.Is(err, errPlainCell) || !slicesEqualUnitID(gotBad, seed) {
			t.Fatalf("BranchPlain corrupt cell AppendChildren(tight)=(%v, %v), want (%v, errPlainCell)", gotBad, err, seed)
		}
		spareSeed := make([]UnitID, len(seed), len(seed)+8)
		copy(spareSeed, seed)
		gotBadSpare, err := plain.AppendChildren(cfg, pPage, spareSeed)
		if !errors.Is(err, errPlainCell) || !slicesEqualUnitID(gotBadSpare, seed) {
			t.Fatalf("BranchPlain corrupt cell AppendChildren(spare)=(%v, %v), want (%v, errPlainCell)", gotBadSpare, err, seed)
		}

		if HasMarkedSeps(cfg, nil) || HasMarkedSeps(cfg, []byte{PageLeafSegregated}) || HasMarkedSeps(cfg, []byte{PageBufferSidecar}) {
			t.Fatal("HasMarkedSeps returned true for non-branch page")
		}
	}
}

func slicesEqualUnitID(a, b []UnitID) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func refVerifyQuiescent(c *Config, page []byte, child bool) error {
	var bb BranchBuffered
	if child && SubtreeBuffered(page) {
		return errSubtreeBufferedChild
	}
	_, isLinked, err := bb.Sidecar(c, page)
	if err != nil {
		return err
	}
	msgs, err := bb.BufferCount(c, page)
	if err != nil {
		return err
	}
	if isLinked || msgs > 0 {
		return errHiddenBuffer
	}
	return nil
}

func TestVerifyQuiescentParity(t *testing.T) {
	var bb BranchBuffered
	for _, fencedCfg := range []bool{false, true} {
		for _, sw := range []int{0, 12} {
			cfg := testConfig(sw)
			cfg.BufferFence = fencedCfg
			cfg.SpillDepth = 2

			check := func(name string, p []byte) {
				t.Helper()
				for _, child := range []bool{false, true} {
					got := bb.VerifyQuiescent(cfg, p, child)
					want := refVerifyQuiescent(cfg, p, child)
					if got != want {
						t.Fatalf("%s fenced=%v sw=%d child=%v: VerifyQuiescent=%v, want %v", name, fencedCfg, sw, child, got, want)
					}
				}
			}

			// Foreign & empty slices.
			check("nil", nil)
			foreign := make([]byte, cfg.PageSize)
			foreign[0] = PageBranchSegBase
			check("foreign-0x04", foreign)

			// Short 0x05 slices: unowned (< headerSize) and owned (headerSize <= len < PageSize)
			// across plain, flagSubtreeBuffered, and flagBufferSidecar.
			check("short-1B", []byte{PageBranchSegBuffer})
			check("short-2B-plain", []byte{PageBranchSegBuffer, 0})
			check("short-2B-subtree", []byte{PageBranchSegBuffer, flagSubtreeBuffered})
			for _, shortLen := range []int{headerSize, cfg.PageSize - 1} {
				for _, fl := range []byte{0, flagSubtreeBuffered, flagBufferSidecar, flagSubtreeBuffered | flagBufferSidecar} {
					sp := make([]byte, shortLen)
					sp[0] = PageBranchSegBuffer
					sp[1] = fl
					check(fmt.Sprintf("short-%dB-flags-%#x", shortLen, fl), sp)
				}
			}

			// Valid quiescent 0x05 branch.
			valid := make([]byte, cfg.PageSize)
			seps := []Sep{{Key: []byte("alpha"), Ptr: 10}, {Key: []byte("omega"), Ptr: 20}}
			if bb.Build(cfg, valid, seps, 5) != 2 {
				t.Fatal("BranchBuffered.Build failed")
			}
			check("valid-quiescent", valid)

			// Conservative flagSubtreeBuffered set with empty buffer: root allowed, child rejected.
			withSubBit := bytes.Clone(valid)
			SetSubtreeBuffered(withSubBit, true)
			check("subtree-bit-only", withSubBit)

			// Non-empty in-page message run.
			withMsg := bytes.Clone(valid)
			ok, err := bb.AppendMessage(cfg, withMsg, Msg{Op: 1, Key: []byte("beta"), Val: []byte("v")})
			if err != nil || !ok {
				t.Fatalf("AppendMessage=(%v, %v)", ok, err)
			}
			check("with-msg", withMsg)
			withMsgClearBit := bytes.Clone(withMsg)
			SetSubtreeBuffered(withMsgClearBit, false)
			check("hidden-msg-clear-bit", withMsgClearBit)

			// Linked sidecar (both empty run and corrupt runCount).
			side := make([]byte, cfg.PageSize)
			InitSidecar(cfg, side)
			linkedPage := bytes.Clone(valid)
			if ok, err := bb.SetSidecar(cfg, linkedPage, side, 888); err != nil || !ok {
				t.Fatalf("SetSidecar=(%v, %v)", ok, err)
			}
			SetSubtreeBuffered(linkedPage, false)
			check("hidden-linked-sidecar", linkedPage)

			g, winOK, err := bufGeometry(cfg, linkedPage)
			if err != nil || !winOK {
				t.Fatalf("bufGeometry=(%v, %v)", winOK, err)
			}
			linkedBadRun := bytes.Clone(linkedPage)
			le.PutUint16(linkedBadRun[g.hi-4:], 0x7fff)
			check("linked-and-corrupt-runcount", linkedBadRun)

			// Unlinked corrupt runCount: exact off-by-one boundary maxCnt vs maxCnt+1.
			gValid, winValidOK, _ := bufGeometry(cfg, valid)
			if winValidOK {
				maxCnt := (gValid.hi - gValid.lo - 4) / 2
				atMax := bytes.Clone(valid)
				le.PutUint16(atMax[gValid.hi-4:], uint16(maxCnt))
				check("unlinked-at-max-runcount", atMax)

				overByOne := bytes.Clone(valid)
				le.PutUint16(overByOne[gValid.hi-4:], uint16(maxCnt+1))
				check("unlinked-over-by-one-runcount", overByOne)
			}

			// Corrupt directory shapes: n < 2 && p != 0, hb > ptrBase, marked sentinel, DataEnd mismatch.
			badPrefix := make([]byte, cfg.PageSize)
			if bb.Build(cfg, badPrefix, seps[:1], 5) != 1 {
				t.Fatal("Build 1 sep failed")
			}
			putPagePrefix(badPrefix, 2)
			check("n1-nonzero-prefix", badPrefix)

			badCount := bytes.Clone(valid)
			le.PutUint16(badCount[2:4], 9000)
			check("hb-gt-ptrBase", badCount)

			badSentinel := bytes.Clone(valid)
			dirBase := branchStart(cfg)
			rawSent := le.Uint16(badSentinel[dirBase+2*2:])
			le.PutUint16(badSentinel[dirBase+2*2:], rawSent|ovfMark)
			check("marked-sentinel", badSentinel)

			badDataEnd := bytes.Clone(valid)
			le.PutUint16(badDataEnd[6:8], uint16(pageDataEnd(badDataEnd)+1))
			check("dataend-mismatch", badDataEnd)

			// Brim-full gap (hi - 4 < lo): valid when unlinked, errBufWindow when linked bit forged.
			var fullSeps []Sep
			for i := 0; i < 400; i++ {
				fullSeps = append(fullSeps, Sep{
					Key: []byte{byte('a' + (i / 26)), byte('a' + (i % 26)), byte('0' + (i % 10)), 'k', 'e', 'y', 'p', 'a', 'd'},
					Ptr: UnitID(10 + i),
				})
			}
			brim := make([]byte, cfg.PageSize)
			nFit := bb.Build(cfg, brim, fullSeps, 1)
			// Trim free gap to <= 3 bytes by inflating final separator suffix up to ptrBase ( minus fenceBlock if fenced).
			_, pLen, dBase, hb, _, ptrBase, _, dirOK := segbDirAt(cfg, brim, 0)
			if !dirOK || nFit < 2 {
				t.Fatalf("brim Build dirOK=%v nFit=%d", dirOK, nFit)
			}
			_ = pLen
			targetHi := ptrBase
			if fencedCfg {
				targetHi -= fenceBlock
			}
			newHeapEnd := (targetHi - 2) - hb
			if newHeapEnd >= 0 && newHeapEnd <= segbHeapMax {
				le.PutUint16(brim[dBase+2*nFit:], uint16(newHeapEnd))
				le.PutUint16(brim[6:8], uint16(hb+newHeapEnd))
				check("brim-full-unlinked", brim)
				brimLinked := bytes.Clone(brim)
				brimLinked[1] |= flagBufferSidecar
				check("brim-full-forged-linked", brimLinked)
			}
		}
	}
}

func TestSegbVerifyHead4ChildPivotsBisimulation(t *testing.T) {
	cfg := testConfig(0)
	var sb BranchSegregated
	for n := 1; n <= 17; n++ {
		// 1. Distinct head4 separators across all childIdx in [0, n].
		distinct := make([]Sep, n)
		for i := 0; i < n; i++ {
			distinct[i] = Sep{
				Key: []byte{'p', 'f', 'x', byte('A' + i), '0', '1', '2'},
				Ptr: UnitID(10 + i),
			}
		}
		page := make([]byte, cfg.PageSize)
		if sb.Build(cfg, page, distinct, 1) != n {
			t.Fatalf("Build distinct n=%d failed", n)
		}
		for ci := 0; ci <= n; ci++ {
			lo, hasLo, hi, hasHi, disarm, err := StepSegregatedChildFence(cfg, page, ci, nil, false, nil, false)
			if err != nil || disarm {
				t.Fatalf("n=%d ci=%d valid distinct failed: disarm=%v err=%v", n, ci, disarm, err)
			}
			if (ci > 0) != hasLo || (ci < n) != hasHi {
				t.Fatalf("n=%d ci=%d bounds flags=(%v,%v)", n, ci, hasLo, hasHi)
			}
			if hasLo && !bytes.Equal(lo, distinct[ci-1].Key) {
				t.Fatalf("n=%d ci=%d lo=%q, want %q", n, ci, lo, distinct[ci-1].Key)
			}
			if hasHi && !bytes.Equal(hi, distinct[ci].Key) {
				t.Fatalf("n=%d ci=%d hi=%q, want %q", n, ci, hi, distinct[ci].Key)
			}

			// Verify exact lo0 bisimulation against lowerBoundHead4 across all single-slot unsorted corruptions k < ci-1,
			// and verify StepSegregatedChildFence rejects whenever lo0 < ci-1 and heads[lo0+1] != loP (or when tie probe visits k).
			if ci >= 2 {
				bs := branchStart(cfg)
				heads := page[bs : bs+head4Size*n]
				loP := getHead4At(heads, ci-1)
				hiP := ^uint32(0)
				if ci < n {
					hiP = getHead4At(heads, ci)
				}
				for k := 0; k < ci-1; k++ {
					rot := bytes.Clone(page)
					le.PutUint32(rot[bs+head4Size*k:], loP)
					rotHeads := rot[bs : bs+head4Size*n]
					loAtPrev, sawLoTie, loopOK := segbScanHead4Pivots(rotHeads, n, ci, loP, hiP)
					if !loopOK {
						t.Fatalf("n=%d ci=%d k=%d: unexpected segbScanHead4Pivots failure", n, ci, k)
					}
					gotLo0 := segbLowerBoundLoP(rotHeads, ci, loP, hiP, loAtPrev, sawLoTie)
					wantLo0 := lowerBoundHead4(rotHeads, loP)
					if gotLo0 != wantLo0 {
						t.Fatalf("n=%d ci=%d k=%d: segbLowerBoundLoP=%d != lowerBoundHead4=%d", n, ci, k, gotLo0, wantLo0)
					}
					_, _, _, _, _, rerr := StepSegregatedChildFence(cfg, rot, ci, nil, false, nil, false)
					if wantLo0 < ci-1 && getHead4At(rotHeads, wantLo0+1) != loP && !errors.Is(rerr, ErrStructure) {
						t.Fatalf("n=%d ci=%d unsorted k=%d: lo0=%d with non-tie next slot accepted: err=%v", n, ci, k, wantLo0, rerr)
					}
				}
			}
		}

		// 2. Tied head4 separators (exercising sawLoTie and loP == hiP paths).
		tied := make([]Sep, n)
		for i := 0; i < n; i++ {
			tied[i] = Sep{
				Key: []byte{'p', 'f', 'x', 'T', 'I', 'E', '0', byte('a' + i)},
				Ptr: UnitID(50 + i),
			}
		}
		tPage := make([]byte, cfg.PageSize)
		if sb.Build(cfg, tPage, tied, 1) != n {
			t.Fatalf("Build tied n=%d failed", n)
		}
		for ci := 0; ci <= n; ci++ {
			_, _, _, _, disarm, err := StepSegregatedChildFence(cfg, tPage, ci, nil, false, nil, false)
			if err != nil || disarm {
				t.Fatalf("n=%d ci=%d valid tied failed: disarm=%v err=%v", n, ci, disarm, err)
			}
		}
	}

	// 3. Exhaustive 4-symbol combinator across n = 1..7 (all 4^n arbitrary sorted/unsorted/tied arrays):
	// whenever segbScanHead4Pivots accepts and heads[ci-1] == loP (and heads[ci] == hiP when ci < n),
	// segbLowerBoundLoP must equal lowerBoundHead4(heads, loP) identically.
	for n := 1; n <= 7; n++ {
		total := 1 << (2 * n)
		heads := make([]byte, head4Size*n)
		for mask := 0; mask < total; mask++ {
			for i := 0; i < n; i++ {
				v := uint32((mask >> (2 * i)) & 3)
				le.PutUint32(heads[head4Size*i:], v)
			}
			for ci := 1; ci <= n; ci++ {
				loP := getHead4At(heads, ci-1)
				hiP := ^uint32(0)
				if ci < n {
					hiP = getHead4At(heads, ci)
				}
				loAtPrev, sawLoTie, ok := segbScanHead4Pivots(heads, n, ci, loP, hiP)
				if !ok {
					continue
				}
				got := segbLowerBoundLoP(heads, ci, loP, hiP, loAtPrev, sawLoTie)
				want := lowerBoundHead4(heads, loP)
				if got != want {
					t.Fatalf("exhaustive n=%d mask=%#x ci=%d loP=%d hiP=%d: got=%d want=%d (loAtPrev=%d sawLoTie=%v)", n, mask, ci, loP, hiP, got, want, loAtPrev, sawLoTie)
				}
			}
		}
	}
}

func TestLeafExtentWalksValidateWholeRestartPayloadBeforeDispatch(t *testing.T) {
	cfg := &Config{PageSize: 4096, GroupTarget: 4, InlineT: 32}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	it := cfg.inlineT()
	longKey := append(bytes.Repeat([]byte("k"), it), "overflow-tail"...)
	ke := KeyExtentRef{Page: 555, Len: uint32(len(longKey))}
	ve := ExtentRef{Page: 777, Len: 512}

	// 1. LeafSegregated: restart entry with entryKeyExt|entryValExt whose [voff, bound)
	// holds 14 bytes (>= keyExtSize=12, != keyExtSize+valExtSize=28) must not invoke
	// keyExt or mutate page in RemapExtents before rejecting with errSegEntry.
	var seg LeafSegregated
	segPage := make([]byte, cfg.PageSize)
	if seg.Build(cfg, segPage, []Entry{{Key: longKey, KeyExt: &ke, ValExt: &ve}}) != 1 {
		t.Fatal("LeafSegregated.Build failed")
	}
	// Positive control.
	var posKE int
	if err := seg.ExtentRefs(cfg, segPage, func(KeyExtentRef) { posKE++ }, func(ExtentRef) {}); err != nil || posKE != 1 {
		t.Fatalf("LeafSegregated positive control=(%d, %v)", posKE, err)
	}
	_, _, lim, _, _, ok := segLeafTable(cfg, segPage)
	if !ok {
		t.Fatal("segLeafTable failed")
	}
	off0 := int(le.Uint16(segPage[lim : lim+2]))
	badSeg := bytes.Clone(segPage)
	// Shrink [voff, lim) from 28 bytes to 14 bytes (moving forged ke to lim-14).
	forgedVOff := lim - 14
	putKeyExt(badSeg[forgedVOff:], ke)
	le.PutUint16(badSeg[off0+3:off0+5], uint16(forgedVOff))
	le.PutUint16(badSeg[8:10], uint16(forgedVOff)) // keep vbase consistent with header guard
	snapSeg := bytes.Clone(badSeg)
	called := 0
	if err := seg.ExtentRefs(cfg, badSeg, func(KeyExtentRef) { called++ }, func(ExtentRef) { called++ }); !errors.Is(err, ErrStructure) || called != 0 {
		t.Fatalf("LeafSegregated.ExtentRefs=(err=%v, called=%d), want (ErrStructure, 0)", err, called)
	}
	if n, err := seg.RemapExtents(cfg, badSeg, func(id UnitID) (UnitID, bool) { return id + 100, true }); !errors.Is(err, ErrStructure) || n != 0 {
		t.Fatalf("LeafSegregated.RemapExtents=(%d, %v), want (0, ErrStructure)", n, err)
	}
	if !bytes.Equal(badSeg, snapSeg) {
		t.Fatal("LeafSegregated.RemapExtents mutated page before rejecting malformed entryValExt bound")
	}

	// 2. LeafInterleaved: restart entry with entryKeyExt whose trailing value/valExt overruns lim
	// must not invoke keyExt or mutate page in RemapExtents before rejecting with errIvlEntry.
	var ivl LeafInterleaved
	for _, withValExt := range []bool{false, true} {
		ivlPage := make([]byte, cfg.PageSize)
		e := Entry{Key: longKey, KeyExt: &ke, Val: []byte("inline-val")}
		if withValExt {
			e.Val = nil
			e.ValExt = &ve
		}
		if ivl.Build(cfg, ivlPage, []Entry{e}) != 1 {
			t.Fatal("LeafInterleaved.Build failed")
		}
		posKE, posVE := 0, 0
		if err := ivl.ExtentRefs(cfg, ivlPage, func(KeyExtentRef) { posKE++ }, func(ExtentRef) { posVE++ }); err != nil || posKE != 1 || (withValExt && posVE != 1) {
			t.Fatalf("LeafInterleaved(withValExt=%v) positive control=(%d, %d, %v)", withValExt, posKE, posVE, err)
		}
		cs := cfg.contentStart()
		badIvl := bytes.Clone(ivlPage)
		if withValExt {
			// Shrink DataEnd so off==cs and pos+keyExtSize <= de hold (room for 14 bytes after key),
			// while pos+keyExtSize+valExtSize > de fails!
			le.PutUint16(badIvl[6:8], uint16(cs+7+it+14))
		} else {
			// Inflate inline vl past DataEnd after keyExt.
			remAfterKE := pageDataEnd(ivlPage) - (cs + 7 + it + keyExtSize)
			le.PutUint32(badIvl[cs+3:cs+7], uint32(remAfterKE+1))
		}
		snapIvl := bytes.Clone(badIvl)
		called = 0
		if err := ivl.ExtentRefs(cfg, badIvl, func(KeyExtentRef) { called++ }, func(ExtentRef) { called++ }); !errors.Is(err, ErrStructure) || called != 0 {
			t.Fatalf("LeafInterleaved(withValExt=%v).ExtentRefs=(err=%v, called=%d), want (ErrStructure, 0)", withValExt, err, called)
		}
		if n, err := ivl.RemapExtents(cfg, badIvl, func(id UnitID) (UnitID, bool) { return id + 100, true }); !errors.Is(err, ErrStructure) || n != 0 {
			t.Fatalf("LeafInterleaved(withValExt=%v).RemapExtents=(%d, %v), want (0, ErrStructure)", withValExt, n, err)
		}
		if !bytes.Equal(badIvl, snapIvl) {
			t.Fatalf("LeafInterleaved(withValExt=%v).RemapExtents mutated page before rejecting overrun vl", withValExt)
		}
	}

	// 3. LeafSegregated key/value region aliasing (VOff rotted into [cs, de) below VBase)
	// must be rejected without dispatching bogus refs or overwriting key headers.
	aliasPage := make([]byte, cfg.PageSize)
	if seg.Build(cfg, aliasPage, []Entry{
		{Key: []byte("k0001"), ValExt: &ExtentRef{Page: 601, Len: 256}},
		{Key: []byte("k0002"), Val: []byte("inline-v2")},
	}) != 2 {
		t.Fatal("LeafSegregated 2-entry Build failed")
	}
	_, _, aliasLim, _, _, _ := segLeafTable(cfg, aliasPage)
	aliasOff0 := int(le.Uint16(aliasPage[aliasLim : aliasLim+2]))
	aliasKL0 := int(le.Uint16(aliasPage[aliasOff0+1 : aliasOff0+3]))
	delta1Off := aliasOff0 + 5 + aliasKL0
	cs := cfg.contentStart()
	le.PutUint16(aliasPage[aliasOff0+3:aliasOff0+5], uint16(cs))
	le.PutUint16(aliasPage[delta1Off+5:delta1Off+7], uint16(cs+valExtSize))
	snapAlias := bytes.Clone(aliasPage)
	called = 0
	if err := seg.ExtentRefs(cfg, aliasPage, func(KeyExtentRef) { called++ }, func(ExtentRef) { called++ }); !errors.Is(err, ErrStructure) || called != 0 {
		t.Fatalf("LeafSegregated aliased VOff ExtentRefs=(err=%v, called=%d), want (ErrStructure, 0)", err, called)
	}
	if n, err := seg.RemapExtents(cfg, aliasPage, func(id UnitID) (UnitID, bool) { return id + 1, true }); !errors.Is(err, ErrStructure) || n != 0 {
		t.Fatalf("LeafSegregated aliased VOff RemapExtents=(%d, %v), want (0, ErrStructure)", n, err)
	}
	if !bytes.Equal(aliasPage, snapAlias) {
		t.Fatal("LeafSegregated.RemapExtents overwrote key region on aliased VOff < VBase")
	}

	// 4. Duplicate/non-contiguous restart group offsets on both leaf layouts:
	// Build [G0 ValExt, G1 inline] (so G0=[cs, mid), G1=[mid, de)), then forge nR=3, cnt=3, extCnt=2
	// with table [G0@cs, G0@cs, G1@mid]: even final expectOff==de, total==cnt, seen==extCnt all match,
	// so ONLY per-group off==expectOff catches the backward jump at j=1!
	cfgG1 := &Config{PageSize: 4096, GroupTarget: 1, InlineT: 32}
	twoGroup := []Entry{
		{Key: []byte("g0"), ValExt: &ExtentRef{Page: 801, Len: 128}},
		{Key: []byte("g1"), Val: []byte("inline-tail")},
	}
	ivlDup := make([]byte, cfgG1.PageSize)
	if ivl.Build(cfgG1, ivlDup, twoGroup) != 2 {
		t.Fatal("ivl 2-group Build failed")
	}
	ce1 := cfgG1.contentEnd()
	g0Rec := le.Uint32(ivlDup[ce1-restartSize*1:])
	g1Rec := le.Uint32(ivlDup[ce1-restartSize*2:])
	le.PutUint16(ivlDup[2:4], 3)   // Count = 3
	le.PutUint16(ivlDup[4:6], 3)   // nR = 3
	le.PutUint16(ivlDup[10:12], 2) // extCnt = 2
	le.PutUint32(ivlDup[ce1-restartSize*1:], g0Rec)
	le.PutUint32(ivlDup[ce1-restartSize*2:], g0Rec) // j=1 jumps backward to G0!
	le.PutUint32(ivlDup[ce1-restartSize*3:], g1Rec) // j=2 resumes at mid and finishes at de!
	if err := ivl.ExtentRefs(cfgG1, ivlDup, func(KeyExtentRef) {}, func(ExtentRef) {}); !errors.Is(err, ErrStructure) {
		t.Fatalf("LeafInterleaved duplicate restart offset accepted: %v", err)
	}
	if n, err := ivl.RemapExtents(cfgG1, bytes.Clone(ivlDup), func(id UnitID) (UnitID, bool) { return id + 1, true }); !errors.Is(err, ErrStructure) || n != 0 {
		t.Fatalf("LeafInterleaved duplicate restart RemapExtents=(%d, %v), want (0, ErrStructure)", n, err)
	}

	// Build [G0("a0", ValExt), G1("b1", empty), G2("c2", 8B)] so p==0 and voff(G1)==voff(G2)==segDupLim-8;
	// forging nR=4, cnt=4 with meta [r0, r1, r1, r2] shifts newLim to segDupLim-8 == voff(G1) == voff(G2),
	// balancing VOff, expectOff==de, total==4==cnt, and seen==1==extCnt unless j=2 enforces off==expectOff!
	segDup := make([]byte, cfgG1.PageSize)
	if seg.Build(cfgG1, segDup, []Entry{
		{Key: []byte("a0"), ValExt: &ExtentRef{Page: 801, Len: 128}},
		{Key: []byte("b1"), Val: nil},
		{Key: []byte("c2"), Val: make([]byte, restartSize+head4Size)},
	}) != 3 {
		t.Fatal("seg 3-group Build failed")
	}
	_, _, segDupLim, _, _, _ := segLeafTable(cfgG1, segDup)
	r0 := le.Uint32(segDup[segDupLim+restartSize*0:])
	r1 := le.Uint32(segDup[segDupLim+restartSize*1:])
	r2 := le.Uint32(segDup[segDupLim+restartSize*2:])
	le.PutUint16(segDup[2:4], 4) // Count = 4
	le.PutUint16(segDup[4:6], 4) // nR = 4
	newLim := segDupLim - (restartSize + head4Size)
	le.PutUint32(segDup[newLim+restartSize*0:], r0)
	le.PutUint32(segDup[newLim+restartSize*1:], r1)
	le.PutUint32(segDup[newLim+restartSize*2:], r1) // j=2 repeats G1!
	le.PutUint32(segDup[newLim+restartSize*3:], r2) // j=3 resumes G2 and finishes at de!
	if err := seg.ExtentRefs(cfgG1, segDup, func(KeyExtentRef) {}, func(ExtentRef) {}); !errors.Is(err, ErrStructure) {
		t.Fatalf("LeafSegregated duplicate restart offset accepted: %v", err)
	}
	if n, err := seg.RemapExtents(cfgG1, bytes.Clone(segDup), func(id UnitID) (UnitID, bool) { return id + 1, true }); !errors.Is(err, ErrStructure) || n != 0 {
		t.Fatalf("LeafSegregated duplicate restart RemapExtents=(%d, %v), want (0, ErrStructure)", n, err)
	}
}

func TestPlainValidatePeelAndBitset64Parity(t *testing.T) {
	var bp BranchPlain
	for _, pageSize := range []int{4096, 16384} {
		cfg := &Config{PageSize: pageSize, GroupTarget: 4, InlineT: 48}
		if err := cfg.Validate(); err != nil {
			t.Fatal(err)
		}
		it := cfg.inlineT()
		ovfKey := append(bytes.Repeat([]byte("m"), it), "tail-bytes"...)
		ke := KeyExtentRef{Page: 99, Len: uint32(len(ovfKey))}

		// 1. Fresh Build page spanning > UnitSize on 16 KiB pages (exercises pure contiguous peel to top).
		var seps []Sep
		for i := 0; i < 95; i++ {
			k := fmt.Appendf(nil, "sep/%04d/%s", i*2, bytes.Repeat([]byte{'x'}, 48+(i%25)))
			var kep *KeyExtentRef
			if i == 31 {
				k = append(fmt.Appendf(nil, "sep/%04d/", i*2), bytes.Repeat([]byte{'q'}, it)...)
				keLocal := KeyExtentRef{Page: UnitID(200 + i), Len: uint32(it + 19)}
				kep = &keLocal
			}
			seps = append(seps, Sep{Key: k, KeyExt: kep, Ptr: UnitID(10 + i)})
		}
		page := make([]byte, cfg.PageSize)
		built := bp.Build(cfg, page, seps, 5)
		if built < 40 {
			t.Fatalf("pageSize=%d: built only %d seps", pageSize, built)
		}
		if err := bp.Validate(cfg, page); err != nil {
			t.Fatalf("pageSize=%d: contiguous Build Validate failed: %v", pageSize, err)
		}

		// Gap in contiguous Build (decrement CellTop by 1) -> errPlainShp.
		gapContig := bytes.Clone(page)
		le.PutUint16(gapContig[8:10], uint16(cellTop(page)-1))
		if err := bp.Validate(cfg, gapContig); err != errPlainShp {
			t.Fatalf("pageSize=%d: contiguous gap Validate=%v, want errPlainShp", pageSize, err)
		}

		// Overlap in contiguous Build (shift cell 1 up by 1 byte into cell 0) -> errPlainShp.
		ovlContig := bytes.Clone(page)
		bs := branchStart(cfg)
		off1, _, _ := plainRecord(cfg, ovlContig, 1)
		le.PutUint16(ovlContig[bs+plainDirEntry*1:], uint16(off1+1))
		if err := bp.Validate(cfg, ovlContig); err != errPlainShp {
			t.Fatalf("pageSize=%d: contiguous overlap Validate=%v, want errPlainShp", pageSize, err)
		}

		// 2. InsertSep at index 1 breaks top-down contiguity after cell 0 and exercises
		// both small (4 KiB) and large (16 KiB > UnitSize) 64-bit word bitsets, including
		// single-word, multi-word (> 64B), and exact 64-bit boundary spans.
		insPage := make([]byte, cfg.PageSize)
		half := seps[:built-3]
		if bp.Build(cfg, insPage, half, 5) != len(half) {
			t.Fatal("Build half failed")
		}
		ok, err := bp.InsertSep(cfg, insPage, Sep{
			Key: []byte("sep/0001/" + string(bytes.Repeat([]byte{'z'}, 55))), // 64+8 = 72B (>1 word)
			Ptr: 777,
		}, nil)
		if err != nil || !ok {
			t.Fatalf("InsertSep inline=(%v, %v)", ok, err)
		}
		ok, err = bp.InsertSep(cfg, insPage, Sep{
			Key:    append([]byte("sep/0003/"), ovfKey[:it-9]...),
			KeyExt: &ke,
			Ptr:    888,
		}, nil)
		if err != nil || !ok {
			t.Fatalf("InsertSep ovf=(%v, %v)", ok, err)
		}
		if err := bp.Validate(cfg, insPage); err != nil {
			t.Fatalf("pageSize=%d: post-InsertSep Validate failed: %v", pageSize, err)
		}

		// Error-code precedence after breaking contiguity (cell 0 at [off0, ce) was peeled, curCe == off0):
		// (a) Later cell j > 1 overrunning ce must return errPlainCell (not errPlainShp).
		cellOverCE := bytes.Clone(insPage)
		le.PutUint16(cellOverCE[bs+plainDirEntry*3:], uint16(cfg.contentEnd()-4))
		if err := bp.Validate(cfg, cellOverCE); err != errPlainCell {
			t.Fatalf("pageSize=%d: tail cell past ce Validate=%v, want errPlainCell", pageSize, err)
		}
		// (b) Later small cell overlapping peeled cell 0 ([curCe, ce)) within trailing padding bits of
		// the last uint64 word of used (where remTotal == remLen still holds!) -> errPlainShp ONLY via endJ > curCe.
		peelPadPage := make([]byte, cfg.PageSize)
		// Build 3 cells: cell 0 (large, 80B, peeled -> curCe = ce-80), cell 1 (12B), cell 2 (20B),
		// then InsertSep a 10B cell at index 1 so cell 0 is peeled (remLen = 12+20+10 = 42, 64-42 = 22 >= 10 pad bits!),
		// and redirect tail cell 2 (12B <= 22 pad bits and <= 80B peeled cell 0!) to off0 == curCe!
		if bp.Build(cfg, peelPadPage, []Sep{
			{Key: append([]byte("k/10/"), bytes.Repeat([]byte{'a'}, 67)...), Ptr: 1}, // 72+8 = 80B
			{Key: []byte("k/30"), Ptr: 2},                                            // 4+8 = 12B
			{Key: []byte("k/50/1234567"), Ptr: 3},                                    // 12+8 = 20B
		}, 9) != 3 {
			t.Fatal("peelPadPage Build failed")
		}
		if ok, err := bp.InsertSep(cfg, peelPadPage, Sep{Key: []byte("k/20"), Ptr: 4}, nil); err != nil || !ok {
			t.Fatalf("peelPadPage InsertSep=(%v, %v)", ok, err)
		}
		if err := bp.Validate(cfg, peelPadPage); err != nil {
			t.Fatalf("peelPadPage positive Validate: %v", err)
		}
		peelOff0, _, _ := plainRecord(cfg, peelPadPage, 0)
		le.PutUint16(peelPadPage[bs+plainDirEntry*2:], uint16(peelOff0))
		if err := bp.Validate(cfg, peelPadPage); err != errPlainShp {
			t.Fatalf("pageSize=%d: tail cell in bitset word padding overlapping peeled cell 0 Validate=%v, want errPlainShp", pageSize, err)
		}
		// (c) Duplicate bitset span in tail (cell 3 == cell 2) -> errPlainShp.
		cellDupTail := bytes.Clone(insPage)
		off2, _, _ := plainRecord(cfg, insPage, 2)
		le.PutUint16(cellDupTail[bs+plainDirEntry*3:], uint16(off2))
		if err := bp.Validate(cfg, cellDupTail); err != errPlainShp {
			t.Fatalf("pageSize=%d: duplicate tail cell Validate=%v, want errPlainShp", pageSize, err)
		}
		// (d) Uncovered gap in tail (decrement CellTop by 1) -> errPlainShp.
		gapTail := bytes.Clone(insPage)
		le.PutUint16(gapTail[8:10], uint16(cellTop(insPage)-1))
		if err := bp.Validate(cfg, gapTail); err != errPlainShp {
			t.Fatalf("pageSize=%d: tail gap Validate=%v, want errPlainShp", pageSize, err)
		}
	}

	// 3. Exact 64-bit word boundary (remLen == 64 and remLen == 128 -> hiBit == 0 at end of used),
	// interior whole-word enclosure (loWord < w < hiWord with clean loWord/hiWord), and hiWord partial-tail overlap.
	for _, remBits := range []int{64, 128} {
		used := make([]uint64, remBits>>6)
		if !markPlainSpan64(used, 0, remBits) {
			t.Fatalf("remBits=%d: full-span mark failed", remBits)
		}
		if markPlainSpan64(used, remBits-1, remBits) {
			t.Fatalf("remBits=%d: overlapping last bit accepted", remBits)
		}
	}
	{
		usedMid := make([]uint64, 4)
		if !markPlainSpan64(usedMid, 64, 80) {
			t.Fatal("seed interior word 1 failed")
		}
		if markPlainSpan64(usedMid, 0, 192) {
			t.Fatal("enclosing 3-word span over marked interior word 1 accepted")
		}
		usedHi := make([]uint64, 2)
		if !markPlainSpan64(usedHi, 64, 72) {
			t.Fatal("seed word 1 low byte failed")
		}
		if markPlainSpan64(usedHi, 0, 72) {
			t.Fatal("2-word span overlapping only in hiWord lastMask accepted")
		}
	}
}

func TestAppendBranchChildrenProbeIntervalBoundsAndRunSeekParity(t *testing.T) {
	cfg := &Config{PageSize: 4096, GroupTarget: 4, InlineT: 32}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	it := cfg.inlineT()
	tc := func(KeyExtentRef, []byte) int { return -1 }

	inlineSets := [][]Sep{
		// Shared prefix p > 0 on 0x04 / 0x05.
		{
			{Key: []byte("tenant/alpha/010"), Ptr: 11},
			{Key: []byte("tenant/alpha/020"), Ptr: 12},
			{Key: []byte("tenant/alpha/030"), Ptr: 13},
		},
		// p == 0 on all branch layouts.
		{
			{Key: []byte("b/10"), Ptr: 21},
			{Key: []byte("m/20"), Ptr: 22},
			{Key: []byte("x/30"), Ptr: 23},
		},
	}
	ovfKE := KeyExtentRef{Page: 501, Len: uint32(it + 12)}
	ovfSets := [][]Sep{
		{
			{Key: append([]byte("pfx/a/"), bytes.Repeat([]byte{'1'}, it)...), KeyExt: &ovfKE, Ptr: 31},
			{Key: []byte("pfx/m/mid"), Ptr: 32},
			{Key: append([]byte("pfx/z/"), bytes.Repeat([]byte{'9'}, it)...), KeyExt: &ovfKE, Ptr: 33},
		},
	}

	probeKeys := [][]byte{
		nil,
		[]byte(""),
		[]byte("a"),
		[]byte("b/09"),
		[]byte("b/10"),
		[]byte("b/11"),
		[]byte("m/20"),
		[]byte("t"),
		[]byte("tenant/alpha/000"),
		[]byte("tenant/alpha/010"),
		[]byte("tenant/alpha/015"),
		[]byte("tenant/alpha/020"),
		[]byte("tenant/alpha/030"),
		[]byte("tenant/alpha/999"),
		[]byte("tenant/beta/000"),
		[]byte("x/30"),
		[]byte("zzz"),
	}

	for _, b := range []branch{BranchPlain{}, BranchSegregated{}, BranchBuffered{}} {
		for setIdx, seps := range append(append([][]Sep(nil), inlineSets...), ovfSets...) {
			isOvf := setIdx >= len(inlineSets)
			page := make([]byte, cfg.PageSize)
			if b.Build(cfg, page, seps, 10) != len(seps) {
				t.Fatalf("type %#x set %d: Build failed", b.Type(), setIdx)
			}

			// 1. AppendBranchChildren exact parity with AppendChildren + HasMarkedSeps.
			prefix := []UnitID{9001, 9002}
			wantKids, wantErr := b.AppendChildren(cfg, page, append([]UnitID(nil), prefix...))
			gotKids, gotMarked, gotErr := AppendBranchChildren(cfg, page, append([]UnitID(nil), prefix...))
			wantMarked := HasMarkedSeps(cfg, page)
			if gotErr != wantErr || gotMarked != wantMarked || !slices.Equal(gotKids, wantKids) || gotMarked != isOvf {
				t.Fatalf("type %#x set %d AppendBranchChildren=(%v, %v, %v), want (%v, %v, %v)",
					b.Type(), setIdx, gotKids, gotMarked, gotErr, wantKids, wantMarked, wantErr)
			}

			// 2. ProbeOutsideChildInterval soundness: NEVER returns true for the childIdx
			// DescendIdx actually selects, and returns true for every non-selected childIdx
			// on inline separator sets.
			n := b.SepCount(cfg, page)
			for _, pk := range probeKeys {
				idx, _, err := b.DescendIdx(cfg, page, pk, tc)
				if err != nil {
					t.Fatalf("DescendIdx(%q): %v", pk, err)
				}
				routed := idx + 1
				if ProbeOutsideChildInterval(cfg, page, routed, pk) {
					t.Fatalf("type %#x set %d: ProbeOutsideChildInterval(%q) falsely rejected true owner child %d",
						b.Type(), setIdx, pk, routed)
				}
				if !isOvf {
					for ci := 0; ci <= n; ci++ {
						if ci == routed {
							continue
						}
						if !ProbeOutsideChildInterval(cfg, page, ci, pk) {
							t.Fatalf("type %#x set %d: ProbeOutsideChildInterval(%q, ci=%d, routed=%d) missed fast reject",
								b.Type(), setIdx, pk, ci, routed)
						}
					}
				}
			}
			// Out-of-range childIdx and corrupt header must conservatively return false.
			if ProbeOutsideChildInterval(cfg, page, -1, []byte("a")) || ProbeOutsideChildInterval(cfg, page, n+1, []byte("a")) {
				t.Fatalf("type %#x: out-of-range childIdx returned true", b.Type())
			}
			badHdr := bytes.Clone(page)
			le.PutUint16(badHdr[10:12], 1) // non-zero ExtentCount on branch
			if ProbeOutsideChildInterval(cfg, badHdr, 0, []byte("zzz")) {
				t.Fatalf("type %#x: corrupt ExtentCount branch returned true", b.Type())
			}

			// 3. SegbChildBounds exact parity with SepAt(ci-1) and SepAt(ci) on 0x04 / 0x05.
			if b.Type() == PageBranchSegBase || b.Type() == PageBranchSegBuffer {
				var loBuf, hiBuf, kbLo, kbHi []byte
				for ci := 0; ci <= n; ci++ {
					needLo := ci > 0
					needHi := ci < n
					lo, loKE, hasLoKE, hi, hiKE, hasHiKE, err := SegbChildBounds(cfg, page, ci, needLo, needHi, &loBuf, &hiBuf)
					if err != nil {
						t.Fatalf("type %#x set %d ci=%d SegbChildBounds: %v", b.Type(), setIdx, ci, err)
					}
					if needLo {
						wantLo, err := b.SepAt(cfg, page, ci-1, &kbLo)
						if err != nil {
							t.Fatal(err)
						}
						if lo == nil || !bytes.Equal(lo, wantLo.Key) || hasLoKE != (wantLo.KeyExt != nil) || (hasLoKE && loKE != *wantLo.KeyExt) {
							t.Fatalf("type %#x set %d ci=%d lo=(%q, %v, %+v), want (%q, %+v)",
								b.Type(), setIdx, ci, lo, hasLoKE, loKE, wantLo.Key, wantLo.KeyExt)
						}
					} else if lo != nil || hasLoKE {
						t.Fatalf("ci=%d unexpected lo=%q hasLoKE=%v", ci, lo, hasLoKE)
					}
					if needHi {
						wantHi, err := b.SepAt(cfg, page, ci, &kbHi)
						if err != nil {
							t.Fatal(err)
						}
						if hi == nil || !bytes.Equal(hi, wantHi.Key) || hasHiKE != (wantHi.KeyExt != nil) || (hasHiKE && hiKE != *wantHi.KeyExt) {
							t.Fatalf("type %#x set %d ci=%d hi=(%q, %v, %+v), want (%q, %+v)",
								b.Type(), setIdx, ci, hi, hasHiKE, hiKE, wantHi.Key, wantHi.KeyExt)
						}
					} else if hi != nil || hasHiKE {
						t.Fatalf("ci=%d unexpected hi=%q hasHiKE=%v", ci, hi, hasHiKE)
					}
				}
				if _, _, _, _, _, _, err := SegbChildBounds(cfg, page, 0, true, false, &loBuf, &hiBuf); err != errSegbIndex {
					t.Fatalf("SegbChildBounds ci=0 needLo err=%v, want errSegbIndex", err)
				}
				if _, _, _, _, _, _, err := SegbChildBounds(cfg, page, n, false, true, &loBuf, &hiBuf); err != errSegbIndex {
					t.Fatalf("SegbChildBounds ci=n needHi err=%v, want errSegbIndex", err)
				}
				if _, _, _, _, _, _, err := SegbChildBounds(cfg, page, -1, false, false, &loBuf, &hiBuf); err != errSegbIndex {
					t.Fatalf("SegbChildBounds ci=-1 (!needLo,!needHi) err=%v, want errSegbIndex", err)
				}
				if _, _, _, _, _, _, err := SegbChildBounds(cfg, page, n+1, false, false, &loBuf, &hiBuf); err != errSegbIndex {
					t.Fatalf("SegbChildBounds ci=n+1 (!needLo,!needHi) err=%v, want errSegbIndex", err)
				}
			}

			// Unsorted exact-match and 0x04 singleton-head4-tie negative controls:
			// (a) ["b", "m", "a"] at childIdx=2 with probe="m"
			// (b) ["b", "mmmm1", "a"] at childIdx=2 with probe="mmmm2" (on 0x04, lowerBoundHead4
			//     lands on lo=1 without probing sep[2]="a", and segbFindIdxTie takes its singleton-tie
			//     branch returning routed=2!)
			for _, uc := range []struct {
				seps  []Sep
				probe []byte
			}{
				{
					seps:  []Sep{{Key: []byte("b"), Ptr: 41}, {Key: []byte("m"), Ptr: 42}, {Key: []byte("a"), Ptr: 43}},
					probe: []byte("m"),
				},
				{
					seps:  []Sep{{Key: []byte("b"), Ptr: 41}, {Key: []byte("mmmm1"), Ptr: 42}, {Key: []byte("a"), Ptr: 43}},
					probe: []byte("mmmm2"),
				},
			} {
				unsortedPage := make([]byte, cfg.PageSize)
				if b.Build(cfg, unsortedPage, uc.seps, 40) == 3 {
					uIdx, _, uErr := b.DescendIdx(cfg, unsortedPage, uc.probe, tc)
					if uErr == nil && ProbeOutsideChildInterval(cfg, unsortedPage, uIdx+1, uc.probe) {
						t.Fatalf("type %#x unsorted probe=%q falsely rejected DescendIdx-routed child %d",
							b.Type(), uc.probe, uIdx+1)
					}
				}
			}
			// Randomized unsorted separator permutations (including 4-byte head ties):
			// ProbeOutsideChildInterval must NEVER return true for the child DescendIdx selects!
			rng := rand.New(rand.NewPCG(0x5E6B, uint64(b.Type())))
			vocab := []string{"a", "aaaa1", "aaaa2", "aaaa3", "b", "mmmm1", "mmmm2", "z"}
			for trial := 0; trial < 64; trial++ {
				cnt := 2 + rng.IntN(5)
				permSeps := make([]Sep, cnt)
				for i := 0; i < cnt; i++ {
					permSeps[i] = Sep{Key: []byte(vocab[rng.IntN(len(vocab))]), Ptr: UnitID(100 + i)}
				}
				permPage := make([]byte, cfg.PageSize)
				if b.Build(cfg, permPage, permSeps, 99) != cnt {
					continue
				}
				for _, pk := range vocab {
					pIdx, _, pErr := b.DescendIdx(cfg, permPage, []byte(pk), tc)
					if pErr == nil && ProbeOutsideChildInterval(cfg, permPage, pIdx+1, []byte(pk)) {
						t.Fatalf("type %#x trial %d probe=%q falsely rejected routed child %d",
							b.Type(), trial, pk, pIdx+1)
					}
				}
			}
			// Rotted SepHeads on 0x04: sep[0]="d" in heap, SepHeads[0]=head4("z") -> DescendIdx("m") routes to child 0,
			// so ProbeOutsideChildInterval(0, "m") MUST return false.
			if b.Type() == PageBranchSegBase {
				rotHeads := make([]byte, cfg.PageSize)
				b.Build(cfg, rotHeads, []Sep{{Key: []byte("d"), Ptr: 51}}, 50)
				le.PutUint32(rotHeads[branchStart(cfg):], head4([]byte("z")))
				rIdx, _, rErr := b.DescendIdx(cfg, rotHeads, []byte("m"), tc)
				if rErr != nil || rIdx+1 != 0 {
					t.Fatalf("0x04 rotted SepHeads DescendIdx=(%d, %v), want (-1, nil)", rIdx, rErr)
				}
				if ProbeOutsideChildInterval(cfg, rotHeads, 0, []byte("m")) {
					t.Fatal("0x04 rotted SepHeads ProbeOutsideChildInterval(0, \"m\") falsely returned true")
				}
				// Also test p > 0 gatePrefix arm with rotted SepHeads[0].
				rotPfxHeads := make([]byte, cfg.PageSize)
				b.Build(cfg, rotPfxHeads, []Sep{
					{Key: []byte("pfx/d"), Ptr: 61},
					{Key: []byte("pfx/k"), Ptr: 62},
				}, 60)
				le.PutUint32(rotPfxHeads[branchStart(cfg):], head4([]byte("z")))
				if ProbeOutsideChildInterval(cfg, rotPfxHeads, 1, []byte("aaa")) {
					t.Fatal("0x04 p>0 rotted SepHeads ProbeOutsideChildInterval falsely returned true")
				}
			}
		}
	}

	// Cold-nil scratch on a 0-length separator in SegbChildBounds must return non-nil []byte{}.
	for _, b := range []branch{BranchSegregated{}, BranchBuffered{}} {
		emptySepPage := make([]byte, cfg.PageSize)
		b.Build(cfg, emptySepPage, []Sep{{Key: []byte{}, Ptr: 91}}, 90)
		var coldLo, coldHi []byte
		lo, _, hasLoKE, _, _, _, err := SegbChildBounds(cfg, emptySepPage, 1, true, false, &coldLo, &coldHi)
		if err != nil || lo == nil || len(lo) != 0 || hasLoKE {
			t.Fatalf("type %#x cold-nil 0-len lo=(%#v, %v, %v), want non-nil empty", b.Type(), lo, hasLoKE, err)
		}
		var coldLo2, coldHi2 []byte
		_, _, _, hi, _, hasHiKE, err := SegbChildBounds(cfg, emptySepPage, 0, false, true, &coldLo2, &coldHi2)
		if err != nil || hi == nil || len(hi) != 0 || hasHiKE {
			t.Fatalf("type %#x cold-nil 0-len hi=(%#v, %v, %v), want non-nil empty", b.Type(), hi, hasHiKE, err)
		}
	}

	// Foreign/empty/<headerSize AppendBranchChildren, mid-loop 0x03 corrupt-cell rollback, & SegbChildBounds controls.
	leafPage := make([]byte, cfg.PageSize)
	(LeafInterleaved{}).Build(cfg, leafPage, []Entry{{Key: []byte("k"), Val: []byte("v")}})
	if out, marked, err := AppendBranchChildren(cfg, nil, []UnitID{7}); err != nil || marked || !slices.Equal(out, []UnitID{7}) {
		t.Fatalf("AppendBranchChildren(nil)=(%v, %v, %v)", out, marked, err)
	}
	for _, shortTyp := range []byte{PageBranchPlain, PageBranchSegBase, PageBranchSegBuffer} {
		if out, marked, err := AppendBranchChildren(cfg, []byte{shortTyp}, []UnitID{7}); err != nil || marked || !slices.Equal(out, []UnitID{7}) {
			t.Fatalf("AppendBranchChildren(short %#x)=(%v, %v, %v), want ([7], false, nil)", shortTyp, out, marked, err)
		}
	}
	corruptPlain := make([]byte, cfg.PageSize)
	(BranchPlain{}).Build(cfg, corruptPlain, inlineSets[0], 10)
	le.PutUint16(corruptPlain[branchStart(cfg)+plainDirEntry*1:], uint16(cfg.contentEnd()-2))
	preKids := make([]UnitID, 2, 16)
	preKids[0], preKids[1] = 101, 102
	if out, marked, err := AppendBranchChildren(cfg, corruptPlain, preKids); err != errPlainCell || !marked || !slices.Equal(out, []UnitID{101, 102}) {
		t.Fatalf("AppendBranchChildren corrupt mid-loop 0x03=(%v, %v, %v), want ([101 102], true, errPlainCell)", out, marked, err)
	}
	if out, marked, err := AppendBranchChildren(cfg, leafPage, []UnitID{7}); err != nil || marked || !slices.Equal(out, []UnitID{7}) {
		t.Fatalf("AppendBranchChildren(leaf)=(%v, %v, %v)", out, marked, err)
	}
	var dummy []byte
	if _, _, _, _, _, _, err := SegbChildBounds(cfg, leafPage, 0, false, false, &dummy, &dummy); err != errSegbLayout {
		t.Fatalf("SegbChildBounds(leaf)=%v, want errSegbLayout", err)
	}
	if _, _, _, _, _, _, err := SegbChildBounds(cfg, make([]byte, cfg.PageSize-1), 0, false, false, &dummy, &dummy); err != errSegbLayout {
		t.Fatalf("SegbChildBounds(short)=%v, want errSegbLayout", err)
	}
	{
		// Corrupt needLo and needHi spans and overflow cuts on SegbChildBounds -> errSegbSpan.
		sbPage := make([]byte, cfg.PageSize)
		(BranchBuffered{}).Build(cfg, sbPage, inlineSets[0], 10)
		dirBase := branchStart(cfg)
		// Descending offsets: slot 0 > slot 1 so span 0 is inverted.
		badSpan := bytes.Clone(sbPage)
		le.PutUint16(badSpan[dirBase:], 8)
		le.PutUint16(badSpan[dirBase+2:], 4)
		if _, _, _, _, _, _, err := SegbChildBounds(cfg, badSpan, 1, true, false, &dummy, &dummy); err != errSegbSpan {
			t.Fatalf("SegbChildBounds corrupt needLo span=%v, want errSegbSpan", err)
		}
		if _, _, _, _, _, _, err := SegbChildBounds(cfg, badSpan, 0, false, true, &dummy, &dummy); err != errSegbSpan {
			t.Fatalf("SegbChildBounds corrupt needHi span=%v, want errSegbSpan", err)
		}
		// Mark inline slot 0 with ovfMark (short span != T+keyExtSize) -> segbOpenOvfSpan fails with errSegbSpan.
		badOvf := bytes.Clone(sbPage)
		le.PutUint16(badOvf[dirBase:], le.Uint16(badOvf[dirBase:])|uint16(ovfMark))
		if _, _, _, _, _, _, err := SegbChildBounds(cfg, badOvf, 1, true, false, &dummy, &dummy); err != errSegbSpan {
			t.Fatalf("SegbChildBounds corrupt needLo ovf=%v, want errSegbSpan", err)
		}
		if _, _, _, _, _, _, err := SegbChildBounds(cfg, badOvf, 0, false, true, &dummy, &dummy); err != errSegbSpan {
			t.Fatalf("SegbChildBounds corrupt needHi ovf=%v, want errSegbSpan", err)
		}
	}

	// 4. BufferSeek / SidecarSeek & BufferEndpoints / SidecarEndpoints parity across counts 0, 1, 6 (with duplicate keys).
	var bb BranchBuffered
	sameMsg := func(a, b Msg) bool {
		return a.Op == b.Op && bytes.Equal(a.Key, b.Key) && bytes.Equal(a.Val, b.Val)
	}
	msgs := []Msg{
		{Op: 1, Key: []byte("k/01"), Val: []byte("v1")},
		{Op: 2, Key: []byte("k/03")},
		{Op: 1, Key: []byte("k/03"), Val: []byte("v3b")},
		{Op: 1, Key: []byte("k/05"), Val: []byte("v5")},
		{Op: 1, Key: []byte("k/07"), Val: []byte("v7")},
		{Op: 2, Key: []byte("k/09")},
	}
	seekProbes := [][]byte{
		[]byte(""),
		[]byte("k/00"),
		[]byte("k/01"),
		[]byte("k/02"),
		[]byte("k/03"),
		[]byte("k/04"),
		[]byte("k/05"),
		[]byte("k/08"),
		[]byte("k/09"),
		[]byte("k/99"),
	}
	for _, count := range []int{0, 1, len(msgs)} {
		bPage := make([]byte, cfg.PageSize)
		bb.Build(cfg, bPage, inlineSets[0], 10)
		sPage := make([]byte, cfg.PageSize)
		InitSidecar(cfg, sPage)
		for i := 0; i < count; i++ {
			ok, err := bb.AppendMessage(cfg, bPage, msgs[i])
			if err != nil || !ok {
				t.Fatalf("AppendMessage(%d)=(%v, %v)", i, ok, err)
			}
			if !runAppend(sPage, sidecarRunLo, cfg.contentEnd(), msgs[i]) {
				t.Fatalf("sidecar runAppend(%d) failed", i)
			}
		}

		bFirst, bLast, bN, err := bb.BufferEndpoints(cfg, bPage)
		if err != nil || bN != count {
			t.Fatalf("count=%d BufferEndpoints=(%d, %v)", count, bN, err)
		}
		sFirst, sLast, sN, err := SidecarEndpoints(cfg, sPage)
		if err != nil || sN != count {
			t.Fatalf("count=%d SidecarEndpoints=(%d, %v)", count, sN, err)
		}
		if count > 0 {
			want0, _ := bb.BufferAt(cfg, bPage, 0)
			wantL, _ := bb.BufferAt(cfg, bPage, count-1)
			if !sameMsg(bFirst, want0) || !sameMsg(bLast, wantL) ||
				!sameMsg(sFirst, want0) || !sameMsg(sLast, wantL) {
				t.Fatalf("count=%d endpoints mismatch: b=(%+v,%+v) s=(%+v,%+v) want=(%+v,%+v)",
					count, bFirst, bLast, sFirst, sLast, want0, wantL)
			}
		}

		for _, sp := range seekProbes {
			wantIdx, err := bb.BufferLowerBound(cfg, bPage, count, sp, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, isSide := range []bool{false, true} {
				var idx int
				var prev, cur Msg
				var hasPrev, hasCur bool
				if isSide {
					idx, prev, hasPrev, cur, hasCur, err = SidecarSeek(cfg, sPage, count, sp, nil)
				} else {
					idx, prev, hasPrev, cur, hasCur, err = bb.BufferSeek(cfg, bPage, count, sp, nil)
				}
				if err != nil || idx != wantIdx || hasPrev != (idx > 0) || hasCur != (idx < count) {
					t.Fatalf("count=%d side=%v probe=%q: got (idx=%d prev=%v cur=%v err=%v), want idx=%d",
						count, isSide, sp, idx, hasPrev, hasCur, err, wantIdx)
				}
				if hasPrev {
					wantPrev, _ := bb.BufferAt(cfg, bPage, idx-1)
					if !sameMsg(prev, wantPrev) {
						t.Fatalf("count=%d side=%v probe=%q prev=%+v, want %+v", count, isSide, sp, prev, wantPrev)
					}
				}
				if hasCur {
					wantCur, _ := bb.BufferAt(cfg, bPage, idx)
					if !sameMsg(cur, wantCur) {
						t.Fatalf("count=%d side=%v probe=%q cur=%+v, want %+v", count, isSide, sp, cur, wantCur)
					}
				}
			}
		}
		if _, _, _, _, _, err := bb.BufferSeek(cfg, bPage, count+1, []byte("k/02"), nil); err != errBufRun {
			t.Fatalf("count=%d BufferSeek stale count=%v, want errBufRun", count, err)
		}
		if _, _, _, _, _, err := SidecarSeek(cfg, sPage, count+1, []byte("k/02"), nil); err != errSideRun {
			t.Fatalf("count=%d SidecarSeek stale count=%v, want errSideRun", count, err)
		}
		if count > 1 {
			sentinel := errors.New("bad-op")
			chk := func(m Msg) error {
				if m.Op == 2 {
					return sentinel
				}
				return nil
			}
			if _, _, _, _, _, err := bb.BufferSeek(cfg, bPage, count, []byte("k/02"), chk); err != sentinel {
				t.Fatalf("BufferSeek check rejection=%v, want sentinel", err)
			}
			if _, _, _, _, _, err := SidecarSeek(cfg, sPage, count, []byte("k/02"), chk); err != sentinel {
				t.Fatalf("SidecarSeek check rejection=%v, want sentinel", err)
			}
			// Corrupt slot-0 and slot-(count-1) offsets past tb -> errBufRun / errSideRun / malformed.
			bg, _, _ := bufWindow(cfg, bPage)
			for _, slotOff := range []int{bg.hi - 6, bg.hi - 4 - 2*count} {
				rotB := bytes.Clone(bPage)
				le.PutUint16(rotB[slotOff:], 0xfff0)
				if _, _, _, err := bb.BufferEndpoints(cfg, rotB); err != errBufRun {
					t.Fatalf("BufferEndpoints corrupt slot=%v, want errBufRun", err)
				}
			}
			sHi := cfg.contentEnd()
			for _, slotOff := range []int{sHi - 6, sHi - 4 - 2*count} {
				rotS := bytes.Clone(sPage)
				le.PutUint16(rotS[slotOff:], 0xfff0)
				if _, _, _, err := SidecarEndpoints(cfg, rotS); err != errSideRun {
					t.Fatalf("SidecarEndpoints corrupt slot=%v, want errSideRun", err)
				}
			}
			rotSeekB := bytes.Clone(bPage)
			le.PutUint16(rotSeekB[bg.hi-4-2*((count>>1)+1):], 0xfff0)
			if _, _, _, _, _, err := bb.BufferSeek(cfg, rotSeekB, count, []byte("k/00"), nil); !errors.Is(err, ErrStructure) {
				t.Fatalf("BufferSeek corrupt midpoint=%v, want ErrStructure", err)
			}
			rotSeekS := bytes.Clone(sPage)
			le.PutUint16(rotSeekS[sHi-4-2*((count>>1)+1):], 0xfff0)
			if _, _, _, _, _, err := SidecarSeek(cfg, rotSeekS, count, []byte("k/00"), nil); !errors.Is(err, ErrStructure) {
				t.Fatalf("SidecarSeek corrupt midpoint=%v, want ErrStructure", err)
			}
		}
	}

	// Foreign pages and brim-full unlinked 0x05 branch without a buffer window (g.hi - 4 < g.lo).
	if _, _, _, err := bb.BufferEndpoints(cfg, leafPage); err != errBufRun {
		t.Fatalf("BufferEndpoints(foreign)=%v, want errBufRun", err)
	}
	if _, _, _, _, _, err := bb.BufferSeek(cfg, leafPage, 0, []byte("a"), nil); err != errBufRun {
		t.Fatalf("BufferSeek(foreign)=%v, want errBufRun", err)
	}
	if _, _, _, err := SidecarEndpoints(cfg, leafPage); err != errSideIndex {
		t.Fatalf("SidecarEndpoints(foreign)=%v, want errSideIndex", err)
	}
	if _, _, _, _, _, err := SidecarSeek(cfg, leafPage, 0, []byte("a"), nil); err != errSideRun {
		t.Fatalf("SidecarSeek(foreign)=%v, want errSideRun", err)
	}
	{
		// Pack separators until the free gap is < 4 bytes (no room even for run meta).
		var dense []Sep
		for i := 0; i < 120; i++ {
			dense = append(dense, Sep{Key: fmt.Appendf(nil, "%04d/%s", i, bytes.Repeat([]byte{'d'}, 23)), Ptr: UnitID(i + 1)})
		}
		brim := make([]byte, cfg.PageSize)
		fit := bb.Build(cfg, brim, dense, 1)
		// Trim free gap by synthesising an exact zero-gap DataEnd == ptrBase (valid 0x05 without buffer window).
		_, _, dirBase, hb, _, ptrBase, _, ok := segbDirAt(cfg, brim, 0)
		if !ok {
			t.Fatalf("brim segbDirAt ok=%v fit=%d", ok, fit)
		}
		zeroGapHeap := ptrBase - hb
		le.PutUint16(brim[dirBase+2*fit:], uint16(zeroGapHeap))
		le.PutUint16(brim[6:8], uint16(ptrBase))
		if _, wOK, wErr := bufWindow(cfg, brim); wErr != nil || wOK {
			t.Fatalf("expected valid windowless 0x05 page, got ok=%v err=%v", wOK, wErr)
		}
		if _, _, n, err := bb.BufferEndpoints(cfg, brim); err != nil || n != 0 {
			t.Fatalf("BufferEndpoints(windowless)=(%d, %v), want (0, nil)", n, err)
		}
		if idx, _, hasPrev, _, hasCur, err := bb.BufferSeek(cfg, brim, 0, []byte("a"), nil); err != nil || idx != 0 || hasPrev || hasCur {
			t.Fatalf("BufferSeek(windowless, n=0)=(%d, %v, %v, %v)", idx, hasPrev, hasCur, err)
		}
		if _, _, _, _, _, err := bb.BufferSeek(cfg, brim, 1, []byte("a"), nil); err != errBufRun {
			t.Fatalf("BufferSeek(windowless, n=1)=%v, want errBufRun", err)
		}
	}
}
