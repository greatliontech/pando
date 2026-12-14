package node

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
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
