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
