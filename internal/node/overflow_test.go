package node

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
)

// extStore is the test extent store: page id -> the key bytes past the
// resident cut. Its compare is the injected TailCompare.
type extStore map[UnitID][]byte

func (s extStore) tc(ref KeyExtentRef, keyTail []byte) int {
	return bytes.Compare(s[ref.Page], keyTail)
}

// addKey registers a full key and returns the overflow entry form.
func (s extStore) addKey(c *Config, full []byte, val []byte, id UnitID) Entry {
	t := c.inlineT()
	s[id] = bytes.Clone(full[t:])
	return Entry{Key: full, Val: val,
		KeyExt: &KeyExtentRef{Page: id, Len: uint32(len(full))}}
}

// ovfFixture builds a mixed corpus: mostly inline dns keys plus huge
// overflow keys sharing long prefixes (adjacent overflow keys with equal
// residents force tail comparisons).
func ovfFixture(c *Config, store extStore) []Entry {
	base := dnsCorpus(300).Entries
	var es []Entry
	for i, e := range base {
		es = append(es, Entry{Key: e.Key, Val: e.Val[:min(20, len(e.Val))]})
		if i%40 == 7 {
			// Two overflow keys diverging only past the resident cut.
			long := bytes.Repeat([]byte{0x6b}, c.inlineT()+40)
			copy(long, e.Key) // sort near the corpus key
			k1 := append(bytes.Clone(long), 0x01)
			k2 := append(bytes.Clone(long), 0x02)
			// k2 is the MVCC-tombstone shape: overflow key, empty value
			// (its content is exactly the 12 reference bytes).
			es = append(es,
				store.addKey(c, k1, []byte("ovf1"), UnitID(0x9000+i)),
				store.addKey(c, k2, nil, UnitID(0x9100+i)))
		}
	}
	slices.SortFunc(es, func(a, b Entry) int { return bytes.Compare(a.Key, b.Key) })
	return slices.CompactFunc(es, func(a, b Entry) bool { return bytes.Equal(a.Key, b.Key) })
}

// auditSingletons: every overflow entry decodes as a restart of a group
// of one with resident length T, and no delta ever follows one.
func auditSingletons(t *testing.T, cfg *Config, l leaf, page []byte) {
	t.Helper()
	_, isSeg := l.(LeafSegregated)
	var nR, p, lim int
	if isSeg {
		var ok bool
		nR, p, lim, _, _, ok = segLeafTable(cfg, page)
		if !ok {
			t.Fatal("segLeafTable failed")
		}
	} else {
		nR = pageRestarts(page)
	}
	for j := 0; j < nR; j++ {
		var off, cnt int
		if isSeg {
			off, cnt = segRestartOff(page, lim, j), segRestartCnt(page, lim, j)
		} else {
			off, cnt = restartOff(cfg, page, j), restartCnt(cfg, page, j)
		}
		if page[off]&entryKeyExt != 0 {
			if cnt != 1 {
				t.Fatalf("overflow restart in group %d of size %d, want singleton", j, cnt)
			}
			if kl := int(le.Uint16(page[off+1:])); kl+p != cfg.inlineT() {
				t.Fatalf("overflow resident length %d + prefix %d = %d, want T=%d", kl, p, kl+p, cfg.inlineT())
			}
		}
	}
}

// TestLeafOverflowRoundTrip: build a mixed page, search every key (full
// probes; overflow ties resolve through the store), decode surfaces
// resident+refs, singleton structure audited.
func TestLeafOverflowRoundTrip(t *testing.T) {
	for _, l := range leafLayouts() {
		cfg := testConfig(0)
		cfg.InlineT = 64 // small threshold so overflow keys are cheap to build
		store := extStore{}
		es := ovfFixture(cfg, store)
		t.Run(leafName(l), func(t *testing.T) {
			page := make([]byte, cfg.PageSize)
			n := l.Build(cfg, page, es)
			if n < 40 {
				t.Fatalf("only %d entries fit", n)
			}
			ovfBuilt := 0
			for _, e := range es[:n] {
				if e.KeyExt != nil {
					ovfBuilt++
				}
			}
			if ovfBuilt < 4 {
				t.Fatalf("only %d overflow entries on the page; fixture under-exercises", ovfBuilt)
			}
			auditSingletons(t, cfg, l, page)
			var kb []byte
			for i, e := range es[:n] {
				v, ve, ok := search(l, cfg, page, e.Key, &kb, store.tc)
				if !ok {
					t.Fatalf("entry %d (%x) missed", i, e.Key[:min(16, len(e.Key))])
				}
				if ve != nil {
					t.Fatalf("entry %d surfaced a value extent it does not have", i)
				}
				if !bytes.Equal(v, e.Val) {
					t.Fatalf("entry %d wrong value", i)
				}
			}
			// Absent probes that tie through residents: same resident
			// bytes, different tail.
			for i, e := range es[:n] {
				if e.KeyExt == nil {
					continue
				}
				probe := append(bytes.Clone(e.Key), 0x7f)
				if _, _, ok := search(l, cfg, page, probe, &kb, store.tc); ok {
					t.Fatalf("overflow probe %d hit an absent key", i)
				}
				short := e.Key[:cfg.inlineT()] // the bare resident, absent as a key
				if _, _, ok := search(l, cfg, page, short, &kb, store.tc); ok {
					t.Fatal("bare resident prefix hit")
				}
			}
			// Decode: overflow entries surface resident bytes + ref.
			i := 0
			decodeAll(l, cfg, page, &kb, func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef) {
				want := es[i]
				if want.KeyExt != nil {
					if ke == nil || ke.Page != want.KeyExt.Page || ke.Len != want.KeyExt.Len {
						t.Fatalf("decode %d: key-extent ref mismatch", i)
					}
					if !bytes.Equal(k, want.Key[:cfg.inlineT()]) {
						t.Fatalf("decode %d: resident bytes wrong", i)
					}
				} else if !bytes.Equal(k, want.Key) {
					t.Fatalf("decode %d: key mismatch", i)
				}
				i++
			})
		})
	}
}

// TestLeafOverflowSplice: inserts and deletes around overflow singletons
// (the rebuild routes) keep the page decodable and ordered; deleting an
// overflow entry needs the tail tie.
func TestLeafOverflowSplice(t *testing.T) {
	for _, l := range leafLayouts() {
		cfg := testConfig(0)
		cfg.InlineT = 64
		store := extStore{}
		es := ovfFixture(cfg, store)
		t.Run(leafName(l), func(t *testing.T) {
			var half, pool []Entry
			for i, e := range es {
				if i%2 == 0 {
					half = append(half, e)
				} else {
					pool = append(pool, e)
				}
			}
			page := make([]byte, cfg.PageSize)
			n := l.Build(cfg, page, half)
			if n < 20 {
				t.Fatalf("only %d fit", n)
			}
			model := slices.Clone(half[:n])
			maxKey := model[len(model)-1].Key
			pool = slices.DeleteFunc(slices.Clone(pool), func(e Entry) bool {
				return bytes.Compare(e.Key, maxKey) > 0
			})
			var sc Scratch
			for i := 0; i < 6; i++ {
				v := model[len(model)/2]
				if _, ok := del(l, cfg, page, &sc, v.Key, store.tc); !ok {
					t.Fatalf("slack delete failed")
				}
				model = slices.DeleteFunc(model, func(e Entry) bool { return bytes.Equal(e.Key, v.Key) })
			}
			r := rnd(99)
			inserted, deletedOvf := 0, 0
			for op := 0; op < 200; op++ {
				if r.IntN(2) == 0 && len(model) > 10 {
					i := r.IntN(len(model))
					e := model[i]
					if _, ok := del(l, cfg, page, &sc, e.Key, store.tc); !ok {
						t.Fatalf("op %d: delete failed", op)
					}
					if e.KeyExt != nil {
						deletedOvf++
					}
					model = slices.Delete(model, i, i+1)
				} else if len(pool) > 0 {
					e := pool[0]
					pool = pool[1:]
					if insert(l, cfg, page, &sc, e, store.tc) {
						i, _ := slices.BinarySearchFunc(model, e, func(a, b Entry) int {
							return bytes.Compare(a.Key, b.Key)
						})
						model = slices.Insert(model, i, e)
						inserted++
					}
				}
				// Full verify each op: decode against the model.
				var kb []byte
				i := 0
				decodeAll(l, cfg, page, &kb, func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef) {
					if i >= len(model) {
						t.Fatalf("op %d: more entries than model", op)
					}
					want := model[i]
					wantKey := want.Key
					if want.KeyExt != nil {
						wantKey = want.Key[:cfg.inlineT()]
					}
					if !bytes.Equal(k, wantKey) {
						t.Fatalf("op %d: entry %d key mismatch", op, i)
					}
					i++
				})
				if i != len(model) {
					t.Fatalf("op %d: decoded %d, model %d", op, i, len(model))
				}
				wantExts := 0
				for _, m := range model {
					wantExts += b2i(m.KeyExt != nil) + b2i(m.ValExt != nil)
				}
				if got := ExtentCount(page); got != wantExts {
					t.Fatalf("op %d: ExtentCount = %d, want %d", op, got, wantExts)
				}
				auditSingletons(t, cfg, l, page)
			}
			if inserted < 20 || deletedOvf < 2 {
				t.Fatalf("under-exercised: %d inserts, %d overflow deletes", inserted, deletedOvf)
			}
		})
	}
}

// TestLeafOverflowGolden pins the wire forms field by field.
func TestLeafOverflowGolden(t *testing.T) {
	cfg := &Config{PageSize: 4096, GroupTarget: 6, InlineT: 8, Checksums: true}
	full := []byte("0123456789abcdef") // 16 bytes, resident cut at 8
	ke := KeyExtentRef{Page: 0x77, Len: 16}
	ve := ExtentRef{Page: 0x88, Len: 1 << 33}

	t.Run("interleaved", func(t *testing.T) {
		l := LeafInterleaved{}
		page := make([]byte, cfg.PageSize)
		es := []Entry{{Key: full, KeyExt: &ke, ValExt: &ve}}
		if l.Build(cfg, page, es) != 1 {
			t.Fatal("build failed")
		}
		off := cfg.contentStart()
		// [F=restart|keyExt|valExt][KL=8][VL=16][resident 8][keyref 12][valref 16]
		if page[off] != entryRestart|entryKeyExt|entryValExt {
			t.Fatalf("flags %#x", page[off])
		}
		if le.Uint16(page[off+1:]) != 8 || le.Uint32(page[off+3:]) != valExtSize {
			t.Fatalf("KL/VL wrong: %d %d", le.Uint16(page[off+1:]), le.Uint32(page[off+3:]))
		}
		if string(page[off+7:off+15]) != "01234567" {
			t.Fatal("resident bytes wrong")
		}
		if got := getKeyExt(page[off+15:]); got != ke {
			t.Fatalf("key ref %+v", got)
		}
		if got := getValExt(page[off+15+keyExtSize:]); got != ve {
			t.Fatalf("val ref %+v (u64 length must survive)", got)
		}
		// The references' literal bytes: ExtPage u64 then TotalLen (u32
		// for a key extent, u64 for a value extent), 12 and 16 bytes.
		if le.Uint64(page[off+15:]) != 0x77 || le.Uint32(page[off+23:]) != 16 {
			t.Fatalf("key ref bytes % x", page[off+15:off+27])
		}
		if le.Uint64(page[off+27:]) != 0x88 || le.Uint64(page[off+35:]) != 1<<33 {
			t.Fatalf("val ref bytes % x", page[off+27:off+43])
		}
		if got := le.Uint16(page[10:12]); got != 2 {
			t.Fatalf("header ExtentCount = %d, want 2", got)
		}
	})

	t.Run("segregated", func(t *testing.T) {
		l := LeafSegregated{}
		page := make([]byte, cfg.PageSize)
		es := []Entry{{Key: full, KeyExt: &ke, ValExt: &ve}}
		if l.Build(cfg, page, es) != 1 {
			t.Fatal("build failed")
		}
		off := cfg.contentStart()
		if page[off] != entryRestart|entryKeyExt|entryValExt {
			t.Fatalf("flags %#x", page[off])
		}
		if le.Uint16(page[off+1:]) != 8 {
			t.Fatal("KL wrong")
		}
		voff := int(le.Uint16(page[off+3:]))
		// Content: keyref 12 then valref 16.
		if got := getKeyExt(page[voff:]); got != ke {
			t.Fatalf("key ref %+v", got)
		}
		if got := getValExt(page[voff+keyExtSize:]); got != ve {
			t.Fatalf("val ref %+v", got)
		}
		if le.Uint64(page[voff:]) != 0x77 || le.Uint32(page[voff+8:]) != 16 {
			t.Fatalf("key ref bytes % x", page[voff:voff+12])
		}
		if le.Uint64(page[voff+12:]) != 0x88 || le.Uint64(page[voff+20:]) != 1<<33 {
			t.Fatalf("val ref bytes % x", page[voff+12:voff+28])
		}
		if vbase(page) != voff {
			t.Fatal("vbase wrong")
		}
		if got := le.Uint16(page[10:12]); got != 2 {
			t.Fatalf("header ExtentCount = %d, want 2", got)
		}
	})
}

// TestInlineThresholdDerivation: two worst-case overflow entries fit
// every page type at the derived T, and Validate rejects above it.
func TestInlineThresholdDerivation(t *testing.T) {
	for _, ps := range []int{4096, 8192, 16384, 65536} {
		for _, sw := range []int{0, 8} {
			for _, cks := range []bool{true, false} {
				testInlineThresholdDerivation(t, ps, sw, cks)
			}
		}
	}
}

// testInlineThresholdDerivation pins the two-worst-case-entries
// guarantee for one config across every leaf and branch layout — the
// derivation must account for the suffix-bounds pair and the checksum
// reserve, and the buffered branch's empty buffer must cost nothing
// against it. The bulk loader's termination leans on the branch half:
// a level whose page could hold only one separator would strand a lone
// child.
func testInlineThresholdDerivation(t *testing.T, ps, sw int, cks bool) {
	{
		cfg := &Config{PageSize: ps, GroupTarget: 6, SuffixWidth: sw, Checksums: cks}
		T := DeriveInlineT(cfg)
		if T < 200 {
			t.Fatalf("derived T=%d implausibly small at page size %d", T, ps)
		}
		cfg.InlineT = T
		if err := cfg.Validate(); err != nil {
			t.Fatal(err)
		}
		full := append(bytes.Repeat([]byte{0x41}, T), bytes.Repeat([]byte{0x42}, 10)...)
		full2 := append(bytes.Repeat([]byte{0x43}, T), bytes.Repeat([]byte{0x44}, 10)...)
		ke1 := KeyExtentRef{Page: 1, Len: uint32(len(full))}
		ke2 := KeyExtentRef{Page: 2, Len: uint32(len(full2))}
		ve := ExtentRef{Page: 3, Len: 9}
		es := []Entry{
			{Key: full, KeyExt: &ke1, ValExt: &ve},
			{Key: full2, KeyExt: &ke2, ValExt: &ve},
		}
		for _, l := range leafLayouts() {
			page := make([]byte, cfg.PageSize)
			if got := l.Build(cfg, page, es); got != 2 {
				t.Fatalf("%s@%d: %d of 2 worst-case entries fit at T=%d", leafName(l), ps, got, T)
			}
		}
		seps := []Sep{
			{Key: full, Ptr: 1, KeyExt: &ke1},
			{Key: full2, Ptr: 2, KeyExt: &ke2},
		}
		for _, b := range branchLayouts() {
			page := make([]byte, cfg.PageSize)
			if got := b.Build(cfg, page, seps, 9); got != 2 {
				t.Fatalf("%s@%d/sw%d/cks%v: %d of 2 worst-case separators fit at T=%d", branchName(b), ps, sw, cks, got, T)
			}
		}
		{
			// The buffered branch: bit-valid segregated with an empty
			// buffer — same two-separator floor.
			bb := BranchBuffered{}
			page := make([]byte, cfg.PageSize)
			if got := bb.Build(cfg, page, seps, 9); got != 2 {
				t.Fatalf("buffered@%d/sw%d/cks%v: %d of 2 worst-case separators fit at T=%d", ps, sw, cks, got, T)
			}
		}
		cfg.InlineT = T + 1
		if err := cfg.Validate(); err == nil {
			t.Fatal("Validate accepted a threshold above the derived maximum")
		}
	}
}

// TestBranchOverflowMarkers: marked cells in both branch layouts route
// through the extent store; the plain branch splices marked cells, the
// segregated branch refuses (rebuild contract).
func TestBranchOverflowMarkers(t *testing.T) {
	cfg := testConfig(0)
	cfg.InlineT = 64
	store := extStore{}
	long := bytes.Repeat([]byte{0x6d}, cfg.inlineT()+30)
	full1 := append(bytes.Clone(long), 0x01)
	full2 := append(bytes.Clone(long), 0x02)
	t1 := bytes.Clone(full1[cfg.inlineT():])
	t2 := bytes.Clone(full2[cfg.inlineT():])
	store[0xa1] = t1
	store[0xa2] = t2
	seps := []Sep{
		{Key: []byte("aa-small"), Ptr: 1},
		{Key: full1, Ptr: 2, KeyExt: &KeyExtentRef{Page: 0xa1, Len: uint32(len(full1))}},
		{Key: full2, Ptr: 3, KeyExt: &KeyExtentRef{Page: 0xa2, Len: uint32(len(full2))}},
		{Key: []byte("zz-small"), Ptr: 4},
	}
	for _, b := range branchLayouts() {
		t.Run(branchName(b), func(t *testing.T) {
			page := make([]byte, cfg.PageSize)
			if n := b.Build(cfg, page, seps, 7); n != 4 {
				t.Fatalf("built %d of 4", n)
			}
			// Routing: below all, at each separator, between the twins
			// (tail tie), above all.
			cases := []struct {
				key  []byte
				want UnitID
			}{
				{[]byte("a"), 7},
				{[]byte("aa-small"), 1},
				{full1, 2},
				{append(bytes.Clone(full1), 0x00), 2}, // past full1, below full2
				{full2, 3},
				{[]byte("zz-small"), 4},
				{bytes.Repeat([]byte{0xff}, 10), 4},
			}
			for _, tcase := range cases {
				if got := descend(b, cfg, page, tcase.key, store.tc); got != tcase.want {
					t.Fatalf("key %x routed to %#x, want %#x", tcase.key[:min(12, len(tcase.key))], got, tcase.want)
				}
			}
			// The resident-equal probe shorter than the full separator
			// routes below both twins (stored keys extend it).
			resOnly := bytes.Clone(long)
			if got := descend(b, cfg, page, resOnly, store.tc); got != 1 {
				t.Fatalf("resident-only probe routed to %#x, want 1", got)
			}
			// Splice behavior.
			extraOvf := Sep{Key: append(bytes.Clone(long), 0x03), Ptr: 5,
				KeyExt: &KeyExtentRef{Page: 0xa3, Len: uint32(len(long) + 1)}}
			store[0xa3] = append(bytes.Clone(long[cfg.inlineT():]), 0x03)
			switch b.(type) {
			case BranchPlain:
				if !insertSep(b, cfg, page, extraOvf, store.tc) {
					t.Fatal("plain branch refused a marked insert")
				}
				if got := descend(b, cfg, page, extraOvf.Key, store.tc); got != 5 {
					t.Fatalf("inserted marked cell routes to %#x", got)
				}
			case BranchSegregated:
				if insertSep(b, cfg, page, extraOvf, store.tc) {
					t.Fatal("segregated branch spliced a marked insert; contract says rebuild")
				}
				// The rebuild path (Build) handles the same edit.
				var all []Sep
				all = append(all, seps...)
				all = append(all, extraOvf)
				slices.SortFunc(all, func(a, x Sep) int { return bytes.Compare(a.Key, x.Key) })
				page2 := make([]byte, cfg.PageSize)
				if b.Build(cfg, page2, all, 7) != 5 {
					t.Fatal("rebuild with the extra marked separator failed")
				}
				if got := descend(b, cfg, page2, extraOvf.Key, store.tc); got != 5 {
					t.Fatalf("rebuilt page routes marked key to %#x", got)
				}
			}
		})
	}
}

// TestDeleteReturnsFreedRefs: deleting extent-bearing entries surfaces
// their references — a caller that drops them leaks extents, so the
// signature forces the routing decision.
func TestDeleteReturnsFreedRefs(t *testing.T) {
	for _, l := range leafLayouts() {
		cfg := testConfig(0)
		cfg.InlineT = 64
		t.Run(leafName(l), func(t *testing.T) {
			store := extStore{}
			full := append(bytes.Repeat([]byte{0x51}, cfg.inlineT()), []byte("tail-bytes")...)
			ovf := store.addKey(cfg, full, nil, 0xEE)
			ovf.ValExt = &ExtentRef{Page: 0xEF, Len: 777}
			es := []Entry{
				{Key: []byte("aaa"), Val: []byte("v")},
				{Key: []byte("bbb"), ValExt: &ExtentRef{Page: 0xE0, Len: 42}},
				ovf,
				{Key: []byte("zzz"), Val: []byte("v")},
			}
			slices.SortFunc(es, func(a, b Entry) int { return bytes.Compare(a.Key, b.Key) })
			page := make([]byte, cfg.PageSize)
			if l.Build(cfg, page, es) != 4 {
				t.Fatal("build failed")
			}
			var sc Scratch
			freed, ok := del(l, cfg, page, &sc, []byte("bbb"), store.tc)
			if !ok || len(freed) != 1 || freed[0] != (ExtentRef{Page: 0xE0, Len: 42}) {
				t.Fatalf("value-extent delete freed %v", freed)
			}
			freed, ok = del(l, cfg, page, &sc, full, store.tc)
			if !ok || len(freed) != 2 {
				t.Fatalf("overflow delete freed %v", freed)
			}
			wantKey := ExtentRef{Page: 0xEE, Len: uint64(len(full) - cfg.inlineT())}
			if freed[0] != wantKey || freed[1] != (ExtentRef{Page: 0xEF, Len: 777}) {
				t.Fatalf("overflow delete refs wrong: %v", freed)
			}
			freed, ok = del(l, cfg, page, &sc, []byte("aaa"), store.tc)
			if !ok || freed != nil {
				t.Fatalf("inline delete freed %v", freed)
			}
		})
	}
}

// TestSegBranchPrefixPastThreshold: overflow separators whose full keys
// share past the inline threshold clamp the page prefix to T-4 on
// BranchSegregated (0x04, preserving 4 resident post-prefix bytes for
// SepHeads) and to T on BranchBuffered (0x05, which omits SepHeads).
func TestSegBranchPrefixPastThreshold(t *testing.T) {
	cfg := testConfig(0)
	cfg.InlineT = 64
	store := extStore{}
	long := bytes.Repeat([]byte{0x77}, cfg.inlineT()+36) // shared WAY past T
	k1 := append(bytes.Clone(long), 0x01)
	k2 := append(bytes.Clone(long), 0x02)
	store[0xB1] = bytes.Clone(k1[cfg.inlineT():])
	store[0xB2] = bytes.Clone(k2[cfg.inlineT():])
	seps := []Sep{
		{Key: k1, Ptr: 1, KeyExt: &KeyExtentRef{Page: 0xB1, Len: uint32(len(k1))}},
		{Key: k2, Ptr: 2, KeyExt: &KeyExtentRef{Page: 0xB2, Len: uint32(len(k2))}},
	}
	for _, b := range []branch{BranchSegregated{}, BranchBuffered{}} {
		page := make([]byte, cfg.PageSize)
		if n := b.Build(cfg, page, seps, 7); n != 2 { // must not panic
			t.Fatalf("%T built %d of 2", b, n)
		}
		maxP := cfg.inlineT() - head4Size
		if b.Type() == PageBranchSegBuffer {
			maxP = cfg.inlineT()
		}
		if p := pagePrefix(page); p != maxP {
			t.Fatalf("%T page prefix %d, want %d", b, p, maxP)
		}
		if got := descend(b, cfg, page, k1, store.tc); got != 1 {
			t.Fatalf("%T k1 routed to %#x", b, got)
		}
		if got := descend(b, cfg, page, k2, store.tc); got != 2 {
			t.Fatalf("%T k2 routed to %#x", b, got)
		}
		if got := descend(b, cfg, page, long, store.tc); got != 7 {
			t.Fatalf("%T resident-only probe routed to %#x, want ptr0", b, got)
		}
	}
}

// TestInlineThresholdFollowsDeclaredLayouts: the threshold derives from
// the layouts a tree declares (REQ-format-inline-threshold) and is the
// LARGEST that works. Over the whole configuration domain — every node
// size, checksums on and off, suffix bounds on and off, every leaf and
// branch pair — the declared pair holds two worst-case overflow entries
// in its leaf and two worst-case separators in its branch at T, and at
// T+1 one of the two declared page types no longer does; a declared
// derivation is never below the undeclared (every-layout) one.
func TestInlineThresholdFollowsDeclaredLayouts(t *testing.T) {
	worst := func(T int) ([]Entry, []Sep) {
		full := append(bytes.Repeat([]byte{0x41}, T), bytes.Repeat([]byte{0x42}, 10)...)
		full2 := append(bytes.Repeat([]byte{0x43}, T), bytes.Repeat([]byte{0x44}, 10)...)
		ke1 := KeyExtentRef{Page: 1, Len: uint32(len(full))}
		ke2 := KeyExtentRef{Page: 2, Len: uint32(len(full2))}
		ve := ExtentRef{Page: 3, Len: 9}
		return []Entry{{Key: full, KeyExt: &ke1, ValExt: &ve}, {Key: full2, KeyExt: &ke2, ValExt: &ve}},
			[]Sep{{Key: full, Ptr: 1, KeyExt: &ke1}, {Key: full2, Ptr: 2, KeyExt: &ke2}}
	}
	holds := func(cfg *Config, l leaf, b branch, T int) (leafOK, branchOK bool) {
		es, seps := worst(T)
		page := make([]byte, cfg.PageSize)
		leafOK = l.Build(cfg, page, es) == 2
		branchOK = b.Build(cfg, page, seps, 9) == 2
		return
	}
	for ps := 4096; ps <= 65536; ps <<= 1 {
		for _, cks := range []bool{true, false} {
			for _, sw := range []int{0, 8} {
				blind := DeriveInlineT(&Config{PageSize: ps, GroupTarget: 6, SuffixWidth: sw, Checksums: cks})
				for _, l := range leafLayouts() {
					for _, b := range []branch{BranchPlain{}, BranchSegregated{}, BranchBuffered{}} {
						name := fmt.Sprintf("%s/%s@%d/cks%v/sw%d", leafName(l), branchName(b), ps, cks, sw)
						cfg := &Config{PageSize: ps, GroupTarget: 6, SuffixWidth: sw, Checksums: cks, LeafType: l.Type(), BranchType: b.Type()}
						T := DeriveInlineT(cfg)
						if T < blind {
							t.Fatalf("%s: declared T=%d below the undeclared %d", name, T, blind)
						}
						cfg.InlineT = T
						if lo, bo := holds(cfg, l, b, T); !lo || !bo {
							t.Fatalf("%s: at T=%d leaf holds two: %v, branch holds two: %v", name, T, lo, bo)
						}
						cfg.InlineT = T + 1
						if lo, bo := holds(cfg, l, b, T+1); lo && bo {
							t.Fatalf("%s: T=%d is not the largest — both declared page types hold two at T+1", name, T)
						}
					}
				}
			}
		}
	}
}
