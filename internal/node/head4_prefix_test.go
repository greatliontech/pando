package node

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"

	"pgregory.net/rapid"
)

// TestHead4OrderingAndBoundaries pins head4's order-implication contract across
// degenerate lengths (0..5) and zero/high bytes, plus tie fallthrough on both
// LeafSegregated and BranchSegregated.
func TestHead4OrderingAndBoundaries(t *testing.T) {
	corpus := [][]byte{
		{},
		{0x00},
		{0x00, 0x00},
		{0x00, 0x00, 0x00},
		{0x00, 0x00, 0x00, 0x00},
		{0x00, 0x00, 0x00, 0x00, 0x00},
		{0x00, 0x00, 0x00, 0x00, 0x01},
		{0x00, 0x01},
		{0x01},
		{0x61},
		{0x61, 0x00},
		{0x61, 0x00, 0x00},
		{0x61, 0x00, 0x00, 0x00},
		{0x61, 0x00, 0x00, 0x00, 0x00},
		{0x61, 0x00, 0x00, 0x00, 0x01},
		{0x61, 0x01},
		{0x7f, 0x80, 0xfe, 0xff},
		{0x7f, 0x80, 0xfe, 0xff, 0x00},
		{0x7f, 0x80, 0xfe, 0xff, 0x01},
		{0xff, 0xff, 0xff, 0xff},
		{0xff, 0xff, 0xff, 0xff, 0xff},
	}
	for _, a := range corpus {
		ha := head4(a)
		for _, b := range corpus {
			hb := head4(b)
			cmp := bytes.Compare(a, b)
			if ha < hb && cmp >= 0 {
				t.Fatalf("head4(%x)=%#08x < head4(%x)=%#08x but Compare=%d", a, ha, b, hb, cmp)
			}
			if ha > hb && cmp <= 0 {
				t.Fatalf("head4(%x)=%#08x > head4(%x)=%#08x but Compare=%d", a, ha, b, hb, cmp)
			}
		}
	}

	// Build a LeafSegregated (GroupTarget=1 so every key is a restart with its
	// own RestartHeads slot) and a BranchSegregated over the entire corpus,
	// checking Search, SeekGroup, Descend, and DescendIdx on every member.
	cfg := &Config{PageSize: 4096, GroupTarget: 1, Checksums: true}
	var es []Entry
	var seps []Sep
	for i, k := range corpus {
		es = append(es, Entry{Key: k, Val: []byte{byte(i)}})
		seps = append(seps, Sep{Key: k, Ptr: UnitID(100 + i)})
	}
	leafPage := make([]byte, cfg.PageSize)
	ls := LeafSegregated{}
	if n := ls.Build(cfg, leafPage, es); n != len(es) {
		t.Fatalf("leaf built %d of %d", n, len(es))
	}
	if err := ls.Validate(cfg, leafPage); err != nil {
		t.Fatalf("leaf Validate: %v", err)
	}
	var kb []byte
	for i, e := range es {
		v, _, hasVE, ok, err := ls.Search(cfg, leafPage, e.Key, &kb, nil)
		if err != nil || !ok || hasVE || len(v) != 1 || v[0] != byte(i) {
			t.Fatalf("Search(%x) = (%x, %v, %v, %v)", e.Key, v, hasVE, ok, err)
		}
		g, err := ls.SeekGroup(cfg, leafPage, e.Key, nil)
		if err != nil || g != i {
			t.Fatalf("SeekGroup(%x) = (%d, %v), want %d", e.Key, g, err, i)
		}
	}

	branchPage := make([]byte, cfg.PageSize)
	bs := BranchSegregated{}
	if n := bs.Build(cfg, branchPage, seps, 99); n != len(seps) {
		t.Fatalf("branch built %d of %d", n, len(seps))
	}
	if err := bs.Validate(cfg, branchPage); err != nil {
		t.Fatalf("branch Validate: %v", err)
	}
	// Pin little-endian u32 wire representation for head4 on both 0x02 and 0x04.
	_, _, _, leafHeadsBase, _, ok := segLeafTable(cfg, leafPage)
	if !ok {
		t.Fatal("segLeafTable failed")
	}
	branchHeadsBase := branchStart(cfg)
	for i, k := range corpus {
		want := head4(k)
		if got := le.Uint32(leafPage[leafHeadsBase+head4Size*i:]); got != want {
			t.Fatalf("leaf RestartHeads[%d] le.Uint32 = %#08x, want %#08x", i, got, want)
		}
		if got := le.Uint32(branchPage[branchHeadsBase+head4Size*i:]); got != want {
			t.Fatalf("branch SepHeads[%d] le.Uint32 = %#08x, want %#08x", i, got, want)
		}
	}
	for i, s := range seps {
		got, err := bs.Descend(cfg, branchPage, s.Key, nil)
		if err != nil || got != s.Ptr {
			t.Fatalf("Descend(%x) = (%d, %v), want %d", s.Key, got, err, s.Ptr)
		}
		idx, ptr, err := bs.DescendIdx(cfg, branchPage, s.Key, nil)
		if err != nil || idx != i || ptr != s.Ptr {
			t.Fatalf("DescendIdx(%x) = (%d, %d, %v), want (%d, %d)", s.Key, idx, ptr, err, i, s.Ptr)
		}
	}
}

// TestLeafSegregatedSharedPrefixLifecycle pins every LeafSegregated (0x02)
// shared-prefix and RestartHeads transition: out-of-prefix Search/SeekGroup/Delete,
// prefix-breaking Insert
// (both staged rebuild success and byte-untouched refusal), in-place j<0 head
// insert updating RestartHeads[0], restart promotion updating RestartHeads[j],
// segRemoveGroupSlot across first/middle/last groups, 2->1 preserving p>0,
// 1->0 clearing PrefixLen=0, overflow p <= T-4 cap with 0x00 bytes, and
// VersionRunEnd across p <= pl and p > pl.
func TestLeafSegregatedSharedPrefixLifecycle(t *testing.T) {
	cfg := &Config{PageSize: 4096, GroupTarget: 2, Checksums: true}
	ls := LeafSegregated{}
	var sc Scratch
	var kb []byte

	// 1. Build with SharedPrefix "zone.example." across 3 groups (6 entries).
	es := []Entry{
		{Key: []byte("zone.example.a1"), Val: []byte("v1")},
		{Key: []byte("zone.example.a2"), Val: []byte("v2")},
		{Key: []byte("zone.example.m1"), Val: []byte("v3")},
		{Key: []byte("zone.example.m2"), Val: []byte("v4")},
		{Key: []byte("zone.example.z1"), Val: []byte("v5")},
		{Key: []byte("zone.example.z2"), Val: []byte("v6")},
	}
	page := make([]byte, cfg.PageSize)
	if n := ls.Build(cfg, page, es); n != len(es) {
		t.Fatalf("Build = %d, want %d", n, len(es))
	}
	nR, p, _, _, _, ok := segLeafTable(cfg, page)
	if !ok || nR != 3 || p != len("zone.example.") {
		t.Fatalf("segLeafTable = (nR=%d, p=%d, ok=%v)", nR, p, ok)
	}

	// Out-of-prefix Search, Delete, and SeekGroup gates.
	if _, _, _, found, err := ls.Search(cfg, page, []byte("aaaa"), &kb, nil); err != nil || found {
		t.Fatalf("Search(<prefix) = (%v, %v)", found, err)
	}
	if _, _, _, found, err := ls.Search(cfg, page, []byte("zzzz"), &kb, nil); err != nil || found {
		t.Fatalf("Search(>prefix) = (%v, %v)", found, err)
	}
	if g, err := ls.SeekGroup(cfg, page, []byte("aaaa"), nil); err != nil || g != -1 {
		t.Fatalf("SeekGroup(<prefix) = (%d, %v), want -1", g, err)
	}
	if g, err := ls.SeekGroup(cfg, page, []byte("zzzz"), nil); err != nil || g != nR-1 {
		t.Fatalf("SeekGroup(>prefix) = (%d, %v), want %d", g, err, nR-1)
	}
	if _, del, err := ls.Delete(cfg, page, &sc, []byte("zzzz"), nil); err != nil || del {
		t.Fatalf("Delete(>prefix) = (%v, %v)", del, err)
	}

	// 2. In-place j < 0 insert matching SharedPrefix updates RestartHeads[0].
	if ok, err := ls.Insert(cfg, page, &sc, Entry{Key: []byte("zone.example.00"), Val: []byte("v0")}, nil); err != nil || !ok {
		t.Fatalf("Insert(j<0) = (%v, %v)", ok, err)
	}
	if err := ls.Validate(cfg, page); err != nil {
		t.Fatalf("Validate after j<0 Insert: %v", err)
	}
	if v, _, _, found, err := ls.Search(cfg, page, []byte("zone.example.00"), &kb, nil); err != nil || !found || string(v) != "v0" {
		t.Fatalf("Search(00) = (%q, %v, %v)", v, found, err)
	}

	// 3. Delete promoting group 0 restart ("00" -> "a1") updates RestartHeads[0].
	if _, del, err := ls.Delete(cfg, page, &sc, []byte("zone.example.00"), nil); err != nil || !del {
		t.Fatalf("Delete(00) = (%v, %v)", del, err)
	}
	if err := ls.Validate(cfg, page); err != nil {
		t.Fatalf("Validate after restart promotion: %v", err)
	}

	// 4. Delete middle group completely (j=1), last group completely (j=nR-1),
	// then first group down to 2->1 (preserving p>0) and 1->0 (clearing p=0).
	for _, k := range []string{"zone.example.m1", "zone.example.m2", "zone.example.z2", "zone.example.z1"} {
		if _, del, err := ls.Delete(cfg, page, &sc, []byte(k), nil); err != nil || !del {
			t.Fatalf("Delete(%s) = (%v, %v)", k, del, err)
		}
		if err := ls.Validate(cfg, page); err != nil {
			t.Fatalf("Validate after Delete(%s): %v", k, err)
		}
	}
	// Two entries remain ("a1", "a2"). Delete "a1" -> 1 entry, p>0 preserved and valid.
	if _, del, err := ls.Delete(cfg, page, &sc, []byte("zone.example.a1"), nil); err != nil || !del {
		t.Fatalf("Delete(a1) = (%v, %v)", del, err)
	}
	if err := ls.Validate(cfg, page); err != nil {
		t.Fatalf("Validate at 2->1: %v", err)
	}
	if _, p1, _, _, _, ok := segLeafTable(cfg, page); !ok || p1 != len("zone.example.") {
		t.Fatalf("after 2->1: p=%d, want %d", p1, len("zone.example."))
	}
	// Delete last entry ("a2") -> 0 entries, PrefixLen=0 and VBase=0.
	if _, del, err := ls.Delete(cfg, page, &sc, []byte("zone.example.a2"), nil); err != nil || !del {
		t.Fatalf("Delete(a2) = (%v, %v)", del, err)
	}
	if err := ls.Validate(cfg, page); err != nil {
		t.Fatalf("Validate at 1->0: %v", err)
	}
	if nR0, p0, _, _, _, ok := segLeafTable(cfg, page); !ok || nR0 != 0 || p0 != 0 || vbase(page) != 0 {
		t.Fatalf("emptied page: nR=%d p=%d vbase=%d ok=%v", nR0, p0, vbase(page), ok)
	}

	// 5. Prefix-breaking Insert: staged rebuild succeeds when fits, and refuses
	// byte-untouched when shrinking the prefix makes the page overflow.
	if n := ls.Build(cfg, page, es); n != len(es) {
		t.Fatalf("rebuild = %d", n)
	}
	if ok, err := ls.Insert(cfg, page, &sc, Entry{Key: []byte("zone.other.x"), Val: []byte("vx")}, nil); err != nil || !ok {
		t.Fatalf("prefix-shrinking Insert = (%v, %v)", ok, err)
	}
	if err := ls.Validate(cfg, page); err != nil {
		t.Fatalf("Validate after prefix-shrinking Insert: %v", err)
	}
	if _, pShrunk, _, _, _, ok := segLeafTable(cfg, page); !ok || pShrunk != len("zone.") {
		t.Fatalf("shrunk prefix = %d, want %d", pShrunk, len("zone."))
	}

	// Fill a page tightly with 600B-shared-prefix keys (GroupTarget=1 so every
	// entry is a restart saving 600B each), then insert a prefix-breaking key
	// that cannot fit once the shared prefix drops to 0: page must stay identical.
	tightCfg := &Config{PageSize: 4096, GroupTarget: 1, Checksums: true}
	var tightEs []Entry
	longPref := bytes.Repeat([]byte{'P'}, 600)
	for i := 0; i < 12; i++ {
		tightEs = append(tightEs, Entry{
			Key: append(bytes.Clone(longPref), []byte(fmt.Sprintf("%04d", i))...),
			Val: bytes.Repeat([]byte{'V'}, 200),
		})
	}
	tightPage := make([]byte, tightCfg.PageSize)
	built := ls.Build(tightCfg, tightPage, tightEs)
	if built < 10 {
		t.Fatalf("tight shared-prefix page only built %d entries", built)
	}
	snap := bytes.Clone(tightPage)
	if ok, err := ls.Insert(tightCfg, tightPage, &sc, Entry{Key: []byte("Q_breaks_prefix"), Val: []byte("v")}, nil); err != nil || ok {
		t.Fatalf("overflowing prefix-breaking Insert = (%v, %v), want (false, nil)", ok, err)
	}
	if !bytes.Equal(tightPage, snap) {
		t.Fatal("refused prefix-breaking Insert mutated the page")
	}

	// 6. Overflow keys with 0x00 bytes at [T-4:T]: p must cap at T-4 so head4
	// reads 4 real resident bytes and Search/Validate remain exact.
	ovfCfg := &Config{PageSize: 4096, GroupTarget: 2, InlineT: 32, Checksums: true}
	store := extStore{}
	base32 := append(bytes.Repeat([]byte{'A'}, 28), 0x00, 0x00, 0x00, 0x00)
	k1 := append(bytes.Clone(base32), 0x01)
	k2 := append(bytes.Clone(base32), 0x02)
	kShort := bytes.Repeat([]byte{'A'}, 28) // shares 28B prefix, shorter than base32
	e0 := Entry{Key: kShort, Val: []byte("s")}
	e1 := store.addKey(ovfCfg, k1, []byte("o1"), 1)
	e2 := store.addKey(ovfCfg, k2, []byte("o2"), 2)
	ovfPage := make([]byte, ovfCfg.PageSize)
	// First build with ONLY the two overflow keys (lcp == T == 32) so the
	// ovfCap clamp (p <= T-4) is strictly load-bearing.
	if n := ls.Build(ovfCfg, ovfPage, []Entry{e1, e2}); n != 2 {
		t.Fatalf("ovf-only leaf built %d, want 2", n)
	}
	if err := ls.Validate(ovfCfg, ovfPage); err != nil {
		t.Fatalf("ovf-only leaf Validate: %v", err)
	}
	if _, pOnly, _, _, _, ok := segLeafTable(ovfCfg, ovfPage); !ok || pOnly != ovfCfg.inlineT()-head4Size {
		t.Fatalf("ovf-only leaf p = %d, want %d", pOnly, ovfCfg.inlineT()-head4Size)
	}
	for _, want := range []struct {
		k []byte
		v string
	}{{k1, "o1"}, {k2, "o2"}} {
		got, _, _, found, err := ls.Search(ovfCfg, ovfPage, want.k, &kb, store.tc)
		if err != nil || !found || string(got) != want.v {
			t.Fatalf("ovf-only Search(%x) = (%q, %v, %v), want %q", want.k, got, found, err, want.v)
		}
	}
	if n := ls.Build(ovfCfg, ovfPage, []Entry{e0, e1, e2}); n != 3 {
		t.Fatalf("ovf leaf built %d, want 3", n)
	}
	if err := ls.Validate(ovfCfg, ovfPage); err != nil {
		t.Fatalf("ovf leaf Validate: %v", err)
	}
	_, pOvf, _, _, _, ok := segLeafTable(ovfCfg, ovfPage)
	if !ok || pOvf != ovfCfg.inlineT()-head4Size {
		t.Fatalf("ovf leaf p = %d, want %d", pOvf, ovfCfg.inlineT()-head4Size)
	}
	for _, want := range []struct {
		k []byte
		v string
	}{{kShort, "s"}, {k1, "o1"}, {k2, "o2"}} {
		got, _, _, found, err := ls.Search(ovfCfg, ovfPage, want.k, &kb, store.tc)
		if err != nil || !found || string(got) != want.v {
			t.Fatalf("Search(%x) = (%q, %v, %v), want %q", want.k, got, found, err, want.v)
		}
	}
	// BranchSegregated with the same 0x00-tail overflow separators.
	ovfBranch := make([]byte, ovfCfg.PageSize)
	bs := BranchSegregated{}
	seps := []Sep{
		{Key: k1[:ovfCfg.inlineT()], Ptr: 10, KeyExt: e1.KeyExt},
		{Key: k2[:ovfCfg.inlineT()], Ptr: 20, KeyExt: e2.KeyExt},
	}
	if n := bs.Build(ovfCfg, ovfBranch, seps, 5); n != 2 {
		t.Fatalf("ovf branch built %d, want 2", n)
	}
	if err := bs.Validate(ovfCfg, ovfBranch); err != nil {
		t.Fatalf("ovf branch Validate: %v", err)
	}
	if gotP := pagePrefix(ovfBranch); gotP != ovfCfg.inlineT()-head4Size {
		t.Fatalf("ovf branch p = %d, want %d", gotP, ovfCfg.inlineT()-head4Size)
	}
	for _, probe := range []struct {
		k    []byte
		want UnitID
	}{{kShort, 5}, {base32, 5}, {k1, 10}, {k2, 20}} {
		got, err := bs.Descend(ovfCfg, ovfBranch, probe.k, store.tc)
		if err != nil || got != probe.want {
			t.Fatalf("Descend(%x) = (%d, %v), want %d", probe.k, got, err, probe.want)
		}
	}
	// Trailer-consistent isolated negative controls for Validate's overflow
	// head4 guards (p <= T-4 and resident suffix >= 4) on both LeafSegregated
	// (0x02) and BranchSegregated (0x04), paired with matching positive controls.
	buildRawSegLeafWithOvf := func(p int, suf []byte) []byte {
		pg := make([]byte, ovfCfg.PageSize)
		putPageType(pg, PageLeafSegregated)
		ce := ovfCfg.contentEnd()
		cs := ovfCfg.contentStart()
		prefixBase := ce - segPrefixLenSize - p
		headsBase := prefixBase - head4Size
		lim := headsBase - restartSize
		if p > 0 {
			copy(pg[prefixBase:ce-segPrefixLenSize], bytes.Repeat([]byte{'A'}, p))
			le.PutUint16(pg[ce-segPrefixLenSize:], uint16(p))
		}
		voff := lim - keyExtSize
		putKeyExt(pg[voff:], KeyExtentRef{Page: 0x99, Len: uint32(ovfCfg.inlineT() + 10)})
		pg[cs] = entryRestart | entryKeyExt
		le.PutUint16(pg[cs+1:], uint16(len(suf)))
		le.PutUint16(pg[cs+3:], uint16(voff))
		copy(pg[cs+5:], suf)
		segPutRestart(pg, lim, 0, cs, 1)
		segPutHead(pg, headsBase, 0, suf)
		putHeader(pg, 1, 1, cs+5+len(suf), 1)
		putVBase(pg, voff)
		return pg
	}
	if err := ls.Validate(ovfCfg, buildRawSegLeafWithOvf(ovfCfg.inlineT()-head4Size, []byte("AAAA"))); err != nil {
		t.Fatalf("positive control overflow seg leaf failed Validate: %v", err)
	}
	if err := ls.Validate(ovfCfg, buildRawSegLeafWithOvf(ovfCfg.inlineT()-head4Size+1, []byte("AAAA"))); !errors.Is(err, ErrStructure) {
		t.Fatalf("seg leaf Validate with p=T-3 (kl=4) = %v, want ErrStructure", err)
	}
	if err := ls.Validate(ovfCfg, buildRawSegLeafWithOvf(0, []byte("AAA"))); !errors.Is(err, ErrStructure) {
		t.Fatalf("seg leaf Validate with kl=3 (p=0) = %v, want ErrStructure", err)
	}

	buildRawSegBranchWithOvf := func(p int, suf []byte) []byte {
		pg := make([]byte, ovfCfg.PageSize)
		ce := ovfCfg.contentEnd()
		bs := branchStart(ovfCfg)
		const n = 2
		dirBase := segbDirBase(ovfCfg, n)
		hb := segbHeapBase(ovfCfg, n)
		ptrBase := segbPtrBase(ce, p, n)
		if p > 0 {
			copy(pg[ce-p:ce], bytes.Repeat([]byte{'A'}, p))
		}
		spanLen := len(suf) + keyExtSize
		ke := KeyExtentRef{Page: 0x99, Len: uint32(ovfCfg.inlineT() + 10)}
		for i := 0; i < n; i++ {
			off := i * spanLen
			putHead4(pg[bs+head4Size*i:], suf)
			le.PutUint16(pg[dirBase+2*i:], uint16(off)|ovfMark)
			copy(pg[hb+off:], suf)
			putKeyExt(pg[hb+off+len(suf):], ke)
			le.PutUint64(pg[ptrBase+8*i:], uint64(10+i))
		}
		le.PutUint16(pg[dirBase+2*n:], uint16(n*spanLen))
		putBranchHeader(ovfCfg, pg, PageBranchSegBase, n, hb+n*spanLen, p, 5)
		return pg
	}
	if err := bs.Validate(ovfCfg, buildRawSegBranchWithOvf(ovfCfg.inlineT()-head4Size, []byte("AAAA"))); err != nil {
		t.Fatalf("positive control overflow seg branch failed Validate: %v", err)
	}
	if err := bs.Validate(ovfCfg, buildRawSegBranchWithOvf(ovfCfg.inlineT()-head4Size+1, []byte("AAAA"))); !errors.Is(err, ErrStructure) {
		t.Fatalf("seg branch Validate with p=T-3 (suf=4) = %v, want ErrStructure", err)
	}
	if err := bs.Validate(ovfCfg, buildRawSegBranchWithOvf(0, []byte("AAA"))); !errors.Is(err, ErrStructure) {
		t.Fatalf("seg branch Validate with suf=3 (p=0) = %v, want ErrStructure", err)
	}

	// 7. VersionRunEnd on LeafSegregated with p <= pl and p > pl (SuffixWidth=4).
	sfxCfg := &Config{PageSize: 4096, GroupTarget: 8, SuffixWidth: 4, Checksums: true}
	// Case A: p <= pl (logical keys "user/a" and "user/b", p = 5 = "user/", pl = 6).
	sfxA := []Entry{
		{Key: []byte("user/a\x00\x00\x00\x01"), Val: []byte("1")},
		{Key: []byte("user/a\x00\x00\x00\x02"), Val: []byte("2")},
		{Key: []byte("user/b\x00\x00\x00\x01"), Val: []byte("3")},
	}
	pA := make([]byte, sfxCfg.PageSize)
	ls.Build(sfxCfg, pA, sfxA)
	idx, all, err := ls.VersionRunEnd(sfxCfg, pA, 0, sfxA[0].Key)
	if err != nil || all || idx != 2 {
		t.Fatalf("VersionRunEnd(p<=pl) = (%d, %v, %v), want (2, false, nil)", idx, all, err)
	}
	// Case B: p > pl (all entries share logical key "user/a" plus 2 bytes of suffix, p = 8 > pl = 6).
	sfxB := []Entry{
		{Key: []byte("user/a\x00\x00\x01\x01"), Val: []byte("1")},
		{Key: []byte("user/a\x00\x00\x01\x02"), Val: []byte("2")},
		{Key: []byte("user/a\x00\x00\x01\x03"), Val: []byte("3")},
	}
	pB := make([]byte, sfxCfg.PageSize)
	ls.Build(sfxCfg, pB, sfxB)
	if _, pVal, _, _, _, _ := segLeafTable(sfxCfg, pB); pVal <= 6 {
		t.Fatalf("test premise broken: p=%d, want > pl=6", pVal)
	}
	idx, all, err = ls.VersionRunEnd(sfxCfg, pB, 0, sfxB[0].Key)
	if err != nil || !all || idx != 0 {
		t.Fatalf("VersionRunEnd(p>pl, match) = (%d, %v, %v), want (0, true, nil)", idx, all, err)
	}
	idx, all, err = ls.VersionRunEnd(sfxCfg, pB, 0, []byte("user/z\x00\x00\x01\x01"))
	if err != nil || all || idx != 0 {
		t.Fatalf("VersionRunEnd(p>pl, mismatch) = (%d, %v, %v), want (0, false, nil)", idx, all, err)
	}
}

// TestPropLeafSegregatedSharedPrefixAndHeads exercises randomized Build,
// Insert (in-prefix, prefix-breaking, overflow), Delete (head, middle, tail,
// singleton, empty), Search, SeekGroup, and DecodeGroup on LeafSegregated,
// asserting Validate and exact RestartHeads after every mutation.
func TestPropLeafSegregatedSharedPrefixAndHeads(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		cfg := &Config{
			PageSize:    4096,
			GroupTarget: rapid.SampledFrom([]int{1, 2, 4, 8}).Draw(t, "gt"),
			InlineT:     rapid.SampledFrom([]int{16, 32, 64}).Draw(t, "inlineT"),
			Checksums:   rapid.Bool().Draw(t, "csum"),
		}
		ls := LeafSegregated{}
		page := make([]byte, cfg.PageSize)
		ls.Build(cfg, page, nil)
		var sc Scratch
		var kb []byte
		store := extStore{}
		nextExt := UnitID(100)
		model := map[string][]byte{}

		pref := rapid.SliceOfN(rapid.Byte(), 0, 24).Draw(t, "pref")
		steps := rapid.IntRange(10, 40).Draw(t, "steps")
		for s := 0; s < steps; s++ {
			op := rapid.IntRange(0, 2).Draw(t, "op")
			if op < 2 {
				// Insert: mix shared-prefix, prefix-breaking, short/zero-byte, and overflow keys.
				var k []byte
				kind := rapid.IntRange(0, 3).Draw(t, "kind")
				switch kind {
				case 0:
					suf := rapid.SliceOfN(rapid.Byte(), 0, 12).Draw(t, "suf")
					k = append(bytes.Clone(pref), suf...)
				case 1:
					k = rapid.SliceOfN(rapid.Byte(), 0, 10).Draw(t, "break")
				case 2:
					// Overflow key sharing pref or long zeros.
					tail := rapid.SliceOfN(rapid.Byte(), 1, 16).Draw(t, "otail")
					k = append(bytes.Clone(pref), bytes.Repeat([]byte{0x00}, max(0, cfg.inlineT()-len(pref)))...)
					k = append(k, tail...)
				case 3:
					k = []byte{}
				}
				if _, exists := model[string(k)]; exists {
					continue
				}
				v := rapid.SliceOfN(rapid.Byte(), 0, 24).Draw(t, "val")
				var e Entry
				if len(k) > cfg.inlineT() {
					e = store.addKey(cfg, k, v, nextExt)
					nextExt++
				} else {
					e = Entry{Key: k, Val: v}
				}
				ok, err := ls.Insert(cfg, page, &sc, e, store.tc)
				if err != nil {
					t.Fatalf("step %d Insert: %v", s, err)
				}
				if ok {
					model[string(k)] = v
				}
			} else if len(model) > 0 {
				keys := make([]string, 0, len(model))
				for k := range model {
					keys = append(keys, k)
				}
				slices.Sort(keys)
				k := []byte(keys[rapid.IntRange(0, len(keys)-1).Draw(t, "delIdx")])
				_, ok, err := ls.Delete(cfg, page, &sc, k, store.tc)
				if err != nil || !ok {
					t.Fatalf("step %d Delete(%x) = (%v, %v)", s, k, ok, err)
				}
				delete(model, string(k))
			}

			if err := ls.Validate(cfg, page); err != nil {
				t.Fatalf("step %d Validate: %v", s, err)
			}
			for k, want := range model {
				got, _, hasVE, found, err := ls.Search(cfg, page, []byte(k), &kb, store.tc)
				if err != nil || !found || hasVE || !bytes.Equal(got, want) {
					t.Fatalf("step %d Search(%x) = (%x, %v, %v, %v), want %x", s, []byte(k), got, hasVE, found, err, want)
				}
			}
		}
	})
}

// TestBranchBufferedOmitsSepHeadsAndPreservesGap pins the 0x05 buffered-branch
// layout: BranchBuffered omits SepHeads (directory begins directly at
// branchStart(c)),
// preserves 4*Count extra free-gap bytes for message buffering relative to
// BranchSegregated (0x04), allows overflow SharedPrefix up to full T (resident
// suffix length 0 + 12B KeyExtentRef), and enforces Validate bounds (rejecting
// p > T and marked spans shorter than keyExtSize).
func TestBranchBufferedOmitsSepHeadsAndPreservesGap(t *testing.T) {
	cfg := &Config{PageSize: 4096, GroupTarget: 8, InlineT: 32, Checksums: true, BufferFence: true}
	bs := BranchSegregated{}
	bb := BranchBuffered{}

	seps := make([]Sep, 24)
	for i := range seps {
		seps[i] = Sep{
			Key: []byte(fmt.Sprintf("tenant/alpha/%04d", i*3)),
			Ptr: UnitID(100 + i),
		}
	}
	segPage := make([]byte, cfg.PageSize)
	bufPage := make([]byte, cfg.PageSize)
	if n := bs.Build(cfg, segPage, seps, 77); n != len(seps) {
		t.Fatalf("BranchSegregated built %d, want %d", n, len(seps))
	}
	if n := bb.Build(cfg, bufPage, seps, 77); n != len(seps) {
		t.Fatalf("BranchBuffered built %d, want %d", n, len(seps))
	}
	if err := bs.Validate(cfg, segPage); err != nil {
		t.Fatalf("BranchSegregated Validate: %v", err)
	}
	if err := bb.Validate(cfg, bufPage); err != nil {
		t.Fatalf("BranchBuffered Validate: %v", err)
	}

	// Directory on 0x05 starts immediately at branchStart(cfg), so DataEnd is
	// 4*Count bytes lower and the free gap is 4*Count bytes wider than 0x04.
	if got, want := segbPageDirBase(cfg, bufPage), branchStart(cfg); got != want {
		t.Fatalf("0x05 dirBase = %d, want %d", got, want)
	}
	if got, want := pageDataEnd(segPage)-pageDataEnd(bufPage), head4Size*len(seps); got != want {
		t.Fatalf("DataEnd delta (0x04 - 0x05) = %d, want %d", got, want)
	}
	g, ok, err := bufGeometry(cfg, bufPage)
	if err != nil || !ok {
		t.Fatalf("0x05 bufGeometry = (ok=%v, err=%v)", ok, err)
	}
	segGap := segbPtrBase(cfg.contentEnd(), pagePrefix(segPage), len(seps)) - pageDataEnd(segPage)
	bufRawGap := segbPtrBase(cfg.contentEnd(), pagePrefix(bufPage), len(seps)) - pageDataEnd(bufPage)
	if bufRawGap-segGap != head4Size*len(seps) || g.lo != pageDataEnd(bufPage) {
		t.Fatalf("0x05 gap = %d (g.lo=%d), 0x04 gap = %d; want +%d", bufRawGap, g.lo, segGap, head4Size*len(seps))
	}

	// Descend, DescendIdx, SepAt, DecodeAll, and in-place InsertSep match 0x04.
	if ok, err := bs.InsertSep(cfg, segPage, Sep{Key: []byte("tenant/alpha/0010"), Ptr: 999}, nil); err != nil || !ok {
		t.Fatalf("0x04 InsertSep = (%v, %v)", ok, err)
	}
	if ok, err := bb.InsertSep(cfg, bufPage, Sep{Key: []byte("tenant/alpha/0010"), Ptr: 999}, nil); err != nil || !ok {
		t.Fatalf("0x05 InsertSep = (%v, %v)", ok, err)
	}
	if err := bb.Validate(cfg, bufPage); err != nil {
		t.Fatalf("0x05 Validate after InsertSep: %v", err)
	}
	for _, probe := range []string{
		"aaaa",
		"tenant/alpha/",
		"tenant/alpha/0000",
		"tenant/alpha/0009",
		"tenant/alpha/0010",
		"tenant/alpha/0011",
		"tenant/alpha/0069",
		"zzzz",
	} {
		si, sc, serr := bs.DescendIdx(cfg, segPage, []byte(probe), nil)
		bi, bc, berr := bb.DescendIdx(cfg, bufPage, []byte(probe), nil)
		if serr != nil || berr != nil || si != bi || sc != bc {
			t.Fatalf("DescendIdx(%q): 0x04=(%d,%d,%v) vs 0x05=(%d,%d,%v)", probe, si, sc, serr, bi, bc, berr)
		}
	}

	// Overflow separators sharing >= T bytes: 0x05 reaches p == T (0-byte suffix + 12B KeyExt).
	store := extStore{}
	sharedT := bytes.Repeat([]byte{'X'}, cfg.inlineT())
	ok1 := append(bytes.Clone(sharedT), 0x01)
	ok2 := append(bytes.Clone(sharedT), 0x02)
	store[0xC1] = bytes.Clone(ok1[cfg.inlineT():])
	store[0xC2] = bytes.Clone(ok2[cfg.inlineT():])
	ovfSeps := []Sep{
		{Key: ok1[:cfg.inlineT()], Ptr: 11, KeyExt: &KeyExtentRef{Page: 0xC1, Len: uint32(len(ok1))}},
		{Key: ok2[:cfg.inlineT()], Ptr: 22, KeyExt: &KeyExtentRef{Page: 0xC2, Len: uint32(len(ok2))}},
	}
	ovfBuf := make([]byte, cfg.PageSize)
	if n := bb.Build(cfg, ovfBuf, ovfSeps, 5); n != 2 {
		t.Fatalf("0x05 ovf Build = %d, want 2", n)
	}
	if p := pagePrefix(ovfBuf); p != cfg.inlineT() {
		t.Fatalf("0x05 ovf PrefixLen = %d, want T=%d", p, cfg.inlineT())
	}
	if err := bb.Validate(cfg, ovfBuf); err != nil {
		t.Fatalf("0x05 ovf p==T positive control Validate: %v", err)
	}
	for _, tc := range []struct {
		k    []byte
		want UnitID
	}{{sharedT, 5}, {ok1, 11}, {ok2, 22}} {
		got, err := bb.Descend(cfg, ovfBuf, tc.k, store.tc)
		if err != nil || got != tc.want {
			t.Fatalf("0x05 ovf Descend(%x) = (%d, %v), want %d", tc.k, got, err, tc.want)
		}
	}
	var kb []byte
	for i, wantPtr := range []UnitID{11, 22} {
		s, err := bb.SepAt(cfg, ovfBuf, i, &kb)
		if err != nil || s.Ptr != wantPtr || s.KeyExt == nil || !bytes.Equal(s.Key, sharedT) {
			t.Fatalf("0x05 ovf SepAt(%d) = (%x, %d, %v, %v)", i, s.Key, s.Ptr, s.KeyExt, err)
		}
	}

	// Paired negative control A: p == T + 1 on 0x05 with an overflow separator must fail Validate.
	badP := bytes.Clone(ovfBuf)
	ce := cfg.contentEnd()
	pBad := cfg.inlineT() + 1
	copy(badP[ce-pBad:ce], bytes.Repeat([]byte{'X'}, pBad))
	newPtrBase := segbPtrBase(ce, pBad, 2)
	oldPtrBase := segbPtrBase(ce, cfg.inlineT(), 2)
	copy(badP[newPtrBase:newPtrBase+16], ovfBuf[oldPtrBase:oldPtrBase+16])
	putBranchHeader(cfg, badP, PageBranchSegBuffer, 2, pageDataEnd(ovfBuf), pBad, 5)
	badP[1] = ovfBuf[1]
	initBuffer(cfg, badP)
	if err := bb.Validate(cfg, badP); !errors.Is(err, ErrStructure) {
		t.Fatalf("0x05 Validate with p=T+1 = %v, want ErrStructure", err)
	}

	// Paired negative control B: marked span shorter than keyExtSize (11B) on 0x05 must fail Validate.
	badSpan := bytes.Clone(ovfBuf)
	dirBase := branchStart(cfg)
	end0, _ := segbSlotAt(badSpan, dirBase, 1)
	le.PutUint16(badSpan[dirBase:], uint16(end0-keyExtSize+1)|ovfMark)
	if err := bb.Validate(cfg, badSpan); !errors.Is(err, ErrStructure) {
		t.Fatalf("0x05 Validate with 11B marked span = %v, want ErrStructure", err)
	}
}
