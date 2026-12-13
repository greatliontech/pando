package node

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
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

// TestPatchVOffsParallelGroupsMatrix verifies 4-group-parallel patchVOffs
// against a sequential entry-by-entry reference across group counts 0..13,
// uniform and non-uniform group sizes (exercising common==1 and cntK>common on
// every lane 0..3), and every belowIdx / (deltaBelow, deltaRest) combination.
func TestPatchVOffsParallelGroupsMatrix(t *testing.T) {
	refPatch := func(p []byte, lim, belowIdx, deltaBelow, deltaRest int) {
		if belowIdx <= 0 {
			deltaBelow = deltaRest
		}
		if deltaBelow == 0 && deltaRest == 0 {
			return
		}
		nR := pageRestarts(p)
		gi := 0
		for j := 0; j < nR; j++ {
			base := lim + restartSize*j
			off := int(le.Uint16(p[base:]))
			cnt := int(p[base+2])
			for i := 0; i < cnt; i++ {
				d := deltaRest
				if gi < belowIdx {
					d = deltaBelow
				}
				if i == 0 {
					kl := int(le.Uint16(p[off+1:]))
					le.PutUint16(p[off+3:], uint16(int(le.Uint16(p[off+3:]))+d))
					off += 5 + kl
				} else {
					u := int(le.Uint16(p[off+3:]))
					le.PutUint16(p[off+5:], uint16(int(le.Uint16(p[off+5:]))+d))
					off += 7 + u
				}
				gi++
			}
		}
	}

	cfg := &Config{PageSize: 16384, GroupTarget: 8, Checksums: true}
	shapes := [][]uint8{
		{},
		{1},
		{4, 4, 4},
		{8, 8, 8, 8},
		{1, 2, 9, 4, 7},
		{6, 1, 8, 3, 2, 11, 1, 5, 4},
		{3, 7, 2, 9, 1, 6, 4, 8, 5, 2, 10, 1, 3},
	}
	deltas := [][2]int{
		{0, 0},
		{-12, 0},
		{24, 0},
		{0, 8},
		{20, 8},
		{16, 16},
	}
	for si, groups := range shapes {
		total := 0
		for _, g := range groups {
			total += int(g)
		}
		es := make([]Entry, total)
		for i := range es {
			es[i] = Entry{
				Key: []byte(fmt.Sprintf("pv/grp/%05d/s%d", i, i%7)),
				Val: bytes.Repeat([]byte{'v'}, i%11),
			}
		}
		basePage := make([]byte, cfg.PageSize)
		if got := BuildLeafGroups(cfg, PageLeafSegregated, basePage, es, groups); got != total {
			t.Fatalf("shape %d built %d, want %d", si, got, total)
		}
		_, _, lim, _, _, ok := segLeafTable(cfg, basePage)
		if !ok {
			t.Fatalf("shape %d segLeafTable failed", si)
		}
		for below := -1; below <= total+1; below++ {
			for _, dv := range deltas {
				gotPage := bytes.Clone(basePage)
				wantPage := bytes.Clone(basePage)
				patchVOffs(gotPage, lim, below, dv[0], dv[1])
				refPatch(wantPage, lim, below, dv[0], dv[1])
				if !bytes.Equal(gotPage, wantPage) {
					t.Fatalf("shape %d below=%d deltas=%v mismatch", si, below, dv)
				}
			}
		}
	}
}

// TestLeafAndBranchBuildDirtyBufferEquivalence verifies that LeafSegregated,
// BranchSegregated, and BranchBuffered gap-only clearing produces byte-identical
// frames whether the destination slice starts zeroed or filled with 0xA5
// canary bytes (across 4 KiB >256-entry lcpSmall-overflow and 64 KiB >256-entry
// buildLarge pages, empty/singleton/full counts, SuffixWidth, Checksums,
// Encrypted, and KeyExt/ValExt overflow entries).
func TestLeafAndBranchBuildDirtyBufferEquivalence(t *testing.T) {
	for _, pageSize := range []int{4096, 65536} {
		for _, sfxW := range []int{0, 8} {
			for _, mode := range []int{0, 1, 2} { // plain, checksums, encrypted
				cfg := &Config{
					PageSize:    pageSize,
					GroupTarget: 8,
					InlineT:     32,
					SuffixWidth: sfxW,
					Checksums:   mode == 1,
					Encrypted:   mode == 2,
					BufferFence: true,
				}
				var esShared, esNoPref, esCompact []Entry
				var sepsShared, sepsNoPref []Sep
				nItems := 60
				if pageSize == 65536 {
					nItems = 600 // exercises buildLarge (> 256 entries)
				}
				for i := 0; i < nItems; i++ {
					ks := []byte(fmt.Sprintf("shared/p/%06d/sfx12345", i))
					kn := []byte(fmt.Sprintf("%02x/nop/%06d/sfx12345", i%97, i))
					v := []byte(fmt.Sprintf("val-%d", i))
					esShared = append(esShared, Entry{Key: ks, Val: v})
					esNoPref = append(esNoPref, Entry{Key: kn, Val: v})
					sepsShared = append(sepsShared, Sep{Key: ks, Ptr: UnitID(10 + i)})
					sepsNoPref = append(sepsNoPref, Sep{Key: kn, Ptr: UnitID(10 + i)})
				}
				slices.SortFunc(esNoPref, func(a, b Entry) int { return bytes.Compare(a.Key, b.Key) })
				slices.SortFunc(sepsNoPref, func(a, b Sep) int { return bytes.Compare(a.Key, b.Key) })

				// Compact >256-entry slice on 4 KiB pages crosses len(lcpSmall)==256
				// so buildWithLCPs exercises its i >= len(deltaLCPs) fallback.
				for i := 0; i < 420; i++ {
					esCompact = append(esCompact, Entry{
						Key: []byte(fmt.Sprintf("cp/%04d", i)),
					})
				}

				// Strictly sorted mixed KeyExt + ValExt + KeyExt&ValExt + inline
				// entries sharing 30..34 bytes (> InlineT-4 = 28) so ovfCap clamping
				// is active on 0x02 leaves (p == 28), 0x04 branches (p == 28), and
				// 0x05 branches (p == 32).
				ovfPref := bytes.Repeat([]byte{'O'}, cfg.InlineT)
				kOvf1 := append(bytes.Clone(ovfPref), "a1"...)
				kOvf2 := append(bytes.Clone(ovfPref), "a2"...)
				ke1 := KeyExtentRef{Page: 0x501, Len: uint32(len(kOvf1))}
				ke2 := KeyExtentRef{Page: 0x502, Len: uint32(len(kOvf2))}
				ve1 := ExtentRef{Page: 0x601, Len: 8192}
				ve2 := ExtentRef{Page: 0x602, Len: 12288}
				esOvf := []Entry{
					{Key: kOvf1, Val: []byte("ke-only"), KeyExt: &ke1},
					{Key: kOvf2, KeyExt: &ke2, ValExt: &ve2},
					{Key: append(bytes.Clone(ovfPref[:30]), "p0"...), Val: []byte("inl")},
					{Key: append(bytes.Clone(ovfPref[:30]), "p1"...), ValExt: &ve1},
				}
				sepsOvf := []Sep{
					{Key: kOvf1, Ptr: 71, KeyExt: &ke1},
					{Key: kOvf2, Ptr: 72, KeyExt: &ke2},
				}

				ls := LeafSegregated{}
				for ci, es := range [][]Entry{nil, esShared[:1], esShared, esNoPref, esCompact, esOvf} {
					clean := make([]byte, cfg.PageSize)
					dirty := bytes.Repeat([]byte{0xA5}, cfg.PageSize)
					n1 := ls.Build(cfg, clean, es)
					n2 := ls.Build(cfg, dirty, es)
					if n1 != n2 || !bytes.Equal(clean, dirty) {
						t.Fatalf("LeafSegregated ps=%d sfx=%d mode=%d case=%d dirty buffer mismatch (n=%d/%d)",
							pageSize, sfxW, mode, ci, n1, n2)
					}
					if ci == 4 && n1 <= 256 {
						t.Fatalf("esCompact fit only %d entries on %dB page, want > 256 to exercise deltaLCPs fallback", n1, pageSize)
					}
					if ci == 5 {
						_, pOvf, _, _, _, ok := segLeafTable(cfg, dirty)
						if !ok || pOvf != cfg.InlineT-head4Size {
							t.Fatalf("LeafSegregated esOvf PrefixLen = %d (ok=%v), want %d", pOvf, ok, cfg.InlineT-head4Size)
						}
					}
					if err := ls.Validate(cfg, dirty); err != nil {
						t.Fatalf("LeafSegregated case=%d Validate: %v", ci, err)
					}
					// Fit with and without precomputed AdjacentLCPs must agree with Build.
					lcps := AdjacentLCPs(nil, es)
					if fitNil, fitLCP := ls.Fit(cfg, es, nil), ls.Fit(cfg, es, lcps); fitNil != n1 || fitLCP != n1 {
						t.Fatalf("LeafSegregated.Fit case=%d mismatch: build=%d fitNil=%d fitLCP=%d", ci, n1, fitNil, fitLCP)
					}
					var kb []byte
					decCnt := 0
					if err := ls.DecodeAll(cfg, dirty, &kb, func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef) {
						want := es[decCnt]
						wantKey := want.Key
						if want.KeyExt != nil {
							wantKey = wantKey[:min(len(wantKey), cfg.InlineT)]
						}
						if !bytes.Equal(k, wantKey) || (ke != nil) != (want.KeyExt != nil) || (ve != nil) != (want.ValExt != nil) {
							t.Fatalf("case=%d entry %d decode mismatch: got %q want %q", ci, decCnt, k, wantKey)
						}
						if ke != nil && *ke != *want.KeyExt {
							t.Fatalf("case=%d entry %d KeyExt=%+v, want %+v", ci, decCnt, *ke, *want.KeyExt)
						}
						if ve != nil && *ve != *want.ValExt {
							t.Fatalf("case=%d entry %d ValExt=%+v, want %+v", ci, decCnt, *ve, *want.ValExt)
						}
						if want.ValExt == nil && !bytes.Equal(v, want.Val) {
							t.Fatalf("case=%d entry %d val mismatch", ci, decCnt)
						}
						decCnt++
					}); err != nil || decCnt != n1 {
						t.Fatalf("case=%d DecodeAll=(%d, %v), want %d", ci, decCnt, err, n1)
					}
				}
				for _, br := range []branch{BranchSegregated{}, BranchBuffered{}} {
					for ci, ps := range [][]Sep{nil, sepsShared[:1], sepsShared, sepsNoPref, sepsOvf} {
						clean := make([]byte, cfg.PageSize)
						dirty := bytes.Repeat([]byte{0xA5}, cfg.PageSize)
						n1 := br.Build(cfg, clean, ps, 42)
						n2 := br.Build(cfg, dirty, ps, 42)
						if n1 != n2 || !bytes.Equal(clean, dirty) {
							t.Fatalf("%T ps=%d sfx=%d mode=%d case=%d dirty buffer mismatch (n=%d/%d)",
								br, pageSize, sfxW, mode, ci, n1, n2)
						}
						if err := br.(interface{ Validate(*Config, []byte) error }).Validate(cfg, dirty); err != nil {
							t.Fatalf("%T case=%d Validate: %v", br, ci, err)
						}
						if ci == 4 {
							wantP := cfg.InlineT - head4Size
							if br.Type() == PageBranchSegBuffer {
								wantP = cfg.InlineT
							}
							if gotP := pagePrefix(dirty); gotP != wantP {
								t.Fatalf("%T sepsOvf PrefixLen = %d, want %d", br, gotP, wantP)
							}
						}
						var kb []byte
						decCnt := 0
						if err := br.DecodeAll(cfg, dirty, &kb, func(s Sep) {
							want := ps[decCnt]
							wantKey := want.Key
							if want.KeyExt != nil {
								wantKey = wantKey[:min(len(wantKey), cfg.InlineT)]
							}
							if !bytes.Equal(s.Key, wantKey) || s.Ptr != want.Ptr || (s.KeyExt != nil) != (want.KeyExt != nil) {
								t.Fatalf("%T case=%d sep %d decode mismatch", br, ci, decCnt)
							}
							if s.KeyExt != nil && *s.KeyExt != *want.KeyExt {
								t.Fatalf("%T case=%d sep %d KeyExt=%+v, want %+v", br, ci, decCnt, *s.KeyExt, *want.KeyExt)
							}
							decCnt++
						}); err != nil || decCnt != n1 {
							t.Fatalf("%T case=%d DecodeAll=(%d, %v), want %d", br, ci, decCnt, err, n1)
						}
					}
				}
			}
		}
	}
}

// TestSegDecodeGroupInlineCopyAndRotBoundaries covers segDecodeGroup's <=32B
// word-copy fast path and >32B / cap-exceeding / short-tail append fallbacks
// across restart (GroupTarget=1) and delta (GroupTarget=8) lengths 0..160
// (including kl==0, brim-full empty-value pages where len(rem) < 32 and
// len(rem) < 39 right below lim, and ps+32 > cap(buf)), exact DecodeGroup
// entry verification, and isolated negative controls on malformed VOff bounds.
func verifyPageDecode(t *testing.T, cfg *Config, page []byte, want []Entry) {
	t.Helper()
	ls := LeafSegregated{}
	kb := make([]byte, 0, 1)
	var gotAll []Entry
	if err := ls.DecodeAll(cfg, page, &kb, func(k, v []byte, _ *KeyExtentRef, _ *ExtentRef) {
		gotAll = append(gotAll, Entry{Key: bytes.Clone(k), Val: bytes.Clone(v)})
	}); err != nil {
		t.Fatalf("DecodeAll: %v", err)
	}
	if len(gotAll) != len(want) {
		t.Fatalf("DecodeAll count = %d, want %d", len(gotAll), len(want))
	}
	var gotGroups []Entry
	for g := 0; g < Groups(page); g++ {
		kbGroup := make([]byte, 0, 1)
		if err := ls.DecodeGroup(cfg, page, g, &kbGroup, func(k, v []byte, _ *KeyExtentRef, _ *ExtentRef) {
			gotGroups = append(gotGroups, Entry{Key: bytes.Clone(k), Val: bytes.Clone(v)})
		}); err != nil {
			t.Fatalf("DecodeGroup(%d): %v", g, err)
		}
	}
	if len(gotGroups) != len(want) {
		t.Fatalf("DecodeGroup total = %d, want %d", len(gotGroups), len(want))
	}
	for i := range want {
		if !bytes.Equal(gotAll[i].Key, want[i].Key) || !bytes.Equal(gotAll[i].Val, want[i].Val) {
			t.Fatalf("DecodeAll[%d] = (%q, %q), want (%q, %q)", i, gotAll[i].Key, gotAll[i].Val, want[i].Key, want[i].Val)
		}
		if !bytes.Equal(gotGroups[i].Key, want[i].Key) || !bytes.Equal(gotGroups[i].Val, want[i].Val) {
			t.Fatalf("DecodeGroup[%d] = (%q, %q), want (%q, %q)", i, gotGroups[i].Key, gotGroups[i].Val, want[i].Key, want[i].Val)
		}
	}
}

func TestSegDecodeGroupInlineCopyAndRotBoundaries(t *testing.T) {
	ls := LeafSegregated{}

	for _, gt := range []int{1, 8} {
		for _, withPrefix := range []bool{false, true} {
			cfg := &Config{PageSize: 4096, GroupTarget: gt, Checksums: true}
			var pref []byte
			if withPrefix {
				pref = []byte("common/page/prefix/")
			}
			var es []Entry
			// Entry 0 has kl == 0 ("" when !withPrefix, exact pref when withPrefix).
			es = append(es, Entry{Key: bytes.Clone(pref), Val: []byte("v0")})
			lengths := []int{1, 2, 7, 8, 9, 15, 16, 17, 24, 31, 32, 33, 48, 64, 150}
			for i, uLen := range lengths {
				k := append(bytes.Clone(pref), fmt.Sprintf("%02d/", i+1)...)
				if uLen > 3 {
					k = append(k, bytes.Repeat([]byte{byte('a' + (i % 26))}, uLen-3)...)
				}
				val := []byte(fmt.Sprintf("v-%02d", i+1))
				if i == 0 {
					// 15-byte value on entry 1 (first delta at gt=8) so setting
					// entryValExt isolates bound - vo == 15 < valExtSize (16).
					val = bytes.Repeat([]byte{'V'}, valExtSize-1)
				}
				es = append(es, Entry{Key: k, Val: val})
			}
			page := make([]byte, cfg.PageSize)
			if n := ls.Build(cfg, page, es); n != len(es) {
				t.Fatalf("gt=%d withPrefix=%v built %d, want %d", gt, withPrefix, n, len(es))
			}
			verifyPageDecode(t, cfg, page, es)

			// Direct segDecodeGroup call with cap(buf) == p+31 (< p+32) over a
			// kl <= 32, len(rem) >= 32 restart group to exercise p+32 > cap(buf).
			nRPage, pPage, limPage, _, prefBasePage, ok := segLeafTable(cfg, page)
			if !ok {
				t.Fatal("segLeafTable failed")
			}
			tightRestartBuf := append(make([]byte, 0, pPage+31), page[prefBasePage:prefBasePage+pPage]...)
			var gotDirect0 Entry
			var sawDirect0 bool
			if _, err := segDecodeGroup(cfg, page, cfg.contentStart(), 1%nRPage, nRPage, pPage, limPage, tightRestartBuf, func(k, v []byte, _ *KeyExtentRef, _ *ExtentRef) {
				if !sawDirect0 {
					gotDirect0 = Entry{Key: bytes.Clone(k), Val: bytes.Clone(v)}
					sawDirect0 = true
				}
			}); err != nil || !sawDirect0 {
				t.Fatalf("direct segDecodeGroup(cap=p+31) = (%v, %v)", sawDirect0, err)
			}
			wantIdx := 0
			if nRPage > 1 {
				wantIdx = gt
			}
			if !bytes.Equal(gotDirect0.Key, es[wantIdx].Key) || !bytes.Equal(gotDirect0.Val, es[wantIdx].Val) {
				t.Fatalf("direct segDecodeGroup(cap=p+31) got %q, want %q", gotDirect0.Key, es[wantIdx].Key)
			}

			if gt == 8 {
				// Dedicated intra-group cap(buf) == p+128 boundary fixture:
				// Group 0 restart has post-prefix kl == 100 (does not grow buf),
				// delta 1 has sh == 96, u == 4 (ps+32 == p+128 == cap(buf)),
				// delta 2 has sh == 97, u == 4 (ps+32 == p+129 > cap(buf) while
				// u <= 32 and len(rem) >= 39 via 48B values), and a diverging
				// entry keeps page-wide SharedPrefix == len(pref).
				base100 := append(bytes.Clone(pref), bytes.Repeat([]byte{'m'}, 96)...)
				capEs := []Entry{
					{Key: append(bytes.Clone(base100), "aaaa"...), Val: bytes.Repeat([]byte{'v'}, 48)},
					{Key: append(bytes.Clone(base100), "bbbb"...), Val: bytes.Repeat([]byte{'v'}, 48)},
					{Key: append(bytes.Clone(base100), "bcccc"...), Val: bytes.Repeat([]byte{'v'}, 48)},
					{Key: append(bytes.Clone(pref), "z-keep-prefix"...), Val: bytes.Repeat([]byte{'v'}, 48)},
				}
				capPage := make([]byte, cfg.PageSize)
				if n := ls.Build(cfg, capPage, capEs); n != len(capEs) {
					t.Fatalf("capEs built %d, want %d", n, len(capEs))
				}
				verifyPageDecode(t, cfg, capPage, capEs)
			}

			// Brim-full all-empty-value page: forces VBase == lim and packs
			// DataEnd within <25 bytes of lim so the final restart/delta entry
			// reaches len(rem) < 32 (gt=1) / len(rem) < 39 (gt=8).
			var packed []Entry
			for i := 0; i < 600; i++ {
				k := append(bytes.Clone(pref), fmt.Sprintf("pk/%04d/tail", i)...)
				packed = append(packed, Entry{Key: k})
			}
			fullPage := make([]byte, cfg.PageSize)
			nFit := ls.Build(cfg, fullPage, packed)
			if nFit < 50 || nFit >= len(packed) {
				t.Fatalf("gt=%d packed nFit=%d", gt, nFit)
			}
			if gt == 8 && nFit%gt == 1 {
				// Trim the lone 1-entry trailing restart so the final group ends
				// on a delta entry right below lim.
				nFit--
				if got := ls.Build(cfg, fullPage, packed[:nFit]); got != nFit {
					t.Fatalf("trimmed packed Build = %d, want %d", got, nFit)
				}
			}
			nRFull, _, limFull, _, _, ok := segLeafTable(cfg, fullPage)
			if !ok {
				t.Fatal("packed segLeafTable failed")
			}
			lastGroupOff := segRestartOff(fullPage, limFull, nRFull-1)
			lastGroupCnt := segRestartCnt(fullPage, limFull, nRFull-1)
			if gt == 1 {
				if remRestart := limFull - (lastGroupOff + 5); remRestart >= 32 {
					t.Fatalf("gt=1 expected final restart len(rem) < 32, got %d", remRestart)
				}
			} else {
				if lastGroupCnt <= 1 {
					t.Fatalf("gt=8 expected final group to carry >=2 entries, got %d", lastGroupCnt)
				}
				curOff := lastGroupOff + 5 + int(le.Uint16(fullPage[lastGroupOff+1:]))
				for i := 1; i < lastGroupCnt-1; i++ {
					curOff += 7 + int(le.Uint16(fullPage[curOff+3:]))
				}
				if remDelta := limFull - curOff; remDelta >= 39 {
					t.Fatalf("gt=8 expected final delta len(rem) < 39, got %d", remDelta)
				}
			}
			verifyPageDecode(t, cfg, fullPage, packed[:nFit])

			if gt == 8 {
				// Paired negative controls on VOff bounds in segDecodeGroup.
				_, _, lim, _, _, ok := segLeafTable(cfg, page)
				if !ok {
					t.Fatal("segLeafTable failed")
				}
				var kb []byte
				// 1. Next group's restart VOff > lim (groupEnd > len(content)).
				badGroupEnd := bytes.Clone(page)
				off1 := segRestartOff(badGroupEnd, lim, 1)
				le.PutUint16(badGroupEnd[off1+3:], uint16(lim+1))
				if err := ls.DecodeGroup(cfg, badGroupEnd, 0, &kb, func(_, _ []byte, _ *KeyExtentRef, _ *ExtentRef) {}); !errors.Is(err, ErrStructure) {
					t.Fatalf("DecodeGroup(groupEnd > lim) = %v, want ErrStructure", err)
				}
				// 2. Delta 2 VOff < Delta 1 VOff (bound < vo).
				badDeltaOrder := bytes.Clone(page)
				off0 := segRestartOff(badDeltaOrder, lim, 0)
				kl0 := int(le.Uint16(badDeltaOrder[off0+1:]))
				d1 := off0 + 5 + kl0
				u1 := int(le.Uint16(badDeltaOrder[d1+3:]))
				d2 := d1 + 7 + u1
				vo1 := le.Uint16(badDeltaOrder[d1+5:])
				le.PutUint16(badDeltaOrder[d2+5:], vo1-1)
				if err := ls.DecodeGroup(cfg, badDeltaOrder, 0, &kb, func(_, _ []byte, _ *KeyExtentRef, _ *ExtentRef) {}); !errors.Is(err, ErrStructure) {
					t.Fatalf("DecodeGroup(delta bound < vo) = %v, want ErrStructure", err)
				}
				// 3. Single-bit flip: Delta 1 carries a 15B value (bound - vo == 15),
				// so setting entryValExt isolates bound - vo < valExtSize (16).
				badValExt := bytes.Clone(page)
				badValExt[d1] |= entryValExt
				if err := ls.DecodeGroup(cfg, badValExt, 0, &kb, func(_, _ []byte, _ *KeyExtentRef, _ *ExtentRef) {}); !errors.Is(err, ErrStructure) {
					t.Fatalf("DecodeGroup(short delta valExt) = %v, want ErrStructure", err)
				}
			}
		}
	}
}

// TestValidateRelocateAndUnsortedInsertGuards pins:
//   - segbValidate & LeafSegregated.Validate short (<4B) and >=4B head4 checks
//     plus negative controls;
//   - segVisitExtRefs & ivlVisitExtRefs truncated final-delta rejection paired
//     with positive RemapExtents / ExtentRefs controls;
//   - LeafSegregated.Insert intra-group prefix-monotonicity fast path (ns > l0,
//     ns == l0, ns < l0, 31/32/33B word-copy boundaries) and structurally valid
//     unsorted pages (FuzzValidatedPagesAreWriterSafe) plus rotted RestartHead guard.
func TestValidateRelocateAndUnsortedInsertGuards(t *testing.T) {
	cfg := &Config{PageSize: 4096, GroupTarget: 8, Checksums: true}
	ls := LeafSegregated{}
	li := LeafInterleaved{}
	bs := BranchSegregated{}
	bb := BranchBuffered{}

	// 1. Short (<4B) and >=4B post-prefix separator suffixes in segbValidate (0x04 & 0x05).
	seps := []Sep{
		{Key: []byte("pfx/"), Ptr: 11},      // 0B suffix
		{Key: []byte("pfx/a"), Ptr: 12},     // 1B suffix
		{Key: []byte("pfx/ab"), Ptr: 13},    // 2B suffix
		{Key: []byte("pfx/abc"), Ptr: 14},   // 3B suffix
		{Key: []byte("pfx/abcd"), Ptr: 15},  // 4B suffix
		{Key: []byte("pfx/abcde"), Ptr: 16}, // 5B suffix
	}
	bpage := make([]byte, cfg.PageSize)
	if got := bs.Build(cfg, bpage, seps, 10); got != len(seps) {
		t.Fatalf("BranchSegregated.Build = %d, want %d", got, len(seps))
	}
	if err := bs.Validate(cfg, bpage); err != nil {
		t.Fatalf("BranchSegregated.Validate short suffixes: %v", err)
	}
	bstart := branchStart(cfg)
	for i := range seps {
		bad := bytes.Clone(bpage)
		bad[bstart+head4Size*i] ^= 0x01
		if err := bs.Validate(cfg, bad); !errors.Is(err, ErrStructure) {
			t.Fatalf("BranchSegregated.Validate missed head4 rot at slot %d: %v", i, err)
		}
	}
	bufPage := make([]byte, cfg.PageSize)
	if got := bb.Build(cfg, bufPage, seps, 10); got != len(seps) {
		t.Fatalf("BranchBuffered.Build = %d, want %d", got, len(seps))
	}
	if err := bb.Validate(cfg, bufPage); err != nil {
		t.Fatalf("BranchBuffered.Validate short suffixes: %v", err)
	}

	// 2. LeafSegregated.Insert across ns > l0, ns == l0, ns < l0 and 31/32/33B deltas,
	// plus short (<4B) restart suffixes in LeafSegregated.Validate.
	var sc Scratch
	lpage := make([]byte, cfg.PageSize)
	seed := []Entry{
		{Key: []byte("pfx/"), Val: []byte("v0")},
		{Key: []byte("pfx/a_" + strings.Repeat("1", 29)), Val: []byte("v1")}, // u=31
		{Key: []byte("pfx/a_" + strings.Repeat("1", 29) + "x"), Val: []byte("v2")},
		{Key: []byte("pfx/b_" + strings.Repeat("2", 30)), Val: []byte("v3")}, // u=32
		{Key: []byte("pfx/c_" + strings.Repeat("3", 31)), Val: []byte("v4")}, // u=33
	}
	if got := ls.Build(cfg, lpage, seed); got != len(seed) {
		t.Fatalf("LeafSegregated.Build = %d, want %d", got, len(seed))
	}
	if err := ls.Validate(cfg, lpage); err != nil {
		t.Fatalf("LeafSegregated.Validate seed: %v", err)
	}
	// Flip group 0's 0B-suffix RestartHead and confirm Validate rejects it.
	_, _, lim0, heads0, _, ok := segLeafTable(cfg, lpage)
	if !ok {
		t.Fatal("segLeafTable failed")
	}
	_ = lim0
	badHeadLeaf := bytes.Clone(lpage)
	badHeadLeaf[heads0] ^= 0x80
	if err := ls.Validate(cfg, badHeadLeaf); !errors.Is(err, ErrStructure) {
		t.Fatalf("LeafSegregated.Validate missed short-suffix RestartHead rot: %v", err)
	}
	// Insert between entries exercising ns > l0 (pfx/a_111...x < pfx/b_0), ns == l0, and ns < l0.
	wantModel := slices.Clone(seed)
	for _, ins := range []Entry{
		{Key: []byte("pfx/b_0"), Val: []byte("vb0")},
		{Key: []byte("pfx/b_" + strings.Repeat("2", 30) + "z"), Val: []byte("vbz")},
		{Key: []byte("pfx/d"), Val: []byte("vd")},
	} {
		ok, err := ls.Insert(cfg, lpage, &sc, ins, nil)
		if err != nil || !ok {
			t.Fatalf("LeafSegregated.Insert(%q) = (%v, %v), want (true, nil)", ins.Key, ok, err)
		}
		if err := ls.Validate(cfg, lpage); err != nil {
			t.Fatalf("post-Insert(%q) Validate: %v", ins.Key, err)
		}
		pos, _ := slices.BinarySearchFunc(wantModel, ins, func(a, b Entry) int { return bytes.Compare(a.Key, b.Key) })
		wantModel = slices.Insert(wantModel, pos, ins)
		verifyPageDecode(t, cfg, lpage, wantModel)
	}

	// 3. Unsorted structurally valid LeafSegregated page (FuzzValidatedPagesAreWriterSafe)
	// plus unvalidated RestartHead mismatch guard (ord > 0 -> errSegShape):
	unsortedCfg := &Config{PageSize: 4096, GroupTarget: 2, Checksums: true}
	unsorted := make([]byte, unsortedCfg.PageSize)
	baseUnsorted := []Entry{
		{Key: []byte("aaaa"), Val: []byte("0")},
		{Key: []byte("aaab"), Val: []byte("1")},
		{Key: []byte("mmmm"), Val: []byte("2")},
		{Key: []byte("mmmn"), Val: []byte("3")},
		{Key: []byte("zzzz"), Val: []byte("4")},
	}
	if got := ls.Build(unsortedCfg, unsorted, baseUnsorted); got != len(baseUnsorted) {
		t.Fatalf("Build baseUnsorted = %d, want %d", got, len(baseUnsorted))
	}
	_, pU, limU, headsU, _, ok := segLeafTable(unsortedCfg, unsorted)
	if !ok || pU != 0 {
		t.Fatalf("segLeafTable baseUnsorted: ok=%v p=%d, want true/0", ok, pU)
	}
	// Swap Group 0 ("zzzz") and Group 1 ("aaaa") restarts so groups are out of order
	// while RestartHeads match their restarts (passes Validate).
	offU0 := segRestartOff(unsorted, limU, 0)
	offU1 := segRestartOff(unsorted, limU, 1)
	copy(unsorted[offU0+5:offU0+9], "zzzz")
	putHead4(unsorted[headsU:], []byte("zzzz"))
	copy(unsorted[offU1+5:offU1+9], "aaaa")
	putHead4(unsorted[headsU+head4Size:], []byte("aaaa"))
	if err := ls.Validate(unsortedCfg, unsorted); err != nil {
		t.Fatalf("unsorted page failed Validate: %v", err)
	}
	for _, probe := range []string{"a", "aaaa", "aaac", "bbb", "zzzz9"} {
		trial := bytes.Clone(unsorted)
		ok, err := ls.Insert(unsortedCfg, trial, &sc, Entry{Key: []byte(probe), Val: []byte("x")}, nil)
		if err != nil || !ok {
			t.Fatalf("unsorted Insert(%q) = (%v, %v), want (true, nil)", probe, ok, err)
		}
		if err := ls.Validate(unsortedCfg, trial); err != nil {
			t.Fatalf("unsorted post-Insert(%q) failed Validate: %v", probe, err)
		}
	}
	// Rotted RestartHead[1] ("0000" while K_{1,0} == "mmmm" > "bbb") is refused with ErrStructure.
	rottedHead := bytes.Clone(unsorted)
	copy(rottedHead[offU1+5:offU1+9], "mmmm")
	putHead4(rottedHead[headsU+head4Size:], []byte("0000"))
	if _, err := ls.Insert(unsortedCfg, rottedHead, &sc, Entry{Key: []byte("bbb"), Val: []byte("x")}, nil); !errors.Is(err, ErrStructure) {
		t.Fatalf("Insert on rotted RestartHead = %v, want ErrStructure", err)
	}

	// 4. segVisitExtRefs & ivlVisitExtRefs positive and truncated-final-delta negative controls.
	ve1 := ExtentRef{Page: 41, Len: 8192}
	ve2 := ExtentRef{Page: 77, Len: 8192}
	extEntries := []Entry{
		{Key: []byte("ext/0"), ValExt: &ve1},
		{Key: []byte("ext/1"), Val: []byte("inline")},
		{Key: []byte("ext/2"), ValExt: &ve2},
	}
	segExtPage := make([]byte, cfg.PageSize)
	if got := ls.Build(cfg, segExtPage, extEntries); got != 3 {
		t.Fatalf("segExt Build = %d, want 3", got)
	}
	var gotSegPages []UnitID
	if err := ls.ExtentRefs(cfg, segExtPage, func(KeyExtentRef) {}, func(r ExtentRef) { gotSegPages = append(gotSegPages, r.Page) }); err != nil {
		t.Fatalf("seg ExtentRefs: %v", err)
	}
	if !slices.Equal(gotSegPages, []UnitID{41, 77}) {
		t.Fatalf("seg ExtentRefs = %v, want [41 77]", gotSegPages)
	}
	if n, err := ls.RemapExtents(cfg, segExtPage, func(id UnitID) (UnitID, bool) { return id + 100, id == 77 }); err != nil || n != 1 {
		t.Fatalf("seg RemapExtents = (%d, %v), want (1, nil)", n, err)
	}
	// Corrupt final delta's u on segExtPage so 7+u > len(rem) and verify errSegEntry.
	_, _, limE, _, _, _ := segLeafTable(cfg, segExtPage)
	offE := segRestartOff(segExtPage, limE, 0)
	klE := int(le.Uint16(segExtPage[offE+1:]))
	d1E := offE + 5 + klE
	u1E := int(le.Uint16(segExtPage[d1E+3:]))
	d2E := d1E + 7 + u1E
	badSegExt := bytes.Clone(segExtPage)
	le.PutUint16(badSegExt[d2E+3:], uint16(limE))
	if err := ls.ExtentRefs(cfg, badSegExt, func(KeyExtentRef) {}, func(ExtentRef) {}); !errors.Is(err, ErrStructure) {
		t.Fatalf("seg ExtentRefs(truncated final delta) = %v, want ErrStructure", err)
	}
	// Also test delta value-offset overlapping predecessor's ValExt reference
	// (dvo - prevVOff == valExtSize - 1 < prevRefs) in LeafSegregated.Validate.
	badDeltaRefs := bytes.Clone(segExtPage)
	voff0E := le.Uint16(badDeltaRefs[offE+3:])
	le.PutUint16(badDeltaRefs[d1E+5:], voff0E+valExtSize-1)
	if err := ls.Validate(cfg, badDeltaRefs); !errors.Is(err, ErrStructure) {
		t.Fatalf("LeafSegregated.Validate(delta dvo-prevVOff < prevRefs) = %v, want ErrStructure", err)
	}

	ivlExtPage := make([]byte, cfg.PageSize)
	if got := li.Build(cfg, ivlExtPage, extEntries); got != 3 {
		t.Fatalf("ivlExt Build = %d, want 3", got)
	}
	var gotIvlPages []UnitID
	if err := li.ExtentRefs(cfg, ivlExtPage, func(KeyExtentRef) {}, func(r ExtentRef) { gotIvlPages = append(gotIvlPages, r.Page) }); err != nil {
		t.Fatalf("ivl ExtentRefs: %v", err)
	}
	if !slices.Equal(gotIvlPages, []UnitID{41, 77}) {
		t.Fatalf("ivl ExtentRefs = %v, want [41 77]", gotIvlPages)
	}
	if n, err := li.RemapExtents(cfg, ivlExtPage, func(id UnitID) (UnitID, bool) { return id + 200, id == 41 }); err != nil || n != 1 {
		t.Fatalf("ivl RemapExtents = (%d, %v), want (1, nil)", n, err)
	}
	_, limI, _ := leafTable(cfg, ivlExtPage)
	ceI := cfg.contentEnd()
	offI := int(le.Uint16(ivlExtPage[ceI-restartSize:]))
	klI := int(le.Uint16(ivlExtPage[offI+1:]))
	vlI := int(le.Uint32(ivlExtPage[offI+3:]))
	d1I := offI + 7 + klI + vlI
	u1I := int(le.Uint16(ivlExtPage[d1I+3:]))
	dvl1I := int(le.Uint32(ivlExtPage[d1I+5:]))
	d2I := d1I + 9 + u1I + dvl1I
	badIvlExt := bytes.Clone(ivlExtPage)
	le.PutUint16(badIvlExt[d2I+3:], uint16(limI))
	if err := li.ExtentRefs(cfg, badIvlExt, func(KeyExtentRef) {}, func(ExtentRef) {}); !errors.Is(err, ErrStructure) {
		t.Fatalf("ivl ExtentRefs(truncated final delta) = %v, want ErrStructure", err)
	}
}

// TestHead4BinarySearchTieRunsAndOvershoot verifies lowerBoundHead4,
// upperBoundHead4, BranchSegregated.findIdx, and LeafSegregated.SeekGroup
// across 0-tie, 1-tie, and multi-tie head4 runs at start/middle/end boundaries
// plus parked TailCompare overshoot on overflow ties.
func TestHead4BinarySearchTieRunsAndOvershoot(t *testing.T) {
	u32Corpus := []uint32{0, 1, 2, 0x61626300, 0x61626364, 0x61626365, 0xfffffffe, 0xffffffff}
	for n := 0; n <= 12; n++ {
		vals := make([]uint32, n)
		for pat := 0; pat < 5; pat++ {
			for i := 0; i < n; i++ {
				switch pat {
				case 0: // strictly increasing
					vals[i] = uint32(10 + i*4)
				case 1: // all equal
					vals[i] = 0x61626364
				case 2: // 2-way ties
					vals[i] = uint32(10 + (i/2)*4)
				case 3: // tie block at start, middle, or end
					if i < 3 {
						vals[i] = 10
					} else if i >= n-3 {
						vals[i] = 100
					} else {
						vals[i] = uint32(20 + i*2)
					}
				case 4: // boundary extremes
					if i < n/2 {
						vals[i] = 0
					} else {
						vals[i] = 0xffffffff
					}
				}
			}
			raw := make([]byte, 4*n)
			for i, v := range vals {
				le.PutUint32(raw[4*i:], v)
			}
			probes := slices.Clone(u32Corpus)
			for _, v := range vals {
				probes = append(probes, v-1, v, v+1)
			}
			for _, pt := range probes {
				wantLB := n
				for i, v := range vals {
					if v >= pt {
						wantLB = i
						break
					}
				}
				if got := lowerBoundHead4(raw, pt); got != wantLB {
					t.Fatalf("n=%d pat=%d lowerBoundHead4(%#x) = %d, want %d (vals=%x)", n, pat, pt, got, wantLB, vals)
				}
				wantUB := n
				for i, v := range vals {
					if v > pt {
						wantUB = i
						break
					}
				}
				if got := upperBoundHead4(raw, pt); got != wantUB {
					t.Fatalf("n=%d pat=%d upperBoundHead4(%#x) = %d, want %d (vals=%x)", n, pat, pt, got, wantUB, vals)
				}
			}
		}
	}

	// Build keys with SharedPrefix "org/service/" followed by tie runs of
	// length 1, 2, 3, and 8 at start, middle, and end of the key list.
	cfg := &Config{PageSize: 4096, GroupTarget: 1, Checksums: true}
	var keys [][]byte
	addRun := func(head string, count int) {
		for i := 0; i < count; i++ {
			keys = append(keys, []byte(fmt.Sprintf("org/service/%s/%02d", head, i*2+1)))
		}
	}
	addRun("aaaa", 3) // start multi-tie
	addRun("bbbb", 1) // 1-tie
	addRun("cccc", 8) // middle multi-tie
	addRun("dddd", 1) // 1-tie
	addRun("eeee", 2) // 2-tie
	addRun("ffff", 4) // end multi-tie

	var es []Entry
	var seps []Sep
	for i, k := range keys {
		es = append(es, Entry{Key: k, Val: []byte{byte(i)}})
		seps = append(seps, Sep{Key: k, Ptr: UnitID(200 + i)})
	}
	ls := LeafSegregated{}
	bs := BranchSegregated{}
	leafPage := make([]byte, cfg.PageSize)
	branchPage := make([]byte, cfg.PageSize)
	if got := ls.Build(cfg, leafPage, es); got != len(es) {
		t.Fatalf("leaf Build = %d, want %d", got, len(es))
	}
	if got := bs.Build(cfg, branchPage, seps, 199); got != len(seps) {
		t.Fatalf("branch Build = %d, want %d", got, len(seps))
	}

	var probes [][]byte
	for _, head := range []string{"0000", "aaaa", "aaab", "bbbb", "bbbc", "cccc", "dddd", "eeee", "ffff", "zzzz"} {
		probes = append(probes,
			[]byte("org/service/"+head),
			[]byte("org/service/"+head+"/00"),
			[]byte("org/service/"+head+"/01"),
			[]byte("org/service/"+head+"/02"),
			[]byte("org/service/"+head+"/07"),
			[]byte("org/service/"+head+"/08"),
			[]byte("org/service/"+head+"/99"),
		)
	}
	var kb []byte
	for _, q := range probes {
		wantGroup := -1
		wantExact := -1
		for i, k := range keys {
			c := bytes.Compare(k, q)
			if c <= 0 {
				wantGroup = i
			}
			if c == 0 {
				wantExact = i
			}
		}
		gotG, err := ls.SeekGroup(cfg, leafPage, q, nil)
		if err != nil || gotG != wantGroup {
			t.Fatalf("SeekGroup(%q) = (%d, %v), want %d", q, gotG, err, wantGroup)
		}
		v, _, _, found, err := ls.Search(cfg, leafPage, q, &kb, nil)
		if err != nil || found != (wantExact >= 0) || (found && int(v[0]) != wantExact) {
			t.Fatalf("Search(%q) = (%v, %v, %v), want exact=%d", q, v, found, err, wantExact)
		}
		gotIdx, gotPtr, err := bs.DescendIdx(cfg, branchPage, q, nil)
		wantPtr := UnitID(199)
		if wantGroup >= 0 {
			wantPtr = UnitID(200 + wantGroup)
		}
		if err != nil || gotIdx != wantGroup || gotPtr != wantPtr {
			t.Fatalf("DescendIdx(%q) = (%d, %d, %v), want (%d, %d)", q, gotIdx, gotPtr, err, wantGroup, wantPtr)
		}
	}

	// Parked TailCompare tie (tc returning 0 on unreadable overflow extent)
	// across both 1-tie and multi-tie overflow runs must never undershoot.
	ovfCfg := &Config{PageSize: 4096, GroupTarget: 1, InlineT: 32, Checksums: true}
	store := extStore{}
	var ovfEs []Entry
	var ovfSeps []Sep
	var ovfKeys [][]byte
	for i := 0; i < 4; i++ {
		// Resident 32B prefix identical across i=1,2,3 (3-tie run), differing only in extent tail.
		tag := "B"
		if i == 0 {
			tag = "A"
		}
		k := append([]byte("pfx/"+tag+"/"), bytes.Repeat([]byte{'X'}, 30)...)
		k = append(k, byte('0'+i*2))
		ovfKeys = append(ovfKeys, k)
		e := store.addKey(ovfCfg, k, []byte{byte(i)}, UnitID(10+i))
		ovfEs = append(ovfEs, e)
		ovfSeps = append(ovfSeps, Sep{Key: e.Key, KeyExt: e.KeyExt, Ptr: UnitID(50 + i)})
	}
	ovfLeaf := make([]byte, ovfCfg.PageSize)
	ovfBranch := make([]byte, ovfCfg.PageSize)
	if got := ls.Build(ovfCfg, ovfLeaf, ovfEs); got != len(ovfEs) {
		t.Fatalf("ovfLeaf Build = %d", got)
	}
	if got := bs.Build(ovfCfg, ovfBranch, ovfSeps, 49); got != len(ovfSeps) {
		t.Fatalf("ovfBranch Build = %d", got)
	}
	parkedZeroTC := func(KeyExtentRef, []byte) int { return 0 }
	for i, k := range ovfKeys {
		// Under conservative tie (0), SeekGroup must never undershoot the covering group.
		g, err := ls.SeekGroup(ovfCfg, ovfLeaf, k, parkedZeroTC)
		if err != nil || g < i {
			t.Fatalf("parked tie SeekGroup(%d) = (%d, %v), want >= %d", i, g, err, i)
		}
		// For DescendIdx, corrupting any single overflow separator badIdx either
		// invokes TailCompare on badIdx (so Tree.checkTC surfaces the parked fault)
		// or routes to the exact true separator index i without touching badIdx.
		for badIdx := range ovfSeps {
			badPage := ovfSeps[badIdx].KeyExt.Page
			parked := false
			singleBadTC := func(ref KeyExtentRef, tail []byte) int {
				if ref.Page == badPage {
					parked = true
					return 0
				}
				return store.tc(ref, tail)
			}
			idx, _, err := bs.DescendIdx(ovfCfg, ovfBranch, k, singleBadTC)
			if err != nil {
				t.Fatalf("singleBadTC(bad=%d) DescendIdx(%d) err = %v", badIdx, i, err)
			}
			if !parked && idx != i {
				t.Fatalf("singleBadTC(bad=%d) DescendIdx(%d) = %d without parking", badIdx, i, idx)
			}
		}
	}
}
