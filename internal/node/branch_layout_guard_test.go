package node

import (
	"bytes"
	"testing"
)

// The guard tests run the corpus-default testConfig (checksums on,
// so the shifted contentEnd runs too).

// exactFitKey searches for a key whose plain cell lands the fit
// relation on EQUALITY over a BUILT page's current occupancy — nil
// when no length in [1, 400) constructs it (always nil on an unbuilt
// page: the empty-page CellTop convention reads 0 there).
func exactFitKey(cfg *Config, page []byte, fill byte) []byte {
	bs := branchStart(cfg)
	n := pageCount(page)
	top := cellTop(page)
	for kl := 1; kl < 400; kl++ {
		k := append([]byte("zzz-"), bytes.Repeat([]byte{fill}, kl)...)
		if bs+plainDirEntry*(n+1) == top-plainCellSize(cfg, Sep{Key: k}) {
			return k
		}
	}
	return nil
}

// fillSeps builds n distinct fixed-length separators — the fixture
// stream the fit tests saturate pages with; last is the key's final
// varied byte.
func fillSeps(n int, last byte) []Sep {
	var seps []Sep
	for i := 0; i < n; i++ {
		k := []byte("key-....-pad")
		k[4], k[5] = byte('a'+i/26%26), byte('a'+i%26)
		k[6], k[7] = byte('a'+i/676), last
		seps = append(seps, Sep{Key: append([]byte(nil), k...), Ptr: UnitID(0x4142434445464700 + uint64(i))})
	}
	return seps
}

// dirtyPage returns a 0xAA-filled page buffer: the layouts' zero
// writes are invisible on zeroed fixtures.
func dirtyPage(c *Config) []byte {
	b := make([]byte, c.PageSize)
	for i := range b {
		b[i] = 0xAA
	}
	return b
}

// mustPanic asserts fn panics.
func mustPanic(t *testing.T, what string, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatalf("%s did not panic", what)
		}
	}()
	fn()
}

// TestBranchLayoutForeignSweep drives the plain and segregated branch
// APIs against the OTHER layout's page: every read enumerates
// nothing, every splice refuses byte-untouched, and SetChild — whose
// misdirected 8-byte write would corrupt the page — panics. Control
// pages prove each zero and each panic-free positive comes from the
// layout, not the fixture.
func TestBranchLayoutForeignSweep(t *testing.T) {
	cfg := testConfig(0)
	long := bytes.Repeat([]byte{0xBB}, 90)
	seps := []Sep{
		{Key: []byte("a-key"), Ptr: 0x0102030405060708},
		{Key: append([]byte("z-"), long[:22]...), Ptr: 0x1112131415161718, KeyExt: &KeyExtentRef{Page: UnitID(0xE1E2E3E4E5E6E7E8), Len: uint32(len(long))}},
	}
	plain := BranchPlain{}
	segr := BranchSegregated{}
	pp := make([]byte, cfg.PageSize)
	if plain.Build(cfg, pp, seps, 0x2122232425262728) != 2 {
		t.Fatal("plain build")
	}
	sp := make([]byte, cfg.PageSize)
	if segr.Build(cfg, sp, seps, 0x2122232425262728) != 2 {
		t.Fatal("segregated build")
	}

	type layoutAPI struct {
		name     string
		children func(page []byte, f func(UnitID))
		refs     func(page []byte, f func(KeyExtentRef))
		remap    func(page []byte, remap func(UnitID) (UnitID, bool)) int
		delSep   func(page []byte, key []byte) bool
		insSep   func(page []byte, s Sep) bool
		setChild func(page []byte, idx int, child UnitID)
	}
	apis := []layoutAPI{
		{"plain",
			func(p []byte, f func(UnitID)) { plain.Children(cfg, p, f) },
			func(p []byte, f func(KeyExtentRef)) { plain.SepExtentRefs(cfg, p, f) },
			func(p []byte, r func(UnitID) (UnitID, bool)) int { return plain.RemapSepExtents(cfg, p, r) },
			func(p []byte, k []byte) bool { _, ok := plain.DeleteSep(cfg, p, k, nil); return ok },
			func(p []byte, sp Sep) bool { return plain.InsertSep(cfg, p, sp, nil) },
			func(p []byte, i int, ch UnitID) { plain.SetChild(cfg, p, i, ch) },
		},
		{"segregated",
			func(p []byte, f func(UnitID)) { segr.Children(cfg, p, f) },
			func(p []byte, f func(KeyExtentRef)) { segr.SepExtentRefs(cfg, p, f) },
			func(p []byte, r func(UnitID) (UnitID, bool)) int { return segr.RemapSepExtents(cfg, p, r) },
			func(p []byte, k []byte) bool { _, ok := segr.DeleteSep(cfg, p, k, nil); return ok },
			func(p []byte, sp Sep) bool { return segr.InsertSep(cfg, p, sp, nil) },
			func(p []byte, i int, ch UnitID) { segr.SetChild(cfg, p, i, ch) },
		},
	}
	// The sharpest foreign fixtures: the OTHER layout's real bytes
	// under this layout's type byte check — only the label says no. A
	// dropped guard walks live structures and enumerates phantom
	// children and refs.
	spAsPlain := append([]byte(nil), sp...)
	putPageType(spAsPlain, plain.Type())
	ppAsSeg := append([]byte(nil), pp...)
	putPageType(ppAsSeg, segr.Type())
	pages := []struct {
		owner string
		page  []byte
	}{{"plain", pp}, {"segregated", sp}, {"relabeled-for-plain", ppAsSeg}, {"relabeled-for-segregated", spAsPlain}}
	for _, api := range apis {
		for _, pg := range pages {
			owner, page := pg.owner, pg.page
			if owner == "relabeled-for-plain" || owner == "relabeled-for-segregated" {
				if owner != "relabeled-for-"+api.name {
					continue // its label matches the other API: not foreign to it
				}
			}
			if owner == api.name {
				// The control: the API's own page enumerates and remaps.
				kids := 0
				api.children(page, func(UnitID) { kids++ })
				if kids != 3 {
					t.Fatalf("%s control Children = %d, want 3", api.name, kids)
				}
				refs := 0
				api.refs(page, func(KeyExtentRef) { refs++ })
				if refs != 1 {
					t.Fatalf("%s control SepExtentRefs = %d, want 1", api.name, refs)
				}
				if n := api.remap(page, func(id UnitID) (UnitID, bool) { return id, false }); n != 0 {
					t.Fatalf("%s control no-op remap rewrote %d", api.name, n)
				}
				if n := api.remap(page, func(id UnitID) (UnitID, bool) { return id + 1, true }); n != 1 {
					t.Fatalf("%s control remap rewrote %d refs, want 1", api.name, n)
				}
				continue
			}
			snap := append([]byte(nil), page...)
			kids := 0
			api.children(page, func(UnitID) { kids++ })
			if kids != 0 {
				t.Fatalf("%s Children walked %d pointers on a %s page", api.name, kids, owner)
			}
			refs := 0
			api.refs(page, func(KeyExtentRef) { refs++ })
			if refs != 0 {
				t.Fatalf("%s SepExtentRefs enumerated %d refs on a %s page", api.name, refs, owner)
			}
			if n := api.remap(page, func(id UnitID) (UnitID, bool) { return id + 1, true }); n != 0 {
				t.Fatalf("%s RemapSepExtents rewrote %d refs on a %s page", api.name, n, owner)
			}
			if api.delSep(page, []byte("a-key")) {
				t.Fatalf("%s DeleteSep accepted a %s page", api.name, owner)
			}
			if api.insSep(page, Sep{Key: []byte("n-key"), Ptr: 5}) {
				t.Fatalf("%s InsertSep accepted a %s page", api.name, owner)
			}
			mustPanic(t, api.name+" SetChild on a foreign page", func() { api.setChild(page, 0, 9) })
			if !bytes.Equal(page, snap) {
				t.Fatalf("%s APIs mutated a refused %s page", api.name, owner)
			}
		}
	}
}

// TestPlainBuildFitAndBounds pins BranchPlain.Build against dirty
// buffers, the exact fit relation, and the suffix-bounds reset: a
// build over 0xAA garbage round-trips exactly its separators; the
// returned count satisfies the plain layout's fit relation with the
// NEXT separator provably not fitting; and a suffix-width build
// starts from the empty bounds interval.
func TestPlainBuildFitAndBounds(t *testing.T) {
	cfg := testConfig(0)
	plain := BranchPlain{}
	seps := fillSeps(300, '0')
	page := dirtyPage(cfg)
	n := plain.Build(cfg, page, seps, 0x5152535455565758)
	if n == 0 || n == len(seps) {
		t.Fatalf("fixture does not exercise the fit boundary: n=%d of %d", n, len(seps))
	}
	// Round-trip: exactly the first n separators, in order, full keys.
	var kb []byte
	got := 0
	plain.DecodeAll(cfg, page, &kb, func(s Sep) {
		if got < n && (!bytes.Equal(s.Key, seps[got].Key) || s.Ptr != seps[got].Ptr) {
			t.Fatalf("decoded sep %d = (%q,%#x), want (%q,%#x)", got, s.Key, s.Ptr, seps[got].Key, seps[got].Ptr)
		}
		got++
	})
	if got != n {
		t.Fatalf("decoded %d seps, want %d", got, n)
	}
	// The fit relation, from the layout's own accounting (the decode
	// round-trip above is the independent oracle; this pins only that
	// Build's stop agrees with the layout's arithmetic): the built
	// page must not have room for the next separator's cell plus its
	// directory entry.
	bs := branchStart(cfg)
	top := cellTop(page)
	if bs+plainDirEntry*(n+1) <= top-plainCellSize(cfg, seps[n]) {
		t.Fatalf("build stopped at %d though separator %d provably fits", n, n)
	}
	// The empty-page and single-sep conventions: an empty build's
	// CellTop field is the wire's 0 convention, and a one-sep build
	// keeps a REAL top (the n==1 page must not take the empty arm).
	empty := dirtyPage(cfg)
	if plain.Build(cfg, empty, nil, 3) != 0 {
		t.Fatal("empty build")
	}
	if ct := cellTop(empty); ct != 0 {
		t.Fatalf("empty build's CellTop = %d, want the 0 convention", ct)
	}
	one := dirtyPage(cfg)
	if plain.Build(cfg, one, seps[:1], 3) != 1 {
		t.Fatal("one-sep build")
	}
	if ct := cellTop(one); ct == 0 {
		t.Fatal("one-sep build took the empty-page CellTop convention")
	}
	var kb1 []byte
	got1 := 0
	plain.DecodeAll(cfg, one, &kb1, func(s Sep) { got1++ })
	if got1 != 1 {
		t.Fatalf("one-sep decode yielded %d", got1)
	}
	// The clear is wire-visible: a build over garbage leaves every
	// unused byte between the directory end and the cell top ZERO —
	// dirty-buffer residue or a stray constant write (a misfired
	// suffix-bounds reset included) shows here.
	small := dirtyPage(cfg)
	if plain.Build(cfg, small, seps[:4], 3) != 4 {
		t.Fatal("small build")
	}
	dirEnd := int(le.Uint16(small[6:]))
	for i := dirEnd; i < cellTop(small); i++ {
		if small[i] != 0 {
			t.Fatalf("unused byte %d = %#x after a dirty-buffer build, want 0", i, small[i])
		}
	}
	// Suffix bounds: a width-carrying build starts EMPTY.
	wcfg := testConfig(8)
	wpage := dirtyPage(wcfg)
	if plain.Build(wcfg, wpage, seps[:4], 3) != 4 {
		t.Fatal("suffix build")
	}
	mn, mx := SuffixBounds(wcfg, wpage)
	var emn, emx [boundLen]byte
	for i := range emn {
		emn[i] = 0xff // min above every region, max below: the empty interval
	}
	if mn != emn || mx != emx {
		t.Fatalf("suffix bounds after build = (%x,%x), want the empty interval", mn, mx)
	}
	// Width ONE is a width too: the reset guard is on declaration,
	// not on magnitude.
	w1 := testConfig(1)
	w1page := dirtyPage(w1)
	if plain.Build(w1, w1page, seps[:4], 3) != 4 {
		t.Fatal("width-1 build")
	}
	if mn1, mx1 := SuffixBounds(w1, w1page); mn1 != emn || mx1 != emx {
		t.Fatalf("width-1 suffix bounds after build = (%x,%x), want the empty interval", mn1, mx1)
	}
	// The exact fit: on a nearly full page (one separator short of
	// the earlier boundary), a final separator whose cell lands the
	// fit relation on EQUALITY must be accepted by Build.
	fitPage := make([]byte, cfg.PageSize)
	nBase := plain.Build(cfg, fitPage, seps[:n-1], 3)
	if nBase != n-1 {
		t.Fatal("base build")
	}
	exact := exactFitKey(cfg, fitPage, 'y')
	if exact == nil {
		t.Fatal("no exact-fit key length constructible")
	}
	full := append(append([]Sep(nil), seps[:n-1]...), Sep{Key: exact, Ptr: 0x7172737475767778})
	fit2 := make([]byte, cfg.PageSize)
	if got := plain.Build(cfg, fit2, full, 3); got != n {
		t.Fatalf("Build rejected the exactly fitting last separator: n=%d, want %d", got, n)
	}
}

// TestPlainSpliceRoundTrips pins BranchPlain's insert and delete at
// their edges: exact-fit insert accepted and one-over refused
// byte-untouched, duplicate insert refused, deletes at the first,
// middle, and last positions compacting to an exact decode, and
// SetChild rewriting the child of an extent-backed separator without
// touching its key bytes.
func TestPlainSpliceRoundTrips(t *testing.T) {
	cfg := testConfig(0)
	plain := BranchPlain{}
	base := []Sep{
		{Key: []byte("b-key"), Ptr: 0x0102030405060708},
		{Key: []byte("m-key"), Ptr: 0x1112131415161718},
		{Key: []byte("t-key"), Ptr: 0x2122232425262728},
	}
	page := dirtyPage(cfg)
	if plain.Build(cfg, page, base, 0x3132333435363738) != 3 {
		t.Fatal("build")
	}
	// Duplicate refused, bytes untouched.
	snap := append([]byte(nil), page...)
	if plain.InsertSep(cfg, page, Sep{Key: []byte("m-key"), Ptr: 9}, nil) {
		t.Fatal("duplicate insert accepted")
	}
	if !bytes.Equal(page, snap) {
		t.Fatal("refused duplicate mutated the page")
	}
	// Exact fit: grow a filler value until the NEXT insert refuses;
	// the last accepted insert must land exactly at the boundary per
	// the layout's fit relation, and the refusal leaves bytes alone.
	inserted := 0
	for pad := 0; ; pad++ {
		k := append([]byte("f-key-"), bytes.Repeat([]byte{'x'}, 40)...)
		k[6] = byte('a' + pad/26%26)
		k[7] = byte('a' + pad%26)
		snap = append(snap[:0], page...)
		if !plain.InsertSep(cfg, page, Sep{Key: k, Ptr: UnitID(0x6162636465460000 + uint64(pad))}, nil) {
			if !bytes.Equal(page, snap) {
				t.Fatal("refused insert mutated the page")
			}
			bs := branchStart(cfg)
			nNow := pageCount(page)
			if bs+plainDirEntry*(nNow+1) <= cellTop(page)-plainCellSize(cfg, Sep{Key: k}) {
				t.Fatal("insert refused though the fit relation says it fits")
			}
			break
		}
		inserted++
		if inserted > 200 {
			t.Fatal("page never filled")
		}
	}
	// Everything accepted before the refusal decodes back exactly:
	// sorted, unique, complete — a loosened fit bound that admitted
	// an overlapping cell cannot survive this walk.
	var kbAll []byte
	prev := ""
	count := 0
	plain.DecodeAll(cfg, page, &kbAll, func(s Sep) {
		if string(s.Key) <= prev {
			t.Fatalf("decode order broke at %q after %q", s.Key, prev)
		}
		prev = string(s.Key)
		count++
	})
	if count != 3+inserted {
		t.Fatalf("decoded %d seps after the fill, want %d", count, 3+inserted)
	}
	// The exact fit is accepted THROUGH InsertSep too: on a nearly
	// full page, a key sized to land the relation on equality goes
	// in — the same key one byte longer is refused first.
	fill := fillSeps(300, '.')
	probe := make([]byte, cfg.PageSize)
	nFull := plain.Build(cfg, probe, fill, 3)
	if nFull == 0 || nFull == len(fill) {
		t.Fatalf("fill fixture misses the boundary: %d", nFull)
	}
	fresh := make([]byte, cfg.PageSize)
	if plain.Build(cfg, fresh, fill[:nFull-1], 3) != nFull-1 {
		t.Fatal("near-full build")
	}
	exact := exactFitKey(cfg, fresh, 'q')
	if exact == nil {
		t.Fatal("no exact-fit key length constructible")
	}
	over := append(append([]byte(nil), exact...), 'q')
	if plain.InsertSep(cfg, fresh, Sep{Key: over, Ptr: 5}, nil) {
		t.Fatal("insert accepted one byte past the exact fit")
	}
	if !plain.InsertSep(cfg, fresh, Sep{Key: exact, Ptr: 5}, nil) {
		t.Fatal("insert refused the exactly fitting separator")
	}
	// Deletes at the edges and the middle of a WIDE page compact to
	// exact decodes: the cell slide and the directory offset fixups
	// both move real bytes here.
	var wide []Sep
	for i := 0; i < 8; i++ {
		k := append([]byte{byte('b' + 2*i)}, []byte("-key-")...)
		k = append(k, bytes.Repeat([]byte{byte('A' + i)}, 20+7*i)...)
		wide = append(wide, Sep{Key: k, Ptr: UnitID(0x8182838485860000 + uint64(i))})
	}
	wp := dirtyPage(cfg)
	if plain.Build(cfg, wp, wide, 0x9192939495969798) != 8 {
		t.Fatal("wide build")
	}
	remaining := append([]Sep(nil), wide...)
	for _, di := range []int{2, 4, 0, 4} { // middle, middle, first, last
		key := remaining[di].Key
		if _, ok := plain.DeleteSep(cfg, wp, key, nil); !ok {
			t.Fatalf("wide delete of %q refused", key)
		}
		remaining = append(remaining[:di], remaining[di+1:]...)
		var kbw []byte
		i := 0
		plain.DecodeAll(cfg, wp, &kbw, func(s Sep) {
			if i >= len(remaining) || !bytes.Equal(s.Key, remaining[i].Key) || s.Ptr != remaining[i].Ptr {
				t.Fatalf("wide decode diverged at %d after deleting %q", i, key)
			}
			i++
		})
		if i != len(remaining) {
			t.Fatalf("wide decode count %d, want %d", i, len(remaining))
		}
	}
	page2 := dirtyPage(cfg)
	if plain.Build(cfg, page2, base, 0x3132333435363738) != 3 {
		t.Fatal("rebuild")
	}
	for _, del := range []struct {
		key  string
		left []string
	}{
		{"b-key", []string{"m-key", "t-key"}},
		{"t-key", []string{"m-key"}},
		{"m-key", nil},
	} { //nolint:staticcheck // sequential state is the point

		if _, ok := plain.DeleteSep(cfg, page2, []byte(del.key), nil); !ok {
			t.Fatalf("delete of %q refused", del.key)
		}
		var kb []byte
		var got []string
		plain.DecodeAll(cfg, page2, &kb, func(s Sep) { got = append(got, string(s.Key)) })
		if len(got) != len(del.left) {
			t.Fatalf("after deleting %q: decoded %v, want %v", del.key, got, del.left)
		}
		for i := range got {
			if got[i] != del.left[i] {
				t.Fatalf("after deleting %q: decoded %v, want %v", del.key, got, del.left)
			}
		}
		// The wire conventions ride every delete: a one-sep page keeps
		// a real CellTop and stays insertable; the emptied page takes
		// the 0 convention and accepts a fresh insert.
		if len(del.left) == 1 && cellTop(page2) == 0 {
			t.Fatal("one-sep page took the empty CellTop convention after a delete")
		}
		if len(del.left) == 0 {
			if ct := cellTop(page2); ct != 0 {
				t.Fatalf("emptied page's CellTop = %d, want the 0 convention", ct)
			}
			if !plain.InsertSep(cfg, page2, Sep{Key: []byte("r-key"), Ptr: 7}, nil) {
				t.Fatal("insert into the emptied page refused")
			}
			var kbe []byte
			n := 0
			plain.DecodeAll(cfg, page2, &kbe, func(Sep) { n++ })
			if n != 1 {
				t.Fatalf("emptied-then-inserted page decodes %d seps, want 1", n)
			}
		}
	}
	// SetChild through an extent-backed separator: the child moves,
	// the key bytes and the extent ref do not.
	long := bytes.Repeat([]byte{0xBB}, 90)
	eseps := []Sep{
		{Key: []byte("a-key"), Ptr: 0x0102030405060708},
		{Key: append([]byte("z-"), long[:22]...), Ptr: 0x1112131415161718, KeyExt: &KeyExtentRef{Page: UnitID(0xE1E2E3E4E5E6E7E8), Len: uint32(len(long))}},
	}
	epage := dirtyPage(cfg)
	if plain.Build(cfg, epage, eseps, 0x2122232425262728) != 2 {
		t.Fatal("extent build")
	}
	plain.SetChild(cfg, epage, 1, UnitID(0xF1F2F3F4F5F6F7F8))
	var kb []byte
	idx := 0
	plain.DecodeAll(cfg, epage, &kb, func(s Sep) {
		if idx == 1 {
			if s.Ptr != UnitID(0xF1F2F3F4F5F6F7F8) {
				t.Fatalf("extent sep's child = %#x, want the rewritten id", s.Ptr)
			}
			if !bytes.Equal(s.Key, eseps[1].Key) || s.KeyExt == nil || s.KeyExt.Page != eseps[1].KeyExt.Page {
				t.Fatal("SetChild disturbed the extent separator's key or ref")
			}
		}
		idx++
	})
	mustPanic(t, "SetChild out of range", func() { plain.SetChild(cfg, epage, 2, 5) })
}

// TestSegregatedPrefixAndGateReturns pins the segregated descend
// gate's RETURN VALUES and the prefix round-trips: an empty page
// descends below-first; keys outside a shared prefix take the gate's
// two exits with the exact index and pointer; and prefix-carrying
// pages decode and index full keys, extent-backed included.
func TestSegregatedPrefixAndGateReturns(t *testing.T) {
	cfg := testConfig(0)
	segr := BranchSegregated{}
	// Empty page: below-first-child by convention.
	ep := make([]byte, cfg.PageSize)
	if segr.Build(cfg, ep, nil, 0x0102030405060708) != 0 {
		t.Fatal("empty build")
	}
	if i, ptr := segr.DescendIdx(cfg, ep, []byte("anything"), nil); i != -1 || ptr != 0x0102030405060708 {
		t.Fatalf("empty descend = (%d, %#x), want (-1, ptr0)", i, ptr)
	}
	// Shared one-byte prefix: gate exits carry the exact index and
	// pointer for keys below and above the prefix band.
	pseps := []Sep{
		{Key: []byte("pb-key"), Ptr: 0x1112131415161718},
		{Key: []byte("pm-key"), Ptr: 0x2122232425262728},
		{Key: []byte("pt-key"), Ptr: 0x3132333435363738},
	}
	pp := make([]byte, cfg.PageSize)
	if segr.Build(cfg, pp, pseps, 0x0102030405060708) != 3 {
		t.Fatal("prefix build")
	}
	if pagePrefix(pp) == 0 {
		t.Fatal("fixture carries no shared prefix")
	}
	if i, ptr := segr.DescendIdx(cfg, pp, []byte("a-below"), nil); i != -1 || ptr != 0x0102030405060708 {
		t.Fatalf("below-prefix descend = (%d, %#x), want (-1, ptr0)", i, ptr)
	}
	if i, ptr := segr.DescendIdx(cfg, pp, []byte("z-above"), nil); i != 2 || ptr != 0x3132333435363738 {
		t.Fatalf("above-prefix descend = (%d, %#x), want (2, last child)", i, ptr)
	}
	// Prefix round-trips: DecodeAll and SepAt return FULL keys.
	var kb []byte
	got := 0
	segr.DecodeAll(cfg, pp, &kb, func(s Sep) {
		if !bytes.Equal(s.Key, pseps[got].Key) || s.Ptr != pseps[got].Ptr {
			t.Fatalf("prefix decode %d = (%q,%#x), want (%q,%#x)", got, s.Key, s.Ptr, pseps[got].Key, pseps[got].Ptr)
		}
		got++
	})
	if got != 3 {
		t.Fatalf("prefix decode yielded %d, want 3", got)
	}
	for i, want := range pseps {
		var kb2 []byte
		s := segr.SepAt(cfg, pp, i, &kb2)
		if !bytes.Equal(s.Key, want.Key) || s.Ptr != want.Ptr {
			t.Fatalf("SepAt(%d) = (%q,%#x), want (%q,%#x)", i, s.Key, s.Ptr, want.Key, want.Ptr)
		}
	}
	// Insertion-point returns: keys straddling every separator take
	// the exact (index, pointer) pair — both layouts share the
	// contract, so both are pinned here.
	dseps := []Sep{
		{Key: []byte("kb"), Ptr: 0x0101010101010101},
		{Key: []byte("kd"), Ptr: 0x0202020202020202},
		{Key: []byte("kf"), Ptr: 0x0303030303030303},
		{Key: []byte("kh"), Ptr: 0x0404040404040404},
	}
	probes := []struct {
		key string
		idx int
		ptr UnitID
	}{
		{"ka", -1, 0x0505050505050505},
		{"kb", 0, 0x0101010101010101},
		{"kc", 0, 0x0101010101010101},
		{"ke", 1, 0x0202020202020202},
		{"kg", 2, 0x0303030303030303},
		{"kh", 3, 0x0404040404040404},
		{"kz", 3, 0x0404040404040404},
	}
	dsp := make([]byte, cfg.PageSize)
	if segr.Build(cfg, dsp, dseps, 0x0505050505050505) != 4 {
		t.Fatal("segregated descend build")
	}
	dpp := make([]byte, cfg.PageSize)
	if (BranchPlain{}).Build(cfg, dpp, dseps, 0x0505050505050505) != 4 {
		t.Fatal("plain descend build")
	}
	for _, pr := range probes {
		if i, ptr := segr.DescendIdx(cfg, dsp, []byte(pr.key), nil); i != pr.idx || ptr != pr.ptr {
			t.Fatalf("segregated descend %q = (%d, %#x), want (%d, %#x)", pr.key, i, ptr, pr.idx, pr.ptr)
		}
		if i, ptr := (BranchPlain{}).DescendIdx(cfg, dpp, []byte(pr.key), nil); i != pr.idx || ptr != pr.ptr {
			t.Fatalf("plain descend %q = (%d, %#x), want (%d, %#x)", pr.key, i, ptr, pr.idx, pr.ptr)
		}
	}
	// No-prefix page with an extent-backed separator: the same
	// round-trips at p == 0.
	long := bytes.Repeat([]byte{0xBB}, 90)
	nseps := []Sep{
		{Key: []byte("a-key"), Ptr: 0x4142434445464748},
		{Key: append([]byte("z-"), long[:22]...), Ptr: 0x5152535455565758, KeyExt: &KeyExtentRef{Page: UnitID(0xE1E2E3E4E5E6E7E8), Len: uint32(len(long))}},
	}
	np := make([]byte, cfg.PageSize)
	if segr.Build(cfg, np, nseps, 0x6162636465666768) != 2 {
		t.Fatal("no-prefix build")
	}
	if pagePrefix(np) != 0 {
		t.Fatal("fixture unexpectedly shares a prefix")
	}
	for i, want := range nseps {
		var kb3 []byte
		s := segr.SepAt(cfg, np, i, &kb3)
		if !bytes.Equal(s.Key, want.Key) || s.Ptr != want.Ptr {
			t.Fatalf("no-prefix SepAt(%d) = (%q,%#x), want (%q,%#x)", i, s.Key, s.Ptr, want.Key, want.Ptr)
		}
		if i == 1 && (s.KeyExt == nil || s.KeyExt.Page != nseps[1].KeyExt.Page) {
			t.Fatal("extent ref lost in SepAt round-trip")
		}
	}
}
