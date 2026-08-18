package node

import (
	"bytes"
	"slices"
	"sort"
	"testing"
)

// TestDescendIdx pins the index-reporting descend against the plain
// Descend and the separator oracle: the returned child is Descend's, and
// the returned index names exactly the separator whose pointer was taken
// (-1 for the below-first-separator child).
func TestDescendIdx(t *testing.T) {
	const p0 = PageID(0x0fff)
	for _, b := range branchLayouts() {
		for _, c := range sepCorpora() {
			cfg := testConfig(0)
			t.Run(branchName(b)+"/"+c.Name, func(t *testing.T) {
				page := make([]byte, cfg.PageSize)
				n := b.Build(cfg, page, c.Seps, p0)
				fitted := c.Seps[:n]
				for _, k := range c.Keys {
					idx, child := b.DescendIdx(cfg, page, k, nil)
					if want := b.Descend(cfg, page, k, nil); child != want {
						t.Fatalf("key %x: child %#x, Descend says %#x", k, child, want)
					}
					wantIdx := sort.Search(n, func(i int) bool {
						return bytes.Compare(fitted[i].Key, k) > 0
					}) - 1
					if idx != wantIdx {
						t.Fatalf("key %x: idx %d want %d", k, idx, wantIdx)
					}
					if idx == -1 {
						if child != p0 {
							t.Fatalf("key %x: idx -1 but child %#x != ptr0", k, child)
						}
					} else if child != fitted[idx].Ptr {
						t.Fatalf("key %x: child %#x != separator %d's %#x", k, child, idx, fitted[idx].Ptr)
					}
				}
				if got := b.Ptr0(cfg, page); got != p0 {
					t.Fatalf("Ptr0 %#x want %#x", got, p0)
				}
			})
		}
	}
}

// TestSetChild re-points every pointer slot in place and checks that
// routing follows while the separator set is untouched.
func TestSetChild(t *testing.T) {
	const p0 = PageID(0x0fff)
	for _, b := range branchLayouts() {
		c := sepCorpora()[0]
		cfg := testConfig(0)
		t.Run(branchName(b), func(t *testing.T) {
			page := make([]byte, cfg.PageSize)
			n := b.Build(cfg, page, c.Seps, p0)
			before := collectSeps(cfg, b, page)
			for idx := -1; idx < n; idx++ {
				repl := PageID(0xdead0000 + uint64(idx+1))
				b.SetChild(cfg, page, idx, repl)
				var got PageID
				if idx == -1 {
					got = b.Ptr0(cfg, page)
				} else {
					_, got = b.DescendIdx(cfg, page, c.Seps[idx].Key, nil)
				}
				if got != repl {
					t.Fatalf("idx %d: routed to %#x want %#x", idx, got, repl)
				}
			}
			after := collectSeps(cfg, b, page)
			if len(before) != len(after) {
				t.Fatalf("separator count changed: %d -> %d", len(before), len(after))
			}
			for i := range before {
				if !bytes.Equal(before[i].Key, after[i].Key) {
					t.Fatalf("separator %d key changed", i)
				}
				if after[i].Ptr != PageID(0xdead0000+uint64(i+1)) {
					t.Fatalf("separator %d pointer %#x", i, after[i].Ptr)
				}
			}
		})
	}
}

// collectSeps snapshots DecodeAll's output with owned copies.
func collectSeps(cfg *Config, b branch, page []byte) []Sep {
	var out []Sep
	var kb []byte
	b.DecodeAll(cfg, page, &kb, func(s Sep) {
		d := Sep{Key: bytes.Clone(s.Key), Ptr: s.Ptr}
		if s.KeyExt != nil {
			r := *s.KeyExt
			d.KeyExt = &r
		}
		out = append(out, d)
	})
	return out
}

// TestBranchDecodeRoundTrip: Build -> DecodeAll -> Build reproduces the
// page byte-for-byte, and MergedSeps with an insert equals the sorted
// splice of the decoded set.
func TestBranchDecodeRoundTrip(t *testing.T) {
	const p0 = PageID(0x0fff)
	for _, b := range branchLayouts() {
		for _, c := range sepCorpora() {
			cfg := testConfig(0)
			t.Run(branchName(b)+"/"+c.Name, func(t *testing.T) {
				page := make([]byte, cfg.PageSize)
				n := b.Build(cfg, page, c.Seps, p0)
				got := collectSeps(cfg, b, page)
				if len(got) != n {
					t.Fatalf("decoded %d separators, built %d", len(got), n)
				}
				for i, s := range got {
					if !bytes.Equal(s.Key, c.Seps[i].Key) || s.Ptr != c.Seps[i].Ptr {
						t.Fatalf("separator %d: %x/%#x want %x/%#x",
							i, s.Key, s.Ptr, c.Seps[i].Key, c.Seps[i].Ptr)
					}
				}
				var sc Scratch
				seps := MergedSeps(cfg, b, page, &sc, nil, nil)
				page2 := make([]byte, cfg.PageSize)
				if m := b.Build(cfg, page2, seps, b.Ptr0(cfg, page)); m != n {
					t.Fatalf("rebuild fit %d of %d", m, n)
				}
				if !bytes.Equal(page, page2) {
					t.Fatal("rebuild is not byte-identical")
				}

				ins := Sep{Key: append(bytes.Clone(got[n/2].Key), 0x00), Ptr: 0xbeef}
				merged := MergedSeps(cfg, b, page, &sc, &ins, nil)
				if len(merged) != n+1 {
					t.Fatalf("merged %d, want %d", len(merged), n+1)
				}
				if !slices.IsSortedFunc(merged, func(a, b Sep) int { return bytes.Compare(a.Key, b.Key) }) {
					t.Fatal("merged set out of order")
				}
				found := false
				for _, s := range merged {
					if s.Ptr == 0xbeef {
						found = true
					}
				}
				if !found {
					t.Fatal("inserted separator missing from merge")
				}
			})
		}
	}
}

// TestBranchDecodeOverflow pins DecodeAll and the merge over marked
// cells: the resident bytes surface as absolute key bytes up to T with
// the reference attached, and a rebuild from the decoded form routes
// identically (extent ties included).
func TestBranchDecodeOverflow(t *testing.T) {
	const p0 = PageID(0x0fff)
	for _, b := range branchLayouts() {
		cfg := testConfig(0)
		cfg.InlineT = 64 // several worst-case overflow separators per page
		t.Run(branchName(b), func(t *testing.T) {
			store := extStore{}
			tt := cfg.inlineT()
			long := bytes.Repeat([]byte{0x42}, tt+30)
			var seps []Sep
			for i := 0; i < 4; i++ {
				full := append(bytes.Clone(long), byte(i)) // diverge past T
				store[PageID(0x900+i)] = bytes.Clone(full[tt:])
				seps = append(seps, Sep{Key: full, Ptr: PageID(0x1000 + i),
					KeyExt: &KeyExtentRef{Page: PageID(0x900 + i), Len: uint32(len(full))}})
			}
			seps = append([]Sep{{Key: []byte("aaa"), Ptr: 0x1fff}}, seps...)
			page := make([]byte, cfg.PageSize)
			if n := b.Build(cfg, page, seps, p0); n != len(seps) {
				t.Fatalf("only %d of %d separators fit", n, len(seps))
			}
			got := collectSeps(cfg, b, page)
			for i, s := range got[1:] {
				if s.KeyExt == nil {
					t.Fatalf("separator %d lost its reference", i+1)
				}
				if !bytes.Equal(s.Key, seps[i+1].Key[:tt]) {
					t.Fatalf("separator %d resident bytes differ", i+1)
				}
				if *s.KeyExt != *seps[i+1].KeyExt {
					t.Fatalf("separator %d reference differs", i+1)
				}
			}
			var sc Scratch
			dec := MergedSeps(cfg, b, page, &sc, nil, store.tc)
			page2 := make([]byte, cfg.PageSize)
			if m := b.Build(cfg, page2, dec, p0); m != len(seps) {
				t.Fatalf("rebuild fit %d of %d", m, len(seps))
			}
			for i, full := range seps {
				probe := bytes.Clone(full.Key)
				if got1, got2 := b.Descend(cfg, page, probe, store.tc), b.Descend(cfg, page2, probe, store.tc); got1 != got2 {
					t.Fatalf("separator %d: original routes %#x, rebuild %#x", i, got1, got2)
				}
			}
		})
	}
}

// TestMergedEntriesDecodeOnly: the nil-entry merge is a faithful decode —
// rebuilding from it reproduces the leaf byte-for-byte.
func TestMergedEntriesDecodeOnly(t *testing.T) {
	for _, l := range leafLayouts() {
		for _, c := range corpora() {
			cfg := testConfig(c.SuffixWidth) // declared-suffix geometry included
			t.Run(leafName(l)+"/"+c.Name, func(t *testing.T) {
				page := make([]byte, cfg.PageSize)
				n := l.Build(cfg, page, c.Entries)
				var sc Scratch
				ents := MergedEntries(cfg, l, page, &sc, nil, nil)
				if len(ents) != n {
					t.Fatalf("decoded %d, built %d", len(ents), n)
				}
				page2 := make([]byte, cfg.PageSize)
				if m := l.Build(cfg, page2, ents); m != n {
					t.Fatalf("rebuild fit %d of %d", m, n)
				}
				if !bytes.Equal(page, page2) {
					t.Fatal("rebuild is not byte-identical")
				}
			})
		}
	}
}

// TestGroupOps pins the group-granular leaf tier: DecodeGroup
// concatenated over all groups is exactly DecodeAll, and SeekGroup
// agrees with a scan-derived oracle for every stored key plus synthetic
// probes.
func TestGroupOps(t *testing.T) {
	type gleaf interface {
		leaf
		SeekGroup(c *Config, page []byte, key []byte, tc TailCompare) int
		DecodeGroup(c *Config, page []byte, j int, kb *[]byte, sink func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef))
	}
	for _, li := range leafLayouts() {
		l := li.(gleaf)
		for _, c := range corpora() {
			cfg := testConfig(c.SuffixWidth)
			t.Run(leafName(li)+"/"+c.Name, func(t *testing.T) {
				page := make([]byte, cfg.PageSize)
				n := l.Build(cfg, page, c.Entries)
				type row struct{ k, v string }
				var all []row
				var kb []byte
				l.DecodeAll(cfg, page, &kb, func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef) {
					all = append(all, row{string(k), string(v)})
				})
				if len(all) != n {
					t.Fatalf("DecodeAll %d of %d", len(all), n)
				}
				var cat []row
				groupOf := make([]int, 0, n)
				for g := 0; g < Groups(page); g++ {
					l.DecodeGroup(cfg, page, g, &kb, func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef) {
						cat = append(cat, row{string(k), string(v)})
						groupOf = append(groupOf, g)
					})
				}
				if len(cat) != len(all) {
					t.Fatalf("group concatenation %d entries, DecodeAll %d", len(cat), len(all))
				}
				for i := range all {
					if all[i] != cat[i] {
						t.Fatalf("entry %d differs: %q vs %q", i, all[i].k, cat[i].k)
					}
				}
				// SeekGroup oracle: for each stored key (and neighbors), the
				// returned group must be the one holding the last key <= probe.
				oracleFor := func(probe string) int {
					last := -1
					for i := range all {
						if all[i].k <= probe {
							last = i
						}
					}
					if last < 0 {
						return -1
					}
					return groupOf[last]
				}
				for i := 0; i < len(all); i += 7 {
					for _, probe := range []string{all[i].k, all[i].k + "\x00"} {
						want := oracleFor(probe)
						if got := l.SeekGroup(cfg, page, []byte(probe), nil); got != want {
							t.Fatalf("SeekGroup(%q) = %d, want %d", probe, got, want)
						}
					}
				}
				if got := l.SeekGroup(cfg, page, []byte{}, nil); got != -1 && all[0].k != "" {
					t.Fatalf("SeekGroup(empty) = %d, want -1", got)
				}
			})
		}
		// Overflow ties: restart singletons whose resident bytes equal the
		// probe's prefix — the group decision must route through tc.
		t.Run(leafName(li)+"/overflow-tie", func(t *testing.T) {
			cfg := testConfig(0)
			cfg.InlineT = 64
			store := extStore{}
			es := ovfFixture(cfg, store)
			page := make([]byte, cfg.PageSize)
			n := l.Build(cfg, page, es)
			var rows []string
			groupOf := []int{}
			var kb []byte
			for g := 0; g < Groups(page); g++ {
				l.DecodeGroup(cfg, page, g, &kb, func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef) {
					full := string(k)
					if ke != nil {
						full += string(store[ke.Page])
					}
					rows = append(rows, full)
					groupOf = append(groupOf, g)
				})
			}
			if len(rows) != n {
				t.Fatalf("decoded %d of %d", len(rows), n)
			}
			oracleFor := func(probe string) int {
				last := -1
				for i, k := range rows {
					if k <= probe {
						last = i
					}
				}
				if last < 0 {
					return -1
				}
				return groupOf[last]
			}
			for i := 0; i < len(rows); i++ {
				for _, probe := range []string{rows[i], rows[i] + "\x00"} {
					if got, want := l.SeekGroup(cfg, page, []byte(probe), store.tc), oracleFor(probe); got != want {
						t.Fatalf("SeekGroup(%.20q...) = %d, want %d", probe, got, want)
					}
				}
			}
		})
	}
}

// TestSepAtMatchesDecodeAll: random access equals the sequential
// walk's per-index output — key bytes (prefix assembly included),
// pointer, and overflow reference (resident bytes + KeyExt, exercised
// by a dedicated overflow corpus) — across every layout (the buffered
// branch included) and corpus, and SepCount equals the walked count.
func TestSepAtMatchesDecodeAll(t *testing.T) {
	const p0 = PageID(0x0fff)
	layouts := append(branchLayouts(), BranchBuffered{})
	for _, b := range layouts {
		corpora := sepCorpora()
		// Overflow corpus: worst-case long separators carrying key
		// extents — sepCorpora's minimized separators never overflow,
		// leaving SepAt's overflow arm otherwise unexercised.
		{
			cfg := testConfig(0)
			cfg.InlineT = 64
			tt := cfg.inlineT()
			long := bytes.Repeat([]byte{0x42}, tt+30)
			ovf := sepCorpus{Name: "ovf"}
			ovf.Seps = append(ovf.Seps, Sep{Key: []byte("aaa"), Ptr: 0x1fff})
			for i := 0; i < 4; i++ {
				full := append(bytes.Clone(long), byte(i))
				ovf.Seps = append(ovf.Seps, Sep{Key: full, Ptr: PageID(0x1000 + i),
					KeyExt: &KeyExtentRef{Page: PageID(0x900 + i), Len: uint32(len(full))}})
			}
			corpora = append(corpora, ovf)
		}
		for _, c := range corpora {
			cfg := testConfig(0)
			if c.Name == "ovf" {
				cfg.InlineT = 64
			}
			t.Run(branchName(b)+"/"+c.Name, func(t *testing.T) {
				page := make([]byte, cfg.PageSize)
				b.Build(cfg, page, c.Seps, p0)
				want := collectSeps(cfg, b, page)
				if got := b.SepCount(cfg, page); got != len(want) {
					t.Fatalf("SepCount %d, DecodeAll walked %d", got, len(want))
				}
				var kb []byte
				for i, w := range want {
					s := b.SepAt(cfg, page, i, &kb)
					if !bytes.Equal(s.Key, w.Key) {
						t.Fatalf("sep %d key %x want %x", i, s.Key, w.Key)
					}
					if s.Ptr != w.Ptr {
						t.Fatalf("sep %d ptr %#x want %#x", i, s.Ptr, w.Ptr)
					}
					if (s.KeyExt == nil) != (w.KeyExt == nil) {
						t.Fatalf("sep %d overflow mismatch", i)
					}
					if s.KeyExt != nil && *s.KeyExt != *w.KeyExt {
						t.Fatalf("sep %d ref %+v want %+v", i, *s.KeyExt, *w.KeyExt)
					}
				}
			})
		}
	}
}
