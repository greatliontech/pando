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
