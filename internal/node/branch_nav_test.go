package node

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"sort"
	"testing"
)

// TestDescendIdx pins the index-reporting descend against the plain
// Descend and the separator oracle: the returned child is Descend's, and
// the returned index names exactly the separator whose pointer was taken
// (-1 for the below-first-separator child).
func TestDescendIdx(t *testing.T) {
	const p0 = UnitID(0x0fff)
	for _, b := range branchLayouts() {
		for _, c := range sepCorpora() {
			cfg := testConfig(0)
			t.Run(branchName(b)+"/"+c.Name, func(t *testing.T) {
				page := make([]byte, cfg.PageSize)
				n := b.Build(cfg, page, c.Seps, p0)
				fitted := c.Seps[:n]
				for _, k := range c.Keys {
					idx, child := descendIdx(b, cfg, page, k, nil)
					if want := descend(b, cfg, page, k, nil); child != want {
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
	const p0 = UnitID(0x0fff)
	for _, b := range branchLayouts() {
		c := sepCorpora()[0]
		cfg := testConfig(0)
		t.Run(branchName(b), func(t *testing.T) {
			page := make([]byte, cfg.PageSize)
			n := b.Build(cfg, page, c.Seps, p0)
			before := collectSeps(cfg, b, page)
			for idx := -1; idx < n; idx++ {
				repl := UnitID(0xdead0000 + uint64(idx+1))
				b.SetChild(cfg, page, idx, repl)
				var got UnitID
				if idx == -1 {
					got = b.Ptr0(cfg, page)
				} else {
					_, got = descendIdx(b, cfg, page, c.Seps[idx].Key, nil)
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
				if after[i].Ptr != UnitID(0xdead0000+uint64(i+1)) {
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
	decodeSeps(b, cfg, page, &kb, func(s Sep) {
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
	const p0 = UnitID(0x0fff)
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
				seps := mergedSeps(cfg, b, page, &sc, nil, nil)
				page2 := make([]byte, cfg.PageSize)
				if m := b.Build(cfg, page2, seps, b.Ptr0(cfg, page)); m != n {
					t.Fatalf("rebuild fit %d of %d", m, n)
				}
				if !bytes.Equal(page, page2) {
					t.Fatal("rebuild is not byte-identical")
				}

				ins := Sep{Key: append(bytes.Clone(got[n/2].Key), 0x00), Ptr: 0xbeef}
				merged := mergedSeps(cfg, b, page, &sc, &ins, nil)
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
	const p0 = UnitID(0x0fff)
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
				store[UnitID(0x900+i)] = bytes.Clone(full[tt:])
				seps = append(seps, Sep{Key: full, Ptr: UnitID(0x1000 + i),
					KeyExt: &KeyExtentRef{Page: UnitID(0x900 + i), Len: uint32(len(full))}})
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
			dec := mergedSeps(cfg, b, page, &sc, nil, store.tc)
			page2 := make([]byte, cfg.PageSize)
			if m := b.Build(cfg, page2, dec, p0); m != len(seps) {
				t.Fatalf("rebuild fit %d of %d", m, len(seps))
			}
			for i, full := range seps {
				probe := bytes.Clone(full.Key)
				if got1, got2 := descend(b, cfg, page, probe, store.tc), descend(b, cfg, page2, probe, store.tc); got1 != got2 {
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
				ents := mergedEntries(cfg, l, page, &sc, nil, nil)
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
	for _, li := range leafLayouts() {
		l := li
		for _, c := range corpora() {
			cfg := testConfig(c.SuffixWidth)
			t.Run(leafName(li)+"/"+c.Name, func(t *testing.T) {
				page := make([]byte, cfg.PageSize)
				n := l.Build(cfg, page, c.Entries)
				type row struct{ k, v string }
				var all []row
				var kb []byte
				decodeAll(l, cfg, page, &kb, func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef) {
					all = append(all, row{string(k), string(v)})
				})
				if len(all) != n {
					t.Fatalf("DecodeAll %d of %d", len(all), n)
				}
				var cat []row
				groupOf := make([]int, 0, n)
				for g := 0; g < Groups(page); g++ {
					decodeGroup(l, cfg, page, g, &kb, func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef) {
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
						if got := seekGroup(l, cfg, page, []byte(probe), nil); got != want {
							t.Fatalf("SeekGroup(%q) = %d, want %d", probe, got, want)
						}
					}
				}
				if got := seekGroup(l, cfg, page, []byte{}, nil); got != -1 && all[0].k != "" {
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
				decodeGroup(l, cfg, page, g, &kb, func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef) {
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
					if got, want := seekGroup(l, cfg, page, []byte(probe), store.tc), oracleFor(probe); got != want {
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
	const p0 = UnitID(0x0fff)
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
				ovf.Seps = append(ovf.Seps, Sep{Key: full, Ptr: UnitID(0x1000 + i),
					KeyExt: &KeyExtentRef{Page: UnitID(0x900 + i), Len: uint32(len(full))}})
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
					s := sepAt(b, cfg, page, i, &kb)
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

func TestStepChildFenceEquivalenceAndCorruptionGuards(t *testing.T) {
	const p0 = UnitID(0x0fff)
	type branchValidator interface {
		branch
		Validate(c *Config, page []byte) error
	}
	type branchStepper struct {
		name string
		b    branchValidator
		step func(c *Config, page []byte, childIdx int, lo []byte, hasLo bool, hi []byte, hasHi bool) ([]byte, bool, []byte, bool, bool, error)
	}
	steppers := []branchStepper{
		{"plain", BranchPlain{}, StepPlainChildFence},
		{"segregated", BranchSegregated{}, StepSegregatedChildFence},
		{"buffered", BranchBuffered{}, StepBufferedChildFence},
	}

	refStep := func(b branchValidator, c *Config, page []byte, childIdx int, lo []byte, hasLo bool, hi []byte, hasHi bool) ([]byte, bool, []byte, bool, bool, error) {
		if len(page) < c.PageSize || pageType(page) != b.Type() {
			return lo, false, hi, false, false, ErrStructure
		}
		nsep := b.SepCount(c, page)
		if childIdx < 0 || childIdx > nsep {
			return lo, false, hi, false, false, ErrStructure
		}
		if nsep == 0 {
			if err := b.Validate(c, page); err != nil {
				return lo, false, hi, false, false, err
			}
			return lo, hasLo, hi, hasHi, false, nil
		}
		var kb []byte
		if childIdx > 0 {
			s, err := b.SepAt(c, page, childIdx-1, &kb)
			if err != nil {
				return lo, false, hi, false, false, err
			}
			if s.KeyExt != nil {
				if hasLo {
					if _, ok := OvfSepMustBeGreater(s.Key, lo); !ok {
						return lo, false, hi, false, false, ErrStructure
					}
				}
				if hasHi {
					if _, ok := OvfSepMustBeLess(s.Key, hi); !ok {
						return lo, false, hi, false, false, ErrStructure
					}
				}
				return lo, false, hi, false, true, nil
			}
			if len(s.Key) == 0 || (hasLo && bytes.Compare(s.Key, lo) < 0) || (hasHi && bytes.Compare(s.Key, hi) >= 0) {
				return lo, false, hi, false, false, ErrStructure
			}
			lo = append(lo[:0], s.Key...)
			hasLo = true
		}
		if childIdx < nsep {
			s, err := b.SepAt(c, page, childIdx, &kb)
			if err != nil {
				return lo, false, hi, false, false, err
			}
			if s.KeyExt != nil {
				if hasLo {
					if _, ok := OvfSepMustBeGreater(s.Key, lo); !ok {
						return lo, false, hi, false, false, ErrStructure
					}
				}
				if hasHi {
					if _, ok := OvfSepMustBeLess(s.Key, hi); !ok {
						return lo, false, hi, false, false, ErrStructure
					}
				}
				return lo, false, hi, false, true, nil
			}
			if len(s.Key) == 0 || (hasLo && bytes.Compare(s.Key, lo) <= 0) || (hasHi && bytes.Compare(s.Key, hi) >= 0) {
				return lo, false, hi, false, false, ErrStructure
			}
			hi = append(hi[:0], s.Key...)
			hasHi = true
		}
		if b.Type() == PageBranchSegBase {
			// Independent SepHeads + SepAt reference checker (never calling segbVerifyHead4ChildPivots):
			if page[1] != 0 || pageRegionBase(page) != 0 || ExtentCount(page) != 0 {
				return lo, false, hi, false, false, ErrStructure
			}
			n, p, dirBase, _, _, _, ce, ok := segbDirAt(c, page, head4Size)
			if !ok || n != nsep || int(le.Uint16(page[dirBase:]))&^ovfMark != 0 {
				return lo, false, hi, false, false, ErrStructure
			}
			prefix := page[ce-p : ce]
			heads := page[branchStart(c) : branchStart(c)+head4Size*n]
			var loP uint32
			hiP := ^uint32(0)
			if childIdx > 0 {
				if len(lo) < p || !bytes.Equal(lo[:p], prefix) {
					return lo, false, hi, false, false, ErrStructure
				}
				loP = head4(lo[p:])
				if getHead4At(heads, childIdx-1) != loP {
					return lo, false, hi, false, false, ErrStructure
				}
			}
			if childIdx < n {
				if len(hi) < p || !bytes.Equal(hi[:p], prefix) {
					return lo, false, hi, false, false, ErrStructure
				}
				hiP = head4(hi[p:])
				if getHead4At(heads, childIdx) != hiP {
					return lo, false, hi, false, false, ErrStructure
				}
			}
			for loH, hiH := 0, n; loH < hiH; {
				m := (loH + hiH) >> 1
				hm := getHead4At(heads, m)
				if m < childIdx {
					if hm > loP {
						return lo, false, hi, false, false, ErrStructure
					}
					loH = m + 1
				} else {
					if hm < hiP {
						return lo, false, hi, false, false, ErrStructure
					}
					hiH = m
				}
			}
			checkSepPivot := func(m int, wantLtLo bool) (bool, error) {
				ms, err := b.SepAt(c, page, m, &kb)
				if err != nil {
					return false, err
				}
				if len(ms.Key) < p || !bytes.Equal(ms.Key[:p], prefix) || getHead4At(heads, m) != head4(ms.Key[p:]) {
					return false, ErrStructure
				}
				if ms.KeyExt != nil {
					if wantLtLo {
						disarm, ok := OvfSepMustBeLess(ms.Key, lo)
						if !ok {
							return false, ErrStructure
						}
						return disarm, nil
					}
					disarm, ok := OvfSepMustBeGreater(ms.Key, hi)
					if !ok {
						return false, ErrStructure
					}
					return disarm, nil
				}
				if len(ms.Key) == 0 {
					return false, ErrStructure
				}
				if wantLtLo && bytes.Compare(ms.Key, lo) >= 0 {
					return false, ErrStructure
				}
				if !wantLtLo && bytes.Compare(hi, ms.Key) >= 0 {
					return false, ErrStructure
				}
				return false, nil
			}
			if childIdx > 0 {
				lo0 := lowerBoundHead4(heads, loP)
				if lo0 > childIdx-1 || getHead4At(heads, lo0) != loP {
					return lo, false, hi, false, false, ErrStructure
				}
				if lo0+1 == n || getHead4At(heads, lo0+1) != loP {
					if lo0 != childIdx-1 {
						return lo, false, hi, false, false, ErrStructure
					}
				} else {
					for bLo, bHi := lo0, n-1; bLo <= bHi; {
						m := int(uint(bLo+bHi) >> 1)
						hm := getHead4At(heads, m)
						if m < childIdx {
							if hm > loP {
								return lo, false, hi, false, false, ErrStructure
							}
							if m < childIdx-1 {
								disarm, err := checkSepPivot(m, true)
								if err != nil || disarm {
									return lo, false, hi, false, disarm, err
								}
							}
							bLo = m + 1
						} else {
							if hm <= loP {
								if childIdx >= n {
									return lo, false, hi, false, false, ErrStructure
								}
								if m > childIdx {
									disarm, err := checkSepPivot(m, false)
									if err != nil || disarm {
										return lo, false, hi, false, disarm, err
									}
								}
							}
							bHi = m - 1
						}
					}
				}
			}
			if childIdx < n && (childIdx == 0 || loP < hiP) && childIdx+1 < n && getHead4At(heads, childIdx+1) == hiP {
				for bLo, bHi := childIdx, n-1; bLo <= bHi; {
					m := int(uint(bLo+bHi) >> 1)
					if getHead4At(heads, m) <= hiP && m > childIdx {
						disarm, err := checkSepPivot(m, false)
						if err != nil || disarm {
							return lo, false, hi, false, disarm, err
						}
					}
					bHi = m - 1
				}
			}
			return lo, hasLo, hi, hasHi, false, nil
		}
		for bLo, bHi := 0, nsep-1; bLo <= bHi; {
			m := int(uint(bLo+bHi) >> 1)
			if m < childIdx {
				if m < childIdx-1 {
					ms, err := b.SepAt(c, page, m, &kb)
					if err != nil {
						return lo, false, hi, false, false, err
					}
					if ms.KeyExt != nil {
						disarm, ok := OvfSepMustBeLess(ms.Key, lo)
						if !ok {
							return lo, false, hi, false, false, ErrStructure
						}
						if disarm {
							return lo, false, hi, false, true, nil
						}
					} else if len(ms.Key) == 0 || bytes.Compare(ms.Key, lo) >= 0 {
						return lo, false, hi, false, false, ErrStructure
					}
				}
				bLo = m + 1
			} else {
				if m > childIdx {
					ms, err := b.SepAt(c, page, m, &kb)
					if err != nil {
						return lo, false, hi, false, false, err
					}
					if ms.KeyExt != nil {
						disarm, ok := OvfSepMustBeGreater(ms.Key, hi)
						if !ok {
							return lo, false, hi, false, false, ErrStructure
						}
						if disarm {
							return lo, false, hi, false, true, nil
						}
					} else if len(ms.Key) == 0 || bytes.Compare(hi, ms.Key) >= 0 {
						return lo, false, hi, false, false, ErrStructure
					}
				}
				bHi = m - 1
			}
		}
		return lo, hasLo, hi, hasHi, false, nil
	}

	for _, st := range steppers {
		t.Run(st.name, func(t *testing.T) {
			corpora := sepCorpora()
			// Add 4-byte tie + shared-prefix corpus and overflow-separator corpus (both without and with shared prefix!).
			tieSeps := sepCorpus{Name: "shared-prefix-4b-ties"}
			for i := 0; i < 25; i++ {
				k := []byte(fmt.Sprintf("common/prefix/head4tie/%03d", i))
				tieSeps.Seps = append(tieSeps.Seps, Sep{Key: k, Ptr: UnitID(0x2000 + i)})
			}
			corpora = append(corpora, tieSeps)

			cfgOvf := testConfig(0)
			cfgOvf.InlineT = 64
			tt := cfgOvf.inlineT()
			ovfPref := sepCorpus{Name: "shared-prefix-ovf"}
			basePref := bytes.Repeat([]byte("p"), 16)
			ovfPref.Seps = append(ovfPref.Seps, Sep{Key: append(bytes.Clone(basePref), "000"...), Ptr: 0x3000})
			for i := 0; i < 6; i++ {
				full := append(bytes.Clone(basePref), bytes.Repeat([]byte{byte('a' + i)}, tt-16+20)...)
				ovfPref.Seps = append(ovfPref.Seps, Sep{
					Key:    full,
					Ptr:    UnitID(0x3100 + i),
					KeyExt: &KeyExtentRef{Page: UnitID(0x900 + i), Len: uint32(len(full))},
				})
			}
			ovfPref.Seps = append(ovfPref.Seps, Sep{Key: append(bytes.Clone(basePref), "zzz"...), Ptr: 0x3200})
			corpora = append(corpora, ovfPref)
			corpora = append(corpora, sepCorpus{Name: "empty"})

			for _, corp := range corpora {
				cfg := testConfig(0)
				if corp.Name == "shared-prefix-ovf" {
					cfg.InlineT = 64
				}
				page := make([]byte, cfg.PageSize)
				n := st.b.Build(cfg, page, corp.Seps, p0)

				// Differential equivalence across all child indices [-1 .. n+1] and multiple ancestor [lo, hi) intervals!
				ovfResC := append(bytes.Repeat([]byte("p"), 16), bytes.Repeat([]byte{'c'}, tt-16)...)
				ancestors := []struct {
					lo    []byte
					hasLo bool
					hi    []byte
					hasHi bool
				}{
					{nil, false, nil, false},
					{[]byte("0"), true, []byte("~"), true},
					{[]byte("common/prefix/"), true, []byte("common/prefix/~"), true},
					{[]byte("common/prefix/head4tie/010"), true, []byte("common/prefix/head4tie/020"), true},
					{[]byte("pppp"), true, []byte("pppppp"), true},                                           // shorter than 16-byte shared prefix
					{[]byte("pppppppppppppppp"), true, []byte("q"), true},                                    // exact 16-byte shared prefix
					{[]byte("pppppppppppppppp001"), true, []byte("ppppppppppppppppd"), true},                 // 16 < len(bound) < InlineT
					{bytes.Clone(ovfResC), true, append(bytes.Clone(ovfResC), 'z'), true},                    // len(lo) == InlineT, len(hi) > InlineT (disarms)
					{[]byte("pppppppppppppppp000"), true, bytes.Clone(ovfResC), true},                        // len(hi) == InlineT matching ovf resident prefix
					{[]byte("pppppppppppppppp000"), true, append(bytes.Clone(ovfResC), "tail-ext"...), true}, // len(hi) > InlineT extending ovf resident prefix
					{[]byte("zzzz"), true, nil, false},                                                       // violates lower ancestor bound
					{nil, false, []byte("0000"), true},                                                       // violates upper ancestor bound
				}
				for _, anc := range ancestors {
					for ci := -1; ci <= n+1; ci++ {
						gotLo, gotHasLo, gotHi, gotHasHi, gotDisarm, gotErr := st.step(
							cfg, page, ci,
							bytes.Clone(anc.lo), anc.hasLo,
							bytes.Clone(anc.hi), anc.hasHi,
						)
						wantLo, wantHasLo, wantHi, wantHasHi, wantDisarm, wantErr := refStep(
							st.b, cfg, page, ci,
							bytes.Clone(anc.lo), anc.hasLo,
							bytes.Clone(anc.hi), anc.hasHi,
						)
						if (gotErr != nil) != (wantErr != nil) {
							t.Fatalf("%s/%s ci=%d anc=[%q,%q): err=%v, wantErr=%v",
								st.name, corp.Name, ci, anc.lo, anc.hi, gotErr, wantErr)
						}
						if gotErr != nil {
							if !errors.Is(gotErr, ErrCorrupt) || !errors.Is(gotErr, ErrStructure) {
								t.Fatalf("%s/%s ci=%d err=%v does not wrap ErrCorrupt+ErrStructure",
									st.name, corp.Name, ci, gotErr)
							}
							continue
						}
						if gotDisarm != wantDisarm {
							t.Fatalf("%s/%s ci=%d disarm=%v, want %v", st.name, corp.Name, ci, gotDisarm, wantDisarm)
						}
						if !gotDisarm {
							if gotHasLo != wantHasLo || gotHasHi != wantHasHi ||
								(gotHasLo && !bytes.Equal(gotLo, wantLo)) ||
								(gotHasHi && !bytes.Equal(gotHi, wantHi)) {
								t.Fatalf("%s/%s ci=%d got=(%q/%v, %q/%v), want=(%q/%v, %q/%v)",
									st.name, corp.Name, ci, gotLo, gotHasLo, gotHi, gotHasHi, wantLo, wantHasLo, wantHi, wantHasHi)
							}
							// Direct DescendIdx routing oracle: every probe strictly inside [gotLo, gotHi)
							// must route to separator index ci-1 with zero TailCompare invocations!
							inFence := func(k []byte) bool {
								if gotHasLo && bytes.Compare(k, gotLo) < 0 {
									return false
								}
								if gotHasHi && bytes.Compare(k, gotHi) >= 0 {
									return false
								}
								return true
							}
							checkProbe := func(pk []byte) {
								if !inFence(pk) {
									return
								}
								tcCalled := false
								idx, _, derr := st.b.DescendIdx(cfg, page, pk, func(KeyExtentRef, []byte) int {
									tcCalled = true
									return 0
								})
								if derr != nil || tcCalled || idx != ci-1 {
									t.Fatalf("%s/%s ci=%d armed [%q/%v, %q/%v) misrouted probe %q: idx=%d want=%d tc=%v err=%v",
										st.name, corp.Name, ci, gotLo, gotHasLo, gotHi, gotHasHi, pk, idx, ci-1, tcCalled, derr)
								}
							}
							if gotHasLo {
								checkProbe(gotLo)
								checkProbe(append(bytes.Clone(gotLo), 0))
							} else {
								checkProbe([]byte{})
								checkProbe([]byte{0})
							}
							if gotHasHi && len(gotHi) > 0 && gotHi[len(gotHi)-1] > 0 {
								pred := bytes.Clone(gotHi)
								pred[len(pred)-1]--
								checkProbe(pred)
								checkProbe(append(pred, 0xff))
							}
							if !gotHasHi {
								checkProbe([]byte{0xff, 0xff, 0xff, 0xff})
							}
							for _, s := range corp.Seps[:n] {
								if s.KeyExt == nil {
									checkProbe(s.Key)
									checkProbe(append(bytes.Clone(s.Key), 0))
								}
							}
						}
					}
				}
			}

			// Corrupt header / foreign page / out-of-order decision pivot negative controls:
			cfg := testConfig(0)
			page := make([]byte, cfg.PageSize)
			var seps []Sep
			for i := 0; i < 15; i++ {
				seps = append(seps, Sep{Key: []byte(fmt.Sprintf("pfx/key-%02d", i)), Ptr: UnitID(100 + i)})
			}
			n := st.b.Build(cfg, page, seps, p0)
			if n != 15 {
				t.Fatalf("expected 15 seps, built %d", n)
			}
			// Positive control on childIdx=2:
			if _, hasLo, _, hasHi, disarm, err := st.step(cfg, page, 2, nil, false, nil, false); err != nil || disarm || !hasLo || !hasHi {
				t.Fatalf("positive control failed: hasLo=%v hasHi=%v disarm=%v err=%v", hasLo, hasHi, disarm, err)
			}
			// Foreign type byte:
			badType := bytes.Clone(page)
			badType[0] = PageLeafInterleaved
			if _, _, _, _, _, err := st.step(cfg, badType, 2, nil, false, nil, false); !errors.Is(err, ErrStructure) {
				t.Fatalf("foreign type accepted: %v", err)
			}
			// Reserved header ExtentCount non-zero:
			badExt := bytes.Clone(page)
			badExt[10] = 1
			if _, _, _, _, _, err := st.step(cfg, badExt, 2, nil, false, nil, false); !errors.Is(err, ErrStructure) {
				t.Fatalf("non-zero branch ExtentCount accepted: %v", err)
			}
			// Corrupt root binary-search pivot (m = 7 > childIdx = 2) so sep[7] < sep[2] (out-of-order pivot!):
			badPivot := bytes.Clone(page)
			switch st.b.Type() {
			case PageBranchPlain:
				off7, kl7, _ := plainRecord(cfg, badPivot, 7)
				copy(badPivot[off7:off7+kl7], "pfx/key-00")
			case PageBranchSegBase:
				_, pLen, dirBase, hb, _, _, _, _ := segbDirAt(cfg, badPivot, head4Size)
				off7, _ := segbSlotAt(badPivot, dirBase, 7)
				suf := []byte("pfx/key-00")[pLen:]
				copy(badPivot[hb+off7:], suf)
				putHead4(badPivot[branchStart(cfg)+head4Size*7:], suf)
			case PageBranchSegBuffer:
				_, pLen, dirBase, hb, _, _, _, _ := segbDirAt(cfg, badPivot, 0)
				off7, _ := segbSlotAt(badPivot, dirBase, 7)
				suf := []byte("pfx/key-00")[pLen:]
				copy(badPivot[hb+off7:], suf)
			}
			if _, _, _, _, _, err := st.step(cfg, badPivot, 2, nil, false, nil, false); !errors.Is(err, ErrStructure) {
				t.Fatalf("%s accepted out-of-order root binary-search pivot m=7 < hi: err=%v", st.name, err)
			}

			// Left-of-child (m = 7 < childIdx-1 = 11 when childIdx = 12) pivot inversion (sep[7] > sep[11]):
			badLeftPivot := bytes.Clone(page)
			switch st.b.Type() {
			case PageBranchPlain:
				off7, kl7, _ := plainRecord(cfg, badLeftPivot, 7)
				copy(badLeftPivot[off7:off7+kl7], "pfx/key-99")
			case PageBranchSegBase:
				_, pLen, dirBase, hb, _, _, _, _ := segbDirAt(cfg, badLeftPivot, head4Size)
				off7, _ := segbSlotAt(badLeftPivot, dirBase, 7)
				suf := []byte("pfx/key-99")[pLen:]
				copy(badLeftPivot[hb+off7:], suf)
				putHead4(badLeftPivot[branchStart(cfg)+head4Size*7:], suf)
			case PageBranchSegBuffer:
				_, pLen, dirBase, hb, _, _, _, _ := segbDirAt(cfg, badLeftPivot, 0)
				off7, _ := segbSlotAt(badLeftPivot, dirBase, 7)
				suf := []byte("pfx/key-99")[pLen:]
				copy(badLeftPivot[hb+off7:], suf)
			}
			if _, _, _, _, _, err := st.step(cfg, badLeftPivot, 12, nil, false, nil, false); !errors.Is(err, ErrStructure) {
				t.Fatalf("%s accepted out-of-order left pivot m=7 > lo (childIdx=12): err=%v", st.name, err)
			}

			// Pre-mutation atomicity check: when sep[childIdx] fails against incoming hi (or disarms),
			// incoming lo's backing array must NOT be overwritten!
			origLo := []byte("pfx/key-00")
			loBacking := make([]byte, len(origLo), 64)
			copy(loBacking, origLo)
			tightHi := []byte("pfx/key-02") // sep[2] == "pfx/key-02" >= tightHi -> must fail!
			if _, _, _, _, _, err := st.step(cfg, page, 2, loBacking, true, tightHi, true); !errors.Is(err, ErrStructure) {
				t.Fatalf("%s accepted sep[childIdx] >= incoming hi: %v", st.name, err)
			}
			if !bytes.Equal(loBacking, origLo) {
				t.Fatalf("%s mutated caller lo slice before failing upper bound check: got %q, want %q", st.name, loBacking, origLo)
			}

			// Layout-specific deep pivot & quiescence negative controls:
			if st.b.Type() == PageBranchPlain {
				// In Build, cell n-1 sits at CellTop (lowest cell offset), while cells 0..n-2 sit strictly higher.
				// Raising CellTop by 1 byte leaves pivots m in 0..n-2 >= new CellTop while placing cell n-1 (childIdx-1 at ci=n) below CellTop!
				badCellTopLast := bytes.Clone(page)
				putCellTop(badCellTopLast, cellTop(page)+1)
				if _, _, _, _, _, err := st.step(cfg, badCellTopLast, n, nil, false, nil, false); !errors.Is(err, ErrStructure) {
					t.Fatalf("plain (ci=n) accepted cell n-1 below CellTop: %v", err)
				}
				// Conversely, moving cell 0 to dirEnd (< CellTop) tests childIdx at ci=0 without triggering pivots m > 0:
				badCellTopFirst := bytes.Clone(page)
				_, dirEnd, _, _ := plainDir(cfg, badCellTopFirst)
				off0, kl0, _ := plainRecord(cfg, badCellTopFirst, 0)
				copy(badCellTopFirst[dirEnd:dirEnd+kl0+8], badCellTopFirst[off0:off0+kl0+8])
				le.PutUint16(badCellTopFirst[branchStart(cfg):], uint16(dirEnd))
				if _, _, _, _, _, err := st.step(cfg, badCellTopFirst, 0, nil, false, nil, false); !errors.Is(err, ErrStructure) {
					t.Fatalf("plain (ci=0) accepted cell 0 below CellTop: %v", err)
				}
			}

			if st.b.Type() == PageBranchSegBase {
				var tie4 []Sep
				tie4 = append(tie4, Sep{Key: []byte("pfx/aaa0/00"), Ptr: 200})
				for i := 1; i < 15; i++ {
					tie4 = append(tie4, Sep{Key: []byte(fmt.Sprintf("pfx/tie4/%02d", i)), Ptr: UnitID(200 + i)})
				}
				tiePage := make([]byte, cfg.PageSize)
				if st.b.Build(cfg, tiePage, tie4, p0) != 15 {
					t.Fatal("failed to build tie4 page")
				}
				_, pLen, dirBase, hb, _, _, _, _ := segbDirAt(cfg, tiePage, head4Size)
				if pLen != 4 {
					t.Fatalf("expected 4-byte shared prefix on tie4 page, got pLen=%d", pLen)
				}
				for _, okCI := range []int{1, 2, 12} {
					if _, _, _, _, disarm, err := st.step(cfg, tiePage, okCI, nil, false, nil, false); err != nil || disarm {
						t.Fatalf("segregated tiePage positive control ci=%d failed: disarm=%v err=%v", okCI, disarm, err)
					}
				}
				off7, _ := segbSlotAt(tiePage, dirBase, 7)

				// Suffix "tie4/00" < sep[1]="tie4/01" and < sep[2]="tie4/02" while keeping SepHead "tie4":
				// ci=1 exercises the (childIdx == 0 || loP < hiP) second tie loop (loP="aaa0" < hiP="tie4");
				// ci=2 exercises the loP == hiP first tie loop!
				badTieHi := bytes.Clone(tiePage)
				copy(badTieHi[hb+off7:], []byte("pfx/tie4/00")[pLen:])
				for _, failCI := range []int{1, 2} {
					if _, _, _, _, _, err := st.step(cfg, badTieHi, failCI, nil, false, nil, false); !errors.Is(err, ErrStructure) {
						t.Fatalf("segregated (ci=%d) accepted 4-byte-tie heap suffix inversion m=7 < hi: %v", failCI, err)
					}
				}

				badTieLo := bytes.Clone(tiePage)
				copy(badTieLo[hb+off7:], []byte("pfx/tie4/99")[pLen:]) // SepHead is still "tie4"!
				if _, _, _, _, _, err := st.step(cfg, badTieLo, 12, nil, false, nil, false); !errors.Is(err, ErrStructure) {
					t.Fatalf("segregated accepted 4-byte-tie heap suffix inversion m=7 > lo: %v", err)
				}

				badHeadMismatch := bytes.Clone(tiePage)
				copy(badHeadMismatch[hb+off7:], []byte("pfx/XXXX/07")[pLen:]) // SepHead "tie4" != head4("XXXX/07")!
				for _, failCI := range []int{1, 2} {
					if _, _, _, _, _, err := st.step(cfg, badHeadMismatch, failCI, nil, false, nil, false); !errors.Is(err, ErrStructure) {
						t.Fatalf("segregated (ci=%d) accepted SepHeads[7] != head4(suf): %v", failCI, err)
					}
				}

				// Also exercise childIdx == 0 in the second tie loop (sep[0..13] share "tie4", sep[14] = "pfx/zzz0/99"):
				var tie4Zero []Sep
				for i := 0; i < 14; i++ {
					tie4Zero = append(tie4Zero, Sep{Key: []byte(fmt.Sprintf("pfx/tie4/%02d", i+1)), Ptr: UnitID(300 + i)})
				}
				tie4Zero = append(tie4Zero, Sep{Key: []byte("pfx/zzz0/99"), Ptr: 314})
				tieZeroPage := make([]byte, cfg.PageSize)
				if st.b.Build(cfg, tieZeroPage, tie4Zero, p0) != 15 {
					t.Fatal("failed to build tie4Zero page")
				}
				_, pLen0, dirBase0, hb0, _, _, _, _ := segbDirAt(cfg, tieZeroPage, head4Size)
				if pLen0 != 4 {
					t.Fatalf("expected pLen=4 on tieZeroPage, got %d", pLen0)
				}
				if _, _, _, _, disarm, err := st.step(cfg, tieZeroPage, 0, nil, false, nil, false); err != nil || disarm {
					t.Fatalf("segregated tieZeroPage positive control ci=0 failed: disarm=%v err=%v", disarm, err)
				}
				off7z, _ := segbSlotAt(tieZeroPage, dirBase0, 7)
				badZeroTie := bytes.Clone(tieZeroPage)
				copy(badZeroTie[hb0+off7z:], []byte("pfx/tie4/00")[pLen0:])
				if _, _, _, _, _, err := st.step(cfg, badZeroTie, 0, nil, false, nil, false); !errors.Is(err, ErrStructure) {
					t.Fatalf("segregated (ci=0) accepted 4-byte-tie heap suffix inversion m=7 < sep[0]: %v", err)
				}
			}

			// Interior overflow decision-pivot controls across ALL 3 layouts (0x03, 0x04, 0x05),
			// including 4-byte post-prefix SepHeads ties on 0x04:
			{
				cfgTO := testConfig(0)
				cfgTO.InlineT = 64
				it := cfgTO.inlineT()
				mkOvfTie := func(tag string) []byte {
					base := fmt.Appendf(nil, "pfx/tie4/%s/", tag)
					return append(base, bytes.Repeat([]byte("x"), it+20-len(base))...)
				}
				var ovfTieSeps []Sep
				ovfTieSeps = append(ovfTieSeps,
					Sep{Key: []byte("pfx/aaa0/00"), Ptr: 500},
					Sep{Key: []byte("pfx/tie4/01"), Ptr: 501},
					Sep{Key: []byte("pfx/tie4/02"), Ptr: 502},
				)
				for i := 3; i <= 11; i++ {
					k := mkOvfTie(fmt.Sprintf("%02d", i))
					ovfTieSeps = append(ovfTieSeps, Sep{
						Key:    k,
						Ptr:    UnitID(500 + i),
						KeyExt: &KeyExtentRef{Page: UnitID(900 + i), Len: uint32(len(k))},
					})
				}
				ovfTieSeps = append(ovfTieSeps,
					Sep{Key: []byte("pfx/tie4/12"), Ptr: 512},
					Sep{Key: []byte("pfx/tie4/13"), Ptr: 513},
					Sep{Key: []byte("pfx/zzz0/99"), Ptr: 514},
				)
				toPage := make([]byte, cfgTO.PageSize)
				if st.b.Build(cfgTO, toPage, ovfTieSeps, p0) != 15 {
					t.Fatalf("%s failed to build ovfTieSeps", st.name)
				}
				for _, okCI := range []int{1, 2, 13} {
					if _, _, _, _, disarm, err := st.step(cfgTO, toPage, okCI, nil, false, nil, false); err != nil || disarm {
						t.Fatalf("%s ovfTieSeps positive control ci=%d failed: disarm=%v err=%v", st.name, okCI, disarm, err)
					}
				}

				overwriteOvfPivot7 := func(src []byte, newResPrefix []byte, keepHead4 bool) []byte {
					dst := bytes.Clone(src)
					switch st.b.Type() {
					case PageBranchPlain:
						off7, kl7, _ := plainRecord(cfgTO, dst, 7)
						copy(dst[off7:off7+kl7], newResPrefix[:kl7])
					case PageBranchSegBase:
						_, pLen, dirBase, hb, _, _, _, _ := segbDirAt(cfgTO, dst, head4Size)
						off7, _ := segbSlotAt(dst, dirBase, 7)
						suf := newResPrefix[pLen:it]
						copy(dst[hb+off7:], suf)
						if !keepHead4 {
							putHead4(dst[branchStart(cfgTO)+head4Size*7:], suf)
						}
					case PageBranchSegBuffer:
						_, pLen, dirBase, hb, _, _, _, _ := segbDirAt(cfgTO, dst, 0)
						off7, _ := segbSlotAt(dst, dirBase, 7)
						copy(dst[hb+off7:], newResPrefix[pLen:it])
					}
					return dst
				}

				// 1. Out-of-order right overflow pivot m=7 < sep[1] / sep[2]:
				badOvfRight := overwriteOvfPivot7(toPage, mkOvfTie("00"), true)
				for _, failCI := range []int{1, 2} {
					if _, _, _, _, _, err := st.step(cfgTO, badOvfRight, failCI, nil, false, nil, false); !errors.Is(err, ErrStructure) {
						t.Fatalf("%s (ci=%d) accepted out-of-order right overflow pivot m=7: %v", st.name, failCI, err)
					}
				}
				// 2. Out-of-order left overflow pivot m=7 > sep[12] (at ci=13):
				badOvfLeft := overwriteOvfPivot7(toPage, mkOvfTie("99"), true)
				if _, _, _, _, _, err := st.step(cfgTO, badOvfLeft, 13, nil, false, nil, false); !errors.Is(err, ErrStructure) {
					t.Fatalf("%s (ci=13) accepted out-of-order left overflow pivot m=7: %v", st.name, err)
				}
				// 3. On 0x04, overflow pivot SepHeads[7] ("tie4") != head4(suf) ("XXXX"):
				if st.b.Type() == PageBranchSegBase {
					badOvfHead := overwriteOvfPivot7(toPage, append([]byte("pfx/XXXX/07/"), bytes.Repeat([]byte("x"), it)...), true)
					for _, failCI := range []int{1, 2, 13} {
						if _, _, _, _, _, err := st.step(cfgTO, badOvfHead, failCI, nil, false, nil, false); !errors.Is(err, ErrStructure) {
							t.Fatalf("segregated (ci=%d) accepted overflow pivot SepHeads[7] != head4(suf): %v", failCI, err)
						}
					}
				}
				// 4. Unmarked >InlineT bounding separator sharing m=7's full T-byte resident prefix -> must disarm (disarm=true, err=nil)!
				ovf7Res := mkOvfTie("07")[:it]
				disarmRightSeps := slices.Clone(ovfTieSeps)
				disarmRightSeps[2] = Sep{Key: append(bytes.Clone(ovf7Res), "00"...), Ptr: 502} // unmarked len > it!
				disarmRightPage := make([]byte, cfgTO.PageSize)
				if st.b.Build(cfgTO, disarmRightPage, disarmRightSeps, p0) != 15 {
					t.Fatalf("%s failed to build disarmRightPage", st.name)
				}
				if _, _, _, _, disarm, err := st.step(cfgTO, disarmRightPage, 2, nil, false, nil, false); err != nil || !disarm {
					t.Fatalf("%s (ci=2) right overflow pivot tie past T did not disarm: disarm=%v err=%v", st.name, disarm, err)
				}
				disarmLeftSeps := slices.Clone(ovfTieSeps)
				disarmLeftSeps[12] = Sep{Key: append(bytes.Clone(ovf7Res), "zz"...), Ptr: 512} // unmarked len > it!
				disarmLeftPage := make([]byte, cfgTO.PageSize)
				if st.b.Build(cfgTO, disarmLeftPage, disarmLeftSeps, p0) != 15 {
					t.Fatalf("%s failed to build disarmLeftPage", st.name)
				}
				if _, _, _, _, disarm, err := st.step(cfgTO, disarmLeftPage, 13, nil, false, nil, false); err != nil || !disarm {
					t.Fatalf("%s (ci=13) left overflow pivot tie past T did not disarm: disarm=%v err=%v", st.name, disarm, err)
				}
			}

			if st.b.Type() == PageBranchSegBuffer {
				bb := BranchBuffered{}
				cfgFenced := testConfig(0)
				cfgFenced.BufferFence = true
				cfgFenced.SpillDepth = 2
				for _, empty := range []bool{true, false} {
					qPage := make([]byte, cfgFenced.PageSize)
					if empty {
						bb.Build(cfgFenced, qPage, nil, p0)
					} else {
						bb.Build(cfgFenced, qPage, seps, p0)
					}
					ci := 0
					if !empty {
						ci = 2
					}
					if _, _, _, _, disarm, err := StepBufferedChildFence(cfgFenced, qPage, ci, nil, false, nil, false); err != nil || disarm {
						t.Fatalf("quiescent fenced 0x05 (empty=%v) rejected: disarm=%v err=%v", empty, disarm, err)
					}
					withMsg := bytes.Clone(qPage)
					ok, err := bb.AppendMessage(cfgFenced, withMsg, Msg{Op: 1, Key: []byte("pfx/key-02"), Val: []byte("v")})
					if err != nil || !ok {
						t.Fatalf("AppendMessage failed: ok=%v err=%v", ok, err)
					}
					if _, _, _, _, _, err := StepBufferedChildFence(cfgFenced, withMsg, ci, nil, false, nil, false); !errors.Is(err, ErrStructure) {
						t.Fatalf("StepBufferedChildFence (empty=%v) accepted non-quiescent buffered message run: %v", empty, err)
					}
					for _, badBit := range []byte{flagBufferSidecar, flagFenceArmed, flagSubtreeBuffered, 0x80} {
						badFlags := bytes.Clone(qPage)
						badFlags[1] |= badBit
						if _, _, _, _, _, err := StepBufferedChildFence(cfgFenced, badFlags, ci, nil, false, nil, false); !errors.Is(err, ErrStructure) {
							t.Fatalf("StepBufferedChildFence (empty=%v) accepted flag bit %#x: %v", empty, badBit, err)
						}
					}
					g, winOK, err := bufGeometry(cfgFenced, qPage)
					if err != nil || !winOK {
						t.Fatalf("bufGeometry: ok=%v err=%v", winOK, err)
					}
					badFenceLen := bytes.Clone(qPage)
					badFenceLen[g.fenceOff()] = fenceLen + 1
					if _, _, _, _, _, err := StepBufferedChildFence(cfgFenced, badFenceLen, ci, nil, false, nil, false); !errors.Is(err, ErrStructure) {
						t.Fatalf("StepBufferedChildFence (empty=%v) accepted fence MinLen > 24: %v", empty, err)
					}
					badTrailer := bytes.Clone(qPage)
					le.PutUint16(badTrailer[g.hi-2:], 5)
					if _, _, _, _, _, err := StepBufferedChildFence(cfgFenced, badTrailer, ci, nil, false, nil, false); !errors.Is(err, ErrStructure) {
						t.Fatalf("StepBufferedChildFence (empty=%v) accepted non-zero run trailer bytes: %v", empty, err)
					}
				}
			}
		})
	}
}

// The package deliberately holds two binary-search tie semantics across
// its production search loops, and a parked conservative tie (a TailCompare
// callback that cannot read its key extent reports 0 and parks the failure)
// is what makes the difference reachable: the comparator may then be zero
// over a run of indices.
//
//   - Branch Descend / DescendIdx early-exits on an exact comparison; on a
//     tie run it lands on an unspecified tie member (routing to that
//     separator's right child), and callers trust the result only after
//     checking the parked failure.
//   - Leaf SeekGroup (both LeafInterleaved and LeafSegregated's segSeekTail)
//     is tie-stable: its landing never undershoots the true position — the
//     bound the merge cursor's backward walk is reasoned from. A contiguous
//     zero run resolves to its LAST member; scattered zeros may land
//     earlier, still never below.

func TestPhase1TieLandingNeverUndershoots(t *testing.T) {
	cfg := &Config{PageSize: 4096, GroupTarget: 4, InlineT: 48, Checksums: true}
	resident := bytes.Repeat([]byte{'a'}, cfg.InlineT)
	probe := bytes.Repeat([]byte{'a'}, cfg.InlineT+8)

	for _, tc := range []struct {
		name  string
		table []int // sign of restart key i vs the probe
		want  int
	}{
		{"tie run mid-table", []int{-1, 0, 0, 0, 1, 1}, 3},
		{"tie run at start", []int{0, 0, 1}, 1},
		{"tie run at end", []int{-1, -1, 0, 0}, 3},
		{"scattered zeros never undershoot", []int{-1, 0, 1, 0, 1}, 1},
		{"whole table tied", []int{0, 0, 0, 0, 0}, 4},
		{"single exact", []int{-1, 0, 1}, 1},
		{"no tie, below-all probe", []int{1, 1, 1}, -1},
		{"no tie, above-all probe", []int{-1, -1, -1}, 2},
		{"empty table", []int{}, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entries := make([]Entry, len(tc.table))
			refs := make([]KeyExtentRef, len(tc.table))
			for i := range tc.table {
				refs[i] = KeyExtentRef{Page: UnitID(100 + i), Len: uint32(len(probe))}
				entries[i] = Entry{Key: resident, Val: []byte("v"), KeyExt: &refs[i]}
			}
			tailCmp := func(ref KeyExtentRef, _ []byte) int {
				return tc.table[int(ref.Page-100)]
			}
			for _, lf := range []leaf{LeafInterleaved{}, LeafSegregated{}} {
				page := make([]byte, cfg.PageSize)
				if gotBuilt := lf.Build(cfg, page, entries); gotBuilt != len(entries) {
					t.Fatalf("%T Build = %d, want %d", lf, gotBuilt, len(entries))
				}
				got, err := lf.SeekGroup(cfg, page, probe, tailCmp)
				if err != nil || got != tc.want {
					t.Fatalf("%T SeekGroup = (%d, %v), want (%d, nil) (table %v)", lf, got, err, tc.want, tc.table)
				}
			}
		})
	}
}

func TestBinarySearchBoundsAndTies(t *testing.T) {
	cfg := &Config{PageSize: 4096, GroupTarget: 4, InlineT: 48, Checksums: true}
	resident := bytes.Repeat([]byte{'a'}, cfg.InlineT)
	probe := bytes.Repeat([]byte{'a'}, cfg.InlineT+8)

	buildBranch := func(t *testing.T, br branch, table []int) ([]byte, TailCompare) {
		t.Helper()
		seps := make([]Sep, len(table))
		refs := make([]KeyExtentRef, len(table))
		for i := range table {
			refs[i] = KeyExtentRef{Page: UnitID(100 + i), Len: uint32(len(probe))}
			seps[i] = Sep{Key: resident, Ptr: UnitID(i + 1), KeyExt: &refs[i]}
		}
		page := make([]byte, cfg.PageSize)
		if gotBuilt := br.Build(cfg, page, seps, 0); gotBuilt != len(seps) {
			t.Fatalf("%T Build = %d, want %d", br, gotBuilt, len(seps))
		}
		tailCmp := func(ref KeyExtentRef, _ []byte) int {
			return table[int(ref.Page-100)]
		}
		return page, tailCmp
	}

	for _, tc := range []struct {
		name      string
		table     []int
		wantChild UnitID
	}{
		{"empty", []int{}, 0},
		{"all below probe", []int{-1, -1, -1}, 3},
		{"all above probe", []int{1, 1, 1}, 0},
		{"insertion mid-table", []int{-1, -1, 1, 1}, 2},
		{"single exact", []int{-1, 0, 1}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, br := range []branch{BranchPlain{}, BranchSegregated{}, BranchBuffered{}} {
				page, tailCmp := buildBranch(t, br, tc.table)
				idx, child, err := br.DescendIdx(cfg, page, probe, tailCmp)
				if err != nil || child != tc.wantChild || UnitID(idx+1) != tc.wantChild {
					t.Fatalf("%T DescendIdx = (%d, %d, %v), want (%d, %d, nil)", br, idx, child, err, int(tc.wantChild)-1, tc.wantChild)
				}
			}
		})
	}
	// On a tie run the landing separator index is unspecified, but must be an
	// exact tie member idx in [1..3] (routing to right child idx+1 in [2..4]).
	tieTable := []int{-1, 0, 0, 0, 1}
	for _, br := range []branch{BranchPlain{}, BranchSegregated{}, BranchBuffered{}} {
		page, tailCmp := buildBranch(t, br, tieTable)
		idx, child, err := br.DescendIdx(cfg, page, probe, tailCmp)
		if err != nil || idx < 1 || idx > 3 || tieTable[idx] != 0 || child != UnitID(idx+1) {
			t.Fatalf("%T tie run: DescendIdx = (%d, %d, %v), want tie member in [1..3] and child idx+1", br, idx, child, err)
		}
	}
}
