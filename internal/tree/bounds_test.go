package tree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/node"
	"pgregory.net/rapid"
)

type kvItem struct {
	k string
	v string
}

func filterOracleItems(all []kvItem, isPfx bool, prefix []byte, hasLo bool, lo []byte, hasHi bool, hi []byte, sfxW int, sfx *suffixFilter) []kvItem {
	if !isPfx && hasHi && bytes.Compare(lo, hi) >= 0 {
		return nil
	}
	if sfx != nil && sfx.active && sfx.empty {
		return nil
	}
	var out []kvItem
	for _, it := range all {
		kb := []byte(it.k)
		if isPfx {
			if !bytes.HasPrefix(kb, prefix) {
				continue
			}
		} else {
			if hasLo && bytes.Compare(kb, lo) < 0 {
				continue
			}
			if hasHi && bytes.Compare(kb, hi) >= 0 {
				continue
			}
		}
		if sfx != nil && sfx.active && !sfx.matchKey(sfxW, kb) {
			continue
		}
		out = append(out, it)
	}
	return out
}

func verifyBoundedCursorAgainstOracle(t *testing.T, cur *Cursor, want []kvItem, probes [][]byte, sfxW int) {
	t.Helper()

	// 1. Forward scan: First() + Next(), plus post-exhaustion Next/Prev idempotence.
	var gotFwd []kvItem
	for ok := cur.First(); ok; ok = cur.Next() {
		if !cur.Valid() {
			t.Fatal("Valid() == false during First/Next loop")
		}
		v, err := cur.Value()
		if err != nil {
			t.Fatalf("Value() failed at %x: %v", cur.Key(), err)
		}
		gotFwd = append(gotFwd, kvItem{string(cur.Key()), string(v)})
	}
	if err := cur.Err(); err != nil {
		t.Fatalf("First/Next Err() = %v", err)
	}
	if cur.Valid() || cur.Key() != nil || cur.Next() || cur.Prev() {
		t.Fatalf("post-forward-exhaustion state invalid: valid=%v key=%x", cur.Valid(), cur.Key())
	}
	if !slices.Equal(gotFwd, want) {
		t.Fatalf("forward scan mismatch: got %d items, want %d\ngot:  %q\nwant: %q", len(gotFwd), len(want), gotFwd, want)
	}

	// 2. Reverse scan: Last() + Prev(), plus post-exhaustion Prev/Next idempotence.
	var gotRev []kvItem
	for ok := cur.Last(); ok; ok = cur.Prev() {
		if !cur.Valid() {
			t.Fatal("Valid() == false during Last/Prev loop")
		}
		v, err := cur.Value()
		if err != nil {
			t.Fatalf("Value() failed at %x: %v", cur.Key(), err)
		}
		gotRev = append(gotRev, kvItem{string(cur.Key()), string(v)})
	}
	if err := cur.Err(); err != nil {
		t.Fatalf("Last/Prev Err() = %v", err)
	}
	if cur.Valid() || cur.Key() != nil || cur.Prev() || cur.Next() {
		t.Fatalf("post-reverse-exhaustion state invalid: valid=%v key=%x", cur.Valid(), cur.Key())
	}
	slices.Reverse(gotRev)
	if !slices.Equal(gotRev, want) {
		t.Fatalf("reverse scan mismatch: got %d items, want %d\ngot:  %q\nwant: %q", len(gotRev), len(want), gotRev, want)
	}

	// 3. Logical forward scan: First() + NextLogical().
	var wantLogical []kvItem
	for i := 0; i < len(want); {
		wantLogical = append(wantLogical, want[i])
		curK := []byte(want[i].k)
		i++
		if sfxW > 0 && len(curK) >= sfxW {
			for i < len(want) && node.SameLogicalKey(curK, []byte(want[i].k), sfxW) {
				i++
			}
		}
	}
	var gotLogical []kvItem
	for ok := cur.First(); ok; ok = cur.NextLogical() {
		v, err := cur.Value()
		if err != nil {
			t.Fatalf("NextLogical Value() failed: %v", err)
		}
		gotLogical = append(gotLogical, kvItem{string(cur.Key()), string(v)})
	}
	if err := cur.Err(); err != nil {
		t.Fatalf("NextLogical Err() = %v", err)
	}
	if !slices.Equal(gotLogical, wantLogical) {
		t.Fatalf("NextLogical mismatch: got %q, want %q", gotLogical, wantLogical)
	}

	// 4. SeekGE & SeekLT with local bidirectional walks and direction reversals.
	for _, p := range probes {
		pStr := string(p)
		lb := sort.Search(len(want), func(i int) bool { return want[i].k >= pStr })

		ok := cur.SeekGE(p)
		if lb == len(want) {
			if ok || cur.Valid() || cur.Err() != nil {
				t.Fatalf("SeekGE(%x) = %v (valid=%v err=%v key=%x), want exhausted", p, ok, cur.Valid(), cur.Err(), cur.Key())
			}
		} else {
			if !ok || string(cur.Key()) != want[lb].k {
				t.Fatalf("SeekGE(%x) = (%v, %x), want %x", p, ok, cur.Key(), want[lb].k)
			}
			// Step Prev() right from SeekGE landing: if lb == 0 must exhaust at lower bound!
			if lb == 0 {
				if cur.Prev() || cur.Valid() || cur.Err() != nil {
					t.Fatalf("SeekGE(%x) at lb=0 + Prev() = valid=%v key=%x err=%v, want exhausted", p, cur.Valid(), cur.Key(), cur.Err())
				}
				// Re-position for forward step check.
				if !cur.SeekGE(p) || string(cur.Key()) != want[0].k {
					t.Fatalf("re-SeekGE(%x) failed", p)
				}
			} else {
				if !cur.Prev() || string(cur.Key()) != want[lb-1].k {
					t.Fatalf("SeekGE(%x)+Prev() = %x, want %x", p, cur.Key(), want[lb-1].k)
				}
				if !cur.Next() || string(cur.Key()) != want[lb].k {
					t.Fatalf("SeekGE(%x)+Prev()+Next() = %x, want %x", p, cur.Key(), want[lb].k)
				}
			}
			if lb+1 < len(want) {
				if !cur.Next() || string(cur.Key()) != want[lb+1].k {
					t.Fatalf("SeekGE(%x)+Next() = %x, want %x", p, cur.Key(), want[lb+1].k)
				}
			} else if cur.Next() || cur.Valid() || cur.Err() != nil {
				t.Fatalf("SeekGE(%x) at last + Next() did not exhaust: key=%x err=%v", p, cur.Key(), cur.Err())
			}
		}

		ok = cur.SeekLT(p)
		if lb == 0 {
			if ok || cur.Valid() || cur.Err() != nil {
				t.Fatalf("SeekLT(%x) = %v (valid=%v err=%v key=%x), want exhausted", p, ok, cur.Valid(), cur.Err(), cur.Key())
			}
		} else {
			wantIdx := lb - 1
			if !ok || string(cur.Key()) != want[wantIdx].k {
				t.Fatalf("SeekLT(%x) = (%v, %x), want %x", p, ok, cur.Key(), want[wantIdx].k)
			}
			// Step Next() right from SeekLT landing: if wantIdx == len-1 must exhaust at upper bound!
			if wantIdx+1 == len(want) {
				if cur.Next() || cur.Valid() || cur.Err() != nil {
					t.Fatalf("SeekLT(%x) at end + Next() = valid=%v key=%x err=%v, want exhausted", p, cur.Valid(), cur.Key(), cur.Err())
				}
				if !cur.SeekLT(p) || string(cur.Key()) != want[wantIdx].k {
					t.Fatalf("re-SeekLT(%x) failed", p)
				}
			} else {
				if !cur.Next() || string(cur.Key()) != want[wantIdx+1].k {
					t.Fatalf("SeekLT(%x)+Next() = %x, want %x", p, cur.Key(), want[wantIdx+1].k)
				}
				if !cur.Prev() || string(cur.Key()) != want[wantIdx].k {
					t.Fatalf("SeekLT(%x)+Next()+Prev() = %x, want %x", p, cur.Key(), want[wantIdx].k)
				}
			}
			if wantIdx > 0 {
				if !cur.Prev() || string(cur.Key()) != want[wantIdx-1].k {
					t.Fatalf("SeekLT(%x)+Prev() = %x, want %x", p, cur.Key(), want[wantIdx-1].k)
				}
			} else if cur.Prev() || cur.Valid() || cur.Err() != nil {
				t.Fatalf("SeekLT(%x) at 0 + Prev() did not exhaust: key=%x err=%v", p, cur.Key(), cur.Err())
			}
		}
	}
}

func TestSetBoundsAndSetPrefixDifferentialOracle(t *testing.T) {
	for _, sfxW := range []int{0, 8} {
		t.Run(fmt.Sprintf("sfx=%d", sfxW), func(t *testing.T) {
			for _, lc := range allTreeLayouts() {
				t.Run(lc.name, func(t *testing.T) {
					cfg := node.Config{
						PageSize:    4096,
						GroupTarget: 4,
						SuffixWidth: sfxW,
						InlineT:     128,
						Checksums:   true,
						BufferFence: true,
						SpillDepth:  1,
					}
					mp := newMemPager()
					wt := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
					oracleMap := map[string]string{}
					put := func(k, v []byte) {
						if err := wt.Put(k, v); err != nil {
							t.Fatal(err)
						}
						oracleMap[string(k)] = string(v)
					}
					del := func(k []byte) {
						if _, err := wt.Delete(k); err != nil {
							t.Fatal(err)
						}
						delete(oracleMap, string(k))
					}

					mkKey := func(logical string, ver uint64) []byte {
						if sfxW == 0 {
							return []byte(fmt.Sprintf("%s/%02d", logical, ver))
						}
						b := make([]byte, len(logical)+sfxW)
						copy(b, logical)
						binary.BigEndian.PutUint64(b[len(logical):], ver)
						return b
					}

					// Degenerate byte boundaries: empty key, NUL keys, short < SuffixWidth keys,
					// trailing-0xFF keys, all-0xFF keys, variable-length logical prefix collisions,
					// multi-group version runs, and overflow keys (> InlineT).
					put([]byte{}, []byte("empty"))
					put([]byte{0x00}, []byte("nul1"))
					put([]byte{0x00, 0xff}, []byte("nul-ff"))
					if sfxW > 0 {
						put([]byte("short"), []byte("short-v"))
					}
					for _, pfx := range []string{"a", "a\xfe", "a\xff", "a\xff\xff", "b", "user:alice", "user:alice\x00", "user:bob", "user;next", "vendor:0"} {
						for ver := uint64(1); ver <= 10; ver++ {
							put(mkKey(pfx, ver), fmt.Appendf(nil, "v:%s:%d", pfx, ver))
						}
					}
					// Multi-leaf fill across prefixes "m/00" .. "m/39".
					for g := 0; g < 40; g++ {
						for ver := uint64(1); ver <= 4; ver++ {
							put(mkKey(fmt.Sprintf("m/%02d", g), ver), fmt.Appendf(nil, "mv:%d:%d", g, ver))
						}
					}
					// All-dead prefix "dead:" (populated then deleted so buffered trees hold tombstones!).
					for ver := uint64(1); ver <= 4; ver++ {
						put(mkKey("dead:row", ver), []byte("transient"))
					}
					// Overflow keys (> InlineT) spanning multiple leaves so an overflow branch
					// separator (s.KeyExt != nil) is promoted across sibling transitions, plus all-0xFF keys.
					ovfPfx := "ovf:" + strings.Repeat("K", 200)
					ovfVal := bytes.Repeat([]byte{'O'}, 160)
					for oi := 0; oi < 24; oi++ {
						put(mkKey(fmt.Sprintf("%s/%02d", ovfPfx, oi), uint64(oi%5+1)), ovfVal)
					}
					put([]byte{0xff}, []byte("ff1"))
					put([]byte{0xff, 0x00}, []byte("ff-00"))
					put([]byte{0xff, 0xff}, []byte("ff2"))
					put([]byte{0xff, 0xff, 0x00}, []byte("ff2-00"))
					put([]byte{0xff, 0xff, 0xff}, []byte("ff3"))

					// Commit base leaves, then apply buffered overwrites and tombstone deletes
					// at boundary keys so mergeCursor exercises live buffered opPut + opDel!
					mp.commitAll()
					for ver := uint64(1); ver <= 4; ver++ {
						del(mkKey("dead:row", ver))
					}
					del(mkKey("user:alice", 1)) // tombstone at prefix lower edge
					del(mkKey("user:bob", 10))  // tombstone at prefix upper edge
					put(mkKey("user:alice", 5), []byte("updated-in-buffer"))
					mp.commitAll()

					var all []kvItem
					for k, v := range oracleMap {
						all = append(all, kvItem{k, v})
					}
					sort.Slice(all, func(i, j int) bool { return all[i].k < all[j].k })

					probes := [][]byte{
						nil,
						{},
						{0x00},
						[]byte("a"),
						[]byte("a\xff"),
						[]byte("a\xff\xff"),
						[]byte("b"),
						[]byte("dead:"),
						[]byte("dead;"),
						mkKey("m/00", 1),
						mkKey("m/17", 2),
						mkKey("m/17", 3),
						mkKey("m/39", 4),
						[]byte("user:"),
						mkKey("user:alice", 1),
						mkKey("user:alice", 5),
						mkKey("user:alice\x00", 1),
						mkKey("user:bob", 10),
						[]byte("user;"),
						[]byte(ovfPfx),
						{0xff},
						{0xff, 0xff},
						{0xff, 0xff, 0xff, 0xff},
					}

					rd := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), mp)
					cur := rd.Cursor()

					type rangeCase struct {
						name   string
						isPfx  bool
						prefix []byte
						lo, hi []byte
					}
					cases := []rangeCase{
						{name: "unbounded-nil-nil", lo: nil, hi: nil},
						{name: "empty-lo-unbounded-hi", lo: []byte{}, hi: nil},
						{name: "nil-lo-empty-hi", lo: nil, hi: []byte{}},
						{name: "empty-lo-empty-hi", lo: []byte{}, hi: []byte{}},
						{name: "equal-nonempty", lo: []byte("m/10"), hi: []byte("m/10")},
						{name: "inverted-bounds", lo: []byte("user;"), hi: []byte("user:")},
						{name: "only-empty-key", lo: []byte{}, hi: []byte{0x00}},
						{name: "intra-group-straddle", lo: mkKey("user:alice", 3), hi: mkKey("user:alice", 8)},
						{name: "mid-logical-to-colliding-len", lo: mkKey("user:alice", 4), hi: mkKey("user:alice\x00", 6)},
						{name: "all-tombstone-range", lo: []byte("dead:"), hi: []byte("dead;")},
						{name: "multi-leaf-span", lo: mkKey("m/05", 2), hi: mkKey("m/28", 3)},
						{name: "open-lo", lo: nil, hi: mkKey("b", 3)},
						{name: "open-hi", lo: mkKey("user:bob", 4), hi: nil},
						{name: "overflow-range", lo: []byte(ovfPfx + "/03"), hi: []byte(ovfPfx + "/19")},
						{name: "below-all", lo: nil, hi: []byte{}},
						{name: "above-all", lo: []byte{0xff, 0xff, 0xff, 0x01}, hi: nil},
						{name: "pfx-nil", isPfx: true, prefix: nil},
						{name: "pfx-empty", isPfx: true, prefix: []byte{}},
						{name: "pfx-user", isPfx: true, prefix: []byte("user:")},
						{name: "pfx-dead-tombstones", isPfx: true, prefix: []byte("dead:")},
						{name: "pfx-trailing-fe", isPfx: true, prefix: []byte("a\xfe")},
						{name: "pfx-trailing-ff", isPfx: true, prefix: []byte("a\xff")},
						{name: "pfx-trailing-ffff", isPfx: true, prefix: []byte("a\xff\xff")},
						{name: "pfx-all-ff-1", isPfx: true, prefix: []byte{0xff}},
						{name: "pfx-all-ff-2", isPfx: true, prefix: []byte{0xff, 0xff}},
						{name: "pfx-absent", isPfx: true, prefix: []byte("missing:")},
						{name: "pfx-overflow", isPfx: true, prefix: []byte(ovfPfx)},
					}

					for _, tc := range cases {
						var hasLo, hasHi bool
						var wantLo, wantHi []byte
						if tc.isPfx {
							// Mutate caller slice immediately after SetPrefix to test defensive copy.
							in := bytes.Clone(tc.prefix)
							if tc.prefix != nil && in == nil {
								in = []byte{}
							}
							cur.SetPrefix(in)
							for i := range in {
								in[i] ^= 0x5a
							}
						} else {
							inLo := bytes.Clone(tc.lo)
							if tc.lo != nil && inLo == nil {
								inLo = []byte{}
							}
							inHi := bytes.Clone(tc.hi)
							if tc.hi != nil && inHi == nil {
								inHi = []byte{}
							}
							cur.SetBounds(inLo, inHi)
							for i := range inLo {
								inLo[i] ^= 0xa5
							}
							for i := range inHi {
								inHi[i] ^= 0x5a
							}
							hasLo, wantLo = tc.lo != nil, tc.lo
							hasHi, wantHi = tc.hi != nil, tc.hi
						}
						if cur.Valid() || cur.Key() != nil {
							t.Fatalf("%s: cursor stayed positioned after SetBounds/SetPrefix", tc.name)
						}
						want := filterOracleItems(all, tc.isPfx, tc.prefix, hasLo, wantLo, hasHi, wantHi, sfxW, nil)
						verifyBoundedCursorAgainstOracle(t, cur, want, probes, sfxW)
					}

					// Orthogonal composition with SetSuffixBounds when SuffixWidth > 0:
					// setting or clearing one filter must never clear or disturb the other.
					if sfxW > 0 {
						var minSfx, maxSfx [8]byte
						binary.BigEndian.PutUint64(minSfx[:], 3)
						binary.BigEndian.PutUint64(maxSfx[:], 7)
						var sf suffixFilter
						if err := sf.set(sfxW, minSfx[:], maxSfx[:]); err != nil {
							t.Fatal(err)
						}

						cur.SetPrefix([]byte("user:"))
						cur.SetSuffixBounds(minSfx[:], maxSfx[:])
						wantBoth := filterOracleItems(all, true, []byte("user:"), false, nil, false, nil, sfxW, &sf)
						verifyBoundedCursorAgainstOracle(t, cur, wantBoth, probes, sfxW)

						// Clearing suffix bounds preserves SetPrefix("user:")!
						cur.SetSuffixBounds(nil, nil)
						wantPrefixOnly := filterOracleItems(all, true, []byte("user:"), false, nil, false, nil, sfxW, nil)
						verifyBoundedCursorAgainstOracle(t, cur, wantPrefixOnly, probes, sfxW)

						// Re-enabling suffix bounds and clearing key bounds preserves suffix bounds!
						cur.SetSuffixBounds(minSfx[:], maxSfx[:])
						cur.SetBounds(nil, nil)
						wantSfxOnly := filterOracleItems(all, false, nil, false, nil, false, nil, sfxW, &sf)
						verifyBoundedCursorAgainstOracle(t, cur, wantSfxOnly, probes, sfxW)
					}
				})
			}
		})
	}
}

func TestPropCursorBoundsPrefixAndSuffixStateful(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		sfxW := rapid.SampledFrom([]int{0, 8}).Draw(rt, "sfxW")
		buffered := rapid.Bool().Draw(rt, "buffered")
		seg := rapid.Bool().Draw(rt, "seg")
		cfg := node.Config{
			PageSize:    4096,
			GroupTarget: rapid.SampledFrom([]int{2, 4, 16}).Draw(rt, "grp"),
			SuffixWidth: sfxW,
			Checksums:   true,
			BufferFence: buffered,
			SpillDepth:  1,
		}
		var leaf Leaf = node.LeafInterleaved{}
		if seg {
			leaf = node.LeafSegregated{}
		}
		var branch Branch = node.BranchPlain{}
		if buffered {
			branch = node.BranchBuffered{}
		} else if seg {
			branch = node.BranchSegregated{}
		}

		mp := newMemPager()
		wt := NewWriter(cfg, leaf, branch, 0, mp, nil)
		oracleMap := map[string]string{}

		nKeys := rapid.IntRange(0, 90).Draw(rt, "nKeys")
		valPad := ""
		if nKeys > 12 {
			valPad = strings.Repeat("p", 96)
		}
		keyGen := rapid.SliceOfN(rapid.SampledFrom([]byte{0x00, 'a', 'b', 'c', 0xff}), 0, 12)
		for i := 0; i < nKeys; i++ {
			k := keyGen.Draw(rt, "k")
			v := fmt.Appendf(nil, "v%d:%s", i, valPad)
			if err := wt.Put(k, v); err != nil {
				rt.Fatal(err)
			}
			oracleMap[string(k)] = string(v)
		}
		mp.commitAll()
		// Apply buffered updates + tombstone deletes in the interior branch buffer on top of committed leaves.
		for k := range oracleMap {
			switch rapid.IntRange(0, 5).Draw(rt, "bufMut") {
			case 0:
				if _, err := wt.Delete([]byte(k)); err != nil {
					rt.Fatal(err)
				}
				delete(oracleMap, k)
			case 1:
				v := fmt.Appendf(nil, "upd:%s", k)
				if err := wt.Put([]byte(k), v); err != nil {
					rt.Fatal(err)
				}
				oracleMap[k] = string(v)
			}
		}
		for extra := 0; extra < 4 && nKeys > 0; extra++ {
			k := keyGen.Draw(rt, "extraK")
			v := fmt.Appendf(nil, "new%d", extra)
			if err := wt.Put(k, v); err != nil {
				rt.Fatal(err)
			}
			oracleMap[string(k)] = string(v)
		}
		mp.commitAll()

		var all []kvItem
		for k, v := range oracleMap {
			all = append(all, kvItem{k, v})
		}
		sort.Slice(all, func(i, j int) bool { return all[i].k < all[j].k })

		rd := NewReader(cfg, leaf, branch, wt.Root(), mp)
		cur := rd.Cursor()

		var isPfx, hasLo, hasHi bool
		var pfxOracle, lo, hi []byte
		var sf suffixFilter
		visible := all
		pos := -1 // -1 = invalid

		recompute := func() {
			visible = filterOracleItems(all, isPfx, pfxOracle, hasLo, lo, hasHi, hi, sfxW, &sf)
			pos = -1
		}

		steps := rapid.IntRange(25, 80).Draw(rt, "steps")
		for step := 0; step < steps; step++ {
			op := rapid.IntRange(0, 9).Draw(rt, "op")
			switch op {
			case 0: // SetBounds
				useLo := rapid.Bool().Draw(rt, "useLo")
				useHi := rapid.Bool().Draw(rt, "useHi")
				var bLo, bHi []byte
				if useLo {
					bLo = keyGen.Draw(rt, "bLo")
					if bLo == nil {
						bLo = []byte{}
					}
				}
				if useHi {
					bHi = keyGen.Draw(rt, "bHi")
					if bHi == nil {
						bHi = []byte{}
					}
				}
				loCopy, hiCopy := bytes.Clone(bLo), bytes.Clone(bHi)
				if useLo && loCopy == nil {
					loCopy = []byte{}
				}
				if useHi && hiCopy == nil {
					hiCopy = []byte{}
				}
				cur.SetBounds(bLo, bHi)
				// Overwrite caller slices immediately.
				for i := range bLo {
					bLo[i] = 0xee
				}
				for i := range bHi {
					bHi[i] = 0xdd
				}
				isPfx, pfxOracle = false, nil
				hasLo, lo = useLo, loCopy
				hasHi, hi = useHi, hiCopy
				recompute()
			case 1: // SetPrefix
				var pfx []byte
				if rapid.Bool().Draw(rt, "nonNilPfx") {
					pfx = keyGen.Draw(rt, "pfx")
					if pfx == nil {
						pfx = []byte{}
					}
				}
				pfxCopy := bytes.Clone(pfx)
				cur.SetPrefix(pfx)
				for i := range pfx {
					pfx[i] = 0xcc
				}
				isPfx, pfxOracle = true, pfxCopy
				hasLo, lo, hasHi, hi = false, nil, false, nil
				recompute()
			case 2: // SetSuffixBounds (when sfxW > 0) or Reset
				if sfxW > 0 && rapid.Bool().Draw(rt, "setSfx") {
					var mn, mx []byte
					if rapid.Bool().Draw(rt, "hasMin") {
						mn = rapid.SliceOfN(rapid.SampledFrom([]byte{0x00, 'a', 'b', 'c', 0xff}), sfxW, sfxW).Draw(rt, "mn")
					}
					if rapid.Bool().Draw(rt, "hasMax") {
						mx = rapid.SliceOfN(rapid.SampledFrom([]byte{0x00, 'a', 'b', 'c', 0xff}), sfxW, sfxW).Draw(rt, "mx")
					}
					cur.SetSuffixBounds(mn, mx)
					if err := sf.set(sfxW, mn, mx); err != nil {
						rt.Fatal(err)
					}
					recompute()
				} else {
					cur.Reset(rd)
					isPfx, pfxOracle = false, nil
					hasLo, lo, hasHi, hi = false, nil, false, nil
					sf.clear()
					recompute()
				}
			case 3: // First
				got := cur.First()
				if len(visible) == 0 {
					pos = -1
				} else {
					pos = 0
				}
				if got != (pos >= 0) {
					rt.Fatalf("First() = %v, want %v (err=%v)", got, pos >= 0, cur.Err())
				}
			case 4: // Last
				got := cur.Last()
				if len(visible) == 0 {
					pos = -1
				} else {
					pos = len(visible) - 1
				}
				if got != (pos >= 0) {
					rt.Fatalf("Last() = %v, want %v (err=%v)", got, pos >= 0, cur.Err())
				}
			case 5: // SeekGE
				probe := keyGen.Draw(rt, "probeGE")
				got := cur.SeekGE(probe)
				lb := sort.Search(len(visible), func(i int) bool { return visible[i].k >= string(probe) })
				if lb == len(visible) {
					pos = -1
				} else {
					pos = lb
				}
				if got != (pos >= 0) {
					rt.Fatalf("SeekGE(%x) = %v, want %v (err=%v)", probe, got, pos >= 0, cur.Err())
				}
			case 6: // SeekLT
				probe := keyGen.Draw(rt, "probeLT")
				got := cur.SeekLT(probe)
				lb := sort.Search(len(visible), func(i int) bool { return visible[i].k >= string(probe) })
				if lb == 0 {
					pos = -1
				} else {
					pos = lb - 1
				}
				if got != (pos >= 0) {
					rt.Fatalf("SeekLT(%x) = %v, want %v (err=%v)", probe, got, pos >= 0, cur.Err())
				}
			case 7: // Next
				got := cur.Next()
				if pos >= 0 && pos+1 < len(visible) {
					pos++
				} else {
					pos = -1
				}
				if got != (pos >= 0) {
					rt.Fatalf("Next() = %v, want %v (err=%v)", got, pos >= 0, cur.Err())
				}
			case 8: // Prev
				got := cur.Prev()
				if pos > 0 {
					pos--
				} else {
					pos = -1
				}
				if got != (pos >= 0) {
					rt.Fatalf("Prev() = %v, want %v (err=%v)", got, pos >= 0, cur.Err())
				}
			case 9: // NextLogical
				got := cur.NextLogical()
				if pos >= 0 {
					curK := []byte(visible[pos].k)
					next := pos + 1
					if sfxW > 0 && len(curK) >= sfxW {
						for next < len(visible) && node.SameLogicalKey(curK, []byte(visible[next].k), sfxW) {
							next++
						}
					}
					if next < len(visible) {
						pos = next
					} else {
						pos = -1
					}
				}
				if got != (pos >= 0) {
					rt.Fatalf("NextLogical() = %v, want %v (err=%v)", got, pos >= 0, cur.Err())
				}
			}

			if cur.Err() != nil {
				rt.Fatalf("unexpected cursor error: %v", cur.Err())
			}
			if cur.Valid() != (pos >= 0) {
				rt.Fatalf("Valid() = %v, want %v", cur.Valid(), pos >= 0)
			}
			if pos < 0 {
				if cur.Key() != nil {
					rt.Fatalf("Key() = %x on invalid cursor", cur.Key())
				}
			} else {
				if string(cur.Key()) != visible[pos].k {
					rt.Fatalf("Key() = %x, want %x", cur.Key(), visible[pos].k)
				}
				val, err := cur.Value()
				if err != nil || string(val) != visible[pos].v {
					rt.Fatalf("Value() = (%q, %v), want %q", val, err, visible[pos].v)
				}
			}
		}
	})
}

func TestSetBoundsLeafSkipZeroAllocsAndErrorVerdicts(t *testing.T) {
	// 1. Sibling-leaf read pruning via branch minimal separators + zero-allocation warm scans.
	for _, lc := range allTreeLayouts() {
		t.Run("pruning-and-allocs/"+lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, Checksums: true, BufferFence: true, SpillDepth: 1}
			mp := newMemPager()
			wt := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
			// Build ~40 leaves across prefixes "p00/" .. "p39/".
			for p := 0; p < 40; p++ {
				for i := 0; i < 30; i++ {
					k := fmt.Appendf(nil, "p%02d/item-%04d", p, i)
					v := bytes.Repeat([]byte{'v'}, 64)
					if err := wt.Put(k, v); err != nil {
						t.Fatal(err)
					}
				}
			}
			mp.commitAll()

			cr := &countingReader{PageReader: mp}
			rd := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), cr)

			// Full unbounded scan touches >= 20 leaves (positive control).
			fullCur := rd.Cursor()
			fullCount := 0
			for ok := fullCur.First(); ok; ok = fullCur.Next() {
				fullCount++
			}
			fullReads := cr.runs
			if fullCount != 1200 || fullReads < 20 {
				t.Fatalf("fullCount=%d fullReads=%d, want 1200 and >= 20", fullCount, fullReads)
			}

			// Forward & reverse SetPrefix("p15/") scans touch only the root->leaf path + matching leaves,
			// never sweeping the 24+ trailing/leading leaves!
			cr.runs = 0
			cur := rd.Cursor()
			cur.SetPrefix([]byte("p15/"))
			n := 0
			for ok := cur.First(); ok; ok = cur.Next() {
				n++
			}
			if n != 30 || cur.Err() != nil {
				t.Fatalf("SetPrefix forward n=%d err=%v, want 30 nil", n, cur.Err())
			}
			if cr.runs > 8 {
				t.Fatalf("SetPrefix forward read %d pages (full=%d), expected O(depth) <= 8", cr.runs, fullReads)
			}

			cr.runs = 0
			n = 0
			for ok := cur.Last(); ok; ok = cur.Prev() {
				n++
			}
			if n != 30 || cur.Err() != nil {
				t.Fatalf("SetPrefix reverse n=%d err=%v, want 30 nil", n, cur.Err())
			}
			if cr.runs > 8 {
				t.Fatalf("SetPrefix reverse read %d pages (full=%d), expected O(depth) <= 8", cr.runs, fullReads)
			}

			// Empty bounds ([nil, "") and [k, k)) short-circuit at the root (<= 1 page read)
			// without descending to leaves.
			for _, eb := range [][2][]byte{{nil, {}}, {[]byte("p15/"), []byte("p15/")}} {
				cr.runs = 0
				cur.SetBounds(eb[0], eb[1])
				if cur.First() || cur.Last() || cur.SeekGE([]byte("p15/")) || cur.SeekLT([]byte("p15/")) || cur.Err() != nil {
					t.Fatalf("empty bounds [%x, %x) positioned or failed: err=%v", eb[0], eb[1], cur.Err())
				}
				// Root page was already verified above, or verified once per check (<= 4 root Frame lookups, never leaf descent).
				// Compare against a fresh countingReader on a fresh Tree handle to verify exact 1-page root check on First().
				crFresh := &countingReader{PageReader: mp}
				rdFresh := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), crFresh)
				cFresh := rdFresh.Cursor()
				cFresh.SetBounds(eb[0], eb[1])
				if cFresh.First() || cFresh.Err() != nil || crFresh.runs != 1 {
					t.Fatalf("empty bounds [%x, %x) First() runs=%d err=%v, want 1 root read and nil", eb[0], eb[1], crFresh.runs, cFresh.Err())
				}
			}

			// Out-of-bounds SeekGE(hi) and SeekLT(lo) also short-circuit at the root (1 page read) without leaf descent.
			for _, oob := range []struct {
				name string
				run  func(c *Cursor) bool
			}{
				{"SeekGE-at-hi", func(c *Cursor) bool { return c.SeekGE([]byte("p20/")) }},
				{"SeekLT-at-lo", func(c *Cursor) bool { return c.SeekLT([]byte("p15/")) }},
			} {
				crFresh := &countingReader{PageReader: mp}
				rdFresh := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), crFresh)
				cFresh := rdFresh.Cursor()
				cFresh.SetBounds([]byte("p15/"), []byte("p20/"))
				if oob.run(cFresh) || cFresh.Err() != nil || crFresh.runs != 1 {
					t.Fatalf("%s runs=%d err=%v, want 1 root read and nil", oob.name, crFresh.runs, cFresh.Err())
				}
			}

			// Warm pooled cursor reuse: Reset + SetPrefix + First/Next and SetBounds + Last/Prev
			// must allocate 0 B/op and 0 allocs/op.
			pfx := []byte("p15/")
			lo, hi := []byte("p15/item-0005"), []byte("p15/item-0025")
			allocs := testing.AllocsPerRun(50, func() {
				cur.Reset(rd)
				cur.SetPrefix(pfx)
				for ok := cur.First(); ok; ok = cur.Next() {
					_ = cur.Key()
				}
				cur.SetBounds(lo, hi)
				for ok := cur.Last(); ok; ok = cur.Prev() {
					_ = cur.Key()
				}
			})
			if allocs != 0 {
				t.Fatalf("warm SetPrefix/SetBounds allocs = %v, want 0", allocs)
			}

			// Direct Reset(rd) without ReleasePages must clear active bounds completely.
			cur.SetPrefix(pfx)
			cur.Reset(rd)
			resetCount := 0
			for ok := cur.First(); ok; ok = cur.Next() {
				resetCount++
			}
			if resetCount != fullCount || cur.Err() != nil {
				t.Fatalf("after Reset(rd): count=%d err=%v, want %d nil", resetCount, cur.Err(), fullCount)
			}
		})
	}

	// 2. Corrupt root page surfaces ErrCorrupt even on empty bounds or out-of-bounds seeks
	// (paired with healthy positive control returning false, nil), and invalidated/failed cursors
	// preserve sticky errors across SetBounds / SetPrefix.
	for _, lc := range allTreeLayouts() {
		t.Run("verdicts-and-sticky-errors/"+lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 8, Checksums: true}
			mp := newMemPager()
			wt := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
			for i := 0; i < 60; i++ {
				if err := wt.Put(fmt.Appendf(nil, "k/%04d", i), []byte("val")); err != nil {
					t.Fatal(err)
				}
			}
			// Sticky ErrCursorInvalidated after Put must not be cleared by SetBounds or SetPrefix.
			invCur := wt.Cursor()
			invCur.SetPrefix([]byte("k/"))
			if !invCur.First() {
				t.Fatal("expected valid First before mutation")
			}
			if err := wt.Put([]byte("k/9999"), []byte("val")); err != nil {
				t.Fatal(err)
			}
			invCur.SetBounds([]byte("k/0000"), []byte("k/0010"))
			if invCur.Valid() || !errors.Is(invCur.Err(), ErrCursorInvalidated) || invCur.First() {
				t.Fatalf("SetBounds after mutation: valid=%v err=%v", invCur.Valid(), invCur.Err())
			}
			invCur.SetPrefix([]byte("k/"))
			if invCur.Valid() || !errors.Is(invCur.Err(), ErrCursorInvalidated) || invCur.First() {
				t.Fatalf("SetPrefix after mutation: valid=%v err=%v", invCur.Valid(), invCur.Err())
			}

			// A never-bounded cursor invalidated by Put must refuse SetBounds/SetPrefix
			// before allocating keyBounds or copying caller slices.
			deadCur := wt.Cursor()
			if err := wt.Put([]byte("k/9998"), []byte("val")); err != nil {
				t.Fatal(err)
			}
			deadCur.SetBounds([]byte("k/0000"), []byte("k/0010"))
			if deadCur.bounds != nil || deadCur.boundsOn || !errors.Is(deadCur.Err(), ErrCursorInvalidated) {
				t.Fatalf("dead cursor allocated bounds=%v boundsOn=%v err=%v", deadCur.bounds, deadCur.boundsOn, deadCur.Err())
			}

			// Sticky SetSuffixBounds error must not be cleared by SetBounds or SetPrefix.
			mp.commitAll()
			rdClean := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), mp)
			sfxErrCur := rdClean.Cursor()
			sfxErrCur.SetSuffixBounds([]byte{1, 2, 3, 4}, nil) // SuffixWidth == 0 -> fails
			wantErr := sfxErrCur.Err()
			if wantErr == nil {
				t.Fatal("expected SetSuffixBounds on SuffixWidth=0 to fail")
			}
			sfxErrCur.SetPrefix([]byte("k/"))
			if sfxErrCur.Err() != wantErr || sfxErrCur.First() {
				t.Fatalf("SetPrefix cleared sticky error: got %v, want %v", sfxErrCur.Err(), wantErr)
			}
			sfxErrCur.SetBounds(nil, nil)
			if sfxErrCur.Err() != wantErr || sfxErrCur.First() {
				t.Fatalf("SetBounds(nil,nil) cleared sticky error: got %v, want %v", sfxErrCur.Err(), wantErr)
			}

			// Positive control before root corruption: empty bounds & out-of-range seeks return (false, nil).
			posCur := rdClean.Cursor()
			posCur.SetBounds([]byte("z"), []byte("a"))
			if posCur.First() || posCur.Last() || posCur.SeekGE([]byte("k")) || posCur.SeekLT([]byte("k")) || posCur.Err() != nil {
				t.Fatalf("clean empty bounds failed: err=%v", posCur.Err())
			}
			posCur.SetBounds([]byte("k/0010"), []byte("k/0020"))
			if posCur.SeekGE([]byte("k/0020")) || posCur.SeekLT([]byte("k/0010")) || posCur.SeekLT(nil) || posCur.Err() != nil {
				t.Fatalf("clean out-of-bounds seeks failed: err=%v", posCur.Err())
			}

			// Corrupt root page: empty bounds & out-of-range seeks MUST surface ErrCorrupt!
			mp.Run(wt.Root(), 1)[0] ^= 0xff
			for _, check := range []struct {
				name string
				run  func(c *Cursor) bool
			}{
				{"empty-First", func(c *Cursor) bool { c.SetBounds([]byte("z"), []byte("a")); return c.First() }},
				{"empty-Last", func(c *Cursor) bool { c.SetBounds(nil, []byte{}); return c.Last() }},
				{"empty-SeekGE", func(c *Cursor) bool { c.SetBounds([]byte("b"), []byte("b")); return c.SeekGE([]byte("b")) }},
				{"empty-SeekLT", func(c *Cursor) bool { c.SetBounds([]byte("z"), []byte("a")); return c.SeekLT([]byte("m")) }},
				{"ge-past-hi", func(c *Cursor) bool {
					c.SetBounds([]byte("k/0010"), []byte("k/0020"))
					return c.SeekGE([]byte("k/0020"))
				}},
				{"lt-at-lo", func(c *Cursor) bool {
					c.SetBounds([]byte("k/0010"), []byte("k/0020"))
					return c.SeekLT([]byte("k/0010"))
				}},
				{"lt-nil", func(c *Cursor) bool {
					c.SetBounds([]byte("k/0010"), []byte("k/0020"))
					return c.SeekLT(nil)
				}},
			} {
				badRD := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), mp)
				c := badRD.Cursor()
				if check.run(c) || !errors.Is(c.Err(), ErrCorrupt) {
					t.Fatalf("%s on corrupt root: err=%v, want ErrCorrupt", check.name, c.Err())
				}
			}
		})
	}

	// 3. Corrupt unchecksummed intra-group key disorder under SetBounds + NextLogical / SeekLT
	// must fail closed with ErrCorrupt (never wrapping c.plainWin to -1 or regressing key order).
	t.Run("unchecksummed-intra-group-disorder", func(t *testing.T) {
		mk := func(p string, s byte) []byte {
			b := make([]byte, len(p)+8)
			copy(b, p)
			b[len(b)-1] = s
			return b
		}
		// Group 0 (5 entries): "aaaaaaaa" versions 1..5.
		// Group 1 (5 entries): [0..2] "aaaaaaaa" versions 6..8 (>= hi=\x05),
		// [3] "aaaaaaab" version 1 (rotted to "aaaaaaa0" version 1, < hi and < logBuf),
		// [4] "aaaaaaac" version 9 (>= hi).
		mp2 := newMemPager()
		cfg5 := node.Config{PageSize: 4096, GroupTarget: 5, SuffixWidth: 8, Checksums: false}
		wt5 := NewWriter(cfg5, node.LeafInterleaved{}, node.BranchPlain{}, 0, mp2, nil)
		for s := byte(1); s <= 5; s++ {
			if err := wt5.Put(mk("aaaaaaaa", s), []byte("v")); err != nil {
				t.Fatal(err)
			}
		}
		for _, k := range [][]byte{
			mk("aaaaaaaa", 6),
			mk("aaaaaaaa", 7),
			mk("aaaaaaaa", 8),
			mk("aaaaaaab", 1),
			mk("aaaaaaac", 9),
		} {
			if err := wt5.Put(k, []byte("v")); err != nil {
				t.Fatal(err)
			}
		}
		mp2.commitAll()

		// Positive control before rot: SetBounds(nil, mk("aaaaaaaa", 5)) visits only versions 1..4, then NextLogical exhausts cleanly.
		rdClean := NewReader(cfg5, node.LeafInterleaved{}, node.BranchPlain{}, wt5.Root(), mp2)
		cPos := rdClean.Cursor()
		cPos.SetBounds(nil, mk("aaaaaaaa", 5))
		if !cPos.First() || cPos.NextLogical() || cPos.Err() != nil {
			t.Fatalf("clean positive control failed: valid=%v err=%v", cPos.Valid(), cPos.Err())
		}

		// Corrupt Group 1 entry 3 ("aaaaaaab" -> "aaaaaaa0") in place on the unchecksummed leaf.
		raw := mp2.Run(wt5.Root(), 1)
		idx := bytes.Index(raw, []byte("aaaaaaab"))
		if idx < 0 {
			idx = bytes.Index(raw, []byte{'b', 0, 0, 0, 0, 0, 0, 0, 1})
			if idx < 0 {
				t.Fatal("failed to locate Group 1 entry 3 delta suffix in leaf")
			}
			raw[idx] = '0'
		} else {
			raw[idx+7] = '0'
		}

		rdBad := NewReader(cfg5, node.LeafInterleaved{}, node.BranchPlain{}, wt5.Root(), mp2)
		cBad := rdBad.Cursor()
		cBad.SetBounds(nil, mk("aaaaaaaa", 5))
		if !cBad.First() {
			t.Fatalf("First failed: %v", cBad.Err())
		}
		if cBad.NextLogical() || !errors.Is(cBad.Err(), ErrCorrupt) {
			t.Fatalf("NextLogical over disordered bounded group: valid=%v key=%x plainWin=%d err=%v, want ErrCorrupt",
				cBad.Valid(), cBad.Key(), cBad.plainWin, cBad.Err())
		}
		if cBad.Prev() || cBad.Valid() {
			t.Fatalf("Prev() succeeded after corrupt disorder: key=%x", cBad.Key())
		}
	})
}
