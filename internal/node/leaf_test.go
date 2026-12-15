package node

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/zeebo/xxh3"
)

// boundRegion extracts key's bound region — the suffix's leading
// min(W, 8) bytes, left-aligned and zero-padded to 8 bytes — into dst.
// ok is false when the key carries no suffix.
func boundRegion(c *Config, key []byte, dst *[boundLen]byte) (ok bool) {
	w := c.SuffixWidth
	if w == 0 || len(key) < w {
		return false
	}
	*dst = [boundLen]byte{}
	copy(dst[:], key[len(key)-w:])
	return true
}

// segVregEnd is the end of the value region: the RestartMeta base.
func segVregEnd(c *Config, p []byte) int {
	ce := c.contentEnd()
	pref := int(le.Uint16(p[ce-segPrefixLenSize:]))
	return ce - segPrefixLenSize - pref - segRestartEntrySize*pageRestarts(p)
}

// TestLeafRoundTrip pins every layout against the oracle: what Build
// consumed, DecodeAll returns verbatim and in order; every consumed key
// Searches to its value; mutated and out-of-range keys miss. Runs at both
// the production group target and the dense test target.
func TestLeafRoundTrip(t *testing.T) {
	for _, l := range leafLayouts() {
		for _, c := range corpora() {
			for _, gt := range []int{6, 16} {
				cfg := testConfig(c.SuffixWidth)
				cfg.GroupTarget = gt
				t.Run(leafName(l)+"/"+c.Name+"/gt"+string(rune('0'+gt/10))+string(rune('0'+gt%10)), func(t *testing.T) {
					if err := cfg.Validate(); err != nil {
						t.Fatal(err)
					}
					page := make([]byte, cfg.PageSize)
					n := l.Build(cfg, page, c.Entries)
					if n < 2*cfg.GroupTarget {
						t.Fatalf("only %d entries fit; need at least two groups to exercise phase 1", n)
					}
					if page[0] != l.Type() {
						t.Fatalf("page type byte %#x, want %#x", page[0], l.Type())
					}
					var got []Entry
					var kb []byte
					decodeAll(l, cfg, page, &kb, func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef) {
						got = append(got, Entry{Key: bytes.Clone(k), Val: bytes.Clone(v)})
					})
					if len(got) != n {
						t.Fatalf("DecodeAll returned %d entries, Build consumed %d", len(got), n)
					}
					for i, e := range c.Entries[:n] {
						if !bytes.Equal(got[i].Key, e.Key) {
							t.Fatalf("entry %d key mismatch: got %x want %x", i, got[i].Key, e.Key)
						}
						if !bytes.Equal(got[i].Val, e.Val) {
							t.Fatalf("entry %d value mismatch (key %x): got %d bytes want %d",
								i, e.Key, len(got[i].Val), len(e.Val))
						}
					}
					for i, e := range c.Entries[:n] {
						v, _, ok := search(l, cfg, page, e.Key, &kb, nil)
						if !ok {
							t.Fatalf("Search missed present key %d: %x", i, e.Key)
						}
						if !bytes.Equal(v, e.Val) {
							t.Fatalf("Search key %d wrong value: got %d bytes want %d", i, len(v), len(e.Val))
						}
					}
					// Miss shapes: last-byte flip, mid-key divergence, strict
					// prefix of a resident key, resident key plus a suffix.
					for i, e := range c.Entries[:n] {
						probes := [][]byte{}
						m := bytes.Clone(e.Key)
						m[len(m)-1] ^= 0xa5
						probes = append(probes, m)
						m2 := bytes.Clone(e.Key)
						m2[len(m2)/2] ^= 0x5a
						probes = append(probes, m2)
						if len(e.Key) > 4 {
							probes = append(probes, e.Key[:len(e.Key)-3])
						}
						probes = append(probes, append(bytes.Clone(e.Key), 0x00))
						for _, p := range probes {
							if present(c.Entries[:n], p) {
								continue
							}
							if _, _, ok := search(l, cfg, page, p, &kb, nil); ok {
								t.Fatalf("Search hit absent key (probe from entry %d): %x", i, p)
							}
						}
					}
					if _, _, ok := search(l, cfg, page, []byte{0x00}, &kb, nil); ok && !bytes.Equal(c.Entries[0].Key, []byte{0x00}) {
						t.Fatal("Search hit before first key")
					}
					if _, _, ok := search(l, cfg, page, bytes.Repeat([]byte{0xff}, 40), &kb, nil); ok {
						t.Fatal("Search hit past last key")
					}
				})
			}
		}
	}
}

func present(es []Entry, k []byte) bool {
	for _, e := range es {
		if bytes.Equal(e.Key, k) {
			return true
		}
	}
	return false
}

// TestLeafSplice drives random delete/insert sequences against a model
// slice, verifying the full page decodes to the model after every
// operation. The page is built from alternating corpus entries so the
// withheld half inserts everywhere — group heads, group middles, before
// the first key, after the last.
func TestLeafSplice(t *testing.T) {
	for _, l := range leafLayouts() {
		for _, c := range corpora() {
			cfg := testConfig(c.SuffixWidth)
			t.Run(leafName(l)+"/"+c.Name, func(t *testing.T) {
				var half, pool []Entry
				for i, e := range c.Entries {
					if i%2 == 1 {
						half = append(half, e)
					} else {
						pool = append(pool, e)
					}
				}
				page := make([]byte, cfg.PageSize)
				n := l.Build(cfg, page, half)
				if n < 2*cfg.GroupTarget {
					t.Fatalf("only %d entries fit", n)
				}
				model := slices.Clone(half[:n])
				// Only pool keys inside the page's key range stay
				// splice-relevant; keys beyond the last resident key would
				// belong to the next page in a real tree but are legal here.
				maxKey := model[len(model)-1].Key
				pool = slices.DeleteFunc(slices.Clone(pool), func(e Entry) bool {
					return bytes.Compare(e.Key, maxKey) > 0
				})
				// Shuffled insert order: ascending consumption is a
				// sequential-insert bias and reaches the below-first-key
				// (group-head) path at most once, at op 0.
				pr := rnd(17)
				pr.Shuffle(len(pool), func(i, j int) { pool[i], pool[j] = pool[j], pool[i] })
				var sc Scratch
				// Slack so inserts don't spuriously fail on a brim-full page.
				for i := 0; i < 6; i++ {
					victim := model[len(model)/2]
					if _, ok := del(l, cfg, page, &sc, victim.Key, nil); !ok {
						t.Fatalf("slack delete failed for %x", victim.Key)
					}
					model = slices.DeleteFunc(model, func(e Entry) bool {
						return bytes.Equal(e.Key, victim.Key)
					})
				}
				verifyLeaf(t, cfg, l, page, model, -1)

				r := rnd(42)
				for op := 0; op < 400; op++ {
					if r.IntN(2) == 0 && len(model) > 2*cfg.GroupTarget {
						i := r.IntN(len(model))
						k := model[i].Key
						if _, ok := del(l, cfg, page, &sc, k, nil); !ok {
							t.Fatalf("op %d: delete of resident key failed: %x", op, k)
						}
						model = slices.Delete(model, i, i+1)
					} else if len(pool) > 0 {
						e := pool[0]
						pool = pool[1:]
						if insert(l, cfg, page, &sc, e, nil) {
							i, _ := slices.BinarySearchFunc(model, e, func(a, b Entry) int {
								return bytes.Compare(a.Key, b.Key)
							})
							model = slices.Insert(model, i, e)
						} else {
							verifyLeaf(t, cfg, l, page, model, op) // failed insert must leave the page intact
						}
					}
					verifyLeaf(t, cfg, l, page, model, op)
				}
			})
		}
	}
}

func verifyLeaf(t *testing.T, cfg *Config, l leaf, page []byte, model []Entry, op int) {
	t.Helper()
	var got []Entry
	var kb []byte
	decodeAll(l, cfg, page, &kb, func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef) {
		got = append(got, Entry{Key: bytes.Clone(k), Val: bytes.Clone(v)})
	})
	if len(got) != len(model) {
		t.Fatalf("op %d: page has %d entries, model %d", op, len(got), len(model))
	}
	for i := range model {
		if !bytes.Equal(got[i].Key, model[i].Key) {
			t.Fatalf("op %d: entry %d key = %x, want %x", op, i, got[i].Key, model[i].Key)
		}
		if !bytes.Equal(got[i].Val, model[i].Val) {
			t.Fatalf("op %d: entry %d (key %x) value mismatch: %d bytes, want %d",
				op, i, model[i].Key, len(got[i].Val), len(model[i].Val))
		}
	}
	if pageCount(page) != len(model) {
		t.Fatalf("op %d: header count %d, model %d", op, pageCount(page), len(model))
	}
	auditLeaf(t, cfg, l, page, model, op)
}

// auditLeaf recomputes structural invariants from an independent walk:
// group counts sum to the header count, groups pack contiguously from the
// content start, the walked data end matches the DataEnd header, and
// (segregated) the stored value-region base matches the model's total
// value bytes.
func auditLeaf(t *testing.T, cfg *Config, l leaf, page []byte, model []Entry, op int) {
	t.Helper()
	nR := pageRestarts(page)
	_, isSeg := l.(LeafSegregated)
	var segLim, segHeads, segPref int
	if isSeg {
		var ok bool
		nR, segPref, segLim, segHeads, _, ok = segLeafTable(cfg, page)
		if !ok {
			t.Fatalf("op %d: segLeafTable failed", op)
		}
	}
	getOff := func(j int) int {
		if isSeg {
			return segRestartOff(page, segLim, j)
		}
		return restartOff(cfg, page, j)
	}
	getCnt := func(j int) int {
		if isSeg {
			return segRestartCnt(page, segLim, j)
		}
		return restartCnt(cfg, page, j)
	}
	sum := 0
	for j := 0; j < nR; j++ {
		sum += getCnt(j)
	}
	if sum != len(model) {
		t.Fatalf("op %d: group counts sum to %d, model has %d", op, sum, len(model))
	}
	end := cfg.contentStart()
	for j := 0; j < nR; j++ {
		off := getOff(j)
		if off != end {
			t.Fatalf("op %d: group %d starts at %d, walk expected %d", op, j, off, end)
		}
		cnt := getCnt(j)
		kl := int(le.Uint16(page[off+1:]))
		switch l.(type) {
		case LeafSegregated:
			if got, want := getHead4At(page[segHeads:], j), head4(page[off+5:off+5+kl]); got != want {
				t.Fatalf("op %d: RestartHeads[%d] = %#08x, want %#08x (p=%d)", op, j, got, want, segPref)
			}
			end = off + 5 + kl
			for i := 1; i < cnt; i++ {
				end += 7 + int(le.Uint16(page[end+3:]))
			}
		case LeafInterleaved:
			end = off + 7 + kl + int(le.Uint32(page[off+3:]))
			for i := 1; i < cnt; i++ {
				end += 9 + int(le.Uint16(page[end+3:])) + int(le.Uint32(page[end+5:]))
			}
		}
	}
	if de := pageDataEnd(page); de != end {
		t.Fatalf("op %d: DataEnd header %d, walked %d", op, de, end)
	}
	wantExts := 0
	for _, e := range model {
		wantExts += b2i(e.KeyExt != nil) + b2i(e.ValExt != nil)
	}
	if got := ExtentCount(page); got != wantExts {
		t.Fatalf("op %d: ExtentCount header %d, model implies %d", op, got, wantExts)
	}
	if isSeg {
		total := 0
		for _, e := range model {
			total += len(e.Val)
		}
		want := segVregEnd(cfg, page) - total
		if len(model) == 0 {
			want = 0
		}
		if vbase(page) != want {
			t.Fatalf("op %d: vbase header %d, model implies %d", op, vbase(page), want)
		}
	}
}

// TestLeafEmptyPageInsert pins the fresh-root path: the first insert into
// a zeroed page initializes it, and a following insert lands beside it.
func TestLeafEmptyPageInsert(t *testing.T) {
	for _, l := range leafLayouts() {
		cfg := testConfig(0)
		t.Run(leafName(l), func(t *testing.T) {
			page := make([]byte, cfg.PageSize)
			var sc Scratch
			if !insert(l, cfg, page, &sc, Entry{Key: []byte("bb"), Val: []byte("v1")}, nil) {
				t.Fatal("first insert into empty page failed")
			}
			if !insert(l, cfg, page, &sc, Entry{Key: []byte("aa"), Val: []byte("v0")}, nil) {
				t.Fatal("second insert (below first key) failed")
			}
			var kb []byte
			var keys []string
			decodeAll(l, cfg, page, &kb, func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef) { keys = append(keys, string(k)) })
			if len(keys) != 2 || keys[0] != "aa" || keys[1] != "bb" {
				t.Fatalf("page decodes to %v, want [aa bb]", keys)
			}
			if _, ok := del(l, cfg, page, &sc, []byte("zz"), nil); ok {
				t.Fatal("delete of absent key reported success")
			}
		})
	}
}

// TestSuffixBoundsConservative: under random splice churn the maintained
// per-page bounds always cover the exact bounds recomputed from the
// resident set; a rebuild restores exactness. Bounds are byte-order
// min/max over each suffix's bound region — raw bytes, never interpreted.
func TestSuffixBoundsConservative(t *testing.T) {
	c := hlcCorpus(3000)
	for _, l := range leafLayouts() {
		cfg := testConfig(c.SuffixWidth)
		t.Run(leafName(l), func(t *testing.T) {
			var half, pool []Entry
			for i, e := range c.Entries {
				if i%2 == 0 {
					half = append(half, e)
				} else {
					pool = append(pool, e)
				}
			}
			page := make([]byte, cfg.PageSize)
			n := l.Build(cfg, page, half)
			if n < 2*cfg.GroupTarget {
				t.Fatalf("only %d entries fit", n)
			}
			resident := slices.Clone(half[:n])
			checkExact(t, cfg, page, resident, "build")
			maxKey := resident[len(resident)-1].Key
			pool = slices.DeleteFunc(slices.Clone(pool), func(e Entry) bool {
				return bytes.Compare(e.Key, maxKey) > 0
			})
			var sc Scratch
			for i := 0; i < 6; i++ {
				v := resident[len(resident)-1]
				if _, ok := del(l, cfg, page, &sc, v.Key, nil); !ok {
					t.Fatal("slack delete failed")
				}
				resident = resident[:len(resident)-1]
			}
			r := rnd(77)
			inserts := 0
			for op := 0; op < 300; op++ {
				if r.IntN(2) == 0 && len(resident) > cfg.GroupTarget {
					i := r.IntN(len(resident))
					pmn, pmx := SuffixBounds(cfg, page)
					if _, ok := del(l, cfg, page, &sc, resident[i].Key, nil); !ok {
						t.Fatalf("op %d: delete failed", op)
					}
					resident = slices.Delete(resident, i, i+1)
					// Deletes never narrow in place: the bounds stay as-is.
					if mn, mx := SuffixBounds(cfg, page); mn != pmn || mx != pmx {
						t.Fatalf("op %d: a delete narrowed the bounds in place: [%x,%x] -> [%x,%x]",
							op, pmn, pmx, mn, mx)
					}
				} else if len(pool) > 0 {
					e := pool[0]
					pool = pool[1:]
					if insert(l, cfg, page, &sc, e, nil) {
						resident = append(resident, e)
						inserts++
					}
				}
				mn, mx := SuffixBounds(cfg, page)
				emn, emx := exactBounds(cfg, resident)
				if lessBytes(emn[:], mn[:]) || lessBytes(mx[:], emx[:]) {
					t.Fatalf("op %d: bounds [%x,%x] fail to cover exact [%x,%x]",
						op, mn, mx, emn, emx)
				}
			}
			if inserts < 25 {
				t.Fatalf("insert path under-exercised: %d inserts", inserts)
			}
			// Rebuild restores exactness (the copy-on-write rewrite path).
			sorted := slices.Clone(resident)
			slices.SortFunc(sorted, func(a, b Entry) int { return bytes.Compare(a.Key, b.Key) })
			page2 := make([]byte, cfg.PageSize)
			if m := l.Build(cfg, page2, sorted); m != len(sorted) {
				t.Fatalf("rebuild lost entries: %d of %d", m, len(sorted))
			}
			checkExact(t, cfg, page2, sorted, "rebuild")
		})
	}
}

func lessBytes(a, b []byte) bool {
	for i := range a {
		if a[i] != b[i] {
			return a[i] < b[i]
		}
	}
	return false
}

func exactBounds(cfg *Config, es []Entry) (mn, mx [boundLen]byte) {
	for i := range mn {
		mn[i] = 0xff
	}
	var reg [boundLen]byte
	for _, e := range es {
		if boundRegion(cfg, e.Key, &reg) {
			if lessBytes(reg[:], mn[:]) {
				mn = reg
			}
			if lessBytes(mx[:], reg[:]) {
				mx = reg
			}
		}
	}
	return mn, mx
}

func checkExact(t *testing.T, cfg *Config, page []byte, es []Entry, stage string) {
	t.Helper()
	mn, mx := SuffixBounds(cfg, page)
	emn, emx := exactBounds(cfg, es)
	if mn != emn || mx != emx {
		t.Fatalf("%s: bounds [%x,%x] differ from exact [%x,%x]", stage, mn, mx, emn, emx)
	}
}

// TestLeafGoldenEncoding pins the wire forms field by field on a tiny
// deterministic page: flags byte, field widths, and field order per the
// file-format spec's entry tables.
func TestLeafGoldenEncoding(t *testing.T) {
	es := []Entry{
		{Key: []byte("apple"), Val: []byte("V1")},
		{Key: []byte("apricot"), Val: []byte("V02")},
		{Key: []byte("banana"), Val: []byte("V003")},
	}
	cfg := &Config{PageSize: 4096, GroupTarget: 2, Checksums: true}

	t.Run("interleaved", func(t *testing.T) {
		l := LeafInterleaved{}
		page := make([]byte, cfg.PageSize)
		if n := l.Build(cfg, page, es); n != 3 {
			t.Fatalf("built %d entries, want 3", n)
		}
		if page[0] != PageLeafInterleaved {
			t.Fatalf("type byte %#x", page[0])
		}
		off := cfg.contentStart()
		// Restart: [1][KL=5][VL=2]["apple"]["V1"]
		if page[off] != 1 || le.Uint16(page[off+1:]) != 5 || le.Uint32(page[off+3:]) != 2 {
			t.Fatalf("restart header wrong: % x", page[off:off+7])
		}
		if string(page[off+7:off+12]) != "apple" || string(page[off+12:off+14]) != "V1" {
			t.Fatalf("restart bytes wrong: % x", page[off:off+14])
		}
		// Delta: shared("ap")=2 uns="ricot" [0][S=2][U=5][VL=3]["ricot"]["V02"]
		d := off + 14
		if page[d] != 0 || le.Uint16(page[d+1:]) != 2 || le.Uint16(page[d+3:]) != 5 || le.Uint32(page[d+5:]) != 3 {
			t.Fatalf("delta header wrong: % x", page[d:d+9])
		}
		if string(page[d+9:d+14]) != "ricot" || string(page[d+14:d+17]) != "V02" {
			t.Fatalf("delta bytes wrong: % x", page[d:d+17])
		}
		// Third entry opens group 2 as a restart.
		if pageRestarts(page) != 2 {
			t.Fatalf("restarts = %d, want 2", pageRestarts(page))
		}
	})

	t.Run("segregated", func(t *testing.T) {
		l := LeafSegregated{}
		page := make([]byte, cfg.PageSize)
		if n := l.Build(cfg, page, es); n != 3 {
			t.Fatalf("built %d entries, want 3", n)
		}
		if page[0] != PageLeafSegregated {
			t.Fatalf("type byte %#x", page[0])
		}
		off := cfg.contentStart()
		vb := vbase(page)
		// Values pack in entry order ending at the restart-table base.
		if got := string(page[vb : vb+9]); got != "V1V02V003" {
			t.Fatalf("value region = %q", got)
		}
		if segVregEnd(cfg, page) != vb+9 {
			t.Fatalf("value region end %d, vbase %d + 9 bytes", segVregEnd(cfg, page), vb)
		}
		// Restart: [1][KL=5][VOff][key]
		if page[off] != 1 || le.Uint16(page[off+1:]) != 5 {
			t.Fatalf("restart header wrong: % x", page[off:off+5])
		}
		if int(le.Uint16(page[off+3:])) != vb {
			t.Fatalf("restart VOff %d, want vbase %d", le.Uint16(page[off+3:]), vb)
		}
		if string(page[off+5:off+10]) != "apple" {
			t.Fatalf("restart key wrong")
		}
		// Delta: [0][S=2][U=5][VOff=vb+2]["ricot"]
		d := off + 10
		if page[d] != 0 || le.Uint16(page[d+1:]) != 2 || le.Uint16(page[d+3:]) != 5 {
			t.Fatalf("delta header wrong: % x", page[d:d+7])
		}
		if int(le.Uint16(page[d+5:])) != vb+2 {
			t.Fatalf("delta VOff %d, want %d", le.Uint16(page[d+5:]), vb+2)
		}
		nR, p, lim, headsBase, _, ok := segLeafTable(cfg, page)
		if !ok || nR != 2 || p != 0 {
			t.Fatalf("segLeafTable = (nR=%d, p=%d, ok=%v), want (2, 0, true)", nR, p, ok)
		}
		if segRestartOff(page, lim, 0) != off || segRestartCnt(page, lim, 0) != 2 {
			t.Fatalf("RestartMeta[0] wrong")
		}
		if getHead4At(page[headsBase:], 0) != head4([]byte("apple")) || getHead4At(page[headsBase:], 1) != head4([]byte("banana")) {
			t.Fatalf("RestartHeads wrong: %#08x %#08x", getHead4At(page[headsBase:], 0), getHead4At(page[headsBase:], 1))
		}
	})

	t.Run("segregated-with-prefix", func(t *testing.T) {
		l := LeafSegregated{}
		pes := []Entry{
			{Key: []byte("com.example.aa"), Val: []byte("1")},
			{Key: []byte("com.example.ab"), Val: []byte("22")},
			{Key: []byte("com.example.zz"), Val: []byte("333")},
		}
		page := make([]byte, cfg.PageSize)
		if n := l.Build(cfg, page, pes); n != 3 {
			t.Fatalf("built %d entries, want 3", n)
		}
		nR, p, _, headsBase, prefixBase, ok := segLeafTable(cfg, page)
		if !ok || nR != 2 || p != len("com.example.") {
			t.Fatalf("segLeafTable = (nR=%d, p=%d, ok=%v), want (2, %d, true)", nR, p, ok, len("com.example."))
		}
		if got := string(page[prefixBase : prefixBase+p]); got != "com.example." {
			t.Fatalf("SharedPrefix = %q, want %q", got, "com.example.")
		}
		off := cfg.contentStart()
		// Restart 0 stores post-prefix "aa" (KL=2); delta stores S=1 ("a"), U=1 ("b").
		if le.Uint16(page[off+1:]) != 2 || string(page[off+5:off+7]) != "aa" {
			t.Fatalf("restart 0 suffix wrong: kl=%d key=%q", le.Uint16(page[off+1:]), page[off+5:off+7])
		}
		d := off + 7
		if le.Uint16(page[d+1:]) != 1 || le.Uint16(page[d+3:]) != 1 || page[d+7] != 'b' {
			t.Fatalf("delta 1 wrong: s=%d u=%d b=%q", le.Uint16(page[d+1:]), le.Uint16(page[d+3:]), page[d+7])
		}
		if getHead4At(page[headsBase:], 0) != head4([]byte("aa")) || getHead4At(page[headsBase:], 1) != head4([]byte("zz")) {
			t.Fatalf("RestartHeads = (%#08x, %#08x), want (%#08x, %#08x)",
				getHead4At(page[headsBase:], 0), getHead4At(page[headsBase:], 1),
				head4([]byte("aa")), head4([]byte("zz")))
		}
		if err := l.Validate(cfg, page); err != nil {
			t.Fatalf("Validate: %v", err)
		}
	})
}

// FuzzLeafSplice drives both layouts through an op stream decoded from the
// fuzz input against a model map, checking Search and full decode after
// every mutation.
func FuzzLeafSplice(f *testing.F) {
	f.Add([]byte{0x01, 0x42, 0x03, 0x80, 0x11, 0x22})
	f.Add([]byte{0xff, 0x00, 0xaa, 0x55, 0x10, 0x20, 0x30, 0x40, 0x50})
	// Consecutive zero-length values (a%29 == 0) inserted and deleted out
	// of order so segregated VOff maintenance must select adjusted entries
	// strictly by entry index rather than byte-offset comparison.
	f.Add([]byte{
		0x00, 0, 0x03, 0x00, 0, 0x01, 0x00, 0, 0x05, 0x00, 0, 0x02,
		0x00, 29, 0x04, 0x01, 0, 0x02, 0x00, 0, 0x00, 0x01, 0, 0x03,
	})
	f.Fuzz(func(t *testing.T, data []byte) {
		for _, l := range leafLayouts() {
			cfg := testConfig(0)
			page := make([]byte, cfg.PageSize)
			l.Build(cfg, page, nil)
			var sc Scratch
			model := map[string][]byte{}
			for i := 0; i+2 < len(data); i += 3 {
				op, a, b := data[i], data[i+1], data[i+2]
				key := []byte{a & 0x3f, b}
				switch {
				case op&1 == 0:
					val := bytes.Repeat([]byte{b}, int(a%29))
					if _, dup := model[string(key)]; dup {
						continue
					}
					if insert(l, cfg, page, &sc, Entry{Key: key, Val: val}, nil) {
						model[string(key)] = val
					}
				default:
					_, ok := del(l, cfg, page, &sc, key, nil)
					_, had := model[string(key)]
					if ok != had {
						t.Fatalf("%s: delete(%x) = %v, model had %v", leafName(l), key, ok, had)
					}
					delete(model, string(key))
				}
			}
			if v, ok := l.(interface{ Validate(*Config, []byte) error }); ok {
				if err := v.Validate(cfg, page); err != nil {
					t.Fatalf("%s: Validate after splice stream: %v", leafName(l), err)
				}
			}
			var kb []byte
			seen := 0
			var prev []byte
			decodeAll(l, cfg, page, &kb, func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef) {
				if prev != nil && bytes.Compare(prev, k) >= 0 {
					t.Fatalf("%s: decode order violation", leafName(l))
				}
				want, ok := model[string(k)]
				if !ok || !bytes.Equal(want, v) {
					t.Fatalf("%s: decoded entry %x not in model or wrong value", leafName(l), k)
				}
				prev = bytes.Clone(k)
				seen++
			})
			if seen != len(model) {
				t.Fatalf("%s: decoded %d entries, model has %d", leafName(l), seen, len(model))
			}
			for k, v := range model {
				got, _, ok := search(l, cfg, page, []byte(k), &kb, nil)
				if !ok || !bytes.Equal(got, v) {
					t.Fatalf("%s: search(%x) missed or wrong", leafName(l), k)
				}
			}
		}
	})
}

// TestRestartTableGolden pins the restart table's wire layout against
// literal bytes: 4-byte records (Offset u16, Count u8, reserved 0 u8)
// growing downward from contentEnd on interleaved leaves (0x01), and
// ascending RestartMeta + RestartHeads + SharedPrefix + PrefixLen at
// contentEnd on segregated leaves (0x02).
func TestRestartTableGolden(t *testing.T) {
	for _, l := range leafLayouts() {
		t.Run(leafName(l), func(t *testing.T) {
			cfg := &Config{PageSize: 4096, GroupTarget: 2, Checksums: true}
			var es []Entry
			for i := 0; i < 7; i++ {
				es = append(es, Entry{Key: []byte(fmt.Sprintf("key-%02d", i)), Val: []byte("v")})
			}
			page := make([]byte, cfg.PageSize)
			if n := l.Build(cfg, page, es); n != 7 {
				t.Fatalf("built %d", n)
			}
			ce := cfg.contentEnd()
			_, isSeg := l.(LeafSegregated)
			var segLim, segHeads, segPref int
			if isSeg {
				var nR, pBase int
				var ok bool
				nR, segPref, segLim, segHeads, pBase, ok = segLeafTable(cfg, page)
				if !ok || nR != 4 || segPref != len("key-0") {
					t.Fatalf("segLeafTable = (nR=%d, p=%d, ok=%v), want (4, %d, true)", nR, segPref, ok, len("key-0"))
				}
				if got := string(page[pBase : pBase+segPref]); got != "key-0" {
					t.Fatalf("SharedPrefix = %q, want %q", got, "key-0")
				}
			}
			sum, prev, groups := 0, -1, 0
			for j := 0; sum < 7; j++ {
				var rec []byte
				if isSeg {
					rec = page[segLim+4*j : segLim+4*(j+1)]
				} else {
					rec = page[ce-4*(j+1) : ce-4*j]
				}
				off := int(le.Uint16(rec[0:2]))
				cnt := int(rec[2])
				if rec[3] != 0 {
					t.Fatalf("record %d reserved byte %#x", j, rec[3])
				}
				if cnt == 0 || off <= prev || off < cfg.contentStart() {
					t.Fatalf("record %d: offset %d count %d (previous offset %d)", j, off, cnt, prev)
				}
				if page[off]&entryRestart == 0 {
					t.Fatalf("record %d: offset %d names no restart entry (flags %#x)", j, off, page[off])
				}
				if isSeg {
					kl := int(le.Uint16(page[off+1:]))
					if got, want := getHead4At(page[segHeads:], j), head4(page[off+5:off+5+kl]); got != want {
						t.Fatalf("RestartHeads[%d] = %#08x, want %#08x", j, got, want)
					}
				}
				prev, sum, groups = off, sum+cnt, groups+1
			}
			if sum != 7 || groups < 3 {
				t.Fatalf("counts sum %d over %d groups", sum, groups)
			}
		})
	}
}

// TestPageTypeBytesGolden pins the type byte each layout writes at page
// byte 0 to the literal value the file-format spec assigns.
func TestPageTypeBytesGolden(t *testing.T) {
	cfg := &Config{PageSize: 4096, GroupTarget: 6, Checksums: true}
	es := []Entry{{Key: []byte("k"), Val: []byte("v")}}
	seps := []Sep{{Key: []byte("m"), Ptr: 0x11}}
	page := make([]byte, cfg.PageSize)
	for _, c := range []struct {
		name  string
		build func() int
		want  byte
	}{
		{"interleaved leaf", func() int { return (LeafInterleaved{}).Build(cfg, page, es) }, 0x01},
		{"segregated leaf", func() int { return (LeafSegregated{}).Build(cfg, page, es) }, 0x02},
		{"plain branch", func() int { return (BranchPlain{}).Build(cfg, page, seps, 0x10) }, 0x03},
		{"segregated branch", func() int { return (BranchSegregated{}).Build(cfg, page, seps, 0x10) }, 0x04},
		{"buffered branch", func() int { return (BranchBuffered{}).Build(cfg, page, seps, 0x10) }, 0x05},
	} {
		clear(page)
		if n := c.build(); n != 1 {
			t.Fatalf("%s: built %d", c.name, n)
		}
		if page[0] != c.want {
			t.Fatalf("%s: type byte %#x, want %#x", c.name, page[0], c.want)
		}
	}
	clear(page)
	InitSidecar(cfg, page)
	if page[0] != 0x07 {
		t.Fatalf("buffer sidecar: type byte %#x, want 0x07", page[0])
	}
	// The overflow head is the tree tier's to write (TestOverflowHeadGolden
	// reads its literal off a store file); its constant is pinned here.
	if PageOverflowHead != 0x06 {
		t.Fatalf("overflow head constant %#x, want 0x06", PageOverflowHead)
	}
}

func TestSameLogicalKey(t *testing.T) {
	cases := []struct {
		a, b string
		w    int
		want bool
	}{
		{"abc", "abc", -1, true},
		{"abc", "abd", -1, false},
		{"abc", "abc", 0, true},
		{"abc", "abd", 0, false},
		{"k0\x00\x01", "k0\x01\x02", 2, true},
		{"k0\x00\x01", "k1\x00\x01", 2, false},
		{"k\x00\x01", "k\x00\x01\x00", 2, false},
		{"a", "b", 4, false},
		{"a", "a", 4, true},
		{"", "", 4, true},
		{"", "x", 4, false},
	}
	for _, tc := range cases {
		if got := SameLogicalKey([]byte(tc.a), []byte(tc.b), tc.w); got != tc.want {
			t.Fatalf("SameLogicalKey(%q, %q, %d) = %v, want %v", tc.a, tc.b, tc.w, got, tc.want)
		}
	}
}

// TestLeafExtentCountAllSpliceArms exercises ExtentCount across Build,
// group-head ValExt Insert (j < 0), intra-group ValExt Insert (j >= 0),
// KeyExt rebuild Insert, all 5 Delete arms (overflow singleton, inline
// singleton, restart promotion, tail delta, mid-group delta, plus
// emptying the leaf), and ExtentRefs O(1) zero-skip vs count mismatch.
func TestLeafExtentCountAllSpliceArms(t *testing.T) {
	for _, l := range leafLayouts() {
		var w extentWalker = LeafInterleaved{}
		if TypeOf([]byte{l.Type()}) == PageLeafSegregated {
			w = LeafSegregated{}
		}
		t.Run(leafName(l), func(t *testing.T) {
			cfg := &Config{PageSize: 4096, GroupTarget: 4, InlineT: 16, Checksums: true}
			page := make([]byte, cfg.PageSize)
			var sc Scratch
			tc := func(KeyExtentRef, []byte) int { return 0 }

			check := func(step string, want int) {
				t.Helper()
				if got := ExtentCount(page); got != want {
					t.Fatalf("%s: ExtentCount = %d, want %d", step, got, want)
				}
				if err := validateAny(cfg, page); err != nil {
					t.Fatalf("%s: Validate = %v", step, err)
				}
				seen := 0
				if err := w.ExtentRefs(cfg, page, func(KeyExtentRef) { seen++ }, func(ExtentRef) { seen++ }); err != nil {
					t.Fatalf("%s: ExtentRefs = %v", step, err)
				}
				if seen != want {
					t.Fatalf("%s: ExtentRefs visited %d, want %d", step, seen, want)
				}
			}

			// Build inline-only group: ExtentCount == 0.
			l.Build(cfg, page, []Entry{
				{Key: []byte("d"), Val: []byte("v1")},
				{Key: []byte("h"), Val: []byte("v2")},
				{Key: []byte("p"), Val: []byte("v3")},
			})
			check("build-inline", 0)

			// j < 0 group-head insert with ValExt -> ExtentCount == 1.
			ve1 := ExtentRef{Page: 10, Len: 5000}
			if ok, err := l.Insert(cfg, page, &sc, Entry{Key: []byte("b"), ValExt: &ve1}, tc); err != nil || !ok {
				t.Fatalf("head insert: %v, %v", ok, err)
			}
			check("head-insert-valext", 1)

			// j >= 0 mid-group insert with ValExt -> ExtentCount == 2.
			ve2 := ExtentRef{Page: 20, Len: 6000}
			if ok, err := l.Insert(cfg, page, &sc, Entry{Key: []byte("f"), ValExt: &ve2}, tc); err != nil || !ok {
				t.Fatalf("mid insert: %v, %v", ok, err)
			}
			check("mid-insert-valext", 2)

			// Tail delta insert with ValExt -> ExtentCount == 3.
			ve3 := ExtentRef{Page: 30, Len: 7000}
			if ok, err := l.Insert(cfg, page, &sc, Entry{Key: []byte("t"), ValExt: &ve3}, tc); err != nil || !ok {
				t.Fatalf("tail insert: %v, %v", ok, err)
			}
			check("tail-insert-valext", 3)

			// KeyExt + ValExt insert (rebuild path) -> ExtentCount == 5.
			ovfKey := bytes.Repeat([]byte("z"), 24)
			ke := KeyExtentRef{Page: 40, Len: uint32(len(ovfKey))}
			ve4 := ExtentRef{Page: 42, Len: 8000}
			if ok, err := l.Insert(cfg, page, &sc, Entry{Key: ovfKey, KeyExt: &ke, ValExt: &ve4}, tc); err != nil || !ok {
				t.Fatalf("ovf insert: %v, %v", ok, err)
			}
			check("ovf-insert", 5)

			// Corrupt ExtentCount upwards -> ExtentRefs must reject mismatch.
			bad := cappedPage(page)
			le.PutUint16(bad[10:], 6)
			if err := w.ExtentRefs(cfg, bad, func(KeyExtentRef) {}, func(ExtentRef) {}); !errors.Is(err, ErrStructure) {
				t.Fatalf("ExtentRefs over mismatched count = %v, want ErrStructure", err)
			}

			// Delete overflow singleton (2 refs) -> ExtentCount == 3.
			if freed, ok, err := l.Delete(cfg, page, &sc, ovfKey, tc); err != nil || !ok || len(freed) != 2 {
				t.Fatalf("delete ovf = %d, %v, %v", len(freed), ok, err)
			}
			check("delete-ovf-singleton", 3)

			// Delete mid-group ValExt ("f") -> ExtentCount == 2.
			if freed, ok, err := l.Delete(cfg, page, &sc, []byte("f"), tc); err != nil || !ok || len(freed) != 1 {
				t.Fatalf("delete mid = %d, %v, %v", len(freed), ok, err)
			}
			check("delete-mid-valext", 2)

			// Delete restart ValExt ("b") -> promotes successor, ExtentCount == 1.
			if freed, ok, err := l.Delete(cfg, page, &sc, []byte("b"), tc); err != nil || !ok || len(freed) != 1 {
				t.Fatalf("delete restart = %d, %v, %v", len(freed), ok, err)
			}
			check("delete-restart-valext", 1)

			// Delete tail ValExt ("t") -> ExtentCount == 0.
			if freed, ok, err := l.Delete(cfg, page, &sc, []byte("t"), tc); err != nil || !ok || len(freed) != 1 {
				t.Fatalf("delete tail = %d, %v, %v", len(freed), ok, err)
			}
			check("delete-tail-valext", 0)

			// Drain remaining inline keys to empty page -> ExtentCount == 0.
			for _, k := range []string{"d", "h", "p"} {
				if _, ok, err := l.Delete(cfg, page, &sc, []byte(k), tc); err != nil || !ok {
					t.Fatalf("delete %q = %v, %v", k, ok, err)
				}
			}
			check("emptied-leaf", 0)
		})
	}
}

func TestVerdictErrorHierarchyAndRunDigest(t *testing.T) {
	if ErrCorrupt.Error() != "pando: corrupt" {
		t.Fatalf("ErrCorrupt.Error() = %q", ErrCorrupt.Error())
	}
	if ErrDigest.Error() != "pando: corrupt: stored digest mismatch" {
		t.Fatalf("ErrDigest.Error() = %q", ErrDigest.Error())
	}
	if ErrStructure.Error() != "pando: corrupt: malformed structure" {
		t.Fatalf("ErrStructure.Error() = %q", ErrStructure.Error())
	}
	if errors.Unwrap(ErrCorrupt) != nil || VerdictError("other").Unwrap() != nil {
		t.Fatal("root or arbitrary VerdictError must not unwrap")
	}
	if !errors.Is(ErrDigest, ErrCorrupt) || errors.Is(ErrDigest, ErrStructure) {
		t.Fatal("ErrDigest must unwrap to ErrCorrupt and not ErrStructure")
	}
	if !errors.Is(ErrStructure, ErrCorrupt) || errors.Is(ErrStructure, ErrDigest) {
		t.Fatal("ErrStructure must unwrap to ErrCorrupt and not ErrDigest")
	}
	if ErrExtentRunDigest.Error() != "pando: corrupt: stored digest mismatch: extent run" {
		t.Fatalf("ErrExtentRunDigest.Error() = %q", ErrExtentRunDigest.Error())
	}
	if !errors.Is(ErrExtentRunDigest, ErrDigest) || !errors.Is(ErrExtentRunDigest, ErrCorrupt) || errors.Is(ErrExtentRunDigest, ErrStructure) {
		t.Fatal("ErrExtentRunDigest must unwrap to ErrDigest -> ErrCorrupt only")
	}
	se := StructError("bad header")
	if se.Error() != "pando: corrupt: malformed structure: bad header" {
		t.Fatalf("StructError.Error() = %q", se.Error())
	}
	if !errors.Is(se, ErrStructure) || !errors.Is(se, ErrCorrupt) || errors.Is(se, ErrDigest) {
		t.Fatal("StructError must unwrap to ErrStructure -> ErrCorrupt only")
	}

	var head [64]byte
	payload := []byte("extent-body-bytes")
	le.PutUint64(head[ExtentRunDigestOff:], xxh3.Hash(payload))
	if err := VerifyRunDigest(head[:], payload); err != nil {
		t.Fatalf("VerifyRunDigest(valid) = %v", err)
	}
	if err := VerifyRunDigest(head[:], []byte("tampered")); !errors.Is(err, ErrExtentRunDigest) || !errors.Is(err, ErrDigest) || !errors.Is(err, ErrCorrupt) {
		t.Fatalf("VerifyRunDigest(tampered) = %v, want ErrExtentRunDigest", err)
	}
}
