package node

import (
	"bytes"
	"slices"
	"testing"
)

// TestLeafGroupCapRebuild pins the group-cap escape: filling a page purely
// through Insert (the fresh-root path, which never creates groups by
// itself) must re-group before any restart count can reach the u8 wire
// bound, and the page must stay fully decodable past 255 entries.
func TestLeafGroupCapRebuild(t *testing.T) {
	for _, l := range leafLayouts() {
		cfg := &Config{PageSize: 4096, GroupTarget: 6, Checksums: true}
		t.Run(leafName(l), func(t *testing.T) {
			var keys [][]byte
			for a := 0; a < 26; a++ {
				for b := 0; b < 26; b++ {
					keys = append(keys, []byte{byte('a' + a), byte('a' + b)})
				}
			}
			r := rnd(5)
			r.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
			page := make([]byte, cfg.PageSize)
			var sc Scratch
			var model []Entry
			for _, k := range keys {
				e := Entry{Key: k, Val: nil}
				if !insert(l, cfg, page, &sc, e, nil) {
					break
				}
				i, _ := slices.BinarySearchFunc(model, e, func(a, b Entry) int {
					return bytes.Compare(a.Key, b.Key)
				})
				model = slices.Insert(model, i, e)
			}
			if len(model) <= 255 {
				t.Fatalf("only %d entries inserted; the wrap threshold was never crossed", len(model))
			}
			cap := groupCap(cfg)
			counts, ok := LeafGroupCounts(cfg, page, nil)
			if !ok {
				t.Fatal("LeafGroupCounts failed")
			}
			for j, cnt := range counts {
				if int(cnt) > cap {
					t.Fatalf("group %d holds %d entries, cap %d", j, cnt, cap)
				}
			}
			verifyLeaf(t, cfg, l, page, model, -1)
			var kb []byte
			for _, e := range model {
				if _, _, ok := search(l, cfg, page, e.Key, &kb, nil); !ok {
					t.Fatalf("resident key %x lost", e.Key)
				}
			}
		})
	}
}

// TestLeafOversizedInsert: an entry larger than an empty page returns
// false and leaves the page byte-identical — no panic, no partial write.
func TestLeafOversizedInsert(t *testing.T) {
	for _, l := range leafLayouts() {
		cfg := testConfig(0)
		t.Run(leafName(l), func(t *testing.T) {
			page := make([]byte, cfg.PageSize)
			var sc Scratch
			if !insert(l, cfg, page, &sc, Entry{Key: []byte("k"), Val: []byte("v")}, nil) {
				t.Fatal("seed insert failed")
			}
			before := bytes.Clone(page)
			huge := Entry{Key: bytes.Repeat([]byte{0x77}, 3000), Val: bytes.Repeat([]byte{0x88}, 3000)}
			if insert(l, cfg, page, &sc, huge, nil) {
				t.Fatal("oversized insert reported success")
			}
			if !bytes.Equal(page, before) {
				t.Fatal("failed oversized insert mutated the page")
			}
		})
	}
}

// TestLeafEmptiedPageVBase: at the 64 KiB / no-checksum geometry the
// value-region end equals 65536; emptying a segregated page must store
// the VBase-0 convention, not a truncated u16.
func TestLeafEmptiedPageVBase(t *testing.T) {
	cfg := &Config{PageSize: 65536, GroupTarget: 6, Checksums: false}
	l := LeafSegregated{}
	page := make([]byte, cfg.PageSize)
	if n := l.Build(cfg, page, []Entry{{Key: []byte("only"), Val: []byte("v")}}); n != 1 {
		t.Fatalf("build consumed %d", n)
	}
	var sc Scratch
	if _, ok := del(l, cfg, page, &sc, []byte("only"), nil); !ok {
		t.Fatal("delete failed")
	}
	if pageCount(page) != 0 || pageRestarts(page) != 0 {
		t.Fatalf("page not empty: count %d, groups %d", pageCount(page), pageRestarts(page))
	}
	if vbase(page) != 0 {
		t.Fatalf("emptied-page VBase = %d, want 0", vbase(page))
	}
	if !insert(l, cfg, page, &sc, Entry{Key: []byte("again"), Val: []byte("w")}, nil) {
		t.Fatal("reinsert into emptied page failed")
	}
}

// TestSuffixBoundsGolden pins the stored 16-byte pair against literal
// bytes, independent of the production region-extraction helpers: leading
// min(W, 8) suffix bytes, left-aligned, zero-padded; the empty interval is
// min all-0xFF / max all-0x00; keys shorter than W contribute nothing.
func TestSuffixBoundsGolden(t *testing.T) {
	l := LeafSegregated{}

	key := func(prefix string, suffix ...byte) []byte {
		return append([]byte(prefix), suffix...)
	}

	t.Run("w12", func(t *testing.T) {
		cfg := &Config{PageSize: 4096, GroupTarget: 6, SuffixWidth: 12, Checksums: true}
		es := []Entry{
			{Key: key("k", 0x20, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0xa0, 0xa1, 0xa2, 0xa3)},
			{Key: key("k", 0x90, 0x91, 0x92, 0x93, 0x94, 0x95, 0x96, 0x97, 0xb0, 0xb1, 0xb2, 0xb3)},
		}
		page := make([]byte, cfg.PageSize)
		if l.Build(cfg, page, es) != 2 {
			t.Fatal("build failed")
		}
		wantMin := []byte{0x20, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27}
		wantMax := []byte{0x90, 0x91, 0x92, 0x93, 0x94, 0x95, 0x96, 0x97}
		if !bytes.Equal(page[12:20], wantMin) || !bytes.Equal(page[20:28], wantMax) {
			t.Fatalf("bounds = % x | % x, want % x | % x", page[12:20], page[20:28], wantMin, wantMax)
		}
	})

	t.Run("w4-zero-pad", func(t *testing.T) {
		cfg := &Config{PageSize: 4096, GroupTarget: 6, SuffixWidth: 4, Checksums: true}
		es := []Entry{
			{Key: key("a", 0x05, 0x06, 0x07, 0x08)},
			{Key: key("b", 0xf1, 0xf2, 0xf3, 0xf4)},
		}
		page := make([]byte, cfg.PageSize)
		if l.Build(cfg, page, es) != 2 {
			t.Fatal("build failed")
		}
		wantMin := []byte{0x05, 0x06, 0x07, 0x08, 0, 0, 0, 0}
		wantMax := []byte{0xf1, 0xf2, 0xf3, 0xf4, 0, 0, 0, 0}
		if !bytes.Equal(page[12:20], wantMin) || !bytes.Equal(page[20:28], wantMax) {
			t.Fatalf("bounds = % x | % x, want % x | % x", page[12:20], page[20:28], wantMin, wantMax)
		}
	})

	t.Run("w16-leading-8", func(t *testing.T) {
		cfg := &Config{PageSize: 4096, GroupTarget: 6, SuffixWidth: 16, Checksums: true}
		suffix := []byte{0x40, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47,
			0xde, 0xad, 0xbe, 0xef, 0xde, 0xad, 0xbe, 0xef}
		page := make([]byte, cfg.PageSize)
		if l.Build(cfg, page, []Entry{{Key: key("x", suffix...)}}) != 1 {
			t.Fatal("build failed")
		}
		want := []byte{0x40, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47}
		if !bytes.Equal(page[12:20], want) || !bytes.Equal(page[20:28], want) {
			t.Fatalf("bounds = % x | % x, want both % x", page[12:20], page[20:28], want)
		}
	})

	t.Run("short-key-sentinel", func(t *testing.T) {
		cfg := &Config{PageSize: 4096, GroupTarget: 6, SuffixWidth: 12, Checksums: true}
		page := make([]byte, cfg.PageSize)
		if l.Build(cfg, page, []Entry{{Key: []byte("ab")}}) != 1 {
			t.Fatal("build failed")
		}
		sentinelMin := bytes.Repeat([]byte{0xff}, 8)
		sentinelMax := bytes.Repeat([]byte{0x00}, 8)
		if !bytes.Equal(page[12:20], sentinelMin) || !bytes.Equal(page[20:28], sentinelMax) {
			t.Fatalf("short-key page bounds = % x | % x, want empty sentinel", page[12:20], page[20:28])
		}
		if mn, mx := SuffixBoundsU64(cfg, page); mn != ^uint64(0) || mx != 0 {
			t.Fatalf("SuffixBoundsU64(short-key) = (%#x, %#x), want (^0, 0)", mn, mx)
		}
		if mn, mx := SuffixBoundsU64(&Config{PageSize: 4096}, page); mn != ^uint64(0) || mx != 0 {
			t.Fatalf("SuffixBoundsU64(SuffixWidth=0) = (%#x, %#x), want (^0, 0)", mn, mx)
		}
		if mn, mx := SuffixBoundsU64(cfg, page[:27]); mn != ^uint64(0) || mx != 0 {
			t.Fatalf("SuffixBoundsU64(short-page) = (%#x, %#x), want (^0, 0)", mn, mx)
		}
	})
}
