package tree

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// TestZeroBytePrefixAndShortKeySuffixSemantics verifies exact SuffixWidth (W)
// boundary semantics across all leaf/branch layouts (including BranchBuffered
// with inline and spilled 0x07 sidecars):
//  1. Keys with len(k) < W ("", len 1, len W-1, and high-byte len 2 after
//     suffixed keys) carry no suffix: SetSuffixBounds skips them completely,
//     while unfiltered NextLogical treats each short key as its own distinct
//     logical key (never coalescing adjacent short keys).
//  2. Keys with exact len(k) == W have a 0-byte logical prefix (""): all W-byte
//     keys share a single logical key under NextLogical, and SetSuffixBounds
//     filters them by their W-byte suffix identically to non-empty prefixes.
func TestZeroBytePrefixAndShortKeySuffixSemantics(t *testing.T) {
	const w = 8
	mkExactSfx := func(hi byte, seq uint64) []byte {
		var b [w]byte
		binary.BigEndian.PutUint64(b[:], seq)
		b[0] = hi // keep leading byte in [0x20..0x40] so "" < exact-W < "a..." < "p/..." < "\xff\xff"
		return b[:]
	}

	for _, lc := range allTreeLayouts() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{
				PageSize:    4096,
				GroupTarget: 4,
				SuffixWidth: w,
				Checksums:   true,
				BufferFence: true,
				SpillDepth:  1,
			}
			mp := newMemPager()
			wt := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)

			type kv struct {
				k []byte
				v string
			}
			var items []kv
			add := func(k []byte, v string) {
				items = append(items, kv{bytes.Clone(k), v})
			}

			// 1. Short keys before exact-W keys: len 0 ("") and len 1 ("\x01").
			add([]byte{}, "empty")
			add([]byte{0x01}, "short-01")

			// 2. Exact len == W keys (0-byte logical prefix ""), spanning multiple suffixes.
			add(mkExactSfx(0x20, 1), "exact-20-1")
			add(mkExactSfx(0x25, 2), "exact-25-2")
			add(mkExactSfx(0x30, 3), "exact-30-3")
			add(mkExactSfx(0x35, 4), "exact-35-4")

			// 3. Short keys of len W-1 (7 bytes) sharing 6-byte prefix in the middle.
			add([]byte("abcdef1"), "short7-1")
			add([]byte("abcdef2"), "short7-2")

			// 4. Normal suffixed keys (len > W) across many logical prefixes so the tree
			// splits into interior branches (and spills sidecars on BranchBuffered).
			for i := 0; i < 160; i++ {
				pfx := fmt.Sprintf("p/%04d/", i)
				add(append([]byte(pfx), mkExactSfx(0x25, uint64(i))...), fmt.Sprintf("p-%d-25", i))
				add(append([]byte(pfx), mkExactSfx(0x35, uint64(i))...), fmt.Sprintf("p-%d-35", i))
			}

			// 5. Trailing short keys (len < W) ordering AFTER all suffixed keys.
			add([]byte{0xfe, 0x01}, "tail-short-1")
			add([]byte{0xff, 0xff}, "tail-short-2")

			// Insert half via Put first, commit, then remaining half via Put so
			// BranchBuffered retains messages across inline buffer + sidecar!
			for i, it := range items {
				if err := wt.Put(it.k, []byte(it.v)); err != nil {
					t.Fatalf("Put(%d): %v", i, err)
				}
				if i == len(items)/2 {
					mp.commitAll()
				}
			}
			mp.commitAll()

			slices.SortFunc(items, func(a, b kv) int { return bytes.Compare(a.k, b.k) })
			rd := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), mp)

			// Check A: Unfiltered NextLogical visits:
			//  - "" (1)
			//  - "\x01" (1)
			//  - ONLY the first exact-W key mkExactSfx(0x20, 1), skipping the other 3 exact-W keys!
			//  - BOTH 7-byte short keys "abcdef1" and "abcdef2" (2)
			//  - 160 logical "p/%04d/" keys (first version 0x25 of each)
			//  - BOTH trailing short keys "\xfe\x01" and "\xff\xff" (2)
			var wantUnfilteredLogical []kv
			for _, it := range items {
				if len(wantUnfilteredLogical) == 0 || !node.SameLogicalKey(wantUnfilteredLogical[len(wantUnfilteredLogical)-1].k, it.k, w) {
					wantUnfilteredLogical = append(wantUnfilteredLogical, it)
				}
			}
			// Sanity-check the oracle itself: 1 + 1 + 1 + 2 + 160 + 2 = 167 logical keys.
			if len(wantUnfilteredLogical) != 167 {
				t.Fatalf("oracle logical count = %d, want 167", len(wantUnfilteredLogical))
			}

			c := rd.Cursor()
			var gotLogical []kv
			for ok := c.First(); ok; ok = c.NextLogical() {
				v, err := c.Value()
				if err != nil {
					t.Fatal(err)
				}
				gotLogical = append(gotLogical, kv{bytes.Clone(c.Key()), string(v)})
			}
			if err := c.Err(); err != nil {
				t.Fatal(err)
			}
			if !slices.EqualFunc(gotLogical, wantUnfilteredLogical, func(a, b kv) bool {
				return bytes.Equal(a.k, b.k) && a.v == b.v
			}) {
				t.Fatalf("unfiltered NextLogical count=%d, want %d", len(gotLogical), len(wantUnfilteredLogical))
			}

			// Check B: SetSuffixBounds([0x24..], [0x32..]) matches ONLY:
			//  - exact-W keys mkExactSfx(0x25, 2) and mkExactSfx(0x30, 3)
			//  - the 160 "p/%04d/" + 0x25 keys
			// and skips ALL short keys (len < W) at head, middle, and tail!
			loBound := mkExactSfx(0x24, 0)
			hiBound := mkExactSfx(0x32, ^uint64(0))
			var wantFiltered []kv
			for _, it := range items {
				if len(it.k) < w {
					continue
				}
				sfx := it.k[len(it.k)-w:]
				if bytes.Compare(sfx, loBound) >= 0 && bytes.Compare(sfx, hiBound) <= 0 {
					wantFiltered = append(wantFiltered, it)
				}
			}
			if len(wantFiltered) != 162 {
				t.Fatalf("oracle filtered count = %d, want 162", len(wantFiltered))
			}

			c.Reset(rd)
			c.SetSuffixBounds(loBound, hiBound)

			// Forward scan (First/Next)
			var gotFwd []kv
			for ok := c.First(); ok; ok = c.Next() {
				v, err := c.Value()
				if err != nil {
					t.Fatal(err)
				}
				gotFwd = append(gotFwd, kv{bytes.Clone(c.Key()), string(v)})
			}
			if err := c.Err(); err != nil || !slices.EqualFunc(gotFwd, wantFiltered, func(a, b kv) bool {
				return bytes.Equal(a.k, b.k) && a.v == b.v
			}) {
				t.Fatalf("filtered First/Next = (%d, %v), want %d", len(gotFwd), c.Err(), len(wantFiltered))
			}

			// Reverse scan (Last/Prev) — must skip trailing short keys "\xfe\x01" and "\xff\xff"!
			var gotRev []kv
			for ok := c.Last(); ok; ok = c.Prev() {
				v, err := c.Value()
				if err != nil {
					t.Fatal(err)
				}
				gotRev = append(gotRev, kv{bytes.Clone(c.Key()), string(v)})
			}
			slices.Reverse(gotRev)
			if err := c.Err(); err != nil || !slices.EqualFunc(gotRev, wantFiltered, func(a, b kv) bool {
				return bytes.Equal(a.k, b.k) && a.v == b.v
			}) {
				t.Fatalf("filtered Last/Prev = (%d, %v), want %d", len(gotRev), c.Err(), len(wantFiltered))
			}

			// Filtered NextLogical: the two matching exact-W keys (0x25 and 0x30) share the
			// 0-byte logical prefix "", so filtered NextLogical yields 1 + 160 = 161 keys!
			var gotFiltLogical []kv
			for ok := c.First(); ok; ok = c.NextLogical() {
				v, err := c.Value()
				if err != nil {
					t.Fatal(err)
				}
				gotFiltLogical = append(gotFiltLogical, kv{bytes.Clone(c.Key()), string(v)})
			}
			if err := c.Err(); err != nil || len(gotFiltLogical) != 161 {
				t.Fatalf("filtered NextLogical = (%d, %v), want 161", len(gotFiltLogical), c.Err())
			}
			if !bytes.Equal(gotFiltLogical[0].k, mkExactSfx(0x25, 2)) {
				t.Fatalf("filtered NextLogical[0] = %x, want exact-W 0x25", gotFiltLogical[0].k)
			}

			// SeekGE / SeekLT over short keys under active suffix bounds:
			// SeekGE("") must land on mkExactSfx(0x25, 2) (skipping "" and "\x01" and 0x20)!
			if !c.SeekGE([]byte{}) || !bytes.Equal(c.Key(), mkExactSfx(0x25, 2)) {
				t.Fatalf("filtered SeekGE(\"\") = (%v, %x), want exact-W 0x25", c.Valid(), c.Key())
			}
			// SeekGE("abcdef1") must skip both 7-byte short keys and land on "p/0000/" + 0x25!
			if !c.SeekGE([]byte("abcdef1")) || !bytes.Equal(c.Key(), wantFiltered[2].k) {
				t.Fatalf("filtered SeekGE(short7) = (%v, %x), want %x", c.Valid(), c.Key(), wantFiltered[2].k)
			}
			// SeekLT("\xff\xff") must skip "\xfe\x01" and land on the last matching "p/0159/" + 0x25!
			if !c.SeekLT([]byte{0xff, 0xff}) || !bytes.Equal(c.Key(), wantFiltered[len(wantFiltered)-1].k) {
				t.Fatalf("filtered SeekLT(tail-short) = (%v, %x), want %x",
					c.Valid(), c.Key(), wantFiltered[len(wantFiltered)-1].k)
			}
		})
	}
}
