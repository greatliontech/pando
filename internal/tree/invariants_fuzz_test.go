package tree

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// FuzzTreeStructureCompletenessAndExtents quantifies REQ-core-tree-structure,
// REQ-core-write-completeness, REQ-format-extent-conservation, and
// REQ-format-tail-compare-park across plain and buffered B+tree layouts.
func FuzzTreeStructureCompletenessAndExtents(f *testing.F) {
	f.Add([]byte{0x00, 0x01, 0x10, 0x20, 0x02, 0x30, 0x40, 0x03, 0x15, 0x25})
	f.Add([]byte{0x05, 0x00, 0xaa, 0x11, 0x00, 0xaa, 0x22, 0x00, 0xaa, 0x33, 0x01, 0xaa, 0x22})
	f.Add([]byte{0x0b, 0x04, 0x01, 0x02, 0x04, 0x01, 0x03, 0x02, 0x00, 0xff})
	// Seed exercising multi-leaf splits, overflow keys/values, DeleteRange, and Load.
	seed := []byte{0x04}
	for i := 0; i < 36; i++ {
		seed = append(seed, byte(i%5), byte(i), byte(i*7))
	}
	f.Add(seed)

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 4 {
			return
		}
		layouts := allTreeLayouts()
		lc := layouts[int(data[0])%len(layouts)]
		sfxWidths := []int{0, 4, 8}
		sfxW := sfxWidths[int(data[0]>>3)%len(sfxWidths)]
		cfg := node.Config{
			PageSize:    4096,
			GroupTarget: 2 + int(data[0]>>5)%4,
			SuffixWidth: sfxW,
			InlineT:     48,
			Checksums:   true,
			BufferFence: data[0]&0x40 != 0,
			SpillDepth:  int(data[0] & 1),
		}

		mp := newMemPager()
		wt := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
		oracle := map[string][]byte{}
		extSizes := map[node.UnitID]int{} // head -> run unit count for allocated extents

		makeKey := func(a, b byte) []byte {
			switch a % 4 {
			case 0:
				return []byte{b & 0x3f}
			case 1:
				// Shared prefix chain around InlineT.
				return append(bytes.Repeat([]byte{'P'}, 44+int(a%12)), b, a)
			case 2:
				// Overflow key (> InlineT = 48).
				return append(bytes.Repeat([]byte{'O'}, 56), a&0x0f, b)
			default:
				k := make([]byte, max(sfxW+2, 4))
				k[0] = 'v'
				k[1] = a & 0x0f
				k[len(k)-1] = b
				return k
			}
		}
		makeVal := func(a, b byte) []byte {
			if a&0x80 != 0 {
				// Overflow value (> InlineT = 48).
				return bytes.Repeat([]byte{b}, 64+int(a&0x1f))
			}
			return bytes.Repeat([]byte{b}, int(a%13))
		}

		for i := 1; i+2 < len(data); i += 3 {
			op, a, b := data[i]%6, data[i+1], data[i+2]
			switch op {
			case 0, 1, 2:
				k, v := makeKey(a, b), makeVal(a, b)
				if err := wt.Put(k, v); err != nil {
					t.Fatalf("%s Put(%x): %v", lc.name, k, err)
				}
				oracle[string(k)] = v
			case 3:
				k := makeKey(a, b)
				if _, err := wt.Delete(k); err != nil {
					t.Fatalf("%s Delete(%x): %v", lc.name, k, err)
				}
				delete(oracle, string(k))
			case 4:
				lo, hi := makeKey(a, b), makeKey(b, a)
				if bytes.Compare(lo, hi) > 0 {
					lo, hi = hi, lo
				}
				if err := wt.DeleteRange(lo, hi); err != nil {
					t.Fatalf("%s DeleteRange: %v", lc.name, err)
				}
				for k := range oracle {
					if bytes.Compare([]byte(k), lo) >= 0 && bytes.Compare([]byte(k), hi) < 0 {
						delete(oracle, k)
					}
				}
			case 5:
				keys := slices.Sorted(maps.Keys(oracle))
				idx := 0
				if err := wt.Load(func() ([]byte, []byte, bool, error) {
					if idx >= len(keys) {
						return nil, nil, false, nil
					}
					k := keys[idx]
					idx++
					return []byte(k), oracle[k], true, nil
				}); err != nil {
					t.Fatalf("%s Load: %v", lc.name, err)
				}
			}
		}
		mp.commitAll()
		rd := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), mp)

		// 1. Content equivalence (REQ-core-write-completeness).
		wantKeys := slices.Sorted(maps.Keys(oracle))
		c := rd.Cursor()
		var gotKeys []string
		for ok := c.First(); ok; ok = c.Next() {
			k := string(c.Key())
			v, err := c.Value()
			if err != nil {
				t.Fatalf("%s Cursor.Value: %v", lc.name, err)
			}
			if !bytes.Equal(v, oracle[k]) {
				t.Fatalf("%s value mismatch at %x", lc.name, k)
			}
			gotKeys = append(gotKeys, k)
		}
		if c.Err() != nil || !slices.Equal(gotKeys, wantKeys) {
			t.Fatalf("%s cursor keys=%d want=%d err=%v", lc.name, len(gotKeys), len(wantKeys), c.Err())
		}

		// 2. B+tree structural invariants & extent reference uniqueness
		// (REQ-core-tree-structure, REQ-format-extent-conservation).
		extRefs := map[node.UnitID]int{}
		recordExt := func(head node.UnitID, length uint64) {
			extRefs[head]++
			extSizes[head] = node.ExtentRunUnits(length)
		}
		fullKeyOf := func(res []byte, ke *node.KeyExtentRef) []byte {
			if ke == nil {
				return bytes.Clone(res)
			}
			tail, err := rd.extent(ke.Page, uint64(ke.Len)-uint64(cfg.InlineT))
			if err != nil {
				t.Fatalf("sep/entry key extent %d: %v", ke.Page, err)
			}
			return append(bytes.Clone(res), tail...)
		}

		leafDepth := -1
		var ovfKey string
		var ovfKeyHead node.UnitID
		var audit func(id node.UnitID, lo, hi []byte, depth int)
		audit = func(id node.UnitID, lo, hi []byte, depth int) {
			b, isLeaf, err := rd.nodePage(id)
			if err != nil {
				t.Fatalf("nodePage(%d): %v", id, err)
			}
			if isLeaf {
				if err := lc.leaf.Validate(&cfg, b); err != nil {
					t.Fatalf("leaf %d Validate: %v", id, err)
				}
				if leafDepth == -1 {
					leafDepth = depth
				} else if depth != leafDepth {
					t.Fatalf("non-uniform leaf depth %d vs %d", depth, leafDepth)
				}
				var prev []byte
				var kb []byte
				nGrps := node.Groups(b)
				for g := 0; g < nGrps; g++ {
					if err := lc.leaf.DecodeGroup(&cfg, b, g, &kb, func(k, _ []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
						fk := fullKeyOf(k, ke)
						if ke != nil {
							recordExt(ke.Page, uint64(ke.Len)-uint64(cfg.InlineT))
							if ovfKey == "" {
								ovfKey = string(fk)
								ovfKeyHead = ke.Page
							}
						}
						if ve != nil {
							recordExt(ve.Page, ve.Len)
						}
						if prev != nil && bytes.Compare(prev, fk) >= 0 {
							t.Fatalf("leaf %d unsorted keys", id)
						}
						if lo != nil && bytes.Compare(fk, lo) < 0 {
							t.Fatalf("leaf %d key %x < lower separator %x", id, fk, lo)
						}
						if hi != nil && bytes.Compare(fk, hi) >= 0 {
							t.Fatalf("leaf %d key %x >= upper separator %x", id, fk, hi)
						}
						prev = fk
					}); err != nil {
						t.Fatalf("DecodeGroup: %v", err)
					}
				}
				return
			}
			if err := rd.validateBranch(b); err != nil {
				t.Fatalf("branch %d validateBranch: %v", id, err)
			}
			var seps [][]byte
			kids := []node.UnitID{lc.branch.Ptr0(&cfg, b)}
			var kb []byte
			if err := lc.branch.DecodeAll(&cfg, b, &kb, func(s node.Sep) {
				fk := fullKeyOf(s.Key, s.KeyExt)
				if s.KeyExt != nil {
					recordExt(s.KeyExt.Page, uint64(s.KeyExt.Len)-uint64(cfg.InlineT))
				}
				if len(seps) > 0 && bytes.Compare(seps[len(seps)-1], fk) >= 0 {
					t.Fatalf("branch %d unsorted separators", id)
				}
				if lo != nil && bytes.Compare(fk, lo) < 0 {
					t.Fatalf("branch %d sep < lo", id)
				}
				if hi != nil && bytes.Compare(fk, hi) >= 0 {
					t.Fatalf("branch %d sep >= hi", id)
				}
				seps = append(seps, fk)
				kids = append(kids, s.Ptr)
			}); err != nil {
				t.Fatalf("branch DecodeAll: %v", err)
			}
			if bb, ok := lc.branch.(node.BranchBuffered); ok {
				sid, hasSide, err := bb.Sidecar(&cfg, b)
				if err != nil {
					t.Fatal(err)
				}
				var chain []node.ChainPage
				if hasSide {
					chain, err = rd.chain(id, sid)
					if err != nil {
						t.Fatal(err)
					}
					for _, cp := range chain {
						if err := rd.validateSidecar(cp.Buf); err != nil {
							t.Fatalf("sidecar %d validateSidecar: %v", cp.ID, err)
						}
					}
				}
				msgs, err := bb.MergedRun(&cfg, b, chain, &rd.sc, nil)
				if err != nil {
					t.Fatal(err)
				}
				for _, m := range msgs {
					if lo != nil && bytes.Compare(m.Key, lo) < 0 {
						t.Fatalf("buffered msg %x < ancestor lo %x", m.Key, lo)
					}
					if hi != nil && bytes.Compare(m.Key, hi) >= 0 {
						t.Fatalf("buffered msg %x >= ancestor hi %x", m.Key, hi)
					}
				}
			}
			for ci, kid := range kids {
				var clo, chi []byte
				if ci == 0 {
					clo = lo
				} else {
					clo = seps[ci-1]
				}
				if ci < len(seps) {
					chi = seps[ci]
				} else {
					chi = hi
				}
				audit(kid, clo, chi, depth+1)
			}
		}
		if rd.Root() != 0 {
			audit(rd.Root(), nil, nil, 0)
		}

		for head, cnt := range extRefs {
			if cnt != 1 {
				t.Fatalf("extent head %d referenced %d times, want at most 1", head, cnt)
			}
			for u := node.UnitID(0); u < node.UnitID(extSizes[head]); u++ {
				if mp.retired[head+u] != 0 {
					t.Fatalf("live extent unit %d already retired %d times", head+u, mp.retired[head+u])
				}
			}
		}
		for id, rcnt := range mp.retired {
			if rcnt > 1 {
				t.Fatalf("unit %d retired %d times, want at most once", id, rcnt)
			}
		}

		// 3. Tail-compare park check at tree tier (REQ-format-tail-compare-park):
		// if any live leaf overflow key exists, corrupting its exact KeyExt head
		// must abort Get with ErrCorrupt rather than returning a false hit/miss.
		if ovfKey != "" {
			p := mp.arenaAt(ovfKeyHead)
			orig := p[0]
			p[0] = 0x7f
			rdBad := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), mp)
			_, _, gerr := rdBad.Get([]byte(ovfKey))
			p[0] = orig
			if !errors.Is(gerr, ErrCorrupt) {
				t.Fatalf("Get(%x) over corrupt overflow head %d = %v, want ErrCorrupt", ovfKey, ovfKeyHead, gerr)
			}
		}

		// 4. Drop retires every live extent unit once (REQ-format-extent-conservation).
		wtDrop := NewWriter(cfg, lc.leaf, lc.branch, wt.Root(), mp, nil)
		if err := wtDrop.Drop(); err != nil {
			t.Fatalf("Drop: %v", err)
		}
		for head, units := range extSizes {
			for u := node.UnitID(0); u < node.UnitID(units); u++ {
				if mp.retired[head+u] != 1 {
					t.Fatalf("after Drop, extent unit %d retired %d times, want 1", head+u, mp.retired[head+u])
				}
			}
		}
	})
}

// FuzzSeparatorTruncation quantifies REQ-format-separator-truncation across
// Put leaf splits and sorted bulk Load under SuffixWidth > 0: whenever a leaf
// holds >= 2 distinct logical keys whose boundary fits layout constraints,
// promoted separators exclude version-suffix bytes.
func FuzzSeparatorTruncation(f *testing.F) {
	f.Add([]byte{0x00, 12, 3, 40})
	f.Add([]byte{0x01, 20, 4, 80})
	f.Add([]byte{0x02, 16, 2, 60})

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 4 {
			return
		}
		const sfxW = 8
		layouts := []layoutCase{
			{"ivl-plain", node.LeafInterleaved{}, node.BranchPlain{}},
			{"seg-segb", node.LeafSegregated{}, node.BranchSegregated{}},
			{"seg-buf", node.LeafSegregated{}, node.BranchBuffered{}},
		}
		lc := layouts[int(data[0])%len(layouts)]
		nLogical := 10 + int(data[1]%24)
		nVers := 1 + int(data[2]%4)
		valLen := 40 + int(data[3]%120)

		cfg := node.Config{PageSize: 4096, GroupTarget: 4, SuffixWidth: sfxW, Checksums: true}
		val := bytes.Repeat([]byte{'V'}, valLen)
		const prefixLen = 16 // "row/%012d"

		entries := map[string][]byte{}
		for lk := 0; lk < nLogical; lk++ {
			pfx := fmt.Sprintf("row/%012d", lk)
			for v := 0; v < nVers; v++ {
				var sfx [sfxW]byte
				sfx[0] = byte(v + 1)
				sfx[sfxW-1] = byte(lk ^ v)
				entries[pfx+string(sfx[:])] = val
			}
		}
		sorted := slices.Sorted(maps.Keys(entries))

		checkNoSuffixSeps := func(label string, mp *memPager, root node.UnitID) {
			if root == 0 {
				return
			}
			rd := NewReader(cfg, lc.leaf, lc.branch, root, mp)
			var walk func(id node.UnitID)
			walk = func(id node.UnitID) {
				b, isLeaf, err := rd.nodePage(id)
				if err != nil {
					t.Fatal(err)
				}
				if isLeaf {
					return
				}
				var kb []byte
				if err := lc.branch.DecodeAll(&cfg, b, &kb, func(s node.Sep) {
					if len(s.Key) > prefixLen {
						t.Fatalf("%s (%s): promoted suffix-bearing separator len=%d (%x), want <= %d",
							lc.name, label, len(s.Key), s.Key, prefixLen)
					}
				}); err != nil {
					t.Fatal(err)
				}
				kids, err := lc.branch.AppendChildren(&cfg, b, nil)
				if err != nil {
					t.Fatal(err)
				}
				for _, kid := range kids {
					walk(kid)
				}
			}
			walk(root)
		}

		// 1. Via sorted bulk Load.
		mpLoad := newMemPager()
		wtLoad := NewWriter(cfg, lc.leaf, lc.branch, 0, mpLoad, nil)
		idx := 0
		if err := wtLoad.Load(func() ([]byte, []byte, bool, error) {
			if idx >= len(sorted) {
				return nil, nil, false, nil
			}
			k := sorted[idx]
			idx++
			return []byte(k), val, true, nil
		}); err != nil {
			t.Fatal(err)
		}
		mpLoad.commitAll()
		checkNoSuffixSeps("Load", mpLoad, wtLoad.Root())

		// 2. Via Put under a fuzzed permutation order.
		mpPut := newMemPager()
		wtPut := NewWriter(cfg, lc.leaf, lc.branch, 0, mpPut, nil)
		stride := 1 + 2*(int(data[0]>>2)%7) // odd stride coprime to power-of-two lengths when adjusted
		for step, pos := 0, 0; step < len(sorted); step++ {
			k := sorted[(pos+step)%len(sorted)]
			pos = (pos + stride) % len(sorted)
			if err := wtPut.Put([]byte(k), val); err != nil {
				t.Fatal(err)
			}
		}
		for _, k := range sorted {
			if err := wtPut.Put([]byte(k), val); err != nil {
				t.Fatal(err)
			}
		}
		mpPut.commitAll()
		checkNoSuffixSeps("Put", mpPut, wtPut.Root())
	})
}
