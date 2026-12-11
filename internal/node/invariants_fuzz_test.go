package node

import (
	"bytes"
	"errors"
	"slices"
	"testing"
)

type validatableLeaf interface {
	leaf
	Validate(c *Config, page []byte) error
}

type validatableBranch interface {
	branch
	Validate(c *Config, page []byte) error
}

// FuzzOverflowKeyCutAndSingleton quantifies REQ-format-key-extent-cut and
// REQ-format-overflow-singleton across leaf and branch layouts: every key
// strictly longer than InlineT stores key[:InlineT] inline regardless of
// page shared-prefix length (so promoting a separator reuses KeyExt by
// reference), and every leaf entry carrying KeyExt occupies a singleton
// restart group (Count == 1) with no delta entry following or carrying a
// key extent.
func FuzzOverflowKeyCutAndSingleton(f *testing.F) {
	f.Add([]byte{0x00, 0x10, 0x20, 0x01, 0x30, 0x40, 0x02, 0x50, 0x60})
	f.Add([]byte{0x01, 0xaa, 0x11, 0xaa, 0x22, 0xaa, 0x33, 0xbb, 0x44, 0xcc, 0x55})
	f.Add([]byte{0x02, 0x00, 0x01, 0x00, 0x02, 0x00, 0x03, 0xff, 0xfe, 0xfd})
	// Inline entry ('P'...) followed in sorted order by overflow entry ('U'..., KeyExt != nil).
	f.Add([]byte{0x00, 0x00, 0x01, 0x02, 0x35, 0x00, 0x02})

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 3 {
			return
		}
		inlineTs := []int{32, 64, 96}
		inlineT := inlineTs[int(data[0])%len(inlineTs)]
		sharedLen := (inlineT / 2) + int(data[0]>>2)%(inlineT+8)
		sharedPrefix := bytes.Repeat([]byte{'P'}, sharedLen)
		cfg := &Config{
			PageSize:    4096,
			GroupTarget: 4,
			InlineT:     inlineT,
			Checksums:   true,
			SuffixWidth: int(data[0]&1) * 4,
		}

		extents := map[UnitID][]byte{}
		nextExt := UnitID(1000)
		tc := TailCompare(func(ref KeyExtentRef, keyTail []byte) int {
			return bytes.Compare(extents[ref.Page], keyTail)
		})

		type fullEntry struct {
			full []byte
			ent  Entry
		}
		seen := map[string]bool{}
		var items []fullEntry
		for i := 1; i+1 < len(data) && len(items) < 16; i += 2 {
			kind := data[i] % 3
			b := data[i+1]
			var full []byte
			switch kind {
			case 0:
				full = append(bytes.Clone(sharedPrefix[:min(len(sharedPrefix), inlineT-4)]), byte('a'+b%23), b)
			case 1:
				full = append(bytes.Clone(sharedPrefix), bytes.Repeat([]byte{0x40 + (b & 0x1f)}, inlineT+8)...)
				full = append(full, b)
			default:
				full = append([]byte{0x20 + (b & 0x3f)}, bytes.Repeat([]byte{b}, inlineT+12)...)
			}
			if seen[string(full)] {
				continue
			}
			seen[string(full)] = true
			e := Entry{Key: full, Val: []byte{b}}
			if len(full) > inlineT {
				id := nextExt
				nextExt++
				extents[id] = bytes.Clone(full[inlineT:])
				e.KeyExt = &KeyExtentRef{Page: id, Len: uint32(len(full))}
			}
			items = append(items, fullEntry{full: full, ent: e})
		}
		if len(items) == 0 {
			return
		}
		slices.SortFunc(items, func(a, b fullEntry) int { return bytes.Compare(a.full, b.full) })

		for _, l := range []validatableLeaf{LeafInterleaved{}, LeafSegregated{}} {
			page := make([]byte, cfg.PageSize)
			var sc Scratch
			l.Build(cfg, page, nil)
			for _, it := range items {
				_ = insert(l, cfg, page, &sc, it.ent, tc)
			}
			if err := l.Validate(cfg, page); err != nil {
				t.Fatalf("%s: Validate: %v", leafName(l), err)
			}
			grpCounts, ok := LeafGroupCounts(cfg, page, nil)
			if !ok {
				t.Fatalf("%s: LeafGroupCounts failed", leafName(l))
			}
			nGrps := Groups(page)
			var kb []byte
			for g := 0; g < nGrps; g++ {
				grpCnt := int(grpCounts[g])
				idx := 0
				if err := l.DecodeGroup(cfg, page, g, &kb, func(k, _ []byte, ke *KeyExtentRef, _ *ExtentRef) {
					if ke != nil {
						if len(k) != inlineT {
							t.Fatalf("%s: overflow resident key len=%d, want InlineT=%d", leafName(l), len(k), inlineT)
						}
						if grpCnt != 1 || idx != 0 {
							t.Fatalf("%s: overflow key in non-singleton group (count=%d idx=%d)", leafName(l), grpCnt, idx)
						}
					}
					idx++
				}); err != nil {
					t.Fatalf("%s: DecodeGroup(%d): %v", leafName(l), g, err)
				}
			}
		}

		// Promote every entry as a branch separator reusing its KeyExt by
		// reference (resident Key == full[:min(len, inlineT)]) across all
		// branch layouts, including prefix-hoisting segregated/buffered pages.
		var seps []Sep
		for idx, it := range items {
			res := it.full
			if len(res) > inlineT {
				res = res[:inlineT]
			}
			seps = append(seps, Sep{Key: res, KeyExt: it.ent.KeyExt, Ptr: UnitID(idx + 2)})
		}
		for _, br := range []validatableBranch{BranchPlain{}, BranchSegregated{}, BranchBuffered{}} {
			bpage := make([]byte, cfg.PageSize)
			fit := br.Build(cfg, bpage, seps, 1)
			if fit == 0 {
				t.Fatalf("%T fit 0 separators", br)
			}
			if err := br.Validate(cfg, bpage); err != nil {
				t.Fatalf("%T Validate: %v", br, err)
			}
			var kb []byte
			if err := br.DecodeAll(cfg, bpage, &kb, func(s Sep) {
				if s.KeyExt != nil && len(s.Key) != inlineT {
					t.Fatalf("%T decoded overflow separator resident len=%d, want InlineT=%d", br, len(s.Key), inlineT)
				}
			}); err != nil {
				t.Fatalf("%T DecodeAll: %v", br, err)
			}
		}
	})
}

// FuzzTailComparePark quantifies REQ-format-tail-compare-park across leaf
// and branch search/descent primitives: when an overflow-key tail read
// fails inside TailCompare, the comparator parks the error and returns 0
// (equality) without panicking, so the caller observes the parked error
// before trusting any comparison-dependent result.
func FuzzTailComparePark(f *testing.F) {
	f.Add([]byte{0x00, 0x01, 0x02, 0x03, 0x04})
	f.Add([]byte{0x03, 0x10, 0x20, 0x30, 0x40, 0x50, 0x60})

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 2 {
			return
		}
		const inlineT = 32
		cfg := &Config{PageSize: 4096, GroupTarget: 2, InlineT: inlineT, Checksums: true}
		prefix := bytes.Repeat([]byte{'T'}, inlineT)
		errFault := errors.New("simulated tail read fault")

		extents := map[UnitID][]byte{}
		var entries []Entry
		var seps []Sep
		n := 2 + int(data[0]%6)
		for i := 0; i < n; i++ {
			id := UnitID(100 + i)
			tail := []byte{byte(i * 4), data[(i+1)%len(data)]}
			extents[id] = tail
			ke := &KeyExtentRef{Page: id, Len: uint32(inlineT + 2)}
			full := append(bytes.Clone(prefix), tail...)
			entries = append(entries, Entry{Key: full, KeyExt: ke, Val: []byte{byte(i)}})
			seps = append(seps, Sep{Key: prefix, KeyExt: ke, Ptr: UnitID(10 + i)})
		}
		badID := UnitID(100 + int(data[1])%n)
		probeFull := append(bytes.Clone(prefix), extents[badID]...)

		makeTC := func(parked *error) TailCompare {
			return func(ref KeyExtentRef, keyTail []byte) int {
				if ref.Page == badID {
					if *parked == nil {
						*parked = errFault
					}
					return 0
				}
				return bytes.Compare(extents[ref.Page], keyTail)
			}
		}

		for _, l := range []validatableLeaf{LeafInterleaved{}, LeafSegregated{}} {
			page := make([]byte, cfg.PageSize)
			if got := l.Build(cfg, page, entries); got != len(entries) {
				t.Fatalf("%s Build=%d, want %d", leafName(l), got, len(entries))
			}
			var parked error
			var kb []byte
			_, _, _, _, err := l.Search(cfg, page, probeFull, &kb, makeTC(&parked))
			if err != nil || !errors.Is(parked, errFault) {
				t.Fatalf("%s Search on badID failed to park err: structErr=%v parked=%v", leafName(l), err, parked)
			}
		}

		for _, br := range []validatableBranch{BranchPlain{}, BranchSegregated{}, BranchBuffered{}} {
			bpage := make([]byte, cfg.PageSize)
			if got := br.Build(cfg, bpage, seps, 1); got != len(seps) {
				t.Fatalf("%T Build=%d, want %d", br, got, len(seps))
			}
			var parked error
			_, _, err := br.DescendIdx(cfg, bpage, probeFull, makeTC(&parked))
			if err != nil || !errors.Is(parked, errFault) {
				t.Fatalf("%T DescendIdx on badID failed to park err: structErr=%v parked=%v", br, err, parked)
			}
		}
	})
}
