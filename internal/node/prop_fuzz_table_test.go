package node

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"sync"
	"testing"

	"pgregory.net/rapid"
)

func genLeafConfig(t *rapid.T) *Config {
	pageSizes := []int{4096, 8192, 16384, 65536}
	groupTargets := []int{1, 2, 4, 8, 16, 64}
	sfxWidths := []int{0, 1, 4, 8, 13}
	inlineTs := []int{32, 64, 96}
	enc := rapid.Bool().Draw(t, "encrypted")
	return &Config{
		PageSize:    rapid.SampledFrom(pageSizes).Draw(t, "pageSize"),
		GroupTarget: rapid.SampledFrom(groupTargets).Draw(t, "groupTarget"),
		SuffixWidth: rapid.SampledFrom(sfxWidths).Draw(t, "suffixWidth"),
		InlineT:     rapid.SampledFrom(inlineTs).Draw(t, "inlineT"),
		Checksums:   !enc && rapid.Bool().Draw(t, "checksums"),
		Encrypted:   enc,
	}
}

func genEdgeKey(t *rapid.T, cfg *Config, label string) []byte {
	inlineT := cfg.inlineT()
	kind := rapid.IntRange(0, 7).Draw(t, label+".kind")
	switch kind {
	case 0:
		// Empty key "".
		return []byte{}
	case 1:
		// Short key strictly shorter than SuffixWidth when SuffixWidth > 1.
		n := rapid.IntRange(1, max(1, cfg.SuffixWidth-1)).Draw(t, label+".shortLen")
		return rapid.SliceOfN(rapid.Byte(), n, n).Draw(t, label+".short")
	case 2:
		// Exact SuffixWidth length.
		n := max(1, cfg.SuffixWidth)
		return rapid.SliceOfN(rapid.Byte(), n, n).Draw(t, label+".exactSfx")
	case 3:
		// Shared-prefix cluster to stress delta compression and groupCap rebuilds.
		pfx := bytes.Repeat([]byte{'p'}, min(12, inlineT/2))
		tail := rapid.SliceOfN(rapid.ByteRange('a', 'z'), 2, 6).Draw(t, label+".cluster")
		return append(pfx, tail...)
	case 4:
		// Boundary length InlineT - 1.
		b := rapid.ByteRange('A', 'Z').Draw(t, label+".b")
		last := rapid.Byte().Draw(t, label+".last")
		out := bytes.Repeat([]byte{b}, max(1, inlineT-1))
		out[len(out)-1] = last
		return out
	case 5:
		// Exact InlineT length (resident without KeyExt).
		b := rapid.ByteRange('A', 'Z').Draw(t, label+".b")
		last := rapid.Byte().Draw(t, label+".last")
		out := bytes.Repeat([]byte{b}, inlineT)
		out[len(out)-1] = last
		return out
	case 6:
		// InlineT + 1..16 overflow key sharing identical resident prefix 'O'...
		// so multiple overflow keys tie on resident bytes and exercise TailCompare!
		extra := rapid.IntRange(1, 16).Draw(t, label+".extra")
		tail := rapid.SliceOfN(rapid.Byte(), extra, extra).Draw(t, label+".ovfTail")
		return append(bytes.Repeat([]byte{'O'}, inlineT), tail...)
	default:
		// Overflow key with distinct prefix byte.
		head := rapid.ByteRange(0x10, 0x7e).Draw(t, label+".head")
		extra := rapid.IntRange(1, 12).Draw(t, label+".extra2")
		tail := rapid.SliceOfN(rapid.Byte(), extra, extra).Draw(t, label+".ovfTail2")
		out := bytes.Repeat([]byte{head}, inlineT)
		return append(out, tail...)
	}
}

// TestPropLeafStatefulAlgebra exercises LeafInterleaved and LeafSegregated
// via rapid stateful sequences across Build, Fit, Insert (new + inline/overflow
// overwrites), Delete (down to empty VBase==0), RemapExtents, Search,
// ExtentCount, SuffixBounds, and singleton overflow restart groups.
func TestPropLeafStatefulAlgebra(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		cfg := genLeafConfig(t)
		// Cap 64 KiB page frequency in -short so race runs stay crisp while still testing 64 KiB.
		if testing.Short() && cfg.PageSize == 65536 && rapid.IntRange(0, 3).Draw(t, "thin64k") != 0 {
			cfg.PageSize = 4096
		}
		inlineT := cfg.inlineT()
		layouts := []validatableLeaf{LeafInterleaved{}, LeafSegregated{}}
		l := layouts[rapid.IntRange(0, len(layouts)-1).Draw(t, "layout")]

		type modelVal struct {
			fullKey []byte
			val     []byte
			keyExt  *KeyExtentRef
			valExt  *ExtentRef
		}
		extents := map[UnitID][]byte{}
		nextExt := UnitID(10)
		tc := TailCompare(func(ref KeyExtentRef, keyTail []byte) int {
			return bytes.Compare(extents[ref.Page], keyTail)
		})

		makeEntry := func(fullKey, val []byte, forceValExt bool) modelVal {
			mv := modelVal{fullKey: bytes.Clone(fullKey), val: bytes.Clone(val)}
			if len(fullKey) > inlineT {
				id := nextExt
				nextExt++
				extents[id] = bytes.Clone(fullKey[inlineT:])
				mv.keyExt = &KeyExtentRef{Page: id, Len: uint32(len(fullKey))}
			}
			if forceValExt || len(val) > inlineT {
				id := nextExt
				nextExt++
				extents[id] = bytes.Clone(val)
				mv.valExt = &ExtentRef{Page: id, Len: uint64(len(val))}
			}
			return mv
		}
		toNodeEntry := func(mv modelVal) Entry {
			e := Entry{Key: mv.fullKey, Val: mv.val, KeyExt: mv.keyExt, ValExt: mv.valExt}
			if mv.valExt != nil {
				e.Val = nil
			}
			return e
		}

		page := make([]byte, cfg.PageSize)
		l.Build(cfg, page, nil)
		justBuilt := true
		var sc Scratch
		model := map[string]modelVal{}

		verifyInvariants := func() {
			if err := l.Validate(cfg, page); err != nil {
				t.Fatalf("%s Validate failed: %v", leafName(l), err)
			}
			keys := slices.Sorted(func(yield func(string) bool) {
				for k := range model {
					if !yield(k) {
						return
					}
				}
			})
			if gotCnt := Count(page); gotCnt != len(keys) {
				t.Fatalf("%s Count=%d, want %d", leafName(l), gotCnt, len(keys))
			}
			if len(keys) == 0 && l.Type() == PageLeafSegregated && vbase(page) != 0 {
				t.Fatalf("empty segregated leaf VBase=%d, want 0", vbase(page))
			}

			// Verify ExtentCount, singleton KeyExt groups, and resident cut == InlineT.
			wantExtCnt := 0
			for _, k := range keys {
				mv := model[k]
				if mv.keyExt != nil {
					wantExtCnt++
				}
				if mv.valExt != nil {
					wantExtCnt++
				}
			}
			if gotExt := ExtentCount(page); gotExt != wantExtCnt {
				t.Fatalf("%s ExtentCount=%d, want %d", leafName(l), gotExt, wantExtCnt)
			}

			grpCounts, ok := LeafGroupCounts(cfg, page, nil)
			if !ok {
				t.Fatalf("%s LeafGroupCounts failed", leafName(l))
			}
			nGrps := Groups(page)
			var kb []byte
			var decodedKeys []string
			for g := 0; g < nGrps; g++ {
				grpCnt := int(grpCounts[g])
				inGrp := 0
				if err := l.DecodeGroup(cfg, page, g, &kb, func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef) {
					var fk []byte
					if ke != nil {
						if len(k) != inlineT {
							t.Fatalf("overflow key resident len=%d, want %d", len(k), inlineT)
						}
						if grpCnt != 1 || inGrp != 0 {
							t.Fatalf("overflow key in non-singleton group (cnt=%d idx=%d)", grpCnt, inGrp)
						}
						fk = append(bytes.Clone(k), extents[ke.Page]...)
					} else {
						fk = bytes.Clone(k)
					}
					mv, ok := model[string(fk)]
					if !ok {
						t.Fatalf("decoded unexpected key %x", fk)
					}
					if (ve != nil) != (mv.valExt != nil) {
						t.Fatalf("key %x ValExt presence mismatch", fk)
					}
					if ve == nil && !bytes.Equal(v, mv.val) {
						t.Fatalf("key %x inline val mismatch", fk)
					}
					decodedKeys = append(decodedKeys, string(fk))
					inGrp++
				}); err != nil {
					t.Fatalf("DecodeGroup(%d): %v", g, err)
				}
			}
			if !slices.Equal(decodedKeys, keys) {
				t.Fatalf("decoded keys %d != sorted model %d", len(decodedKeys), len(keys))
			}

			// Verify SuffixBounds conservative cover & empty-interval exactness.
			if cfg.SuffixWidth > 0 {
				pmn, pmx := SuffixBounds(cfg, page)
				hasResidentSfx := false
				hasKeyExt := false
				for _, k := range keys {
					mv := model[k]
					if mv.keyExt != nil {
						hasKeyExt = true
					}
					if len(k) >= cfg.SuffixWidth {
						hasResidentSfx = true
						var reg [8]byte
						sfx := []byte(k)[len(k)-cfg.SuffixWidth:]
						copy(reg[:], sfx[:min(len(sfx), 8)])
						if bytes.Compare(reg[:], pmn[:]) < 0 || bytes.Compare(reg[:], pmx[:]) > 0 {
							t.Fatalf("key suffix region %x outside page bounds [%x, %x]", reg, pmn, pmx)
						}
					}
				}
				if justBuilt && !hasResidentSfx && !hasKeyExt {
					var wantMin, wantMax [8]byte
					for i := range wantMin {
						wantMin[i] = 0xff
					}
					if pmn != wantMin || pmx != wantMax {
						t.Fatalf("freshly built all-short-key page bounds=[%x,%x], want empty sentinel [ff..ff, 00..00]", pmn, pmx)
					}
				}
			}

			// Verify Search hits every resident key.
			for _, k := range keys {
				mv := model[k]
				v, ve, hasVE, ok, err := l.Search(cfg, page, mv.fullKey, &kb, tc)
				if err != nil || !ok {
					t.Fatalf("Search missed present key %x (err=%v)", mv.fullKey, err)
				}
				if mv.valExt != nil {
					if !hasVE || ve != *mv.valExt {
						t.Fatalf("Search ValExt=(%v, %+v), want %+v", hasVE, ve, mv.valExt)
					}
				} else if hasVE || !bytes.Equal(v, mv.val) {
					t.Fatalf("Search inline val mismatch on %x (hasVE=%v)", mv.fullKey, hasVE)
				}
			}
		}

		nSteps := rapid.IntRange(8, 28).Draw(t, "steps")
		for step := 0; step < nSteps; step++ {
			op := rapid.IntRange(0, 5).Draw(t, fmt.Sprintf("op%d", step))
			switch op {
			case 0, 1:
				// Insert or overwrite (if key exists, delete first then insert, matching tree splice/upsert).
				k := genEdgeKey(t, cfg, fmt.Sprintf("k%d", step))
				vLen := rapid.SampledFrom([]int{0, 1, 8, inlineT, inlineT + 5}).Draw(t, fmt.Sprintf("vl%d", step))
				v := bytes.Repeat([]byte{byte(step + 1)}, vLen)
				forceVE := vLen <= inlineT && rapid.IntRange(0, 4).Draw(t, fmt.Sprintf("fve%d", step)) == 0
				mv := makeEntry(k, v, forceVE)

				if _, exists := model[string(k)]; exists {
					_, ok := del(l, cfg, page, &sc, k, tc)
					if !ok {
						t.Fatalf("overwrite pre-delete missed existing key %x", k)
					}
					delete(model, string(k))
				}
				before := bytes.Clone(page)
				if insert(l, cfg, page, &sc, toNodeEntry(mv), tc) {
					model[string(k)] = mv
					justBuilt = false
				} else {
					if !bytes.Equal(page, before) {
						t.Fatalf("refused insert mutated page bytes")
					}
				}

			case 2:
				// Delete existing or non-existing key.
				var target []byte
				if len(model) > 0 && rapid.Bool().Draw(t, fmt.Sprintf("delHit%d", step)) {
					keys := slices.Sorted(func(yield func(string) bool) {
						for k := range model {
							if !yield(k) {
								return
							}
						}
					})
					pick := keys[rapid.IntRange(0, len(keys)-1).Draw(t, fmt.Sprintf("delIdx%d", step))]
					target = []byte(pick)
				} else {
					target = genEdgeKey(t, cfg, fmt.Sprintf("delMiss%d", step))
				}
				_, wantOK := model[string(target)]
				_, gotOK := del(l, cfg, page, &sc, target, tc)
				if gotOK != wantOK {
					t.Fatalf("Delete(%x) ok=%v, want %v", target, gotOK, wantOK)
				}
				if gotOK {
					justBuilt = false
				}
				delete(model, string(target))

			case 3:
				// Rebuild via Fit + Build equivalence check.
				keys := slices.Sorted(func(yield func(string) bool) {
					for k := range model {
						if !yield(k) {
							return
						}
					}
				})
				var es []Entry
				for _, k := range keys {
					es = append(es, toNodeEntry(model[k]))
				}
				lcps := AdjacentLCPs(nil, es)
				fitNil := l.Fit(cfg, es, nil)
				fitLCP := l.Fit(cfg, es, lcps)
				fresh := make([]byte, cfg.PageSize)
				built := l.Build(cfg, fresh, es)
				if fitNil != built || fitLCP != built {
					t.Fatalf("Fit/Build disagreement: fitNil=%d fitLCP=%d built=%d", fitNil, fitLCP, built)
				}
				if built == len(es) {
					copy(page, fresh)
					justBuilt = true
				}

			case 4:
				// RemapExtents shifts every live KeyExt and ValExt page ID by +1000.
				if ew, ok := l.(extentWalker); ok && len(model) > 0 {
					ew.RemapExtents(cfg, page, func(id UnitID) (UnitID, bool) {
						extents[id+1000] = extents[id]
						return id + 1000, true
					})
					for k, mv := range model {
						if mv.keyExt != nil {
							cp := *mv.keyExt
							cp.Page += 1000
							mv.keyExt = &cp
						}
						if mv.valExt != nil {
							cp := *mv.valExt
							cp.Page += 1000
							mv.valExt = &cp
						}
						model[k] = mv
					}
				}

			case 5:
				// Miss probe Search check.
				probe := genEdgeKey(t, cfg, fmt.Sprintf("probe%d", step))
				var kb []byte
				_, _, _, ok, err := l.Search(cfg, page, probe, &kb, tc)
				if err != nil {
					t.Fatalf("Search probe error: %v", err)
				}
				_, wantOK := model[string(probe)]
				if ok != wantOK {
					t.Fatalf("Search(%x) ok=%v, want %v", probe, ok, wantOK)
				}
			}
			verifyInvariants()
		}
	})
}

// TestPropBranchRoutingAndBufferedAlgebra exercises BranchPlain, BranchSegregated,
// and BranchBuffered routing (including KeyExt shared-prefix ties), stable
// BranchBuffered append/spill/merge and newest-wins reads.
func TestPropBranchRoutingAndBufferedAlgebra(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		enc := rapid.Bool().Draw(t, "encrypted")
		ps := rapid.SampledFrom([]int{4096, 8192, 16384, 32768, 65536}).Draw(t, "pageSize")
		if testing.Short() && ps == 65536 && rapid.IntRange(0, 3).Draw(t, "thinBranch64k") != 0 {
			ps = 4096
		}
		manySeps := rapid.IntRange(0, 3).Draw(t, "sepScale") == 0
		manyMsgs := rapid.IntRange(0, 2).Draw(t, "msgScale") == 0
		spillDepth := rapid.IntRange(0, 2).Draw(t, "spillDepth")
		reserve := uint16(ps * rapid.IntRange(0, 19).Draw(t, "reserveCode") / 20)
		if manySeps {
			reserve = max(uint16(1024), uint16(ps*rapid.IntRange(0, 4).Draw(t, "reserveLargeSep")/20))
			if spillDepth >= 2 {
				reserve = max(reserve, uint16(ps/2+64))
			}
		} else if manyMsgs {
			reserve = max(reserve, uint16(min(ps/2+64, 2400)))
		}
		cfg := &Config{
			PageSize:      ps,
			GroupTarget:   4,
			SuffixWidth:   rapid.SampledFrom([]int{0, 4, 8, 13}).Draw(t, "sfx"),
			InlineT:       rapid.SampledFrom([]int{32, 64}).Draw(t, "inlineT"),
			Checksums:     !enc && rapid.Bool().Draw(t, "checksums"),
			Encrypted:     enc,
			BufferFence:   rapid.Bool().Draw(t, "fence"),
			SpillDepth:    spillDepth,
			BufferReserve: reserve,
		}
		inlineT := cfg.inlineT()
		extents := map[UnitID][]byte{}
		nextExt := UnitID(500)
		tc := TailCompare(func(ref KeyExtentRef, keyTail []byte) int {
			return bytes.Compare(extents[ref.Page], keyTail)
		})

		nKeys := rapid.IntRange(2, 20).Draw(t, "nKeys")
		if manySeps {
			if ps >= 8192 {
				nKeys = rapid.IntRange(112, 145).Draw(t, "nKeysLargePage")
			} else {
				nKeys = rapid.IntRange(68, 120).Draw(t, "nKeysLarge")
			}
		}
		seen := map[string]bool{}
		var fullKeys [][]byte
		for i := 0; i < nKeys; i++ {
			var k []byte
			if manySeps && i%19 != 0 {
				k = fmt.Appendf(nil, "k%04d/%02x", i, rapid.Byte().Draw(t, fmt.Sprintf("sb%d", i)))
				if ps >= 8192 {
					// Size inline separator keys to min(inlineT, 48) bytes so >= 110
					// post-InsertSep cells exceed UnitSize (4096 B) and non-vacuously
					// exercise validatePlainCellsLarge64 + multi-word markPlainSpan64.
					target := min(inlineT, 48)
					if len(k) < target {
						k = append(k, bytes.Repeat([]byte{byte('a' + i%23)}, target-len(k))...)
					}
				}
			} else {
				k = genEdgeKey(t, cfg, fmt.Sprintf("sep%d", i))
			}
			if len(k) == 0 {
				k = []byte{byte(i + 1)}
			}
			if !seen[string(k)] {
				seen[string(k)] = true
				fullKeys = append(fullKeys, k)
			}
		}
		if len(fullKeys) == 0 {
			return
		}
		slices.SortFunc(fullKeys, bytes.Compare)

		var seps []Sep
		for i, fk := range fullKeys {
			res := fk
			var ke *KeyExtentRef
			if len(fk) > inlineT {
				res = fk[:inlineT]
				id := nextExt
				nextExt++
				extents[id] = bytes.Clone(fk[inlineT:])
				ke = &KeyExtentRef{Page: id, Len: uint32(len(fk))}
			}
			seps = append(seps, Sep{Key: res, KeyExt: ke, Ptr: UnitID(100 + i)})
		}
		const p0 = UnitID(99)

		for _, br := range []validatableBranch{BranchPlain{}, BranchSegregated{}, BranchBuffered{}} {
			page := make([]byte, cfg.PageSize)
			built := br.Build(cfg, page, seps, p0)
			if fit := br.Fit(cfg, seps); fit != built {
				t.Fatalf("%T Fit=%d != Build=%d", br, fit, built)
			}
			dirtyPage := bytes.Repeat([]byte{0xaa}, cfg.PageSize)
			if br.Build(cfg, dirtyPage, seps, p0) != built || !bytes.Equal(dirtyPage, page) {
				t.Fatalf("%T narrow clear left dirty bytes in page", br)
			}
			if bb, ok := br.(BranchBuffered); ok {
				// Derive the target fill independently from the actual
				// wire gap of each physically encodable prefix.
				want := built
				for want > 2 {
					bb.Build(cfg, page, seps[:want], p0)
					gap := cfg.contentEnd() - pagePrefix(page) - 8*want - pageDataEnd(page)
					if gap >= int(cfg.BufferReserve) {
						break
					}
					want--
				}
				built = bb.BuildPacked(cfg, page, seps, p0)
				if built != want {
					t.Fatalf("reserve %d: built %d separators, want %d", cfg.BufferReserve, built, want)
				}
				if gotFit := bb.FitPacked(cfg, seps); gotFit != built {
					t.Fatalf("reserve %d: FitPacked=%d, want %d", cfg.BufferReserve, gotFit, built)
				}
			}
			if built == 0 {
				t.Fatalf("%T built=0", br)
			}
			if err := br.Validate(cfg, page); err != nil {
				t.Fatalf("%T Validate: %v", br, err)
			}
			fittedFull := fullKeys[:built]
			fittedSeps := seps[:built]
			wantMarked := false
			for _, s := range fittedSeps {
				if s.KeyExt != nil {
					wantMarked = true
					break
				}
			}
			// Splice an interior inline separator via InsertSep so out-of-order
			// cell layouts (validatePlainCellsTail64 and validatePlainCellsLarge64)
			// and segregated/buffered InsertSep paths are exercised before Validate
			// and all downstream reader/fence/routing checks.
			if built >= 3 && (manySeps || rapid.Bool().Draw(t, "spliceSep")) {
				holdIdx := -1
				for idx := 1; idx < built-1; idx++ {
					if fittedSeps[idx].KeyExt == nil {
						holdIdx = idx
						break
					}
				}
				if holdIdx >= 0 {
					withoutHold := make([]Sep, 0, built-1)
					withoutHold = append(withoutHold, fittedSeps[:holdIdx]...)
					withoutHold = append(withoutHold, fittedSeps[holdIdx+1:]...)
					splicedPage := make([]byte, cfg.PageSize)
					if got := br.Build(cfg, splicedPage, withoutHold, p0); got != built-1 {
						t.Fatalf("%T Build(withoutHold)=%d, want %d", br, got, built-1)
					}
					insOK, insErr := br.InsertSep(cfg, splicedPage, fittedSeps[holdIdx], tc)
					if insErr != nil {
						t.Fatalf("%T InsertSep err: %v", br, insErr)
					}
					_, isPlain := br.(BranchPlain)
					wantInsOK := isPlain || !wantMarked
					if insOK != wantInsOK {
						t.Fatalf("%T InsertSep ok=%v, want %v (wantMarked=%v)", br, insOK, wantInsOK, wantMarked)
					}
					if insOK {
						page = splicedPage
						if err := br.Validate(cfg, page); err != nil {
							t.Fatalf("%T post-InsertSep Validate: %v", br, err)
						}
					}
				}
			}
			if got0, err := br.ChildAt(cfg, page, 0); err != nil || got0 != p0 {
				t.Fatalf("%T ChildAt(0)=(%d,%v), want (%d,nil)", br, got0, err, p0)
			}
			var sepKB []byte
			for ci := 1; ci <= built; ci++ {
				gotKid, err := br.ChildAt(cfg, page, ci)
				wantSep, sErr := br.SepAt(cfg, page, ci-1, &sepKB)
				if err != nil || sErr != nil || gotKid != wantSep.Ptr {
					t.Fatalf("%T ChildAt(%d)=(%d,%v), SepAt=(%d,%v)", br, ci, gotKid, err, wantSep.Ptr, sErr)
				}
			}
			for _, badCI := range []int{-1, built + 1} {
				if _, err := br.ChildAt(cfg, page, badCI); !errors.Is(err, ErrStructure) {
					t.Fatalf("%T ChildAt(%d)=%v, want ErrStructure", br, badCI, err)
				}
			}

			// Exact reference-oracle check for AppendChildren and AppendBranchChildren.
			wantKids := make([]UnitID, 1+built)
			wantKids[0] = p0
			for i := 0; i < built; i++ {
				wantKids[i+1] = fittedSeps[i].Ptr
			}
			gotKids, err := br.AppendChildren(cfg, page, []UnitID{777})
			if err != nil || len(gotKids) != 1+len(wantKids) || gotKids[0] != 777 || !slices.Equal(gotKids[1:], wantKids) {
				t.Fatalf("%T AppendChildren=(%v, %v), want [777 %v]", br, gotKids, err, wantKids)
			}
			gotBKids, hasMarked, err := AppendBranchChildren(cfg, page, []UnitID{888})
			if err != nil || hasMarked != wantMarked || len(gotBKids) != 1+len(wantKids) || gotBKids[0] != 888 || !slices.Equal(gotBKids[1:], wantKids) {
				t.Fatalf("%T AppendBranchChildren=(%v, %v, %v), want ([888 %v], %v, nil)", br, gotBKids, hasMarked, err, wantKids, wantMarked)
			}

			// Exact reference-oracle check for VerifyQuiescent and Step*ChildFence on quiescent branch.
			if bb, ok := br.(BranchBuffered); ok {
				if err := bb.VerifyQuiescent(cfg, page, false); err != nil {
					t.Fatalf("quiescent VerifyQuiescent(false): %v", err)
				}
				if err := bb.VerifyQuiescent(cfg, page, true); err != nil {
					t.Fatalf("quiescent VerifyQuiescent(true): %v", err)
				}
			}
			stepFn := StepPlainChildFence
			switch br.(type) {
			case BranchSegregated:
				stepFn = StepSegregatedChildFence
			case BranchBuffered:
				stepFn = StepBufferedChildFence
			}
			for _, badCI := range []int{-1, built + 1} {
				if _, _, _, _, _, err := stepFn(cfg, page, badCI, nil, false, nil, false); !errors.Is(err, ErrStructure) {
					t.Fatalf("%T StepChildFence(%d) = %v, want ErrStructure", br, badCI, err)
				}
			}
			inHi := append(bytes.Clone(fittedFull[built-1]), 0xff)
			hasAncLo := bytes.Compare(fittedFull[0], []byte{0x00}) > 0 && (fittedSeps[0].KeyExt == nil || bytes.Compare(fittedSeps[0].Key, []byte{0x00}) > 0)
			var loBuf, hiBuf []byte
			for ci := 0; ci <= built; ci++ {
				loOut, hasLo, hiOut, hasHi, disarmed, err := stepFn(cfg, page, ci, loBuf, false, hiBuf, false)
				if err != nil {
					t.Fatalf("%T StepChildFence(ci=%d, root): %v", br, ci, err)
				}
				loBuf, hiBuf = loOut, hiOut
				adjOvf := (ci > 0 && fittedSeps[ci-1].KeyExt != nil) || (ci < built && fittedSeps[ci].KeyExt != nil)
				if adjOvf && !disarmed {
					t.Fatalf("%T StepChildFence(ci=%d): adjacent KeyExt did not disarm", br, ci)
				}
				if !wantMarked && disarmed {
					t.Fatalf("%T StepChildFence(ci=%d, root): disarmed without any marked KeyExt separator", br, ci)
				}
				if disarmed {
					if hasLo || hasHi {
						t.Fatalf("%T StepChildFence(ci=%d): disarmed returned hasLo=%v hasHi=%v", br, ci, hasLo, hasHi)
					}
				} else {
					if hasLo != (ci > 0) || (ci > 0 && !bytes.Equal(loOut, fittedSeps[ci-1].Key)) {
						t.Fatalf("%T StepChildFence(ci=%d) lo=(%x,%v), want (%x,%v)", br, ci, loOut, hasLo, fittedSeps[max(0, ci-1)].Key, ci > 0)
					}
					if hasHi != (ci < built) || (ci < built && !bytes.Equal(hiOut, fittedSeps[ci].Key)) {
						t.Fatalf("%T StepChildFence(ci=%d) hi=(%x,%v), want (%x,%v)", br, ci, hiOut, hasHi, fittedSeps[min(built-1, ci)].Key, ci < built)
					}
				}
				// Also verify stepping with incoming ancestor bounds [inLo, inHi).
				loIn := append(loBuf[:0], 0x00)
				hiIn := append(hiBuf[:0], inHi...)
				loOut2, hasLo2, hiOut2, hasHi2, dis2, err2 := stepFn(cfg, page, ci, loIn, hasAncLo, hiIn, true)
				if err2 != nil {
					t.Fatalf("%T StepChildFence(ci=%d, bounded): %v", br, ci, err2)
				}
				loBuf, hiBuf = loOut2, hiOut2
				if adjOvf && !dis2 {
					t.Fatalf("%T StepChildFence(ci=%d, bounded): adjacent KeyExt did not disarm", br, ci)
				}
				if !wantMarked && dis2 {
					t.Fatalf("%T StepChildFence(ci=%d, bounded): disarmed without any marked KeyExt separator", br, ci)
				}
				if dis2 {
					if hasLo2 || hasHi2 {
						t.Fatalf("%T StepChildFence(ci=%d, bounded): disarmed returned hasLo=%v hasHi=%v", br, ci, hasLo2, hasHi2)
					}
				} else {
					wantLo := []byte{0x00}
					wantHasLo := hasAncLo
					if ci > 0 {
						wantLo = fittedSeps[ci-1].Key
						wantHasLo = true
					}
					wantHi := inHi
					if ci < built {
						wantHi = fittedSeps[ci].Key
					}
					if hasLo2 != wantHasLo || (wantHasLo && !bytes.Equal(loOut2, wantLo)) || !hasHi2 || !bytes.Equal(hiOut2, wantHi) {
						t.Fatalf("%T StepChildFence(ci=%d, bounded) = ([%x,%v), [%x,%v)), want ([%x,%v), [%x,true))",
							br, ci, loOut2, hasLo2, hiOut2, hasHi2, wantLo, wantHasLo, wantHi)
					}
				}
			}

			oracleChild := func(probe []byte) (int, UnitID) {
				idx := sort.Search(len(fittedFull), func(i int) bool {
					return bytes.Compare(fittedFull[i], probe) > 0
				})
				if idx == 0 {
					return -1, p0
				}
				return idx - 1, fittedSeps[idx-1].Ptr
			}

			// Test exact separator probes, predecessor probes, successor probes, and random probes.
			var probes [][]byte
			probes = append(probes, []byte{}, []byte{0xff, 0xff, 0xff})
			for _, fk := range fittedFull {
				probes = append(probes, fk)
				probes = append(probes, append(bytes.Clone(fk), 0x00))
				if len(fk) > 1 {
					probes = append(probes, fk[:len(fk)-1])
				}
			}
			for p := 0; p < 8; p++ {
				probes = append(probes, genEdgeKey(t, cfg, fmt.Sprintf("bprobe%d", p)))
			}
			checkRouting := func() {
				t.Helper()
				for _, pr := range probes {
					wantIdx, wantPtr := oracleChild(pr)
					gotIdx, gotPtr, err := br.DescendIdx(cfg, page, pr, tc)
					if err != nil || gotIdx != wantIdx || gotPtr != wantPtr {
						t.Fatalf("%T DescendIdx(%x)=(%d,%d,%v), want (%d,%d,nil)",
							br, pr, gotIdx, gotPtr, err, wantIdx, wantPtr)
					}
				}
			}
			checkRouting()

			if _, ok := br.(BranchBuffered); ok {
				winLo, winHi, winOK, winErr := windowOf(cfg, page)
				if !winOK || winErr != nil {
					t.Fatalf("missing buffer window: ok=%v err=%v", winOK, winErr)
				}
				useLargeMsgs := manyMsgs && (winHi-winLo >= 1600)
				largeInPageRun := useLargeMsgs && (winHi-winLo >= UnitSize+1024)
				nMsgs := rapid.IntRange(6, 36).Draw(t, "nMsgs")
				if useLargeMsgs {
					nMsgs = rapid.IntRange(68, 96).Draw(t, "nMsgsLarge") * (cfg.SpillDepth + 1)
				}
				msgs := make([]Msg, nMsgs)
				for mIdx := 0; mIdx < nMsgs; mIdx++ {
					var mk []byte
					if useLargeMsgs {
						mk = fmt.Appendf(nil, "m%04d/%02x", mIdx%113, byte(mIdx))
					} else {
						mk = genEdgeKey(t, cfg, fmt.Sprintf("mk%d", mIdx))
					}
					op := byte(1) // opPut
					var mv []byte
					if rapid.IntRange(0, 3).Draw(t, fmt.Sprintf("mop%d", mIdx)) == 0 {
						op = 2 // opDel
					} else if largeInPageRun {
						// Guarantee > UnitSize (4096 B) packed message bytes on the
						// in-page 0x05 run (even at SpillDepth == 0) so validateRunLarge
						// is exercised directly on BranchBuffered.ValidateMessages.
						mv = bytes.Repeat([]byte{byte(mIdx + 1)}, 72)
					} else if useLargeMsgs {
						mv = []byte{byte(mIdx + 1), byte(mIdx>>8 + 1)}
					} else {
						vLen := rapid.SampledFrom([]int{2, 64, 384}).Draw(t, fmt.Sprintf("mvl%d", mIdx))
						mv = bytes.Repeat([]byte{byte(mIdx + 1)}, vLen)
					}
					msgs[mIdx] = Msg{Op: op, Key: mk, Val: mv}
				}
				checkBufferedAlgebra(t, cfg, page, msgs)
				checkRouting()
			}
		}
	})
}

func checkBufferedAlgebra(t *rapid.T, cfg *Config, page []byte, msgs []Msg) {
	t.Helper()
	bb := BranchBuffered{}
	var sc Scratch
	var chain []ChainPage
	if cfg.SpillDepth > 0 {
		chain = []ChainPage{{ID: 777, Buf: newEmptySidecar(cfg)}}
		if !setSidecar(bb, cfg, page, chain[0].Buf, chain[0].ID) {
			t.Fatal("link refused on empty branch")
		}
	}
	lo, hi, ok, err := windowOf(cfg, page)
	if !ok || err != nil {
		t.Fatalf("missing buffer window: %v", err)
	}
	// Split the generated stream across runs. A distinct put of the first
	// key pads each run to be spilled exactly full, even at 64 KiB.
	var arrivals []Msg
	next := 0
	wantIn := 0
	for run := 0; run <= cfg.SpillDepth; run++ {
		start := next
		room := hi - lo - 4 - 7 - len(msgs[0].Key) // trailer, slot and record header, key
		for next < len(msgs)*(run+1)/(cfg.SpillDepth+1) {
			cost := 7 + len(msgs[next].Key) + len(msgs[next].Val)
			if cost >= room { // leave at least one byte to distinguish the put
				break
			}
			room -= cost
			next++
		}
		if next == start {
			t.Fatal("no generated message fits in run")
		}
		if run == cfg.SpillDepth {
			room = 1
		}
		tag := Msg{Op: 1, Key: msgs[0].Key, Val: bytes.Repeat([]byte{0xf0 + byte(run)}, room)}
		if appendMessage(bb, cfg, page, tag) != (run == 0) {
			t.Fatalf("unexpected append result starting run %d", run)
		}
		if run > 0 {
			if run > 1 {
				if spillMessage(bb, cfg, page, chain[0].Buf, &sc, tag) {
					t.Fatal("two full branch runs fit one sidecar")
				}
				head := ChainPage{ID: chain[0].ID + 1, Buf: newEmptySidecar(cfg)}
				if !SetSidecarNext(head.Buf, chain[0].ID) || !relinkSidecar(bb, cfg, page, head.ID) {
					t.Fatal("chain extension refused")
				}
				chain = append([]ChainPage{head}, chain...)
			}
			if !spillMessage(bb, cfg, page, chain[0].Buf, &sc, tag) {
				t.Fatalf("spill %d refused on fresh head", run)
			}
			if got := sidecarCount(cfg, chain[0].Buf); got != wantIn {
				t.Fatalf("spill %d moved %d messages, want %d", run, got, wantIn)
			}
		}
		arrivals = append(arrivals, tag)
		for _, m := range msgs[start:next] {
			if !appendMessage(bb, cfg, page, m) {
				t.Fatalf("fitting append refused in run %d", run)
			}
			arrivals = append(arrivals, m)
		}
		wantIn = 1 + next - start
	}
	if next < len(msgs) && appendMessage(bb, cfg, page, msgs[next]) {
		t.Fatal("append exceeded the modeled window")
	}
	checkBufferedRuns(t, cfg, page, chain, &sc, arrivals)
}

// Check the links independently: MergedRun consumes already-resolved pages.
// Compare all arrivals in stable key order and point reads in newest-first order.
func checkBufferedRuns(t rapid.TB, cfg *Config, page []byte, chain []ChainPage, sc *Scratch, arrivals []Msg) {
	t.Helper()
	bb := BranchBuffered{}
	msgCheck := func(m Msg) error {
		if m.Op != 1 && m.Op != 2 {
			return StructError("bad message op")
		}
		return nil
	}
	if err := bb.Validate(cfg, page); err != nil {
		t.Fatalf("BranchBuffered post-msg Validate: %v", err)
	}
	if err := bb.ValidateMessages(cfg, page, msgCheck); err != nil {
		t.Fatalf("BranchBuffered ValidateMessages: %v", err)
	}
	// Non-quiescent 0x05 branch must be rejected by VerifyQuiescent and StepBufferedChildFence.
	if err := bb.VerifyQuiescent(cfg, page, false); !errors.Is(err, ErrStructure) {
		t.Fatalf("active BranchBuffered VerifyQuiescent(false) = %v, want ErrStructure", err)
	}
	if err := bb.VerifyQuiescent(cfg, page, true); !errors.Is(err, ErrStructure) {
		t.Fatalf("active BranchBuffered VerifyQuiescent(true) = %v, want ErrStructure", err)
	}
	if _, _, _, _, _, err := StepBufferedChildFence(cfg, page, 0, nil, false, nil, false); !errors.Is(err, ErrStructure) {
		t.Fatalf("active BranchBuffered StepBufferedChildFence = %v, want ErrStructure", err)
	}
	if fenced(page) != cfg.BufferFence || armed(page) != cfg.BufferFence {
		t.Fatalf("live buffer fence flags %#x, configured %v", page[1], cfg.BufferFence)
	}
	id, linked := sidecar(bb, cfg, page)
	if linked != (cfg.SpillDepth > 0) || len(chain) != cfg.SpillDepth || bufferCount(bb, cfg, page) == 0 {
		t.Fatalf("expected live branch with chain depth %d", cfg.SpillDepth)
	}
	for _, p := range chain {
		if id != p.ID || sidecarCount(cfg, p.Buf) == 0 {
			t.Fatalf("expected populated sidecar %d, link %d", p.ID, id)
		}
		if err := ValidateSidecarMessages(cfg, p.Buf, msgCheck); err != nil {
			t.Fatalf("ValidateSidecarMessages(%d): %v", p.ID, err)
		}
		id = SidecarNext(p.Buf)
	}
	if id != 0 {
		t.Fatalf("unexpected chain tail %d", id)
	}
	latest := map[string]Msg{}
	for _, m := range arrivals {
		latest[string(m.Key)] = m
	}
	checkMessageOrder(t, mergedRun(bb, cfg, page, chain, sc, nil), arrivals)
	for k, want := range latest {
		if cfg.BufferFence {
			// A point miss in the in-page run still consults the sidecars.
			// Check the band itself covers their keys too.
			off := cfg.contentEnd() - pagePrefix(page) - 8*pageCount(page) - 50
			if skip, ok := fenceSkip(page, off, want.Key); skip || !ok {
				t.Fatalf("fence excludes buffered key %x", k)
			}
		}
		got, ok, err := bb.BufferRead(cfg, page, want.Key)
		if err != nil {
			t.Fatalf("BufferRead(%x) = %v", want.Key, err)
		}
		for _, p := range chain {
			if ok {
				break
			}
			got, ok = sidecarRead(cfg, p.Buf, want.Key)
		}
		if !ok || !sameMessage(got, want) {
			t.Fatalf("missing or stale message for key %x", k)
		}
	}
	inCnt, err := bb.BufferCount(cfg, page)
	if err != nil {
		t.Fatalf("BufferCount: %v", err)
	}
	inMsgs := make([]Msg, inCnt)
	for i := 0; i < inCnt; i++ {
		im, err := bb.BufferAt(cfg, page, i)
		if err != nil {
			t.Fatalf("BufferAt(%d): %v", i, err)
		}
		inMsgs[i] = im
	}
	var epFirst, epLast Msg
	if epN, err := bb.BufferEndpoints(cfg, page, &epFirst, &epLast); err != nil || epN != inCnt || !sameMessage(epFirst, inMsgs[0]) || !sameMessage(epLast, inMsgs[inCnt-1]) {
		t.Fatalf("BufferEndpoints=(%d, %v), want (%d, nil) matching endpoints", epN, err, inCnt)
	}
	seekProbes := [][]byte{{}, {0xff, 0xff, 0xff}}
	for k := range latest {
		pk := []byte(k)
		seekProbes = append(seekProbes, pk, append(bytes.Clone(pk), 0x00))
	}
	for _, probe := range seekProbes {
		wantLB := sort.Search(inCnt, func(i int) bool {
			return bytes.Compare(inMsgs[i].Key, probe) >= 0
		})
		var prevM, curM Msg
		gotLB, hasPrev, hasCur, err := bb.BufferSeek(cfg, page, inCnt, probe, msgCheck, &prevM, &curM)
		if err != nil || gotLB != wantLB || hasPrev != (wantLB > 0) || hasCur != (wantLB < inCnt) {
			t.Fatalf("BufferSeek(%x) = (%d, %v, %v, %v), want (%d, %v, %v, nil)",
				probe, gotLB, hasPrev, hasCur, err, wantLB, wantLB > 0, wantLB < inCnt)
		}
		if hasPrev && !sameMessage(prevM, inMsgs[wantLB-1]) {
			t.Fatalf("BufferSeek(%x) prev mismatch", probe)
		}
		if hasCur && !sameMessage(curM, inMsgs[wantLB]) {
			t.Fatalf("BufferSeek(%x) cur mismatch", probe)
		}
	}
	for _, p := range chain {
		sCnt := sidecarCount(cfg, p.Buf)
		sMsgs := make([]Msg, sCnt)
		for i := 0; i < sCnt; i++ {
			sm, err := SidecarAt(cfg, p.Buf, i)
			if err != nil {
				t.Fatalf("SidecarAt(%d): %v", i, err)
			}
			sMsgs[i] = sm
		}
		var sFirst, sLast Msg
		if sEpN, err := SidecarEndpoints(cfg, p.Buf, &sFirst, &sLast); err != nil || sEpN != sCnt || !sameMessage(sFirst, sMsgs[0]) || !sameMessage(sLast, sMsgs[sCnt-1]) {
			t.Fatalf("SidecarEndpoints=(%d, %v), want (%d, nil) matching endpoints", sEpN, err, sCnt)
		}
		for _, probe := range seekProbes {
			wantSLB := sort.Search(sCnt, func(i int) bool {
				return bytes.Compare(sMsgs[i].Key, probe) >= 0
			})
			var sPrev, sCur Msg
			gotSLB, hasSPrev, hasSCur, err := SidecarSeek(cfg, p.Buf, sCnt, probe, msgCheck, &sPrev, &sCur)
			if err != nil || gotSLB != wantSLB || hasSPrev != (wantSLB > 0) || hasSCur != (wantSLB < sCnt) {
				t.Fatalf("SidecarSeek(%x) = (%d, %v, %v, %v), want (%d, %v, %v, nil)",
					probe, gotSLB, hasSPrev, hasSCur, err, wantSLB, wantSLB > 0, wantSLB < sCnt)
			}
			if hasSPrev && !sameMessage(sPrev, sMsgs[wantSLB-1]) {
				t.Fatalf("SidecarSeek(%x) prev mismatch", probe)
			}
			if hasSCur && !sameMessage(sCur, sMsgs[wantSLB]) {
				t.Fatalf("SidecarSeek(%x) cur mismatch", probe)
			}
		}
	}
}

// FuzzNodeCorruptPageNoPanic mutates built node/sidecar pages and raw byte
// buffers across all 6 page types (0x01..0x05, 0x07), verifying:
//  1. Validate never panics on any PageSize slice, and any error wraps ErrCorrupt;
//  2. Any page accepted by Validate never panics in Search, DecodeAll, DescendIdx,
//     Sidecar, or MergedRun.
func FuzzNodeCorruptPageNoPanic(f *testing.F) {
	f.Add(byte(0x01), byte(0x00), []byte{0x02, 0x00, 0x10, 0xff})
	f.Add(byte(0x02), byte(0x08), []byte{0x08, 0x00, 0x01, 0x7f, 0x04, 0x80})
	f.Add(byte(0x03), byte(0x00), []byte{0x03, 0x01, 0x06, 0xff, 0x07, 0xff})
	f.Add(byte(0x04), byte(0x04), []byte{0x04, 0x10, 0x05, 0x20})
	f.Add(byte(0x05), byte(0x09), []byte{0x01, 0x03, 0x06, 0x40, 0x12, 0x05})
	f.Add(byte(0x07), byte(0x00), []byte{0x02, 0x10, 0x06, 0xff})
	// 32 KiB and 64 KiB + Encrypted=true + BufferFence=true seeds (covering segbHeapMax 0x8000).
	f.Add(byte(0x04), byte(0x72), []byte{0x80, 0x00, 0xff, 0x00, 0x06, 0x80})
	f.Add(byte(0x05), byte(0x9a), []byte{0xff, 0xd8, 0x01, 0x00, 0x07, 0x80})

	pageSizes := [5]int{4096, 8192, 16384, 32768, 65536}
	type goldenEntry struct {
		pages [][]byte
		side  []byte
	}
	var (
		goldenMu sync.Mutex
		golden   = map[byte]goldenEntry{}
	)
	getGolden := func(key byte, cfg *Config) goldenEntry {
		goldenMu.Lock()
		defer goldenMu.Unlock()
		if g, ok := golden[key]; ok {
			return g
		}
		pages, side := builtPages(cfg)
		g := goldenEntry{pages: pages, side: side}
		golden[key] = g
		return g
	}

	f.Fuzz(func(t *testing.T, ptype, cfgBits byte, muts []byte) {
		psIdx := int(cfgBits>>5) % len(pageSizes)
		enc := cfgBits&0x10 != 0
		sfxW := 0
		if cfgBits&0x08 != 0 {
			sfxW = 8
		}
		cfg := &Config{
			PageSize:    pageSizes[psIdx],
			GroupTarget: 4,
			SuffixWidth: sfxW,
			Checksums:   !enc && cfgBits&0x01 != 0,
			Encrypted:   enc,
			BufferFence: cfgBits&0x02 != 0,
			SpillDepth:  1,
		}
		gKey := byte(psIdx)<<5 | (cfgBits & 0x1b)
		g := getGolden(gKey, cfg)
		pages, side := g.pages, g.side
		var base []byte
		switch ptype % 7 {
		case 0, 1, 2, 3, 4:
			for _, p := range pages {
				if p[0] == (ptype%5)+1 {
					base = bytes.Clone(p)
					break
				}
			}
		case 5:
			base = bytes.Clone(side)
		default:
			base = make([]byte, cfg.PageSize)
			copy(base, muts)
		}
		if len(base) != cfg.PageSize {
			base = make([]byte, cfg.PageSize)
		}
		page := base[:cfg.PageSize:cfg.PageSize]
		for i := 0; i+2 < len(muts); i += 3 {
			off := (int(muts[i])<<8 | int(muts[i+1])) % cfg.PageSize
			page[off] ^= muts[i+2]
		}

		tc := TailCompare(func(KeyExtentRef, []byte) int { return 0 })
		var kb []byte
		var sc Scratch
		sc.ensure(cfg)
		checkVerdict := func(where string, err error) {
			if err != nil && (!errors.Is(err, ErrCorrupt) || (!errors.Is(err, ErrStructure) && !errors.Is(err, ErrDigest))) {
				t.Fatalf("%s error %v does not wrap ErrCorrupt+(ErrStructure|ErrDigest)", where, err)
			}
		}
		msgCheck := func(m Msg) error {
			if m.Op != 1 && m.Op != 2 {
				return StructError("bad message op")
			}
			return nil
		}
		checkStepVerdicts := func(stepFn func(*Config, []byte, int, []byte, bool, []byte, bool) ([]byte, bool, []byte, bool, bool, error), scnt int) {
			var loScratch, hiScratch [32]byte
			for _, ci := range []int{-1, 0, 1, scnt, scnt + 1} {
				_, _, _, _, _, err := stepFn(cfg, page, ci, nil, false, nil, false)
				checkVerdict("StepChildFence(root)", err)
				_, _, _, _, _, err = stepFn(cfg, page, ci, append(loScratch[:0], "a"...), true, append(hiScratch[:0], "zzz"...), true)
				checkVerdict("StepChildFence(bounded)", err)
			}
		}
		checkReaderVerdicts := func() {
			_, _, bErr := AppendBranchChildren(cfg, page, nil)
			checkVerdict("AppendBranchChildren", bErr)
			switch TypeOf(page) {
			case PageLeafInterleaved:
				_, _, _, _, err := LeafInterleaved{}.Search(cfg, page, []byte("k00010"), &kb, tc)
				checkVerdict("LeafInterleaved.Search", err)
				checkVerdict("LeafInterleaved.DecodeAll", LeafInterleaved{}.DecodeAll(cfg, page, &kb, func(_, _ []byte, _ *KeyExtentRef, _ *ExtentRef) {}))
			case PageLeafSegregated:
				_, _, _, _, err := LeafSegregated{}.Search(cfg, page, []byte("k00010"), &kb, tc)
				checkVerdict("LeafSegregated.Search", err)
				checkVerdict("LeafSegregated.DecodeAll", LeafSegregated{}.DecodeAll(cfg, page, &kb, func(_, _ []byte, _ *KeyExtentRef, _ *ExtentRef) {}))
			case PageBranchPlain:
				bp := BranchPlain{}
				_, _, err := bp.DescendIdx(cfg, page, []byte("k00010"), tc)
				checkVerdict("BranchPlain.DescendIdx", err)
				checkVerdict("BranchPlain.DecodeAll", bp.DecodeAll(cfg, page, &kb, func(Sep) {}))
				_, err = bp.AppendChildren(cfg, page, nil)
				checkVerdict("BranchPlain.AppendChildren", err)
				checkStepVerdicts(StepPlainChildFence, bp.SepCount(cfg, page))
			case PageBranchSegBase:
				bs := BranchSegregated{}
				_, _, err := bs.DescendIdx(cfg, page, []byte("k00010"), tc)
				checkVerdict("BranchSegregated.DescendIdx", err)
				checkVerdict("BranchSegregated.DecodeAll", bs.DecodeAll(cfg, page, &kb, func(Sep) {}))
				_, err = bs.AppendChildren(cfg, page, nil)
				checkVerdict("BranchSegregated.AppendChildren", err)
				checkStepVerdicts(StepSegregatedChildFence, bs.SepCount(cfg, page))
			case PageBranchSegBuffer:
				bb := BranchBuffered{}
				_, _, err := bb.DescendIdx(cfg, page, []byte("k00010"), tc)
				checkVerdict("BranchBuffered.DescendIdx", err)
				checkVerdict("BranchBuffered.DecodeAll", bb.DecodeAll(cfg, page, &kb, func(Sep) {}))
				_, err = bb.AppendChildren(cfg, page, nil)
				checkVerdict("BranchBuffered.AppendChildren", err)
				checkStepVerdicts(StepBufferedChildFence, bb.SepCount(cfg, page))
				checkVerdict("BranchBuffered.VerifyQuiescent(false)", bb.VerifyQuiescent(cfg, page, false))
				checkVerdict("BranchBuffered.VerifyQuiescent(true)", bb.VerifyQuiescent(cfg, page, true))
				checkVerdict("BranchBuffered.ValidateMessages", bb.ValidateMessages(cfg, page, msgCheck))
				var m0, m1 Msg
				n, eErr := bb.BufferEndpoints(cfg, page, &m0, &m1)
				checkVerdict("BranchBuffered.BufferEndpoints", eErr)
				_, _, _, skErr := bb.BufferSeek(cfg, page, n, []byte("k00010"), msgCheck, &m0, &m1)
				checkVerdict("BranchBuffered.BufferSeek", skErr)
				_, _, serr := bb.Sidecar(cfg, page)
				checkVerdict("BranchBuffered.Sidecar", serr)
				_, merr := bb.MergedRun(cfg, page, nil, &sc, nil)
				checkVerdict("BranchBuffered.MergedRun", merr)
			case PageBufferSidecar:
				checkVerdict("ValidateSidecarMessages", ValidateSidecarMessages(cfg, page, msgCheck))
				var m0, m1 Msg
				n, eErr := SidecarEndpoints(cfg, page, &m0, &m1)
				checkVerdict("SidecarEndpoints", eErr)
				_, _, _, skErr := SidecarSeek(cfg, page, n, []byte("k00010"), msgCheck, &m0, &m1)
				checkVerdict("SidecarSeek", skErr)
			}
		}

		sideCopy := cappedPage(side)
		verr := validateAny(cfg, page)
		if verr != nil {
			checkVerdict("Validate", verr)
			// Also verify every concrete validator wraps ErrCorrupt+ErrStructure on foreign/unknown types.
			for _, v := range []error{
				LeafInterleaved{}.Validate(cfg, page),
				LeafSegregated{}.Validate(cfg, page),
				BranchPlain{}.Validate(cfg, page),
				BranchSegregated{}.Validate(cfg, page),
				BranchBuffered{}.Validate(cfg, page),
				BranchBuffered{}.ValidateMessages(cfg, page, msgCheck),
				ValidateSidecarMessages(cfg, page, msgCheck),
			} {
				checkVerdict("ConcreteValidate", v)
			}
			checkReaderVerdicts()
			readEverything(cfg, page, sideCopy)
			return
		}

		// Validate accepted page: all readers and writers must run without panicking.
		checkReaderVerdicts()
		readEverything(cfg, page, sideCopy)
		writeEverything(cfg, page, sideCopy)
	})
}

// TestNodeKeyAndInlineTBoundaryTable pins exact key/value inline-vs-overflow
// boundaries, empty-key/empty-value encoding, and DeriveInlineT geometry invariants.
func TestNodeKeyAndInlineTBoundaryTable(t *testing.T) {
	// 1. Config.Validate boundary table.
	cfgCases := []struct {
		name    string
		cfg     Config
		wantErr bool
	}{
		{"valid-4k", Config{PageSize: 4096, GroupTarget: 16}, false},
		{"valid-64k-group1-maxspill", Config{PageSize: 65536, GroupTarget: 1, SpillDepth: MaxSpillDepth}, false},
		{"bad-pagesize-2048", Config{PageSize: 2048, GroupTarget: 16}, true},
		{"bad-pagesize-nonpow2", Config{PageSize: 12288, GroupTarget: 16}, true},
		{"bad-pagesize-128k", Config{PageSize: 131072, GroupTarget: 16}, true},
		{"bad-grouptarget-0", Config{PageSize: 4096, GroupTarget: 0}, true},
		{"bad-grouptarget-256", Config{PageSize: 4096, GroupTarget: 256}, true},
		{"bad-neg-suffix", Config{PageSize: 4096, GroupTarget: 16, SuffixWidth: -1}, true},
		{"bad-spill-neg", Config{PageSize: 4096, GroupTarget: 16, SpillDepth: -1}, true},
		{"bad-spill-over", Config{PageSize: 4096, GroupTarget: 16, SpillDepth: MaxSpillDepth + 1}, true},
		{"bad-inlinet-neg", Config{PageSize: 4096, GroupTarget: 16, InlineT: -1}, true},
		{"bad-inlinet-below-head4", Config{PageSize: 4096, GroupTarget: 16, InlineT: 3}, true},
		{"valid-inlinet-head4", Config{PageSize: 4096, GroupTarget: 16, InlineT: 4}, false},
		{"bad-inlinet-over-max", Config{PageSize: 4096, GroupTarget: 16, InlineT: 4096}, true},
	}
	for _, tc := range cfgCases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cfg.Validate()
			if (err != nil) != tc.wantErr {
				t.Fatalf("Validate(%+v) err=%v, wantErr=%v", tc.cfg, err, tc.wantErr)
			}
		})
	}

	// 2. Key/value boundary lengths across both leaf layouts and geometries (including Encrypted=true).
	for _, pageSize := range []int{4096, 65536} {
		for _, mode := range []int{0, 1, 2} {
			for _, sfxW := range []int{0, 8} {
				cfg := &Config{
					PageSize:    pageSize,
					GroupTarget: 4,
					SuffixWidth: sfxW,
					Checksums:   mode == 1,
					Encrypted:   mode == 2,
				}
				inlineT := cfg.InlineThreshold()
				if inlineT < 100 {
					t.Fatalf("unexpectedly tiny InlineThreshold=%d for %+v", inlineT, cfg)
				}
				keyLens := []int{0, 1, max(0, sfxW-1), sfxW, inlineT - 1, inlineT, inlineT + 1}
				for _, l := range []validatableLeaf{LeafInterleaved{}, LeafSegregated{}} {
					for _, kl := range keyLens {
						// DeriveInlineT guarantees any two worst-case entries fit one page.
						page := make([]byte, cfg.PageSize)
						extents := map[UnitID][]byte{}
						tc := TailCompare(func(ref KeyExtentRef, tail []byte) int {
							return bytes.Compare(extents[ref.Page], tail)
						})
						var es []Entry
						for pairIdx, pfxByte := range []byte{'a', 'z'} {
							var k []byte
							if kl == 0 && pairIdx == 0 {
								k = []byte{}
							} else {
								k = bytes.Repeat([]byte{pfxByte}, max(1, kl))
							}
							e := Entry{Key: k, Val: []byte{}}
							if len(k) > inlineT {
								id := UnitID(10 + pairIdx)
								extents[id] = bytes.Clone(k[inlineT:])
								e.KeyExt = &KeyExtentRef{Page: id, Len: uint32(len(k))}
							}
							es = append(es, e)
						}
						if built := l.Build(cfg, page, es); built != len(es) {
							t.Fatalf("ps=%d mode=%d sfx=%d %s kl=%d: built %d/%d",
								pageSize, mode, sfxW, leafName(l), kl, built, len(es))
						}
						if err := l.Validate(cfg, page); err != nil {
							t.Fatalf("Validate: %v", err)
						}
						var kb []byte
						for _, e := range es {
							_, _, _, ok, err := l.Search(cfg, page, e.Key, &kb, tc)
							if err != nil || !ok {
								t.Fatalf("Search key len %d failed: ok=%v err=%v", len(e.Key), ok, err)
							}
						}
					}
				}
			}
		}
	}

	// 3. Exhaustive DeriveInlineT + MaxInlineVal two-entry leaf and two-separator
	// branch fit matrix across 4..64 KiB, Encrypted, Checksums, BufferFence, and SuffixWidth.
	allLeaves := []validatableLeaf{LeafInterleaved{}, LeafSegregated{}}
	allBranches := []validatableBranch{BranchPlain{}, BranchSegregated{}, BranchBuffered{}}
	for _, pageSize := range []int{4096, 8192, 16384, 32768, 65536} {
		for _, mode := range []int{0, 1, 2} { // plain, checksums, encrypted (40B AEAD trailer)
			for _, fence := range []bool{false, true} {
				for _, sfxW := range []int{0, 8, 16} {
					for _, l := range allLeaves {
						for _, br := range allBranches {
							cfg := &Config{
								PageSize:    pageSize,
								GroupTarget: 1, // worst-case: every entry is a restart entry!
								SuffixWidth: sfxW,
								LeafType:    l.Type(),
								BranchType:  br.Type(),
								Checksums:   mode == 1,
								Encrypted:   mode == 2,
								BufferFence: fence,
								SpillDepth:  2,
							}
							if err := cfg.Validate(); err != nil {
								t.Fatalf("Validate(%+v): %v", cfg, err)
							}
							inlineT := DeriveInlineT(cfg)
							page := make([]byte, pageSize)

							// (a) Two worst-case overflow leaf entries (KeyExt + ValExt).
							ovfEntries := []Entry{
								{
									Key:    bytes.Repeat([]byte{'a'}, inlineT),
									KeyExt: &KeyExtentRef{Page: 10, Len: uint32(inlineT + 64)},
									ValExt: &ExtentRef{Page: 20, Len: 8192},
								},
								{
									Key:    bytes.Repeat([]byte{'z'}, inlineT),
									KeyExt: &KeyExtentRef{Page: 11, Len: uint32(inlineT + 64)},
									ValExt: &ExtentRef{Page: 21, Len: 8192},
								},
							}
							if built := l.Build(cfg, page, ovfEntries); built != 2 {
								t.Fatalf("leaf overflow fit (%+v): built=%d, want 2", cfg, built)
							}
							if err := l.Validate(cfg, page); err != nil {
								t.Fatalf("leaf overflow Validate (%+v): %v", cfg, err)
							}

							// (b) Two worst-case MaxInlineVal leaf entries at keyLen == inlineT.
							maxInVal := MaxInlineVal(inlineT, inlineT)
							inEntries := []Entry{
								{
									Key: bytes.Repeat([]byte{'b'}, inlineT),
									Val: bytes.Repeat([]byte{'v'}, maxInVal),
								},
								{
									Key: bytes.Repeat([]byte{'y'}, inlineT),
									Val: bytes.Repeat([]byte{'w'}, maxInVal),
								},
							}
							if built := l.Build(cfg, page, inEntries); built != 2 {
								t.Fatalf("leaf MaxInlineVal(%d) fit (%+v): built=%d, want 2", maxInVal, cfg, built)
							}
							if err := l.Validate(cfg, page); err != nil {
								t.Fatalf("leaf MaxInlineVal Validate (%+v): %v", cfg, err)
							}

							// (c) Two worst-case zero-shared-prefix overflow branch separators.
							seps := []Sep{
								{
									Key:    bytes.Repeat([]byte{'a'}, inlineT),
									KeyExt: &KeyExtentRef{Page: 30, Len: uint32(inlineT + 64)},
									Ptr:    101,
								},
								{
									Key:    bytes.Repeat([]byte{'z'}, inlineT),
									KeyExt: &KeyExtentRef{Page: 31, Len: uint32(inlineT + 64)},
									Ptr:    102,
								},
							}
							if built := br.Build(cfg, page, seps, 100); built != 2 {
								t.Fatalf("branch %T overflow fit (%+v): built=%d, want 2", br, cfg, built)
							}
							if bb, ok := br.(BranchBuffered); ok {
								cfg.BufferReserve = uint16(pageSize * 95 / 100)
								if built := bb.BuildPacked(cfg, page, seps, 100); built != 2 {
									t.Fatalf("reserved overflow fit (%+v): built=%d, want 2", cfg, built)
								}
							}
							if err := br.Validate(cfg, page); err != nil {
								t.Fatalf("branch %T overflow Validate (%+v): %v", br, cfg, err)
							}
						}
					}
				}
			}
		}
	}
}

func TestLCPAndCompareLCPWordBoundaries(t *testing.T) {
	refLCP := func(a, b []byte) int {
		n := min(len(a), len(b))
		i := 0
		for i < n && a[i] == b[i] {
			i++
		}
		return i
	}
	lengths := []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 15, 16, 17, 23, 24, 25, 31, 32, 33, 64, 65, 2500}
	pairs := [][2]byte{{0x00, 0x01}, {0x00, 0xff}, {0x7f, 0x80}, {0xfe, 0xff}}
	for _, la := range lengths {
		base := make([]byte, la)
		for i := range base {
			base[i] = byte(i*31 + 7)
		}
		// Equal and prefix cases across all lb.
		for _, lb := range lengths {
			b := make([]byte, lb)
			copy(b, base)
			for i := la; i < lb; i++ {
				b[i] = byte(i*17 + 3)
			}
			wantL := min(la, lb)
			if got := LCP(base, b); got != wantL {
				t.Fatalf("LCP(%d,%d) = %d, want %d", la, lb, got, wantL)
			}
			cmp, gotCL := compareLCP(base, b)
			if signInt(cmp) != bytes.Compare(base, b) || gotCL != wantL {
				t.Fatalf("compareLCP(%d,%d) = (%d,%d), want sign %d lcp %d", la, lb, cmp, gotCL, bytes.Compare(base, b), wantL)
			}
		}
		// Single-byte mismatch at every offset 0..la-1 with high-bit boundary bytes.
		b := make([]byte, la)
		for pos := 0; pos < la; pos++ {
			for _, p := range pairs {
				copy(b, base)
				aPos := base[pos]
				base[pos] = p[0]
				b[pos] = p[1]
				if got := LCP(base, b); got != pos {
					t.Fatalf("len=%d pos=%d: LCP=%d, want %d", la, pos, got, pos)
				}
				if cmp, gotCL := compareLCP(base, b); cmp >= 0 || gotCL != pos {
					t.Fatalf("len=%d pos=%d (<): compareLCP=(%d,%d), want (<0,%d)", la, pos, cmp, gotCL, pos)
				}
				if cmp, gotCL := compareLCP(b, base); cmp <= 0 || gotCL != pos {
					t.Fatalf("len=%d pos=%d (>): compareLCP=(%d,%d), want (>0,%d)", la, pos, cmp, gotCL, pos)
				}
				base[pos] = aPos
			}
		}
	}

	rapid.Check(t, func(rt *rapid.T) {
		pfx := rapid.SliceOfN(rapid.Byte(), 0, 48).Draw(rt, "pfx")
		ta := rapid.SliceOfN(rapid.Byte(), 0, 48).Draw(rt, "ta")
		tb := rapid.SliceOfN(rapid.Byte(), 0, 48).Draw(rt, "tb")
		a := append(bytes.Clone(pfx), ta...)
		b := append(bytes.Clone(pfx), tb...)
		wantL := refLCP(a, b)
		if got := LCP(a, b); got != wantL {
			rt.Fatalf("LCP = %d, want %d", got, wantL)
		}
		cmp, gotCL := compareLCP(a, b)
		if signInt(cmp) != bytes.Compare(a, b) || gotCL != wantL {
			rt.Fatalf("compareLCP = (%d,%d), want sign %d lcp %d", cmp, gotCL, bytes.Compare(a, b), wantL)
		}
	})

	es := []Entry{
		{Key: []byte("alpha_00000001")},
		{Key: []byte("alpha_00000002")},
		{Key: []byte("alpha_00010000")},
	}
	dirty := []int{99, 88, 77, 66}
	out := AdjacentLCPs(dirty[:0], es)
	if len(out) != 3 || out[0] != 0 || out[1] != 13 || out[2] != 9 {
		t.Fatalf("AdjacentLCPs dirty reuse = %v, want [0 13 9]", out)
	}
}

func signInt(x int) int {
	if x < 0 {
		return -1
	}
	if x > 0 {
		return 1
	}
	return 0
}

func TestCopyShortAndSegbDecodeAllSpanBoundaries(t *testing.T) {
	for n := 0; n <= 48; n++ {
		src := make([]byte, n)
		for i := range src {
			src[i] = byte(0xa3 + i*29)
		}
		sentinel := byte(0x5c)
		dst := bytes.Repeat([]byte{sentinel}, n+16)
		copyShort(dst[4:], src)
		for i := 0; i < 4; i++ {
			if dst[i] != sentinel {
				t.Fatalf("n=%d: prefix guard clobbered at %d: %#x", n, i, dst[i])
			}
		}
		if !bytes.Equal(dst[4:4+n], src) {
			t.Fatalf("n=%d: copyShort = %x, want %x", n, dst[4:4+n], src)
		}
		for i := 4 + n; i < len(dst); i++ {
			if dst[i] != sentinel {
				t.Fatalf("n=%d: suffix guard clobbered at %d: %#x", n, i, dst[i])
			}
		}
	}

	// Exercise segbDecodeAll across prefix lengths p in {0, 1, 2, 16, 40},
	// separator counts n in {2, 3, 4, 8} (covering both cap(span) < 32 when
	// p + 8*n < 32 and the 32-byte word-copy fast path when cap(span) >= 32),
	// suffix lengths spanning 1..40, and sub-sliced pages with extra backing
	// capacity past PageSize.
	for _, layout := range []branch{BranchSegregated{}, BranchBuffered{}} {
		for _, pLen := range []int{0, 1, 2, 16, 40} {
			pfx := bytes.Repeat([]byte{'P'}, pLen)
			for _, n := range []int{2, 3, 4, 8} {
				for _, sufLen := range []int{1, 2, 3, 4, 7, 8, 15, 16, 31, 32, 33, 40} {
					cfg := testConfig(0)
					cfg.InlineT = 128
					seps := make([]Sep, n)
					for i := 0; i < n; i++ {
						suf := make([]byte, sufLen)
						suf[0] = byte('A' + i)
						for j := 1; j < sufLen; j++ {
							suf[j] = byte('a' + (i+j)%23)
						}
						seps[i] = Sep{
							Key: append(bytes.Clone(pfx), suf...),
							Ptr: UnitID(100 + i),
						}
					}
					backing := bytes.Repeat([]byte{0xee}, cfg.PageSize+64)
					page := backing[:cfg.PageSize]
					if got := layout.Build(cfg, page, seps, 99); got != n {
						t.Fatalf("type=%#x p=%d n=%d suf=%d: Build=%d", layout.Type(), pLen, n, sufLen, got)
					}
					var kb []byte
					var decoded []Sep
					if err := layout.DecodeAll(cfg, page, &kb, func(s Sep) {
						decoded = append(decoded, Sep{Key: bytes.Clone(s.Key), Ptr: s.Ptr, KeyExt: s.KeyExt})
					}); err != nil {
						t.Fatalf("type=%#x p=%d n=%d suf=%d: DecodeAll err=%v", layout.Type(), pLen, n, sufLen, err)
					}
					if len(decoded) != n {
						t.Fatalf("decoded len=%d, want %d", len(decoded), n)
					}
					for i := range seps {
						if !bytes.Equal(decoded[i].Key, seps[i].Key) || decoded[i].Ptr != seps[i].Ptr || decoded[i].KeyExt != nil {
							t.Fatalf("type=%#x p=%d n=%d suf=%d i=%d: got (%x,%d), want (%x,%d)",
								layout.Type(), pLen, n, sufLen, i, decoded[i].Key, decoded[i].Ptr, seps[i].Key, seps[i].Ptr)
						}
					}
				}
			}
		}
	}

	// Brim-full n=2 pages (freeGap == 0, hb + heapEnd == ptrBase) sweep
	// cap(span_1) = p + 16 + len(suf_1) directly across {18, 30, 31, 32, 33, 34}
	// right against ce (both Checksums=true and Checksums=false where ce == PageSize),
	// pinning both cap(span) < 32 fallback and content := page[:ce:ce] bounding.
	for _, layout := range []struct {
		br         branch
		headStride int
		validate   func(*Config, []byte) error
	}{
		{BranchSegregated{}, head4Size, (BranchSegregated{}).Validate},
		{BranchBuffered{}, 0, (BranchBuffered{}).Validate},
	} {
		for _, checksums := range []bool{true, false} {
			for _, pLen := range []int{1, 2} {
				pfx := bytes.Repeat([]byte{'P'}, pLen)
				for _, suf1Len := range []int{1, 13, 14, 15, 16, 17} {
					cfg := &Config{PageSize: 4096, GroupTarget: 16, Checksums: checksums}
					ce := cfg.contentEnd()
					hb := branchStart(cfg) + layout.headStride*2 + 2*3
					ptrBase := ce - pLen - 8*2
					suf0Len := (ptrBase - hb) - suf1Len
					suf0 := append([]byte{'A'}, bytes.Repeat([]byte{'x'}, suf0Len-1)...)
					suf1 := append([]byte{'B'}, bytes.Repeat([]byte{'y'}, suf1Len-1)...)
					seps := []Sep{
						{Key: append(bytes.Clone(pfx), suf0...), Ptr: 201},
						{Key: append(bytes.Clone(pfx), suf1...), Ptr: 202},
					}
					for _, extraCap := range []bool{false, true} {
						var page []byte
						var backing []byte
						if extraCap {
							backing = bytes.Repeat([]byte{0xee}, cfg.PageSize+64)
							page = backing[:cfg.PageSize]
						} else {
							raw := make([]byte, cfg.PageSize)
							page = raw[:cfg.PageSize:cfg.PageSize]
						}
						if got := layout.br.Build(cfg, page, seps, 200); got != 2 {
							t.Fatalf("brim-full type=%#x csum=%v p=%d suf1=%d: Build=%d, want 2",
								layout.br.Type(), checksums, pLen, suf1Len, got)
						}
						if gotDE := pageDataEnd(page); gotDE != ptrBase {
							t.Fatalf("brim-full DataEnd=%d, want ptrBase=%d (freeGap=0)", gotDE, ptrBase)
						}
						if err := layout.validate(cfg, page); err != nil {
							t.Fatalf("brim-full Validate: %v", err)
						}
						if extraCap {
							for k := ce; k < len(backing); k++ {
								backing[k] = 0xee
							}
						} else if ce < len(page) {
							for k := ce; k < len(page); k++ {
								page[k] = 0xee
							}
						}
						kb := make([]byte, 0, 256)
						var decoded []Sep
						if err := layout.br.DecodeAll(cfg, page, &kb, func(s Sep) {
							decoded = append(decoded, Sep{Key: bytes.Clone(s.Key), Ptr: s.Ptr})
						}); err != nil {
							t.Fatalf("brim-full DecodeAll: %v", err)
						}
						if bytes.IndexByte(kb[:cap(kb)], 0xee) >= 0 {
							t.Fatalf("brim-full DecodeAll leaked trailer/backing byte 0xee past ce into kb[:cap]")
						}
						if len(decoded) != 2 ||
							!bytes.Equal(decoded[0].Key, seps[0].Key) || decoded[0].Ptr != 201 ||
							!bytes.Equal(decoded[1].Key, seps[1].Key) || decoded[1].Ptr != 202 {
							t.Fatalf("brim-full DecodeAll mismatch for p=%d suf1=%d", pLen, suf1Len)
						}
					}
				}
			}
		}
	}

	// Exercise LeafSegregated.Search's inlined trailer check on an empty page
	// (positive control: nR == 0, p == 0 -> clean miss) vs a corrupted non-zero
	// PrefixLen on an empty page (negative control: nR == 0, p != 0 -> errSegTable),
	// and pin segbFit's k==3 BufferReserve boundary (first two separators always
	// exempt, third subject to BufferReserve).
	{
		cfg := testConfig(0)
		emptyPage := make([]byte, cfg.PageSize)
		(LeafSegregated{}).Build(cfg, emptyPage, nil)
		var kb []byte
		if _, _, _, ok, err := (LeafSegregated{}).Search(cfg, emptyPage, []byte("k"), &kb, nil); err != nil || ok {
			t.Fatalf("empty page Search = (ok=%v, err=%v), want (false, nil)", ok, err)
		}
		corrupt := bytes.Clone(emptyPage)
		le.PutUint16(corrupt[cfg.contentEnd()-segPrefixLenSize:], 1)
		if _, _, _, ok, err := (LeafSegregated{}).Search(cfg, corrupt, []byte("k"), &kb, nil); err != errSegTable || ok {
			t.Fatalf("empty page p=1 Search = (ok=%v, err=%v), want (false, %v)", ok, err, errSegTable)
		}

		resCfg := testConfig(0)
		resCfg.BufferReserve = uint16(resCfg.PageSize - 40)
		seps3 := []Sep{
			{Key: []byte("aaa"), Ptr: 10},
			{Key: []byte("bbb"), Ptr: 20},
			{Key: []byte("ccc"), Ptr: 30},
		}
		bufPage := make([]byte, resCfg.PageSize)
		if got := (BranchBuffered{}).Build(resCfg, bufPage, seps3, 1); got != 3 {
			t.Fatalf("unreserved Build(3) = %d, want 3", got)
		}
		if got := (BranchBuffered{}).FitPacked(resCfg, seps3); got != 2 {
			t.Fatalf("reserved FitPacked(3) = %d, want 2", got)
		}
		if got := (BranchBuffered{}).BuildPacked(resCfg, bufPage, seps3, 1); got != 2 {
			t.Fatalf("reserved BuildPacked(3) = %d, want 2", got)
		}
	}
}

// FuzzOverflowHeadUntrustedBytes feeds untrusted byte slices and extreme uint64
// content lengths into OverflowHeadReservedOK, ExtentLen, ExtentRunDigest,
// VerifyRunDigest, ExtentFollowers, and ExtentRunUnits, proving zero panics and
// strict REQ-format-overflow-head invariants.
func FuzzOverflowHeadUntrustedBytes(f *testing.F) {
	seedHead := make([]byte, 64)
	seedHead[0] = PageOverflowHead
	f.Add(seedHead, []byte("payload"), uint64(7))
	f.Add([]byte{PageOverflowHead, 1, 0, 0, 0, 0, 0, 0}, []byte{}, uint64(0))
	f.Add([]byte{PageOverflowHead}, []byte("x"), ^uint64(0))
	f.Add([]byte{}, []byte{}, uint64(1<<50))

	f.Fuzz(func(t *testing.T, head, content []byte, rawLen uint64) {
		ok := OverflowHeadReservedOK(head)
		wantOK := len(head) >= 8 && head[0] == PageOverflowHead &&
			head[1] == 0 && head[2] == 0 && head[3] == 0 &&
			head[4] == 0 && head[5] == 0 && head[6] == 0 && head[7] == 0
		if ok != wantOK {
			t.Fatalf("OverflowHeadReservedOK(%x) = %v, want %v", head, ok, wantOK)
		}
		if len(head) >= 24 {
			_ = ExtentLen(head)
			err := VerifyRunDigest(head, content)
			if err != nil && (!errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrDigest)) {
				t.Fatalf("VerifyRunDigest error %v does not wrap ErrCorrupt+ErrDigest", err)
			}
		}
		followers, fok := ExtentFollowers(rawLen)
		units := ExtentRunUnits(rawLen)
		if !fok {
			if units != math.MaxInt/UnitSize {
				t.Fatalf("ExtentFollowers(%d) overflowed (ok=false) but ExtentRunUnits=%d, want %d", rawLen, units, math.MaxInt/UnitSize)
			}
			return
		}
		if rawLen == 0 {
			if followers != 0 || units != 1 {
				t.Fatalf("rawLen=0 followers=%d units=%d, want (0, 1)", followers, units)
			}
		} else if followers < 1 || units != 1+followers {
			t.Fatalf("rawLen=%d followers=%d units=%d mismatch", rawLen, followers, units)
		}
	})
}

// FuzzBufferedDualPageAndSidecarChainUntrustedBytes simultaneously mutates a
// 0x05 buffered branch page and a two-page 0x07 sidecar chain across 4..64 KiB
// geometries (including Encrypted and BufferFence), verifying:
//  1. Validate, ValidateSidecarMessages, Sidecar, SidecarCount, SidecarAt, SidecarNext,
//     SidecarRead, BufferCount, BufferAt, BufferRead, and 1-/2-page MergedRun
//     never panic on simultaneously untrusted (page, side1, side2) slices and
//     wrap any error in ErrCorrupt+(ErrStructure|ErrDigest);
//  2. Whenever Validate(page) == nil and ValidateSidecarMessages(side1, nil) == nil, writers
//     (SpillMessage, AppendMessage, ResetBuffer, SetSidecar) never panic.
func FuzzBufferedDualPageAndSidecarChainUntrustedBytes(f *testing.F) {
	f.Add(byte(0x00), []byte{0x00, 0x00, 0x01, 0x02}, []byte{0x00, 0x0c, 0x99, 0x01}, []byte{0x0f, 0xfc, 0xff, 0x7f})
	f.Add(byte(0x13), []byte{0x0f, 0xd4, 0xff, 0xff}, []byte{0x0f, 0xd4, 0xff, 0xff}, []byte{})
	f.Add(byte(0x8a), []byte{0xff, 0xd4, 0x40, 0x00}, []byte{0x00, 0x14, 0x80, 0x01}, []byte{0xff, 0xd6, 0x20, 0x00})
	// Clean chains exercise successful reads, merges and writer transitions.
	for _, bits := range []byte{0x00, 0x21, 0x4a, 0x70, 0x9a} {
		f.Add(bits, []byte{}, []byte{}, []byte{})
	}

	pageSizes := [5]int{4096, 8192, 16384, 32768, 65536}
	type dualGolden struct {
		bpage []byte
		side1 []byte
		side2 []byte
	}
	var (
		mu     sync.Mutex
		golden = map[byte]dualGolden{}
	)
	getDual := func(t *testing.T, key byte, cfg *Config) dualGolden {
		mu.Lock()
		defer mu.Unlock()
		if g, ok := golden[key]; ok {
			return g
		}
		bb := BranchBuffered{}
		bpage := make([]byte, cfg.PageSize)
		seps := []Sep{
			{Key: []byte("k/0010/00000001"), Ptr: 2},
			{Key: []byte("k/0020/00000002"), Ptr: 3},
			{Key: []byte("k/0030/00000003"), Ptr: 4},
		}
		if bb.Build(cfg, bpage, seps, 1) != len(seps) {
			t.Fatal("buffered branch build refused")
		}
		side1, side2 := newEmptySidecar(cfg), newEmptySidecar(cfg)
		if !setSidecar(bb, cfg, bpage, side2, 11) {
			t.Fatal("initial link refused")
		}
		// Even two batches fit together at 4 KiB. Spill explicitly at each
		// boundary so every geometry has three populated runs.
		var sc Scratch
		var arrivals []Msg
		head := side2
		for run, value := range []string{"old", "mid", "new"} {
			if run == 2 {
				if !SetSidecarNext(side1, 11) || !relinkSidecar(bb, cfg, bpage, 10) {
					t.Fatal("chain extension refused")
				}
				head = side1
			}
			for i := range 64 {
				// Repeat half of the oldest keys, leaving some tail-only hits.
				version := run + 1
				if run == 2 && i%2 == 0 {
					version = 1
				}
				m := Msg{Op: 1, Key: []byte(fmt.Sprintf("k/%04d/%08d", i, version)), Val: []byte(value)}
				if run == 1 && i%2 != 0 {
					m.Op, m.Val = 2, nil
				}
				if run > 0 && i == 0 {
					if !spillMessage(bb, cfg, bpage, head, &sc, m) {
						t.Fatalf("spill %d refused", run)
					}
					checkSidecarCount(t, cfg, head, 64)
				} else if !appendMessage(bb, cfg, bpage, m) {
					t.Fatalf("run %d append %d refused", run, i)
				}
				arrivals = append(arrivals, m)
			}
		}
		chain := []ChainPage{{ID: 10, Buf: side1}, {ID: 11, Buf: side2}}
		checkBufferedRuns(t, cfg, bpage, chain, &sc, arrivals)
		g := dualGolden{bpage: bpage, side1: side1, side2: side2}
		golden[key] = g
		return g
	}

	f.Fuzz(func(t *testing.T, cfgBits byte, pageMuts, side1Muts, side2Muts []byte) {
		psIdx := int(cfgBits>>5) % len(pageSizes)
		enc := cfgBits&0x10 != 0
		sfxW := 0
		if cfgBits&0x08 != 0 {
			sfxW = 8
		}
		cfg := &Config{
			PageSize:    pageSizes[psIdx],
			GroupTarget: 4,
			SuffixWidth: sfxW,
			Checksums:   !enc && cfgBits&0x01 != 0,
			Encrypted:   enc,
			BufferFence: cfgBits&0x02 != 0,
			SpillDepth:  2,
		}
		gKey := byte(psIdx)<<5 | (cfgBits & 0x1b)
		dg := getDual(t, gKey, cfg)

		applyMuts := func(src, muts []byte, rawMode bool) []byte {
			out := make([]byte, cfg.PageSize, cfg.PageSize)
			if rawMode {
				copy(out, muts)
				return out
			}
			copy(out, src)
			for i := 0; i+2 < len(muts); i += 3 {
				off := (int(muts[i])<<8 | int(muts[i+1])) % cfg.PageSize
				out[off] ^= muts[i+2]
			}
			return out
		}
		rawMode := cfgBits&0x04 != 0
		page := applyMuts(dg.bpage, pageMuts, rawMode && len(pageMuts) > 0)
		s1 := applyMuts(dg.side1, side1Muts, rawMode && len(side1Muts) > 0)
		s2 := applyMuts(dg.side2, side2Muts, rawMode && len(side2Muts) > 0)

		checkErr := func(where string, err error) {
			if err != nil && (!errors.Is(err, ErrCorrupt) || (!errors.Is(err, ErrStructure) && !errors.Is(err, ErrDigest))) {
				t.Fatalf("%s error %v does not wrap ErrCorrupt+(ErrStructure|ErrDigest)", where, err)
			}
		}

		bb := BranchBuffered{}
		pErr := bb.Validate(cfg, page)
		checkErr("BranchBuffered.Validate", pErr)
		s1Err := ValidateSidecarMessages(cfg, s1, nil)
		checkErr("ValidateSidecarMessages(s1)", s1Err)
		s2Err := ValidateSidecarMessages(cfg, s2, nil)
		checkErr("ValidateSidecarMessages(s2)", s2Err)

		// Readers must survive arbitrary untrusted (page, s1, s2) regardless of Validate verdict.
		_, _, err := bb.Sidecar(cfg, page)
		checkErr("Sidecar", err)
		cnt, err := bb.BufferCount(cfg, page)
		checkErr("BufferCount", err)
		for _, idx := range []int{0, cnt / 2, cnt - 1} {
			if idx >= 0 {
				_, err = bb.BufferAt(cfg, page, idx)
				checkErr("BufferAt", err)
			}
		}
		_, _, err = bb.BufferRead(cfg, page, []byte("k/0010/00000001"))
		checkErr("BufferRead", err)
		_, _, _, err = bb.BufferSeek(cfg, page, cnt, []byte("k/0010/00000001"), nil, nil, nil)
		checkErr("BufferSeek", err)
		_, err = bb.CanSpill(cfg, page, s1, Msg{Op: 1, Key: []byte("k/0010/00000001"), Val: []byte("v")})
		checkErr("CanSpill", err)

		for _, sp := range [][]byte{s1, s2} {
			_ = SidecarNext(sp)
			scnt, err := SidecarCount(cfg, sp)
			checkErr("SidecarCount", err)
			for _, idx := range []int{0, scnt / 2, scnt - 1} {
				if idx >= 0 {
					_, err = SidecarAt(cfg, sp, idx)
					checkErr("SidecarAt", err)
				}
			}
			_, _, err = SidecarRead(cfg, sp, []byte("k/0010/00000001"))
			checkErr("SidecarRead", err)
			_, _, _, err = SidecarSeek(cfg, sp, scnt, []byte("k/0010/00000001"), nil, nil, nil)
			checkErr("SidecarSeek", err)
		}

		var sc Scratch
		sc.ensure(cfg)
		_, err = bb.MergedRun(cfg, page, []ChainPage{{ID: 10, Buf: s1}}, &sc, nil)
		checkErr("MergedRun(1)", err)
		_, err = bb.MergedRun(cfg, page, []ChainPage{{ID: 10, Buf: s1}, {ID: 11, Buf: s2}}, &sc, nil)
		checkErr("MergedRun(2)", err)

		// Validated branch + sidecar must also survive writer transitions without panicking.
		if pErr == nil && s1Err == nil {
			wp := cappedPage(page)
			ws1 := cappedPage(s1)
			m := Msg{Op: 1, Key: []byte("k/0099/00000009"), Val: []byte("new")}
			_, err = bb.SpillMessage(cfg, wp, ws1, &sc, m)
			checkErr("SpillMessage", err)
			_, err = bb.AppendMessage(cfg, wp, m)
			checkErr("AppendMessage", err)
			_, _, err = bb.ResetBuffer(cfg, wp)
			checkErr("ResetBuffer", err)
			freshSide := make([]byte, cfg.PageSize, cfg.PageSize)
			InitSidecar(cfg, freshSide)
			_, err = bb.SetSidecar(cfg, wp, freshSide, 99)
			checkErr("SetSidecar", err)
			_, _, err = bb.ResetBuffer(cfg, wp)
			checkErr("ResetBuffer2", err)
			_, err = bb.AppendMessage(cfg, wp, m)
			checkErr("AppendMessage2", err)
			InitSidecar(cfg, freshSide)
			_, err = bb.ArmSidecar(cfg, wp, freshSide, 101, &sc, Msg{Op: 2, Key: []byte("k/0100")})
			checkErr("ArmSidecar", err)
		}
	})
}

func TestPropMergedRunPairwiseArrivalStability(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		cfg := &Config{
			PageSize:    rapid.SampledFrom([]int{4096, 8192}).Draw(t, "pageSize"),
			BufferFence: rapid.Bool().Draw(t, "fence"),
			SpillDepth:  32,
			Checksums:   true,
		}
		bb := BranchBuffered{}
		page := make([]byte, cfg.PageSize)
		seps := []Sep{
			{Key: []byte("k/04"), Ptr: 2},
			{Key: []byte("k/08"), Ptr: 3},
		}
		if bb.Build(cfg, page, seps, 1) != len(seps) {
			t.Fatal("build failed")
		}
		depth := rapid.IntRange(0, 17).Draw(t, "depth")
		chain := make([]ChainPage, depth)
		for i := range chain {
			s := newEmptySidecar(cfg)
			chain[i] = ChainPage{ID: UnitID(100 + i), Buf: s}
		}
		// Populate oldest-first (chain[depth-1] .. chain[0], then in-page) with
		// a narrow key alphabet so equal keys collide across arbitrary subsets
		// of runs, plus occasional intentionally empty runs to exercise nRuns
		// parity and 0/1-run short-circuits.
		var arrivals []Msg
		seq := 0
		for r := depth - 1; r >= 0; r-- {
			nInRun := rapid.IntRange(0, 9).Draw(t, fmt.Sprintf("nSide%d", r))
			for j := 0; j < nInRun; j++ {
				seq++
				k := []byte(fmt.Sprintf("k/%02d", rapid.IntRange(0, 11).Draw(t, fmt.Sprintf("sk%d_%d", r, j))))
				m := Msg{Op: byte(1 + seq%2), Key: k}
				if m.Op == 1 {
					m.Val = []byte(fmt.Sprintf("v-%04d", seq))
				}
				if !runAppend(chain[r].Buf, sidecarRunLo, cfg.contentEnd(), m) {
					t.Fatal("sidecar runAppend failed")
				}
				arrivals = append(arrivals, m)
			}
		}
		nInPage := rapid.IntRange(0, 9).Draw(t, "nInPage")
		for j := 0; j < nInPage; j++ {
			seq++
			k := []byte(fmt.Sprintf("k/%02d", rapid.IntRange(0, 11).Draw(t, fmt.Sprintf("pk%d", j))))
			m := Msg{Op: byte(1 + seq%2), Key: k}
			if m.Op == 1 {
				m.Val = []byte(fmt.Sprintf("v-%04d", seq))
			}
			ok, err := bb.AppendMessage(cfg, page, m)
			if err != nil || !ok {
				t.Fatalf("in-page AppendMessage = (%v, %v)", ok, err)
			}
			arrivals = append(arrivals, m)
		}

		var sc Scratch
		gotNil, err := bb.MergedRun(cfg, page, chain, &sc, nil)
		if err != nil {
			t.Fatalf("MergedRun(nil): %v", err)
		}
		checkMessageOrder(t, gotNil, arrivals)
		if len(gotNil) > 0 {
			if cap(sc.msgs) > 0 && &gotNil[0] == &sc.msgs[:1][0] {
				t.Fatal("MergedRun(nil) aliased sc.msgs")
			}
			if cap(sc.merged) > 0 && &gotNil[0] == &sc.merged[:1][0] {
				t.Fatal("MergedRun(nil) aliased sc.merged")
			}
		}
		pre := make([]Msg, 0, len(arrivals)+4)
		gotPre, err := bb.MergedRun(cfg, page, chain, &sc, pre)
		if err != nil {
			t.Fatalf("MergedRun(pre): %v", err)
		}
		checkMessageOrder(t, gotPre, arrivals)
		if len(gotPre) > 0 && &gotPre[0] != &pre[:1][0] {
			t.Fatal("MergedRun(pre) did not land in caller dst")
		}
	})
}

func TestSpecializedNodePathsAndGuards(t *testing.T) {
	t.Run("LeafInterleaved-dirty-clear-and-aliased-splice-matrix", func(t *testing.T) {
		for _, sfx := range []int{0, 8} {
			cfg := &Config{PageSize: 4096, GroupTarget: 4, SuffixWidth: sfx, InlineT: 48, Checksums: true}
			l := LeafInterleaved{}
			entries := []Entry{
				{Key: []byte("p/aaa/00000001"), Val: []byte("v1")},
				{Key: []byte("p/aaa/00000003"), Val: []byte("v3")},
				{Key: []byte("p/aab/00000005"), Val: []byte("v5")},
				{Key: []byte("p/aac/00000007"), Val: []byte("v7")},
				{Key: []byte("p/bbb/00000009"), Val: []byte("v9")},
				{Key: []byte("p/bbc/00000011"), Val: []byte("v11")},
			}
			clean := make([]byte, cfg.PageSize)
			dirty := bytes.Repeat([]byte{0xaa}, cfg.PageSize)
			if l.Build(cfg, clean, entries) != len(entries) || l.Build(cfg, dirty, entries) != len(entries) {
				t.Fatal("Build failed")
			}
			if !bytes.Equal(clean, dirty) {
				t.Fatal("LeafInterleaved.Build left dirty gap or trailer bytes")
			}

			var sc Scratch
			// Insert with Key/Val slices staged directly inside the shifted page region
			// (aliasing safety across both entry bytes and SuffixBounds widening),
			// exercising head demotion (j < 0), succLi > 0, succLi == 0, and tail across
			// both LeafInterleaved and LeafSegregated.
			for _, lf := range []leaf{LeafInterleaved{}, LeafSegregated{}} {
				seedEnts := slices.Clone(entries)
				// Give the last entry a distinctive high-byte value so shifting page bytes
				// across an aliased Key staging slot overwrites the staged region with 0x39/'9'
				// rather than zeroes if e.Key is read after the splice.
				seedEnts[len(seedEnts)-1].Val = []byte("v999999999999999999999999")
				pg := make([]byte, cfg.PageSize)
				if lf.Build(cfg, pg, seedEnts) != len(seedEnts) {
					t.Fatalf("%T Build failed", lf)
				}
				expected := slices.Clone(seedEnts)
				for _, ins := range []struct {
					name string
					key  string
					val  string
				}{
					{"head-j<0", "p/000/00000000", "v0"},
					{"mid-succLi>0", "p/aaa/00000002", "v2"},
					{"mid-succLi==0", "p/aaa/99999990", "v90"},
					{"tail", "p/zzz/00000099", "vz"},
				} {
					stageOff := pageDataEnd(pg)
					copy(pg[stageOff:stageOff+len(ins.key)], ins.key)
					copy(pg[stageOff+len(ins.key):stageOff+len(ins.key)+len(ins.val)], ins.val)
					aliased := Entry{
						Key: pg[stageOff : stageOff+len(ins.key)],
						Val: pg[stageOff+len(ins.key) : stageOff+len(ins.key)+len(ins.val)],
					}
					if ok, err := lf.Insert(cfg, pg, &sc, aliased, nil); err != nil || !ok {
						t.Fatalf("%T aliased %s Insert = (%v, %v)", lf, ins.name, ok, err)
					}
					expected = append(expected, Entry{Key: []byte(ins.key), Val: []byte(ins.val)})
					slices.SortFunc(expected, func(a, b Entry) int { return bytes.Compare(a.Key, b.Key) })
					if cfg.SuffixWidth > 0 {
						gotMin, gotMax := SuffixBounds(cfg, pg)
						var wantMin, wantMax [boundLen]byte
						for i := range wantMin {
							wantMin[i] = 0xff
						}
						for _, exp := range expected {
							var reg [boundLen]byte
							if boundRegion(cfg, exp.Key, &reg) {
								if bytes.Compare(reg[:], wantMin[:]) < 0 {
									wantMin = reg
								}
								if bytes.Compare(reg[:], wantMax[:]) > 0 {
									wantMax = reg
								}
							}
						}
						if gotMin != wantMin || gotMax != wantMax {
							t.Fatalf("%T aliased %s SuffixBounds = (%x, %x), want (%x, %x)", lf, ins.name, gotMin, gotMax, wantMin, wantMax)
						}
					}
				}
			}

			// Also exercise LeafInterleaved in-place Insert + Delete round-trip on clean.
			de := pageDataEnd(clean)
			copy(clean[de:de+14], "p/000/00000000")
			copy(clean[de+14:de+16], "v0")
			if ok, err := l.Insert(cfg, clean, &sc, Entry{Key: clean[de : de+14], Val: clean[de+14 : de+16]}, nil); err != nil || !ok {
				t.Fatalf("aliased head Insert = (%v, %v)", ok, err)
			}
			if err := l.Validate(cfg, clean); err != nil {
				t.Fatalf("post-head-insert Validate: %v", err)
			}
			if ok, err := l.Insert(cfg, clean, &sc, Entry{Key: []byte("p/aaa/00000002"), Val: []byte("v2")}, nil); err != nil || !ok {
				t.Fatalf("mid-group succLi>0 Insert = (%v, %v)", ok, err)
			}
			if ok, err := l.Insert(cfg, clean, &sc, Entry{Key: []byte("p/aaa/99999999"), Val: []byte("v99")}, nil); err != nil || !ok {
				t.Fatalf("mid-group succLi==0 Insert = (%v, %v)", ok, err)
			}
			if err := l.Validate(cfg, clean); err != nil {
				t.Fatalf("post-mid-inserts Validate: %v", err)
			}
			// Delete restart of multi-entry group (cnt > 2) and mid-group deltas (sSucc > sh and sSucc < sh).
			for _, delK := range []string{"p/000/00000000", "p/aaa/00000002", "p/aaa/99999999"} {
				if _, ok, err := l.Delete(cfg, clean, &sc, []byte(delK), nil); err != nil || !ok {
					t.Fatalf("Delete(%q) = (%v, %v)", delK, ok, err)
				}
				if err := l.Validate(cfg, clean); err != nil {
					t.Fatalf("post-Delete(%q) Validate: %v", delK, err)
				}
			}
			var got []Entry
			var kb []byte
			if err := l.DecodeAll(cfg, clean, &kb, func(k, v []byte, _ *KeyExtentRef, _ *ExtentRef) {
				got = append(got, Entry{Key: bytes.Clone(k), Val: bytes.Clone(v)})
			}); err != nil {
				t.Fatalf("DecodeAll: %v", err)
			}
			if len(got) != len(entries) {
				t.Fatalf("len(got)=%d, want %d", len(got), len(entries))
			}
			for i := range entries {
				if !bytes.Equal(got[i].Key, entries[i].Key) || !bytes.Equal(got[i].Val, entries[i].Val) {
					t.Fatalf("entry %d = (%q,%q), want (%q,%q)", i, got[i].Key, got[i].Val, entries[i].Key, entries[i].Val)
				}
			}

			// Negative control: corrupt delta Shared > curKeyLen on unvalidated page must fail closed with ErrStructure.
			rot := bytes.Clone(clean)
			off0 := restartOff(cfg, rot, 0)
			kl0 := int(le.Uint16(rot[off0+1:]))
			vl0 := int(le.Uint32(rot[off0+3:]))
			le.PutUint16(rot[off0+7+kl0+vl0+1:], uint16(kl0+5))
			snap := bytes.Clone(rot)
			if ok, err := l.Insert(cfg, rot, &sc, Entry{Key: []byte("p/aad/00000008"), Val: []byte("x")}, nil); !errors.Is(err, ErrStructure) || ok {
				t.Fatalf("rotted delta Insert = (%v, %v), want (false, ErrStructure)", ok, err)
			}
			if !bytes.Equal(rot, snap) {
				t.Fatal("rotted delta Insert mutated page")
			}
			if _, ok, err := l.Delete(cfg, rot, &sc, []byte("p/aac/00000007"), nil); !errors.Is(err, ErrStructure) || ok {
				t.Fatalf("rotted delta Delete = (%v, %v), want (false, ErrStructure)", ok, err)
			}
			if !bytes.Equal(rot, snap) {
				t.Fatal("rotted delta Delete mutated page")
			}
		}
	})

	t.Run("ArmSidecar-CanSpill-BufferRead-BufferSeek-and-negative-controls", func(t *testing.T) {
		cfg := &Config{PageSize: 4096, SuffixWidth: 8, BufferFence: true, SpillDepth: 2, Checksums: true}
		bb := BranchBuffered{}
		page := make([]byte, cfg.PageSize)
		seps := []Sep{
			{Key: []byte("m/10/00000005"), Ptr: 2},
			{Key: []byte("m/20/00000005"), Ptr: 3},
		}
		if bb.Build(cfg, page, seps, 1) != len(seps) {
			t.Fatal("Build failed")
		}
		checkFenceSkip := func(p []byte, k []byte) bool {
			t.Helper()
			g, ok, err := bufWindow(cfg, p)
			if !ok || err != nil || !g.fenced {
				t.Fatalf("bufWindow: ok=%v fenced=%v err=%v", ok, g.fenced, err)
			}
			skip, ok := fenceSkip(p, g.fenceOff(), k)
			if !ok {
				t.Fatalf("fenceSkip(%q) malformed", k)
			}
			return skip
		}
		// Unarmed fence never skips.
		if _, found, err := bb.BufferRead(cfg, page, []byte("a/00/00000005")); err != nil || found || checkFenceSkip(page, []byte("a/00/00000005")) {
			t.Fatalf("unarmed BufferRead = (found=%v, err=%v)", found, err)
		}
		var sc Scratch
		emptySide := newEmptySidecar(cfg)
		// ArmSidecar refuses empty in-page run without mutating page or sidecar.
		snapEmpty := bytes.Clone(page)
		if ok, err := bb.ArmSidecar(cfg, page, emptySide, 55, &sc, Msg{Op: 1, Key: []byte("m/15/00000002"), Val: []byte("v")}); err != nil || ok {
			t.Fatalf("empty ArmSidecar = (%v, %v), want (false, nil)", ok, err)
		}
		if !bytes.Equal(page, snapEmpty) {
			t.Fatal("refused ArmSidecar mutated page")
		}

		// Append messages including duplicate keys, then ArmSidecar in O(K)
		// with a trigger key that widens BOTH the fence band (above "m/18/...")
		// and SuffixBounds (above "00000007" to "00000099", while a second
		// ArmSidecar check widens below both min bounds).
		seed := []Msg{
			{Op: 1, Key: []byte("m/12/00000004"), Val: []byte("old")},
			{Op: 1, Key: []byte("m/18/00000007"), Val: []byte("v18")},
			{Op: 1, Key: []byte("m/12/00000004"), Val: []byte("newer")},
		}
		for _, m := range seed {
			if ok, err := bb.AppendMessage(cfg, page, m); err != nil || !ok {
				t.Fatalf("AppendMessage = (%v, %v)", ok, err)
			}
		}
		// Negative control: understated inBytes trailer in ArmSidecar fails closed with zero mutation.
		rotArmPage := bytes.Clone(page)
		gArm, ok, err := bufWindow(cfg, rotArmPage)
		if !ok || err != nil {
			t.Fatalf("bufWindow: ok=%v err=%v", ok, err)
		}
		le.PutUint16(rotArmPage[gArm.hi-2:], 1)
		snapRotArmPage := bytes.Clone(rotArmPage)
		snapEmptySide := bytes.Clone(emptySide)
		if ok, err := bb.ArmSidecar(cfg, rotArmPage, emptySide, 55, &sc, Msg{Op: 1, Key: []byte("m/25/00000099"), Val: []byte("v")}); !errors.Is(err, ErrStructure) || ok {
			t.Fatalf("ArmSidecar understated inBytes = (%v, %v), want (false, ErrStructure)", ok, err)
		}
		if !bytes.Equal(rotArmPage, snapRotArmPage) || !bytes.Equal(emptySide, snapEmptySide) {
			t.Fatal("ArmSidecar mutated page or side on understated inBytes")
		}

		// Also verify ArmSidecar widens min fence & min SuffixBounds on a clone.
		minClone := bytes.Clone(page)
		minSide := newEmptySidecar(cfg)
		if ok, err := bb.ArmSidecar(cfg, minClone, minSide, 54, &sc, Msg{Op: 1, Key: []byte("b/01/00000001"), Val: []byte("vmin")}); err != nil || !ok {
			t.Fatalf("minClone ArmSidecar = (%v, %v)", ok, err)
		}
		minB, maxB := SuffixBounds(cfg, minClone)
		if string(minB[:]) != "00000001" || string(maxB[:]) != "00000007" {
			t.Fatalf("minClone post-ArmSidecar SuffixBounds = (%q, %q), want (00000001, 00000007)", minB, maxB)
		}
		if _, found, err := bb.BufferRead(cfg, minClone, []byte("b/05/00000002")); err != nil || found || checkFenceSkip(minClone, []byte("b/05/00000002")) {
			t.Fatalf("minClone fence after ArmSidecar min-widen = (found=%v, err=%v)", found, err)
		}

		trigger := Msg{Op: 1, Key: []byte("w/25/00000099"), Val: []byte("v25")}
		if ok, err := bb.ArmSidecar(cfg, page, emptySide, 55, &sc, trigger); err != nil || !ok {
			t.Fatalf("ArmSidecar = (%v, %v), want (true, nil)", ok, err)
		}
		gotMin, gotMax := SuffixBounds(cfg, page)
		if string(gotMin[:]) != "00000004" || string(gotMax[:]) != "00000099" {
			t.Fatalf("post-ArmSidecar SuffixBounds = (%q, %q), want (00000004, 00000099)", gotMin, gotMax)
		}
		if err := bb.Validate(cfg, page); err != nil {
			t.Fatalf("post-ArmSidecar page Validate: %v", err)
		}
		if err := ValidateSidecarMessages(cfg, emptySide, nil); err != nil {
			t.Fatalf("post-ArmSidecar side Validate: %v", err)
		}
		// Fence stayed armed, widened its max bound over trigger ("w/25/..."), and covers spilled messages ("m/12/...".."m/18/...").
		if _, found, err := bb.BufferRead(cfg, page, []byte("a/00/00000000")); err != nil || found || !checkFenceSkip(page, []byte("a/00/00000000")) {
			t.Fatalf("below-min BufferRead = (found=%v, err=%v), want fence skip", found, err)
		}
		if _, found, err := bb.BufferRead(cfg, page, []byte("z/99/00000000")); err != nil || found || !checkFenceSkip(page, []byte("z/99/00000000")) {
			t.Fatalf("above-max BufferRead = (found=%v, err=%v), want fence skip", found, err)
		}
		if _, found, err := bb.BufferRead(cfg, page, []byte("u/00/00000050")); err != nil || found || checkFenceSkip(page, []byte("u/00/00000050")) {
			t.Fatalf("max-widened band BufferRead = (found=%v, err=%v), want fence in-band", found, err)
		}
		if _, found, err := bb.BufferRead(cfg, page, []byte("m/12/00000004")); err != nil || found || checkFenceSkip(page, []byte("m/12/00000004")) {
			t.Fatalf("spilled-key BufferRead = (found=%v, err=%v), want (false, nil)", found, err)
		}
		if sm, sfound, err := SidecarRead(cfg, emptySide, []byte("m/12/00000004")); err != nil || !sfound || string(sm.Val) != "newer" {
			t.Fatalf("SidecarRead spilled duplicate = (%+v, %v, %v), want newer", sm, sfound, err)
		}
		// Negative control: sideCnt == 0 && sideBytes != 0 in SpillMessage fails closed with zero mutation.
		zeroCntBadBytesSide := newEmptySidecar(cfg)
		le.PutUint16(zeroCntBadBytesSide[cfg.contentEnd()-2:], 7)
		snapPage0 := bytes.Clone(page)
		snapSide0 := bytes.Clone(zeroCntBadBytesSide)
		if ok, err := bb.SpillMessage(cfg, page, zeroCntBadBytesSide, &sc, Msg{Op: 1, Key: []byte("m/14/00000005"), Val: []byte("x")}); !errors.Is(err, ErrStructure) || ok {
			t.Fatalf("SpillMessage sideCnt==0&&sideBytes!=0 = (%v, %v), want (false, ErrStructure)", ok, err)
		}
		if !bytes.Equal(page, snapPage0) || !bytes.Equal(zeroCntBadBytesSide, snapSide0) {
			t.Fatal("SpillMessage mutated page or side on sideCnt==0&&sideBytes!=0")
		}

		// CanSpill agrees with SpillMessage.
		nextMsg := Msg{Op: 2, Key: []byte("m/12/00000004")}
		if can, err := bb.CanSpill(cfg, page, emptySide, nextMsg); err != nil || !can {
			t.Fatalf("CanSpill = (%v, %v), want (true, nil)", can, err)
		}
		if ok, err := bb.SpillMessage(cfg, page, emptySide, &sc, nextMsg); err != nil || !ok {
			t.Fatalf("SpillMessage = (%v, %v), want (true, nil)", ok, err)
		}
		merged, err := bb.MergedRun(cfg, page, []ChainPage{{ID: 55, Buf: emptySide}}, &sc, nil)
		if err != nil {
			t.Fatalf("MergedRun: %v", err)
		}
		checkMessageOrder(t, merged, append(append(slices.Clone(seed), trigger), nextMsg))

		// BufferSeek positive & negative controls.
		if lb, _, _, err := bb.BufferSeek(cfg, page, 1, []byte("m/12/00000004"), nil, nil, nil); err != nil || lb != 0 {
			t.Fatalf("BufferSeek exact = (%d, %v), want (0, nil)", lb, err)
		}
		if lb, _, _, err := bb.BufferSeek(cfg, page, 1, []byte("x/99/00000001"), nil, nil, nil); err != nil || lb != 1 {
			t.Fatalf("BufferSeek past = (%d, %v), want (1, nil)", lb, err)
		}
		if _, _, _, err := bb.BufferSeek(cfg, page, 2, []byte("m/12"), nil, nil, nil); !errors.Is(err, ErrStructure) {
			t.Fatalf("BufferSeek stale count = %v, want ErrStructure", err)
		}
		foreign := make([]byte, cfg.PageSize)
		(BranchSegregated{}).Build(cfg, foreign, seps, 1)
		if _, _, _, err := bb.BufferSeek(cfg, foreign, 0, []byte("m"), nil, nil, nil); !errors.Is(err, ErrStructure) {
			t.Fatalf("BufferSeek foreign = %v, want ErrStructure", err)
		}

		// Negative control: rotted used-bytes trailer mismatch in SpillMessage must fail closed without mutating page or side.
		rotSide := bytes.Clone(emptySide)
		le.PutUint16(rotSide[cfg.contentEnd()-2:], 1) // understated sideBytes != actualSide
		snapPage := bytes.Clone(page)
		snapSide := bytes.Clone(rotSide)
		if ok, err := bb.SpillMessage(cfg, page, rotSide, &sc, Msg{Op: 1, Key: []byte("m/30/00000001"), Val: []byte("x")}); !errors.Is(err, ErrStructure) || ok {
			t.Fatalf("SpillMessage understated sideBytes = (%v, %v), want (false, ErrStructure)", ok, err)
		}
		if !bytes.Equal(page, snapPage) || !bytes.Equal(rotSide, snapSide) {
			t.Fatal("SpillMessage mutated page or side on sideBytes mismatch")
		}

		// Negative control: unsorted key < probe to the right of an exact match in runSearch -> ErrStructure.
		unsortedSide := newEmptySidecar(cfg)
		hi := cfg.contentEnd()
		off0 := 0
		n0 := putMsg(unsortedSide[sidecarRunLo+off0:], Msg{Op: 1, Key: []byte("m"), Val: []byte("1")})
		off1 := n0
		n1 := putMsg(unsortedSide[sidecarRunLo+off1:], Msg{Op: 1, Key: []byte("m"), Val: []byte("2")})
		off2 := n0 + n1
		n2 := putMsg(unsortedSide[sidecarRunLo+off2:], Msg{Op: 1, Key: []byte("a"), Val: []byte("bad")})
		le.PutUint16(unsortedSide[hi-6:], uint16(off0))
		le.PutUint16(unsortedSide[hi-8:], uint16(off1))
		le.PutUint16(unsortedSide[hi-10:], uint16(off2))
		le.PutUint16(unsortedSide[hi-4:], 3)
		le.PutUint16(unsortedSide[hi-2:], uint16(n0+n1+n2))
		if _, _, err := SidecarRead(cfg, unsortedSide, []byte("m")); !errors.Is(err, ErrStructure) {
			t.Fatalf("SidecarRead over unsorted duplicate tail = %v, want ErrStructure", err)
		}
	})

	t.Run("Overflow-LCP-clamping-and-ChildAt-negative-controls", func(t *testing.T) {
		cfg := &Config{PageSize: 4096, GroupTarget: 4, InlineT: 48, Checksums: true}
		// Full-key overflow separators sharing > InlineT prefix bytes must clamp PrefixLen to InlineT - headStride.
		longPrefix := bytes.Repeat([]byte{'X'}, 200)
		k1 := append(bytes.Clone(longPrefix), "001"...)
		k2 := append(bytes.Clone(longPrefix), "002"...)
		ke1 := KeyExtentRef{Page: 11, Len: uint32(len(k1))}
		ke2 := KeyExtentRef{Page: 12, Len: uint32(len(k2))}
		seps := []Sep{
			{Key: k1, Ptr: 21, KeyExt: &ke1},
			{Key: k2, Ptr: 22, KeyExt: &ke2},
		}
		for _, br := range []branch{BranchPlain{}, BranchSegregated{}, BranchBuffered{}} {
			p := bytes.Repeat([]byte{0xee}, cfg.PageSize)
			fit := br.Fit(cfg, seps)
			built := br.Build(cfg, p, seps, 20)
			if fit != 2 || built != 2 {
				t.Fatalf("%T overflow Fit=%d Build=%d, want 2", br, fit, built)
			}
			if err := validateAny(cfg, p); err != nil {
				t.Fatalf("%T overflow Validate: %v", br, err)
			}
			for ci, want := range []UnitID{20, 21, 22} {
				if got, err := br.ChildAt(cfg, p, ci); err != nil || got != want {
					t.Fatalf("%T ChildAt(%d)=(%d,%v), want (%d,nil)", br, ci, got, err, want)
				}
			}
		}
		// Segregated leaf full-key overflow entries sharing > InlineT bytes must clamp PrefixLen to InlineT - 4.
		ls := LeafSegregated{}
		ents := []Entry{
			{Key: k1, Val: []byte("a"), KeyExt: &ke1},
			{Key: k2, Val: []byte("b"), KeyExt: &ke2},
		}
		lp := make([]byte, cfg.PageSize)
		if ls.Fit(cfg, ents, nil) != 2 || ls.Build(cfg, lp, ents) != 2 {
			t.Fatal("LeafSegregated overflow Fit/Build != 2")
		}
		if err := ls.Validate(cfg, lp); err != nil {
			t.Fatalf("LeafSegregated overflow Validate: %v", err)
		}
	})

	t.Run("Aliased-buffered-runs-MergedEntries-MergedSeps-InsertSep-and-runMetaOK", func(t *testing.T) {
		cfg := &Config{PageSize: 4096, GroupTarget: 4, SuffixWidth: 8, BufferFence: true, SpillDepth: 2, Checksums: true}
		bb := BranchBuffered{}
		var sc Scratch

		// 1. AppendMessage with Key and Val borrowed from page's own free buffer window
		// (reachable after drain/ResetBuffer when a batch writer passes a zero-copy slice back into Put).
		apPage := make([]byte, cfg.PageSize)
		seps := []Sep{
			{Key: []byte("m/10/00000005"), Ptr: 2},
			{Key: []byte("m/20/00000005"), Ptr: 3},
		}
		if bb.Build(cfg, apPage, seps, 1) != len(seps) {
			t.Fatal("Build failed")
		}
		if ok, err := bb.AppendMessage(cfg, apPage, Msg{Op: 1, Key: []byte("m/15/00000005"), Val: []byte("seedval99999999")}); err != nil || !ok {
			t.Fatalf("seed AppendMessage = (%v, %v)", ok, err)
		}
		gAp, ok, err := bufWindow(cfg, apPage)
		if !ok || err != nil {
			t.Fatalf("bufWindow: %v %v", ok, err)
		}
		_, usedAp := runMeta(apPage, gAp.hi)
		// Stage aliased Key and Val right at gAp.lo+usedAp (the exact write target of the next message!)
		// and insert at rank 0 so both the payload write AND offset-table shift run while Key/Val alias apPage.
		kStr, vStr := "b/02/00000001", "val_from_free_gap_123456"
		copy(apPage[gAp.lo+usedAp:], kStr)
		copy(apPage[gAp.lo+usedAp+len(kStr):], vStr)
		aliasedAp := Msg{
			Op:  1,
			Key: apPage[gAp.lo+usedAp : gAp.lo+usedAp+len(kStr)],
			Val: apPage[gAp.lo+usedAp+len(kStr) : gAp.lo+usedAp+len(kStr)+len(vStr)],
		}
		if ok, err := bb.AppendMessage(cfg, apPage, aliasedAp); err != nil || !ok {
			t.Fatalf("aliased AppendMessage = (%v, %v)", ok, err)
		}
		if err := bb.Validate(cfg, apPage); err != nil {
			t.Fatalf("aliased AppendMessage Validate: %v", err)
		}
		if got, found, err := bb.BufferRead(cfg, apPage, []byte(kStr)); err != nil || !found || string(got.Val) != vStr {
			t.Fatalf("aliased AppendMessage BufferRead = (%+v, found=%v, err=%v)", got, found, err)
		}
		apMin, apMax := SuffixBounds(cfg, apPage)
		if string(apMin[:]) != "00000001" || string(apMax[:]) != "00000005" {
			t.Fatalf("aliased AppendMessage SuffixBounds = (%q, %q), want (00000001, 00000005)", apMin, apMax)
		}

		// 2. ArmSidecar with m.Key and m.Val borrowed from page[g.lo:] (overwritten by runWriteSingleStaged),
		// followed by SpillMessage with m.Key and m.Val borrowed from side[sidecarRunLo:] (overwritten by runBuildSorted).
		side := newEmptySidecar(cfg)
		akStr, avStr := "a/01/00000000", "arm_aliased_value_payload"
		copy(apPage[gAp.lo+5:], akStr)
		copy(apPage[gAp.lo+5+len(akStr):], avStr)
		// Re-build clean page with a valid message whose value bytes hold akStr + avStr so page is 100% valid before ArmSidecar.
		if bb.Build(cfg, apPage, seps, 1) != len(seps) {
			t.Fatal("Build failed")
		}
		carrier := append([]byte(akStr), avStr...)
		if ok, err := bb.AppendMessage(cfg, apPage, Msg{Op: 1, Key: []byte("m/15/00000005"), Val: carrier}); err != nil || !ok {
			t.Fatalf("carrier AppendMessage = (%v, %v)", ok, err)
		}
		gAp, _, _ = bufWindow(cfg, apPage)
		valOff := gAp.lo + 5 + len("m/15/00000005")
		armAliased := Msg{
			Op:  1,
			Key: apPage[valOff : valOff+len(akStr)],
			Val: apPage[valOff+len(akStr) : valOff+len(akStr)+len(avStr)],
		}
		if ok, err := bb.ArmSidecar(cfg, apPage, side, 88, &sc, armAliased); err != nil || !ok {
			t.Fatalf("aliased ArmSidecar = (%v, %v)", ok, err)
		}
		if err := bb.Validate(cfg, apPage); err != nil {
			t.Fatalf("aliased ArmSidecar page Validate: %v", err)
		}
		if err := ValidateSidecarMessages(cfg, side, nil); err != nil {
			t.Fatalf("aliased ArmSidecar side Validate: %v", err)
		}
		if got, found, err := bb.BufferRead(cfg, apPage, []byte(akStr)); err != nil || !found || string(got.Val) != avStr {
			t.Fatalf("aliased ArmSidecar BufferRead = (%+v, found=%v, err=%v)", got, found, err)
		}
		armMin, armMax := SuffixBounds(cfg, apPage)
		if string(armMin[:]) != "00000000" || string(armMax[:]) != "00000005" {
			t.Fatalf("aliased ArmSidecar SuffixBounds = (%q, %q), want (00000000, 00000005)", armMin, armMax)
		}

		// Now borrow skStr and svStr directly from side (which SpillMessage will overwrite via runBuildSorted!).
		skStr, svStr := "z/99/00000099", "spill_aliased_from_sidecar"
		sideCarrier := append([]byte(skStr), svStr...)
		if ok, err := bb.AppendMessage(cfg, apPage, Msg{Op: 1, Key: []byte("m/16/00000006"), Val: sideCarrier}); err != nil || !ok {
			t.Fatalf("sideCarrier AppendMessage = (%v, %v)", ok, err)
		}
		// Seed apPage with a key sorting BEFORE "m/16/..." so MergeMsgs + runBuildSorted
		// overwrites sm.Val's exact byte range in side during the next SpillMessage!
		if ok, err := bb.SpillMessage(cfg, apPage, side, &sc, Msg{Op: 1, Key: []byte("m/01/00000002"), Val: []byte("overwriting_carrier_bytes_in_sidecar_run")}); err != nil || !ok {
			t.Fatalf("seed SpillMessage = (%v, %v)", ok, err)
		}
		sm, sfound, err := SidecarRead(cfg, side, []byte("m/16/00000006"))
		if err != nil || !sfound {
			t.Fatalf("SidecarRead carrier: %v %v", sfound, err)
		}
		spillAliased := Msg{
			Op:  1,
			Key: sm.Val[:len(skStr)],
			Val: sm.Val[len(skStr) : len(skStr)+len(svStr)],
		}
		if ok, err := bb.SpillMessage(cfg, apPage, side, &sc, spillAliased); err != nil || !ok {
			t.Fatalf("aliased SpillMessage = (%v, %v)", ok, err)
		}
		if err := bb.Validate(cfg, apPage); err != nil {
			t.Fatalf("aliased SpillMessage page Validate: %v", err)
		}
		if err := ValidateSidecarMessages(cfg, side, nil); err != nil {
			t.Fatalf("aliased SpillMessage side Validate: %v", err)
		}
		if got, found, err := bb.BufferRead(cfg, apPage, []byte(skStr)); err != nil || !found || string(got.Val) != svStr {
			t.Fatalf("aliased SpillMessage BufferRead = (%+v, found=%v, err=%v)", got, found, err)
		}
		spMin, spMax := SuffixBounds(cfg, apPage)
		if string(spMin[:]) != "00000000" || string(spMax[:]) != "00000099" {
			t.Fatalf("aliased SpillMessage SuffixBounds = (%q, %q), want (00000000, 00000099)", spMin, spMax)
		}

		// 3. MergedEntriesPos & MergedSeps must detach inserted Entry/Sep slices into sc.blob so overwriting source page is safe.
		lf := LeafInterleaved{}
		leafPg := make([]byte, cfg.PageSize)
		lf.Build(cfg, leafPg, []Entry{{Key: []byte("k/10/00000001"), Val: []byte("k/05/00000002_val5")}})
		borrowedVal, _, _, found, err := lf.Search(cfg, leafPg, []byte("k/10/00000001"), &sc.key, nil)
		if err != nil || !found {
			t.Fatalf("Search: %v %v", found, err)
		}
		insEnt := Entry{Key: borrowedVal[:13], Val: borrowedVal[14:]}
		mergedEnts, pos, err := MergedEntriesPos(cfg, lf, leafPg, &sc, &insEnt, nil)
		if err != nil || pos != 0 || len(mergedEnts) != 2 {
			t.Fatalf("MergedEntriesPos = (len=%d, pos=%d, err=%v)", len(mergedEnts), pos, err)
		}
		clear(leafPg)
		if string(mergedEnts[0].Key) != "k/05/00000002" || string(mergedEnts[0].Val) != "val5" {
			t.Fatalf("MergedEntriesPos aliased cleared source page: (%q, %q)", mergedEnts[0].Key, mergedEnts[0].Val)
		}

		brPg := make([]byte, cfg.PageSize)
		bsLayout := BranchSegregated{}
		bsLayout.Build(cfg, brPg, []Sep{
			{Key: []byte("p/10/00000001"), Ptr: 10},
			{Key: []byte("p/30_p/20/00000001"), Ptr: 30},
		}, 5)
		// Borrow "p/20/00000001" directly from inside separator 1's suffix-heap bytes on brPg
		// (which segbSpliceSep shifts right before writing the new separator and head4!).
		idxSub := bytes.Index(brPg[:pageDataEnd(brPg)], []byte("p/20/00000001"))
		if idxSub < 0 {
			t.Fatal("expected substring p/20/00000001 in brPg suffix heap")
		}
		if ok, err := bsLayout.InsertSep(cfg, brPg, Sep{Key: brPg[idxSub : idxSub+13], Ptr: 20}, nil); err != nil || !ok {
			t.Fatalf("aliased BranchSegregated.InsertSep = (%v, %v)", ok, err)
		}
		if err := bsLayout.Validate(cfg, brPg); err != nil {
			t.Fatalf("aliased BranchSegregated.InsertSep Validate: %v", err)
		}
		var sepKB []byte
		if gotSep, err := bsLayout.SepAt(cfg, brPg, 1, &sepKB); err != nil || string(gotSep.Key) != "p/20/00000001" || gotSep.Ptr != 20 {
			t.Fatalf("aliased BranchSegregated.InsertSep SepAt(1) = (%q, %d, %v)", gotSep.Key, gotSep.Ptr, err)
		}
		deBr := pageDataEnd(brPg)
		copy(brPg[deBr:deBr+13], "p/15/00000001")
		insSep := Sep{Key: brPg[deBr : deBr+13], Ptr: 15}
		mergedSeps, err := MergedSeps(cfg, bsLayout, brPg, &sc, &insSep, nil)
		if err != nil || len(mergedSeps) != 4 {
			t.Fatalf("MergedSeps = (len=%d, err=%v)", len(mergedSeps), err)
		}
		clear(brPg)
		if string(mergedSeps[1].Key) != "p/15/00000001" || mergedSeps[1].Ptr != 15 {
			t.Fatalf("MergedSeps aliased cleared source page: %+v", mergedSeps[1])
		}

		// 4. Negative controls: Count == 0 && Bytes != 0 fails closed with ErrStructure across AppendMessage, ArmSidecar, and CanSpill.
		badEmptyBranch := make([]byte, cfg.PageSize)
		bb.Build(cfg, badEmptyBranch, seps, 1)
		gBad, _, _ := bufWindow(cfg, badEmptyBranch)
		le.PutUint16(badEmptyBranch[gBad.hi-2:], 9) // cnt == 0, used == 9
		snapBadBranch := bytes.Clone(badEmptyBranch)
		if ok, err := bb.AppendMessage(cfg, badEmptyBranch, Msg{Op: 1, Key: []byte("m/11/00000001"), Val: []byte("v")}); !errors.Is(err, ErrStructure) || ok {
			t.Fatalf("AppendMessage cnt==0&&used!=0 = (%v, %v), want (false, ErrStructure)", ok, err)
		}
		if !bytes.Equal(badEmptyBranch, snapBadBranch) {
			t.Fatal("AppendMessage mutated badEmptyBranch")
		}
		cleanSide := newEmptySidecar(cfg)
		if ok, err := bb.ArmSidecar(cfg, badEmptyBranch, cleanSide, 99, &sc, Msg{Op: 1, Key: []byte("m/11/00000001"), Val: []byte("v")}); !errors.Is(err, ErrStructure) || ok {
			t.Fatalf("ArmSidecar branch cnt==0&&used!=0 = (%v, %v), want (false, ErrStructure)", ok, err)
		}
		badSide := newEmptySidecar(cfg)
		le.PutUint16(badSide[cfg.contentEnd()-2:], 9)
		validBranch := make([]byte, cfg.PageSize)
		bb.Build(cfg, validBranch, seps, 1)
		bb.AppendMessage(cfg, validBranch, Msg{Op: 1, Key: []byte("m/12/00000001"), Val: []byte("v")})
		if ok, err := bb.ArmSidecar(cfg, validBranch, badSide, 99, &sc, Msg{Op: 1, Key: []byte("m/13/00000001"), Val: []byte("v")}); !errors.Is(err, ErrStructure) || ok {
			t.Fatalf("ArmSidecar side cnt==0&&used!=0 = (%v, %v), want (false, ErrStructure)", ok, err)
		}
		// Linked branch for CanSpill negative controls.
		bb.ArmSidecar(cfg, validBranch, cleanSide, 99, &sc, Msg{Op: 1, Key: []byte("m/13/00000001"), Val: []byte("v")})
		if can, err := bb.CanSpill(cfg, validBranch, badSide, Msg{Op: 1, Key: []byte("m/14/00000001"), Val: []byte("v")}); !errors.Is(err, ErrStructure) || can {
			t.Fatalf("CanSpill side cnt==0&&used!=0 = (%v, %v), want (false, ErrStructure)", can, err)
		}
		gLinked, _, _ := bufWindow(cfg, validBranch)
		le.PutUint16(validBranch[gLinked.hi-4:], 0)
		le.PutUint16(validBranch[gLinked.hi-2:], 9)
		if can, err := bb.CanSpill(cfg, validBranch, cleanSide, Msg{Op: 1, Key: []byte("m/14/00000001"), Val: []byte("v")}); !errors.Is(err, ErrStructure) || can {
			t.Fatalf("CanSpill branch cnt==0&&used!=0 = (%v, %v), want (false, ErrStructure)", can, err)
		}
	})
}
