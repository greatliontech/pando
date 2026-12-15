package tree

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sort"
	"testing"

	"github.com/greatliontech/pando/internal/node"
	"pgregory.net/rapid"
)

func genTreeKey(t *rapid.T, inlineT, sfxW int, label string) []byte {
	kind := rapid.IntRange(0, 6).Draw(t, label+".kind")
	switch kind {
	case 0:
		return []byte{}
	case 1:
		if sfxW > 1 {
			n := rapid.IntRange(1, sfxW-1).Draw(t, label+".short")
			return rapid.SliceOfN(rapid.ByteRange('a', 'f'), n, n).Draw(t, label+".shortB")
		}
		return []byte{rapid.ByteRange('a', 'h').Draw(t, label+".1b")}
	case 2, 3:
		// Versioned logical key family "lk/00".."lk/07" + sfxW trailing bytes.
		lk := fmt.Sprintf("lk/%02d", rapid.IntRange(0, 7).Draw(t, label+".lk"))
		if sfxW == 0 {
			return []byte(lk)
		}
		sfx := make([]byte, sfxW)
		sfx[0] = rapid.SampledFrom([]byte{0x00, 0x10, 0x40, 0x80, 0xff}).Draw(t, label+".s0")
		sfx[len(sfx)-1] = rapid.SampledFrom([]byte{0x00, 0x01, 0x02, 0xfe, 0xff}).Draw(t, label+".sLast")
		return append([]byte(lk), sfx...)
	case 4:
		// Boundary inlineT - 1 or inlineT.
		delta := rapid.IntRange(-1, 0).Draw(t, label+".itDelta")
		kl := max(1, inlineT+delta)
		out := bytes.Repeat([]byte{'I'}, kl)
		out[len(out)-1] = rapid.ByteRange('0', '9').Draw(t, label+".itTail")
		return out
	default:
		// Overflow key (> inlineT) sharing resident prefix 'O'... to exercise TailCompare.
		extra := rapid.IntRange(1, max(2, sfxW+2)).Draw(t, label+".ovfExtra")
		out := bytes.Repeat([]byte{'O'}, inlineT)
		tail := make([]byte, extra)
		tail[0] = rapid.ByteRange('a', 'd').Draw(t, label+".ovf0")
		tail[len(tail)-1] = rapid.Byte().Draw(t, label+".ovfLast")
		return append(out, tail...)
	}
}

// TestPropTreeStatefulOracle runs stateful rapid B+tree command sequences
// across all 6 (Leaf x Branch) layout pairs, multi-unit NodeSizeExp geometries,
// version-suffix widths (including W > 8), buffered fences/sidecars/drains,
// DeleteRange, Load, bidirectional Cursor reversals, NextLogical, SetSuffixBounds,
// and extent/retirement conservation against a sorted map oracle.
func TestPropTreeStatefulOracle(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		layouts := allTreeLayouts()
		lc := layouts[rapid.IntRange(0, len(layouts)-1).Draw(t, "layout")]
		expChoices := []int{0, 1, 2, 3, 4}
		if testing.Short() {
			expChoices = []int{0, 1, 2}
		}
		exp := rapid.SampledFrom(expChoices).Draw(t, "exp")
		if exp >= 3 && rapid.IntRange(0, 3).Draw(t, "thinBigExp") != 0 {
			exp = rapid.IntRange(0, 1).Draw(t, "fallbackExp")
		}
		sfxW := rapid.SampledFrom([]int{0, 1, 4, 8, 13}).Draw(t, "sfxW")
		inlineTChoice := rapid.SampledFrom([]int{36, 48}).Draw(t, "inlineT")
		enc := rapid.Bool().Draw(t, "encrypted")
		cfg := node.Config{
			PageSize:     node.UnitSize << exp,
			GroupTarget:  rapid.SampledFrom([]int{1, 2, 4, 16}).Draw(t, "groupTarget"),
			SuffixWidth:  sfxW,
			InlineT:      inlineTChoice,
			Checksums:    !enc && rapid.Bool().Draw(t, "checksums"),
			Encrypted:    enc,
			BufferFence:  rapid.Bool().Draw(t, "fence"),
			SpillDepth:   rapid.SampledFrom([]int{0, 1, 2, 8, node.MaxSpillDepth}).Draw(t, "spillDepth"),
			DrainFullest: rapid.Bool().Draw(t, "drainFullest"),
		}
		if _, buffered := lc.branch.(BufferedBranch); buffered {
			cfg.BufferReserve = uint16(cfg.PageSize * rapid.IntRange(0, 19).Draw(t, "reserveCode") / 20)
		}

		mp := newMemPager()
		wt := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
		oracle := map[string][]byte{}

		nSteps := rapid.IntRange(14, 34).Draw(t, "steps")
		for step := 0; step < nSteps; step++ {
			op := rapid.IntRange(0, 8).Draw(t, fmt.Sprintf("op%d", step))
			switch op {
			case 0, 1:
				k := genTreeKey(t, cfg.InlineThreshold(), sfxW, fmt.Sprintf("pk%d", step))
				vLen := rapid.SampledFrom([]int{0, 1, 12, cfg.InlineThreshold(), cfg.InlineThreshold() + 9, 4300}).Draw(t, fmt.Sprintf("vl%d", step))
				if testing.Short() && vLen > 512 {
					vLen = cfg.InlineThreshold() + 9
				}
				v := bytes.Repeat([]byte{byte(step + 1)}, vLen)
				if err := wt.Put(k, v); err != nil {
					t.Fatalf("%s Put(%x): %v", lc.name, k, err)
				}
				oracle[string(k)] = v

			case 2, 8:
				// Multi-key burst to force multi-level leaf/branch splits and sidecar spills/drains!
				burst := rapid.IntRange(8, 28).Draw(t, fmt.Sprintf("burst%d", step))
				if testing.Short() && burst > 14 {
					burst = 14
				}
				if _, buffered := lc.branch.(BufferedBranch); buffered && cfg.SpillDepth >= 8 && exp == 0 && step == 0 {
					burst = 400 // enough small messages to span multiple sidecars
				}
				for b := 0; b < burst; b++ {
					var k []byte
					if b%5 == 0 {
						k = genTreeKey(t, cfg.InlineThreshold(), sfxW, fmt.Sprintf("bk%d_%d", step, b))
					} else {
						k = fmt.Appendf(nil, "burst/%02d/%03d", (step+b)%16, step*32+b)
						if sfxW > 0 {
							sfx := make([]byte, sfxW)
							sfx[0] = byte((step + b) * 17)
							sfx[len(sfx)-1] = byte(b)
							k = append(k, sfx...)
						}
					}
					v := bytes.Repeat([]byte{byte(step + b + 1)}, 96)
					if err := wt.Put(k, v); err != nil {
						t.Fatalf("%s burst Put(%x): %v", lc.name, k, err)
					}
					oracle[string(k)] = v
				}

			case 3:
				k := genTreeKey(t, cfg.InlineThreshold(), sfxW, fmt.Sprintf("dk%d", step))
				_, wantOK := oracle[string(k)]
				gotOK, err := wt.Delete(k)
				if err != nil {
					t.Fatalf("%s Delete(%x): %v", lc.name, k, err)
				}
				if gotOK != wantOK {
					t.Fatalf("%s Delete(%x) ok=%v, want %v", lc.name, k, gotOK, wantOK)
				}
				delete(oracle, string(k))

			case 4:
				var lo, hi []byte
				if rapid.IntRange(0, 3).Draw(t, fmt.Sprintf("drLoNil%d", step)) != 0 {
					lo = genTreeKey(t, cfg.InlineThreshold(), sfxW, fmt.Sprintf("drLo%d", step))
				}
				if rapid.IntRange(0, 3).Draw(t, fmt.Sprintf("drHiNil%d", step)) != 0 {
					hi = genTreeKey(t, cfg.InlineThreshold(), sfxW, fmt.Sprintf("drHi%d", step))
				}
				if err := wt.DeleteRange(lo, hi); err != nil {
					t.Fatalf("%s DeleteRange(%x, %x): %v", lc.name, lo, hi, err)
				}
				for k := range oracle {
					kb := []byte(k)
					if (lo == nil || bytes.Compare(kb, lo) >= 0) && (hi == nil || bytes.Compare(kb, hi) < 0) {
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

			case 6:
				// Point Get check (hit or miss).
				probe := genTreeKey(t, cfg.InlineThreshold(), sfxW, fmt.Sprintf("gk%d", step))
				gotV, gotOK, err := wt.Get(probe)
				if err != nil {
					t.Fatalf("%s Get(%x): %v", lc.name, probe, err)
				}
				wantV, wantOK := oracle[string(probe)]
				if gotOK != wantOK || (wantOK && !bytes.Equal(gotV, wantV)) {
					t.Fatalf("%s Get(%x) ok=%v/%v", lc.name, probe, gotOK, wantOK)
				}

			case 7:
				// Bidirectional cursor random walk with direction reversals!
				sortedKeys := slices.Sorted(maps.Keys(oracle))
				c := wt.Cursor()
				startMode := rapid.IntRange(0, 3).Draw(t, fmt.Sprintf("cmode%d", step))
				var pos int
				var wantValid bool
				switch startMode {
				case 0:
					wantValid = len(sortedKeys) > 0
					pos = 0
					if got := c.First(); got != wantValid {
						t.Fatalf("%s First()=%v, want %v", lc.name, got, wantValid)
					}
				case 1:
					wantValid = len(sortedKeys) > 0
					pos = len(sortedKeys) - 1
					if got := c.Last(); got != wantValid {
						t.Fatalf("%s Last()=%v, want %v", lc.name, got, wantValid)
					}
				case 2:
					probe := genTreeKey(t, cfg.InlineThreshold(), sfxW, fmt.Sprintf("sge%d", step))
					pos = sort.Search(len(sortedKeys), func(i int) bool {
						return bytes.Compare([]byte(sortedKeys[i]), probe) >= 0
					})
					wantValid = pos < len(sortedKeys)
					if got := c.SeekGE(probe); got != wantValid {
						t.Fatalf("%s SeekGE(%x)=%v, want %v (err=%v)", lc.name, probe, got, wantValid, c.Err())
					}
				default:
					probe := genTreeKey(t, cfg.InlineThreshold(), sfxW, fmt.Sprintf("slt%d", step))
					idx := sort.Search(len(sortedKeys), func(i int) bool {
						return bytes.Compare([]byte(sortedKeys[i]), probe) >= 0
					})
					pos = idx - 1
					wantValid = pos >= 0
					if got := c.SeekLT(probe); got != wantValid {
						t.Fatalf("%s SeekLT(%x)=%v, want %v (err=%v)", lc.name, probe, got, wantValid, c.Err())
					}
				}
				maxMoves := 24
				if testing.Short() {
					maxMoves = 12
				}
				for mv := 0; mv < maxMoves && wantValid; mv++ {
					wantK := sortedKeys[pos]
					if string(c.Key()) != wantK {
						t.Fatalf("%s cursor step %d key=%x, want %x", lc.name, mv, c.Key(), wantK)
					}
					v, verr := c.Value()
					if verr != nil || !bytes.Equal(v, oracle[wantK]) {
						t.Fatalf("%s cursor Value err=%v mismatch", lc.name, verr)
					}
					if rapid.Bool().Draw(t, fmt.Sprintf("dir%d_%d", step, mv)) {
						pos++
						wantValid = pos < len(sortedKeys)
						if got := c.Next(); got != wantValid {
							t.Fatalf("%s Next()=%v, want %v (err=%v)", lc.name, got, wantValid, c.Err())
						}
					} else {
						pos--
						wantValid = pos >= 0
						if got := c.Prev(); got != wantValid {
							t.Fatalf("%s Prev()=%v, want %v (err=%v)", lc.name, got, wantValid, c.Err())
						}
					}
				}
				if c.Err() != nil {
					t.Fatalf("%s cursor Err=%v", lc.name, c.Err())
				}
			}
		}

		mp.commitAll()
		rd := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), mp)
		allKeys := slices.Sorted(maps.Keys(oracle))

		// Verify SetSuffixBounds + NextLogical against reference filter!
		if sfxW > 0 {
			for q := 0; q < 3; q++ {
				var minB, maxB []byte
				if rapid.IntRange(0, 3).Draw(t, fmt.Sprintf("qminNil%d", q)) != 0 {
					minB = make([]byte, sfxW)
					minB[0] = rapid.SampledFrom([]byte{0x00, 0x10, 0x40, 0x80, 0xff}).Draw(t, fmt.Sprintf("qmin0_%d", q))
					minB[len(minB)-1] = rapid.SampledFrom([]byte{0x00, 0x02, 0xff}).Draw(t, fmt.Sprintf("qminL_%d", q))
				}
				if rapid.IntRange(0, 3).Draw(t, fmt.Sprintf("qmaxNil%d", q)) != 0 {
					maxB = make([]byte, sfxW)
					maxB[0] = rapid.SampledFrom([]byte{0x00, 0x10, 0x40, 0x80, 0xff}).Draw(t, fmt.Sprintf("qmax0_%d", q))
					maxB[len(maxB)-1] = rapid.SampledFrom([]byte{0x00, 0x01, 0xfe, 0xff}).Draw(t, fmt.Sprintf("qmaxL_%d", q))
				}
				matchKey := func(k string) bool {
					if minB == nil && maxB == nil {
						return true
					}
					if len(k) < sfxW {
						return false
					}
					sfx := []byte(k)[len(k)-sfxW:]
					if minB != nil && bytes.Compare(sfx, minB) < 0 {
						return false
					}
					if maxB != nil && bytes.Compare(sfx, maxB) > 0 {
						return false
					}
					return true
				}
				var wantFiltered []string
				for _, k := range allKeys {
					if matchKey(k) {
						wantFiltered = append(wantFiltered, k)
					}
				}

				c := rd.Cursor()
				// Position first, then re-bound mid-scan to verify cursor unpositioning + filtering!
				_ = c.First()
				c.SetSuffixBounds(minB, maxB)
				if c.Valid() {
					t.Fatalf("SetSuffixBounds left cursor Valid() before positioning")
				}

				var gotFwd []string
				for ok := c.First(); ok; ok = c.Next() {
					gotFwd = append(gotFwd, string(c.Key()))
				}
				if c.Err() != nil || !slices.Equal(gotFwd, wantFiltered) {
					t.Fatalf("%s SetSuffixBounds([%x,%x]) fwd=%d want=%d err=%v",
						lc.name, minB, maxB, len(gotFwd), len(wantFiltered), c.Err())
				}

				var gotRev []string
				for ok := c.Last(); ok; ok = c.Prev() {
					gotRev = append(gotRev, string(c.Key()))
				}
				slices.Reverse(gotRev)
				if c.Err() != nil || !slices.Equal(gotRev, wantFiltered) {
					t.Fatalf("%s SetSuffixBounds([%x,%x]) rev=%d want=%d err=%v",
						lc.name, minB, maxB, len(gotRev), len(wantFiltered), c.Err())
				}

				// NextLogical under SetSuffixBounds: first matching version per logical key.
				var wantLogical []string
				for _, k := range wantFiltered {
					if len(wantLogical) == 0 || !node.SameLogicalKey([]byte(wantLogical[len(wantLogical)-1]), []byte(k), sfxW) {
						wantLogical = append(wantLogical, k)
					}
				}
				var gotLogical []string
				for ok := c.First(); ok; ok = c.NextLogical() {
					gotLogical = append(gotLogical, string(c.Key()))
				}
				if c.Err() != nil || !slices.Equal(gotLogical, wantLogical) {
					t.Fatalf("%s NextLogical under bounds got=%x want=%x err=%v",
						lc.name, gotLogical, wantLogical, c.Err())
				}

				// Clearing SetSuffixBounds(nil, nil) restores full unfiltered scan!
				c.SetSuffixBounds(nil, nil)
				var gotCleared []string
				for ok := c.First(); ok; ok = c.Next() {
					gotCleared = append(gotCleared, string(c.Key()))
				}
				if c.Err() != nil || !slices.Equal(gotCleared, allKeys) {
					t.Fatalf("%s cleared SetSuffixBounds got=%d want=%d err=%v",
						lc.name, len(gotCleared), len(allKeys), c.Err())
				}
			}
		}

		// Verify Drop retires all live units without double-retiring any unit.
		wtDrop := NewWriter(cfg, lc.leaf, lc.branch, wt.Root(), mp, nil)
		if err := wtDrop.Drop(); err != nil {
			t.Fatalf("%s Drop: %v", lc.name, err)
		}
		for id, cnt := range mp.retired {
			if cnt > 1 {
				t.Fatalf("%s unit %d retired %d times", lc.name, id, cnt)
			}
		}
	})
}

// TestPropEstimateSpanMonotonicityAndBounds verifies EstimateSpan algebraic
// laws across all 6 layouts, empty/single-leaf/multi-level trees, and ordered
// 4-tuples a <= b <= c <= d ([b, c) subset of [a, d)).
func TestPropEstimateSpanMonotonicityAndBounds(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		layouts := allTreeLayouts()
		lc := layouts[rapid.IntRange(0, len(layouts)-1).Draw(t, "layout")]
		sfxW := rapid.SampledFrom([]int{0, 4, 8, 13}).Draw(t, "sfx")
		cfg := node.Config{
			PageSize:    4096,
			GroupTarget: rapid.SampledFrom([]int{2, 4, 16}).Draw(t, "gt"),
			SuffixWidth: sfxW,
			InlineT:     48,
			Checksums:   true,
			BufferFence: rapid.Bool().Draw(t, "fence"),
			SpillDepth:  rapid.IntRange(0, 1).Draw(t, "spill"),
		}
		mp := newMemPager()
		wt := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)

		nEntries := rapid.SampledFrom([]int{0, 1, 8, 60, 180}).Draw(t, "nEntries")
		if testing.Short() && nEntries > 80 {
			nEntries = 60
		}
		skewed := rapid.Bool().Draw(t, "skewed")
		val := bytes.Repeat([]byte{'v'}, 48)
		for i := 0; i < nEntries; i++ {
			var k []byte
			switch {
			case i%17 == 1:
				// Overflow key (> InlineT) to exercise KeyExt separator bounds in EstimateSpan!
				k = append(bytes.Repeat([]byte{'O'}, 52), fmt.Appendf(nil, "%04d", i)...)
			case skewed && i%2 == 0:
				k = fmt.Appendf(nil, "cluster/0000/%08d", i)
			default:
				k = fmt.Appendf(nil, "k/%04d/%08d", i*3, i)
			}
			if sfxW > 0 {
				k = append(k, make([]byte, sfxW)...)
			}
			if err := wt.Put(k, val); err != nil {
				t.Fatal(err)
			}
		}
		// Leave pending buffered Deletes/Puts on buffered branches when nEntries > 4!
		if nEntries > 4 && lc.branch.Type() == node.PageBranchSegBuffer {
			for d := 0; d < 3; d++ {
				dk := fmt.Appendf(nil, "k/%04d/%08d", d*3, d)
				if sfxW > 0 {
					dk = append(dk, make([]byte, sfxW)...)
				}
				if _, err := wt.Delete(dk); err != nil {
					t.Fatal(err)
				}
			}
		}
		mp.commitAll()
		rd := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), mp)

		fullSpan, err := rd.EstimateSpan(nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if nEntries == 0 {
			if fullSpan != 0 {
				t.Fatalf("empty tree EstimateSpan(nil, nil) = %v, want 0", fullSpan)
			}
		} else if fullSpan != 1 {
			t.Fatalf("non-empty tree EstimateSpan(nil, nil) = %v, want 1", fullSpan)
		}
		emptyHiSpan, err := rd.EstimateSpan(nil, []byte{})
		if err != nil || emptyHiSpan != 0 {
			t.Fatalf("EstimateSpan(nil, \"\") = (%v, %v), want (0, nil)", emptyHiSpan, err)
		}

		// Inclusion monotonicity: draw 4 sorted finite keys a <= b <= c <= d.
		for q := 0; q < 12; q++ {
			pts := make([][]byte, 4)
			for p := 0; p < 4; p++ {
				pts[p] = rapid.OneOf(
					rapid.Just([]byte{}),
					rapid.SliceOfN(rapid.Byte(), 1, 16),
					rapid.Just(fmt.Appendf(nil, "k/%04d/", rapid.IntRange(0, max(1, nEntries*3)).Draw(t, fmt.Sprintf("kp%d_%d", q, p)))),
				).Draw(t, fmt.Sprintf("pt%d_%d", q, p))
			}
			slices.SortFunc(pts, bytes.Compare)
			a, b, c, d := pts[0], pts[1], pts[2], pts[3]

			sub, err := rd.EstimateSpan(b, c)
			if err != nil {
				t.Fatal(err)
			}
			sup, err := rd.EstimateSpan(a, d)
			if err != nil {
				t.Fatal(err)
			}
			openLo, err := rd.EstimateSpan(nil, d)
			if err != nil {
				t.Fatal(err)
			}
			openHi, err := rd.EstimateSpan(a, nil)
			if err != nil {
				t.Fatal(err)
			}
			eqSpan, err := rd.EstimateSpan(b, b)
			if err != nil || eqSpan != 0 {
				t.Fatalf("EstimateSpan(b, b) = (%v, %v), want (0, nil)", eqSpan, err)
			}
			if bytes.Compare(a, d) < 0 {
				invSpan, err := rd.EstimateSpan(d, a)
				if err != nil || invSpan != 0 {
					t.Fatalf("inverted EstimateSpan(d, a) = (%v, %v), want (0, nil)", invSpan, err)
				}
			}
			for _, v := range []float64{sub, sup, openLo, openHi} {
				if math.IsNaN(v) || v < 0 || v > 1 {
					t.Fatalf("EstimateSpan out of [0, 1]: %v", v)
				}
			}
			if sub > sup {
				t.Fatalf("inclusion monotonicity violated: est([%x,%x))=%0.17g > est([%x,%x))=%0.17g",
					b, c, sub, a, d, sup)
			}
			if sup > openLo && a != nil && len(a) > 0 {
				// [a, d) subset of [nil, d)
				t.Fatalf("unbounded-lo monotonicity violated: est([%x,%x))=%0.17g > est([nil,%x))=%0.17g",
					a, d, sup, d, openLo)
			}
			if sup > openHi {
				// [a, d) subset of [a, nil)
				t.Fatalf("unbounded-hi monotonicity violated: est([%x,%x))=%0.17g > est([%x,nil))=%0.17g",
					a, d, sup, a, openHi)
			}
		}
	})
}

// FuzzRegRecordUntrustedBytes feeds untrusted byte slices to DecodeRegRecord,
// verifying zero panics, strict wire-domain rejection with ErrCorrupt, and
// round-trip bijectivity on every accepted 16-byte record.
func FuzzRegRecordUntrustedBytes(f *testing.F) {
	valid := EncodeRegRecord(RegRecord{
		Root: 1, SuffixWidth: 8, GroupTarget: 16,
		LeafType: node.PageLeafSegregated, BranchType: node.PageBranchSegBuffer,
		Policy: PolicyFence | PolicyDrainFullest, SpillDepth: 2, NodeSizeExp: 1,
	})
	f.Add(valid)
	for _, policy := range []byte{4, 63, 79, 80, 255} {
		b := bytes.Clone(valid)
		b[13] = policy
		f.Add(b)
	}
	f.Add(make([]byte, 16))
	f.Add([]byte{1, 2, 3})

	f.Fuzz(func(t *testing.T, b []byte) {
		rec, err := DecodeRegRecord(b)
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("DecodeRegRecord error %v does not wrap ErrCorrupt", err)
			}
			return
		}
		if len(b) != 16 {
			t.Fatalf("DecodeRegRecord accepted len=%d", len(b))
		}
		if rec.GroupTarget == 0 || rec.NodeSizeExp > MaxNodeSizeExp || rec.Policy >= 80 ||
			rec.BranchType != node.PageBranchSegBuffer && (rec.Policy != 0 || rec.SpillDepth != 0) {
			t.Fatalf("DecodeRegRecord accepted out-of-domain fields: %+v", rec)
		}
		re := EncodeRegRecord(rec)
		if !bytes.Equal(re, b) {
			t.Fatalf("EncodeRegRecord(DecodeRegRecord(b)) = %x, want %x", re, b)
		}
	})
}

// TestTreeBoundaryAndGateTable pins DecodeRegRecord wire domain rejections,
// SetSuffixBounds sticky-error / clearing matrix, and empty-key DeleteRange edges.
func TestTreeBoundaryAndGateTable(t *testing.T) {
	// 1. DecodeRegRecord rejection table (covering GroupTarget=0 and unknown layouts).
	base := EncodeRegRecord(RegRecord{
		Root: 7, GroupTarget: 16,
		LeafType: node.PageLeafInterleaved, BranchType: node.PageBranchPlain,
	})
	regCases := []struct {
		name string
		mut  func([]byte) []byte
	}{
		{"short-15", func(b []byte) []byte { return b[:15] }},
		{"long-17", func(b []byte) []byte { return append(b, 0) }},
		{"zero-group-target", func(b []byte) []byte { b[10] = 0; return b }},
		{"unknown-leaf-0", func(b []byte) []byte { b[11] = 0; return b }},
		{"unknown-leaf-branch-byte", func(b []byte) []byte { b[11] = node.PageBranchPlain; return b }},
		{"unknown-branch-0", func(b []byte) []byte { b[12] = 0; return b }},
		{"unknown-branch-leaf-byte", func(b []byte) []byte { b[12] = node.PageLeafSegregated; return b }},
		{"unknown-reserve-code", func(b []byte) []byte { b[12] = node.PageBranchSegBuffer; b[13] = 20 << 2; return b }},
		{"policy-on-plain-branch", func(b []byte) []byte { b[13] = PolicyFence; return b }},
		{"spill-on-segregated-branch", func(b []byte) []byte { b[12] = node.PageBranchSegBase; b[14] = 1; return b }},
		{"exp-5", func(b []byte) []byte { b[15] = 5; return b }},
	}
	for _, rc := range regCases {
		t.Run("reg/"+rc.name, func(t *testing.T) {
			in := rc.mut(bytes.Clone(base))
			if _, err := DecodeRegRecord(in); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("DecodeRegRecord(%x) = %v, want ErrCorrupt", in, err)
			}
		})
	}

	// 2. Empty-key & DeleteRange boundary table across plain and buffered layouts.
	for _, lc := range []layoutCase{
		{"ivl-plain", node.LeafInterleaved{}, node.BranchPlain{}},
		{"seg-buf", node.LeafSegregated{}, node.BranchBuffered{}},
	} {
		cfg := node.Config{PageSize: 4096, GroupTarget: 4, Checksums: true}
		drCases := []struct {
			name     string
			lo, hi   []byte
			wantKeys []string
		}{
			{"nil-to-empty-noop", nil, []byte{}, []string{"", "a", "b", "c"}},
			{"equal-bounds-noop", []byte("a"), []byte("a"), []string{"", "a", "b", "c"}},
			{"inverted-bounds-noop", []byte("c"), []byte("a"), []string{"", "a", "b", "c"}},
			{"empty-to-a-drops-empty-key", []byte{}, []byte("a"), []string{"a", "b", "c"}},
			{"a-to-c-half-open", []byte("a"), []byte("c"), []string{"", "c"}},
			{"empty-to-nil-drops-all", []byte{}, nil, nil},
			{"nil-to-nil-drops-all", nil, nil, nil},
		}
		for _, dc := range drCases {
			t.Run(lc.name+"/"+dc.name, func(t *testing.T) {
				mp := newMemPager()
				wt := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
				for _, k := range []string{"", "a", "b", "c"} {
					if err := wt.Put([]byte(k), []byte("v")); err != nil {
						t.Fatal(err)
					}
				}
				if err := wt.DeleteRange(dc.lo, dc.hi); err != nil {
					t.Fatal(err)
				}
				c := wt.Cursor()
				var got []string
				for ok := c.First(); ok; ok = c.Next() {
					got = append(got, string(c.Key()))
				}
				if !slices.Equal(got, dc.wantKeys) {
					t.Fatalf("got=%q, want %q", got, dc.wantKeys)
				}
			})
		}

		// 3. SetSuffixBounds sticky-error and clearing matrix.
		t.Run(lc.name+"/suffix-bounds-sticky-and-clear", func(t *testing.T) {
			// SuffixWidth == 0: non-nil bound sets sticky non-ErrCorrupt error that (nil, nil) does not clear.
			mp0 := newMemPager()
			wt0 := NewWriter(node.Config{PageSize: 4096, GroupTarget: 4}, lc.leaf, lc.branch, 0, mp0, nil)
			_ = wt0.Put([]byte("k"), []byte("v"))
			c0 := wt0.Cursor()
			c0.SetSuffixBounds(nil, nil)
			if c0.Err() != nil || !c0.First() {
				t.Fatalf("SetSuffixBounds(nil, nil) on SuffixWidth=0 failed: err=%v", c0.Err())
			}
			c0.SetSuffixBounds([]byte{1}, nil)
			if c0.Err() == nil || errors.Is(c0.Err(), ErrCorrupt) || c0.Valid() {
				t.Fatalf("expected non-ErrCorrupt sticky error on SuffixWidth=0, got err=%v valid=%v", c0.Err(), c0.Valid())
			}
			c0.SetSuffixBounds(nil, nil)
			if c0.Err() == nil || c0.First() {
				t.Fatalf("SetSuffixBounds(nil, nil) cleared sticky error: err=%v", c0.Err())
			}

			// SuffixWidth == 4: wrong-length bound sets sticky error; min > max is empty without error and (nil, nil) restores short keys.
			mp4 := newMemPager()
			wt4 := NewWriter(node.Config{PageSize: 4096, GroupTarget: 4, SuffixWidth: 4}, lc.leaf, lc.branch, 0, mp4, nil)
			_ = wt4.Put([]byte("x"), []byte("short"))
			_ = wt4.Put([]byte("key\x00\x00\x00\x05"), []byte("five"))
			c4 := wt4.Cursor()
			c4.SetSuffixBounds([]byte{0, 0, 0, 9}, []byte{0, 0, 0, 2})
			if c4.First() || c4.Err() != nil {
				t.Fatalf("min > max should be empty with nil Err, got err=%v", c4.Err())
			}
			c4.SetSuffixBounds(nil, nil)
			var restored []string
			for ok := c4.First(); ok; ok = c4.Next() {
				restored = append(restored, string(c4.Key()))
			}
			if !slices.Equal(restored, []string{"key\x00\x00\x00\x05", "x"}) {
				t.Fatalf("clearing bounds restored %q, want both suffixed and short keys", restored)
			}
			c4.SetSuffixBounds([]byte{1, 2, 3}, nil)
			if c4.Err() == nil || errors.Is(c4.Err(), ErrCorrupt) {
				t.Fatalf("wrong-length bound err=%v, want non-ErrCorrupt error", c4.Err())
			}
		})

		// 4. SeekGE / SeekLT postcondition guard under unchecksummed branch separator rot.
		t.Run(lc.name+"/corrupt-branch-seek-postcondition", func(t *testing.T) {
			mp := newMemPager()
			scfg := node.Config{PageSize: 4096, GroupTarget: 4, Checksums: false}
			wt := NewWriter(scfg, lc.leaf, node.BranchPlain{}, 0, mp, nil)
			for i := 0; i < 180; i++ {
				k := fmt.Appendf(nil, "item_%04d_padding_for_multi_leaf_split", i)
				if err := wt.Put(k, []byte("v")); err != nil {
					t.Fatal(err)
				}
			}
			mp.commitAll()
			if lc.branch.Type() == node.PageBranchSegBuffer {
				// Also build a buffered multi-leaf tree and corrupt its root plain/segb separator!
				mpb := newMemPager()
				wtb := NewWriter(scfg, lc.leaf, node.BranchBuffered{}, 0, mpb, nil)
				for i := 0; i < 240; i++ {
					k := fmt.Appendf(nil, "item_%04d_padding_for_multi_leaf_split", i)
					if err := wtb.Put(k, bytes.Repeat([]byte{'v'}, 200)); err != nil {
						t.Fatal(err)
					}
				}
				mpb.commitAll()
				rootPage := mpb.arenaAt(wtb.Root())
				if node.TypeOf(rootPage) != node.PageBranchSegBuffer {
					t.Fatalf("expected buffered branch root, got %#x", node.TypeOf(rootPage))
				}
				bb := node.BranchBuffered{}
				ptr0 := bb.Ptr0(&scfg, rootPage)
				var kb []byte
				var seps []node.Sep
				if err := bb.DecodeAll(&scfg, rootPage, &kb, func(s node.Sep) {
					seps = append(seps, node.Sep{Key: fmt.Appendf(nil, "z_%04d", len(seps)), Ptr: s.Ptr})
				}); err != nil {
					t.Fatal(err)
				}
				if built := bb.Build(&scfg, rootPage, seps, ptr0); built != len(seps) {
					t.Fatalf("rebuild rootPage built %d/%d", built, len(seps))
				}
				// First verify quiescent BranchBuffered bypass (flagSubtreeBuffered == 0):
				// SeekGE and cached-leaf SeekGE still enforce probe-order postconditions.
				rdQ := NewReader(scfg, lc.leaf, node.BranchBuffered{}, wtb.Root(), mpb)
				cQ := rdQ.Cursor()
				if cQ.SeekGE([]byte("iz")) || !errors.Is(cQ.Err(), ErrCorrupt) {
					t.Fatalf("quiescent buffered SeekGE err=%v valid=%v, want ErrCorrupt", cQ.Err(), cQ.Valid())
				}
				cQSame := rdQ.Cursor()
				if !cQSame.First() {
					t.Fatalf("quiescent buffered First failed: %v", cQSame.Err())
				}
				if cQSame.SeekGE([]byte("iz")) || !errors.Is(cQSame.Err(), ErrCorrupt) {
					t.Fatalf("quiescent buffered cached-leaf SeekGE(iz): valid=%v key=%q err=%v, want ErrCorrupt", cQSame.Valid(), cQSame.Key(), cQSame.Err())
				}
				// Now mark rootPage subtree-buffered so mergeCursor runs and verifies
				// its frontier/order guards across SeekGE, Last, SeekLT, and cached-leaf SeekGE.
				node.SetSubtreeBuffered(rootPage, true)
				rd := NewReader(scfg, lc.leaf, node.BranchBuffered{}, wtb.Root(), mpb)
				c := rd.Cursor()
				if c.SeekGE([]byte("iz")) {
					t.Fatalf("buffered SeekGE landed out of order at %q", c.Key())
				}
				if !errors.Is(c.Err(), ErrCorrupt) {
					t.Fatalf("buffered SeekGE err=%v, want ErrCorrupt", c.Err())
				}
				cLast := rd.Cursor()
				if cLast.Last() || !errors.Is(cLast.Err(), ErrCorrupt) {
					t.Fatalf("buffered Last on rotted sep0: valid=%v key=%q err=%v, want ErrCorrupt", cLast.Valid(), cLast.Key(), cLast.Err())
				}
				cLT := rd.Cursor()
				if cLT.SeekLT([]byte("z~")) || !errors.Is(cLT.Err(), ErrCorrupt) {
					t.Fatalf("buffered SeekLT(z~) on rotted sep0: valid=%v key=%q err=%v, want ErrCorrupt", cLT.Valid(), cLT.Key(), cLT.Err())
				}
				cSameLeaf := rd.Cursor()
				if !cSameLeaf.First() {
					t.Fatalf("buffered First failed: %v", cSameLeaf.Err())
				}
				if cSameLeaf.SeekGE([]byte("iz")) || !errors.Is(cSameLeaf.Err(), ErrCorrupt) {
					t.Fatalf("buffered cached-leaf SeekGE(iz): valid=%v key=%q err=%v, want ErrCorrupt", cSameLeaf.Valid(), cSameLeaf.Key(), cSameLeaf.Err())
				}
				return
			}
			rootPage := mp.arenaAt(wt.Root())
			cellOff := int(rootPage[20]) | int(rootPage[21])<<8
			rootPage[cellOff] = 'z'
			rd := NewReader(scfg, lc.leaf, node.BranchPlain{}, wt.Root(), mp)
			c := rd.Cursor()
			if c.SeekGE([]byte("iz")) {
				t.Fatalf("plain SeekGE landed out of order at %q", c.Key())
			}
			if !errors.Is(c.Err(), ErrCorrupt) {
				t.Fatalf("plain SeekGE err=%v, want ErrCorrupt", c.Err())
			}
			// Now set sep0 to "\x00" so SeekLT("\x01") routes right to leaf1 ("item_...") >= "\x01".
			rootPage[cellOff] = 0x00
			c2 := rd.Cursor()
			if c2.SeekLT([]byte{0x01}) {
				t.Fatalf("plain SeekLT landed out of order at %q", c2.Key())
			}
			if !errors.Is(c2.Err(), ErrCorrupt) {
				t.Fatalf("plain SeekLT err=%v, want ErrCorrupt", c2.Err())
			}
		})

		// 5. Non-zero Reserved[1:8] on 0x06 overflow head is rejected with ErrCorrupt+ErrStructure
		// on both Tree.Get (headPage) and Tree.CompactStep (judgedExtent).
		t.Run(lc.name+"/overflow-head-nonzero-reserved", func(t *testing.T) {
			mp := newMemPager()
			ocfg := node.Config{PageSize: 4096, GroupTarget: 4, Checksums: false}
			wt := NewWriter(ocfg, lc.leaf, lc.branch, 0, mp, nil)
			if err := wt.Put([]byte("big"), bytes.Repeat([]byte{'V'}, 5000)); err != nil {
				t.Fatal(err)
			}
			mp.commitAll()
			patched := false
			for id := node.UnitID(1); id < mp.next; id++ {
				u := mp.arenaAt(id)
				if len(u) >= 8 && u[0] == node.PageOverflowHead {
					u[2] = 0x40
					patched = true
					break
				}
			}
			if !patched {
				t.Fatal("failed to find 0x06 overflow head unit")
			}
			rd := NewReader(ocfg, lc.leaf, lc.branch, wt.Root(), mp)
			if _, _, err := rd.Get([]byte("big")); !errors.Is(err, ErrCorrupt) || !errors.Is(err, node.ErrStructure) {
				t.Fatalf("Get on overflow head with Reserved[2]!=0 got %v, want ErrCorrupt+ErrStructure", err)
			}
			wtMaint := NewWriter(ocfg, lc.leaf, lc.branch, wt.Root(), mp, nil)
			_, _, merr := wtMaint.RelocateRange(1, ^node.UnitID(0), 8, func(int, int, int) bool { return true }, nil)
			if !errors.Is(merr, ErrCorrupt) || !errors.Is(merr, node.ErrStructure) {
				t.Fatalf("Relocate on overflow head with Reserved[2]!=0 got %v, want ErrCorrupt+ErrStructure", merr)
			}
		})
	}
}
