package tree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/node"
	"pgregory.net/rapid"
)

type countingReader struct {
	PageReader
	runs int
}

func (r *countingReader) Run(first node.UnitID, n int) []byte {
	r.runs++
	return r.PageReader.Run(first, n)
}

func (r *countingReader) Frame(first node.UnitID, n int) ([]byte, error) {
	r.runs++
	return r.PageReader.Frame(first, n)
}

func allTreeLayouts() []layoutCase {
	return append(layoutCases(),
		layoutCase{"ivl-buf", node.LeafInterleaved{}, node.BranchBuffered{}},
		layoutCase{"seg-buf", node.LeafSegregated{}, node.BranchBuffered{}},
	)
}

func TestEstimateSpanBoundsAndMonotonicity(t *testing.T) {
	for _, lc := range allTreeLayouts() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 8, SuffixWidth: 8, Checksums: true, BufferFence: true, SpillDepth: 1}
			mp := newMemPager()
			empty := NewReader(cfg, lc.leaf, lc.branch, 0, mp)
			if got, err := empty.EstimateSpan(nil, nil); err != nil || got != 0 {
				t.Fatalf("empty [nil, nil) = (%v, %v), want (0, nil)", got, err)
			}
			if got, err := empty.EstimateSpan([]byte("a"), []byte("z")); err != nil || got != 0 {
				t.Fatalf("empty [a, z) = (%v, %v), want (0, nil)", got, err)
			}

			// Single-group tree: non-empty [lo, hi) covering keys in group 0
			// must report > 0, while [lo, hi) strictly below r_0 reports 0.
			wt := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
			for i := 0; i < 4; i++ {
				if err := wt.Put(hlcKey(fmt.Sprintf("m/%04d", i), uint64(i+1), 8), []byte("v")); err != nil {
					t.Fatal(err)
				}
			}
			mp.commitAll()
			rd1 := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), mp)
			if got, err := rd1.EstimateSpan(nil, nil); err != nil || got != 1 {
				t.Fatalf("single-group [nil, nil) = (%v, %v), want (1, nil)", got, err)
			}
			if got, err := rd1.EstimateSpan([]byte{}, nil); err != nil || got != 1 {
				t.Fatalf("single-group [\"\", nil) = (%v, %v), want (1, nil)", got, err)
			}
			if got, err := rd1.EstimateSpan(nil, []byte{}); err != nil || got != 0 {
				t.Fatalf("single-group [nil, \"\") = (%v, %v), want (0, nil)", got, err)
			}
			if got, err := rd1.EstimateSpan([]byte("m/0000"), []byte("m/0003")); err != nil || got <= 0 {
				t.Fatalf("single-group [m/0000, m/0003) = (%v, %v), want > 0", got, err)
			}
			// Both bounds >= r_0 inside group 0 (glo == 0, ghi == 0): must still be > 0.
			if got, err := rd1.EstimateSpan(hlcKey("m/0000", 1, 8), hlcKey("m/0003", 4, 8)); err != nil || got <= 0 {
				t.Fatalf("single-group intra-group [k0, k3) = (%v, %v), want > 0", got, err)
			}
			if got, err := rd1.EstimateSpan([]byte("a"), []byte("b")); err != nil || got != 0 {
				t.Fatalf("single-group below r_0 [a, b) = (%v, %v), want (0, nil)", got, err)
			}
			if got, err := rd1.EstimateSpan([]byte("z"), []byte("a")); err != nil || got != 0 {
				t.Fatalf("inverted [z, a) = (%v, %v), want (0, nil)", got, err)
			}

			// Multi-level tree (height >= 3) with overflow keys included.
			wt = NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
			var sampleKeys [][]byte
			sampleKeys = append(sampleKeys, nil, []byte{})
			for i := 0; i < 1200; i++ {
				var k []byte
				if i%97 == 0 {
					k = hlcKey(strings.Repeat("L", 1200)+fmt.Sprintf("/%05d", i), uint64(i), 8)
				} else {
					k = hlcKey(fmt.Sprintf("k/%05d/doc", i), uint64(i), 8)
				}
				if err := wt.Put(k, bytes.Repeat([]byte("V"), 48)); err != nil {
					t.Fatal(err)
				}
				if i%11 == 0 || i%11 == 1 {
					sampleKeys = append(sampleKeys, k, append(bytes.Clone(k), 0))
				}
			}
			mp.commitAll()
			cr := &countingReader{PageReader: mp}
			rd := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), cr)

			// Verify [nil, hi) == ["", hi) identity.
			for _, hi := range sampleKeys[2:12] {
				eNil, err1 := rd.EstimateSpan(nil, hi)
				eEmpty, err2 := rd.EstimateSpan([]byte{}, hi)
				if err1 != nil || err2 != nil || eNil != eEmpty {
					t.Fatalf("EstimateSpan(nil, %x)=(%v,%v) != EstimateSpan(\"\", %x)=(%v,%v)", hi, eNil, err1, hi, eEmpty, err2)
				}
			}

			// Universal range-inclusion monotonicity: R(loA, hiA) ⊆ R(loB, hiB) => est(A) <= est(B).
			rng := rand.New(rand.NewPCG(91, 137))
			canonLo := func(b []byte) []byte {
				if b == nil {
					return []byte{}
				}
				return b
			}
			subset := func(loA, hiA, loB, hiB []byte) bool {
				// Empty A is a subset of every B.
				if hiA != nil && bytes.Compare(loA, hiA) >= 0 {
					return true
				}
				// Non-empty A cannot be a subset of empty B.
				if hiB != nil && bytes.Compare(loB, hiB) >= 0 {
					return false
				}
				if bytes.Compare(canonLo(loB), canonLo(loA)) > 0 {
					return false
				}
				if hiB == nil {
					return true
				}
				if hiA == nil {
					return false
				}
				return bytes.Compare(hiA, hiB) <= 0
			}
			for trial := 0; trial < 500; trial++ {
				b1 := sampleKeys[rng.IntN(len(sampleKeys))]
				b2 := sampleKeys[rng.IntN(len(sampleKeys))]
				b3 := sampleKeys[rng.IntN(len(sampleKeys))]
				b4 := sampleKeys[rng.IntN(len(sampleKeys))]
				eA, errA := rd.EstimateSpan(b1, b2)
				eB, errB := rd.EstimateSpan(b3, b4)
				if errA != nil || errB != nil {
					t.Fatalf("trial %d: errA=%v errB=%v", trial, errA, errB)
				}
				if eA < 0 || eA > 1 || eB < 0 || eB > 1 {
					t.Fatalf("trial %d: out of [0, 1]: %v, %v", trial, eA, eB)
				}
				if subset(b1, b2, b3, b4) && eA > eB {
					t.Fatalf("trial %d: monotonicity violated: [%x, %x)=%0.17g > [%x, %x)=%0.17g",
						trial, b1, b2, eA, b3, b4, eB)
				}
				if subset(b3, b4, b1, b2) && eB > eA {
					t.Fatalf("trial %d: monotonicity violated: [%x, %x)=%0.17g > [%x, %x)=%0.17g",
						trial, b3, b4, eB, b1, b2, eA)
				}
			}

			// Poisoned writer refuses EstimateSpan with ErrPoisoned even on lo >= hi.
			pw := NewWriter(cfg, lc.leaf, lc.branch, wt.Root(), mp, nil)
			_ = pw.poison(ErrUnsorted)
			if _, err := pw.EstimateSpan([]byte("z"), []byte("a")); !errors.Is(err, ErrPoisoned) {
				t.Fatalf("poisoned EstimateSpan = %v, want ErrPoisoned", err)
			}

			// Corrupt root page surfaces ErrCorrupt even on [nil, nil).
			mp.Run(wt.Root(), 1)[0] = 0x7f
			badRD := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), mp)
			if _, err := badRD.EstimateSpan(nil, nil); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("corrupt root [nil, nil) = %v, want ErrCorrupt", err)
			}
		})
	}
}

func TestSetSuffixBoundsOracle(t *testing.T) {
	for _, w := range []int{4, 8, 13} {
		t.Run(fmt.Sprintf("w=%d", w), func(t *testing.T) {
			mkSfx := func(hiByte, tail byte) []byte {
				b := make([]byte, w)
				b[0] = hiByte
				b[w-1] = tail
				return b
			}
			for _, lc := range allTreeLayouts() {
				t.Run(lc.name, func(t *testing.T) {
					cfg := node.Config{
						PageSize:    4096,
						GroupTarget: 4,
						SuffixWidth: w,
						Checksums:   true,
						BufferFence: true,
						SpillDepth:  2,
					}
					mp := newMemPager()
					wt := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
					oracle := map[string]string{}

					put := func(k []byte, v string) {
						if err := wt.Put(k, []byte(v)); err != nil {
							t.Fatal(err)
						}
						oracle[string(k)] = v
					}
					del := func(k []byte) {
						if _, err := wt.Delete(k); err != nil {
							t.Fatal(err)
						}
						delete(oracle, string(k))
					}

					// Short keys (< SuffixWidth): must never appear when suffix filter is active.
					put([]byte{}, "empty")
					put([]byte("a"), "short-a")
					put([]byte("z"), "short-z")

					// Interleave non-matching keys of different lengths (both short keys
					// len < w across multiple restart groups and a longer suffixed key)
					// strictly between two matching versions of the same logical key "m"
					// so NextLogical must re-check SameLogicalKey after settleForward.
					put(append([]byte("m"), mkSfx(0x50, 2)...), "m-v1")
					for j := 0; j < 10; j++ {
						put([]byte{'m', 0x51, byte(j)}, fmt.Sprintf("m-short-%d", j))
					}
					put(append(append([]byte("m"), mkSfx(0x50, 3)...), mkSfx(0x10, 1)...), "m-longer-nonmatching")
					put(append([]byte("m"), mkSfx(0x52, 7)...), "m-v2")

					// Seed multi-group leaves: group 0 gets hot suffix 0x50, while
					// later groups get cold suffix 0x10, forcing backward seeks
					// to scan past several groups to reach group 0.
					for lk := 0; lk < 90; lk++ {
						prefix := fmt.Sprintf("doc/%04d/", lk)
						if lk == 45 {
							prefix = strings.Repeat("O", 1100) + fmt.Sprintf("/%04d/", lk) // overflow key
						}
						if lk%15 == 0 {
							put(append([]byte(prefix), mkSfx(0x50, 2)...), fmt.Sprintf("v-%d-50-2", lk))
							if lk == 15 {
								// Longer non-matching key sorting strictly between lk=15's two matching versions.
								put(append(append([]byte(prefix), mkSfx(0x50, 2)...), mkSfx(0x10, 1)...), "v-15-mid-longer")
							}
							put(append([]byte(prefix), mkSfx(0x50, 7)...), fmt.Sprintf("v-%d-50-7", lk))
						}
						for c := 0; c < 4; c++ {
							put(append([]byte(prefix), mkSfx(byte(0x10+c), 1)...), fmt.Sprintf("v-%d-cold-%d", lk, c))
						}
					}

					// Commit base so subsequent mutations stay in buffered branches
					// on buffered layouts (tombstoning a matching leaf key + adding a
					// shallow matching Put over an otherwise cold key range!).
					mp.commitAll()
					wt = NewWriter(cfg, lc.leaf, lc.branch, wt.Root(), mp, nil)
					del(append([]byte("doc/0030/"), mkSfx(0x50, 2)...))
					put(append([]byte("doc/0031/"), mkSfx(0x50, 5)...), "shallow-put-in-cold-range")
					put(append([]byte("doc/0032/"), mkSfx(0x90, 1)...), "shallow-nonmatching-put")
					mp.commitAll()

					rd := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), mp)

					type kv struct {
						k []byte
						v string
					}
					expectFiltered := func(lo, hi []byte) []kv {
						var out []kv
						for k, v := range oracle {
							kb := []byte(k)
							if lo == nil && hi == nil {
								out = append(out, kv{kb, v})
								continue
							}
							if len(kb) < w {
								continue
							}
							if lo != nil && hi != nil && bytes.Compare(lo, hi) > 0 {
								continue
							}
							sfx := kb[len(kb)-w:]
							if lo != nil && bytes.Compare(sfx, lo) < 0 {
								continue
							}
							if hi != nil && bytes.Compare(sfx, hi) > 0 {
								continue
							}
							out = append(out, kv{kb, v})
						}
						slices.SortFunc(out, func(a, b kv) int { return bytes.Compare(a.k, b.k) })
						return out
					}

					bands := [][2][]byte{
						{mkSfx(0x50, 0), mkSfx(0x55, 9)},     // hot band covering 0x50..0x52 (incl. interleaved "m" versions)
						{mkSfx(0x50, 4), mkSfx(0x50, 8)},     // sub-band sharing 8-byte prefix when W>8
						{mkSfx(0x50, 9), mkSfx(0x50, 1)},     // empty: min > max across all w (same 8B prefix when W>8)
						{mkSfx(0xFE, 0), mkSfx(0xFF, 9)},     // disjoint high band (0 hits across all w)
						{nil, bytes.Repeat([]byte{0xff}, w)}, // unbounded min, max all-FF (excludes short keys)
						{make([]byte, w), nil},               // min all-00, unbounded max (excludes short keys)
						{nil, nil},                           // cleared filter (includes short keys)
					}

					c := rd.Cursor()
					for bi, band := range bands {
						lo, hi := band[0], band[1]
						// Mutate caller slice after SetSuffixBounds to verify defensive copy.
						loArg, hiArg := bytes.Clone(lo), bytes.Clone(hi)
						c.SetSuffixBounds(loArg, hiArg)
						if len(loArg) > 0 {
							loArg[0] ^= 0xff
						}
						if len(hiArg) > 0 {
							hiArg[0] ^= 0xff
						}
						if c.Valid() {
							t.Fatalf("band %d: cursor stayed Valid immediately after SetSuffixBounds", bi)
						}
						want := expectFiltered(lo, hi)

						// 1. First + Next
						var gotFwd []kv
						for ok := c.First(); ok; ok = c.Next() {
							v, err := c.Value()
							if err != nil {
								t.Fatal(err)
							}
							gotFwd = append(gotFwd, kv{bytes.Clone(c.Key()), string(v)})
						}
						if c.Err() != nil {
							t.Fatalf("band %d First/Next err: %v", bi, c.Err())
						}
						if !slices.EqualFunc(gotFwd, want, func(a, b kv) bool { return bytes.Equal(a.k, b.k) && a.v == b.v }) {
							t.Fatalf("band %d First/Next count=%d, want=%d", bi, len(gotFwd), len(want))
						}

						// 2. Last + Prev
						var gotRev []kv
						for ok := c.Last(); ok; ok = c.Prev() {
							v, err := c.Value()
							if err != nil {
								t.Fatal(err)
							}
							gotRev = append(gotRev, kv{bytes.Clone(c.Key()), string(v)})
						}
						if c.Err() != nil {
							t.Fatalf("band %d Last/Prev err: %v", bi, c.Err())
						}
						slices.Reverse(gotRev)
						if !slices.EqualFunc(gotRev, want, func(a, b kv) bool { return bytes.Equal(a.k, b.k) && a.v == b.v }) {
							t.Fatalf("band %d Last/Prev count=%d, want=%d", bi, len(gotRev), len(want))
						}

						// 3. SeekGE & SeekLT across probes
						probes := [][]byte{
							nil,
							[]byte{},
							[]byte("doc/0000/"),
							[]byte("doc/0030/"),
							[]byte("doc/0031/"),
							[]byte("doc/0046/"),
							[]byte("zzz"),
						}
						if len(want) > 0 {
							probes = append(probes, want[0].k, want[len(want)/2].k, want[len(want)-1].k)
						}
						for _, p := range probes {
							pCmp := p
							if pCmp == nil {
								pCmp = []byte{}
							}
							geIdx := slices.IndexFunc(want, func(it kv) bool { return bytes.Compare(it.k, pCmp) >= 0 })
							gotOK := c.SeekGE(p)
							if c.Err() != nil {
								t.Fatalf("band %d SeekGE(%x) err: %v", bi, p, c.Err())
							}
							if geIdx < 0 {
								if gotOK {
									t.Fatalf("band %d SeekGE(%x) = %x, want exhausted", bi, p, c.Key())
								}
							} else if !gotOK || !bytes.Equal(c.Key(), want[geIdx].k) {
								t.Fatalf("band %d SeekGE(%x) = (%v, %x), want %x", bi, p, gotOK, c.Key(), want[geIdx].k)
							}

							ltIdx := -1
							for idx := len(want) - 1; idx >= 0; idx-- {
								if bytes.Compare(want[idx].k, pCmp) < 0 {
									ltIdx = idx
									break
								}
							}
							gotLTOK := c.SeekLT(p)
							if c.Err() != nil {
								t.Fatalf("band %d SeekLT(%x) err: %v", bi, p, c.Err())
							}
							if ltIdx < 0 {
								if gotLTOK {
									t.Fatalf("band %d SeekLT(%x) = %x, want exhausted", bi, p, c.Key())
								}
							} else if !gotLTOK || !bytes.Equal(c.Key(), want[ltIdx].k) {
								t.Fatalf("band %d SeekLT(%x) = (%v, %x), want %x", bi, p, gotLTOK, c.Key(), want[ltIdx].k)
							}
						}

						// 4. NextLogical over filtered view
						var wantLogical []kv
						for _, it := range want {
							if len(wantLogical) == 0 || !node.SameLogicalKey(wantLogical[len(wantLogical)-1].k, it.k, w) {
								wantLogical = append(wantLogical, it)
							}
						}
						var gotLogical []kv
						for ok := c.First(); ok; ok = c.NextLogical() {
							v, err := c.Value()
							if err != nil {
								t.Fatal(err)
							}
							gotLogical = append(gotLogical, kv{bytes.Clone(c.Key()), string(v)})
						}
						if !slices.EqualFunc(gotLogical, wantLogical, func(a, b kv) bool { return bytes.Equal(a.k, b.k) && a.v == b.v }) {
							t.Fatalf("band %d NextLogical count=%d, want=%d", bi, len(gotLogical), len(wantLogical))
						}
					}

					// Validation refusals: wrong length invalidates cursor with non-ErrCorrupt sticky error.
					cBad := rd.Cursor()
					cBad.First()
					cBad.SetSuffixBounds([]byte{1}, nil)
					if cBad.Valid() || cBad.Err() == nil || errors.Is(cBad.Err(), ErrCorrupt) {
						t.Fatalf("wrong min length: Valid=%v Err=%v", cBad.Valid(), cBad.Err())
					}
					// Sticky error must survive SetSuffixBounds(nil, nil).
					cBad.SetSuffixBounds(nil, nil)
					if cBad.Err() == nil || cBad.First() {
						t.Fatalf("sticky error cleared by SetSuffixBounds(nil, nil): Err=%v", cBad.Err())
					}

					// Corrupt root page under empty suffix interval (min > max) must
					// still verify the root page across First, Last, SeekGE, and SeekLT.
					mpRot := newMemPager()
					wtRot := NewWriter(cfg, lc.leaf, lc.branch, 0, mpRot, nil)
					if err := wtRot.Put(append([]byte("doc/0000/"), mkSfx(0x50, 2)...), []byte("v")); err != nil {
						t.Fatal(err)
					}
					mpRot.commitAll()
					mpRot.arenaAt(wtRot.Root())[0] ^= 0xff
					for _, op := range []string{"First", "Last", "SeekGE", "SeekLT"} {
						cRot := NewReader(cfg, lc.leaf, lc.branch, wtRot.Root(), mpRot).Cursor()
						cRot.SetSuffixBounds(mkSfx(0x50, 9), mkSfx(0x50, 1))
						var ok bool
						switch op {
						case "First":
							ok = cRot.First()
						case "Last":
							ok = cRot.Last()
						case "SeekGE":
							ok = cRot.SeekGE([]byte("doc/0000/"))
						case "SeekLT":
							ok = cRot.SeekLT([]byte("doc/9999/"))
						}
						if ok || !errors.Is(cRot.Err(), ErrCorrupt) {
							t.Fatalf("corrupt root under min>max %s: ok=%v err=%v, want false + ErrCorrupt", op, ok, cRot.Err())
						}
						if cRot.live() {
							t.Fatalf("failed cursor reported live() == true after %s", op)
						}
						cRot.SetSuffixBounds(nil, nil)
						if !cRot.sfxOn || !cRot.sfxEmpty || !errors.Is(cRot.Err(), ErrCorrupt) {
							t.Fatalf("SetSuffixBounds(nil, nil) mutated failed cursor state after %s: sfxOn=%v sfxEmpty=%v err=%v",
								op, cRot.sfxOn, cRot.sfxEmpty, cRot.Err())
						}
						cRot.SetSuffixBounds(mkSfx(0x50, 1), mkSfx(0x50, 9))
						if !cRot.sfxEmpty || !errors.Is(cRot.Err(), ErrCorrupt) {
							t.Fatalf("SetSuffixBounds(valid) mutated failed cursor state after %s: sfxEmpty=%v err=%v",
								op, cRot.sfxEmpty, cRot.Err())
						}
					}
				})
			}
		})
	}

	// SuffixWidth == 0: (nil, nil) succeeds; non-nil (including zero-len []byte{}) fails without ErrCorrupt.
	cfg0 := node.Config{PageSize: 4096, GroupTarget: 8, SuffixWidth: 0, Checksums: true}
	mp0 := newMemPager()
	wt0 := NewWriter(cfg0, node.LeafSegregated{}, node.BranchSegregated{}, 0, mp0, nil)
	if err := wt0.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	mp0.commitAll()
	rd0 := NewReader(cfg0, node.LeafSegregated{}, node.BranchSegregated{}, wt0.Root(), mp0)
	c0 := rd0.Cursor()
	c0.SetSuffixBounds(nil, nil)
	if !c0.First() || c0.Err() != nil {
		t.Fatalf("SuffixWidth==0 SetSuffixBounds(nil, nil) broke cursor: %v", c0.Err())
	}
	c0.SetSuffixBounds([]byte{0}, nil)
	if c0.Valid() || c0.Err() == nil || errors.Is(c0.Err(), ErrCorrupt) || c0.First() {
		t.Fatalf("SuffixWidth==0 non-nil bound: Valid=%v Err=%v", c0.Valid(), c0.Err())
	}
	for _, pair := range [][2][]byte{{[]byte{}, nil}, {nil, []byte{}}} {
		cEmpty := rd0.Cursor()
		cEmpty.SetSuffixBounds(pair[0], pair[1])
		if cEmpty.Valid() || cEmpty.Err() == nil || errors.Is(cEmpty.Err(), ErrCorrupt) || cEmpty.First() {
			t.Fatalf("SuffixWidth==0 empty-slice bound: Valid=%v Err=%v", cEmpty.Valid(), cEmpty.Err())
		}
	}
}

func TestCursorGateClearsParkedTCErrAndRefusesPoisonedTree(t *testing.T) {
	for _, lc := range allTreeLayouts() {
		t.Run(lc.name, func(t *testing.T) {
			// 1. Parked t.tcErr isolation: under Checksums: false, build a 2-leaf
			// tree where child 0 has 2 restart groups (group 0 an overflow key,
			// group 1 an inline key) and child 1 holds healthy inline keys.
			// Corrupting the overflow head (so group 0 parks t.tcErr) AND group 1's
			// restart offset (so SeekGroup fails with ErrCorrupt before EstimateSpan
			// calls checkTC) leaves t.tcErr non-nil; a subsequent Cursor.SeekGE into
			// healthy child 1 must clear t.tcErr via live()->gate() and succeed.
			cfg := node.Config{
				PageSize:    4096,
				GroupTarget: 1,
				SuffixWidth: 4,
				InlineT:     64,
				Checksums:   false,
				BufferFence: true,
				SpillDepth:  1,
			}
			mp := newMemPager()
			wt := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
			ovfKey := append([]byte("a/"), bytes.Repeat([]byte{'X'}, 80)...)
			idx := 0
			if err := wt.Load(func() ([]byte, []byte, bool, error) {
				switch idx {
				case 0:
					idx++
					return ovfKey, []byte("ovf"), true, nil
				case 1:
					idx++
					return []byte("b/second_group"), []byte("b"), true, nil
				default:
					if idx >= 250 {
						return nil, nil, false, nil
					}
					k := []byte(fmt.Sprintf("z/%04d/xxxx", idx))
					idx++
					return k, []byte("val"), true, nil
				}
			}); err != nil {
				t.Fatal(err)
			}
			mp.commitAll()

			rootPage := mp.arenaAt(wt.Root())
			if node.TypeOf(rootPage) == lc.leaf.Type() {
				t.Fatal("fixture remained a single leaf")
			}
			child0 := lc.branch.Ptr0(&cfg, rootPage)
			leaf0 := mp.arenaAt(child0)
			nR := node.Groups(leaf0)
			if nR < 2 {
				t.Fatalf("fixture child 0 has %d groups, want >= 2", nR)
			}
			// Keep exactly 2 groups on child 0 so phase1(2) probes group 0 first
			// (parking t.tcErr on the stomped overflow head) and group 1 second
			// (returning a structural error on its out-of-bounds restart offset).
			if lc.leaf.Type() == node.PageLeafSegregated {
				p := int(binary.LittleEndian.Uint16(leaf0[4096-2:]))
				origHeads := 4096 - 2 - p - 4*nR
				origLim := origHeads - 4*nR
				var meta0, head0 [4]byte
				copy(meta0[:], leaf0[origLim:origLim+4])
				copy(head0[:], leaf0[origHeads:origHeads+4])
				binary.LittleEndian.PutUint16(leaf0[4:6], 2)
				newHeads := 4096 - 2 - p - 4*2
				newLim := newHeads - 4*2
				copy(leaf0[newLim:newLim+4], meta0[:])
				copy(leaf0[newHeads:newHeads+4], head0[:])
				// Match group 0's head on group 1 so head4 ties and segSeekTail
				// reads RestartMeta[1]'s out-of-bounds offset.
				copy(leaf0[newHeads+4:newHeads+8], head0[:])
				binary.LittleEndian.PutUint16(leaf0[newLim+4:], 0xfff0)
			} else {
				binary.LittleEndian.PutUint16(leaf0[4:6], 2)
				binary.LittleEndian.PutUint16(leaf0[4096-4*2:], 0xfff0)
			}
			stompedOvf := false
			for id := node.UnitID(1); id < mp.next; id++ {
				if p := mp.arenaAt(id); len(p) > 0 && p[0] == node.PageOverflowHead {
					p[0] = 0x7f
					stompedOvf = true
				}
			}
			if !stompedOvf {
				t.Fatal("fixture produced no overflow head")
			}

			rd := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), mp)
			if _, err := rd.EstimateSpan(ovfKey, []byte("c")); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("EstimateSpan over corrupt leaf0 = %v, want ErrCorrupt", err)
			}
			if rd.tcErr == nil {
				t.Fatal("fixture did not leave a parked tcErr on rd")
			}
			c := rd.Cursor()
			target := []byte("z/0240/xxxx")
			if !c.SeekGE(target) || c.Err() != nil || !bytes.Equal(c.Key(), target) {
				t.Fatalf("SeekGE on healthy sibling failed from leaked tcErr: ok=%v key=%q err=%v", c.Valid(), c.Key(), c.Err())
			}

			// 2. Poisoned writer refusal: both a pre-positioned cursor (when Put
			// poisons without bumping gen) and a post-poison Cursor() (after Load
			// bumps gen and poisons) must refuse with ErrPoisoned.
			mpW := newMemPager()
			wt2 := NewWriter(cfg, lc.leaf, lc.branch, 0, mpW, nil)
			if err := wt2.Put(ovfKey, []byte("v1")); err != nil {
				t.Fatal(err)
			}
			if err := wt2.Put([]byte("m/ok/xxxx"), []byte("ok")); err != nil {
				t.Fatal(err)
			}
			mpW.commitAll()
			wt2 = NewWriter(cfg, lc.leaf, lc.branch, wt2.Root(), mpW, nil)
			for id := node.UnitID(1); id < mpW.next; id++ {
				if p := mpW.arenaAt(id); len(p) > 0 && p[0] == node.PageOverflowHead {
					p[0] = 0x7f
				}
			}
			cPre := wt2.Cursor()
			if !cPre.SeekGE([]byte("m/ok/xxxx")) {
				t.Fatalf("pre-poison SeekGE: %v", cPre.Err())
			}
			if err := wt2.Put(ovfKey, []byte("v2")); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("Put over corrupt overflow key = %v, want ErrCorrupt", err)
			}
			if cPre.Valid() {
				t.Fatal("pre-positioned cursor remained Valid() after tree poisoned")
			}
			if cPre.Next() || !errors.Is(cPre.Err(), ErrCursorInvalidated) {
				t.Fatalf("pre-positioned cursor Next() after failed Put: err=%v, want ErrCursorInvalidated", cPre.Err())
			}
			cAfterPut := wt2.Cursor()
			if cAfterPut.First() || !errors.Is(cAfterPut.Err(), ErrPoisoned) {
				t.Fatalf("post-Put-poison cursor First(): err=%v, want ErrPoisoned", cAfterPut.Err())
			}

			i := 0
			_ = wt2.Load(func() ([]byte, []byte, bool, error) {
				i++
				if i == 1 {
					return []byte("b/xxxx"), []byte("1"), true, nil
				}
				return []byte("a/xxxx"), []byte("2"), true, nil
			})
			for _, op := range []string{"SetSuffixBounds", "First", "Last", "SeekGE", "SeekLT"} {
				cPost := wt2.Cursor()
				switch op {
				case "SetSuffixBounds":
					cPost.SetSuffixBounds([]byte{0, 0, 0, 0}, nil)
				case "First":
					cPost.First()
				case "Last":
					cPost.Last()
				case "SeekGE":
					cPost.SeekGE([]byte("a"))
				case "SeekLT":
					cPost.SeekLT([]byte("z"))
				}
				if cPost.Valid() || !errors.Is(cPost.Err(), ErrPoisoned) {
					t.Fatalf("post-Load-poison cursor %s: Valid=%v Err=%v, want ErrPoisoned", op, cPost.Valid(), cPost.Err())
				}
			}
		})
	}
}

func TestSetSuffixBoundsSkipsDisjointSubtrees(t *testing.T) {
	const w = 13
	stem := strings.Repeat("p", 600)
	mk := func(lk int, sfxHi byte) []byte {
		b := make([]byte, 0, len(stem)+16+w)
		// Varying byte 0 every 32 keys (~8 leaves per bucket) keeps most
		// leaf-split separators >600B while preventing BranchSegregated from
		// hoisting a page-wide prefix across buckets, forcing height >= 3.
		b = fmt.Appendf(b, "%02x/%s/%08d/", lk/32, stem, lk)
		s := make([]byte, w)
		s[0] = sfxHi
		return append(b, s...)
	}
	for _, lc := range allTreeLayouts() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 4, SuffixWidth: w, Checksums: true, BufferFence: true, SpillDepth: 1}
			mp := newMemPager()
			wt := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
			val := bytes.Repeat([]byte("P"), 700)
			const nKeys = 800
			idx := 0
			if err := wt.Load(func() ([]byte, []byte, bool, error) {
				if idx >= nKeys {
					return nil, nil, false, nil
				}
				i := idx
				idx++
				sfx := byte(0x01)
				if i >= 395 && i < 400 {
					sfx = 0xF0
				}
				return mk(i, sfx), val, true, nil
			}); err != nil {
				t.Fatal(err)
			}
			// Also add a live Put (buffered in root on buffered layouts).
			if err := wt.Put(mk(400, 0xF0), val); err != nil {
				t.Fatal(err)
			}
			mp.commitAll()
			cr := &countingReader{PageReader: mp}
			rd := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), cr)

			// Measure full unfiltered scan page reads first.
			cFull := rd.Cursor()
			fullCount := 0
			for ok := cFull.First(); ok; ok = cFull.Next() {
				fullCount++
			}
			fullRuns := cr.runs
			if fullCount != nKeys+1 || fullRuns < 150 {
				t.Fatalf("fixture: fullCount=%d fullRuns=%d", fullCount, fullRuns)
			}

			// Filtered scan over [0xF0.., 0xFF..] skips disjoint interior
			// branch subtrees without touching their child leaves!
			cr.runs = 0
			lo, hi := make([]byte, w), bytes.Repeat([]byte{0xff}, w)
			lo[0] = 0xF0
			c := rd.Cursor()
			c.SetSuffixBounds(lo, hi)
			hotCount := 0
			for ok := c.First(); ok; ok = c.Next() {
				hotCount++
			}
			if hotCount != 6 || c.Err() != nil {
				t.Fatalf("filtered forward count=%d err=%v, want 6 nil", hotCount, c.Err())
			}
			if cr.runs > fullRuns/4 {
				t.Fatalf("filtered forward scan read %d pages vs unfiltered %d: failed to skip cold subtrees", cr.runs, fullRuns)
			}

			// Reverse filtered scan (Last + Prev) must also skip cold subtrees!
			cr.runs = 0
			revCount := 0
			for ok := c.Last(); ok; ok = c.Prev() {
				revCount++
			}
			if revCount != 6 || c.Err() != nil {
				t.Fatalf("filtered reverse count=%d err=%v, want 6 nil", revCount, c.Err())
			}
			if cr.runs > fullRuns/3 {
				t.Fatalf("filtered reverse scan read %d pages vs unfiltered %d: failed to skip cold subtrees", cr.runs, fullRuns)
			}

			// Inverted bounds sharing the 8-byte prefix of the 795 cold keys
			// (loInv[:8] == hiInv[:8] == {0x01, 0..0}, loInv[12] > hiInv[12])
			// must short-circuit at the root page (cr.runs == 1) without
			// descending into [qMin8, qMax8]-matching subtrees.
			loInv, hiInv := make([]byte, w), make([]byte, w)
			loInv[0], hiInv[0] = 0x01, 0x01
			loInv[12], hiInv[12] = 9, 1
			c.SetSuffixBounds(loInv, hiInv)
			cr.runs = 0
			if c.First() || c.Err() != nil || cr.runs != 1 {
				t.Fatalf("inverted w>8 First() runs=%d err=%v, want 1 nil", cr.runs, c.Err())
			}
			cr.runs = 0
			if c.Last() || c.Err() != nil || cr.runs != 1 {
				t.Fatalf("inverted w>8 Last() runs=%d err=%v, want 1 nil", cr.runs, c.Err())
			}

			// Short-key-only tree: every page carries the empty suffix interval
			// (0xFF..FF, 0x00..00), so even SetSuffixBounds(nil, 0xFF..FF) must
			// reject the root page in O(1) without descending into child pages.
			mpShort := newMemPager()
			wtShort := NewWriter(cfg, lc.leaf, lc.branch, 0, mpShort, nil)
			shortIdx := 0
			if err := wtShort.Load(func() ([]byte, []byte, bool, error) {
				if shortIdx >= 400 {
					return nil, nil, false, nil
				}
				k := fmt.Appendf(nil, "%06d", shortIdx) // 6 bytes < SuffixWidth(13)
				shortIdx++
				return k, val, true, nil
			}); err != nil {
				t.Fatal(err)
			}
			mpShort.commitAll()
			crShort := &countingReader{PageReader: mpShort}
			rdShort := NewReader(cfg, lc.leaf, lc.branch, wtShort.Root(), crShort)
			cShort := rdShort.Cursor()
			cShort.SetSuffixBounds(nil, bytes.Repeat([]byte{0xff}, w))
			if cShort.First() || cShort.Err() != nil {
				t.Fatalf("short-key tree First()=true or err=%v", cShort.Err())
			}
			if crShort.runs != 1 {
				t.Fatalf("short-key tree SetSuffixBounds(nil, 0xFF..FF) read %d pages, want 1 (root only)", crShort.runs)
			}
			crShort.runs = 0
			if cShort.Last() || cShort.Err() != nil || crShort.runs != 1 {
				t.Fatalf("short-key tree Last() runs=%d err=%v, want 1 nil", crShort.runs, cShort.Err())
			}
		})
	}
}

func TestSuffixFilterTailActiveBoundaries(t *testing.T) {
	const w = 13 // 8B head + 5B tail
	for _, lc := range allTreeLayouts() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 8, SuffixWidth: w, Checksums: true, BufferFence: true, SpillDepth: 1}
			mp := newMemPager()
			wt := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)

			mk := func(id int, head8 uint64, tail5 [5]byte) []byte {
				var sfx [w]byte
				binary.BigEndian.PutUint64(sfx[:8], head8)
				copy(sfx[8:], tail5[:])
				return append(fmt.Appendf(nil, "k/%04d/", id), sfx[:]...)
			}
			const hLo = uint64(0x20000000_00000010)
			const hHi = uint64(0x40000000_00000020)
			entries := [][]byte{
				mk(0, hLo, [5]byte{0x00, 0x00, 0x00, 0x00, 0x00}), // ties hLo, zero tail
				mk(1, hLo, [5]byte{0x00, 0x00, 0x00, 0x00, 0x04}), // ties hLo, < loTail (0x05)
				mk(2, hLo, [5]byte{0x00, 0x00, 0x00, 0x00, 0x05}), // exact min match
				mk(3, hLo, [5]byte{0x00, 0x00, 0x00, 0x00, 0x06}), // ties hLo, > loTail
				mk(4, 0x30000000_00000000, [5]byte{0xaa, 0xbb, 0xcc, 0xdd, 0xee}),
				mk(5, hHi, [5]byte{0xff, 0xff, 0xff, 0xff, 0xf9}), // ties hHi, < hiTail (0xfa)
				mk(6, hHi, [5]byte{0xff, 0xff, 0xff, 0xff, 0xfa}), // exact max match
				mk(7, hHi, [5]byte{0xff, 0xff, 0xff, 0xff, 0xfb}), // ties hHi, > hiTail
				mk(8, hHi, [5]byte{0xff, 0xff, 0xff, 0xff, 0xff}), // ties hHi, 0xff tail
			}
			for i, k := range entries {
				if err := wt.Put(k, fmt.Appendf(nil, "v%d", i)); err != nil {
					t.Fatal(err)
				}
			}
			mp.commitAll()
			rd := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), mp)
			cur := rd.Cursor()

			collect := func(lo, hi []byte) []int {
				cur.SetSuffixBounds(lo, hi)
				if cur.Err() != nil {
					t.Fatalf("SetSuffixBounds: %v", cur.Err())
				}
				var got []int
				for ok := cur.First(); ok; ok = cur.Next() {
					idx := slices.IndexFunc(entries, func(e []byte) bool { return bytes.Equal(e, cur.Key()) })
					got = append(got, idx)
				}
				if cur.Err() != nil {
					t.Fatalf("scan err: %v", cur.Err())
				}
				return got
			}

			// 1. Zero-padded lo[8:] and 0xFF-padded hi[8:] -> tailActive == false -> all 9 entries match!
			var loPassive, hiPassive [w]byte
			binary.BigEndian.PutUint64(loPassive[:8], hLo)
			binary.BigEndian.PutUint64(hiPassive[:8], hHi)
			for i := 8; i < w; i++ {
				hiPassive[i] = 0xff
			}
			if got := collect(loPassive[:], hiPassive[:]); !slices.Equal(got, []int{0, 1, 2, 3, 4, 5, 6, 7, 8}) {
				t.Fatalf("passive tail bounds got %v, want [0..8]", got)
			}

			// 2. Non-zero lo[12]=0x05 and non-0xFF hi[12]=0xfa -> tailActive == true -> [2, 3, 4, 5, 6]!
			loActive, hiActive := loPassive, hiPassive
			loActive[w-1] = 0x05
			hiActive[w-1] = 0xfa
			if got := collect(loActive[:], hiActive[:]); !slices.Equal(got, []int{2, 3, 4, 5, 6}) {
				t.Fatalf("active tail bounds got %v, want [2 3 4 5 6]", got)
			}

			// 3. Only lo tail active (hi == nil) -> [2..8].
			if got := collect(loActive[:], nil); !slices.Equal(got, []int{2, 3, 4, 5, 6, 7, 8}) {
				t.Fatalf("min-only active tail bounds got %v, want [2..8]", got)
			}

			// 4. Only hi tail active (lo == nil) -> [0..6].
			if got := collect(nil, hiActive[:]); !slices.Equal(got, []int{0, 1, 2, 3, 4, 5, 6}) {
				t.Fatalf("max-only active tail bounds got %v, want [0..6]", got)
			}
		})
	}
}

//gofresh:pure
func BenchmarkEstimateSpan(b *testing.B) {
	for _, lc := range allTreeLayouts() {
		b.Run(lc.name, func(b *testing.B) {
			_, rd, keys := benchTree(b, lc, 100_000, nil)
			lo := keys[len(keys)/4]
			hi := keys[3*len(keys)/4]
			var sink float64
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				n, err := rd.EstimateSpan(lo, hi)
				if err != nil {
					b.Fatal(err)
				}
				sink += n
			}
			runtime.KeepAlive(sink)
		})
	}
}

//gofresh:pure
func BenchmarkSuffixScan(b *testing.B) {
	const w = 13
	for _, lc := range allTreeLayouts() {
		b.Run(lc.name, func(b *testing.B) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, SuffixWidth: w, BufferFence: true, SpillDepth: 1}
			mp := newBenchMemPager()
			wt := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
			val := bytes.Repeat([]byte("V"), 64)
			for i := 0; i < 40_000; i++ {
				sfx := make([]byte, w)
				if i >= 19_900 && i < 20_000 {
					sfx[0] = 0xF0
				} else {
					sfx[0] = 0x01
				}
				k := append([]byte(fmt.Sprintf("doc/%08d/", i)), sfx...)
				if err := wt.Put(k, val); err != nil {
					b.Fatal(err)
				}
			}
			mp.commitAll()
			rd := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), mp)
			lo, hi := make([]byte, w), bytes.Repeat([]byte{0xff}, w)
			lo[0] = 0xF0
			b.Run("filtered", func(b *testing.B) {
				c := rd.Cursor()
				c.SetSuffixBounds(lo, hi)
				if c.Err() != nil {
					b.Fatal(c.Err())
				}
				var sink int
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					n := 0
					for ok := c.First(); ok; ok = c.Next() {
						n++
						sink += len(c.Key())
					}
					if n != 100 || c.Err() != nil {
						b.Fatalf("n=%d err=%v", n, c.Err())
					}
				}
				runtime.KeepAlive(sink)
			})
			b.Run("filtered-reverse", func(b *testing.B) {
				c := rd.Cursor()
				c.SetSuffixBounds(lo, hi)
				if c.Err() != nil {
					b.Fatal(c.Err())
				}
				var sink int
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					n := 0
					for ok := c.Last(); ok; ok = c.Prev() {
						n++
						sink += len(c.Key())
					}
					if n != 100 || c.Err() != nil {
						b.Fatalf("n=%d err=%v", n, c.Err())
					}
				}
				runtime.KeepAlive(sink)
			})
			b.Run("full-scan", func(b *testing.B) {
				c := rd.Cursor()
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					n := 0
					for ok := c.First(); ok; ok = c.Next() {
						k := c.Key()
						if len(k) >= w && bytes.Compare(k[len(k)-w:], lo) >= 0 {
							n++
						}
					}
					if n != 100 || c.Err() != nil {
						b.Fatalf("n=%d err=%v", n, c.Err())
					}
				}
			})
		})
	}
}

// BenchmarkSuffixBoundsSelectivity measures SetSuffixBounds scan selectivity
// (0pct-root-skip, 0.25pct-selective, 100pct-dense, reverse-0.25pct,
// reverse-100pct) across ivl-plain, seg-segb, ivl-buf, and seg-buf.
//
//gofresh:pure
func BenchmarkSuffixBoundsSelectivity(b *testing.B) {
	const (
		w      = 12
		totalN = 40_000
	)
	layouts := []layoutCase{
		{"ivl-plain", node.LeafInterleaved{}, node.BranchPlain{}},
		{"seg-segb", node.LeafSegregated{}, node.BranchSegregated{}},
		{"ivl-buf", node.LeafInterleaved{}, node.BranchBuffered{}},
		{"seg-buf", node.LeafSegregated{}, node.BranchBuffered{}},
	}
	val := bytes.Repeat([]byte("S"), 48)
	mkKey := func(i int) []byte {
		sfx := make([]byte, w)
		switch {
		case i >= 19_900 && i < 20_000:
			sfx[0] = 0x50
		case i < 19_900:
			sfx[0] = 0x10
		default:
			sfx[0] = 0x20
		}
		binary.BigEndian.PutUint32(sfx[w-4:], uint32(i))
		return append([]byte(fmt.Sprintf("rec/%08d/", i)), sfx...)
	}

	loSkip, hiSkip := make([]byte, w), bytes.Repeat([]byte{0xff}, w)
	loSkip[0] = 0xF0

	loSel, hiSel := make([]byte, w), bytes.Repeat([]byte{0xff}, w)
	loSel[0], hiSel[0] = 0x50, 0x50

	loAll, hiAll := make([]byte, w), bytes.Repeat([]byte{0xff}, w)
	loAll[0], hiAll[0] = 0x10, 0x50

	for _, lc := range layouts {
		b.Run(lc.name, func(b *testing.B) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, SuffixWidth: w, BufferFence: true, SpillDepth: 1}
			mp := newBenchMemPager()
			wt := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
			// Bulk-load 95% of entries and Put the remaining 5% so BranchBuffered
			// arms hold real buffered/spilled messages alongside leaf entries.
			loadIdx := 0
			if err := wt.Load(func() ([]byte, []byte, bool, error) {
				for loadIdx < totalN && loadIdx%20 == 0 {
					loadIdx++
				}
				if loadIdx >= totalN {
					return nil, nil, false, nil
				}
				k := mkKey(loadIdx)
				loadIdx++
				return k, val, true, nil
			}); err != nil {
				b.Fatal(err)
			}
			mp.commitAll()
			wt = NewWriter(cfg, lc.leaf, lc.branch, wt.Root(), mp, nil)
			for i := 0; i < totalN; i += 20 {
				if err := wt.Put(mkKey(i), val); err != nil {
					b.Fatal(err)
				}
			}
			mp.commitAll()
			rd := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), mp)

			b.Run("0pct-root-skip", func(b *testing.B) {
				c := rd.Cursor()
				c.SetSuffixBounds(loSkip, hiSkip)
				if c.Err() != nil {
					b.Fatal(c.Err())
				}
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					if c.First() || c.Err() != nil {
						b.Fatalf("First()=true or err=%v", c.Err())
					}
				}
			})

			b.Run("0.25pct-selective", func(b *testing.B) {
				c := rd.Cursor()
				c.SetSuffixBounds(loSel, hiSel)
				if c.Err() != nil {
					b.Fatal(c.Err())
				}
				var sink int
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					n := 0
					for ok := c.First(); ok; ok = c.Next() {
						n++
						sink += len(c.Key())
					}
					if n != 100 || c.Err() != nil {
						b.Fatalf("n=%d err=%v", n, c.Err())
					}
				}
				runtime.KeepAlive(sink)
			})

			b.Run("100pct-dense", func(b *testing.B) {
				c := rd.Cursor()
				c.SetSuffixBounds(loAll, hiAll)
				if c.Err() != nil {
					b.Fatal(c.Err())
				}
				var sink int
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					n := 0
					for ok := c.First(); ok; ok = c.Next() {
						n++
						sink += len(c.Key())
					}
					if n != totalN || c.Err() != nil {
						b.Fatalf("n=%d err=%v", n, c.Err())
					}
				}
				runtime.KeepAlive(sink)
			})

			b.Run("reverse-0.25pct", func(b *testing.B) {
				c := rd.Cursor()
				c.SetSuffixBounds(loSel, hiSel)
				if c.Err() != nil {
					b.Fatal(c.Err())
				}
				var sink int
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					n := 0
					for ok := c.Last(); ok; ok = c.Prev() {
						n++
						sink += len(c.Key())
					}
					if n != 100 || c.Err() != nil {
						b.Fatalf("n=%d err=%v", n, c.Err())
					}
				}
				runtime.KeepAlive(sink)
			})

			b.Run("reverse-100pct", func(b *testing.B) {
				c := rd.Cursor()
				c.SetSuffixBounds(loAll, hiAll)
				if c.Err() != nil {
					b.Fatal(c.Err())
				}
				var sink int
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					n := 0
					for ok := c.Last(); ok; ok = c.Prev() {
						n++
						sink += len(c.Key())
					}
					if n != totalN || c.Err() != nil {
						b.Fatalf("n=%d err=%v", n, c.Err())
					}
				}
				runtime.KeepAlive(sink)
			})
		})
	}
}

func TestCallerAliasAndMergeCursorSpecializations(t *testing.T) {
	// 1. Write-Tx caller-slice aliasing across plain appendFast, plain upsertLeaf
	// on already-writable leaves, lone-leaf buffered root, ArmSidecar, SpillMessage,
	// drainFullest, and full drain.
	t.Run("caller-slice-aliasing", func(t *testing.T) {
		type policy struct {
			name  string
			leaf  Leaf
			br    Branch
			spill int
			full  bool
		}
		policies := []policy{
			{"ivl-plain", node.LeafInterleaved{}, node.BranchPlain{}, 0, false},
			{"seg-seg", node.LeafSegregated{}, node.BranchSegregated{}, 0, false},
			{"ivl-buf-nospill", node.LeafInterleaved{}, node.BranchBuffered{}, 0, false},
			{"seg-buf-fullest", node.LeafSegregated{}, node.BranchBuffered{}, 0, true},
			{"seg-buf-spill", node.LeafSegregated{}, node.BranchBuffered{}, 2, false},
		}
		for _, p := range policies {
			t.Run(p.name, func(t *testing.T) {
				cfg := node.Config{
					PageSize:     4096,
					GroupTarget:  8,
					SpillDepth:   p.spill,
					DrainFullest: p.full,
					BufferFence:  true,
					Checksums:    true,
				}
				mp := newMemPager()
				tr := NewWriter(cfg, p.leaf, p.br, 0, mp, nil)
				oracle := make(map[string]string, 320)

				// Sequential ascending inserts where each new key/val borrows the previous Get slice
				// on an already-writable leaf (hits appendFast + lone-leaf buffered root).
				k0 := []byte("alias/0000/payload-seed-0000")
				if err := tr.Put(k0, k0); err != nil {
					t.Fatal(err)
				}
				oracle[string(k0)] = string(k0)
				for i := 1; i <= 180; i++ {
					prevKey := fmt.Sprintf("alias/%04d/payload-seed-%04d", i-1, i-1)
					borrowed, ok, err := tr.Get([]byte(prevKey))
					if err != nil || !ok {
						t.Fatalf("step %d Get(%s): ok=%v err=%v", i, prevKey, ok, err)
					}
					nextKey := []byte(fmt.Sprintf("alias/%04d/payload-seed-%04d", i, i))
					// Overwrite prevKey using its own borrowed value slice, then insert nextKey
					// using prevKey's borrowed slice as value!
					if err := tr.Put(borrowed, borrowed); err != nil {
						t.Fatalf("step %d self-overwrite Put: %v", i, err)
					}
					oracle[string(borrowed)] = string(borrowed)
					// Re-fetch after self-overwrite and pass into nextKey.
					borrowed2, ok, err := tr.Get([]byte(prevKey))
					if err != nil || !ok {
						t.Fatalf("step %d Get2(%s): ok=%v err=%v", i, prevKey, ok, err)
					}
					if err := tr.Put(nextKey, borrowed2); err != nil {
						t.Fatalf("step %d next Put: %v", i, err)
					}
					oracle[string(nextKey)] = string(borrowed2)
					// Update nextKey to equal nextKey so iteration i+1 borrows nextKey's string.
					if err := tr.Put(nextKey, nextKey); err != nil {
						t.Fatalf("step %d next self Put: %v", i, err)
					}
					oracle[string(nextKey)] = string(nextKey)
				}

				// Scattered mid-leaf upserts & deletes borrowing live slices directly from
				// writable leaves, root buffers, and sidecars through spills and forced drains.
				for i := 0; i < 140; i++ {
					idx := (i*73 + 19) % 181
					target := fmt.Sprintf("alias/%04d/payload-seed-%04d", idx, idx)
					borrowed, ok, err := tr.Get([]byte(target))
					if err != nil || !ok {
						t.Fatalf("scattered %d Get(%s): ok=%v err=%v", i, target, ok, err)
					}
					if i%7 == 0 {
						keyCopy := string(borrowed)
						if delOK, err := tr.Delete(borrowed); err != nil || !delOK {
							t.Fatalf("scattered %d Delete(borrowed): ok=%v err=%v", i, delOK, err)
						}
						if err := tr.Put([]byte(keyCopy), []byte(keyCopy)); err != nil {
							t.Fatalf("scattered %d re-Put: %v", i, err)
						}
						oracle[keyCopy] = keyCopy
					} else {
						if err := tr.Put(borrowed, borrowed); err != nil {
							t.Fatalf("scattered %d Put(borrowed, borrowed): %v", i, err)
						}
					}
				}

				for k, want := range oracle {
					got, ok, err := tr.Get([]byte(k))
					if err != nil || !ok || string(got) != want {
						t.Fatalf("final Get(%q) = (%q, %v, %v), want %q", k, got, ok, err, want)
					}
				}
			})
		}
	})

	// 2. mergeCursor SetSuffixBounds bounded forward skip + corruption verdicts, root !matchPage
	// short-circuit, SeekGE/SeekLT(c.Key()) self-probe safety, and NextLogical VersionRunEnd skip.
	t.Run("merge-cursor-suffix-and-nextlogical", func(t *testing.T) {
		const w = 8
		mkKey := func(logical string, ver uint64) []byte {
			b := make([]byte, len(logical)+w)
			copy(b, logical)
			binary.BigEndian.PutUint64(b[len(logical):], ver)
			return b
		}
		mkSfx := func(ver uint64) []byte {
			var b [w]byte
			binary.BigEndian.PutUint64(b[:], ver)
			return b[:]
		}

		cfg := node.Config{
			PageSize:    4096,
			GroupTarget: 8,
			SuffixWidth: w,
			SpillDepth:  2,
			BufferFence: true,
			Checksums:   false,
		}
		mp := newMemPager()
		wt := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, 0, mp, nil)
		// Load 60 versions of "acct/0001/" (spanning 7+ restart groups!) plus 300 other keys
		// with suffixes in [10..90] so height >= 2 and every page's SuffixBounds <= 90.
		type pair struct {
			k []byte
			v []byte
		}
		var loaded []pair
		for v := uint64(10); v < 70; v++ {
			loaded = append(loaded, pair{mkKey("acct/0001/", v), fmt.Appendf(nil, "v1-%d", v)})
		}
		for i := 2; i <= 320; i++ {
			ver := uint64(10 + (i % 75))
			loaded = append(loaded, pair{mkKey(fmt.Sprintf("acct/%04d/", i), ver), fmt.Appendf(nil, "vi-%d", i)})
		}
		slices.SortFunc(loaded, func(a, b pair) int { return bytes.Compare(a.k, b.k) })
		lIdx := 0
		if err := wt.Load(func() ([]byte, []byte, bool, error) {
			if lIdx >= len(loaded) {
				return nil, nil, false, nil
			}
			p := loaded[lIdx]
			lIdx++
			return p.k, p.v, true, nil
		}); err != nil {
			t.Fatal(err)
		}
		mp.commitAll()
		// Reopen writer and enqueue buffered messages at root (suffixes in [15..85], keeping max <= 90).
		wt = NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, wt.Root(), mp, nil)
		if err := wt.Put(mkKey("acct/0009/", 85), []byte("buf-v85")); err != nil {
			t.Fatal(err)
		}
		if err := wt.Put(mkKey("acct/0200/", 20), []byte("buf-200-excluded")); err != nil {
			t.Fatal(err)
		}
		if err := wt.Put(mkKey("acct/0250/", 55), []byte("buf-250-included")); err != nil {
			t.Fatal(err)
		}
		mp.commitAll()

		// 2a. Root !matchPage O(1) short-circuit on active buffered root:
		// suffixes [200..250] are disjoint from root's [10..90] SuffixBounds.
		cr := &countingReader{PageReader: mp}
		rd := NewReader(cfg, node.LeafSegregated{}, node.BranchBuffered{}, wt.Root(), cr)
		c := rd.Cursor()
		c.SetSuffixBounds(mkSfx(200), mkSfx(250))
		for _, op := range []string{"First", "Last", "SeekGE", "SeekLT"} {
			cr.runs = 0
			var ok bool
			switch op {
			case "First":
				ok = c.First()
			case "Last":
				ok = c.Last()
			case "SeekGE":
				ok = c.SeekGE(mkKey("acct/0050/", 200))
			case "SeekLT":
				ok = c.SeekLT(mkKey("acct/0250/", 250))
			}
			if ok || c.Err() != nil || cr.runs != 1 {
				t.Fatalf("disjoint buffered root %s: ok=%v err=%v runs=%d, want (false, nil, 1)", op, ok, c.Err(), cr.runs)
			}
		}

		// 2b. Self-probe c.SeekGE(c.Key()) and c.SeekLT(c.Key()) when c.Key() borrows m.earena,
		// plus differential NextLogical equivalence (forward AND after Last/SeekLT with SetSuffixBounds).
		c.SetSuffixBounds(mkSfx(40), mkSfx(90))
		var stepKeys [][]byte
		for ok := c.First(); ok; ok = c.Next() {
			stepKeys = append(stepKeys, bytes.Clone(c.Key()))
		}
		if c.Err() != nil || len(stepKeys) < 40 {
			t.Fatalf("filtered Next count=%d err=%v", len(stepKeys), c.Err())
		}
		var wantLogical [][]byte
		for _, k := range stepKeys {
			if len(wantLogical) == 0 || !node.SameLogicalKey(wantLogical[len(wantLogical)-1], k, w) {
				wantLogical = append(wantLogical, k)
			}
		}
		var gotLogical [][]byte
		for ok := c.First(); ok; ok = c.NextLogical() {
			gotLogical = append(gotLogical, bytes.Clone(c.Key()))
		}
		if c.Err() != nil || !slices.EqualFunc(gotLogical, wantLogical, bytes.Equal) {
			t.Fatalf("NextLogical mismatch: got=%d want=%d err=%v", len(gotLogical), len(wantLogical), c.Err())
		}

		// Self-probe SeekGE(c.Key()) and SeekLT(c.Key()) across leaf-emitted keys!
		if !c.First() {
			t.Fatal("First")
		}
		firstKey := bytes.Clone(c.Key())
		if !c.SeekGE(c.Key()) || !bytes.Equal(c.Key(), firstKey) {
			t.Fatalf("self SeekGE(c.Key()) = %x, want %x (err=%v)", c.Key(), firstKey, c.Err())
		}
		if !c.NextLogical() {
			t.Fatal("NextLogical")
		}
		secondLogical := bytes.Clone(c.Key())
		if !c.SeekGE(c.Key()) || !bytes.Equal(c.Key(), secondLogical) {
			t.Fatalf("self SeekGE #2 = %x, want %x (err=%v)", c.Key(), secondLogical, c.Err())
		}
		if !c.SeekLT(c.Key()) || bytes.Compare(c.Key(), secondLogical) >= 0 {
			t.Fatalf("self SeekLT(c.Key()) = %x not < %x (err=%v)", c.Key(), secondLogical, c.Err())
		}
		// Step forward across group boundary (20+ entries) so c.Key() sits at entry 0 of a later
		// restart group, then call c.SeekLT(c.Key()) which decodes the preceding group into m.earena!
		if !c.First() {
			t.Fatal("First for cross-group self SeekLT")
		}
		for step := 0; step < 17; step++ {
			if !c.Next() {
				t.Fatalf("step %d Next: %v", step, c.Err())
			}
		}
		crossGrpKey := bytes.Clone(c.Key())
		if !c.SeekLT(c.Key()) || c.Err() != nil || bytes.Compare(c.Key(), crossGrpKey) >= 0 {
			t.Fatalf("cross-group self SeekLT(c.Key()) = %x vs %x (err=%v)", c.Key(), crossGrpKey, c.Err())
		}
		// NextLogical right after SeekLT under active SetSuffixBounds!
		afterLT := bytes.Clone(c.Key())
		if !c.NextLogical() || c.Err() != nil || node.SameLogicalKey(afterLT, c.Key(), w) || bytes.Compare(c.Key(), afterLT) <= 0 {
			t.Fatalf("NextLogical after SeekLT: prev=%x got=%x err=%v", afterLT, c.Key(), c.Err())
		}

		// 2c. Negative control: unsorted suffix-excluded buffered messages in a linked 0x07 sidecar
		// MUST fail closed with errCorruptSeekOrder during forward skipping (paired with positive control
		// before swapping the sidecar's two u16 slot offsets).
		savedRoot := bytes.Clone(mp.arenaAt(wt.Root()))
		bb := node.BranchBuffered{}
		rootBuf := mp.arenaAt(wt.Root())
		_, _, _ = bb.ResetBuffer(&cfg, rootBuf)
		sidBad, sideBad := mp.AllocRun(1)
		node.InitSidecar(&cfg, sideBad)
		if ok, err := bb.AppendMessage(&cfg, rootBuf, node.Msg{Op: opPut, Key: mkKey("acct/0002/", 12), Val: []byte("a")}); err != nil || !ok {
			t.Fatalf("append msg0: ok=%v err=%v", ok, err)
		}
		if ok, err := bb.AppendMessage(&cfg, rootBuf, node.Msg{Op: opPut, Key: mkKey("acct/0300/", 13), Val: []byte("b")}); err != nil || !ok {
			t.Fatalf("append msg1: ok=%v err=%v", ok, err)
		}
		var sc node.Scratch
		if ok, err := bb.ArmSidecar(&cfg, rootBuf, sideBad, sidBad, &sc, node.Msg{Op: opPut, Key: mkKey("acct/0400/", 55), Val: []byte("ok")}); err != nil || !ok {
			t.Fatalf("ArmSidecar: ok=%v err=%v", ok, err)
		}
		mp.commitAll()

		// Positive control before swapping sidecar offsets: filtered scan succeeds with nil Err().
		cGoodSide := NewReader(cfg, node.LeafSegregated{}, node.BranchBuffered{}, wt.Root(), mp).Cursor()
		cGoodSide.SetSuffixBounds(mkSfx(40), mkSfx(90))
		for ok := cGoodSide.First(); ok; ok = cGoodSide.Next() {
		}
		if cGoodSide.Err() != nil {
			t.Fatalf("control before offset swap Err() = %v, want nil", cGoodSide.Err())
		}

		// Swap the two u16 offsets in sideBad's trailer [PageSize-8 : PageSize-4] (Checksums: false).
		hiOff := cfg.PageSize
		s0 := binary.LittleEndian.Uint16(sideBad[hiOff-6 : hiOff-4])
		s1 := binary.LittleEndian.Uint16(sideBad[hiOff-8 : hiOff-6])
		binary.LittleEndian.PutUint16(sideBad[hiOff-6:hiOff-4], s1)
		binary.LittleEndian.PutUint16(sideBad[hiOff-8:hiOff-6], s0)

		cBadRun := NewReader(cfg, node.LeafSegregated{}, node.BranchBuffered{}, wt.Root(), mp).Cursor()
		cBadRun.SetSuffixBounds(mkSfx(40), mkSfx(90))
		for ok := cBadRun.First(); ok; ok = cBadRun.Next() {
		}
		if !errors.Is(cBadRun.Err(), ErrCorrupt) || !strings.Contains(cBadRun.Err().Error(), "seek landed out of probe order") {
			t.Fatalf("unsorted suffix-excluded sidecar run Err() = %v, want ErrCorrupt seek landed out of probe order", cBadRun.Err())
		}

		// 2d. Negative control: non-root child branch carrying a suffix-excluded buffered message
		// beyond its ancestor separator frontier MUST still fail closed with ErrCorrupt!
		copy(mp.arenaAt(wt.Root()), savedRoot)
		// Build a 2-level buffered tree where child 0 (covering < sep0) holds a suffix-excluded
		// buffered message >= sep0, while root holds SubtreeBuffered=true.
		mpChild := newMemPager()
		ll := node.LeafSegregated{}
		leftID, leftB := mpChild.AllocRun(1)
		ll.Build(&cfg, leftB, []node.Entry{{Key: mkKey("acct/0001/", 50), Val: []byte("L")}})
		rightID, rightB := mpChild.AllocRun(1)
		ll.Build(&cfg, rightB, []node.Entry{{Key: mkKey("acct/0900/", 50), Val: []byte("R")}})
		childBrID, childBrB := mpChild.AllocRun(1)
		bb.Build(&cfg, childBrB, nil, leftID)
		// Include one matching in-range message (ver=50) so childBrB's SuffixBounds [12, 50]
		// matches [40..90] and descendFrom enters childBrB, plus one suffix-excluded message
		// (ver=12 < 40) with key "acct/0999/" >= root sep "acct/0500/"!
		if ok, err := bb.AppendMessage(&cfg, childBrB, node.Msg{Op: opPut, Key: mkKey("acct/0002/", 50), Val: []byte("child-ok")}); err != nil || !ok {
			t.Fatalf("append matching child msg: ok=%v err=%v", ok, err)
		}
		if ok, err := bb.AppendMessage(&cfg, childBrB, node.Msg{Op: opPut, Key: mkKey("acct/0999/", 12), Val: []byte("oob")}); err != nil || !ok {
			t.Fatalf("inject oob child msg: ok=%v err=%v", ok, err)
		}
		rootBrID, rootBrB := mpChild.AllocRun(1)
		bb.Build(&cfg, rootBrB, []node.Sep{{Key: []byte("acct/0500/"), Ptr: rightID}}, childBrID)
		node.SetSubtreeBuffered(rootBrB, true)
		// Widen root SuffixBounds to cover ver=50 so root matches [40..90].
		if ok, err := bb.AppendMessage(&cfg, rootBrB, node.Msg{Op: opPut, Key: mkKey("acct/0000/", 50), Val: []byte("root-ok")}); err != nil || !ok {
			t.Fatalf("append root msg: ok=%v err=%v", ok, err)
		}
		mpChild.commitAll()

		cOOB := NewReader(cfg, ll, bb, rootBrID, mpChild).Cursor()
		cOOB.SetSuffixBounds(mkSfx(40), mkSfx(90))
		for ok := cOOB.First(); ok; ok = cOOB.Next() {
		}
		if !errors.Is(cOOB.Err(), ErrCorrupt) {
			t.Fatalf("out-of-range suffix-excluded child message Err() = %v, want ErrCorrupt", cOOB.Err())
		}
	})

	// 3. NextLogical skipping the last restart group (all == true) followed by
	// Prev() or same-leaf SeekGE / SeekLT into that skipped last group.
	t.Run("nextlogical-last-group-skip-then-prev-or-reseek", func(t *testing.T) {
		const w = 8
		mkKey := func(logical string, ver uint64) []byte {
			b := make([]byte, len(logical)+w)
			copy(b, logical)
			binary.BigEndian.PutUint64(b[len(logical):], ver)
			return b
		}
		cfg := node.Config{PageSize: 4096, GroupTarget: 4, SuffixWidth: w, SpillDepth: 1}
		mp := newMemPager()
		ll := node.LeafSegregated{}
		bb := node.BranchBuffered{}

		// Build leaf0 with 12 versions of "acct/0001/" (3 restart groups of 4 entries: ver 10..21)
		// and leaf1 starting at "acct/0900/" so root separator is "acct/0900/".
		var leaf0Ents []node.Entry
		for v := uint64(10); v < 22; v++ {
			leaf0Ents = append(leaf0Ents, node.Entry{Key: mkKey("acct/0001/", v), Val: fmt.Appendf(nil, "v-%d", v)})
		}
		leaf0ID, leaf0B := mp.AllocRun(1)
		if ll.Build(&cfg, leaf0B, leaf0Ents) != len(leaf0Ents) || node.Groups(leaf0B) < 2 {
			t.Fatalf("fixture leaf0 groups=%d", node.Groups(leaf0B))
		}
		leaf1ID, leaf1B := mp.AllocRun(1)
		ll.Build(&cfg, leaf1B, []node.Entry{{Key: mkKey("acct/0900/", 10), Val: []byte("r")}})
		rootID, rootB := mp.AllocRun(1)
		bb.Build(&cfg, rootB, []node.Sep{{Key: []byte("acct/0900/"), Ptr: leaf1ID}}, leaf0ID)
		// Buffer "acct/0500/" (inside leaf0's range < "acct/0900/"!) so NextLogical() skips
		// leaf0's trailing groups via all == true and emits "acct/0500/" without crossing leaf0!
		if ok, err := bb.AppendMessage(&cfg, rootB, node.Msg{Op: opPut, Key: mkKey("acct/0500/", 10), Val: []byte("buf500")}); err != nil || !ok {
			t.Fatalf("append buf500: ok=%v err=%v", ok, err)
		}
		mp.commitAll()

		rd := NewReader(cfg, ll, bb, rootID, mp)
		c := rd.Cursor()
		if !c.First() || !bytes.Equal(c.Key(), mkKey("acct/0001/", 10)) {
			t.Fatalf("First = %x err=%v", c.Key(), c.Err())
		}
		if !c.NextLogical() || !bytes.Equal(c.Key(), mkKey("acct/0500/", 10)) {
			t.Fatalf("NextLogical = %x err=%v", c.Key(), c.Err())
		}
		// Prev() must return the LAST entry of leaf0's skipped final group (ver=21), never ver=13!
		if !c.Prev() || c.Err() != nil || !bytes.Equal(c.Key(), mkKey("acct/0001/", 21)) {
			t.Fatalf("Prev after NextLogical group-skip = %x (err=%v), want ver=21 (%x)", c.Key(), c.Err(), mkKey("acct/0001/", 21))
		}

		// Same-leaf SeekGE and SeekLT into leaf0's skipped final group right after NextLogical!
		if !c.First() || !c.NextLogical() {
			t.Fatal("re-position via NextLogical")
		}
		if !c.SeekGE(mkKey("acct/0001/", 19)) || c.Err() != nil || !bytes.Equal(c.Key(), mkKey("acct/0001/", 19)) {
			t.Fatalf("same-leaf SeekGE into skipped last group = %x (err=%v), want ver=19", c.Key(), c.Err())
		}
		if !c.First() || !c.NextLogical() {
			t.Fatal("re-position via NextLogical #2")
		}
		if !c.SeekLT(mkKey("acct/0001/", 21)) || c.Err() != nil || !bytes.Equal(c.Key(), mkKey("acct/0001/", 20)) {
			t.Fatalf("same-leaf SeekLT into skipped last group = %x (err=%v), want ver=20", c.Key(), c.Err())
		}
	})

	// 4. Plain Cursor (c.mc == nil on both unbuffered and quiescent buffered trees):
	// self-probe c.SeekLT(c.Key()) crossing from entry 0 of Leaf 1 to Leaf 0 and
	// prefix-slice c.SeekGE(c.Key()[:n]) crossing to an earlier group on the same leaf.
	t.Run("plain-cursor-self-probe-aliasing", func(t *testing.T) {
		for _, lc := range allTreeLayouts() {
			t.Run(lc.name, func(t *testing.T) {
				cfg := node.Config{PageSize: 4096, GroupTarget: 4, Checksums: true}
				mp := newMemPager()
				wt := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
				const n = 260
				idx := 0
				if err := wt.Load(func() ([]byte, []byte, bool, error) {
					if idx >= n {
						return nil, nil, false, nil
					}
					k := fmt.Appendf(nil, "k/%06d/payload", idx)
					idx++
					return k, bytes.Repeat([]byte{'v'}, 48), true, nil
				}); err != nil {
					t.Fatal(err)
				}
				mp.commitAll()
				rd := NewReader(cfg, lc.leaf, lc.branch, wt.Root(), mp)
				c := rd.Cursor()

				// Walk every key forward and run c.SeekLT(c.Key()) at EVERY leaf/group boundary!
				var allKeys [][]byte
				for ok := c.First(); ok; ok = c.Next() {
					allKeys = append(allKeys, bytes.Clone(c.Key()))
				}
				if len(allKeys) != n {
					t.Fatalf("count=%d, want %d", len(allKeys), n)
				}
				for i := 1; i < n; i++ {
					if !c.SeekGE(allKeys[i]) || !bytes.Equal(c.Key(), allKeys[i]) {
						t.Fatalf("i=%d SeekGE err=%v", i, c.Err())
					}
					// Pass c.Key() (borrowing c.kbuf!) directly into SeekLT, crossing leaf & group boundaries.
					if !c.SeekLT(c.Key()) || c.Err() != nil || !bytes.Equal(c.Key(), allKeys[i-1]) {
						t.Fatalf("i=%d plain SeekLT(c.Key()) = %q (err=%v), want %q", i, c.Key(), c.Err(), allKeys[i-1])
					}
				}
				// Prefix sub-slice c.Key()[:2] ("k/") from the last key on a multi-group leaf
				// must land on allKeys[0] without clobbering probe during decodeGrpN(0, 1).
				if !c.Last() {
					t.Fatal("Last")
				}
				if !c.SeekGE(c.Key()[:2]) || c.Err() != nil || !bytes.Equal(c.Key(), allKeys[0]) {
					t.Fatalf("plain SeekGE(c.Key()[:2]) = %q (err=%v), want %q", c.Key(), c.Err(), allKeys[0])
				}

				// Non-movement filter calls (SetBounds, SetBounds(nil, nil), SetPrefix) set
				// c.valid = false while k := c.Key() remains valid until the next positioning
				// call (REQ-core-zero-copy): SeekLT(k) and SeekGE(k[:2]) must not clobber k.
				for i := 1; i < n; i += 7 {
					if !c.SeekGE(allKeys[i]) {
						t.Fatalf("i=%d SeekGE before SetBounds: %v", i, c.Err())
					}
					k := c.Key()
					c.SetBounds([]byte("k/000000"), []byte("k/999999"))
					if !c.SeekLT(k) || c.Err() != nil || !bytes.Equal(c.Key(), allKeys[i-1]) {
						t.Fatalf("i=%d plain SeekLT(k) after SetBounds = %q (err=%v), want %q", i, c.Key(), c.Err(), allKeys[i-1])
					}
					k2 := c.Key()
					c.SetBounds(nil, nil)
					if i >= 2 {
						if !c.SeekLT(k2) || c.Err() != nil || !bytes.Equal(c.Key(), allKeys[i-2]) {
							t.Fatalf("i=%d plain SeekLT(k2) after clear SetBounds = %q (err=%v), want %q", i, c.Key(), c.Err(), allKeys[i-2])
						}
					}
				}
				if !c.Last() {
					t.Fatal("Last before SetPrefix")
				}
				kp := c.Key()[:2]
				c.SetPrefix([]byte("k/"))
				if !c.SeekGE(kp) || c.Err() != nil || !bytes.Equal(c.Key(), allKeys[0]) {
					t.Fatalf("plain SeekGE(kp) after SetPrefix = %q (err=%v), want %q", c.Key(), c.Err(), allKeys[0])
				}
			})
		}

		// Also cover SetSuffixBounds + active buffered mergeCursor (both leaf-sourced
		// m.earena and buffered-message-sourced m.key) across non-movement filter calls!
		t.Run("suffix-and-buffered-post-filter-self-probe", func(t *testing.T) {
			const sfxW = 8
			mkSfxKey := func(p string, v uint64) []byte {
				b := make([]byte, len(p)+sfxW)
				copy(b, p)
				binary.BigEndian.PutUint64(b[len(p):], v)
				return b
			}
			encSfx := func(v uint64) []byte {
				var b [sfxW]byte
				binary.BigEndian.PutUint64(b[:], v)
				return b[:]
			}
			for _, buffered := range []bool{false, true} {
				cfg := node.Config{PageSize: 4096, GroupTarget: 4, SuffixWidth: sfxW, Checksums: true, BufferFence: buffered, SpillDepth: 1}
				var br Branch = node.BranchSegregated{}
				if buffered {
					br = node.BranchBuffered{}
				}
				mp := newMemPager()
				wt := NewWriter(cfg, node.LeafSegregated{}, br, 0, mp, nil)
				const n = 120
				keys := make([][]byte, 0, n+1)
				for i := 0; i < n; i++ {
					v := uint64(10)
					if i >= n/2 {
						v = 20
					}
					keys = append(keys, mkSfxKey(fmt.Sprintf("k/%05d/long_key_tail_", i), v))
				}
				targetKey := keys[7] // entry 3 of group 1 on leaf 0
				carrierKey := append([]byte("zz/"), targetKey...)
				if !buffered {
					keys = append(keys, carrierKey)
				}
				idx := 0
				if err := wt.Load(func() ([]byte, []byte, bool, error) {
					if idx >= len(keys) {
						return nil, nil, false, nil
					}
					k := keys[idx]
					idx++
					return k, bytes.Repeat([]byte{'v'}, 48), true, nil
				}); err != nil {
					t.Fatal(err)
				}
				// On buffered arm, enqueue carrierKey and bufProbeKey at the root so
				// m.curKey aliases m.key as well as m.earena!
				bufProbeKey := mkSfxKey("k/00090/buffered_msg_", 20)
				if buffered {
					if err := wt.Put(bufProbeKey, []byte("from-buf")); err != nil {
						t.Fatal(err)
					}
					if err := wt.Put(carrierKey, []byte("carrier-buf")); err != nil {
						t.Fatal(err)
					}
				}
				mp.commitAll()

				rd := NewReader(cfg, node.LeafSegregated{}, br, wt.Root(), mp)
				c := rd.Cursor()
				// 1. Walk across group & leaf boundaries: SeekGE(keys[i]) -> SetBounds -> SeekLT(c.Key()).
				for i := 1; i < 40; i++ {
					if !c.SeekGE(keys[i]) || !bytes.Equal(c.Key(), keys[i]) {
						t.Fatalf("buffered=%v i=%d SeekGE: err=%v", buffered, i, c.Err())
					}
					kLeaf := c.Key()
					c.SetBounds([]byte("k/"), []byte("zz/"))
					if !c.SeekLT(kLeaf) || c.Err() != nil || !bytes.Equal(c.Key(), keys[i-1]) {
						t.Fatalf("buffered=%v i=%d SeekLT(kLeaf) after SetBounds = %x (err=%v), want %x", buffered, i, c.Key(), c.Err(), keys[i-1])
					}
					c.SetBounds(nil, nil)
				}
				// 1b. Sub-slice c.Key()[3:] == targetKey (entry 3 of group 1 on leaf 0) after
				// SetBounds(nil, nil) must land on targetKey without decodeGrpN/decodeLeafGroup/m.key clobber!
				if !c.SeekGE(carrierKey) || !bytes.Equal(c.Key(), carrierKey) {
					t.Fatalf("buffered=%v SeekGE(carrierKey): err=%v", buffered, c.Err())
				}
				subProbe := c.Key()[3:]
				c.SetBounds([]byte("k/"), []byte("zz/"))
				if !c.SeekGE(subProbe) || c.Err() != nil || !bytes.Equal(c.Key(), targetKey) {
					t.Fatalf("buffered=%v SeekGE(c.Key()[3:]) after SetBounds = %x (err=%v), want %x", buffered, c.Key(), c.Err(), targetKey)
				}
				// Also test leaf-backed sub-slice on buffered arm (m.earena clobber on SeekGE):
				if buffered {
					// Embed targetKey inside a leaf entry too via fresh tree load.
					mpL := newMemPager()
					wtL := NewWriter(cfg, node.LeafSegregated{}, br, 0, mpL, nil)
					leafKeys := append(slices.Clone(keys[:n]), carrierKey)
					li := 0
					if err := wtL.Load(func() ([]byte, []byte, bool, error) {
						if li >= len(leafKeys) {
							return nil, nil, false, nil
						}
						k := leafKeys[li]
						li++
						return k, bytes.Repeat([]byte{'v'}, 48), true, nil
					}); err != nil {
						t.Fatal(err)
					}
					if err := wtL.Put(bufProbeKey, []byte("from-buf")); err != nil {
						t.Fatal(err)
					}
					mpL.commitAll()
					cL := NewReader(cfg, node.LeafSegregated{}, br, wtL.Root(), mpL).Cursor()
					if !cL.SeekGE(carrierKey) || !bytes.Equal(cL.Key(), carrierKey) {
						t.Fatalf("cL SeekGE(carrierKey): err=%v", cL.Err())
					}
					subLeaf := cL.Key()[3:]
					cL.SetBounds([]byte("k/"), []byte("zz/"))
					if !cL.SeekGE(subLeaf) || cL.Err() != nil || !bytes.Equal(cL.Key(), targetKey) {
						t.Fatalf("buffered leaf-earena SeekGE(c.Key()[3:]) after SetBounds = %x (err=%v), want %x", cL.Key(), cL.Err(), targetKey)
					}
				}
				c.SetBounds(nil, nil)
				midKey := keys[n/2]
				// 2. Key in first half (suffix 10) -> SetSuffixBounds(20, 20) -> SeekGE(k) skipping leaf 0..mid-1!
				if !c.First() {
					t.Fatalf("buffered=%v First: %v", buffered, c.Err())
				}
				kFirst := c.Key()
				c.SetSuffixBounds(encSfx(20), encSfx(20))
				if !c.SeekGE(kFirst) || c.Err() != nil || !bytes.Equal(c.Key(), midKey) {
					t.Fatalf("buffered=%v SeekGE(kFirst) after SetSuffixBounds = %x (err=%v), want %x", buffered, c.Key(), c.Err(), midKey)
				}
				// 3. Buffered-message-backed key (m.key) -> SetSuffixBounds(nil, nil) -> SeekGE(kMsg) & SeekLT(kMsg)!
				if buffered {
					if !c.SeekGE(bufProbeKey) || !bytes.Equal(c.Key(), bufProbeKey) {
						t.Fatalf("SeekGE(bufProbeKey): err=%v", c.Err())
					}
					kMsg := c.Key()
					c.SetSuffixBounds(nil, nil)
					c.SetBounds([]byte("k/"), []byte("z/"))
					if !c.SeekLT(kMsg) || c.Err() != nil || bytes.Compare(c.Key(), bufProbeKey) >= 0 {
						t.Fatalf("SeekLT(kMsg) after filter reset = %x (err=%v)", c.Key(), c.Err())
					}
					if !c.SeekGE(bufProbeKey) {
						t.Fatal("re-SeekGE(bufProbeKey)")
					}
					kMsg2 := c.Key()[:2]
					c.SetPrefix([]byte("k/"))
					if !c.SeekGE(kMsg2) || c.Err() != nil || !bytes.Equal(c.Key(), mkSfxKey("k/00000/long_key_tail_", 10)) {
						t.Fatalf("SeekGE(kMsg[:2]) after SetPrefix = %x (err=%v)", c.Key(), c.Err())
					}
				}
			}
		})
	})

	// 5. Reverse SetSuffixBounds corruption verdicts on height>=2 BranchBuffered
	// trees: out-of-range child-branch buffered messages (< ancestorLowFrontier),
	// dual-corrupt separator + out-of-range buffered messages reaching emission,
	// and inverted message pairs >= bound during maximum(bound).
	t.Run("reverse-suffix-corrupt-msg-and-seek-order", func(t *testing.T) {
		const w = 8
		mkKey := func(logical string, ver uint64) []byte {
			b := make([]byte, len(logical)+w)
			copy(b, logical)
			binary.BigEndian.PutUint64(b[len(logical):], ver)
			return b
		}
		encodeSfx := func(ver uint64) []byte {
			var b [w]byte
			binary.BigEndian.PutUint64(b[:], ver)
			return b[:]
		}
		cfg := node.Config{PageSize: 4096, GroupTarget: 4, SuffixWidth: w, SpillDepth: 1}
		ll := node.LeafSegregated{}
		bb := node.BranchBuffered{}

		buildTwoLevel := func(childMsgKey []byte, childSep string) (*memPager, node.UnitID) {
			mp := newMemPager()
			l0ID, l0B := mp.AllocRun(1)
			ll.Build(&cfg, l0B, []node.Entry{{Key: mkKey("a/0001/", 50), Val: []byte("a50")}})
			l1ID, l1B := mp.AllocRun(1)
			ll.Build(&cfg, l1B, []node.Entry{{Key: mkKey("m/0001/", 50), Val: []byte("m50")}})
			l2ID, l2B := mp.AllocRun(1)
			ll.Build(&cfg, l2B, []node.Entry{{Key: mkKey("z/0001/", 50), Val: []byte("z50")}})

			child1ID, child1B := mp.AllocRun(1)
			bb.Build(&cfg, child1B, []node.Sep{{Key: []byte(childSep), Ptr: l2ID}}, l1ID)
			if len(childMsgKey) > 0 {
				if ok, err := bb.AppendMessage(&cfg, child1B, node.Msg{Op: opPut, Key: childMsgKey, Val: []byte("msg")}); err != nil || !ok {
					t.Fatalf("append child1 msg: ok=%v err=%v", ok, err)
				}
			}
			// Widen child1's suffix bounds to [0, 100] so SetSuffixBounds([40, 60]) visits child1.
			node.WidenSuffixBoundsPair(&cfg, child1B, [8]byte{0}, [8]byte{0, 0, 0, 0, 0, 0, 0, 100})

			rootID, rootB := mp.AllocRun(1)
			bb.Build(&cfg, rootB, []node.Sep{{Key: []byte("m/"), Ptr: child1ID}}, l0ID)
			node.SetSubtreeBuffered(rootB, true)
			node.WidenSuffixBoundsPair(&cfg, rootB, [8]byte{0}, [8]byte{0, 0, 0, 0, 0, 0, 0, 100})
			mp.commitAll()
			return mp, rootID
		}

		// Positive control: child1 (covering ["m/", +inf)) holds a valid in-range
		// message "p/0001/" with excluded suffix ver=10 (outside [40, 60]).
		{
			mpPos, rootPos := buildTwoLevel(mkKey("p/0001/", 10), "z/")
			rd := NewReader(cfg, ll, bb, rootPos, mpPos)
			c := rd.Cursor()
			c.SetSuffixBounds(encodeSfx(40), encodeSfx(60))
			var got []string
			for ok := c.Last(); ok; ok = c.Prev() {
				got = append(got, string(c.Key()[:len(c.Key())-w]))
			}
			if c.Err() != nil {
				t.Fatalf("positive reverse suffix scan err = %v, want nil", c.Err())
			}
			if len(got) != 3 || got[0] != "z/0001/" || got[1] != "m/0001/" || got[2] != "a/0001/" {
				t.Fatalf("positive reverse suffix scan got = %v", got)
			}
		}

		// Negative control A: child1 (covering ["m/", +inf)) holds a corrupt out-of-range
		// message "b/0001/" (< "m/") with excluded suffix ver=10. Both reverse scan and
		// forward scan (entry-edge crossing into child1) must fail closed with ErrCorrupt.
		{
			mpNeg, rootNeg := buildTwoLevel(mkKey("b/0001/", 10), "z/")
			rd := NewReader(cfg, ll, bb, rootNeg, mpNeg)
			c := rd.Cursor()
			c.SetSuffixBounds(encodeSfx(40), encodeSfx(60))
			for ok := c.Last(); ok; ok = c.Prev() {
			}
			if !errors.Is(c.Err(), ErrCorrupt) {
				t.Fatalf("reverse suffix scan over out-of-range child message err = %v, want ErrCorrupt", c.Err())
			}

			cf := rd.Cursor()
			cf.SetSuffixBounds(encodeSfx(40), encodeSfx(60))
			for ok := cf.First(); ok; ok = cf.Next() {
			}
			if !errors.Is(cf.Err(), ErrCorrupt) {
				t.Fatalf("forward suffix scan entering child1 with <ancLow message err = %v, want ErrCorrupt", cf.Err())
			}
		}

		// Negative control A2: forward scan without SetSuffixBounds entering child1
		// (covering ["m/", +inf)) holding corrupt message "b/0001/" (< l0's "d/0001/")
		// must fail closed with ErrCorrupt before emitting out-of-order "b/0001/".
		{
			mp := newMemPager()
			l0ID, l0B := mp.AllocRun(1)
			ll.Build(&cfg, l0B, []node.Entry{{Key: mkKey("d/0001/", 50), Val: []byte("d50")}})
			l1ID, l1B := mp.AllocRun(1)
			ll.Build(&cfg, l1B, []node.Entry{{Key: mkKey("m/0001/", 50), Val: []byte("m50")}})
			child1ID, child1B := mp.AllocRun(1)
			bb.Build(&cfg, child1B, nil, l1ID)
			if ok, err := bb.AppendMessage(&cfg, child1B, node.Msg{Op: opPut, Key: mkKey("b/0001/", 50), Val: []byte("bad")}); err != nil || !ok {
				t.Fatalf("append child1 msg: ok=%v err=%v", ok, err)
			}
			rootID, rootB := mp.AllocRun(1)
			bb.Build(&cfg, rootB, []node.Sep{{Key: []byte("m/"), Ptr: child1ID}}, l0ID)
			node.SetSubtreeBuffered(rootB, true)
			mp.commitAll()

			rd := NewReader(cfg, ll, bb, rootID, mp)
			c := rd.Cursor()
			var prev []byte
			for ok := c.First(); ok; ok = c.Next() {
				if prev != nil && bytes.Compare(c.Key(), prev) <= 0 {
					t.Fatalf("forward scan emitted out-of-order key %x after %x", c.Key(), prev)
				}
				prev = bytes.Clone(c.Key())
			}
			if !errors.Is(c.Err(), ErrCorrupt) {
				t.Fatalf("forward scan entering child1 with <ancLow message err = %v, want ErrCorrupt", c.Err())
			}
		}

		// Negative control A3: reverse scan crossing into child0 (covering (-inf, "m/"))
		// holding corrupt message >= "m/" — covering >= prevKey ("z/9999/"), excluded
		// suffix in ["m/", prevKey) ("r/0001/" ver=10), and phantom in-window key
		// ("r/0001/" ver=50 without SetSuffixBounds) — paired with positive in-range
		// child0 message ("d/0001/" < "m/").
		{
			buildChild0 := func(msgKey []byte) (*memPager, node.UnitID) {
				mp := newMemPager()
				l0ID, l0B := mp.AllocRun(1)
				ll.Build(&cfg, l0B, []node.Entry{{Key: mkKey("a/0001/", 50), Val: []byte("a50")}})
				l2ID, l2B := mp.AllocRun(1)
				ll.Build(&cfg, l2B, []node.Entry{{Key: mkKey("z/0001/", 50), Val: []byte("z50")}})
				child0ID, child0B := mp.AllocRun(1)
				bb.Build(&cfg, child0B, nil, l0ID)
				if ok, err := bb.AppendMessage(&cfg, child0B, node.Msg{Op: opPut, Key: msgKey, Val: []byte("m0")}); err != nil || !ok {
					t.Fatalf("append child0 msg: ok=%v err=%v", ok, err)
				}
				node.WidenSuffixBoundsPair(&cfg, child0B, [8]byte{0}, [8]byte{0, 0, 0, 0, 0, 0, 0, 100})
				rootID, rootB := mp.AllocRun(1)
				bb.Build(&cfg, rootB, []node.Sep{{Key: []byte("m/"), Ptr: l2ID}}, child0ID)
				node.SetSubtreeBuffered(rootB, true)
				node.WidenSuffixBoundsPair(&cfg, rootB, [8]byte{0}, [8]byte{0, 0, 0, 0, 0, 0, 0, 100})
				mp.commitAll()
				return mp, rootID
			}

			// Positive control: child0 message "d/0001/" < "m/" scans cleanly in reverse.
			mpOk, rootOk := buildChild0(mkKey("d/0001/", 50))
			rdOk := NewReader(cfg, ll, bb, rootOk, mpOk)
			cOk := rdOk.Cursor()
			var okCount int
			for ok := cOk.Last(); ok; ok = cOk.Prev() {
				okCount++
			}
			if cOk.Err() != nil || okCount != 3 {
				t.Fatalf("positive child0 reverse scan count=%d err=%v, want 3 nil", okCount, cOk.Err())
			}

			// 1) >= prevKey ("z/9999/" >= "z/0001/" >= "m/")
			mpAbove, rootAbove := buildChild0(mkKey("z/9999/", 50))
			cAbove := NewReader(cfg, ll, bb, rootAbove, mpAbove).Cursor()
			for ok := cAbove.Last(); ok; ok = cAbove.Prev() {
			}
			if !errors.Is(cAbove.Err(), ErrCorrupt) {
				t.Fatalf("reverse scan child0 msg >= prevKey err = %v, want ErrCorrupt", cAbove.Err())
			}

			// 2) excluded suffix in ["m/", prevKey) under SetSuffixBounds
			mpExcl, rootExcl := buildChild0(mkKey("r/0001/", 10))
			cExcl := NewReader(cfg, ll, bb, rootExcl, mpExcl).Cursor()
			cExcl.SetSuffixBounds(encodeSfx(40), encodeSfx(60))
			for ok := cExcl.Last(); ok; ok = cExcl.Prev() {
			}
			if !errors.Is(cExcl.Err(), ErrCorrupt) {
				t.Fatalf("reverse suffix scan child0 excluded msg >= ancF err = %v, want ErrCorrupt", cExcl.Err())
			}

			// 3) phantom matching key in ["m/", prevKey) without SetSuffixBounds must never be emitted
			mpPh, rootPh := buildChild0(mkKey("r/0001/", 50))
			cPh := NewReader(cfg, ll, bb, rootPh, mpPh).Cursor()
			for ok := cPh.Last(); ok; ok = cPh.Prev() {
				if bytes.Equal(cPh.Key(), mkKey("r/0001/", 50)) {
					t.Fatalf("reverse scan emitted phantom child0 key >= ancF: %x", cPh.Key())
				}
			}
			if !errors.Is(cPh.Err(), ErrCorrupt) {
				t.Fatalf("reverse scan child0 phantom msg >= ancF err = %v, want ErrCorrupt", cPh.Err())
			}

			// 4) SetBounds-bounded forward scans over child0 holding out-of-range msg >= "m/":
			// both SetBounds(nil, "m/") + First/Next and SetBounds("d/", "m/") + First/SeekGE
			// must fail closed with ErrCorrupt rather than returning clean exhaustion at "m/".
			for _, bnd := range [][2][]byte{{nil, []byte("m/")}, {[]byte("d/"), []byte("m/")}} {
				cb := NewReader(cfg, ll, bb, rootPh, mpPh).Cursor()
				cb.SetBounds(bnd[0], bnd[1])
				for ok := cb.First(); ok; ok = cb.Next() {
				}
				if !errors.Is(cb.Err(), ErrCorrupt) {
					t.Fatalf("bounded forward (%q..%q) over child0 >=ancF msg err = %v, want ErrCorrupt", bnd[0], bnd[1], cb.Err())
				}
			}
			cbSeek := NewReader(cfg, ll, bb, rootPh, mpPh).Cursor()
			cbSeek.SetBounds([]byte("d/"), []byte("m/"))
			cbSeek.SeekGE([]byte("d/"))
			if !errors.Is(cbSeek.Err(), ErrCorrupt) {
				t.Fatalf("bounded SeekGE over child0 >=ancF msg err = %v, want ErrCorrupt", cbSeek.Err())
			}
		}

		// Negative control A4: SetBounds-bounded reverse scans over child1 (covering ["m/", +inf))
		// holding out-of-range msg "b/0001/" < "m/": SetBounds("m/", nil) + Last/Prev and
		// SetBounds("m/", "z/9999/") + Last / SeekLT must fail closed with ErrCorrupt.
		{
			mpRevBnd, rootRevBnd := buildTwoLevel(mkKey("b/0001/", 50), "z/")
			for _, hi := range [][]byte{nil, []byte("z/9999/")} {
				cb := NewReader(cfg, ll, bb, rootRevBnd, mpRevBnd).Cursor()
				cb.SetBounds([]byte("m/"), hi)
				for ok := cb.Last(); ok; ok = cb.Prev() {
				}
				if !errors.Is(cb.Err(), ErrCorrupt) {
					t.Fatalf("bounded reverse (\"m/\"..%q) over child1 <ancLow msg err = %v, want ErrCorrupt", hi, cb.Err())
				}
			}
			cbLT := NewReader(cfg, ll, bb, rootRevBnd, mpRevBnd).Cursor()
			cbLT.SetBounds([]byte("m/"), []byte("z/9999/"))
			cbLT.SeekLT([]byte("p/"))
			if !errors.Is(cbLT.Err(), ErrCorrupt) {
				t.Fatalf("bounded SeekLT over child1 <ancLow msg err = %v, want ErrCorrupt", cbLT.Err())
			}
		}

		// Negative control B2 & C2: single-page corrupt child separator (empty child buffer)
		// must fail closed via ensureBounds interval containment without SetSuffixBounds —
		// preventing premature root Put/Delete consumption (out-of-order emission, tombstone
		// resurrection, or reverse live-key loss) — plus 3-level mid+bot nesting.
		{
			// Forward: root has sep "m/" (ptr0=mid, ptr1=l2 ["r/0001/", "z/0001/"]) and valid
			// root Delete("r/0001/"); mid (empty buffer) has corrupt sep "z/" >= "m/" between
			// l0 ["a/0001/"] and l1 ["d/0001/"].
			mpFwdSep := newMemPager()
			fl0ID, fl0B := mpFwdSep.AllocRun(1)
			ll.Build(&cfg, fl0B, []node.Entry{{Key: mkKey("a/0001/", 50), Val: []byte("a50")}})
			fl1ID, fl1B := mpFwdSep.AllocRun(1)
			ll.Build(&cfg, fl1B, []node.Entry{{Key: mkKey("d/0001/", 50), Val: []byte("d50")}})
			fl2ID, fl2B := mpFwdSep.AllocRun(1)
			ll.Build(&cfg, fl2B, []node.Entry{
				{Key: mkKey("r/0001/", 50), Val: []byte("stale-r")},
				{Key: mkKey("z/0001/", 50), Val: []byte("z50")},
			})
			midID, midB := mpFwdSep.AllocRun(1)
			bb.Build(&cfg, midB, []node.Sep{{Key: []byte("z/"), Ptr: fl1ID}}, fl0ID)
			frootID, frootB := mpFwdSep.AllocRun(1)
			bb.Build(&cfg, frootB, []node.Sep{{Key: []byte("m/"), Ptr: fl2ID}}, midID)
			if ok, err := bb.AppendMessage(&cfg, frootB, node.Msg{Op: opDel, Key: mkKey("r/0001/", 50)}); err != nil || !ok {
				t.Fatalf("append root del: ok=%v err=%v", ok, err)
			}
			mpFwdSep.commitAll()

			cf := NewReader(cfg, ll, bb, frootID, mpFwdSep).Cursor()
			if cf.First() {
				t.Fatalf("First() over mid with sep >= parent sep emitted %q instead of failing immediately", cf.Key())
			}
			if !errors.Is(cf.Err(), ErrCorrupt) {
				t.Fatalf("corrupt child sep >= parent sep forward err = %v, want ErrCorrupt", cf.Err())
			}

			// Reverse: root has sep "m/" (ptr0=l0 ["a/0001/", "d/0001/", "g/0001/"], ptr1=mid1)
			// and valid root Delete("d/0001/"); mid1 (empty buffer) has corrupt sep "a/" < "m/"
			// between empty l1 and l2 ["z/0001/"].
			mpRevSep := newMemPager()
			rl0ID, rl0B := mpRevSep.AllocRun(1)
			ll.Build(&cfg, rl0B, []node.Entry{
				{Key: mkKey("a/0001/", 50), Val: []byte("a50")},
				{Key: mkKey("d/0001/", 50), Val: []byte("d50")},
				{Key: mkKey("g/0001/", 50), Val: []byte("g50")},
			})
			rl1ID, rl1B := mpRevSep.AllocRun(1)
			ll.Build(&cfg, rl1B, nil)
			rl2ID, rl2B := mpRevSep.AllocRun(1)
			ll.Build(&cfg, rl2B, []node.Entry{{Key: mkKey("z/0001/", 50), Val: []byte("z50")}})
			mid1ID, mid1B := mpRevSep.AllocRun(1)
			bb.Build(&cfg, mid1B, []node.Sep{{Key: []byte("a/"), Ptr: rl2ID}}, rl1ID)
			rrootID, rrootB := mpRevSep.AllocRun(1)
			bb.Build(&cfg, rrootB, []node.Sep{{Key: []byte("m/"), Ptr: mid1ID}}, rl0ID)
			if ok, err := bb.AppendMessage(&cfg, rrootB, node.Msg{Op: opDel, Key: mkKey("d/0001/", 50)}); err != nil || !ok {
				t.Fatalf("append root del d: ok=%v err=%v", ok, err)
			}
			mpRevSep.commitAll()

			cr := NewReader(cfg, ll, bb, rrootID, mpRevSep).Cursor()
			if cr.Last() {
				t.Fatalf("Last() over mid1 with sep < parent sep emitted %q instead of failing immediately", cr.Key())
			}
			if !errors.Is(cr.Err(), ErrCorrupt) {
				t.Fatalf("corrupt child sep < parent sep reverse err = %v, want ErrCorrupt", cr.Err())
			}

			// Duplicate child branch ID across root's two slots (Ptr0 = dchildID, Ptr1 = dchildID
			// where dchild has nsep=0 over an empty leaf and buffers "z/0001/", while root buffers
			// "b/0001/"): SeekGE("z/") at ci=1 is valid ("z/0001/" >= "m/"), then re-seeking
			// SeekGE("b/") on the SAME cursor changes root ci 1->0 with identical child ID dchildID;
			// position must truncate deeper levels, re-run verifyLevelRuns under (-inf, "m/"), and fail!
			mpDup := newMemPager()
			dlID, dlB := mpDup.AllocRun(1)
			ll.Build(&cfg, dlB, nil)
			dchildID, dchildB := mpDup.AllocRun(1)
			bb.Build(&cfg, dchildB, nil, dlID)
			if ok, err := bb.AppendMessage(&cfg, dchildB, node.Msg{Op: opPut, Key: mkKey("z/0001/", 50), Val: []byte("z50")}); err != nil || !ok {
				t.Fatalf("append dup child msg: ok=%v err=%v", ok, err)
			}
			drootID, drootB := mpDup.AllocRun(1)
			bb.Build(&cfg, drootB, []node.Sep{{Key: []byte("m/"), Ptr: dchildID}}, dchildID)
			if ok, err := bb.AppendMessage(&cfg, drootB, node.Msg{Op: opPut, Key: mkKey("b/0001/", 50), Val: []byte("b50")}); err != nil || !ok {
				t.Fatalf("append dup root msg: ok=%v err=%v", ok, err)
			}
			mpDup.commitAll()
			cDup := NewReader(cfg, ll, bb, drootID, mpDup).Cursor()
			if !cDup.SeekGE([]byte("z/")) || cDup.Err() != nil {
				t.Fatalf("initial SeekGE(\"z/\") on ci=1 failed: err=%v", cDup.Err())
			}
			if cDup.SeekGE([]byte("b/")) || !errors.Is(cDup.Err(), ErrCorrupt) {
				t.Fatalf("re-SeekGE(\"b/\") across duplicate child branch ID = (valid=%v, key=%q, err=%v), want ErrCorrupt", cDup.Valid(), cDup.Key(), cDup.Err())
			}

			// 3-level nesting without SetSuffixBounds: root sep "m/" -> mid sep "z/" (>= "m/") -> bot msg "r/0001/".
			mp3 := newMemPager()
			tl0ID, tl0B := mp3.AllocRun(1)
			ll.Build(&cfg, tl0B, []node.Entry{{Key: mkKey("a/0001/", 50), Val: []byte("a50")}})
			tl1ID, tl1B := mp3.AllocRun(1)
			ll.Build(&cfg, tl1B, []node.Entry{{Key: mkKey("d/0001/", 50), Val: []byte("d50")}})
			tl2ID, tl2B := mp3.AllocRun(1)
			ll.Build(&cfg, tl2B, []node.Entry{{Key: mkKey("z/0001/", 50), Val: []byte("z50")}})
			bot0ID, bot0B := mp3.AllocRun(1)
			bb.Build(&cfg, bot0B, nil, tl0ID)
			if ok, err := bb.AppendMessage(&cfg, bot0B, node.Msg{Op: opPut, Key: mkKey("r/0001/", 50), Val: []byte("r")}); err != nil || !ok {
				t.Fatalf("append bot0 msg: ok=%v err=%v", ok, err)
			}
			bot1ID, bot1B := mp3.AllocRun(1)
			bb.Build(&cfg, bot1B, nil, tl1ID)
			mid3ID, mid3B := mp3.AllocRun(1)
			bb.Build(&cfg, mid3B, []node.Sep{{Key: []byte("z/"), Ptr: bot1ID}}, bot0ID)
			node.SetSubtreeBuffered(mid3B, true)
			bot2ID, bot2B := mp3.AllocRun(1)
			bb.Build(&cfg, bot2B, nil, tl2ID)
			root3ID, root3B := mp3.AllocRun(1)
			bb.Build(&cfg, root3B, []node.Sep{{Key: []byte("m/"), Ptr: bot2ID}}, mid3ID)
			node.SetSubtreeBuffered(root3B, true)
			mp3.commitAll()

			c3 := NewReader(cfg, ll, bb, root3ID, mp3).Cursor()
			for ok := c3.First(); ok; ok = c3.Next() {
			}
			if !errors.Is(c3.Err(), ErrCorrupt) {
				t.Fatalf("3-level unfiltered corrupt mid sep + bot msg err = %v, want ErrCorrupt", c3.Err())
			}
		}

		// Negative control B (dual separator + message corruption): child1's own
		// separator is corruptly "a/" (< "b/0001/" < root sep "m/"), so lowFrontier()
		// at l2 is "a/" <= "b/0001/" and the out-of-range excluded message reaches
		// winner in stepPrevInLeaf; must fail closed immediately with ErrCorrupt
		// without ever emitting an excluded suffix outside [40, 60].
		{
			mpDualRev, rootDualRev := buildTwoLevel(mkKey("b/0001/", 10), "a/")
			rd := NewReader(cfg, ll, bb, rootDualRev, mpDualRev)
			c := rd.Cursor()
			c.SetSuffixBounds(encodeSfx(40), encodeSfx(60))
			for ok := c.Last(); ok; ok = c.Prev() {
				k := c.Key()
				ver := binary.BigEndian.Uint64(k[len(k)-w:])
				if ver < 40 || ver > 60 {
					t.Fatalf("dual-corrupt reverse suffix scan emitted excluded suffix ver=%d key=%x", ver, k)
				}
			}
			if !errors.Is(c.Err(), ErrCorrupt) {
				t.Fatalf("dual-corrupt reverse suffix scan err = %v, want ErrCorrupt", c.Err())
			}
		}

		// Negative control C (forward dual separator + message corruption): child0
		// covering (-inf, "m/") holds out-of-range excluded message "r/0001/" (>= "m/")
		// while child0's own separator is corruptly "z/" (> "r/0001/").
		{
			mp := newMemPager()
			l0ID, l0B := mp.AllocRun(1)
			ll.Build(&cfg, l0B, []node.Entry{{Key: mkKey("a/0001/", 50), Val: []byte("a50")}})
			l1ID, l1B := mp.AllocRun(1)
			ll.Build(&cfg, l1B, []node.Entry{{Key: mkKey("d/0001/", 50), Val: []byte("d50")}})
			l2ID, l2B := mp.AllocRun(1)
			ll.Build(&cfg, l2B, []node.Entry{{Key: mkKey("z/0001/", 50), Val: []byte("z50")}})

			child0ID, child0B := mp.AllocRun(1)
			bb.Build(&cfg, child0B, []node.Sep{{Key: []byte("z/"), Ptr: l1ID}}, l0ID)
			if ok, err := bb.AppendMessage(&cfg, child0B, node.Msg{Op: opPut, Key: mkKey("r/0001/", 10), Val: []byte("msg")}); err != nil || !ok {
				t.Fatalf("append child0 msg: ok=%v err=%v", ok, err)
			}
			node.WidenSuffixBoundsPair(&cfg, child0B, [8]byte{0}, [8]byte{0, 0, 0, 0, 0, 0, 0, 100})

			rootID, rootB := mp.AllocRun(1)
			bb.Build(&cfg, rootB, []node.Sep{{Key: []byte("m/"), Ptr: l2ID}}, child0ID)
			node.SetSubtreeBuffered(rootB, true)
			node.WidenSuffixBoundsPair(&cfg, rootB, [8]byte{0}, [8]byte{0, 0, 0, 0, 0, 0, 0, 100})
			mp.commitAll()

			rd := NewReader(cfg, ll, bb, rootID, mp)
			c := rd.Cursor()
			c.SetSuffixBounds(encodeSfx(40), encodeSfx(60))
			for ok := c.First(); ok; ok = c.Next() {
			}
			if !errors.Is(c.Err(), ErrCorrupt) {
				t.Fatalf("dual-corrupt forward suffix scan err = %v, want ErrCorrupt", c.Err())
			}
		}

		// Negative control D: inverted message order above bound in maximum(bound):
		// Last() lands on right sibling l1 ("m/0005/"), then Prev() crosses left via
		// crossFrontier(true) -> descendFrom(child0, nil, true) setting child0's mi=3
		// over [k10, z30, z25] (where z30 > z25 >= bound "m/0005/"). maximum(bound)
		// must check prev.Key <= pm.Key before skipping pm.Key >= bound and fail
		// closed with ErrCorrupt (paired with sorted positive control [k10, z25, z30]
		// when bounded or sorted in-range [k10, k20, k30]).
		{
			k10 := mkKey("k/0010/", 50)
			k20 := mkKey("k/0020/", 50)
			k30 := mkKey("k/0030/", 50)
			mpPos := newMemPager()
			pl0ID, pl0B := mpPos.AllocRun(1)
			ll.Build(&cfg, pl0B, []node.Entry{{Key: mkKey("a/0001/", 50), Val: []byte("a50")}})
			pl1ID, pl1B := mpPos.AllocRun(1)
			ll.Build(&cfg, pl1B, []node.Entry{{Key: mkKey("m/0005/", 50), Val: []byte("m50")}})
			pchild0ID, pchild0B := mpPos.AllocRun(1)
			bb.Build(&cfg, pchild0B, nil, pl0ID)
			for _, msg := range []node.Msg{
				{Op: opPut, Key: k10, Val: []byte("v10")},
				{Op: opPut, Key: k20, Val: []byte("v20")},
				{Op: opPut, Key: k30, Val: []byte("v30")},
			} {
				if ok, err := bb.AppendMessage(&cfg, pchild0B, msg); err != nil || !ok {
					t.Fatalf("append pos msg: ok=%v err=%v", ok, err)
				}
			}
			prootID, prootB := mpPos.AllocRun(1)
			bb.Build(&cfg, prootB, []node.Sep{{Key: []byte("m/"), Ptr: pl1ID}}, pchild0ID)
			node.SetSubtreeBuffered(prootB, true)
			mpPos.commitAll()

			rdClean := NewReader(cfg, ll, bb, prootID, mpPos)
			cc := rdClean.Cursor()
			var cleanKeys [][]byte
			for ok := cc.Last(); ok; ok = cc.Prev() {
				cleanKeys = append(cleanKeys, bytes.Clone(cc.Key()))
			}
			if cc.Err() != nil || len(cleanKeys) != 5 {
				t.Fatalf("positive sorted maximum(bound) count=%d err=%v, want 5 nil", len(cleanKeys), cc.Err())
			}

			// Corrupt child0's buffer to [k10, k30, k25, k40] (< ancF "zz/", so firstMsg <= lastMsg
			// and [inLow, inHigh) containment on descendFrom pass!) with interior inverted pair
			// k30 > k25 >= bound "k/0015/", while root holds opDel("k/0015/")? Instead, test interior
			// unsorted buffered run [k10, k30, k25, k40] directly via Last() -> Prev(), asserting
			// strict descending order before ErrCorrupt!
			mpInv := newMemPager()
			il0ID, il0B := mpInv.AllocRun(1)
			ll.Build(&cfg, il0B, []node.Entry{{Key: mkKey("a/0001/", 50), Val: []byte("a50")}})
			il1ID, il1B := mpInv.AllocRun(1)
			ll.Build(&cfg, il1B, []node.Entry{{Key: mkKey("zz/0005/", 50), Val: []byte("zz50")}})
			ichild0ID, ichild0B := mpInv.AllocRun(1)
			bb.Build(&cfg, ichild0B, nil, il0ID)
			k21 := mkKey("k/0021/", 50)
			k25 := mkKey("k/0025/", 50)
			k40 := mkKey("k/0040/", 50)
			for _, msg := range []node.Msg{
				{Op: opPut, Key: k10, Val: []byte("v10")},
				{Op: opPut, Key: k21, Val: []byte("v21")},
				{Op: opPut, Key: k25, Val: []byte("v25")},
				{Op: opPut, Key: k40, Val: []byte("v40")},
			} {
				if ok, err := bb.AppendMessage(&cfg, ichild0B, msg); err != nil || !ok {
					t.Fatalf("append inv msg: ok=%v err=%v", ok, err)
				}
			}
			idx21 := bytes.Index(ichild0B, k21)
			if idx21 < 0 {
				t.Fatalf("missing k21 key in child0 page")
			}
			copy(ichild0B[idx21:], k30) // slots 0..3 now hold [k10, k30, k25, k40]
			irootID, irootB := mpInv.AllocRun(1)
			bb.Build(&cfg, irootB, []node.Sep{{Key: []byte("zz/"), Ptr: il1ID}}, ichild0ID)
			node.SetSubtreeBuffered(irootB, true)
			mpInv.commitAll()

			rdInv := NewReader(cfg, ll, bb, irootID, mpInv)
			ci := rdInv.Cursor()
			var prevRev []byte
			for ok := ci.Last(); ok; ok = ci.Prev() {
				if prevRev != nil && bytes.Compare(ci.Key(), prevRev) >= 0 {
					t.Fatalf("reverse scan emitted non-descending key %x after %x", ci.Key(), prevRev)
				}
				prevRev = bytes.Clone(ci.Key())
			}
			if !errors.Is(ci.Err(), ErrCorrupt) {
				t.Fatalf("interior inverted pair during reverse scan err = %v, want ErrCorrupt", ci.Err())
			}
		}
	})
}

func TestMergeCursorCorruptIntervalAndRunProperty(t *testing.T) {
	const w = 8
	mkKey := func(prefix string, idx int, ver uint64) []byte {
		s := fmt.Sprintf("%s/%03d/", prefix, idx)
		b := make([]byte, len(s)+w)
		copy(b, s)
		binary.BigEndian.PutUint64(b[len(s):], ver)
		return b
	}
	encodeSfx := func(ver uint64) []byte {
		var b [w]byte
		binary.BigEndian.PutUint64(b[:], ver)
		return b[:]
	}

	rapid.Check(t, func(rt *rapid.T) {
		cfg := node.Config{
			PageSize:    4096,
			GroupTarget: rapid.IntRange(2, 4).Draw(rt, "groupTarget"),
			SuffixWidth: w,
			SpillDepth:  1,
		}
		ll := node.LeafSegregated{}
		bb := node.BranchBuffered{}
		mp := newMemPager()

		// Build a valid 3-level buffered tree (root -> mid0 ["a"..<"m"), mid1 ["m"..+inf) -> bot0..bot3 -> leaves l0..l3)
		// first as the positive control, then inject one of 8 structural corruptions and test all cursor operations.
		ver0 := uint64(rapid.IntRange(40, 60).Draw(rt, "ver0"))
		l0ID, l0B := mp.AllocRun(1)
		ll.Build(&cfg, l0B, []node.Entry{
			{Key: mkKey("b", 1, ver0), Val: []byte("b1")},
			{Key: mkKey("c", 2, ver0), Val: []byte("c2")},
		})
		l1ID, l1B := mp.AllocRun(1)
		ll.Build(&cfg, l1B, []node.Entry{
			{Key: mkKey("g", 1, ver0), Val: []byte("g1")},
			{Key: mkKey("h", 2, ver0), Val: []byte("h2")},
		})
		l2ID, l2B := mp.AllocRun(1)
		ll.Build(&cfg, l2B, []node.Entry{
			{Key: mkKey("n", 1, ver0), Val: []byte("n1")},
			{Key: mkKey("p", 2, ver0), Val: []byte("p2")},
		})
		l3ID, l3B := mp.AllocRun(1)
		ll.Build(&cfg, l3B, []node.Entry{
			{Key: mkKey("u", 1, ver0), Val: []byte("u1")},
			{Key: mkKey("w", 2, ver0), Val: []byte("w2")},
		})

		bot0ID, bot0B := mp.AllocRun(1)
		bb.Build(&cfg, bot0B, nil, l0ID)
		bot1ID, bot1B := mp.AllocRun(1)
		bb.Build(&cfg, bot1B, nil, l1ID)
		bot2ID, bot2B := mp.AllocRun(1)
		bb.Build(&cfg, bot2B, nil, l2ID)
		bot3ID, bot3B := mp.AllocRun(1)
		bb.Build(&cfg, bot3B, nil, l3ID)

		mid0ID, mid0B := mp.AllocRun(1)
		bb.Build(&cfg, mid0B, []node.Sep{{Key: []byte("f/"), Ptr: bot1ID}}, bot0ID)
		mid1ID, mid1B := mp.AllocRun(1)
		bb.Build(&cfg, mid1B, []node.Sep{{Key: []byte("t/"), Ptr: bot3ID}}, bot2ID)

		rootID, rootB := mp.AllocRun(1)
		bb.Build(&cfg, rootB, []node.Sep{{Key: []byte("m/"), Ptr: mid1ID}}, mid0ID)

		// Optional valid root message (Put or Delete).
		if rapid.Bool().Draw(rt, "rootMsg") {
			op := opPut
			var val []byte = []byte("rootVal")
			if rapid.Bool().Draw(rt, "rootDel") {
				op = opDel
				val = nil
			}
			rk := mkKey(rapid.SampledFrom([]string{"c", "g", "p", "u"}).Draw(rt, "rootKeyPfx"), 2, ver0)
			if ok, err := bb.AppendMessage(&cfg, rootB, node.Msg{Op: op, Key: rk, Val: val}); err != nil || !ok {
				rt.Fatalf("append valid root msg: ok=%v err=%v", ok, err)
			}
		}

		faultKind := rapid.IntRange(0, 8).Draw(rt, "faultKind")
		badVer := uint64(rapid.SampledFrom([]int{10, 50}).Draw(rt, "badVer"))
		switch faultKind {
		case 0: // bot1 (covering ["f/", "m/")) carries buffered msg < "f/"
			_, _ = bb.AppendMessage(&cfg, bot1B, node.Msg{Op: opPut, Key: mkKey("a", 9, badVer), Val: []byte("x")})
		case 1: // bot1 (covering ["f/", "m/")) carries buffered msg >= "m/"
			_, _ = bb.AppendMessage(&cfg, bot1B, node.Msg{Op: opPut, Key: mkKey("r", 9, badVer), Val: []byte("x")})
		case 2: // mid0 (covering (-inf, "m/")) carries buffered msg >= "m/"
			_, _ = bb.AppendMessage(&cfg, mid0B, node.Msg{Op: opPut, Key: mkKey("y", 9, badVer), Val: []byte("x")})
		case 3: // mid1 (covering ["m/", +inf)) carries buffered msg < "m/"
			_, _ = bb.AppendMessage(&cfg, mid1B, node.Msg{Op: opPut, Key: mkKey("d", 9, badVer), Val: []byte("x")})
		case 4: // mid0 separator >= root separator "m/"
			bb.Build(&cfg, mid0B, []node.Sep{{Key: []byte("x/"), Ptr: bot1ID}}, bot0ID)
		case 5: // mid1 separator < root separator "m/"
			bb.Build(&cfg, mid1B, []node.Sep{{Key: []byte("c/"), Ptr: bot3ID}}, bot2ID)
		case 6: // leaf l1 (covering ["f/", "m/")) carries entry < "f/" or >= "m/"
			if rapid.Bool().Draw(rt, "leafHigh") {
				ll.Build(&cfg, l1B, []node.Entry{{Key: mkKey("g", 1, ver0), Val: []byte("g1")}, {Key: mkKey("x", 1, ver0), Val: []byte("x1")}})
			} else {
				ll.Build(&cfg, l1B, []node.Entry{{Key: mkKey("a", 1, ver0), Val: []byte("a1")}, {Key: mkKey("g", 1, ver0), Val: []byte("g1")}})
			}
		case 7: // duplicate child pointer across root's two child slots (both -> mid1ID)
			bb.Build(&cfg, rootB, []node.Sep{{Key: []byte("m/"), Ptr: mid1ID}}, mid1ID)
		case 8: // corrupt 0-length branch separator "" on root or mid0
			if rapid.Bool().Draw(rt, "zeroSepRoot") {
				bb.Build(&cfg, rootB, []node.Sep{{Key: nil, Ptr: mid1ID}}, mid0ID)
			} else {
				bb.Build(&cfg, mid0B, []node.Sep{{Key: nil, Ptr: bot1ID}}, bot0ID)
			}
		}

		for _, pg := range [][]byte{bot0B, bot1B, bot2B, bot3B, mid0B, mid1B, rootB} {
			node.SetSubtreeBuffered(pg, true)
			node.WidenSuffixBoundsPair(&cfg, pg, [8]byte{0}, [8]byte{0, 0, 0, 0, 0, 0, 0, 100})
		}
		mp.commitAll()

		rd := NewReader(cfg, ll, bb, rootID, mp)
		checkCursorSoundness := func(useBounds, useSfx bool, lo, hi []byte) (sawCorrupt bool) {
			c := rd.Cursor()
			if useBounds {
				c.SetBounds(lo, hi)
			}
			if useSfx {
				c.SetSuffixBounds(encodeSfx(35), encodeSfx(65))
			}
			assertKeyValid := func(k []byte) {
				if useBounds {
					if lo != nil && bytes.Compare(k, lo) < 0 {
						rt.Fatalf("emitted key %q < lo %q", k, lo)
					}
					if hi != nil && bytes.Compare(k, hi) >= 0 {
						rt.Fatalf("emitted key %q >= hi %q", k, hi)
					}
				}
				if useSfx {
					if len(k) < w {
						rt.Fatalf("emitted short key %q under SetSuffixBounds", k)
					}
					v := binary.BigEndian.Uint64(k[len(k)-w:])
					if v < 35 || v > 65 {
						rt.Fatalf("emitted excluded suffix %d on key %q", v, k)
					}
				}
			}

			// Forward scan: strictly ascending keys and valid bounds/suffixes.
			var prev []byte
			for ok := c.First(); ok; ok = c.Next() {
				k := bytes.Clone(c.Key())
				assertKeyValid(k)
				if prev != nil && bytes.Compare(k, prev) <= 0 {
					rt.Fatalf("fault=%d forward out-of-order: %q after %q", faultKind, k, prev)
				}
				prev = k
			}
			fwdCorrupt := errors.Is(c.Err(), ErrCorrupt)

			// Reverse scan: strictly descending keys and valid bounds/suffixes.
			cRev := rd.Cursor()
			if useBounds {
				cRev.SetBounds(lo, hi)
			}
			if useSfx {
				cRev.SetSuffixBounds(encodeSfx(35), encodeSfx(65))
			}
			prev = nil
			for ok := cRev.Last(); ok; ok = cRev.Prev() {
				k := bytes.Clone(cRev.Key())
				assertKeyValid(k)
				if prev != nil && bytes.Compare(k, prev) >= 0 {
					rt.Fatalf("fault=%d reverse out-of-order: %q after %q", faultKind, k, prev)
				}
				prev = k
			}
			revCorrupt := errors.Is(cRev.Err(), ErrCorrupt)
			return fwdCorrupt && revCorrupt
		}

		// Unbounded full scans (with and without SetSuffixBounds) must BOTH never violate
		// monotonicity/filter bounds AND always detect the injected fault with ErrCorrupt.
		if !checkCursorSoundness(false, false, nil, nil) {
			rt.Fatalf("fault=%d unbounded scan missed ErrCorrupt", faultKind)
		}
		if !checkCursorSoundness(false, true, nil, nil) {
			rt.Fatalf("fault=%d suffix-filtered full scan missed ErrCorrupt", faultKind)
		}

		// Bounded scans + re-seek across root separator "m/" (exercising position's ci!=oldCI truncation).
		loSample := rapid.SampledFrom([][]byte{nil, []byte("e/"), []byte("m/")}).Draw(rt, "lo")
		hiSample := rapid.SampledFrom([][]byte{nil, []byte("m/"), []byte("v/")}).Draw(rt, "hi")
		_ = checkCursorSoundness(true, rapid.Bool().Draw(rt, "useSfxBnd"), loSample, hiSample)

		cSeek := rd.Cursor()
		if cSeek.SeekGE([]byte("p/")) {
			if bytes.Compare(cSeek.Key(), []byte("p/")) < 0 {
				rt.Fatalf("SeekGE(\"p/\") landed on %q", cSeek.Key())
			}
		}
		if cSeek.Err() == nil && cSeek.SeekGE([]byte("b/")) {
			if bytes.Compare(cSeek.Key(), []byte("b/")) < 0 {
				rt.Fatalf("re-SeekGE(\"b/\") landed on %q", cSeek.Key())
			}
		}
		if faultKind == 8 {
			for _, probeFn := range []func(*Cursor){
				func(c *Cursor) { c.SeekGE(nil) },
				func(c *Cursor) { c.SetPrefix([]byte("b/")); c.First() },
				func(c *Cursor) {
					c.SetBounds([]byte("b/"), nil)
					for ok := c.Last(); ok; ok = c.Prev() {
					}
				},
			} {
				cz := rd.Cursor()
				probeFn(cz)
				if !errors.Is(cz.Err(), ErrCorrupt) {
					rt.Fatalf("0-length branch separator probe missed ErrCorrupt: valid=%v key=%q err=%v", cz.Valid(), cz.Key(), cz.Err())
				}
			}
		}
	})
}

func TestMergeCursorBoundedSuffixSkipAndBidirectionalTransitions(t *testing.T) {
	const w = 8
	mkKey := func(logical string, ver uint64) []byte {
		b := make([]byte, len(logical)+w)
		copy(b, logical)
		binary.BigEndian.PutUint64(b[len(logical):], ver)
		return b
	}
	mkSfx := func(ver uint64) []byte {
		var b [w]byte
		binary.BigEndian.PutUint64(b[:], ver)
		return b[:]
	}

	// 1. Deep sidecar chain (SpillDepth: 8) bounded lazy skipping:
	// SeekGE(probe) when a matching leaf entry sits immediately at probe MUST NOT
	// eagerly drain suffix-excluded buffered messages across runs whose cur.Key > cand,
	// and consecutive leaf-only Next() steps below headRun MUST keep minKnown == true!
	t.Run("deep-sidecar-bounded-lazy-skip", func(t *testing.T) {
		cfg := node.Config{
			PageSize:    4096,
			GroupTarget: 8,
			SuffixWidth: w,
			SpillDepth:  8,
			BufferFence: true,
		}
		mp := newMemPager()
		wt := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, 0, mp, nil)
		const nLeaves = 400
		idx := 0
		if err := wt.Load(func() ([]byte, []byte, bool, error) {
			if idx >= nLeaves {
				return nil, nil, false, nil
			}
			i := idx
			idx++
			// Every leaf key carries suffix 50 (inside [40..60]).
			return mkKey(fmt.Sprintf("k/%06d/", i*10), 50), fmt.Appendf(nil, "leaf-%d", i), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		mp.commitAll()

		// Reopen writer and enqueue 500 scattered suffix-excluded messages (suffix 10 < 40)
		// across keys k/000505/ .. k/003995/ so root builds a multi-link sidecar chain
		// whose messages past k/000100/ all have cur.Key > k/000100/.
		wt = NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, wt.Root(), mp, nil)
		for i := 0; i < 500; i++ {
			k := mkKey(fmt.Sprintf("k/%06d/", 505+(i*7)%3400), 10)
			if err := wt.Put(k, []byte("excluded-sidecar-val-padding-0123456789")); err != nil {
				t.Fatal(err)
			}
		}
		mp.commitAll()

		rd := NewReader(cfg, node.LeafSegregated{}, node.BranchBuffered{}, wt.Root(), mp)
		c := rd.Cursor()
		c.SetSuffixBounds(mkSfx(40), mkSfx(60))
		probe := mkKey("k/000100/", 0)
		if !c.SeekGE(probe) || !bytes.Equal(c.Key(), mkKey("k/000100/", 50)) {
			t.Fatalf("SeekGE(%x) = (%v, %x, %v)", probe, c.Valid(), c.Key(), c.Err())
		}
		if c.mc == nil || len(c.mc.runs) < 2 {
			t.Fatalf("expected active multi-run mergeCursor, got mc=%v runs=%d", c.mc != nil, len(c.mc.runs))
		}
		// Every buffered message in [505..3905] sits strictly above k/000100/:
		// ZERO buffered runs should have been drained to EOF by SeekGE!
		for i := range c.mc.runs {
			s := &c.mc.runs[i]
			if s.mi != 0 {
				t.Fatalf("run %d was eagerly advanced to mi=%d/%d despite cur.Key > leaf cand!", i, s.mi, s.run.Len())
			}
		}
		if !c.mc.minKnown {
			t.Fatal("expected minKnown == true after leaf win below headRun")
		}
		// Step 10 more leaf keys (< k/000505/): runs must stay at mi == 0 and minKnown == true!
		for step := 11; step <= 20; step++ {
			if !c.Next() || !bytes.Equal(c.Key(), mkKey(fmt.Sprintf("k/%06d/", step*10), 50)) {
				t.Fatalf("step %d Next = (%v, %x, %v)", step, c.Valid(), c.Key(), c.Err())
			}
			if !c.mc.minKnown {
				t.Fatalf("step %d lost minKnown on pure leaf win", step)
			}
			for i := range c.mc.runs {
				if c.mc.runs[i].mi != 0 {
					t.Fatalf("step %d run %d advanced to mi=%d", step, i, c.mc.runs[i].mi)
				}
			}
		}
	})

	// 2. Bidirectional Prev()/SeekLT() -> Next()/NextLogical() across interleaved
	// matching & suffix-excluded buffered messages, leaf entries, and opDel tombstones,
	// plus bounded SetBounds(nil, hi) with ancF < hi <= corruptChildMsg negative control!
	t.Run("bidirectional-interleaved-and-bounded-oob-verdict", func(t *testing.T) {
		cfg := node.Config{
			PageSize:    4096,
			GroupTarget: 4,
			SuffixWidth: w,
			SpillDepth:  2,
			BufferFence: true,
		}
		mp := newMemPager()
		ll := node.LeafSegregated{}
		bb := node.BranchBuffered{}

		// Leaf entries:
		//   L0: acct/0001/:ver50 (match)
		//   L1: acct/0001/:ver55 (match, same logical key)
		//   L2: acct/0001b5/:ver50 (match, sits between excluded K2 and matching K3!)
		//   L3: acct/0002/:ver50 (match)
		leaf0ID, leaf0B := mp.AllocRun(1)
		leafEnts := []node.Entry{
			{Key: mkKey("acct/0001/", 50), Val: []byte("L0")},
			{Key: mkKey("acct/0001/", 55), Val: []byte("L1")},
			{Key: mkKey("acct/0001b5/", 50), Val: []byte("L2")},
			{Key: mkKey("acct/0002/", 50), Val: []byte("L3")},
		}
		ll.Build(&cfg, leaf0B, leafEnts)

		leaf1ID, leaf1B := mp.AllocRun(1)
		ll.Build(&cfg, leaf1B, []node.Entry{{Key: mkKey("acct/0900/", 50), Val: []byte("R0")}})

		rootID, rootB := mp.AllocRun(1)
		bb.Build(&cfg, rootB, []node.Sep{{Key: []byte("acct/0500/"), Ptr: leaf1ID}}, leaf0ID)
		for _, m := range []node.Msg{
			{Op: opPut, Key: mkKey("acct/0001/", 15), Val: []byte("excl-same-lk")},      // excluded, < L0
			{Op: opPut, Key: mkKey("acct/0001a/", 45), Val: []byte("K1")},               // match
			{Op: opPut, Key: mkKey("acct/0001b/", 20), Val: []byte("K2-excl")},          // excluded, K1 < K2 < L2 < K3
			{Op: opPut, Key: mkKey("acct/0001c/", 60), Val: []byte("K3")},               // match
			{Op: opDel, Key: mkKey("acct/0001d/", 52)},                                  // matching opDel tombstone
			{Op: opPut, Key: mkKey("acct/0001e/", 18), Val: []byte("K5-excl")},          // excluded after opDel
			{Op: opPut, Key: mkKey("acct/0950/", 12), Val: []byte("trailing-eof-excl")}, // excluded past all leaf keys
		} {
			if ok, err := bb.AppendMessage(&cfg, rootB, m); err != nil || !ok {
				t.Fatalf("AppendMessage(%x): ok=%v err=%v", m.Key, ok, err)
			}
		}
		node.SetSubtreeBuffered(rootB, true)
		mp.commitAll()

		wantKeys := [][]byte{
			mkKey("acct/0001/", 50),
			mkKey("acct/0001/", 55),
			mkKey("acct/0001a/", 45),
			mkKey("acct/0001b5/", 50),
			mkKey("acct/0001c/", 60),
			mkKey("acct/0002/", 50),
			mkKey("acct/0900/", 50),
		}

		rd := NewReader(cfg, ll, bb, rootID, mp)
		c := rd.Cursor()
		c.SetSuffixBounds(mkSfx(40), mkSfx(70))

		var gotFwd [][]byte
		for ok := c.First(); ok; ok = c.Next() {
			gotFwd = append(gotFwd, bytes.Clone(c.Key()))
		}
		if c.Err() != nil || !slices.EqualFunc(gotFwd, wantKeys, bytes.Equal) {
			t.Fatalf("forward filtered keys = %x, want %x (err=%v)", gotFwd, wantKeys, c.Err())
		}

		// Last() -> step backward via Prev() to L2 ("acct/0001b5/:ver50", which retreated s.mi past K2-excl!),
		// then immediately reverse direction with Next() -> MUST emit K3 ("acct/0001c/:ver60"), NOT K2-excl!
		if !c.Last() || !bytes.Equal(c.Key(), wantKeys[6]) {
			t.Fatalf("Last = %x, want %x", c.Key(), wantKeys[6])
		}
		for idx := 5; idx >= 3; idx-- {
			if !c.Prev() || !bytes.Equal(c.Key(), wantKeys[idx]) {
				t.Fatalf("Prev to idx %d = %x, want %x (err=%v)", idx, c.Key(), wantKeys[idx], c.Err())
			}
		}
		// Now standing on wantKeys[3] == L2 ("acct/0001b5/:ver50"); Next() must cross K2-excl and emit wantKeys[4] == K3!
		for idx := 4; idx < len(wantKeys); idx++ {
			if !c.Next() || !bytes.Equal(c.Key(), wantKeys[idx]) {
				t.Fatalf("Prev->Next at idx %d = %x, want %x (err=%v)", idx, c.Key(), wantKeys[idx], c.Err())
			}
		}
		if c.Next() || c.Err() != nil {
			t.Fatalf("EOF after Prev->Next: valid=%v err=%v", c.Valid(), c.Err())
		}

		// SeekLT("acct/0001/:ver52") lands on L0 ("acct/0001/:ver50") while excl-same-lk ("acct/0001/:ver15")
		// sits in root buffer; NextLogical() must skip L1 ("acct/0001/:ver55") and land on K1 ("acct/0001a/:ver45")!
		if !c.SeekLT(mkKey("acct/0001/", 52)) || !bytes.Equal(c.Key(), wantKeys[0]) {
			t.Fatalf("SeekLT = %x, want %x (err=%v)", c.Key(), wantKeys[0], c.Err())
		}
		if !c.NextLogical() || !bytes.Equal(c.Key(), wantKeys[2]) {
			t.Fatalf("SeekLT->NextLogical = %x, want %x (err=%v)", c.Key(), wantKeys[2], c.Err())
		}

		// Paired positive control for f < hi (both k >= hi > f and matching root msg in [f, hi) > child 1 leaf):
		// Valid root buffer carries excluded "acct/0002/:ver12" (< f), excluded "acct/0600/:ver12" (in [f, hi)),
		// matching "acct/0650/:ver50" (in [f, hi)), and excluded "acct/0800/:ver12" (>= hi = "acct/0700/" > f = "acct/0500/"),
		// while child 0 (< f) carries only suffix-excluded keys and child 1 ([f, +inf)) carries matching "acct/0550/:ver50" (< "acct/0650/:ver50").
		// stepForward MUST stop skipping at f = "acct/0500/", cross into child 1 to emit "acct/0550/:ver50" first,
		// then emit "acct/0650/:ver50", and stop cleanly at hi = "acct/0700/"!
		mpPos := newMemPager()
		pLeaf0ID, pLeaf0B := mpPos.AllocRun(1)
		ll.Build(&cfg, pLeaf0B, []node.Entry{{Key: mkKey("acct/0001/", 12), Val: []byte("L-excl")}})
		pLeaf1ID, pLeaf1B := mpPos.AllocRun(1)
		ll.Build(&cfg, pLeaf1B, []node.Entry{{Key: mkKey("acct/0550/", 50), Val: []byte("R-match")}})
		posRootID, posRootB := mpPos.AllocRun(1)
		bb.Build(&cfg, posRootB, []node.Sep{{Key: []byte("acct/0500/"), Ptr: pLeaf1ID}}, pLeaf0ID)
		_, _ = bb.AppendMessage(&cfg, posRootB, node.Msg{Op: opPut, Key: mkKey("acct/0002/", 12), Val: []byte("root-below-f")})
		_, _ = bb.AppendMessage(&cfg, posRootB, node.Msg{Op: opPut, Key: mkKey("acct/0600/", 12), Val: []byte("root-in-f-hi-excl")})
		_, _ = bb.AppendMessage(&cfg, posRootB, node.Msg{Op: opPut, Key: mkKey("acct/0650/", 50), Val: []byte("root-in-f-hi-match")})
		_, _ = bb.AppendMessage(&cfg, posRootB, node.Msg{Op: opPut, Key: mkKey("acct/0800/", 12), Val: []byte("root-above-hi")})
		node.SetSubtreeBuffered(posRootB, true)
		node.WidenSuffixBoundsPair(&cfg, posRootB, [8]byte{0}, [8]byte{0, 0, 0, 0, 0, 0, 0, 90})
		mpPos.commitAll()

		cPos := NewReader(cfg, ll, bb, posRootID, mpPos).Cursor()
		cPos.SetBounds(nil, []byte("acct/0700/"))
		cPos.SetSuffixBounds(mkSfx(40), mkSfx(70))
		if !cPos.First() || !bytes.Equal(cPos.Key(), mkKey("acct/0550/", 50)) {
			t.Fatalf("positive f < hi control First() = (%v, %x, %v), want acct/0550/:ver50",
				cPos.Valid(), cPos.Key(), cPos.Err())
		}
		if !cPos.Next() || !bytes.Equal(cPos.Key(), mkKey("acct/0650/", 50)) {
			t.Fatalf("positive f < hi control second key = (%v, %x, %v), want acct/0650/:ver50",
				cPos.Valid(), cPos.Key(), cPos.Err())
		}
		if cPos.Next() || cPos.Err() != nil {
			t.Fatalf("positive f < hi control EOF Next() = (%v, %v), want (false, nil)", cPos.Valid(), cPos.Err())
		}

		// Negative control reaching stepForward's inner skip loop + f-before-hi check:
		// childB (covering (-inf, "acct/0500/")) has in-range endpoints ("acct/0002/:ver50" and "acct/0400/:ver12")
		// so descendFrom's verifyLevelRuns endpoint check passes and First() emits "acct/0002/:ver50",
		// followed by excluded "acct/0002a/:ver12" (< f) and an interior corrupt message mutated in-place
		// from "acct/0003/:ver12" -> "acct/0800/:ver12" (>= hi = "acct/0700/" > f = "acct/0500/")!
		// Next() MUST cross f (< hi) via crossFrontier and fail closed with ErrCorrupt (errCorruptMsgOrder)!
		mpOOB := newMemPager()
		cLeaf0ID, cLeaf0B := mpOOB.AllocRun(1)
		ll.Build(&cfg, cLeaf0B, []node.Entry{{Key: mkKey("acct/0001/", 12), Val: []byte("L-excl")}})
		cLeaf1ID, cLeaf1B := mpOOB.AllocRun(1)
		ll.Build(&cfg, cLeaf1B, []node.Entry{{Key: mkKey("acct/0600/", 50), Val: []byte("R-match")}})
		childID, childB := mpOOB.AllocRun(1)
		bb.Build(&cfg, childB, nil, cLeaf0ID)
		placeholder := mkKey("acct/0003/", 12)
		corruptInterior := mkKey("acct/0800/", 12)
		_, _ = bb.AppendMessage(&cfg, childB, node.Msg{Op: opPut, Key: mkKey("acct/0002/", 50), Val: []byte("ok")})
		_, _ = bb.AppendMessage(&cfg, childB, node.Msg{Op: opPut, Key: mkKey("acct/0002a/", 12), Val: []byte("skip1")})
		_, _ = bb.AppendMessage(&cfg, childB, node.Msg{Op: opPut, Key: placeholder, Val: []byte("oob")})
		_, _ = bb.AppendMessage(&cfg, childB, node.Msg{Op: opPut, Key: mkKey("acct/0400/", 12), Val: []byte("end-in-range")})
		idxPh := bytes.Index(childB, placeholder)
		if idxPh < 0 {
			t.Fatal("placeholder key not found in childB")
		}
		copy(childB[idxPh:], corruptInterior)
		pRootID, pRootB := mpOOB.AllocRun(1)
		bb.Build(&cfg, pRootB, []node.Sep{{Key: []byte("acct/0500/"), Ptr: cLeaf1ID}}, childID)
		node.SetSubtreeBuffered(pRootB, true)
		node.WidenSuffixBoundsPair(&cfg, pRootB, [8]byte{0}, [8]byte{0, 0, 0, 0, 0, 0, 0, 90})
		mpOOB.commitAll()

		cBnd := NewReader(cfg, ll, bb, pRootID, mpOOB).Cursor()
		cBnd.SetBounds(nil, []byte("acct/0700/"))
		cBnd.SetSuffixBounds(mkSfx(40), mkSfx(70))
		if !cBnd.First() || !bytes.Equal(cBnd.Key(), mkKey("acct/0002/", 50)) {
			t.Fatalf("interior-corrupt child First() failed before stepForward skip: valid=%v key=%x err=%v",
				cBnd.Valid(), cBnd.Key(), cBnd.Err())
		}
		if cBnd.Next() || !errors.Is(cBnd.Err(), ErrCorrupt) {
			t.Fatalf("bounded scan missed interior child frontier overrun >= hi > ancF in stepForward: valid=%v err=%v",
				cBnd.Valid(), cBnd.Err())
		}
	})

	// 3. Reverse landing (SeekLT / Last / Prev) on an ancestor buffered message after
	// retreating m.grp across a suffix-excluded restart group, followed immediately
	// by NextLogical(): must NOT falsely fire errCorruptSeekOrder against the lagging
	// excluded group, while still catching a genuinely out-of-order group boundary!
	t.Run("reverse-msg-win-across-excluded-group-then-nextlogical", func(t *testing.T) {
		cfg := node.Config{
			PageSize:    4096,
			GroupTarget: 2,
			SuffixWidth: w,
			SpillDepth:  1,
			BufferFence: true,
		}
		buildFixture := func(withTrailingMatch bool) (*memPager, node.UnitID, node.UnitID) {
			mp := newMemPager()
			ll := node.LeafSegregated{}
			bb := node.BranchBuffered{}

			// Leaf 0: Group 0 holds matching ["a/0001/:ver50", "a/0002/:ver50"];
			// Group 1 holds suffix-excluded ["a/0003/:ver10", "a/0004/:ver10"] (< root msg "a/0009/:ver50").
			leaf0ID, leaf0B := mp.AllocRun(1)
			nBuilt := ll.Build(&cfg, leaf0B, []node.Entry{
				{Key: mkKey("a/0001/", 50), Val: []byte("g0-0")},
				{Key: mkKey("a/0002/", 50), Val: []byte("g0-1")},
				{Key: mkKey("a/0003/", 10), Val: []byte("g1-excl-0")},
				{Key: mkKey("a/0004/", 10), Val: []byte("g1-excl-1")},
			})
			if nBuilt != 4 || node.Groups(leaf0B) != 2 {
				t.Fatalf("fixture leaf0 built=%d groups=%d, want 4/2", nBuilt, node.Groups(leaf0B))
			}

			leaf1ID, leaf1B := mp.AllocRun(1)
			if withTrailingMatch {
				ll.Build(&cfg, leaf1B, []node.Entry{{Key: mkKey("b/0001/", 50), Val: []byte("r-match")}})
			} else {
				ll.Build(&cfg, leaf1B, []node.Entry{{Key: mkKey("b/0001/", 10), Val: []byte("r-excl")}})
			}

			rootID, rootB := mp.AllocRun(1)
			bb.Build(&cfg, rootB, []node.Sep{{Key: []byte("b/"), Ptr: leaf1ID}}, leaf0ID)
			if ok, err := bb.AppendMessage(&cfg, rootB, node.Msg{Op: opPut, Key: mkKey("a/0009/", 50), Val: []byte("buf-win")}); err != nil || !ok {
				t.Fatalf("AppendMessage: ok=%v err=%v", ok, err)
			}
			node.SetSubtreeBuffered(rootB, true)
			node.WidenSuffixBoundsPair(&cfg, rootB, [8]byte{0}, [8]byte{0, 0, 0, 0, 0, 0, 0, 90})
			mp.commitAll()
			return mp, rootID, leaf0ID
		}

		// 3a. With a later matching key ("b/0001/:ver50"): SeekLT("a/0099/:ver50") and Last()->Prev()
		// land on "a/0009/:ver50" (with m.grp retreated to 0), then NextLogical() emits "b/0001/:ver50"!
		mp1, root1, leaf0ID := buildFixture(true)
		rd1 := NewReader(cfg, node.LeafSegregated{}, node.BranchBuffered{}, root1, mp1)
		c1 := rd1.Cursor()
		c1.SetSuffixBounds(mkSfx(40), mkSfx(70))
		if !c1.SeekLT(mkKey("a/0099/", 50)) || !bytes.Equal(c1.Key(), mkKey("a/0009/", 50)) {
			t.Fatalf("SeekLT = (%v, %x, %v), want a/0009/:ver50", c1.Valid(), c1.Key(), c1.Err())
		}
		if !c1.NextLogical() || c1.Err() != nil || !bytes.Equal(c1.Key(), mkKey("b/0001/", 50)) {
			t.Fatalf("SeekLT->NextLogical = (%v, %x, %v), want b/0001/:ver50", c1.Valid(), c1.Key(), c1.Err())
		}
		if !c1.Last() || !c1.Prev() || !bytes.Equal(c1.Key(), mkKey("a/0009/", 50)) {
			t.Fatalf("Last->Prev = (%v, %x, %v), want a/0009/:ver50", c1.Valid(), c1.Key(), c1.Err())
		}
		if !c1.NextLogical() || c1.Err() != nil || !bytes.Equal(c1.Key(), mkKey("b/0001/", 50)) {
			t.Fatalf("Prev->NextLogical = (%v, %x, %v), want b/0001/:ver50", c1.Valid(), c1.Key(), c1.Err())
		}

		// 3b. At EOF (no matching keys past "a/0009/:ver50"): Last() lands on "a/0009/:ver50",
		// and NextLogical() returns (false, nil) cleanly without false ErrCorrupt!
		mp2, root2, _ := buildFixture(false)
		rd2 := NewReader(cfg, node.LeafSegregated{}, node.BranchBuffered{}, root2, mp2)
		c2 := rd2.Cursor()
		c2.SetSuffixBounds(mkSfx(40), mkSfx(70))
		if !c2.Last() || !bytes.Equal(c2.Key(), mkKey("a/0009/", 50)) {
			t.Fatalf("EOF fixture Last = (%v, %x, %v), want a/0009/:ver50", c2.Valid(), c2.Key(), c2.Err())
		}
		if c2.NextLogical() || c2.Err() != nil {
			t.Fatalf("Last->NextLogical at EOF = (%v, %v), want (false, nil)", c2.Valid(), c2.Err())
		}

		// 3c. Paired negative control: position cBad on "a/0009/:ver50" via SeekLT (so m.grp == 0,
		// m.li == 2), then corrupt Leaf 0 Group 1's post-prefix restart key ("3/"||ver10 -> "1/"||ver10,
		// <= Group 0's last entry "a/0002/:ver50") so NextLogical() -> stepForward() MUST catch
		// the cross-group inversion and fail closed with ErrCorrupt!
		cBad := NewReader(cfg, node.LeafSegregated{}, node.BranchBuffered{}, root1, mp1).Cursor()
		cBad.SetSuffixBounds(mkSfx(40), mkSfx(70))
		if !cBad.SeekLT(mkKey("a/0099/", 50)) || !bytes.Equal(cBad.Key(), mkKey("a/0009/", 50)) {
			t.Fatalf("cBad setup SeekLT = (%v, %x, %v)", cBad.Valid(), cBad.Key(), cBad.Err())
		}
		leaf0Buf := mp1.arenaAt(leaf0ID)
		target := append([]byte("3/"), mkSfx(10)...)
		pos := bytes.Index(leaf0Buf, target)
		if pos < 0 {
			t.Fatal("Group 1 post-prefix restart key not found in leaf0Buf")
		}
		leaf0Buf[pos] = '1'
		if cBad.NextLogical() || !errors.Is(cBad.Err(), ErrCorrupt) {
			t.Fatalf("corrupt cross-group inversion in NextLogical missed ErrCorrupt: valid=%v err=%v", cBad.Valid(), cBad.Err())
		}
	})
}
