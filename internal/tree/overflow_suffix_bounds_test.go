package tree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

func exactRegionOracle(keys [][]byte, w int) (mn, mx [8]byte) {
	mn = [8]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
	mx = [8]byte{}
	for _, k := range keys {
		r, ok := regionOf(k, w)
		if !ok {
			continue
		}
		if bytes.Compare(r[:], mn[:]) < 0 {
			mn = r
		}
		if bytes.Compare(r[:], mx[:]) > 0 {
			mx = r
		}
	}
	return mn, mx
}

// assertAllLeavesExactSuffixBounds walks every leaf in tr and asserts its
// stored [12:28] SuffixBounds equal the EXACT min/max over that leaf's own
// materialized entries (never merely a conservative [0x00..00, 0xFF..FF]
// superset), and returns the number of leaves visited plus the exact union
// across all leaves.
func assertAllLeavesExactSuffixBounds(t *testing.T, tr *Tree, w int) (leaves int, unionMin, unionMax [8]byte) {
	t.Helper()
	unionMin = [8]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
	unionMax = [8]byte{}
	checkBounds(t, tr, w)

	var walkNodes func(id node.UnitID, depth int)
	walkNodes = func(id node.UnitID, depth int) {
		if depth > maxDepth {
			t.Fatal("maxDepth")
		}
		b := tr.r.Run(id, tr.runUnits)
		if b == nil {
			t.Fatalf("unreadable page %d", id)
		}
		switch node.TypeOf(b) {
		case tr.leaf.Type():
			leaves++
			var fullKeys [][]byte
			var kb []byte
			if err := tr.leaf.DecodeAll(&tr.cfg, b, &kb, func(k, _ []byte, ke *node.KeyExtentRef, _ *node.ExtentRef) {
				full := bytes.Clone(k)
				if ke != nil {
					tail, err := tr.keyTail(*ke)
					if err != nil {
						t.Fatalf("leaf %d keyTail: %v", id, err)
					}
					full = append(full, tail...)
				}
				fullKeys = append(fullKeys, full)
			}); err != nil {
				t.Fatalf("leaf %d DecodeAll: %v", id, err)
			}
			wantMin, wantMax := exactRegionOracle(fullKeys, w)
			gotMin, gotMax := node.SuffixBounds(&tr.cfg, b)
			if gotMin != wantMin || gotMax != wantMax {
				t.Fatalf("leaf %d suffix bounds = [%x, %x], want exact [%x, %x] (entries=%d)",
					id, gotMin, gotMax, wantMin, wantMax, len(fullKeys))
			}
			if bytes.Compare(wantMin[:], wantMax[:]) <= 0 {
				if bytes.Compare(wantMin[:], unionMin[:]) < 0 {
					unionMin = wantMin
				}
				if bytes.Compare(wantMax[:], unionMax[:]) > 0 {
					unionMax = wantMax
				}
			}
		case tr.branch.Type():
			if tr.bb != nil {
				run, err := tr.bufferedRunInto(id, b, nil)
				if err != nil {
					t.Fatal(err)
				}
				for i := 0; i < run.Len(); i++ {
					msg, err := run.At(i)
					if err != nil {
						t.Fatal(err)
					}
					if msg.Op == opPut {
						if r, ok := regionOf(msg.Key, w); ok {
							if bytes.Compare(r[:], unionMin[:]) < 0 {
								unionMin = r
							}
							if bytes.Compare(r[:], unionMax[:]) > 0 {
								unionMax = r
							}
						}
					}
				}
			}
			kids := []node.UnitID{tr.branch.Ptr0(&tr.cfg, b)}
			var kb []byte
			if err := tr.branch.DecodeAll(&tr.cfg, b, &kb, func(s node.Sep) {
				kids = append(kids, s.Ptr)
			}); err != nil {
				t.Fatal(err)
			}
			for _, kid := range kids {
				walkNodes(kid, depth+1)
			}
		default:
			t.Fatalf("unexpected page type %#x", node.TypeOf(b))
		}
	}
	if tr.Root() != 0 {
		walkNodes(tr.Root(), 0)
	}
	return leaves, unionMin, unionMax
}

func makeOverflowVersionedKey(prefix string, totalLen, w int, regionPrefix []byte) []byte {
	if totalLen < len(prefix) {
		panic("totalLen < len(prefix)")
	}
	k := make([]byte, totalLen)
	copy(k, prefix)
	for i := len(prefix); i < totalLen; i++ {
		k[i] = 'p'
	}
	if totalLen >= w && w > 0 {
		s := totalLen - w
		for i := s; i < totalLen; i++ {
			k[i] = 0x11
		}
		copy(k[s:], regionPrefix[:min(len(regionPrefix), w)])
	}
	return k
}

func TestOverflowKeySuffixBoundsExactAcrossRebuildsAndSplits(t *testing.T) {
	type geomCase struct {
		name    string
		inlineT int
		w       int
		keyLen  int
		noSuf   bool
		resOnly bool
	}
	geoms := []geomCase{
		// Case 1: T < L < W -> overflow key carries NO version suffix -> exact empty [0xFF..FF, 0x00..00].
		{name: "case1-ovf-shorter-than-w", inlineT: 48, w: 72, keyLen: 60, noSuf: true},
		// Case 2: L >= W && S+B <= T -> leading 8 suffix bytes lie wholly inside resident [:T] (S=48, S+8=56 <= 64).
		{name: "case2-suffix-wholly-resident", inlineT: 64, w: 24, keyLen: 72, resOnly: true},
		// Case 3a (W < 8): W=6, B=6, L=67 -> S=61 < 64 < S+6=67 -> straddles cut T=64 with zero-padding.
		{name: "case3a-straddle-cut-w6", inlineT: 64, w: 6, keyLen: 67},
		// Case 3b (W >= 8): W=12, B=8, L=73 -> S=61 < 64 < S+8=69 -> straddles cut T=64.
		{name: "case3b-straddle-cut-w12", inlineT: 64, w: 12, keyLen: 73},
		// Case 4: S >= T -> W=12, B=8, L=96 -> S=84 >= 64 -> suffix wholly inside extent tail.
		{name: "case4-suffix-wholly-in-tail", inlineT: 64, w: 12, keyLen: 96},
	}

	emptyMin := [8]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
	emptyMax := [8]byte{}

	for _, lc := range allTreeLayouts() {
		t.Run(lc.name, func(t *testing.T) {
			for _, gc := range geoms {
				t.Run(gc.name, func(t *testing.T) {
					cfg := node.Config{
						PageSize:    4096,
						GroupTarget: 4,
						InlineT:     gc.inlineT,
						SuffixWidth: gc.w,
						BufferFence: true,
						SpillDepth:  1,
						Checksums:   true,
					}

					// 1. In-place leaf rebuild (rebuildWithInsert):
					// Seed an overflow key (resident-truncated on page) with suffix 0x44.. plus
					// an extreme inline key with suffix 0x02..; commit, delete the extreme key
					// (leaving stale [0x02.., 0x44..] on the leaf), then insert an adjacent
					// overflow key with suffix 0x55.. (which drains buffered roots via putOversized
					// and triggers rebuildWithInsert on the 2-entry leaf without splitting!).
					t.Run("rebuild-with-insert", func(t *testing.T) {
						m := newMemPager()
						tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)

						kOvf1 := makeOverflowVersionedKey("k/0100/", gc.keyLen, gc.w, []byte{0x44, 0x45, 0x46, 0x47, 0x48, 0x49, 0x4a, 0x4b})
						kWide := makeOverflowVersionedKey("k/0050/", max(gc.keyLen, gc.w+8), gc.w, []byte{0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01})
						kOvf2 := makeOverflowVersionedKey("k/0200/", gc.keyLen, gc.w, []byte{0x55, 0x56, 0x57, 0x58, 0x59, 0x5a, 0x5b, 0x5c})

						if err := tr.Put(kOvf1, []byte("v1")); err != nil {
							t.Fatal(err)
						}
						if err := tr.Put(kWide, []byte("vw")); err != nil {
							t.Fatal(err)
						}
						if _, err := tr.Delete(kWide); err != nil {
							t.Fatal(err)
						}
						m.commitAll()

						// For Case 2 (resOnly) and Case 1 (noSuf), poison the key extent's
						// follower verification to prove zero extent reads occur during rebuild!
						if gc.noSuf || gc.resOnly {
							rootBuf := m.Unit(tr.Root())
							var kb []byte
							_ = tr.leaf.DecodeAll(&tr.cfg, rootBuf, &kb, func(_ []byte, _ []byte, ke *node.KeyExtentRef, _ *node.ExtentRef) {
								if ke != nil {
									m.verifyErr[ke.Page] = fmt.Errorf("unexpected extent read on %s: %w", gc.name, node.ErrExtentRunDigest)
								}
							})
						}

						tr2 := NewWriter(cfg, lc.leaf, lc.branch, tr.Root(), m, nil)
						if err := tr2.Put(kOvf2, []byte("v2")); err != nil {
							t.Fatalf("Put triggering rebuildWithInsert: %v", err)
						}
						clear(m.verifyErr)

						leaves, uMin, uMax := assertAllLeavesExactSuffixBounds(t, tr2, gc.w)
						if leaves != 1 {
							t.Fatalf("expected 1 leaf after rebuildWithInsert, got %d", leaves)
						}
						if gc.noSuf && (uMin != emptyMin || uMax != emptyMax) {
							t.Fatalf("Case 1 bounds = [%x, %x], want empty", uMin, uMax)
						}
					})

					// 1b. splitLeaf single-page re-encode absorb (kmax == n):
					// Establish a shared page prefix "shared/" across two entries (including an
					// overflow entry) plus a wide-suffix entry that is deleted to leave stale bounds;
					// on LeafSegregated, inserting a key with a disjoint prefix "ashared/" fails
					// in-place Insert (established SharedPrefix mismatch) and hits splitLeaf's
					// kmax == n single-page absorb!
					t.Run("split-leaf-single-page-absorb", func(t *testing.T) {
						m := newMemPager()
						tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)

						k1 := makeOverflowVersionedKey("shared/1/", gc.keyLen, gc.w, []byte{0x41, 1, 2, 3, 4, 5, 6, 7})
						k2 := makeOverflowVersionedKey("shared/2/", gc.keyLen, gc.w, []byte{0x49, 1, 2, 3, 4, 5, 6, 7})
						kWide := makeOverflowVersionedKey("shared/0/", max(gc.keyLen, gc.w+10), gc.w, []byte{0x03, 0, 0, 0, 0, 0, 0, 1})
						kBreak := makeOverflowVersionedKey("ashared/3/", gc.keyLen, gc.w, []byte{0x4d, 1, 2, 3, 4, 5, 6, 7})

						for _, k := range [][]byte{kWide, k1, k2} {
							if err := tr.Put(k, []byte("v")); err != nil {
								t.Fatal(err)
							}
						}
						if _, err := tr.Delete(kWide); err != nil {
							t.Fatal(err)
						}
						m.commitAll()

						trAbs := NewWriter(cfg, lc.leaf, lc.branch, tr.Root(), m, nil)
						if err := trAbs.Put(kBreak, []byte("vb")); err != nil {
							t.Fatalf("Put single-page absorb: %v", err)
						}
						leaves, uMin, uMax := assertAllLeavesExactSuffixBounds(t, trAbs, gc.w)
						if leaves != 1 {
							t.Fatalf("expected 1 absorbed leaf, got %d", leaves)
						}
						wantMin, wantMax := exactRegionOracle([][]byte{k1, k2, kBreak}, gc.w)
						if uMin != wantMin || uMax != wantMax {
							t.Fatalf("single-page absorb bounds = [%x, %x], want [%x, %x]", uMin, uMax, wantMin, wantMax)
						}
					})

					// 2. 2-way splitLeaf (checking BOTH left and right siblings + newly grown root branch
					// + Cursor.SetSuffixBounds pruning) AND DeleteRange tightening leaf & ancestor branch!
					t.Run("two-way-split-and-delete-range", func(t *testing.T) {
						m := newMemPager()
						tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
						var allKeys [][]byte
						// Insert 120 overflow keys (with 900B values so buffered branches drain
						// frequently and leaves split into >= 3 siblings across every InlineT).
						const totalKeys = 120
						const bandSize = 40
						val := bytes.Repeat([]byte{'V'}, 900)
						for i := 0; i < totalKeys; i++ {
							// Low keys [0..39] get suffix 0x10.., middle [40..79] get 0x50.., high [80..119] get 0x90..
							var band byte
							switch {
							case i < bandSize:
								band = 0x10 + byte(i%32)
							case i < 2*bandSize:
								band = 0x50 + byte((i-bandSize)%16)
							default:
								band = 0x90 + byte((i-2*bandSize)%32)
							}
							k := makeOverflowVersionedKey(fmt.Sprintf("item/%04d/", i), gc.keyLen, gc.w, []byte{band, 0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70})
							if err := tr.Put(k, val); err != nil {
								t.Fatalf("Put(%d): %v", i, err)
							}
							allKeys = append(allKeys, k)
						}
						leaves, uMin, uMax := assertAllLeavesExactSuffixBounds(t, tr, gc.w)
						if leaves < 3 {
							t.Fatalf("expected >= 3 leaves after splits, got %d", leaves)
						}
						wantMin, wantMax := exactRegionOracle(allKeys, gc.w)
						if uMin != wantMin || uMax != wantMax {
							t.Fatalf("union bounds = [%x, %x], want [%x, %x]", uMin, uMax, wantMin, wantMax)
						}

						// Verify Cursor with SetSuffixBounds targeting only the middle band [0x50..0x60].
						if !gc.noSuf {
							loSuf := make([]byte, gc.w)
							hiSuf := make([]byte, gc.w)
							loSuf[0] = 0x50
							hiSuf[0] = 0x60
							cur := tr.Cursor()
							cur.SetSuffixBounds(loSuf, hiSuf)
							var got int
							for cur.First(); cur.Valid(); cur.Next() {
								got++
							}
							if err := cur.Err(); err != nil {
								t.Fatal(err)
							}
							if got != bandSize {
								t.Fatalf("Cursor SetSuffixBounds([0x50..0x60]) returned %d keys, want %d", got, bandSize)
							}
						}

						// Now commit and DeleteRange both outer bands [0..39] and [80..119],
						// removing entire outer leaves and partially trimming interior boundary leaves!
						m.commitAll()
						trDel := NewWriter(cfg, lc.leaf, lc.branch, tr.Root(), m, nil)
						if err := trDel.DeleteRange(nil, []byte(fmt.Sprintf("item/%04d/", bandSize))); err != nil {
							t.Fatalf("DeleteRange low: %v", err)
						}
						if err := trDel.DeleteRange([]byte(fmt.Sprintf("item/%04d/", 2*bandSize)), nil); err != nil {
							t.Fatalf("DeleteRange high: %v", err)
						}
						survKeys := allKeys[bandSize : 2*bandSize]
						_, dMin, dMax := assertAllLeavesExactSuffixBounds(t, trDel, gc.w)
						wantSurvMin, wantSurvMax := exactRegionOracle(survKeys, gc.w)
						if dMin != wantSurvMin || dMax != wantSurvMax {
							t.Fatalf("post-DeleteRange leaf union = [%x, %x], want [%x, %x]", dMin, dMax, wantSurvMin, wantSurvMax)
						}
						// Root page's own SuffixBounds must also tighten (on plain trees DeleteRange
						// rebuilds the root branch via recomputeBranchBounds; on buffered trees any
						// replayed surviving messages also lie in [0x50..0x5f]!).
						rootBuf := m.Unit(trDel.Root())
						rMin, rMax := node.SuffixBounds(&trDel.cfg, rootBuf)
						if rMin != wantSurvMin || rMax != wantSurvMax {
							t.Fatalf("post-DeleteRange root bounds = [%x, %x], want tight [%x, %x]", rMin, rMax, wantSurvMin, wantSurvMax)
						}
					})

					// 3. 3-way dense splitLeaf:
					// Under InlineT = DeriveInlineT on a 4 KiB page, pin SharedPrefix == 0 with
					// short leading ("A...") and trailing ("Z...") keys around a dense shared-prefix
					// cluster of ~1.96 KiB inline keys, then bisect the cluster with a half-page
					// overflow key kMid (len > T) so every 2-way pivot exceeds leafUsable (> 4.7 KiB)
					// on both 0x01 and 0x02 and splitLeaf must execute its 3-way dense split
					// producing exactly 3 leaves!
					t.Run("three-way-dense-split", func(t *testing.T) {
						denseCfg := cfg
						denseCfg.InlineT = 0
						denseCfg.GroupTarget = 9 // groupCap = 36 > 30 pre-insert entries
						denseCfg.LeafType = lc.leaf.Type()
						denseCfg.BranchType = lc.branch.Type()
						tDerived := node.DeriveInlineT(&denseCfg)
						w3 := gc.w
						var kMidLen int
						switch {
						case gc.noSuf:
							// Case 1: T < L < W -> overflow key carries no version suffix.
							w3 = tDerived + 24
							kMidLen = tDerived + 12
						case gc.resOnly:
							// Case 2: L >= W && S+B <= T -> leading 8 suffix bytes lie wholly inside [:T].
							kMidLen = tDerived + 8 // S = T-16, S+8 = T-8 <= T
						case gc.w < 8:
							// Case 3a (W < 8): S = T-3 < T < S+W = T+3 -> straddles cut T with zero-padding.
							kMidLen = tDerived + 3
						case gc.keyLen < gc.inlineT+gc.w:
							// Case 3b (W >= 8): S = T-3 < T < S+8 = T+5 -> straddles cut T.
							kMidLen = tDerived + (gc.w - 3)
						default:
							// Case 4: S >= T -> suffix wholly inside extent tail.
							kMidLen = tDerived + gc.w + 20
						}
						denseCfg.SuffixWidth = w3

						m := newMemPager()
						tr := NewWriter(denseCfg, lc.leaf, lc.branch, 0, m, nil)

						var denseKeys [][]byte
						const leadLen = 32
						kLead := []byte("A/00/lead")
						if !gc.noSuf {
							kLead = makeOverflowVersionedKey("A/00/", leadLen, w3, []byte{0x31, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11})
						}
						if err := tr.Put(kLead, nil); err != nil {
							t.Fatal(err)
						}
						denseKeys = append(denseKeys, kLead)

						sharedLen := tDerived - 38
						sharedPrefix := append([]byte{'S'}, bytes.Repeat([]byte{'c'}, sharedLen-1)...)
						const clusterN = 28
						sufPartLen := w3
						if gc.noSuf {
							sufPartLen = 12
						}
						inlineVal := bytes.Repeat([]byte{'d'}, 48-(4+sufPartLen))
						for i := 0; i < clusterN; i++ {
							var tag [4]byte
							binary.BigEndian.PutUint32(tag[:], uint32(i*2))
							prefix := string(append(append([]byte(nil), sharedPrefix...), tag[:]...))
							var k []byte
							if gc.noSuf {
								k = append([]byte(prefix), bytes.Repeat([]byte{'p'}, sufPartLen)...)
							} else {
								band := byte(0x53)
								if i >= clusterN/2 {
									band = 0x78
								}
								k = makeOverflowVersionedKey(prefix, len(prefix)+w3, w3, []byte{band, 0x33, 0x33, 0x33, 0x33, 0x33, 0x33, 0x33})
							}
							if err := tr.Put(k, inlineVal); err != nil {
								t.Fatalf("pre-insert cluster Put(%d): %v", i, err)
							}
							denseKeys = append(denseKeys, k)
						}

						kTail := []byte("Z/99/tail")
						if !gc.noSuf {
							kTail = makeOverflowVersionedKey("Z/99/", leadLen, w3, []byte{0x89, 0x44, 0x44, 0x44, 0x44, 0x44, 0x44, 0x44})
						}
						if err := tr.Put(kTail, nil); err != nil {
							t.Fatal(err)
						}
						denseKeys = append(denseKeys, kTail)

						if node.TypeOf(m.Unit(tr.Root())) != tr.leaf.Type() {
							t.Fatalf("expected single dense root leaf before kMid, got root type %#x", node.TypeOf(m.Unit(tr.Root())))
						}
						m.commitAll()

						var midTag [4]byte
						binary.BigEndian.PutUint32(midTag[:], uint32(clusterN-1)) // strictly between i=13 (26) and i=14 (28)
						midPrefix := string(append(append([]byte(nil), sharedPrefix...), midTag[:]...))
						kMid := makeOverflowVersionedKey(midPrefix, kMidLen, w3, []byte{0x67, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22})
						midVal := bytes.Repeat([]byte{'M'}, node.MaxInlineVal(tDerived, len(kMid)))

						trSplit := NewWriter(denseCfg, lc.leaf, lc.branch, tr.Root(), m, nil)
						if err := trSplit.Put(kMid, midVal); err != nil {
							t.Fatalf("dense split Put: %v", err)
						}
						denseKeys = append(denseKeys, kMid)

						leaves, uMin, uMax := assertAllLeavesExactSuffixBounds(t, trSplit, w3)
						if leaves != 3 {
							t.Fatalf("leaves = %d, want 3", leaves)
						}
						wantMin, wantMax := exactRegionOracle(denseKeys, w3)
						if uMin != wantMin || uMax != wantMax {
							t.Fatalf("dense split union = [%x, %x], want [%x, %x]", uMin, uMax, wantMin, wantMax)
						}
					})
				})
			}

			// 4. Failed extent read (ErrDigest and ErrStructure) during RecomputeSuffixBounds
			// across rebuildWithInsert, splitLeaf, and DeleteRange: exact verdict, Tree poisoning,
			// and intact rollback snapshot!
			t.Run("extent-fault-verdict-and-rollback", func(t *testing.T) {
				cfg := node.Config{
					PageSize:    4096,
					GroupTarget: 4,
					InlineT:     64,
					SuffixWidth: 12,
					BufferFence: true,
					SpillDepth:  1,
					Checksums:   true,
				}
				for _, faultKind := range []string{"digest", "structure"} {
					t.Run(faultKind, func(t *testing.T) {
						m := newMemPager()
						tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
						kOvf := makeOverflowVersionedKey("a/0001/", 96, 12, []byte{0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x3a})
						if err := tr.Put(kOvf, bytes.Repeat([]byte{'v'}, 200)); err != nil {
							t.Fatal(err)
						}
						for i := 0; i < 16; i++ {
							ki := makeOverflowVersionedKey(fmt.Sprintf("m/%04d/", i), 96, 12, []byte{0x50 + byte(i), 1, 2, 3, 4, 5, 6, 7})
							if err := tr.Put(ki, bytes.Repeat([]byte{'x'}, 200)); err != nil {
								t.Fatal(err)
							}
						}
						savedRoot := tr.Root()
						m.commitAll()

						// Locate kOvf's key-extent head unit ID in the leftmost leaf.
						var extHead node.UnitID
						var findLeftmost func(id node.UnitID)
						findLeftmost = func(id node.UnitID) {
							b := m.Unit(id)
							if node.TypeOf(b) == tr.leaf.Type() {
								var kb []byte
								_ = tr.leaf.DecodeAll(&tr.cfg, b, &kb, func(_ []byte, _ []byte, ke *node.KeyExtentRef, _ *node.ExtentRef) {
									if extHead == 0 && ke != nil {
										extHead = ke.Page
									}
								})
								return
							}
							findLeftmost(tr.branch.Ptr0(&tr.cfg, b))
						}
						findLeftmost(savedRoot)
						if extHead == 0 {
							t.Fatal("failed to locate leftmost key extent head")
						}

						// Save original head+follower bytes so rollback check can verify committed state.
						origHead := bytes.Clone(m.arenaAt(extHead))
						origFollower := bytes.Clone(m.arenaAt(extHead + 1))

						inject := func() {
							delete(m.runOK, extHead)
							if faultKind == "digest" {
								m.arenaAt(extHead + 1)[0] ^= 0xff // follower body bitrot -> ErrExtentRunDigest
							} else {
								m.arenaAt(extHead)[3] = 0x01 // non-zero reserved byte on 0x06 head -> ErrStructure
							}
						}
						restoreBytes := func() {
							copy(m.arenaAt(extHead), origHead)
							copy(m.arenaAt(extHead+1), origFollower)
							delete(m.runOK, extHead)
						}

						// (a) Fault during Put into leftmost leaf (rebuildWithInsert / splitLeaf):
						// New key has a distinct prefix "a/0002/" so TailCompare does NOT read kOvf's
						// extent; only RecomputeSuffixBounds reads kOvf's extent!
						inject()
						wPut := NewWriter(cfg, lc.leaf, lc.branch, savedRoot, m, nil)
						kTrigger := makeOverflowVersionedKey("a/0002/", 96, 12, []byte{0x40, 1, 2, 3, 4, 5, 6, 7})
						err := wPut.Put(kTrigger, bytes.Repeat([]byte{'y'}, 200))
						if faultKind == "digest" {
							if !errors.Is(err, node.ErrDigest) {
								t.Fatalf("Put digest fault: got %v, want node.ErrDigest", err)
							}
						} else {
							if !errors.Is(err, node.ErrStructure) {
								t.Fatalf("Put structure fault: got %v, want node.ErrStructure", err)
							}
						}
						if err2 := wPut.Put([]byte("after"), []byte("v")); !errors.Is(err2, ErrPoisoned) {
							t.Fatalf("poison gate after Put fault: got %v, want ErrPoisoned", err2)
						}

						// (b) Fault during DeleteRange trimming sibling entries from the leftmost leaf
						// while kOvf survives (range bound "a/9999/" compares by resident bytes alone,
						// so only buildLeafDense -> RecomputeSuffixBounds reads kOvf's extent!).
						delete(m.runOK, extHead)
						wDel := NewWriter(cfg, lc.leaf, lc.branch, savedRoot, m, nil)
						err = wDel.DeleteRange([]byte("m/0000/"), []byte("m/0002/"))
						// Ensure leftmost leaf itself is rebuilt by deleting a temporary sibling or
						// running DeleteRange starting right after "a/0001/" across the leftmost leaf!
						if err == nil {
							err = wDel.DeleteRange([]byte("a/9999/"), []byte("m/0005/"))
						}
						if faultKind == "digest" {
							if !errors.Is(err, node.ErrDigest) {
								t.Fatalf("DeleteRange digest fault: got %v, want node.ErrDigest", err)
							}
						} else {
							if !errors.Is(err, node.ErrStructure) {
								t.Fatalf("DeleteRange structure fault: got %v, want node.ErrStructure", err)
							}
						}
						if _, err2 := wDel.Delete([]byte("x")); !errors.Is(err2, ErrPoisoned) {
							t.Fatalf("poison gate after DeleteRange fault: got %v, want ErrPoisoned", err2)
						}

						// Committed snapshot savedRoot remains completely intact once medium fault is cleared.
						restoreBytes()
						rd := NewReader(cfg, lc.leaf, lc.branch, savedRoot, m)
						got, ok, err := rd.Get(kOvf)
						if err != nil || !ok || len(got) != 200 {
							t.Fatalf("savedRoot read after rollback: ok=%v len=%d err=%v", ok, len(got), err)
						}
					})
				}
			})
		})
	}
}

func TestNextLogicalRejectsRottedSkippedGroup(t *testing.T) {
	const w = 8
	for _, lc := range []layoutCase{
		{"ivl-plain", node.LeafInterleaved{}, node.BranchPlain{}},
		{"seg-segb", node.LeafSegregated{}, node.BranchSegregated{}},
	} {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 3, SuffixWidth: w, Checksums: false}
			m := newMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)

			// Build 3 groups on one root leaf ([3, 3, 3]) via Load: 8 ascending versions
			// of "acct/same" + 1 "acct/znext". Cursor positioned at entry 0 calling
			// NextLogical skips group 1 via VersionRunEnd WITHOUT calling DecodeGroup(1),
			// landing directly on group 2!
			var loadKeys, loadVals [][]byte
			for v := 0; v < 8; v++ {
				loadKeys = append(loadKeys, hlcKey("acct/same", uint64(10+v), w))
				loadVals = append(loadVals, []byte("val"))
			}
			loadKeys = append(loadKeys, hlcKey("acct/znext", 1, w))
			loadVals = append(loadVals, []byte("next"))
			idx := 0
			err := tr.Load(func() ([]byte, []byte, bool, error) {
				if idx >= len(loadKeys) {
					return nil, nil, false, nil
				}
				k, v := loadKeys[idx], loadVals[idx]
				idx++
				return k, v, true, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			m.commitAll()

			baseLeaf := bytes.Clone(m.Unit(tr.Root()))

			type mut struct {
				name  string
				apply func(p []byte)
			}
			var muts []mut
			if lc.leaf.Type() == node.PageLeafInterleaved {
				g1Meta := cfg.PageSize - 4*2
				g1Off := int(le.Uint16(baseLeaf[g1Meta:]))
				kl := int(le.Uint16(baseLeaf[g1Off+1:]))
				vl := int(le.Uint32(baseLeaf[g1Off+3:]))
				d1Off := g1Off + 7 + kl + vl
				muts = []mut{
					{"cnt-zero", func(p []byte) { p[g1Meta+2] = 0 }},
					{"delta-key-ext", func(p []byte) { p[d1Off] = 0x04 }},
					{"delta-bad-valext-len", func(p []byte) { p[d1Off] = 0x02; le.PutUint32(p[d1Off+5:], 7) }},
					{"delta-sh-overflow", func(p []byte) { le.PutUint16(p[d1Off+1:], 999) }},
				}
			} else {
				// Locate group 1 in segregated leaf trailer: PrefixLen is last 2 bytes of page.
				pref := int(le.Uint16(baseLeaf[cfg.PageSize-2:]))
				nR := int(le.Uint16(baseLeaf[4:6]))
				lim := cfg.PageSize - 2 - pref - 8*nR
				g1Meta := lim + 4*1
				g1Off := int(le.Uint16(baseLeaf[g1Meta:]))
				kl := int(le.Uint16(baseLeaf[g1Off+1:]))
				voff0 := int(le.Uint16(baseLeaf[g1Off+3:]))
				d1Off := g1Off + 5 + kl
				muts = []mut{
					{"cnt-zero", func(p []byte) { p[g1Meta+2] = 0 }},
					{"delta-key-ext", func(p []byte) { p[d1Off] = 0x04 }},
					{"delta-bad-valext-len", func(p []byte) { p[d1Off] = 0x02 }}, // value len is 3 != 16
					{"delta-sh-overflow", func(p []byte) { le.PutUint16(p[d1Off+1:], 999) }},
					{"delta-voff-inversion", func(p []byte) { le.PutUint16(p[d1Off+5:], uint16(voff0-1)) }},
				}
			}

			for _, mt := range muts {
				t.Run(mt.name, func(t *testing.T) {
					copy(m.arenaAt(tr.Root()), baseLeaf)
					mt.apply(m.arenaAt(tr.Root()))

					rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
					cur := rd.Cursor()
					cur.First()
					if !cur.Valid() {
						t.Fatalf("First failed before group 1: %v", cur.Err())
					}
					if ok := cur.NextLogical(); ok || cur.Valid() || !errors.Is(cur.Err(), ErrCorrupt) {
						t.Fatalf("NextLogical over %s: ok=%v valid=%v err=%v, want ErrCorrupt",
							mt.name, ok, cur.Valid(), cur.Err())
					}
				})
			}
		})
	}
}

func TestShadowValidationRefusesMalformedHeadersAndBufferedFence(t *testing.T) {
	t.Run("buffered-fence-and-sidecar-shadow-refusal", func(t *testing.T) {
		cfg := node.Config{
			PageSize:    4096,
			GroupTarget: 4,
			BufferFence: true,
			SpillDepth:  1,
			Checksums:   false,
		}
		m := newMemPager()
		tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, 0, m, nil)
		// Grow a branch root via oversized keys (which drain), then buffer two inline messages.
		bigVal := bytes.Repeat([]byte{'B'}, 900)
		for i := 0; i < 12; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("key/%04d", i*10)), bigVal); err != nil {
				t.Fatal(err)
			}
		}
		if err := tr.Put([]byte("key/0015"), []byte("m1")); err != nil {
			t.Fatal(err)
		}
		if err := tr.Put([]byte("key/0085"), []byte("m2")); err != nil {
			t.Fatal(err)
		}
		rootID := tr.Root()
		if node.TypeOf(m.Unit(rootID)) != node.PageBranchSegBuffer {
			t.Fatalf("expected 0x05 root, got %#x", node.TypeOf(m.Unit(rootID)))
		}
		m.commitAll()
		cleanRoot := bytes.Clone(m.Unit(rootID))

		// (1) Unarming the root branch's non-empty fenced buffer must fail writableNode shadow!
		copy(m.arenaAt(rootID), cleanRoot)
		m.arenaAt(rootID)[1] &^= 0x04 // clear flagFenceArmed
		w1 := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, rootID, m, nil)
		if err := w1.Put([]byte("key/0050"), []byte("x")); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("shadow of unarmed non-empty fenced branch: got %v, want ErrCorrupt", err)
		}

		// (2) Narrowing the root branch's maxFence below buffered message "key/0085"
		// (where the 50-byte fence block sits immediately below ptrBase = ce - p - 8*n)
		// must fail writableNode shadow so corruption cannot be laundered!
		copy(m.arenaAt(rootID), cleanRoot)
		nSeps := node.Count(cleanRoot)
		pref := int(le.Uint16(cleanRoot[4:6]))
		if nSeps < 2 {
			pref = 0
		}
		ptrBase := cfg.PageSize - pref - 8*nSeps
		fb := ptrBase - 50
		m.arenaAt(rootID)[fb+1] = 8
		copy(m.arenaAt(rootID)[fb+26:fb+34], []byte("key/0020"))
		w2 := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, rootID, m, nil)
		if err := w2.Put([]byte("key/0016"), []byte("x")); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("shadow of non-covering fence: got %v, want ErrCorrupt", err)
		}

		// (3) Non-zero reserved byte on 0x05 root branch must fail writableNode shadow!
		copy(m.arenaAt(rootID), cleanRoot)
		m.arenaAt(rootID)[8] = 1
		w3 := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, rootID, m, nil)
		if err := w3.Put([]byte("key/0016"), []byte("x")); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("shadow of non-zero RegionBase on 0x05: got %v, want ErrCorrupt", err)
		}

		// (4) Spill to a 0x07 sidecar, commit, rot sidecar header byte side[5]=1,
		// and verify both reader Get and writer Put refuse with ErrCorrupt!
		copy(m.arenaAt(rootID), cleanRoot)
		wSpill := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, rootID, m, nil)
		var sid node.UnitID
		var linked bool
		for i := 0; i < 200; i++ {
			if err := wSpill.Put([]byte(fmt.Sprintf("msg/%04d", i)), bytes.Repeat([]byte{'s'}, 90)); err != nil {
				t.Fatal(err)
			}
			var err error
			sid, linked, err = (node.BranchBuffered{}).Sidecar(&cfg, m.Unit(wSpill.Root()))
			if err != nil {
				t.Fatal(err)
			}
			if linked {
				break
			}
		}
		spilledRoot := wSpill.Root()
		if !linked {
			t.Fatal("expected linked sidecar")
		}
		m.commitAll()

		// Under SpillDepth: 0, opening the linked root for write must fail shadow validation!
		cfgNoSpill := cfg
		cfgNoSpill.SpillDepth = 0
		wNoSpill := NewWriter(cfgNoSpill, node.LeafSegregated{}, node.BranchBuffered{}, spilledRoot, m, nil)
		if err := wNoSpill.Put([]byte("msg/9999"), []byte("x")); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("SpillDepth=0 accepted linked root: got %v, want ErrCorrupt", err)
		}

		// Rot sidecar reserved header bytes side[1..11] -> Get, drain Put, Drop,
		// Reach, ScrubRecordsContext, and multi-unit checkChainOwner all reject before
		// trusting SidecarNext!
		cleanSide := bytes.Clone(m.Unit(sid))
		for idx := 1; idx < 12; idx++ {
			copy(m.arenaAt(sid), cleanSide)
			// Forge a bogus SidecarNext link alongside the non-zero header byte so
			// any walk that reads SidecarNext before checking SidecarHeaderOK would
			// chase unit 99999 instead of failing at sid!
			le.PutUint64(m.arenaAt(sid)[12:20], 99999)
			m.arenaAt(sid)[idx] = 1

			rdSide := NewReader(cfg, node.LeafSegregated{}, node.BranchBuffered{}, spilledRoot, m)
			if _, _, err := rdSide.Get([]byte("msg/0001")); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("side[%d]: reader Get accepted malformed sidecar header: %v", idx, err)
			}
			if err := rdSide.Reach(func(node.UnitID, int) {}, func(node.UnitID, int) {}); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("side[%d]: Reach accepted malformed sidecar header: %v", idx, err)
			}
			var badIDs []node.UnitID
			if err := rdSide.ScrubRecordsContext(
				nil,
				func(node.UnitID, int) error { return nil },
				func(node.UnitID, int) {},
				func(node.UnitID, []byte) {},
				func(id node.UnitID, err error) bool {
					if errors.Is(err, ErrCorrupt) {
						badIDs = append(badIDs, id)
					}
					return true
				},
			); err != nil {
				t.Fatalf("side[%d]: ScrubRecordsContext unexpected fatal err: %v", idx, err)
			}
			if len(badIDs) != 1 || badIDs[0] != sid {
				t.Fatalf("side[%d]: ScrubRecordsContext reported %v, want [%d]", idx, badIDs, sid)
			}

			wDrop := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, spilledRoot, m, nil)
			if err := wDrop.Drop(); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("side[%d]: Drop accepted malformed sidecar header: %v", idx, err)
			}

			wSide := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, spilledRoot, m, nil)
			// Force drain / sidecar validation via oversized Put.
			if err := wSide.Put(bytes.Repeat([]byte{'z'}, 1500), []byte("x")); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("side[%d]: writer drain accepted malformed sidecar header: %v", idx, err)
			}
		}

		// Multi-unit (8 KiB, runUnits == 2) checkChainOwner on simple inline Put
		// (which shadows the root branch without draining the sidecar chain):
		cfg8 := node.Config{
			PageSize:    8192,
			GroupTarget: 4,
			BufferFence: true,
			SpillDepth:  1,
			Checksums:   false,
		}
		m8 := newMemPager()
		tr8 := NewWriter(cfg8, node.LeafSegregated{}, node.BranchBuffered{}, 0, m8, nil)
		bigVal8 := bytes.Repeat([]byte{'B'}, 2200)
		for i := 0; i < 12; i++ {
			if err := tr8.Put([]byte(fmt.Sprintf("key/%04d", i*10)), bigVal8); err != nil {
				t.Fatal(err)
			}
		}
		var sid8 node.UnitID
		var linked8 bool
		for i := 0; i < 400; i++ {
			if err := tr8.Put([]byte(fmt.Sprintf("msg/%04d", i)), bytes.Repeat([]byte{'s'}, 180)); err != nil {
				t.Fatal(err)
			}
			var err error
			sid8, linked8, err = (node.BranchBuffered{}).Sidecar(&cfg8, m8.Run(tr8.Root(), 2))
			if err != nil {
				t.Fatal(err)
			}
			if linked8 {
				break
			}
		}
		if !linked8 {
			t.Fatal("expected 8 KiB linked sidecar")
		}
		root8 := tr8.Root()
		m8.commitAll()
		m8.arenaAt(sid8)[3] = 0x40
		w8 := NewWriter(cfg8, node.LeafSegregated{}, node.BranchBuffered{}, root8, m8, nil)
		if err := w8.Put([]byte("tiny"), []byte("v")); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("multi-unit checkChainOwner accepted non-zero side[3]: %v", err)
		}
	})
}

func TestBufferedRootBranchRottedLayoutGetRejects(t *testing.T) {
	le := binary.LittleEndian
	for _, bufferedActive := range []bool{false, true} {
		mode := "quiescent"
		if bufferedActive {
			mode = "active-buffer"
		}
		t.Run(mode, func(t *testing.T) {
			cfg := node.Config{
				PageSize:    4096,
				GroupTarget: 4,
				BufferFence: true,
				SpillDepth:  1,
				Checksums:   false,
			}
			m := newMemPager()
			tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, 0, m, nil)
			inlineVal := bytes.Repeat([]byte{'V'}, 900)
			loadIdx := 0
			if err := tr.Load(func() ([]byte, []byte, bool, error) {
				if loadIdx >= 6 {
					return nil, nil, false, nil
				}
				k := []byte(fmt.Sprintf("key/%04d", loadIdx*10))
				loadIdx++
				return k, inlineVal, true, nil
			}); err != nil {
				t.Fatal(err)
			}
			if bufferedActive {
				if err := tr.Put([]byte("msg/0001"), []byte("real-buffered-val")); err != nil {
					t.Fatal(err)
				}
			}
			rootID := tr.Root()
			m.commitAll()

			cleanRoot := bytes.Clone(m.Unit(rootID))
			if node.TypeOf(cleanRoot) != node.PageBranchSegBuffer {
				t.Fatalf("expected 0x05 root branch, got %#x", node.TypeOf(cleanRoot))
			}
			if node.SubtreeBuffered(cleanRoot) != bufferedActive {
				t.Fatalf("SubtreeBuffered = %v, want %v", node.SubtreeBuffered(cleanRoot), bufferedActive)
			}

			n := int(le.Uint16(cleanRoot[2:4]))
			pfx := int(le.Uint16(cleanRoot[4:6]))
			dirBase := 20 // 12B header + 8B Ptr0 (SuffixWidth == 0, no SepHeads on 0x05)
			ptrBase := cfg.PageSize - pfx - 8*n
			hi := ptrBase - 50 // BufferFence == true, unlinked

			rots := []struct {
				name     string
				probeKey []byte
				fn       func(p []byte)
			}{
				{
					name:     "count-600-negative-ptrbase",
					probeKey: []byte("msg/0001"),
					fn:       func(p []byte) { le.PutUint16(p[2:4], 600) },
				},
				{
					name:     "count-500-hb-above-ptrbase",
					probeKey: []byte("msg/0001"),
					fn:       func(p []byte) { le.PutUint16(p[2:4], 500) },
				},
				{
					name:     "data-end-below-heap-end-forged-overlap",
					probeKey: []byte("forged"),
					fn: func(p []byte) {
						// Drop DataEnd to 12 (overlapping Ptr0, directory, and suffix heap),
						// disarm the fence, and forge a 1-message run record at offset 12.
						le.PutUint16(p[6:8], 12)
						p[1] |= 0x08  // flagSubtreeBuffered
						p[1] &^= 0x05 // clear fence flags so hi == ptrBase and BufferRead probes run directly
						rawKey := []byte("forged")
						rawVal := []byte("stolen-from-header")
						recLen := 5 + len(rawKey) + len(rawVal)
						p[12] = 1
						le.PutUint16(p[13:15], uint16(len(rawKey)))
						le.PutUint16(p[15:17], uint16(len(rawVal)))
						copy(p[17:], rawKey)
						copy(p[17+len(rawKey):], rawVal)
						le.PutUint16(p[ptrBase-6:ptrBase-4], 0)
						le.PutUint16(p[ptrBase-4:ptrBase-2], 1)
						le.PutUint16(p[ptrBase-2:ptrBase], uint16(recLen))
						_ = hi
					},
				},
				{
					name:     "data-end-below-heap-end-by-one",
					probeKey: []byte("msg/0001"),
					fn:       func(p []byte) { le.PutUint16(p[6:8], le.Uint16(p[6:8])-1) },
				},
				{
					name:     "data-end-above-heap-end-by-two",
					probeKey: []byte("msg/0001"),
					fn:       func(p []byte) { le.PutUint16(p[6:8], le.Uint16(p[6:8])+2) },
				},
				{
					name:     "sentinel-marked",
					probeKey: []byte("msg/0001"),
					fn: func(p []byte) {
						le.PutUint16(p[dirBase+2*n:], le.Uint16(p[dirBase+2*n:])|0x8000)
					},
				},
			}

			for _, r := range rots {
				t.Run(r.name, func(t *testing.T) {
					copy(m.arenaAt(rootID), cleanRoot)
					r.fn(m.arenaAt(rootID))

					rd := NewReader(cfg, node.LeafSegregated{}, node.BranchBuffered{}, rootID, m)
					val, ok, err := rd.Get(r.probeKey)
					if !errors.Is(err, ErrCorrupt) || !errors.Is(err, node.ErrStructure) || ok || val != nil {
						t.Fatalf("Get(%q): got (val=%q, ok=%v, err=%v), want ErrCorrupt && node.ErrStructure", r.probeKey, val, ok, err)
					}
					val2, ok2, err2 := rd.Get([]byte("key/0010"))
					if !errors.Is(err2, ErrCorrupt) || !errors.Is(err2, node.ErrStructure) || ok2 || val2 != nil {
						t.Fatalf("Get(key/0010): got (val=%q, ok=%v, err=%v), want ErrCorrupt && node.ErrStructure", val2, ok2, err2)
					}
				})
			}
		})
	}
}

func TestHintProbeDrainsParkedTailCompareOnSearchError(t *testing.T) {
	le := binary.LittleEndian
	for _, lc := range allTreeLayouts() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{
				PageSize:    4096,
				GroupTarget: 4,
				InlineT:     64,
				BufferFence: true,
				SpillDepth:  1,
				Checksums:   false,
			}
			m := newMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)

			sharedT := bytes.Repeat([]byte{'P'}, cfg.InlineT)
			const totalEntries = 120
			keys := make([][]byte, totalEntries)
			vals := make([][]byte, totalEntries)
			for i := range keys {
				keys[i] = append(bytes.Clone(sharedT), fmt.Sprintf("tail-%04d", i)...)
				vals[i] = fmt.Appendf(nil, "val-%04d", i)
			}
			loadIdx := 0
			if err := tr.Load(func() ([]byte, []byte, bool, error) {
				if loadIdx >= totalEntries {
					return nil, nil, false, nil
				}
				i := loadIdx
				loadIdx++
				return keys[i], vals[i], true, nil
			}); err != nil {
				t.Fatal(err)
			}
			rootID := tr.Root()
			m.commitAll()

			rootBuf := m.Unit(rootID)
			if node.TypeOf(rootBuf) != lc.branch.Type() {
				t.Fatalf("expected branch root %#x, got %#x", lc.branch.Type(), node.TypeOf(rootBuf))
			}
			if got := tr.branch.SepCount(&tr.cfg, rootBuf); got < 1 {
				t.Fatalf("root SepCount = %d, want >= 1", got)
			}
			var kb []byte
			sep0, err := tr.branch.SepAt(&tr.cfg, rootBuf, 0, &kb)
			if err != nil || sep0.KeyExt == nil {
				t.Fatalf("root SepAt(0) = (KeyExt=%v, err=%v), want overflow separator", sep0.KeyExt, err)
			}

			leaf0ID := tr.branch.Ptr0(&tr.cfg, rootBuf)
			leaf1ID := sep0.Ptr
			if leaf0ID == leaf1ID {
				t.Fatal("expected distinct leaf0 and leaf1")
			}
			leaf0Buf := m.arenaAt(leaf0ID)
			if node.TypeOf(leaf0Buf) != lc.leaf.Type() {
				t.Fatalf("expected leaf0 type %#x, got %#x", lc.leaf.Type(), node.TypeOf(leaf0Buf))
			}
			nR := node.Groups(leaf0Buf)
			if nR < 2 {
				t.Fatalf("leaf0 Groups = %d, want >= 2", nR)
			}
			n0 := node.Count(leaf0Buf)

			// Binary-search probe 1 lands on m1; when its TailCompare parks an
			// error and returns 0 (cc <= 0), lo advances to m1+1 and probe 2
			// lands on m2.
			m1 := (nR - 1) >> 1
			m2 := (m1 + 1 + nR - 1) >> 1

			var keM1 *node.KeyExtentRef
			if err := tr.leaf.DecodeGroup(&tr.cfg, leaf0Buf, m1, &kb, func(_ []byte, _ []byte, ke *node.KeyExtentRef, _ *node.ExtentRef) {
				if ke != nil {
					cp := *ke
					keM1 = &cp
				}
			}); err != nil || keM1 == nil {
				t.Fatalf("leaf0 DecodeGroup(%d): ke=%v err=%v", m1, keM1, err)
			}
			if keM1.Page == sep0.KeyExt.Page {
				t.Fatalf("leaf0 group %d extent %d aliases root separator extent", m1, keM1.Page)
			}

			var m2RestartOff int
			ce := cfg.PageSize
			if lc.leaf.Type() == node.PageLeafInterleaved {
				m2RestartOff = int(le.Uint16(leaf0Buf[ce-4*(m2+1):]))
			} else {
				pref := int(le.Uint16(leaf0Buf[ce-2:]))
				lim := ce - 2 - pref - 8*nR
				m2RestartOff = int(le.Uint16(leaf0Buf[lim+4*m2:]))
			}

			kLeaf0, vLeaf0 := keys[0], vals[0]
			kLeaf1, vLeaf1 := keys[n0], vals[n0]

			// Step 1: Get(kLeaf0) descends into Leaf 0 and caches hintID = leaf0ID
			// with hintFencePending (which loadHintFence disarms to hintBounds == false
			// because sep0 is an overflow separator).
			rd := NewReader(cfg, lc.leaf, lc.branch, rootID, m)
			got0, ok, err := rd.Get(kLeaf0)
			if err != nil || !ok || !bytes.Equal(got0, vLeaf0) {
				t.Fatalf("initial Get(kLeaf0): ok=%v err=%v", ok, err)
			}

			// Step 2: Corrupt Group m1's 0x06 key-extent head (so binary-search
			// probe 1 on Get(kLeaf1) parks t.tcErr) AND corrupt Group m2's restart
			// header flags byte (so binary-search probe 2 returns err != nil).
			origM2Flags := leaf0Buf[m2RestartOff]
			if origM2Flags != 0x05 {
				t.Fatalf("unexpected m2 restart flags: %#x, want 0x05", origM2Flags)
			}
			m.arenaAt(keM1.Page)[0] = 0xff
			leaf0Buf[m2RestartOff] = 0xff

			// Step 3: Get(kLeaf1) must drain the speculative hint probe's parked t.tcErr
			// and succeed via authoritative descent into healthy Leaf 1!
			got1, ok, err := rd.Get(kLeaf1)
			if err != nil || !ok || !bytes.Equal(got1, vLeaf1) {
				t.Fatalf("Get(kLeaf1) after hintProbe fault: ok=%v err=%v", ok, err)
			}

			// Step 4: Subsequent Get(kLeaf0) descending authoritatively into Leaf 0
			// must surface ErrCorrupt.
			if val, ok, err := rd.Get(kLeaf0); !errors.Is(err, ErrCorrupt) || ok || val != nil {
				t.Fatalf("authoritative Get(kLeaf0) on corrupt Leaf 0: got (ok=%v, err=%v), want ErrCorrupt", ok, err)
			}

			// Subcase B (tcErr != nil && err == nil): restore Leaf 0, corrupt ONLY
			// Leaf 0's final group's 0x06 key extent so Search(kLeaf1) sees cmp==0
			// (found=true, err=nil) with parked tcErr; hintProbe must reject the
			// false hit and serve vLeaf1 from Leaf 1.
			m.arenaAt(keM1.Page)[0] = node.PageOverflowHead
			leaf0Buf[m2RestartOff] = origM2Flags
			if err := tr.leaf.Validate(&tr.cfg, leaf0Buf); err != nil {
				t.Fatalf("restored leaf0 Validate: %v", err)
			}

			var keLast *node.KeyExtentRef
			if err := tr.leaf.DecodeGroup(&tr.cfg, leaf0Buf, nR-1, &kb, func(_ []byte, _ []byte, ke *node.KeyExtentRef, _ *node.ExtentRef) {
				if ke != nil {
					cp := *ke
					keLast = &cp
				}
			}); err != nil || keLast == nil {
				t.Fatalf("leaf0 DecodeGroup(%d): ke=%v err=%v", nR-1, keLast, err)
			}
			rdB := NewReader(cfg, lc.leaf, lc.branch, rootID, m)
			if got, ok, err := rdB.Get(kLeaf0); err != nil || !ok || !bytes.Equal(got, vLeaf0) {
				t.Fatalf("rdB initial Get(kLeaf0): ok=%v err=%v", ok, err)
			}
			m.arenaAt(keLast.Page)[0] = 0xff
			if got, ok, err := rdB.Get(kLeaf1); err != nil || !ok || !bytes.Equal(got, vLeaf1) {
				t.Fatalf("rdB Get(kLeaf1) with corrupt last-group extent: got (val=%q, ok=%v, err=%v), want vLeaf1", got, ok, err)
			}
			if val, ok, err := rdB.Get(keys[n0-1]); !errors.Is(err, ErrCorrupt) || ok || val != nil {
				t.Fatalf("rdB Get(last key in Leaf 0): got (ok=%v, err=%v), want ErrCorrupt", ok, err)
			}

			// Subcase C (err != nil && tcErr == nil on fenced inline-separator tree):
			// hintBounds == true must NOT convert a structural Search error into
			// authoritative absence (absent=true).
			cfgInline := cfg
			cfgInline.InlineT = 0
			mInline := newMemPager()
			trInline := NewWriter(cfgInline, lc.leaf, lc.branch, 0, mInline, nil)
			inlineVal := bytes.Repeat([]byte{'I'}, 900)
			inIdx := 0
			if err := trInline.Load(func() ([]byte, []byte, bool, error) {
				if inIdx >= 8 {
					return nil, nil, false, nil
				}
				k := fmt.Appendf(nil, "inline/%04d", inIdx*10)
				inIdx++
				return k, inlineVal, true, nil
			}); err != nil {
				t.Fatal(err)
			}
			inRoot := trInline.Root()
			mInline.commitAll()
			inLeaf0ID := trInline.branch.Ptr0(&trInline.cfg, mInline.Unit(inRoot))
			inLeaf0Buf := mInline.arenaAt(inLeaf0ID)

			rdC := NewReader(cfgInline, lc.leaf, lc.branch, inRoot, mInline)
			if got, ok, err := rdC.Get([]byte("inline/0000")); err != nil || !ok || !bytes.Equal(got, inlineVal) {
				t.Fatalf("rdC initial Get: ok=%v err=%v", ok, err)
			}
			// Arm hintBounds via a second probe inside Leaf 0 before corrupting it.
			if _, ok, err := rdC.Get([]byte("inline/0005")); err != nil || ok {
				t.Fatalf("rdC absent probe: ok=%v err=%v", ok, err)
			}
			var inG0Off int
			if lc.leaf.Type() == node.PageLeafInterleaved {
				inG0Off = int(le.Uint16(inLeaf0Buf[ce-4:]))
			} else {
				pref := int(le.Uint16(inLeaf0Buf[ce-2:]))
				lim := ce - 2 - pref - 8*node.Groups(inLeaf0Buf)
				inG0Off = int(le.Uint16(inLeaf0Buf[lim:]))
			}
			inLeaf0Buf[inG0Off] = 0xff
			if val, ok, err := rdC.Get([]byte("inline/0005")); !errors.Is(err, ErrCorrupt) || ok || val != nil {
				t.Fatalf("rdC Get on fenced corrupt Leaf 0: got (ok=%v, err=%v), want ErrCorrupt", ok, err)
			}
		})
	}
}
