package tree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// errHiddenBuffer matches BranchBuffered.VerifyQuiescent's StructError verdict
// when a quiescent-marked 0x05 branch carries in-page messages or a sidecar link.
const errHiddenBuffer node.StructError = "type 0x5 page: quiescent branch carries buffered state"

// countingJudgePager wraps memPager and counts ReadJudged invocations so tests
// can verify exact O(SpillDepth) vs O(1) sidecar adoption copy counts.
type countingJudgePager struct {
	*memPager
	judgedTotal int
	judgedByID  map[node.UnitID]int
}

func newCountingJudgePager(mp *memPager) *countingJudgePager {
	return &countingJudgePager{
		memPager:   mp,
		judgedByID: make(map[node.UnitID]int),
	}
}

func (p *countingJudgePager) resetCounts() {
	p.judgedTotal = 0
	clear(p.judgedByID)
}

func (p *countingJudgePager) ReadJudged(dst []byte, first node.UnitID, n int) ([]byte, error) {
	p.judgedTotal++
	p.judgedByID[first]++
	return p.memPager.ReadJudged(dst, first, n)
}

func assertStructVerdict(t *testing.T, what string, err error) {
	t.Helper()
	if !errors.Is(err, node.ErrCorrupt) || !errors.Is(err, node.ErrStructure) || !errors.Is(err, ErrCorrupt) {
		t.Fatalf("%s = %v, want ErrCorrupt + node.ErrStructure", what, err)
	}
}

// buildLinkedBranchTree constructs a height-2 BranchBuffered tree with two
// leaf children ("a/0" and "m/0") and an exact chainLen-page sidecar chain
// under cfg, placing "s/<hop>" -> "side-<hop>" on each sidecar hop (0 = head)
// and "in/0" -> "in-val" in the branch's in-page buffer.
func buildLinkedBranchTree(t *testing.T, cfg node.Config, chainLen int) (*memPager, node.UnitID, []node.UnitID) {
	t.Helper()
	mp := newMemPager()
	ll, bl := node.LeafInterleaved{}, node.BranchBuffered{}
	units := cfg.FrameUnits()

	buildCfg := cfg
	if buildCfg.SpillDepth < chainLen {
		buildCfg.SpillDepth = max(chainLen, 1)
	}
	if buildCfg.InlineT <= 0 {
		buildCfg.LeafType, buildCfg.BranchType = ll.Type(), bl.Type()
		buildCfg.InlineT = buildCfg.InlineThreshold()
	}

	mkLeaf := func(k, v string) node.UnitID {
		id, b := mp.AllocRun(units)
		if ll.Build(&buildCfg, b, []node.Entry{{Key: []byte(k), Val: []byte(v)}}) != 1 {
			t.Fatalf("build leaf %s", k)
		}
		return id
	}
	left := mkLeaf("a/0", "leaf-a")
	right := mkLeaf("m/0", "leaf-m")

	root, rbuf := mp.AllocRun(units)
	if bl.Build(&buildCfg, rbuf, []node.Sep{{Key: []byte("m"), Ptr: right}}, left) != 1 {
		t.Fatal("build root branch")
	}

	var chain []node.UnitID
	if chainLen > 0 {
		chain = make([]node.UnitID, chainLen)
		// Allocate oldest-to-newest so chain[0] is head and links to chain[1] -> ... -> chain[chainLen-1].
		for i := chainLen - 1; i >= 0; i-- {
			sid, sbuf := mp.AllocRun(units)
			clear(sbuf)
			node.InitSidecar(&buildCfg, sbuf)
			// Populate sidecar i by staging a temporary branch and spilling one message into sbuf.
			tmp := make([]byte, buildCfg.PageSize)
			bl.Build(&buildCfg, tmp, nil, left)
			if !setSidecar(bl, &buildCfg, tmp, sbuf, sid) {
				t.Fatal("temp setSidecar failed")
			}
			msg := node.Msg{
				Op:  opPut,
				Key: []byte(fmt.Sprintf("s/%02d", i)),
				Val: []byte(fmt.Sprintf("side-%02d", i)),
			}
			if !appendMessage(bl, &buildCfg, tmp, msg) ||
				!spillMessage(bl, &buildCfg, tmp, sbuf, &node.Scratch{}, node.Msg{Op: opPut, Key: []byte("z"), Val: []byte("z")}) {
				t.Fatal("populate sidecar failed")
			}
			if i+1 < chainLen && !node.SetSidecarNext(sbuf, chain[i+1]) {
				t.Fatal("SetSidecarNext failed")
			}
			chain[i] = sid
		}
		// Link chain[0] onto rbuf with an empty sidecar header image, then restore chain[0]'s bytes.
		savedHead := bytes.Clone(mp.Run(chain[0], units))
		emptySide := make([]byte, buildCfg.PageSize)
		node.InitSidecar(&buildCfg, emptySide)
		if !setSidecar(bl, &buildCfg, rbuf, emptySide, chain[0]) {
			t.Fatal("root setSidecar failed")
		}
		copy(mp.Run(chain[0], units), savedHead)
	}
	if !appendMessage(bl, &buildCfg, rbuf, node.Msg{Op: opPut, Key: []byte("in/0"), Val: []byte("in-val")}) {
		t.Fatal("append in-page message")
	}
	mp.commitAll()
	return mp, root, chain
}

// TestSidecarSpillDepthBoundariesAndEarlyGetHit verifies SpillDepth enforcement
// across 0, 1, exact limit, and limit+1 on 4 KiB and 8 KiB nodes for Get
// (including an early hit on page SpillDepth-1 whose SidecarNext != 0!),
// Cursor (First/Last/SeekGE/SeekLT), Reach, ScrubRecords, Drop, DropLenient,
// Relocate, and small in-page Put shadowing the branch.
func TestSidecarSpillDepthBoundariesAndEarlyGetHit(t *testing.T) {
	for _, pageSize := range []int{4096, 8192} {
		for _, fence := range []bool{false, true} {
			for _, spillDepth := range []int{0, 1, 3} {
				// Test exact limit (when spillDepth > 0) and limit + 1.
				lengths := []int{spillDepth + 1}
				if spillDepth > 0 {
					lengths = []int{spillDepth, spillDepth + 1}
				}
				for _, chainLen := range lengths {
					name := fmt.Sprintf("page=%d/fence=%v/depth=%d/chain=%d", pageSize, fence, spillDepth, chainLen)
					t.Run(name, func(t *testing.T) {
						cfg := node.Config{
							PageSize:    pageSize,
							GroupTarget: 8,
							BufferFence: fence,
							SpillDepth:  spillDepth,
							Checksums:   true,
						}
						mp, root, chain := buildLinkedBranchTree(t, cfg, chainLen)
						valid := chainLen <= spillDepth

						// 1. Reader Get: miss walking full chain, hit on head, and hit on page SpillDepth-1!
						rd := NewReader(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, root, mp)
						if valid {
							for hop := 0; hop < chainLen; hop++ {
								k := []byte(fmt.Sprintf("s/%02d", hop))
								v, ok, err := rd.Get(k)
								if err != nil || !ok || string(v) != fmt.Sprintf("side-%02d", hop) {
									t.Fatalf("Get(%s) = (%q, %v, %v)", k, v, ok, err)
								}
							}
							v, ok, err := rd.Get([]byte("a/0"))
							if err != nil || !ok || string(v) != "leaf-a" {
								t.Fatalf("Get(a/0) = (%q, %v, %v)", v, ok, err)
							}
						} else {
							// Full chain walk (key in leaf) must fail with ErrCorrupt + ErrStructure.
							if _, _, err := rd.Get([]byte("a/0")); err == nil {
								t.Fatal("Get(a/0) succeeded on over-depth chain")
							} else {
								assertStructVerdict(t, "Get(a/0) over-depth", err)
							}
							// Early Get hit on page SpillDepth-1 (when SpillDepth >= 1) MUST ALSO fail
							// because page SpillDepth-1 carries SidecarNext != 0!
							if spillDepth >= 1 {
								earlyKey := []byte(fmt.Sprintf("s/%02d", spillDepth-1))
								if v, ok, err := rd.Get(earlyKey); err == nil {
									t.Fatalf("early Get(%s) hit on page SpillDepth-1 succeeded (%q, %v) despite non-zero SidecarNext!", earlyKey, v, ok)
								} else {
									assertStructVerdict(t, "early Get hit on SpillDepth-1", err)
								}
							}
						}

						// 2. Cursor (First, Last, SeekGE, SeekLT).
						for _, op := range []struct {
							name string
							run  func(*Cursor) bool
						}{
							{"First", func(c *Cursor) bool { return c.First() }},
							{"Last", func(c *Cursor) bool { return c.Last() }},
							{"SeekGE", func(c *Cursor) bool { return c.SeekGE([]byte("a/0")) }},
							{"SeekLT", func(c *Cursor) bool { return c.SeekLT([]byte("z")) }},
						} {
							c := NewReader(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, root, mp).Cursor()
							ok := op.run(c)
							if valid {
								if !ok || !c.Valid() || c.Err() != nil {
									t.Fatalf("Cursor.%s valid=%v ok=%v err=%v", op.name, c.Valid(), ok, c.Err())
								}
							} else {
								if ok || c.Valid() {
									t.Fatalf("Cursor.%s succeeded on over-depth chain", op.name)
								}
								assertStructVerdict(t, "Cursor."+op.name, c.Err())
							}
						}

						// 3. Reach & ScrubRecords.
						reachErr := NewReader(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, root, mp).
							Reach(func(node.UnitID, int) {}, func(node.UnitID, int) {})
						var scrubFaults []error
						scrubErr := NewReader(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, root, mp).
							ScrubRecords(
								func(node.UnitID, int) error { return nil },
								func(node.UnitID, int) {},
								func(node.UnitID, []byte) {},
								func(_ node.UnitID, ferr error) bool {
									scrubFaults = append(scrubFaults, ferr)
									return true
								},
							)
						if valid {
							if reachErr != nil || scrubErr != nil || len(scrubFaults) != 0 {
								t.Fatalf("Reach=%v Scrub=%v faults=%v", reachErr, scrubErr, scrubFaults)
							}
						} else {
							assertStructVerdict(t, "Reach over-depth", reachErr)
							if len(scrubFaults) == 0 && scrubErr == nil {
								t.Fatal("ScrubRecords missed over-depth chain")
							}
							if scrubErr != nil {
								assertStructVerdict(t, "ScrubRecords err", scrubErr)
							} else {
								assertStructVerdict(t, "ScrubRecords fault", scrubFaults[0])
							}
						}

						// 4. Small in-page Put shadowing the branch (tests 4 KiB runUnits==1 and 8 KiB runUnits==2!).
						mpPut, rootPut, _ := buildLinkedBranchTree(t, cfg, chainLen)
						wPut := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, rootPut, mpPut, nil)
						putErr := wPut.Put([]byte("tiny"), []byte("v"))
						if valid {
							if putErr != nil {
								t.Fatalf("Put valid chain: %v", putErr)
							}
						} else {
							assertStructVerdict(t, "Put shadow over-depth", putErr)
							if wPut.Poisoned() == nil {
								t.Fatal("failed Put did not poison Tree")
							}
						}

						// 5. Relocate (moving frames >= 1).
						mpRelo, rootRelo, _ := buildLinkedBranchTree(t, cfg, chainLen)
						wRelo := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, rootRelo, mpRelo, nil)
						_, _, reloErr := wRelo.Relocate(1, 1000, func(int, int, int) bool { return true })
						if valid {
							if reloErr != nil {
								t.Fatalf("Relocate valid chain: %v", reloErr)
							}
						} else {
							assertStructVerdict(t, "Relocate over-depth", reloErr)
						}

						// 6. Strict Drop & DropLenient.
						mpDrop, rootDrop, _ := buildLinkedBranchTree(t, cfg, chainLen)
						wDrop := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, rootDrop, mpDrop, nil)
						dropErr := wDrop.Drop()
						if valid {
							if dropErr != nil {
								t.Fatalf("Drop valid chain: %v", dropErr)
							}
						} else {
							assertStructVerdict(t, "Drop over-depth", dropErr)
							// DropLenient retires valid prefix sidecars once and skips the excess page!
							mpLen, rootLen, chainLenIDs := buildLinkedBranchTree(t, cfg, chainLen)
							wLen := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, rootLen, mpLen, nil)
							var skippedIDs []node.UnitID
							var skippedUnits int
							if err := wLen.DropLenient(func(id node.UnitID, u int, ferr error) {
								assertStructVerdict(t, "DropLenient fault", ferr)
								skippedIDs = append(skippedIDs, id)
								skippedUnits += u
							}); err != nil {
								t.Fatalf("DropLenient: %v", err)
							}
							if spillDepth == 0 {
								// Root branch itself fails validate/sidecar check at root or skips chain head.
								if len(skippedIDs) != 1 || skippedUnits != cfg.FrameUnits() {
									t.Fatalf("DropLenient depth=0 skipped=%v units=%d", skippedIDs, skippedUnits)
								}
							} else {
								if len(skippedIDs) != 1 || skippedIDs[0] != chainLenIDs[spillDepth] || skippedUnits != cfg.FrameUnits() {
									t.Fatalf("DropLenient skipped=%v units=%d, want [%d] units=%d",
										skippedIDs, skippedUnits, chainLenIDs[spillDepth], cfg.FrameUnits())
								}
								for i := 0; i < spillDepth; i++ {
									if mpLen.retired[chainLenIDs[i]] != 1 {
										t.Fatalf("prefix sidecar %d retired %d times, want 1", chainLenIDs[i], mpLen.retired[chainLenIDs[i]])
									}
								}
								if mpLen.retired[chainLenIDs[spillDepth]] != 0 {
									t.Fatalf("excess sidecar %d was retired!", chainLenIDs[spillDepth])
								}
							}
						}
						_ = chain
					})
				}
			}
		}
	}
}

// TestSidecarPairwiseAndOwnerOverlapMatrix exercises exact-ID and partial
// multi-unit (8 KiB, runUnits == 2) overlaps between sidecar frames and between
// a sidecar frame and its owning branch across Get (full walk + early hit),
// Cursor, ScrubRecords, ReachRecords, Drop, DropLenient, Relocate (both cold
// branch and already batch-writable branch), and 4 KiB / 8 KiB small in-page Put.
func TestSidecarPairwiseAndOwnerOverlapMatrix(t *testing.T) {
	type overlapKind string
	const (
		kindSelfCycle       overlapKind = "self-cycle"
		kindHeadCycle       overlapKind = "tail-to-head-cycle"
		kindPartialSidecar  overlapKind = "partial-sidecar-overlap"
		kindExactOwner      overlapKind = "exact-owner-overlap"
		kindPartialOwnerFwd overlapKind = "partial-owner-plus-1"
		kindPartialOwnerBwd overlapKind = "partial-owner-minus-1"
	)

	for _, pageSize := range []int{4096, 8192} {
		units := pageSize / node.UnitSize
		kinds := []overlapKind{kindSelfCycle, kindHeadCycle, kindExactOwner}
		if units == 2 {
			kinds = append(kinds, kindPartialSidecar, kindPartialOwnerFwd, kindPartialOwnerBwd)
		}
		for _, kind := range kinds {
			t.Run(fmt.Sprintf("page=%d/%s", pageSize, kind), func(t *testing.T) {
				cfg := node.Config{
					PageSize:    pageSize,
					GroupTarget: 8,
					SpillDepth:  4,
					BufferFence: true,
				}
				cfg.LeafType = (node.LeafInterleaved{}).Type()
				cfg.BranchType = (node.BranchBuffered{}).Type()
				cfg.InlineT = cfg.InlineThreshold()

				buildCase := func() (*memPager, node.UnitID, node.UnitID) {
					mp := newMemPager()
					ll, bl := node.LeafInterleaved{}, node.BranchBuffered{}
					mkLeaf := func(k string) node.UnitID {
						id, b := mp.AllocRun(units)
						if ll.Build(&cfg, b, []node.Entry{{Key: []byte(k), Val: []byte("v")}}) != 1 {
							t.Fatal("build leaf")
						}
						return id
					}
					left, right := mkLeaf("a/0"), mkLeaf("m/0")

					// Allocate storage slab large enough to carve overlapping 2-unit runs when needed.
					slabStart, _ := mp.AllocRun(units * 4)
					var root, s0, s1 node.UnitID
					switch kind {
					case kindPartialOwnerBwd:
						// s1 at slabStart [slabStart, slabStart+2), root at slabStart+1 [slabStart+1, slabStart+3).
						root = slabStart + 1
						s0, _ = mp.AllocRun(units)
						s1 = slabStart
					case kindPartialOwnerFwd:
						// root at slabStart [slabStart, slabStart+2), s1 at slabStart+1 [slabStart+1, slabStart+3).
						root = slabStart
						s0, _ = mp.AllocRun(units)
						s1 = slabStart + 1
					case kindPartialSidecar:
						// root separate; s0 at slabStart [slabStart, slabStart+2), s1 at slabStart+1 [slabStart+1, slabStart+3).
						root, _ = mp.AllocRun(units)
						s0 = slabStart
						s1 = slabStart + 1
					default:
						root, _ = mp.AllocRun(units)
						s0, _ = mp.AllocRun(units)
						s1, _ = mp.AllocRun(units)
					}

					// Allow Run/Frame reads at carved offsets inside slabStart by clearing allocEnd bounds on the slab.
					for u := slabStart; u < slabStart+node.UnitID(units*4); u++ {
						delete(mp.allocEnd, u)
					}

					// Initialize s1 first (when s1 overlaps root or s0, initialize in order so head headers remain valid).
					s0Buf := mp.slice(s0, units)
					clear(s0Buf)
					node.InitSidecar(&cfg, s0Buf)
					// Put key "s/00" on s0 so early-Get-hit can hit on s0!
					tmp := make([]byte, pageSize)
					bl.Build(&cfg, tmp, nil, left)
					if !setSidecar(bl, &cfg, tmp, s0Buf, s0) ||
						!appendMessage(bl, &cfg, tmp, node.Msg{Op: opPut, Key: []byte("s/00"), Val: []byte("hit-0")}) ||
						!spillMessage(bl, &cfg, tmp, s0Buf, &node.Scratch{}, node.Msg{Op: opPut, Key: []byte("z"), Val: []byte("z")}) {
						t.Fatal("populate s0")
					}
					savedS0 := bytes.Clone(s0Buf)

					rbuf := mp.slice(root, units)
					clear(rbuf)
					if bl.Build(&cfg, rbuf, []node.Sep{{Key: []byte("m"), Ptr: right}}, left) != 1 {
						t.Fatal("build root")
					}
					emptySide := make([]byte, pageSize)
					node.InitSidecar(&cfg, emptySide)
					if !setSidecar(bl, &cfg, rbuf, emptySide, s0) {
						t.Fatal("link s0")
					}
					if !appendMessage(bl, &cfg, rbuf, node.Msg{Op: opPut, Key: []byte("in/0"), Val: []byte("in-v")}) {
						t.Fatal("append in-page")
					}
					copy(s0Buf, savedS0)

					switch kind {
					case kindSelfCycle:
						node.SetSidecarNext(s0Buf, s0)
					case kindHeadCycle:
						s1Buf := mp.slice(s1, units)
						clear(s1Buf)
						node.InitSidecar(&cfg, s1Buf)
						node.SetSidecarNext(s0Buf, s1)
						node.SetSidecarNext(s1Buf, s0)
					case kindExactOwner:
						node.SetSidecarNext(s0Buf, root)
					case kindPartialSidecar, kindPartialOwnerFwd, kindPartialOwnerBwd:
						// Notice: checkChainHop rejects overlapping UnitIDs BEFORE reading s1!
						node.SetSidecarNext(s0Buf, s1)
					}
					mp.commitAll()
					return mp, root, s0
				}

				// 1. Reader Get: miss AND early Get hit on s0!
				mp, root, _ := buildCase()
				rd := NewReader(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, root, mp)
				if _, _, err := rd.Get([]byte("a/0")); err == nil {
					t.Fatal("Get(a/0) succeeded on overlapping chain")
				} else {
					assertStructVerdict(t, "Get(a/0) overlap", err)
				}
				if kind != kindHeadCycle {
					// On kind != kindHeadCycle, s0's immediate SidecarNext overlaps s0 or root!
					// Early Get("s/00") hitting on s0 MUST still reject!
					if _, _, err := rd.Get([]byte("s/00")); err == nil {
						t.Fatal("early Get(s/00) hit succeeded despite overlapping SidecarNext!")
					} else {
						assertStructVerdict(t, "early Get(s/00) overlap", err)
					}
				}

				// 2. Cursor.
				c := NewReader(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, root, mp).Cursor()
				if c.First() || c.Valid() {
					t.Fatal("Cursor.First succeeded on overlapping chain")
				}
				assertStructVerdict(t, "Cursor.First overlap", c.Err())

				// 3. Reach (SweepLeaked) & ScrubRecords.
				assertStructVerdict(t, "Reach overlap",
					NewReader(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, root, mp).
						Reach(func(node.UnitID, int) {}, func(node.UnitID, int) {}))

				var scrubFaults []error
				_ = NewReader(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, root, mp).
					ScrubRecords(
						func(node.UnitID, int) error { return nil },
						func(node.UnitID, int) {},
						func(node.UnitID, []byte) {},
						func(_ node.UnitID, ferr error) bool {
							scrubFaults = append(scrubFaults, ferr)
							return true
						},
					)
				if len(scrubFaults) != 1 {
					t.Fatalf("ScrubRecords faults = %v, want 1", scrubFaults)
				}
				assertStructVerdict(t, "ScrubRecords overlap", scrubFaults[0])

				// 4. Small in-page Put shadowing branch (4 KiB and 8 KiB!).
				mpP, rootP, _ := buildCase()
				wP := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, rootP, mpP, nil)
				assertStructVerdict(t, "Put overlap", wP.Put([]byte("tiny"), []byte("x")))

				// 5. Relocate (cold branch AND already batch-writable branch with inherited rotted/overlapping tail!).
				mpR, rootR, _ := buildCase()
				wR := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, rootR, mpR, nil)
				_, _, rerr := wR.Relocate(1, 1000, func(int, int, int) bool { return true })
				assertStructVerdict(t, "Relocate overlap", rerr)

				// 6. Strict Drop & DropLenient (0 unretired units reported for already-walked overlap, no double retirement!).
				mpD, rootD, _ := buildCase()
				wD := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, rootD, mpD, nil)
				assertStructVerdict(t, "Drop overlap", wD.Drop())

				mpL, rootL, _ := buildCase()
				wL := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, rootL, mpL, nil)
				var skipCount, skipUnits int
				if err := wL.DropLenient(func(_ node.UnitID, u int, ferr error) {
					assertStructVerdict(t, "DropLenient overlap", ferr)
					skipCount++
					skipUnits += u
				}); err != nil {
					t.Fatalf("DropLenient: %v", err)
				}
				if skipCount != 1 || skipUnits != 0 {
					t.Fatalf("DropLenient skipCount=%d skipUnits=%d, want (1, 0)", skipCount, skipUnits)
				}
				for uid, cnt := range mpL.retired {
					if cnt > 1 {
						t.Fatalf("DropLenient double-retired unit %d (%d times)!", uid, cnt)
					}
				}
			})
		}
	}

	// Also verify Relocate when the branch AND head sidecar are ALREADY batch-writable,
	// while an unmoved inherited tail sidecar below the relocation window rotted after adoption!
	t.Run("relocate-already-writable-branch-verifies-inherited-tail", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 8, SpillDepth: 4, Checksums: true}
		mp, root, chain := buildLinkedBranchTree(t, cfg, 2) // chain[0] -> chain[1]
		w := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, root, mp, nil)
		// Small in-page Put shadows root (making w.Root() batch-writable) while keeping
		// inherited committed chain[0] -> chain[1] linked unchanged!
		if err := w.Put([]byte("tiny"), []byte("1")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		curHead, has := sidecar(node.BranchBuffered{}, &w.cfg, mp.Run(w.Root(), 1))
		if !has || curHead != chain[0] || mp.Writable(w.Root(), 1) == nil || mp.Writable(chain[0], 1) != nil {
			t.Fatalf("expected batch-writable root linking committed chain[0]=%d (got head=%d)", chain[0], curHead)
		}
		// Relocate ONLY chain[0] while unmoved inherited chain[1] rotted after root shadow!
		mp.judgeErr = map[node.UnitID]error{chain[1]: fmt.Errorf("%w: post-open tail rot", node.ErrDigest)}
		_, _, err := w.RelocateRange(chain[0], chain[0]+1, 100, func(int, int, int) bool { return true }, nil)
		if !errors.Is(err, node.ErrCorrupt) || !errors.Is(err, node.ErrDigest) {
			t.Fatalf("RelocateRange with rotted unmoved tail on writable branch = %v, want ErrDigest", err)
		}
	})
}

// TestBatchWritableSidecarPrependLinearJudgedCopies proves via countingJudgePager
// that prepending d sidecars within one write batch incurs 0 ReadJudged copies on
// already-writable batch sidecars (eliminating O(d^2) re-copies/re-validations),
// while adopting/prepending onto an inherited committed chain of k sidecars
// re-judges all k committed frames (and catches post-shadow rot on any tail frame).
func TestBatchWritableSidecarPrependLinearJudgedCopies(t *testing.T) {
	const d = 12
	cfg := node.Config{PageSize: 4096, GroupTarget: 8, SpillDepth: d, Checksums: true}
	mp := newMemPager()
	spy := newCountingJudgePager(mp)
	ll, bl := node.LeafInterleaved{}, node.BranchBuffered{}

	tr := NewWriter(cfg, ll, bl, 0, spy, nil)
	// Seed enough keys to split into a buffered branch root.
	for i := 0; i < 40; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("seed/%04d", i)), bytes.Repeat([]byte{'s'}, 200)); err != nil {
			t.Fatal(err)
		}
	}
	if node.TypeOf(mp.Run(tr.Root(), 1)) != bl.Type() {
		t.Fatal("expected buffered branch root")
	}
	spy.resetCounts()

	// Drive writes that fill d batch-writable sidecars on the already-writable root
	// without committing in between!
	payload := bytes.Repeat([]byte{'p'}, 1700)
	maxChain := 0
	for i := 0; i < 80; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("b/%04d", i)), payload); err != nil {
			t.Fatal(err)
		}
		ch := chainOf(t, tr, mp.Run(tr.Root(), 1))
		if len(ch) > maxChain {
			maxChain = len(ch)
		}
		if maxChain == d {
			break
		}
	}
	if maxChain != d {
		t.Fatalf("reached chain depth %d, want %d", maxChain, d)
	}
	if spy.judgedTotal != 0 {
		t.Fatalf("batch-writable sidecar prepends called ReadJudged %d times, want 0 (not O(d^2))!", spy.judgedTotal)
	}

	// Commit the d-deep chain, lower chain to d-2 via a fresh fixture of k=5 committed sidecars,
	// and verify a new writer adopting + prepending onto the committed chain DOES call ReadJudged
	// on every committed sidecar!
	const k = 5
	mp2, root2, committedChain := buildLinkedBranchTree(t, cfg, k)
	spy2 := newCountingJudgePager(mp2)
	tr2 := NewWriter(cfg, ll, bl, root2, spy2, nil)
	// Small Put shadows root2 -> adoptBranchChain must ReadJudged all k committed sidecars once.
	if err := tr2.Put([]byte("small"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	for _, sid := range committedChain {
		if spy2.judgedByID[sid] != 1 {
			t.Fatalf("committed sidecar %d ReadJudged count = %d, want 1", sid, spy2.judgedByID[sid])
		}
	}

	// Now prepend 4 more batch-writable sidecars onto that inherited chain in the SAME batch:
	// the newly prepended batch-writable sidecars must have 0 ReadJudged calls!
	beforeBatchPrepends := make(map[node.UnitID]bool, len(committedChain))
	for _, sid := range committedChain {
		beforeBatchPrepends[sid] = true
	}
	spy2.resetCounts()
	for i := 0; i < 30; i++ {
		if err := tr2.Put([]byte(fmt.Sprintf("more/%04d", i)), payload); err != nil {
			t.Fatal(err)
		}
		if len(chainOf(t, tr2, mp2.Run(tr2.Root(), 1))) >= k+4 {
			break
		}
	}
	curChain := chainOf(t, tr2, mp2.Run(tr2.Root(), 1))
	if len(curChain) < k+4 {
		t.Fatalf("chain len = %d, want >= %d", len(curChain), k+4)
	}
	for _, sid := range curChain {
		if !beforeBatchPrepends[sid] && spy2.judgedByID[sid] != 0 {
			t.Fatalf("batch-writable prepended sidecar %d was ReadJudged %d times, want 0!", sid, spy2.judgedByID[sid])
		}
	}
}

// TestQuiescentBranchRejectsHiddenMessagesAndSidecars verifies that a 0x05
// branch with flagSubtreeBuffered cleared (0) yet carrying an in-page message
// or a linked sidecar is rejected in O(1) with ErrCorrupt + node.ErrStructure
// across Get, Cursor (First/Last/SeekGE/SeekLT), and sub-branch mergeCursor.pushLevel,
// without caching quiescent = true on the reader.
func TestQuiescentBranchRejectsHiddenMessagesAndSidecars(t *testing.T) {
	for _, hiddenKind := range []string{"in-page-msg", "linked-sidecar"} {
		for _, level := range []string{"root", "sub-branch"} {
			t.Run(level+"/"+hiddenKind, func(t *testing.T) {
				cfg := node.Config{PageSize: 4096, GroupTarget: 8, SpillDepth: 2, BufferFence: true}
				ll, bl := node.LeafInterleaved{}, node.BranchBuffered{}
				cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
				cfg.InlineT = cfg.InlineThreshold()

				mp := newMemPager()
				mkLeaf := func(k, v string) node.UnitID {
					id, b := mp.AllocRun(1)
					if ll.Build(&cfg, b, []node.Entry{{Key: []byte(k), Val: []byte(v)}}) != 1 {
						t.Fatal("build leaf")
					}
					return id
				}
				injectHidden := func(b []byte) {
					if hiddenKind == "in-page-msg" {
						if !appendMessage(bl, &cfg, b, node.Msg{Op: opPut, Key: []byte("a/hidden"), Val: []byte("stolen")}) {
							t.Fatal("append hidden message")
						}
					} else {
						sid, sbuf := mp.AllocRun(1)
						node.InitSidecar(&cfg, sbuf)
						if !setSidecar(bl, &cfg, b, sbuf, sid) {
							t.Fatal("link hidden sidecar")
						}
					}
					// Illegally clear flagSubtreeBuffered while leaving the buffered state intact!
					node.SetSubtreeBuffered(b, false)
				}

				var root node.UnitID
				if level == "root" {
					root, _ = mp.AllocRun(1)
					rbuf := mp.Run(root, 1)
					if bl.Build(&cfg, rbuf, []node.Sep{{Key: []byte("m"), Ptr: mkLeaf("m/0", "vm")}}, mkLeaf("a/0", "va")) != 1 {
						t.Fatal("build root")
					}
					injectHidden(rbuf)
				} else {
					c0, c0Buf := mp.AllocRun(1)
					if bl.Build(&cfg, c0Buf, []node.Sep{{Key: []byte("d"), Ptr: mkLeaf("d/0", "vd")}}, mkLeaf("a/0", "va")) != 1 {
						t.Fatal("build c0")
					}
					injectHidden(c0Buf)

					c1, c1Buf := mp.AllocRun(1)
					if bl.Build(&cfg, c1Buf, []node.Sep{{Key: []byte("t"), Ptr: mkLeaf("t/0", "vt")}}, mkLeaf("m/0", "vm")) != 1 {
						t.Fatal("build c1")
					}
					injectHidden(c1Buf)

					root, _ = mp.AllocRun(1)
					rbuf := mp.Run(root, 1)
					if bl.Build(&cfg, rbuf, []node.Sep{{Key: []byte("m"), Ptr: c1}}, c0) != 1 {
						t.Fatal("build active root")
					}
					// Keep root legitimately SubtreeBuffered == true so reads enter getBuffered
					// and cursors attach mergeCursor, exercising depth > 0 and mergeCursor.pushLevel!
					if !appendMessage(bl, &cfg, rbuf, node.Msg{Op: opPut, Key: []byte("root/msg"), Val: []byte("rv")}) {
						t.Fatal("append root msg")
					}
				}
				mp.commitAll()

				// 1. Reader Get twice (second Get verifies rd.quiescent was NOT cached as true!).
				rd := NewReader(cfg, ll, bl, root, mp)
				for attempt := 1; attempt <= 2; attempt++ {
					_, _, err := rd.Get([]byte("a/0"))
					assertStructVerdict(t, fmt.Sprintf("Get #%d", attempt), err)
					if !errors.Is(err, errHiddenBuffer) {
						t.Fatalf("Get #%d err = %v, want errHiddenBuffer", attempt, err)
					}
					if rd.quiescent {
						t.Fatalf("Get #%d cached rd.quiescent = true on corrupt branch!", attempt)
					}
				}

				// 2. Cursor First, Last, SeekGE, SeekLT (plus second cursor on same reader!).
				for _, op := range []struct {
					name string
					run  func(*Cursor) bool
				}{
					{"First", func(c *Cursor) bool { return c.First() }},
					{"Last", func(c *Cursor) bool { return c.Last() }},
					{"SeekGE", func(c *Cursor) bool { return c.SeekGE([]byte("a/0")) }},
					{"SeekLT", func(c *Cursor) bool { return c.SeekLT([]byte("d/9")) }},
				} {
					rdC := NewReader(cfg, ll, bl, root, mp)
					for attempt := 1; attempt <= 2; attempt++ {
						c := rdC.Cursor()
						if op.run(c) || c.Valid() {
							t.Fatalf("Cursor.%s #%d succeeded on hidden buffer!", op.name, attempt)
						}
						assertStructVerdict(t, fmt.Sprintf("Cursor.%s #%d", op.name, attempt), c.Err())
						if !errors.Is(c.Err(), errHiddenBuffer) {
							t.Fatalf("Cursor.%s #%d err = %v, want errHiddenBuffer", op.name, attempt, c.Err())
						}
						if rdC.quiescent {
							t.Fatalf("Cursor.%s #%d cached rdC.quiescent = true!", op.name, attempt)
						}
					}
				}
			})
		}
	}
}

// TestUnaryRootCollapseDeleteAndDeleteRange Parity exercises multi-level unary
// root unwrapping and corrupt-promoted-child rejection across BOTH Delete
// (removeEmpty) and DeleteRange: multi-level collapse, null Ptr0 (before
// retiring wrapper), cycle, foreign type, digest error, corrupt leaf layout,
// corrupt branch layout, and rotted/over-depth sidecar tail on promoted branch.
func TestUnaryRootCollapseDeleteAndDeleteRange(t *testing.T) {
	// 1. Healthy multi-level unary root collapse (depth 3 -> leaf and depth 3 -> branch) via Delete and DeleteRange.
	for _, useRange := range []bool{false, true} {
		for _, buffered := range []bool{false, true} {
			t.Run(fmt.Sprintf("healthy-multilevel/range=%v/buffered=%v", useRange, buffered), func(t *testing.T) {
				cfg := node.Config{PageSize: 4096, GroupTarget: 8, SpillDepth: 2, Checksums: true}
				mp := newMemPager()
				ll := node.LeafInterleaved{}
				var bl Branch = node.BranchSegregated{}
				if buffered {
					bl = node.BranchBuffered{}
				}
				cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
				cfg.InlineT = cfg.InlineThreshold()

				// Build R -> { U1 (0 seps) -> L_keep("a"), U2 (0 seps) -> L_del("z") }.
				lKeep, bKeep := mp.AllocRun(1)
				ll.Build(&cfg, bKeep, []node.Entry{{Key: []byte("a"), Val: []byte("va")}})
				lDel, bDel := mp.AllocRun(1)
				ll.Build(&cfg, bDel, []node.Entry{{Key: []byte("z"), Val: []byte("vz")}})

				u1, bu1 := mp.AllocRun(1)
				bl.Build(&cfg, bu1, nil, lKeep)
				u2, bu2 := mp.AllocRun(1)
				bl.Build(&cfg, bu2, nil, lDel)

				root, broot := mp.AllocRun(1)
				bl.Build(&cfg, broot, []node.Sep{{Key: []byte("m"), Ptr: u2}}, u1)
				mp.commitAll()

				tr := NewWriter(cfg, ll, bl, root, mp, nil)
				genBefore := tr.structGen
				if useRange {
					if err := tr.DeleteRange([]byte("m"), nil); err != nil {
						t.Fatalf("DeleteRange: %v", err)
					}
				} else {
					ok, err := tr.Delete([]byte("z"))
					if err != nil || !ok {
						t.Fatalf("Delete(z) = (%v, %v)", ok, err)
					}
					if buffered {
						// Force drain of buffered delete message via an oversized Put+Delete on "zz"!
						big := bytes.Repeat([]byte{'B'}, 5000)
						if err := tr.Put([]byte("zz"), big); err != nil {
							t.Fatal(err)
						}
						if ok, err := tr.Delete([]byte("zz")); err != nil || !ok {
							t.Fatalf("Delete(zz) = (%v, %v)", ok, err)
						}
					}
				}
				if !buffered && tr.Root() != lKeep {
					t.Fatalf("Root() = %d, want multi-level collapse to leaf %d", tr.Root(), lKeep)
				}
				if node.TypeOf(mp.Run(tr.Root(), 1)) != ll.Type() {
					t.Fatalf("Root() page %d type = %#x, want leaf %#x", tr.Root(), node.TypeOf(mp.Run(tr.Root(), 1)), ll.Type())
				}
				if tr.structGen <= genBefore {
					t.Fatalf("structGen did not advance across unary root collapse: %d -> %d", genBefore, tr.structGen)
				}
				if mp.retired[u1] != 1 {
					t.Fatalf("unary child u1 retired %d times, want 1", mp.retired[u1])
				}
				v, ok, err := tr.Get([]byte("a"))
				if err != nil || !ok || string(v) != "va" {
					t.Fatalf("Get(a) = (%q, %v, %v)", v, ok, err)
				}
			})
		}
	}

	// 2. Corrupt promoted root shapes across BOTH Delete (removeEmpty) and DeleteRange.
	faults := []string{
		"null-ptr0-on-promoted-unary",
		"self-cycle-on-promoted-unary",
		"foreign-type",
		"digest-mismatch",
		"corrupt-promoted-leaf",
		"corrupt-promoted-branch",
		"corrupt-promoted-branch-bad-msg-op",
		"rotted-promoted-sidecar-tail",
	}
	for _, useRange := range []bool{false, true} {
		for _, unbufferedDelete := range []bool{false, true} {
			if unbufferedDelete && useRange {
				continue
			}
			for _, fault := range faults {
				if unbufferedDelete && (fault == "corrupt-promoted-branch-bad-msg-op" || fault == "rotted-promoted-sidecar-tail") {
					continue
				}
				t.Run(fmt.Sprintf("fault/range=%v/unbufDel=%v/%s", useRange, unbufferedDelete, fault), func(t *testing.T) {
					cfg := node.Config{PageSize: 4096, GroupTarget: 8, SpillDepth: 2, Checksums: true}
					mp := newMemPager()
					ll := node.LeafInterleaved{}
					var bl Branch = node.BranchBuffered{}
					if unbufferedDelete {
						bl = node.BranchSegregated{}
					}
					cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
					cfg.InlineT = cfg.InlineThreshold()

					lKeep, bKeep := mp.AllocRun(1)
					ll.Build(&cfg, bKeep, []node.Entry{{Key: []byte("a"), Val: []byte("va")}})
					lKeep2, bKeep2 := mp.AllocRun(1)
					ll.Build(&cfg, bKeep2, []node.Entry{{Key: []byte("b"), Val: []byte("vb")}})
					lDel, bDel := mp.AllocRun(1)
					ll.Build(&cfg, bDel, []node.Entry{{Key: []byte("z"), Val: []byte("vz")}})

					var leftTarget node.UnitID
					var expectUnretired node.UnitID
					switch fault {
					case "null-ptr0-on-promoted-unary":
						u1, bu1 := mp.AllocRun(1)
						bl.Build(&cfg, bu1, nil, 0) // Ptr0 == 0!
						leftTarget = u1
						expectUnretired = u1
					case "self-cycle-on-promoted-unary":
						u1, bu1 := mp.AllocRun(1)
						bl.Build(&cfg, bu1, nil, u1) // Ptr0 == u1!
						leftTarget = u1
						expectUnretired = u1
					case "foreign-type":
						u1, bu1 := mp.AllocRun(1)
						bl.Build(&cfg, bu1, nil, lKeep)
						bu1[0] = 0x7e
						leftTarget = u1
						expectUnretired = u1
					case "digest-mismatch":
						leftTarget = lKeep
						mp.judgeErr = map[node.UnitID]error{lKeep: fmt.Errorf("%w: injected", node.ErrDigest)}
					case "corrupt-promoted-leaf":
						// Corrupt restart count on lKeep!
						bKeep[4], bKeep[5] = 0xff, 0xff
						leftTarget = lKeep
					case "corrupt-promoted-branch":
						u1, bu1 := mp.AllocRun(1)
						bl.Build(&cfg, bu1, []node.Sep{{Key: []byte("b"), Ptr: lKeep2}}, lKeep)
						// Corrupt DataEnd to 0!
						bu1[6], bu1[7] = 0, 0
						leftTarget = u1
					case "corrupt-promoted-branch-bad-msg-op":
						bb := bl.(node.BranchBuffered)
						u1, bu1 := mp.AllocRun(1)
						bb.Build(&cfg, bu1, []node.Sep{{Key: []byte("b"), Ptr: lKeep2}}, lKeep)
						markerKey := []byte("msg-marker-key")
						if !appendMessage(bb, &cfg, bu1, node.Msg{Op: opPut, Key: markerKey, Val: []byte("v")}) {
							t.Fatal("append msg on promoted branch")
						}
						idx := bytes.Index(bu1, markerKey)
						if idx < 5 {
							t.Fatal("markerKey not found in promoted branch")
						}
						// Message layout places Op 5 bytes before Key (Op[1] + KLen[2] + VLen[2] + Key).
						if bu1[idx-5] != opPut {
							t.Fatalf("unexpected op byte %#x at idx-5", bu1[idx-5])
						}
						bu1[idx-5] = 0x77 // unknown message op caught ONLY by validateBranch!
						leftTarget = u1
					case "rotted-promoted-sidecar-tail":
						bb := bl.(node.BranchBuffered)
						u1, bu1 := mp.AllocRun(1)
						bb.Build(&cfg, bu1, []node.Sep{{Key: []byte("b"), Ptr: lKeep2}}, lKeep)
						s0, sb0 := mp.AllocRun(1)
						s1, sb1 := mp.AllocRun(1)
						node.InitSidecar(&cfg, sb0)
						node.InitSidecar(&cfg, sb1)
						if !setSidecar(bb, &cfg, bu1, sb0, s0) {
							t.Fatal("link s0")
						}
						node.SetSidecarNext(sb0, s1)
						// Corrupt s1's reserved header byte!
						sb1[3] = 0x99
						leftTarget = u1
					}

					root, broot := mp.AllocRun(1)
					bl.Build(&cfg, broot, []node.Sep{{Key: []byte("m"), Ptr: lDel}}, leftTarget)
					mp.commitAll()

					tr := NewWriter(cfg, ll, bl, root, mp, nil)
					var opErr error
					if useRange {
						opErr = tr.DeleteRange([]byte("m"), nil)
					} else if unbufferedDelete {
						// Direct delPlain -> removeEmpty -> collapseUnaryRoot with zero follow-up Put!
						_, opErr = tr.Delete([]byte("z"))
					} else {
						// On BranchBuffered, delBuffered enqueues opDel("z"), and an oversized Put("zz", 5000B)
						// drains opDel("z") into lDel -> applyMsgAtLeaf -> removeEmpty -> collapseUnaryRoot!
						if _, err := tr.Delete([]byte("z")); err != nil {
							opErr = err
						} else {
							opErr = tr.Put([]byte("zz"), bytes.Repeat([]byte{'X'}, 5000))
						}
					}
					if fault == "digest-mismatch" {
						if !errors.Is(opErr, node.ErrCorrupt) || !errors.Is(opErr, node.ErrDigest) {
							t.Fatalf("err = %v, want ErrCorrupt + ErrDigest", opErr)
						}
					} else {
						assertStructVerdict(t, fault, opErr)
					}
					if tr.Poisoned() == nil {
						t.Fatalf("%s did not poison Tree", fault)
					}
					if expectUnretired != 0 && mp.retired[expectUnretired] != 0 {
						t.Fatalf("%s retired corrupt promoted page %d (%d times) before validating it!",
							fault, expectUnretired, mp.retired[expectUnretired])
					}
				})
			}
		}
	}

	// Direct unbuffered Delete("z") null-Ptr0 check: root wrapper itself has Ptr0 == 0 when right child empties!
	t.Run("unbuffered-delete-null-ptr0-on-root-wrapper", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 8}
		mp := newMemPager()
		ll, bl := node.LeafInterleaved{}, node.BranchPlain{}
		lDel, bDel := mp.AllocRun(1)
		ll.Build(&cfg, bDel, []node.Entry{{Key: []byte("z"), Val: []byte("vz")}})
		root, broot := mp.AllocRun(1)
		bl.Build(&cfg, broot, []node.Sep{{Key: []byte("m"), Ptr: lDel}}, 0) // Ptr0 == 0!
		mp.commitAll()

		tr := NewWriter(cfg, ll, bl, root, mp, nil)
		_, err := tr.Delete([]byte("z"))
		assertStructVerdict(t, "Delete null Ptr0", err)
		if tr.Poisoned() == nil {
			t.Fatal("Tree not poisoned on null Ptr0")
		}
		if tr.Root() == 0 {
			t.Fatal("null Ptr0 installed Root() == 0 instead of aborting before unwrap!")
		}
	})
}

// TestDeleteRangeEmptyStartPreservesCursorsAndZeroAllocs verifies that
// DeleteRange(nil, []byte{}), DeleteRange([]byte{}, []byte{}),
// DeleteRange([]byte("m"), []byte("m")), and inverted DeleteRange([]byte("z"), []byte("a"))
// preserve open cursors (Valid() == true, Err() == nil), leave Dirty() == false,
// and allocate 0 bytes, whereas DeleteRange(nil, nil) clears the tree and
// invalidates open cursors.
func TestDeleteRangeEmptyStartPreservesCursorsAndZeroAllocs(t *testing.T) {
	for _, lc := range allTreeLayouts() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 8, SpillDepth: 2, BufferFence: true}
			mp := newMemPager()
			seed := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
			// Include the empty key "" as well as ordinary keys so DeleteRange(nil, []byte{})
			// proves "" is NOT deleted by half-open [nil, "")!
			if err := seed.Put([]byte{}, []byte("empty-key-val")); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 120; i++ {
				if err := seed.Put([]byte(fmt.Sprintf("k/%04d", i)), []byte(fmt.Sprintf("v/%04d", i))); err != nil {
					t.Fatal(err)
				}
			}
			root := seed.Root()
			mp.commitAll()

			tr := NewWriter(cfg, lc.leaf, lc.branch, root, mp, nil)
			cur := tr.Cursor()
			if !cur.SeekGE([]byte("k/0010")) || !cur.Valid() || string(cur.Key()) != "k/0010" {
				t.Fatalf("initial SeekGE failed: valid=%v err=%v", cur.Valid(), cur.Err())
			}
			nextBefore := mp.next

			emptyRanges := []struct {
				name   string
				lo, hi []byte
			}{
				{"nil-to-empty", nil, []byte{}},
				{"empty-to-empty", []byte{}, []byte{}},
				{"equal-m", []byte("m"), []byte("m")},
				{"inverted", []byte("z"), []byte("a")},
			}
			for _, er := range emptyRanges {
				allocs := testing.AllocsPerRun(20, func() {
					if err := tr.DeleteRange(er.lo, er.hi); err != nil {
						t.Fatal(err)
					}
				})
				if allocs != 0 {
					t.Fatalf("%s allocated %v allocs/op, want 0", er.name, allocs)
				}
				if tr.Dirty() {
					t.Fatalf("%s marked tree Dirty()", er.name)
				}
				if mp.next != nextBefore {
					t.Fatalf("%s allocated %d units", er.name, mp.next-nextBefore)
				}
				if !cur.Valid() || cur.Err() != nil || string(cur.Key()) != "k/0010" {
					t.Fatalf("after %s: cursor Valid=%v Err=%v Key=%q", er.name, cur.Valid(), cur.Err(), cur.Key())
				}
			}
			// Stepping cursor still works and "" is still intact!
			if !cur.Next() || string(cur.Key()) != "k/0011" {
				t.Fatalf("cursor Next after empty DeleteRanges = %q, err=%v", cur.Key(), cur.Err())
			}
			if v, ok, err := tr.Get([]byte{}); err != nil || !ok || string(v) != "empty-key-val" {
				t.Fatalf("empty key after DeleteRange(nil, \"\"): (%q, %v, %v)", v, ok, err)
			}

			// Contrast 1: DeleteRange(nil, []byte{0x00}) deletes ONLY "" and invalidates cur!
			if err := tr.DeleteRange(nil, []byte{0x00}); err != nil {
				t.Fatal(err)
			}
			if !tr.Dirty() {
				t.Fatal("DeleteRange(nil, \\x00) did not mark Dirty()")
			}
			if cur.Valid() || !errors.Is(cur.Err(), ErrCursorInvalidated) {
				t.Fatalf("cursor after mutating DeleteRange: Valid=%v Err=%v", cur.Valid(), cur.Err())
			}
			if _, ok, err := tr.Get([]byte{}); err != nil || ok {
				t.Fatalf("empty key survived DeleteRange(nil, \\x00): ok=%v err=%v", ok, err)
			}

			// Contrast 2: DeleteRange(nil, nil) clears the entire tree and invalidates a fresh cursor!
			cur2 := tr.Cursor()
			if !cur2.First() || !cur2.Valid() {
				t.Fatal("cur2.First failed")
			}
			if err := tr.DeleteRange(nil, nil); err != nil {
				t.Fatal(err)
			}
			if tr.Root() != 0 {
				t.Fatalf("Root() after DeleteRange(nil, nil) = %d, want 0", tr.Root())
			}
			if cur2.Valid() || !errors.Is(cur2.Err(), ErrCursorInvalidated) {
				t.Fatalf("cur2 after DeleteRange(nil, nil): Valid=%v Err=%v", cur2.Valid(), cur2.Err())
			}
		})
	}
}

// replaceUint64Once replaces the first little-endian occurrence of oldVal with
// newVal inside buf, failing the test if oldVal does not appear.
func replaceUint64Once(t *testing.T, buf []byte, oldVal, newVal node.UnitID) {
	t.Helper()
	var needle [8]byte
	binary.LittleEndian.PutUint64(needle[:], uint64(oldVal))
	idx := bytes.Index(buf, needle[:])
	if idx < 0 {
		t.Fatalf("unit id %d not found in page", oldVal)
	}
	binary.LittleEndian.PutUint64(buf[idx:idx+8], uint64(newVal))
}

// TestDeleteRangeAllSevenSurvivorUnitIntervalOverlaps tests every retained unit
// interval shape in DeleteRange against t.dropSet, specifically using PARTIAL
// multi-unit overlaps (surviving.Page < retired.Page < surviving.Page + units)
// so a 1-unit head check would miss every single case:
//  1. Rebuilt boundary leaf KeyExt & ValExt
//  2. Unchanged (!removedAny) boundary leaf KeyExt & ValExt
//  3. Surviving boundary branch surv[1:] separator KeyExt
//  4. Surviving boundary branch non-recursing child node (8 KiB partial frame overlap)
//  5. Promoted-root leaf ExtentRefs (KeyExt & ValExt)
//  6. Promoted-root branch Children (8 KiB partial frame overlap)
//  7. Promoted-root branch SepExtentRefs
func TestDeleteRangeAllSevenSurvivorUnitIntervalOverlaps(t *testing.T) {
	// Helper: allocate a multi-unit survivor extent at [base, base+units) and a
	// multi-unit retired extent at [base+units-1, base+2*units-1), sharing ONLY
	// follower unit base+units-1 (surviving.Page == base != retired.Page!).
	allocOverlappingExtents := func(mp *memPager, contentLen uint64) (survPage, retPage node.UnitID) {
		units := node.ExtentRunUnits(contentLen) // >= 3
		span := 2 * units
		base, slab := mp.AllocRun(span)
		for u := base; u < base+node.UnitID(span); u++ {
			delete(mp.allocEnd, u)
		}
		clear(slab)
		survHead := mp.slice(base, 1)
		survHead[0] = node.PageOverflowHead
		binary.LittleEndian.PutUint64(survHead[node.ExtentLenOff:], contentLen)

		retPage = base + node.UnitID(units-1) // shares only the last follower unit of survPage!
		retHead := mp.slice(retPage, 1)
		retHead[0] = node.PageOverflowHead
		binary.LittleEndian.PutUint64(retHead[node.ExtentLenOff:], contentLen)
		return base, retPage
	}

	// Shapes 1 & 2: Rebuilt boundary leaf AND unchanged (!removedAny) boundary leaf,
	// across both KeyExt and ValExt partial follower overlap!
	for _, rebuilt := range []bool{true, false} {
		for _, isKeyExt := range []bool{true, false} {
			mode := "unchanged-leaf"
			if rebuilt {
				mode = "rebuilt-leaf"
			}
			extKind := "val-ext"
			if isKeyExt {
				extKind = "key-ext"
			}
			t.Run("1-2-"+mode+"/"+extKind, func(t *testing.T) {
				cfg := node.Config{PageSize: 4096, GroupTarget: 4}
				ll, bl := node.LeafInterleaved{}, node.BranchPlain{}
				cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
				cfg.InlineT = cfg.InlineThreshold()

				mp := newMemPager()
				// 9000 bytes -> 1 head + 3 followers = 4 units!
				tailLen := uint64(9000)
				survExt, retExt := allocOverlappingExtents(mp, tailLen)

				mkEntry := func(prefix string, extPage node.UnitID) node.Entry {
					if isKeyExt {
						k := append([]byte(prefix), bytes.Repeat([]byte{'k'}, cfg.InlineT-len(prefix)+int(tailLen))...)
						return node.Entry{
							Key:    k[:cfg.InlineT],
							Val:    []byte("v"),
							KeyExt: &node.KeyExtentRef{Page: extPage, Len: uint32(cfg.InlineT + int(tailLen))},
						}
					}
					return node.Entry{
						Key:    []byte(prefix),
						ValExt: &node.ExtentRef{Page: extPage, Len: tailLen},
					}
				}

				leftID, leftBuf := mp.AllocRun(1)
				var leftEnts []node.Entry
				if rebuilt {
					// "a/keep" survives; "c/del" is in [b, z) and gets removed from leftID (rebuilding leftID)!
					leftEnts = []node.Entry{
						mkEntry("a/keep", survExt),
						{Key: []byte("c/del"), Val: []byte("gone")},
					}
				} else {
					// Only "a/keep" on leftID; range ["b", "z") overlaps child 0 ["-\inf", "m") so rangeDelete
					// recurses into leftID, removes 0 entries (!removedAny), and drops rightID wholesale!
					leftEnts = []node.Entry{mkEntry("a/keep", survExt)}
				}
				if ll.Build(&cfg, leftBuf, leftEnts) != len(leftEnts) {
					t.Fatal("build left leaf")
				}

				rightID, rightBuf := mp.AllocRun(1)
				rightEnts := []node.Entry{mkEntry("p/drop", retExt)}
				if ll.Build(&cfg, rightBuf, rightEnts) != 1 {
					t.Fatal("build right leaf")
				}

				// Add a third leaf "zz/keep" so root does NOT unary-collapse (isolating boundary check!).
				farID, farBuf := mp.AllocRun(1)
				if ll.Build(&cfg, farBuf, []node.Entry{{Key: []byte("zz/keep"), Val: []byte("ok")}}) != 1 {
					t.Fatal("build far leaf")
				}

				root, rootBuf := mp.AllocRun(1)
				seps := []node.Sep{
					{Key: []byte("m"), Ptr: rightID},
					{Key: []byte("z"), Ptr: farID},
				}
				if bl.Build(&cfg, rootBuf, seps, leftID) != 2 {
					t.Fatal("build root")
				}
				mp.commitAll()

				tr := NewWriter(cfg, ll, bl, root, mp, nil)
				err := tr.DeleteRange([]byte("b"), []byte("z"))
				assertStructVerdict(t, mode+"/"+extKind, err)
				if !strings.Contains(err.Error(), "surviving") || tr.Poisoned() == nil {
					t.Fatalf("unexpected err=%v poisoned=%v", err, tr.Poisoned())
				}
			})
		}
	}

	// Shape 3: Surviving boundary branch surv[1:] separator KeyExt partial follower overlap!
	t.Run("3-boundary-branch-surviving-sep-keyext", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 4}
		ll, bl := node.LeafInterleaved{}, node.BranchSegregated{}
		cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
		cfg.InlineT = cfg.InlineThreshold()

		mp := newMemPager()
		tailLen := uint64(9000)
		survExt, retExt := allocOverlappingExtents(mp, tailLen)

		mkLeaf := func(k string) node.UnitID {
			id, b := mp.AllocRun(1)
			if ll.Build(&cfg, b, []node.Entry{{Key: []byte(k), Val: []byte("v")}}) != 1 {
				t.Fatal("build leaf")
			}
			return id
		}
		c0 := mkLeaf("a/0")
		c1 := mkLeaf("m/0")
		c2 := mkLeaf("z/0")

		// Sep 0 ("m...") carries retExt and drops with c1; Sep 1 ("z...") carries survExt and survives as surv[1]!
		sep0Key := append([]byte("m/"), bytes.Repeat([]byte{'x'}, cfg.InlineT-2)...)
		sep1Key := append([]byte("z/"), bytes.Repeat([]byte{'y'}, cfg.InlineT-2)...)
		root, rootBuf := mp.AllocRun(1)
		seps := []node.Sep{
			{Key: sep0Key, KeyExt: &node.KeyExtentRef{Page: retExt, Len: uint32(cfg.InlineT + int(tailLen))}, Ptr: c1},
			{Key: sep1Key, KeyExt: &node.KeyExtentRef{Page: survExt, Len: uint32(cfg.InlineT + int(tailLen))}, Ptr: c2},
		}
		if bl.Build(&cfg, rootBuf, seps, c0) != 2 {
			t.Fatal("build root")
		}
		mp.commitAll()

		tr := NewWriter(cfg, ll, bl, root, mp, nil)
		err := tr.DeleteRange([]byte("m/"), []byte("y/"))
		assertStructVerdict(t, "surviving branch sep KeyExt", err)
		if tr.Poisoned() == nil {
			t.Fatal("Tree not poisoned")
		}
	})

	// Shape 4: Surviving boundary branch non-recursing child node partial multi-unit overlap (8 KiB, runUnits == 2)!
	t.Run("4-boundary-branch-non-recursing-child-partial-frame-overlap", func(t *testing.T) {
		cfg := node.Config{PageSize: 8192, GroupTarget: 4}
		ll, bl := node.LeafInterleaved{}, node.BranchPlain{}
		cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
		cfg.InlineT = cfg.InlineThreshold()

		mp := newMemPager()
		// Carve two valid 2-unit leaves sharing middle unit base+1:
		// survChild=[base, base+2) (empty leaf: header in unit base, 0 groups so unit base+1 unused)
		// and dropChild=[base+1, base+3) (populated leaf: header in unit base+1, trailer in unit base+2),
		// so dropSet marks {base+1, base+2} and NOT base — only whole-run any(survChild, 2) detects it!
		base, _ := mp.AllocRun(4)
		for u := base; u < base+4; u++ {
			delete(mp.allocEnd, u)
		}
		survChild := base
		dropChild := base + 1
		ll.Build(&cfg, mp.slice(survChild, 2), nil)
		if ll.Build(&cfg, mp.slice(dropChild, 2), []node.Entry{{Key: []byte("n/0"), Val: []byte("vn")}}) != 1 {
			t.Fatal("build dropChild")
		}
		if err := ll.Validate(&cfg, mp.slice(dropChild, 2)); err != nil {
			t.Fatalf("dropChild invalid: %v", err)
		}
		if err := ll.Validate(&cfg, mp.slice(survChild, 2)); err != nil {
			t.Fatalf("survChild invalid: %v", err)
		}
		farChild, farBuf := mp.AllocRun(2)
		ll.Build(&cfg, farBuf, []node.Entry{{Key: []byte("z/0"), Val: []byte("vz")}})

		root, rootBuf := mp.AllocRun(2)
		seps := []node.Sep{
			{Key: []byte("m"), Ptr: dropChild},
			{Key: []byte("t"), Ptr: farChild},
		}
		if bl.Build(&cfg, rootBuf, seps, survChild) != 2 {
			t.Fatal("build root")
		}
		mp.commitAll()

		// Range ["m", "t") is strictly >= "m" and <= "t", so survChild ("-\inf".."m") does NOT recurse (non-recursing survivor!),
		// dropChild ("m".."t") drops wholesale (retiring [base+1, base+3)), and farChild survives!
		tr := NewWriter(cfg, ll, bl, root, mp, nil)
		err := tr.DeleteRange([]byte("m"), []byte("t"))
		assertStructVerdict(t, "non-recursing child partial overlap", err)
		if tr.Poisoned() == nil {
			t.Fatal("Tree not poisoned")
		}
	})

	// Shape 5: Promoted-root leaf ExtentRefs (KeyExt & ValExt) partial follower overlap!
	for _, isKeyExt := range []bool{true, false} {
		extKind := "val-ext"
		if isKeyExt {
			extKind = "key-ext"
		}
		t.Run("5-promoted-root-leaf/"+extKind, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 4}
			ll, bl := node.LeafInterleaved{}, node.BranchPlain{}
			cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
			cfg.InlineT = cfg.InlineThreshold()

			mp := newMemPager()
			tailLen := uint64(9000)
			survExt, retExt := allocOverlappingExtents(mp, tailLen)

			mkEntry := func(prefix string, extPage node.UnitID) node.Entry {
				if isKeyExt {
					k := append([]byte(prefix), bytes.Repeat([]byte{'k'}, cfg.InlineT-len(prefix)+int(tailLen))...)
					return node.Entry{
						Key:    k[:cfg.InlineT],
						Val:    []byte("v"),
						KeyExt: &node.KeyExtentRef{Page: extPage, Len: uint32(cfg.InlineT + int(tailLen))},
					}
				}
				return node.Entry{
					Key:    []byte(prefix),
					ValExt: &node.ExtentRef{Page: extPage, Len: tailLen},
				}
			}

			promLeaf, promBuf := mp.AllocRun(1)
			if ll.Build(&cfg, promBuf, []node.Entry{mkEntry("a/prom", survExt)}) != 1 {
				t.Fatal("build promLeaf")
			}
			dropLeaf, dropBuf := mp.AllocRun(1)
			if ll.Build(&cfg, dropBuf, []node.Entry{mkEntry("p/drop", retExt)}) != 1 {
				t.Fatal("build dropLeaf")
			}
			root, rootBuf := mp.AllocRun(1)
			if bl.Build(&cfg, rootBuf, []node.Sep{{Key: []byte("m"), Ptr: dropLeaf}}, promLeaf) != 1 {
				t.Fatal("build root")
			}
			mp.commitAll()

			// Range ["m", nil) does NOT recurse into promLeaf; it drops dropLeaf (retiring retExt),
			// leaves root unary, and collapseUnaryRoot() promotes untouched promLeaf to root!
			tr := NewWriter(cfg, ll, bl, root, mp, nil)
			err := tr.DeleteRange([]byte("m"), nil)
			assertStructVerdict(t, "promoted root leaf "+extKind, err)
			if tr.Poisoned() == nil {
				t.Fatal("Tree not poisoned")
			}
		})
	}

	// Shape 6: Promoted-root branch Children partial multi-unit frame overlap (8 KiB, runUnits == 2)!
	t.Run("6-promoted-root-branch-children-partial-frame-overlap", func(t *testing.T) {
		cfg := node.Config{PageSize: 8192, GroupTarget: 4}
		ll, bl := node.LeafInterleaved{}, node.BranchPlain{}
		cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
		cfg.InlineT = cfg.InlineThreshold()

		mp := newMemPager()
		base, _ := mp.AllocRun(4)
		for u := base; u < base+4; u++ {
			delete(mp.allocEnd, u)
		}
		survLeaf := base
		dropLeaf := base + 1
		ll.Build(&cfg, mp.slice(survLeaf, 2), nil)
		ll.Build(&cfg, mp.slice(dropLeaf, 2), []node.Entry{{Key: []byte("p/0"), Val: []byte("vp")}})

		sibLeaf, sibBuf := mp.AllocRun(2)
		ll.Build(&cfg, sibBuf, []node.Entry{{Key: []byte("d/0"), Val: []byte("vd")}})

		promBranch, promBuf := mp.AllocRun(2)
		if bl.Build(&cfg, promBuf, []node.Sep{{Key: []byte("d"), Ptr: sibLeaf}}, survLeaf) != 1 {
			t.Fatal("build promBranch")
		}
		dropBranch, dropBBuf := mp.AllocRun(2)
		if bl.Build(&cfg, dropBBuf, nil, dropLeaf) != 0 {
			t.Fatal("build dropBranch")
		}
		root, rootBuf := mp.AllocRun(2)
		if bl.Build(&cfg, rootBuf, []node.Sep{{Key: []byte("m"), Ptr: dropBranch}}, promBranch) != 1 {
			t.Fatal("build root")
		}
		mp.commitAll()

		tr := NewWriter(cfg, ll, bl, root, mp, nil)
		err := tr.DeleteRange([]byte("m"), nil)
		assertStructVerdict(t, "promoted root branch child overlap", err)
		if tr.Poisoned() == nil {
			t.Fatal("Tree not poisoned")
		}
	})

	// Shape 7: Promoted-root branch SepExtentRefs partial follower overlap!
	t.Run("7-promoted-root-branch-sep-keyext-partial-overlap", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 4}
		ll, bl := node.LeafInterleaved{}, node.BranchSegregated{}
		cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
		cfg.InlineT = cfg.InlineThreshold()

		mp := newMemPager()
		tailLen := uint64(9000)
		survExt, retExt := allocOverlappingExtents(mp, tailLen)

		mkLeaf := func(k string) node.UnitID {
			id, b := mp.AllocRun(1)
			ll.Build(&cfg, b, []node.Entry{{Key: []byte(k), Val: []byte("v")}})
			return id
		}
		l0, l1 := mkLeaf("a/0"), mkLeaf("d/0")
		sepKey := append([]byte("d/"), bytes.Repeat([]byte{'s'}, cfg.InlineT-2)...)
		promBranch, promBuf := mp.AllocRun(1)
		if bl.Build(&cfg, promBuf, []node.Sep{{
			Key:    sepKey,
			KeyExt: &node.KeyExtentRef{Page: survExt, Len: uint32(cfg.InlineT + int(tailLen))},
			Ptr:    l1,
		}}, l0) != 1 {
			t.Fatal("build promBranch")
		}

		dropLeaf, dropLBuf := mp.AllocRun(1)
		ll.Build(&cfg, dropLBuf, []node.Entry{{
			Key:    []byte("p/drop"),
			ValExt: &node.ExtentRef{Page: retExt, Len: tailLen},
		}})
		dropBranch, dropBBuf := mp.AllocRun(1)
		bl.Build(&cfg, dropBBuf, nil, dropLeaf)

		root, rootBuf := mp.AllocRun(1)
		if bl.Build(&cfg, rootBuf, []node.Sep{{Key: []byte("m"), Ptr: dropBranch}}, promBranch) != 1 {
			t.Fatal("build root")
		}
		mp.commitAll()

		tr := NewWriter(cfg, ll, bl, root, mp, nil)
		err := tr.DeleteRange([]byte("m"), nil)
		assertStructVerdict(t, "promoted root branch SepExtentRefs overlap", err)
		if tr.Poisoned() == nil {
			t.Fatal("Tree not poisoned")
		}
	})
}

// TestSidecarAndChildWritablePrefixInvariants verifies that committed (or
// savepoint-frozen) branches and sidecar chain hops can never reference or
// retire post-savepoint batch-writable units (whether a sibling branch's live
// batch-allocated sidecar or a multi-unit overflow extent follower unit whose
// payload starts with forged 0x07 or 0x01 header bytes), and that retireChain
// enforces owner frame disjointness.
func TestSidecarAndChildWritablePrefixInvariants(t *testing.T) {
	// 1. Height-3 BranchBuffered tree: sibling B0' allocates a legitimate
	// batch-writable sidecar H, while committed B1 (or committed tail S1 under
	// B0') links to H. Both in-page fit and draining Put must reject H with
	// ErrCorrupt + ErrStructure without aliasing or retiring H.
	for _, mode := range []string{"sibling-inpage-fit", "sibling-drain", "committed-tail-under-writable-owner"} {
		t.Run("live-sidecar-alias/"+mode, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 8, SpillDepth: 3, BufferFence: true, Checksums: true}
			ll, bl := node.LeafInterleaved{}, node.BranchBuffered{}
			cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
			cfg.InlineT = cfg.InlineThreshold()

			mp := newMemPager()
			mkLeaf := func(k, v string) node.UnitID {
				id, b := mp.AllocRun(1)
				if ll.Build(&cfg, b, []node.Entry{{Key: []byte(k), Val: []byte(v)}}) != 1 {
					t.Fatal("build leaf")
				}
				return id
			}
			l0, l1 := mkLeaf("a/0", "va"), mkLeaf("d/0", "vd")
			l2, l3 := mkLeaf("m/0", "vm"), mkLeaf("t/0", "vt")
			l4 := mkLeaf("z/0", "vz")

			b0, b0Buf := mp.AllocRun(1)
			if bl.Build(&cfg, b0Buf, []node.Sep{{Key: []byte("d"), Ptr: l1}}, l0) != 1 {
				t.Fatal("build b0")
			}
			var s1 node.UnitID
			if mode == "committed-tail-under-writable-owner" {
				var s1Buf []byte
				s1, s1Buf = mp.AllocRun(1)
				node.InitSidecar(&cfg, s1Buf)
				if !setSidecar(bl, &cfg, b0Buf, s1Buf, s1) {
					t.Fatal("link s1 onto b0")
				}
				// Fill b0's in-page window so delivering one 1600B message onto b0' prepends
				// a batch-writable head H0 -> committed s1!
				if !appendMessage(bl, &cfg, b0Buf, node.Msg{Op: opPut, Key: []byte("a/fill"), Val: bytes.Repeat([]byte{'f'}, 3200)}) {
					t.Fatal("fill b0")
				}
				// Also populate s1 with 3200B so s1 cannot merge the 3200B+1600B run and forces a prepend H0 -> s1!
				tmp := make([]byte, cfg.PageSize)
				bl.Build(&cfg, tmp, nil, l0)
				es := make([]byte, cfg.PageSize)
				node.InitSidecar(&cfg, es)
				if !setSidecar(bl, &cfg, tmp, es, s1) ||
					!appendMessage(bl, &cfg, tmp, node.Msg{Op: opPut, Key: []byte("a/s1"), Val: bytes.Repeat([]byte{'s'}, 3200)}) ||
					!spillMessage(bl, &cfg, tmp, s1Buf, &node.Scratch{}, node.Msg{Op: opPut, Key: []byte("z"), Val: []byte("z")}) {
					t.Fatal("populate s1")
				}
			}

			b1, b1Buf := mp.AllocRun(1)
			if bl.Build(&cfg, b1Buf, []node.Sep{{Key: []byte("t"), Ptr: l3}}, l2) != 1 {
				t.Fatal("build b1")
			}
			// Link a placeholder committed sidecar onto b1 so we can overwrite its 8B sid field with H!
			placeholderSid, placeholderBuf := mp.AllocRun(1)
			node.InitSidecar(&cfg, placeholderBuf)
			if !setSidecar(bl, &cfg, b1Buf, placeholderBuf, placeholderSid) {
				t.Fatal("link placeholder onto b1")
			}

			// Third sibling b2 ("z/...") lets an oversized Put("z/flush", 5000B) drain root's
			// exact pending messages into b0 without touching b1 and leaving root's buffer empty!
			b2, b2Buf := mp.AllocRun(1)
			if bl.Build(&cfg, b2Buf, nil, l4) != 0 {
				t.Fatal("build b2")
			}

			root, rbuf := mp.AllocRun(1)
			if bl.Build(&cfg, rbuf, []node.Sep{
				{Key: []byte("m"), Ptr: b1},
				{Key: []byte("z"), Ptr: b2},
			}, b0) != 2 {
				t.Fatal("build root")
			}
			node.SetSubtreeBuffered(rbuf, true)
			mp.commitAll()

			tr := NewWriter(cfg, ll, bl, root, mp, nil)
			if mode == "committed-tail-under-writable-owner" {
				// Step 1: Enqueue ONE 1600B message for B0 at root, then flush root via B2 ("z/flush")
				// so B0' receives exactly one 1600B message and prepends H0 (writable) -> s1 (committed)!
				if err := tr.Put([]byte("a/p00"), bytes.Repeat([]byte{'p'}, 1600)); err != nil {
					t.Fatalf("Put a/p00: %v", err)
				}
				if err := tr.Put([]byte("z/flush"), bytes.Repeat([]byte{'Z'}, 5000)); err != nil {
					t.Fatalf("Put z/flush: %v", err)
				}
				b0Prime := bl.Ptr0(&cfg, mp.Run(tr.Root(), 1))
				if mp.Writable(b0Prime, 1) == nil {
					t.Fatal("expected b0Prime to be batch-writable")
				}
				ch0 := chainOf(t, tr, mp.Run(b0Prime, 1))
				if len(ch0) != 2 || mp.Writable(ch0[0], 1) == nil || ch0[1] != s1 || mp.Writable(s1, 1) != nil {
					t.Fatalf("unexpected B0' chain = %v (want [H0(writable), s1=%d(committed)])", ch0, s1)
				}
				// Step 2: Allocate a legitimate live batch-writable sidecar frame H in the same batch:
				liveH, liveHBuf := tr.allocNode(kindSidecar)
				node.InitSidecar(&cfg, liveHBuf)
				if mp.Writable(liveH, 1) == nil {
					t.Fatal("expected liveH to be batch-writable")
				}
				// Corrupt committed s1's SidecarNext on disk to point to batch-writable liveH!
				node.SetSidecarNext(mp.Run(s1, 1), liveH)

				// Step 3: Force B0' to drain (retireChain(B0', H0)) via an oversized Put into B0'!
				err := tr.Put([]byte("a/oversized"), bytes.Repeat([]byte{'O'}, 5000))
				assertStructVerdict(t, mode, err)
				if !errors.Is(err, errCommittedRefsWritable) {
					t.Fatalf("err = %v, want errCommittedRefsWritable", err)
				}
				if mp.retired[liveH] != 0 || mp.retired[ch0[0]] != 0 || mp.retired[s1] != 0 {
					t.Fatalf("corrupt chain retired pages: liveH=%d H0=%d s1=%d", mp.retired[liveH], mp.retired[ch0[0]], mp.retired[s1])
				}
				return
			}

			// Enqueue two 2200B messages for B0 and flush root via B2 ("z/flush") so B0'
			// spills into a fresh batch-writable sidecar liveH while root stays empty!
			for j := 0; j < 2; j++ {
				if err := tr.Put([]byte(fmt.Sprintf("a/spill/%02d", j)), bytes.Repeat([]byte{'x'}, 2200)); err != nil {
					t.Fatalf("spill Put %d: %v", j, err)
				}
			}
			if err := tr.Put([]byte("z/flush"), bytes.Repeat([]byte{'Z'}, 5000)); err != nil {
				t.Fatalf("flush Put via B2: %v", err)
			}
			b0Prime := bl.Ptr0(&cfg, mp.Run(tr.Root(), 1))
			b0Chain := chainOf(t, tr, mp.Run(b0Prime, 1))
			if len(b0Chain) == 0 || mp.Writable(b0Chain[0], 1) == nil {
				t.Fatalf("expected B0' (%d) to carry a batch-writable sidecar, got chain=%v", b0Prime, b0Chain)
			}
			liveH := b0Chain[0]
			savedLiveH := bytes.Clone(mp.Run(liveH, 1))

			// Corrupt committed sibling B1's Sidecar link to point to liveH!
			if ok, err := bl.RelinkSidecar(&cfg, b1Buf, liveH); err != nil || !ok {
				t.Fatalf("relink b1 to liveH: ok=%v err=%v", ok, err)
			}

			var opErr error
			if mode == "sibling-inpage-fit" {
				// Enqueue a small message for "m/small" at root, then flush root via B2 ("z/flush2")
				// so root delivers ONLY "m/small" into B1 (touching B0' not at all)!
				if err := tr.Put([]byte("m/small"), []byte("v1")); err != nil {
					opErr = err
				} else {
					opErr = tr.Put([]byte("z/flush2"), bytes.Repeat([]byte{'F'}, 5000))
				}
			} else {
				// Oversized Put directly through B1!
				opErr = tr.Put([]byte("m/oversized"), bytes.Repeat([]byte{'Z'}, 5000))
			}
			assertStructVerdict(t, mode, opErr)
			if !errors.Is(opErr, errCommittedRefsWritable) {
				t.Fatalf("%s err = %v, want errCommittedRefsWritable", mode, opErr)
			}
			if mp.retired[liveH] != 0 {
				t.Fatalf("liveH (%d) was retired %d times!", liveH, mp.retired[liveH])
			}
			if !bytes.Equal(mp.Run(liveH, 1), savedLiveH) {
				t.Fatal("liveH bytes were mutated through corrupt sibling alias!")
			}
		})
	}

	// 2. Multi-unit overflow extent follower H+1 starting with forged 0x07
	// sidecar header bytes (or forged 0x01 leaf header byte) referenced by a
	// corrupt committed branch as its sidecar or child leaf within the same batch.
	t.Run("overflow-follower-forged-0x07-sidecar", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 8, SpillDepth: 2, BufferFence: true}
		ll, bl := node.LeafInterleaved{}, node.BranchBuffered{}
		cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
		cfg.InlineT = cfg.InlineThreshold()

		mp := newMemPager()
		mkLeaf := func(k string) node.UnitID {
			id, b := mp.AllocRun(1)
			ll.Build(&cfg, b, []node.Entry{{Key: []byte(k), Val: []byte("v")}})
			return id
		}
		b0, b0Buf := mp.AllocRun(1)
		bl.Build(&cfg, b0Buf, []node.Sep{{Key: []byte("d"), Ptr: mkLeaf("d/0")}}, mkLeaf("a/0"))

		b1, b1Buf := mp.AllocRun(1)
		bl.Build(&cfg, b1Buf, []node.Sep{{Key: []byte("t"), Ptr: mkLeaf("t/0")}}, mkLeaf("m/0"))
		phSid, phBuf := mp.AllocRun(1)
		node.InitSidecar(&cfg, phBuf)
		if !setSidecar(bl, &cfg, b1Buf, phBuf, phSid) {
			t.Fatal("setSidecar placeholder")
		}

		root, rbuf := mp.AllocRun(1)
		bl.Build(&cfg, rbuf, []node.Sep{{Key: []byte("m"), Ptr: b1}}, b0)
		node.SetSubtreeBuffered(rbuf, true)
		mp.commitAll()

		tr := NewWriter(cfg, ll, bl, root, mp, nil)
		// Craft a 9 KiB overflow value whose first follower unit H+1 (ovfVal[:UnitSize])
		// starts with 0x07, zeros in [1:20], and corrupt message count 0xffff at the trailer!
		ovfVal := make([]byte, 2*node.UnitSize+512)
		follower := ovfVal[:node.UnitSize]
		follower[0] = node.PageBufferSidecar
		clear(follower[1:20])
		follower[len(follower)-4] = 0xff
		follower[len(follower)-3] = 0xff

		nextBefore := mp.next
		if err := tr.Put([]byte("a/ovf"), ovfVal); err != nil {
			t.Fatalf("Put overflow: %v", err)
		}
		// Locate the allocated follower unit H+1 starting with PageBufferSidecar.
		var followerID node.UnitID
		for uid := nextBefore; uid < mp.next; uid++ {
			u := mp.arenaAt(uid)
			if u != nil && u[0] == node.PageBufferSidecar && u[len(u)-4] == 0xff {
				followerID = uid
				break
			}
		}
		if followerID == 0 {
			t.Fatal("failed to locate batch-writable overflow follower H+1")
		}
		if mp.Writable(followerID, 1) != nil || mp.MaxAllocEpoch(followerID, 1) != 2 {
			t.Fatalf("follower %d: Writable=%v MaxAllocEpoch=%d, want nil and 2", followerID, mp.Writable(followerID, 1) != nil, mp.MaxAllocEpoch(followerID, 1))
		}
		savedFollower := bytes.Clone(mp.arenaAt(followerID))

		// Point committed b1's Sidecar link at followerID (H+1)!
		if ok, err := bl.RelinkSidecar(&cfg, b1Buf, followerID); err != nil || !ok {
			t.Fatalf("relink b1: ok=%v err=%v", ok, err)
		}
		err := tr.Put([]byte("m/oversized"), bytes.Repeat([]byte{'M'}, 5000))
		assertStructVerdict(t, "forged 0x07 follower sidecar", err)
		if !errors.Is(err, errCommittedRefsWritable) {
			t.Fatalf("err = %v, want errCommittedRefsWritable", err)
		}
		if mp.retired[followerID] != 0 || !bytes.Equal(mp.arenaAt(followerID), savedFollower) {
			t.Fatal("overflow follower H+1 was retired or mutated!")
		}
	})

	for _, buffered := range []bool{false, true} {
		for _, op := range []string{"put", "delete", "delete-absent", "rangedel-recurse", "rangedel-drop", "rangedel-survive"} {
			if buffered && (op == "rangedel-drop" || op == "rangedel-survive") {
				// Exercise rangedel-drop and rangedel-survive on unbuffered where writableChild doesn't pre-scan all children.
				continue
			}
			t.Run(fmt.Sprintf("overflow-follower-forged-0x01-child/buffered=%v/%s", buffered, op), func(t *testing.T) {
				cfg := node.Config{PageSize: 4096, GroupTarget: 8, SpillDepth: 2, BufferFence: buffered}
				ll := node.LeafInterleaved{}
				var bl Branch = node.BranchSegregated{}
				if buffered {
					bl = node.BranchBuffered{}
				}
				cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
				cfg.InlineT = cfg.InlineThreshold()

				mp := newMemPager()
				mkLeaf := func(k string) node.UnitID {
					id, b := mp.AllocRun(1)
					ll.Build(&cfg, b, []node.Entry{{Key: []byte(k), Val: []byte("v")}})
					return id
				}
				b0, b0Buf := mp.AllocRun(1)
				bl.Build(&cfg, b0Buf, []node.Sep{{Key: []byte("d"), Ptr: mkLeaf("d/0")}}, mkLeaf("a/0"))

				l2, l3, l4 := mkLeaf("m/0"), mkLeaf("r/0"), mkLeaf("w/0")
				b1, b1Buf := mp.AllocRun(1)
				bl.Build(&cfg, b1Buf, []node.Sep{
					{Key: []byte("r"), Ptr: l3},
					{Key: []byte("w"), Ptr: l4},
				}, l2)

				root, rbuf := mp.AllocRun(1)
				bl.Build(&cfg, rbuf, []node.Sep{{Key: []byte("m"), Ptr: b1}}, b0)
				mp.commitAll()

				tr := NewWriter(cfg, ll, bl, root, mp, nil)
				ovfVal := make([]byte, 2*node.UnitSize+512)
				follower := ovfVal[:node.UnitSize]
				follower[0] = ll.Type() // forged 0x01 leaf byte!
				follower[4] = 0xff      // corrupt group count!
				follower[5] = 0xff

				nextBefore := mp.next
				if err := tr.Put([]byte("a/ovf"), ovfVal); err != nil {
					t.Fatalf("Put overflow: %v", err)
				}
				var followerID node.UnitID
				for uid := nextBefore; uid < mp.next; uid++ {
					u := mp.arenaAt(uid)
					if u != nil && u[0] == ll.Type() && u[4] == 0xff {
						followerID = uid
						break
					}
				}
				if followerID == 0 {
					t.Fatal("failed to locate batch-writable 0x01 follower unit")
				}
				if mp.Writable(followerID, 1) != nil || mp.MaxAllocEpoch(followerID, 1) != 2 {
					t.Fatalf("follower %d: Writable=%v MaxAllocEpoch=%d, want nil and 2", followerID, mp.Writable(followerID, 1) != nil, mp.MaxAllocEpoch(followerID, 1))
				}
				savedFollower := bytes.Clone(mp.arenaAt(followerID))

				// Corrupt committed b1's middle child (slot 0 -> Ptr l3 covering ["r", "w")) to point to followerID!
				bl.SetChild(&cfg, b1Buf, 0, followerID)

				var err error
				switch op {
				case "put":
					if buffered {
						// Small Put followed by root drain into B1: caught immediately when B1 is shadowed!
						if err = tr.Put([]byte("m/inpage"), []byte("v")); err == nil {
							err = tr.Put([]byte("a/flush"), bytes.Repeat([]byte{'F'}, 5000))
						}
					} else {
						err = tr.Put([]byte("r/target"), []byte("x"))
					}
				case "delete", "delete-absent":
					// Populate a searchable single-entry leaf header on the follower unit
					// and exercise tr.Delete directly on both buffered and unbuffered trees
					// for both present ("r/0") and absent ("r/absent") keys!
					tmpLeaf := make([]byte, node.UnitSize)
					ll.Build(&cfg, tmpLeaf, []node.Entry{{Key: []byte("r/0"), Val: []byte("forged")}})
					tmpLeaf[1] = 0x80 // non-zero reserved flag byte
					copy(mp.arenaAt(followerID), tmpLeaf)
					savedFollower = bytes.Clone(mp.arenaAt(followerID))
					delKey := []byte("r/0")
					if op == "delete-absent" {
						delKey = []byte("r/absent")
					}
					_, err = tr.Delete(delKey)
				case "rangedel-recurse":
					// ["r/0", "r/9") recurses into slot 0 (followerID)!
					err = tr.DeleteRange([]byte("r/0"), []byte("r/9"))
				case "rangedel-drop":
					// ["q", "x") covers ["r", "w") completely so slot 0 (followerID) takes f.drop!
					err = tr.DeleteRange([]byte("q"), []byte("x"))
				case "rangedel-survive":
					// ["m/0", "m/9") recurses only into Ptr0 (l2), leaving slot 0 (followerID) as a non-recursing survivor!
					err = tr.DeleteRange([]byte("m/0"), []byte("m/9"))
				}
				assertStructVerdict(t, op, err)
				if !errors.Is(err, errCommittedRefsWritable) {
					t.Fatalf("%s err = %v, want errCommittedRefsWritable", op, err)
				}
				if mp.retired[followerID] != 0 || !bytes.Equal(mp.arenaAt(followerID), savedFollower) {
					t.Fatalf("%s retired (%d) or mutated overflow follower!", op, mp.retired[followerID])
				}
			})
		}
	}

	// 3. retireChain rejects framesOverlap(owner, sid) across 4 KiB and 8 KiB frames
	// (testing committed sidecars so owner==0 cannot accidentally reject via errCommittedRefsWritable,
	// and pinning the exact "overlaps branch" verdict).
	for _, pageSize := range []int{4096, 8192} {
		units := pageSize / node.UnitSize
		t.Run(fmt.Sprintf("retireChain-owner-overlap/%d", pageSize), func(t *testing.T) {
			cfg := node.Config{PageSize: pageSize, GroupTarget: 8, SpillDepth: 2}
			for idx, off := range []int{0, -1, 1} {
				if units == 1 && off != 0 {
					continue
				}
				mp := newMemPager()
				base, _ := mp.AllocRun(units * 3)
				for u := base; u < base+node.UnitID(units*3); u++ {
					delete(mp.allocEnd, u)
				}
				owner := base + 1
				sid := node.UnitID(int(owner) + off)
				sbuf := mp.slice(sid, units)
				clear(sbuf)
				node.InitSidecar(&cfg, sbuf)
				mp.commitAll()

				tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mp, nil)
				err := tr.retireChain(owner, sid)
				assertStructVerdict(t, fmt.Sprintf("case %d retireChain(owner=%d, sid=%d)", idx, owner, sid), err)
				if !strings.Contains(err.Error(), "overlaps branch") {
					t.Fatalf("retireChain(owner=%d, sid=%d) err = %v, want 'overlaps branch'", owner, sid, err)
				}
				for u := base; u < base+node.UnitID(units*3); u++ {
					if mp.retired[u] != 0 {
						t.Fatalf("unit %d was retired despite owner overlap!", u)
					}
				}
			}
		})
	}
}

// TestUnaryCollapseWritablePromotedSidecarAndWritableTarget covers two unary-root
// collapse invariants:
//  1. DeleteRange collapsing onto an already batch-writable branch B0' whose
//     inherited sidecar S was retired during a sibling subtree drop in the same
//     DeleteRange walk must reject S as already retired.
//  2. Multi-level unary collapse (R' -> committed U1 -> batch-writable unit H+1
//     starting with 0x01, or committed non-unary B_prom referencing H+1) must
//     reject H+1 with errCommittedRefsWritable.
func TestUnaryCollapseWritablePromotedSidecarAndWritableTarget(t *testing.T) {
	t.Run("writable-promoted-branch-with-retired-inherited-sidecar", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 8, SpillDepth: 2, BufferFence: true}
		ll, bl := node.LeafInterleaved{}, node.BranchBuffered{}
		cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
		cfg.InlineT = cfg.InlineThreshold()

		mp2 := newMemPager()
		mkLeaf2 := func(k string) node.UnitID {
			id, b := mp2.AllocRun(1)
			ll.Build(&cfg, b, []node.Entry{{Key: []byte(k), Val: []byte("v")}})
			return id
		}
		sShared, sSharedBuf := mp2.AllocRun(1)
		node.InitSidecar(&cfg, sSharedBuf)
		b02, b02Buf := mp2.AllocRun(1)
		bl.Build(&cfg, b02Buf, []node.Sep{{Key: []byte("d"), Ptr: mkLeaf2("d/0")}}, mkLeaf2("a/0"))
		if !setSidecar(bl, &cfg, b02Buf, sSharedBuf, sShared) {
			t.Fatal("link sShared onto b02")
		}
		b12, b12Buf := mp2.AllocRun(1)
		bl.Build(&cfg, b12Buf, []node.Sep{{Key: []byte("t"), Ptr: mkLeaf2("t/0")}}, mkLeaf2("m/0"))
		if !setSidecar(bl, &cfg, b12Buf, sSharedBuf, sShared) {
			t.Fatal("link sShared onto b12")
		}
		b22, b22Buf := mp2.AllocRun(1)
		bl.Build(&cfg, b22Buf, nil, mkLeaf2("z/0"))

		root2, r2Buf := mp2.AllocRun(1)
		bl.Build(&cfg, r2Buf, []node.Sep{
			{Key: []byte("m"), Ptr: b12},
			{Key: []byte("z"), Ptr: b22},
		}, b02)
		mp2.commitAll()

		tr2 := NewWriter(cfg, ll, bl, root2, mp2, nil)
		// Enqueue ONE tiny message for "a/small" and flush root2 via "z/flush" (5000B)
		// so root2 delivers ONLY "a/small" into b02 -> b02' (fitting in b02''s in-page
		// buffer with 0 sidecar spills, preserving inherited sShared as b02Prime's head!).
		if err := tr2.Put([]byte("a/small"), []byte("1")); err != nil {
			t.Fatal(err)
		}
		if err := tr2.Put([]byte("z/flush"), bytes.Repeat([]byte{'Z'}, 5000)); err != nil {
			t.Fatal(err)
		}
		b02Prime := bl.Ptr0(&cfg, mp2.Run(tr2.Root(), 1))
		if mp2.Writable(b02Prime, 1) == nil {
			t.Fatal("expected b02Prime to be batch-writable before DeleteRange")
		}
		sidNow, hasNow := sidecar(bl, &cfg, mp2.Run(b02Prime, 1))
		if !hasNow || sidNow != sShared {
			t.Fatalf("expected b02Prime to retain inherited sidecar %d, got (%d, %v)", sShared, sidNow, hasNow)
		}

		// Step 2: DeleteRange(["m", nil)) drops BOTH b12 (retiring sShared into dropRetired!)
		// and b22, leaving R2' unary and collapsing onto already batch-writable b02Prime!
		err := tr2.DeleteRange([]byte("m"), nil)
		assertStructVerdict(t, "DeleteRange collapse onto writable B0' with retired sidecar", err)
		if !strings.Contains(err.Error(), "already retired") || tr2.Poisoned() == nil {
			t.Fatalf("err = %v, poisoned = %v, want 'already retired'", err, tr2.Poisoned())
		}
	})

	for _, useRange := range []bool{false, true} {
		for _, nonUnaryStop := range []bool{false, true} {
			t.Run(fmt.Sprintf("multilevel-committed-to-writable/range=%v/nonUnary=%v", useRange, nonUnaryStop), func(t *testing.T) {
				cfg := node.Config{PageSize: 4096, GroupTarget: 8}
				ll, bl := node.LeafInterleaved{}, node.BranchSegregated{}
				cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
				cfg.InlineT = cfg.InlineThreshold()

				mp := newMemPager()
				lKeep, bKeep := mp.AllocRun(1)
				ll.Build(&cfg, bKeep, []node.Entry{{Key: []byte("a/0"), Val: []byte("va")}})
				lSeed, bSeed := mp.AllocRun(1)
				ll.Build(&cfg, bSeed, []node.Entry{{Key: []byte("z/0"), Val: []byte("vz")}})

				u1, bu1 := mp.AllocRun(1)
				if nonUnaryStop {
					bl.Build(&cfg, bu1, []node.Sep{{Key: []byte("d"), Ptr: lKeep}}, lKeep)
				} else {
					bl.Build(&cfg, bu1, nil, lKeep)
				}
				root, broot := mp.AllocRun(1)
				bl.Build(&cfg, broot, []node.Sep{{Key: []byte("m"), Ptr: lSeed}}, u1)
				mp.commitAll()

				tr := NewWriter(cfg, ll, bl, root, mp, nil)
				// Allocate a live multi-unit batch-writable overflow extent in the open batch
				// (outside the ["m", nil) range being deleted so followerID is NOT retired by
				// dropSubtree!) whose first follower unit H+1 starts with 0x01 and corrupt payload!
				extHead, _, extBody := mp.AllocExtent(uint64(2*node.UnitSize + 256))
				extBody[0] = ll.Type()
				extBody[4], extBody[5] = 0xff, 0xff
				followerID := extHead + 1
				if mp.Writable(followerID, 1) != nil || mp.MaxAllocEpoch(followerID, 1) != 2 {
					t.Fatalf("follower %d: Writable=%v MaxAllocEpoch=%d, want nil and 2", followerID, mp.Writable(followerID, 1) != nil, mp.MaxAllocEpoch(followerID, 1))
				}

				// Corrupt committed u1's child pointer on disk to point to batch-writable followerID!
				if nonUnaryStop {
					bl.SetChild(&cfg, bu1, 0, followerID)
				} else {
					bl.SetChild(&cfg, bu1, -1, followerID)
				}

				var err error
				if useRange {
					err = tr.DeleteRange([]byte("m"), nil)
				} else {
					_, err = tr.Delete([]byte("z/0"))
				}
				assertStructVerdict(t, "collapse committed->writable", err)
				if !errors.Is(err, errCommittedRefsWritable) || tr.Poisoned() == nil {
					t.Fatalf("err = %v, poisoned = %v, want errCommittedRefsWritable", err, tr.Poisoned())
				}
			})
		}
	}
}

// TestQuiescentDescendantVerificationAcrossGetAndCursors exercises quiescent
// (!SubtreeBuffered) descendant 0x05 branch verification across:
//   - Height-3 quiescent root R (SubtreeBuffered=0) -> corrupt child C0 carrying
//     (a) SubtreeBuffered=1 + message, (b) SubtreeBuffered=0 + hidden message, or
//     (c) SubtreeBuffered=0 + hidden sidecar: first Get, cached-quiescent Get
//     (both repeat Get and Get after healthy sibling C1 armed hintID!), plain
//     Cursor (First, Last, SeekGE, SeekLT, Next/Prev), and suffix-pruned
//     SetSuffixBounds Cursor.
//   - Height-4 buffered root R (SubtreeBuffered=1) -> quiescent C0
//     (SubtreeBuffered=0) -> corrupt grandchild G0 (and height-5 sticky GG0):
//     Get and mergeCursor (First, Last/Prev, SeekGE, SeekLT, cached-path re-seek,
//     and suffix-pruned SetSuffixBounds where G0 is disjoint from query bounds!).
func TestQuiescentDescendantVerificationAcrossGetAndCursors(t *testing.T) {
	mkSfxKey := func(prefix string, sfx uint64) []byte {
		b := make([]byte, len(prefix)+8)
		copy(b, prefix)
		binary.BigEndian.PutUint64(b[len(prefix):], sfx)
		return b
	}
	encodeSfx := func(sfx uint64) []byte {
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], sfx)
		return b[:]
	}

	corruptKinds := []struct {
		name    string
		wantErr error
		apply   func(t *testing.T, mp *memPager, cfg *node.Config, bl node.BranchBuffered, page []byte, msgKey []byte)
	}{
		{
			name:    "subtree-buffered-set",
			wantErr: errSubtreeBuffered,
			apply: func(t *testing.T, _ *memPager, cfg *node.Config, bl node.BranchBuffered, page []byte, msgKey []byte) {
				if !appendMessage(bl, cfg, page, node.Msg{Op: opPut, Key: msgKey, Val: []byte("bad")}) {
					t.Fatal("appendMessage")
				}
			},
		},
		{
			name:    "hidden-inpage-msg",
			wantErr: errHiddenBuffer,
			apply: func(t *testing.T, _ *memPager, cfg *node.Config, bl node.BranchBuffered, page []byte, msgKey []byte) {
				if !appendMessage(bl, cfg, page, node.Msg{Op: opPut, Key: msgKey, Val: []byte("bad")}) {
					t.Fatal("appendMessage")
				}
				node.SetSubtreeBuffered(page, false)
			},
		},
		{
			name:    "hidden-sidecar",
			wantErr: errHiddenBuffer,
			apply: func(t *testing.T, mp *memPager, cfg *node.Config, bl node.BranchBuffered, page []byte, _ []byte) {
				sid, sbuf := mp.AllocRun(1)
				node.InitSidecar(cfg, sbuf)
				if !setSidecar(bl, cfg, page, sbuf, sid) {
					t.Fatal("setSidecar")
				}
				node.SetSubtreeBuffered(page, false)
			},
		},
	}

	// 1. Height-3 quiescent root R -> { C0 (corrupt, suffix 100), C1 (healthy, suffix 200) }
	// and mirrored { C0 (healthy, suffix 100), C1 (corrupt, suffix 200) } so Last() and Next() hit too.
	for _, ck := range corruptKinds {
		for _, corruptRight := range []bool{false, true} {
			side := "left"
			if corruptRight {
				side = "right"
			}
			t.Run("height3-quiescent-root/"+side+"/"+ck.name, func(t *testing.T) {
				cfg := node.Config{PageSize: 4096, GroupTarget: 8, SuffixWidth: 8, SpillDepth: 2, BufferFence: true}
				ll, bl := node.LeafInterleaved{}, node.BranchBuffered{}
				cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
				cfg.InlineT = cfg.InlineThreshold()

				mp := newMemPager()
				mkLeaf := func(prefix string, sfx uint64) node.UnitID {
					id, b := mp.AllocRun(1)
					e := node.Entry{Key: mkSfxKey(prefix, sfx), Val: []byte("v")}
					if ll.Build(&cfg, b, []node.Entry{e}) != 1 {
						t.Fatal("build leaf")
					}
					if err := node.RecomputeSuffixBounds(&cfg, b, []node.Entry{e}, nil); err != nil {
						t.Fatal(err)
					}
					return id
				}
				buildBranch := func(sep string, left, right node.UnitID) (node.UnitID, []byte) {
					id, b := mp.AllocRun(1)
					if bl.Build(&cfg, b, []node.Sep{{Key: []byte(sep), Ptr: right}}, left) != 1 {
						t.Fatal("build branch")
					}
					mnL, mxL := node.SuffixBounds(&cfg, mp.Run(left, 1))
					mnR, mxR := node.SuffixBounds(&cfg, mp.Run(right, 1))
					node.WidenSuffixBoundsPair(&cfg, b, mnL, mxL)
					node.WidenSuffixBoundsPair(&cfg, b, mnR, mxR)
					return id, b
				}

				c0, c0Buf := buildBranch("d/", mkLeaf("a/0/", 100), mkLeaf("d/0/", 100))
				c1, c1Buf := buildBranch("t/", mkLeaf("m/0/", 200), mkLeaf("t/0/", 200))
				root, _ := buildBranch("m/", c0, c1)

				var badKey, goodKey []byte
				var sfxLo, sfxHi []byte
				if !corruptRight {
					// Corrupt C0 (suffix 100); query suffix [190, 210] prunes C0 while matching R and C1!
					ck.apply(t, mp, &cfg, bl, c0Buf, mkSfxKey("a/msg/", 100))
					// Keep C0's suffix bounds at [100, 100] so [190, 210] would suffix-prune C0!
					badKey = mkSfxKey("a/0/", 100)
					goodKey = mkSfxKey("m/0/", 200)
					sfxLo, sfxHi = encodeSfx(190), encodeSfx(210)
				} else {
					// Corrupt C1 (suffix 200); query suffix [90, 110] prunes C1 while matching R and C0!
					ck.apply(t, mp, &cfg, bl, c1Buf, mkSfxKey("m/msg/", 200))
					badKey = mkSfxKey("t/0/", 200)
					goodKey = mkSfxKey("a/0/", 100)
					sfxLo, sfxHi = encodeSfx(90), encodeSfx(110)
				}
				mp.commitAll()

				checkErr := func(what string, err error) {
					t.Helper()
					assertStructVerdict(t, what, err)
					if !errors.Is(err, ck.wantErr) {
						t.Fatalf("%s err = %v, want %v", what, err, ck.wantErr)
					}
				}

				// (A) First Get directly into corrupt child, AND second Get on same reader (cached t.quiescent!).
				rd1 := NewReader(cfg, ll, bl, root, mp)
				for attempt := 1; attempt <= 2; attempt++ {
					_, _, err := rd1.Get(badKey)
					checkErr(fmt.Sprintf("direct Get #%d", attempt), err)
				}

				// (B) Get healthy sibling FIRST (caching t.quiescent=true AND arming leaf hintID!),
				// then Get into corrupt sibling!
				rd2 := NewReader(cfg, ll, bl, root, mp)
				for warm := 0; warm < 2; warm++ {
					if v, ok, err := rd2.Get(goodKey); err != nil || !ok || string(v) != "v" {
						t.Fatalf("warm Get(goodKey) = (%q, %v, %v)", v, ok, err)
					}
				}
				if !rd2.quiescent || rd2.hintID == 0 {
					t.Fatalf("expected rd2.quiescent=true and hintID!=0, got q=%v hintID=%d", rd2.quiescent, rd2.hintID)
				}
				_, _, err := rd2.Get(badKey)
				checkErr("Get after cached quiescent + armed hint", err)

				// (C) Plain Cursor (both cold reader and warm cached-quiescent reader rd2!).
				for _, readerMode := range []string{"cold", "cached-quiescent"} {
					mkCur := func() *Cursor {
						if readerMode == "cached-quiescent" {
							return rd2.Cursor()
						}
						return NewReader(cfg, ll, bl, root, mp).Cursor()
					}
					if !corruptRight {
						c := mkCur()
						if c.First() || c.Valid() {
							t.Fatalf("%s First succeeded", readerMode)
						}
						checkErr(readerMode+" First", c.Err())

						// Last() lands on healthy C1, then Prev() steps into corrupt C0!
						cPrev := mkCur()
						if !cPrev.Last() {
							t.Fatalf("%s Last on healthy C1 failed: %v", readerMode, cPrev.Err())
						}
						for cPrev.Prev() {
						}
						checkErr(readerMode+" Last+Prev into C0", cPrev.Err())
					} else {
						c := mkCur()
						if c.Last() || c.Valid() {
							t.Fatalf("%s Last succeeded", readerMode)
						}
						checkErr(readerMode+" Last", c.Err())

						// First() lands on healthy C0, then Next() steps into corrupt C1!
						cNext := mkCur()
						if !cNext.First() {
							t.Fatalf("%s First on healthy C0 failed: %v", readerMode, cNext.Err())
						}
						for cNext.Next() {
						}
						checkErr(readerMode+" First+Next into C1", cNext.Err())
					}

					cGE := mkCur()
					if cGE.SeekGE(badKey) || cGE.Valid() {
						t.Fatalf("%s SeekGE succeeded", readerMode)
					}
					checkErr(readerMode+" SeekGE", cGE.Err())

					probeLT := append(bytes.Clone(badKey), 0xff)
					cLT := mkCur()
					if cLT.SeekLT(probeLT) || cLT.Valid() {
						t.Fatalf("%s SeekLT succeeded", readerMode)
					}
					checkErr(readerMode+" SeekLT", cLT.Err())

					// (D) Suffix-pruned SetSuffixBounds Cursor where corrupt branch's
					// SuffixBounds are disjoint from [sfxLo, sfxHi]!
					cSfx := mkCur()
					cSfx.SetSuffixBounds(sfxLo, sfxHi)
					if !corruptRight {
						if cSfx.First() || cSfx.Valid() {
							t.Fatalf("%s suffix-pruned First skipped corrupt C0!", readerMode)
						}
						checkErr(readerMode+" suffix-pruned First", cSfx.Err())
					} else {
						if cSfx.Last() || cSfx.Valid() {
							t.Fatalf("%s suffix-pruned Last skipped corrupt C1!", readerMode)
						}
						checkErr(readerMode+" suffix-pruned Last", cSfx.Err())
					}

					cSfxGE := mkCur()
					cSfxGE.SetSuffixBounds(sfxLo, sfxHi)
					_ = cSfxGE.SeekGE(badKey)
					checkErr(readerMode+" suffix-pruned SeekGE", cSfxGE.Err())

					cSfxLT := mkCur()
					cSfxLT.SetSuffixBounds(sfxLo, sfxHi)
					_ = cSfxLT.SeekLT(probeLT)
					checkErr(readerMode+" suffix-pruned SeekLT", cSfxLT.Err())
				}
			})
		}
	}

	// 2. Height-4 (and height-5 sticky) buffered root R (SubtreeBuffered=1) ->
	// quiescent C0 (SubtreeBuffered=0) -> { G0 (corrupt, suffix 100), G1 (healthy, suffix 250) }.
	for _, ck := range corruptKinds {
		for _, extraQuiescentHop := range []bool{false, true} {
			heightName := "height4"
			if extraQuiescentHop {
				heightName = "height5-sticky"
			}
			t.Run(heightName+"-buffered-root/"+ck.name, func(t *testing.T) {
				cfg := node.Config{PageSize: 4096, GroupTarget: 8, SuffixWidth: 8, SpillDepth: 2, BufferFence: true}
				ll, bl := node.LeafInterleaved{}, node.BranchBuffered{}
				cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
				cfg.InlineT = cfg.InlineThreshold()

				mp := newMemPager()
				mkLeaf := func(prefix string, sfx uint64) node.UnitID {
					id, b := mp.AllocRun(1)
					e := node.Entry{Key: mkSfxKey(prefix, sfx), Val: []byte("v")}
					if ll.Build(&cfg, b, []node.Entry{e}) != 1 {
						t.Fatal("build leaf")
					}
					if err := node.RecomputeSuffixBounds(&cfg, b, []node.Entry{e}, nil); err != nil {
						t.Fatal(err)
					}
					return id
				}
				buildBranch := func(sep string, left, right node.UnitID) (node.UnitID, []byte) {
					id, b := mp.AllocRun(1)
					if bl.Build(&cfg, b, []node.Sep{{Key: []byte(sep), Ptr: right}}, left) != 1 {
						t.Fatal("build branch")
					}
					mnL, mxL := node.SuffixBounds(&cfg, mp.Run(left, 1))
					mnR, mxR := node.SuffixBounds(&cfg, mp.Run(right, 1))
					node.WidenSuffixBoundsPair(&cfg, b, mnL, mxL)
					node.WidenSuffixBoundsPair(&cfg, b, mnR, mxR)
					return id, b
				}

				var g0, g1 node.UnitID
				var corruptPage []byte
				if !extraQuiescentHop {
					g0, corruptPage = buildBranch("b/", mkLeaf("a/0/", 100), mkLeaf("b/0/", 100))
					g1, _ = buildBranch("g/", mkLeaf("f/0/", 250), mkLeaf("g/0/", 250))
				} else {
					gg0, gg0Buf := buildBranch("b/", mkLeaf("a/0/", 100), mkLeaf("b/0/", 100))
					corruptPage = gg0Buf
					// Give gg1 suffix 250 so intermediate quiescent G0 has suffix bounds [100, 250]
					// (matching [240, 260]!) while GG0 itself has suffix bounds [100, 100] (disjoint!).
					gg1, _ := buildBranch("d/", mkLeaf("c/0/", 250), mkLeaf("d/0/", 250))
					g0, _ = buildBranch("c/", gg0, gg1) // quiescent intermediate G0!
					gg2, _ := buildBranch("g/", mkLeaf("f/0/", 250), mkLeaf("g/0/", 250))
					gg3, _ := buildBranch("i/", mkLeaf("h/0/", 250), mkLeaf("i/0/", 250))
					g1, _ = buildBranch("h/", gg2, gg3)
				}
				c0, _ := buildBranch("f/", g0, g1) // quiescent C0 with suffix bounds [100, 250]!

				// Healthy right subtree C1 (same uniform leaf depth!) with suffix 400.
				var c1 node.UnitID
				if !extraQuiescentHop {
					r0, _ := buildBranch("p/", mkLeaf("m/0/", 400), mkLeaf("p/0/", 400))
					r1, _ := buildBranch("w/", mkLeaf("t/0/", 400), mkLeaf("w/0/", 400))
					c1, _ = buildBranch("t/", r0, r1)
				} else {
					rr0, _ := buildBranch("n/", mkLeaf("m/0/", 400), mkLeaf("n/0/", 400))
					rr1, _ := buildBranch("q/", mkLeaf("p/0/", 400), mkLeaf("q/0/", 400))
					r0, _ := buildBranch("p/", rr0, rr1)
					rr2, _ := buildBranch("u/", mkLeaf("t/0/", 400), mkLeaf("u/0/", 400))
					rr3, _ := buildBranch("x/", mkLeaf("w/0/", 400), mkLeaf("x/0/", 400))
					r1, _ := buildBranch("w/", rr2, rr3)
					c1, _ = buildBranch("t/", r0, r1)
				}

				root, rbuf := buildBranch("m/", c0, c1)
				// Root R is legitimately SubtreeBuffered=1 with an active buffered message!
				rootMsgKey := mkSfxKey("z/rootmsg/", 250)
				if !appendMessage(bl, &cfg, rbuf, node.Msg{Op: opPut, Key: rootMsgKey, Val: []byte("rv")}) {
					t.Fatal("append root msg")
				}
				node.WidenSuffixBoundsKey(&cfg, rbuf, rootMsgKey)

				// Inject corruption into G0 (or GG0) while keeping its suffix bounds [100, 100]!
				ck.apply(t, mp, &cfg, bl, corruptPage, mkSfxKey("a/corrupt/", 100))
				mp.commitAll()

				badKey := mkSfxKey("a/0/", 100)
				goodInC0 := mkSfxKey("f/0/", 250)
				probeLT := append(bytes.Clone(badKey), 0xff)

				checkErr := func(what string, err error) {
					t.Helper()
					assertStructVerdict(t, what, err)
					if !errors.Is(err, ck.wantErr) {
						t.Fatalf("%s err = %v, want %v", what, err, ck.wantErr)
					}
				}

				// (A) Get through R(1) -> C0(0) -> G0/GG0!
				rd := NewReader(cfg, ll, bl, root, mp)
				_, _, err := rd.Get(badKey)
				checkErr("Get through R(1)->C0(0)->corrupt", err)

				// (B) mergeCursor First, SeekGE, SeekLT, Last+Prev, and reused cached-path [R, C0] re-seek!
				c1Cur := NewReader(cfg, ll, bl, root, mp).Cursor()
				if c1Cur.First() || c1Cur.Valid() {
					t.Fatal("mergeCursor.First succeeded")
				}
				checkErr("mergeCursor.First", c1Cur.Err())

				cGE := NewReader(cfg, ll, bl, root, mp).Cursor()
				if cGE.SeekGE(badKey) || cGE.Valid() {
					t.Fatal("mergeCursor.SeekGE succeeded")
				}
				checkErr("mergeCursor.SeekGE", cGE.Err())

				cLT := NewReader(cfg, ll, bl, root, mp).Cursor()
				if cLT.SeekLT(probeLT) || cLT.Valid() {
					t.Fatal("mergeCursor.SeekLT succeeded")
				}
				checkErr("mergeCursor.SeekLT", cLT.Err())

				// Cached-path re-seek: seek to healthy G1 under C0 first (populating m.lv = [R, C0, G1]),
				// then re-seek on the SAME cursor to badKey under G0!
				cReuse := NewReader(cfg, ll, bl, root, mp).Cursor()
				if !cReuse.SeekGE(goodInC0) || !bytes.Equal(cReuse.Key(), goodInC0) {
					t.Fatalf("SeekGE(goodInC0) failed: valid=%v err=%v", cReuse.Valid(), cReuse.Err())
				}
				if cReuse.SeekGE(badKey) || cReuse.Valid() {
					t.Fatal("reused mergeCursor.SeekGE(badKey) succeeded")
				}
				checkErr("reused mergeCursor.SeekGE", cReuse.Err())

				// Reverse stepping from G1 across C0 into G0!
				cRev := NewReader(cfg, ll, bl, root, mp).Cursor()
				if !cRev.SeekGE(goodInC0) {
					t.Fatalf("SeekGE(goodInC0) for Prev failed: %v", cRev.Err())
				}
				for cRev.Prev() {
				}
				checkErr("mergeCursor.Prev into G0", cRev.Err())

				// (C) Suffix-pruned mergeCursor: [240, 260] matches R [100, 400] and C0 [100, 250],
				// while G0/GG0 [100, 100] is disjoint and would be skipped by !m.sfx.matchPage!
				sfxLo, sfxHi := encodeSfx(240), encodeSfx(260)
				for _, op := range []struct {
					name string
					run  func(*Cursor)
				}{
					{"First", func(c *Cursor) { _ = c.First() }},
					{"SeekGE", func(c *Cursor) { _ = c.SeekGE(badKey) }},
					{"SeekLT", func(c *Cursor) { _ = c.SeekLT(probeLT) }},
				} {
					cSfx := NewReader(cfg, ll, bl, root, mp).Cursor()
					cSfx.SetSuffixBounds(sfxLo, sfxHi)
					op.run(cSfx)
					checkErr("suffix-pruned mergeCursor."+op.name, cSfx.Err())
				}
			})
		}
	}
}

// TestGetInPageBufferedHitValidatesSidecarLinkHeader verifies that an in-page
// Get hit ("in/0") on a 0x05 branch still validates the branch's own sidecar
// link header (rejecting SpillDepth == 0, sid == 0, and framesOverlap(id, sid))
// in O(1) without reading external sidecar frames.
func TestGetInPageBufferedHitValidatesSidecarLinkHeader(t *testing.T) {
	for _, pageSize := range []int{4096, 8192} {
		units := pageSize / node.UnitSize
		faults := []string{"spill-depth-zero", "sid-zero", "exact-owner-overlap"}
		if units == 2 {
			faults = append(faults, "partial-owner-plus-1", "partial-owner-minus-1")
		}
		for _, fault := range faults {
			t.Run(fmt.Sprintf("page=%d/%s", pageSize, fault), func(t *testing.T) {
				buildCfg := node.Config{
					PageSize:    pageSize,
					GroupTarget: 8,
					SpillDepth:  2,
					BufferFence: true,
				}
				ll, bl := node.LeafInterleaved{}, node.BranchBuffered{}
				buildCfg.LeafType, buildCfg.BranchType = ll.Type(), bl.Type()
				buildCfg.InlineT = buildCfg.InlineThreshold()

				mp := newMemPager()
				l0, l0Buf := mp.AllocRun(units)
				ll.Build(&buildCfg, l0Buf, []node.Entry{{Key: []byte("a/0"), Val: []byte("va")}})
				l1, l1Buf := mp.AllocRun(units)
				ll.Build(&buildCfg, l1Buf, []node.Entry{{Key: []byte("m/0"), Val: []byte("vm")}})

				base, _ := mp.AllocRun(units * 3)
				for u := base; u < base+node.UnitID(units*3); u++ {
					delete(mp.allocEnd, u)
				}
				root := base + 1
				rbuf := mp.slice(root, units)
				clear(rbuf)
				if bl.Build(&buildCfg, rbuf, []node.Sep{{Key: []byte("m"), Ptr: l1}}, l0) != 1 {
					t.Fatal("build root")
				}

				validSide, validSideBuf := mp.AllocRun(units)
				node.InitSidecar(&buildCfg, validSideBuf)
				if !setSidecar(bl, &buildCfg, rbuf, validSideBuf, validSide) {
					t.Fatal("setSidecar")
				}
				if !appendMessage(bl, &buildCfg, rbuf, node.Msg{Op: opPut, Key: []byte("in/0"), Val: []byte("in-val")}) {
					t.Fatal("appendMessage in/0")
				}

				readCfg := buildCfg
				switch fault {
				case "spill-depth-zero":
					readCfg.SpillDepth = 0
				case "sid-zero":
					if ok, err := bl.RelinkSidecar(&buildCfg, rbuf, 0); err != nil || !ok {
						t.Fatalf("relink 0: ok=%v err=%v", ok, err)
					}
				case "exact-owner-overlap":
					if ok, err := bl.RelinkSidecar(&buildCfg, rbuf, root); err != nil || !ok {
						t.Fatalf("relink root: ok=%v err=%v", ok, err)
					}
				case "partial-owner-plus-1":
					if ok, err := bl.RelinkSidecar(&buildCfg, rbuf, root+1); err != nil || !ok {
						t.Fatalf("relink root+1: ok=%v err=%v", ok, err)
					}
				case "partial-owner-minus-1":
					if ok, err := bl.RelinkSidecar(&buildCfg, rbuf, root-1); err != nil || !ok {
						t.Fatalf("relink root-1: ok=%v err=%v", ok, err)
					}
				}
				mp.commitAll()

				pr := newPageCountReader(mp)
				// Positive control under buildCfg when sid == validSide: in-page hit reads ONLY 1 page (root, 0 sidecar reads!).
				if fault == "spill-depth-zero" {
					rdOK := NewReader(buildCfg, ll, bl, root, pr)
					v, ok, err := rdOK.Get([]byte("in/0"))
					if err != nil || !ok || string(v) != "in-val" {
						t.Fatalf("positive control Get(in/0) = (%q, %v, %v)", v, ok, err)
					}
					if pr.total != 1 || pr.reads[validSide] != 0 {
						t.Fatalf("positive control reads = %d (sidecar=%d), want 1 (sidecar=0)", pr.total, pr.reads[validSide])
					}
					pr.reset()
				}

				rd := NewReader(readCfg, ll, bl, root, pr)
				if v, ok, err := rd.Get([]byte("in/0")); err == nil {
					t.Fatalf("Get(in/0) under %s succeeded (%q, %v)", fault, v, ok)
				} else {
					assertStructVerdict(t, fault+" Get(in/0)", err)
				}
				if pr.reads[validSide] != 0 {
					t.Fatalf("%s read external sidecar page %d times, want 0", fault, pr.reads[validSide])
				}
			})
		}
	}
}
