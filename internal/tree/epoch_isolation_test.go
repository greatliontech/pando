package tree

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// TestCrossLayoutBranchAndMultiUnitOverlapRejectBatchWritable verifies across
// all branch layouts (0x03 BranchPlain, 0x04 BranchSegregated, 0x05 BranchBuffered)
// and both leaf layouts (0x01, 0x02) that:
//  1. A two-step Put("a/1") + Put("z/0") on a committed branch whose non-descended
//     Sep[0].Ptr points to a live batch-writable leaf rejects at Step 1 before
//     shadowing or laundering the corrupt pointer into a writable branch.
//  2. Relocate on a below-window committed branch pointing to a live batch-writable
//     leaf (all branch layouts) or sidecar (above or below the window on 0x05)
//     rejects immediately with errCommittedRefsWritable.
//  3. On 8 KiB (2-unit) frames, partial multi-unit overlaps (W-1 straddling
//     committed + writable [W, W+2), and W+1 starting mid-frame inside [W, W+2))
//     are rejected across Put, DeleteRange (recurse, interior drop, and untouched
//     survivor), Drop, DropLenient (charging 0 leaked units for batch-dirty units
//     and retiring nothing from [W, W+2)), collapseUnaryRoot, and Relocate.
func TestCrossLayoutBranchAndMultiUnitOverlapRejectBatchWritable(t *testing.T) {
	leaves := []struct {
		name string
		leaf Leaf
	}{
		{"interleaved", node.LeafInterleaved{}},
		{"segregated", node.LeafSegregated{}},
	}
	branches := []struct {
		name   string
		branch Branch
		isBuf  bool
	}{
		{"plain", node.BranchPlain{}, false},
		{"segregated", node.BranchSegregated{}, false},
		{"buffered", node.BranchBuffered{}, true},
	}

	// 1. Two-step Put("a/1") + Put("z/0") and below-window Relocate across all 6 (leaf, branch) pairs.
	for _, ll := range leaves {
		for _, bl := range branches {
			t.Run("two-step-and-relocate/"+ll.name+"/"+bl.name, func(t *testing.T) {
				cfg := node.Config{
					PageSize:    4096,
					GroupTarget: 8,
					BufferFence: bl.isBuf,
					SpillDepth:  2,
				}
				cfg.InlineT = cfg.InlineThreshold()
				mp := newMemPager()

				l0, l0Buf := mp.AllocFrames(1, 1)
				clear(l0Buf)
				if ll.leaf.Build(&cfg, l0Buf, []node.Entry{{Key: []byte("a/0"), Val: []byte("orig-a")}}) != 1 {
					t.Fatal("build l0")
				}
				l1, l1Buf := mp.AllocFrames(1, 1)
				clear(l1Buf)
				if ll.leaf.Build(&cfg, l1Buf, []node.Entry{{Key: []byte("z/0"), Val: []byte("orig-z")}}) != 1 {
					t.Fatal("build l1")
				}
				rootID, rootBuf := mp.AllocFrames(1, 1)
				clear(rootBuf)
				if bl.branch.Build(&cfg, rootBuf, []node.Sep{{Key: []byte("z"), Ptr: l1}}, l0) != 1 {
					t.Fatal("build root")
				}
				mp.commitAll()
				bound := mp.next // rootID, l0, l1 sit strictly below bound!

				// "src" allocates a live batch-writable leaf W >= bound in the active batch.
				srcTr := NewWriter(cfg, ll.leaf, bl.branch, 0, mp, nil)
				if err := srcTr.Put([]byte("z/0"), []byte("src-live")); err != nil {
					t.Fatal(err)
				}
				liveLeaf := srcTr.Root()
				if mp.Writable(liveLeaf, 1) == nil || liveLeaf < bound {
					t.Fatalf("expected liveLeaf=%d writable and >= bound=%d", liveLeaf, bound)
				}
				savedLive := bytes.Clone(mp.Run(liveLeaf, 1))

				// Corrupt committed rootBuf's Sep[0].Ptr ("z") to point to liveLeaf!
				bl.branch.SetChild(&cfg, rootBuf, 0, liveLeaf)

				// (a) Two-step Put("a/1") + Put("z/0") on victim: Step 1 MUST fail immediately!
				victimPut := NewWriter(cfg, ll.leaf, bl.branch, rootID, mp, nil)
				err1 := victimPut.Put([]byte("a/1"), []byte("step1"))
				if !errors.Is(err1, ErrCorrupt) || !errors.Is(err1, errCommittedRefsWritable) {
					t.Fatalf("Step 1 Put(a/1) err = %v, want errCommittedRefsWritable", err1)
				}
				err2 := victimPut.Put([]byte("z/0"), []byte("clobber-src"))
				if !errors.Is(err2, ErrPoisoned) {
					t.Fatalf("Step 2 Put(z/0) err = %v, want ErrPoisoned", err2)
				}
				if mp.retired[liveLeaf] != 0 || !bytes.Equal(mp.Run(liveLeaf, 1), savedLive) {
					t.Fatalf("liveLeaf retired=%d or mutated!", mp.retired[liveLeaf])
				}

				// (b) Relocate on below-window committed rootID (< bound) pointing to liveLeaf (>= bound)!
				victimRelo := NewWriter(cfg, ll.leaf, bl.branch, rootID, mp, nil)
				_, _, rerr := victimRelo.RelocateRange(bound, ^node.UnitID(0), 16, func(int, int, int) bool { return true }, nil)
				if !errors.Is(rerr, ErrCorrupt) || !errors.Is(rerr, errCommittedRefsWritable) {
					t.Fatalf("Relocate leaf target err = %v, want errCommittedRefsWritable", rerr)
				}
				if mp.retired[liveLeaf] != 0 || !bytes.Equal(mp.Run(liveLeaf, 1), savedLive) {
					t.Fatalf("Relocate mutated or retired liveLeaf!")
				}

				// (c) On 0x05 BranchBuffered, also test below-window committed branch linking a
				// batch-writable sidecar S (both S >= bound AND S < bound)!
				if bl.isBuf {
					bb := node.BranchBuffered{}
					for _, aboveBound := range []bool{true, false} {
						mpS := newMemPager()
						sl0, sl0Buf := mpS.AllocFrames(1, 1)
						clear(sl0Buf)
						ll.leaf.Build(&cfg, sl0Buf, []node.Entry{{Key: []byte("a/0"), Val: []byte("v")}})
						sl1, sl1Buf := mpS.AllocFrames(1, 1)
						clear(sl1Buf)
						ll.leaf.Build(&cfg, sl1Buf, []node.Entry{{Key: []byte("z/0"), Val: []byte("v")}})
						oldSide, oldSideBuf := mpS.AllocFrames(1, 1)
						clear(oldSideBuf)
						node.InitSidecar(&cfg, oldSideBuf)
						sRoot, sRootBuf := mpS.AllocFrames(1, 1)
						clear(sRootBuf)
						bb.Build(&cfg, sRootBuf, []node.Sep{{Key: []byte("z"), Ptr: sl1}}, sl0)
						if ok, err := bb.SetSidecar(&cfg, sRootBuf, oldSideBuf, oldSide); err != nil || !ok {
							t.Fatalf("SetSidecar: ok=%v err=%v", ok, err)
						}
						node.SetSubtreeBuffered(sRootBuf, true)
						mpS.commitAll()

						liveSide, liveSideBuf := mpS.AllocFrames(1, 1)
						clear(liveSideBuf)
						node.InitSidecar(&cfg, liveSideBuf)
						reloBound := liveSide // liveSide >= reloBound
						if !aboveBound {
							reloBound = mpS.next + 10 // liveSide < reloBound (deepest == -1)
						}
						if ok, err := bb.RelinkSidecar(&cfg, sRootBuf, liveSide); err != nil || !ok {
							t.Fatalf("RelinkSidecar: ok=%v err=%v", ok, err)
						}
						vr := NewWriter(cfg, ll.leaf, bb, sRoot, mpS, nil)
						_, _, serr := vr.RelocateRange(reloBound, ^node.UnitID(0), 16, func(int, int, int) bool { return true }, nil)
						if !errors.Is(serr, ErrCorrupt) || !errors.Is(serr, errCommittedRefsWritable) {
							t.Fatalf("Relocate sidecar aboveBound=%v err = %v, want errCommittedRefsWritable", aboveBound, serr)
						}
						if mpS.retired[liveSide] != 0 {
							t.Fatalf("Relocate retired liveSide (aboveBound=%v)", aboveBound)
						}
					}
				}
			})
		}
	}

	// 2. 8 KiB (runUnits == 2) partial multi-unit overlap (W-1 and W+1 against [W, W+2))
	// across Put, DeleteRange (recurse, interior drop, survivor), Drop, DropLenient,
	// collapseUnaryRoot, and Relocate.
	for _, bl := range branches {
		for _, off := range []int{-1, 1} {
			for _, op := range []string{
				"put-sibling",
				"put-direct",
				"rangedel-recurse",
				"rangedel-drop",
				"rangedel-survive",
				"collapse-unary",
				"drop",
				"drop-lenient",
				"relocate",
				"root-overlap-put",
				"root-overlap-delete",
				"root-overlap-rangedel",
				"root-overlap-drop",
				"root-overlap-drop-lenient",
				"root-overlap-relocate",
			} {
				t.Run(fmt.Sprintf("8KiB-partial-overlap/%s/off=%+d/%s", bl.name, off, op), func(t *testing.T) {
					cfg := node.Config{
						PageSize:    8192,
						GroupTarget: 8,
						BufferFence: bl.isBuf,
						SpillDepth:  2,
					}
					cfg.InlineT = cfg.InlineThreshold()
					ll := node.LeafInterleaved{}
					mp := newMemPager()

					l0, l0Buf := mp.AllocFrames(1, 2)
					clear(l0Buf)
					ll.Build(&cfg, l0Buf, []node.Entry{{Key: []byte("a/0"), Val: []byte("va")}})
					l1, l1Buf := mp.AllocFrames(1, 2)
					clear(l1Buf)
					ll.Build(&cfg, l1Buf, []node.Entry{{Key: []byte("m/0"), Val: []byte("vm")}})
					l2, l2Buf := mp.AllocFrames(1, 2)
					clear(l2Buf)
					ll.Build(&cfg, l2Buf, []node.Entry{{Key: []byte("z/0"), Val: []byte("vz")}})
					rootID, rootBuf := mp.AllocFrames(1, 2)
					clear(rootBuf)
					bl.branch.Build(&cfg, rootBuf, []node.Sep{
						{Key: []byte("m"), Ptr: l1},
						{Key: []byte("z"), Ptr: l2},
					}, l0)

					// Allocate one trailing 2-unit committed leaf right before the commit frontier
					// so W-1 is a committed unit whose 2-unit span [W-1, W+1) straddles into [W, W+2)!
					_, padBuf := mp.AllocFrames(1, 2)
					clear(padBuf)
					ll.Build(&cfg, padBuf, []node.Entry{{Key: []byte("m/pad"), Val: []byte("vp")}})
					mp.commitAll()
					bound := mp.next

					// Allocate two contiguous 2-unit writable frames [W, W+4) in one slab
					// (as bulk Load does) so [W+1, W+3) also tests straddling adjacent frames!
					wID, wSlab := mp.AllocFrames(2, 2)
					clear(wSlab)
					ll.Build(&cfg, wSlab[:8192], []node.Entry{{Key: []byte("m/live"), Val: []byte("src")}})
					ll.Build(&cfg, wSlab[8192:], []node.Entry{{Key: []byte("t/live"), Val: []byte("src2")}})
					savedW := bytes.Clone(mp.Run(wID, 2))
					savedW2 := bytes.Clone(mp.Run(wID+2, 2))

					overlapID := node.UnitID(int(wID) + off)
					if mp.Writable(overlapID, 2) != nil {
						t.Fatalf("partial overlap %d+2 unexpectedly Writable", overlapID)
					}
					if got := mp.MaxAllocEpoch(overlapID, 2); got != 2 {
						t.Fatalf("MaxAllocEpoch(%d, 2) = %d, want 2", overlapID, got)
					}

					var tr *Tree
					if strings.HasPrefix(op, "root-overlap-") {
						tr = NewWriter(cfg, ll, bl.branch, overlapID, mp, nil)
					} else {
						// Corrupt middle child Sep[0].Ptr (covering ["m", "z")) to overlapID!
						bl.branch.SetChild(&cfg, rootBuf, 0, overlapID)
						tr = NewWriter(cfg, ll, bl.branch, rootID, mp, nil)
					}

					if op == "drop-lenient" || op == "root-overlap-drop-lenient" {
						var faults int
						var skipped int
						if err := tr.DropLenient(func(_ node.UnitID, units int, err error) {
							if !errors.Is(err, errCommittedRefsWritable) {
								t.Fatalf("DropLenient fault err = %v, want errCommittedRefsWritable", err)
							}
							faults++
							skipped += units
						}); err != nil {
							t.Fatalf("DropLenient failed: %v", err)
						}
						wantSkipped := 0
						for u := 0; u < 2; u++ {
							if mp.MaxAllocEpoch(overlapID+node.UnitID(u), 1) == 0 {
								wantSkipped++
							}
						}
						if (off == -1 && wantSkipped != 1) || (off == 1 && wantSkipped != 0) {
							t.Fatalf("harness epoch mismatch for off=%+d: wantSkipped=%d", off, wantSkipped)
						}
						if faults != 1 || skipped != wantSkipped {
							t.Fatalf("DropLenient faults=%d skipped=%d, want 1 and %d", faults, skipped, wantSkipped)
						}
						if mp.retired[wID] != 0 || mp.retired[wID+1] != 0 || mp.retired[wID+2] != 0 || mp.retired[wID+3] != 0 ||
							!bytes.Equal(mp.Run(wID, 2), savedW) || !bytes.Equal(mp.Run(wID+2, 2), savedW2) {
							t.Fatalf("DropLenient retired or mutated live [W, W+4): retired=(%d,%d,%d,%d)", mp.retired[wID], mp.retired[wID+1], mp.retired[wID+2], mp.retired[wID+3])
						}
						return
					}

					var err error
					switch op {
					case "put-sibling":
						err = tr.Put([]byte("a/1"), []byte("x"))
					case "put-direct", "root-overlap-put":
						err = tr.Put([]byte("m/1"), []byte("x"))
					case "root-overlap-delete":
						_, err = tr.Delete([]byte("m/1"))
					case "rangedel-recurse", "root-overlap-rangedel":
						err = tr.DeleteRange([]byte("m/0"), []byte("m/9"))
					case "rangedel-drop":
						err = tr.DeleteRange([]byte("l"), []byte("z"))
					case "rangedel-survive":
						err = tr.DeleteRange([]byte("a/0"), []byte("a/9"))
					case "collapse-unary":
						// Delete ["a", "m") and ["z", nil) so only middle child overlapID remains on unary root!
						err = tr.DeleteRange([]byte("a"), []byte("m"))
						if err == nil {
							err = tr.DeleteRange([]byte("z"), nil)
						}
					case "drop", "root-overlap-drop":
						err = tr.Drop()
					case "relocate", "root-overlap-relocate":
						_, _, err = tr.RelocateRange(bound, ^node.UnitID(0), 16, func(int, int, int) bool { return true }, nil)
					}
					if !errors.Is(err, ErrCorrupt) || !errors.Is(err, errCommittedRefsWritable) {
						t.Fatalf("%s err = %v, want errCommittedRefsWritable", op, err)
					}
					if mp.retired[wID] != 0 || mp.retired[wID+1] != 0 || mp.retired[wID+2] != 0 || mp.retired[wID+3] != 0 ||
						!bytes.Equal(mp.Run(wID, 2), savedW) || !bytes.Equal(mp.Run(wID+2, 2), savedW2) {
						t.Fatalf("%s retired or mutated live [W, W+4): retired=(%d,%d,%d,%d)", op, mp.retired[wID], mp.retired[wID+1], mp.retired[wID+2], mp.retired[wID+3])
					}
				})
			}
		}
	}
}

// TestCommittedExtentRefsToWritableRunsRejectedAcrossOps verifies that a
// corrupt committed leaf ValExt, leaf KeyExt, or branch SepExtentRef pointing
// to a live batch-allocated multi-unit overflow extent [H, H+2) is rejected
// with errCommittedRefsWritable (never retiring or relocating [H, H+2)) across
// Put (overwriting and sibling key), Delete, collapseUnaryRoot, DeleteRange,
// Drop, Load, DropLenient (0 skipped units charged), and Relocate (both above
// and below the compaction bound).
func TestCommittedExtentRefsToWritableRunsRejectedAcrossOps(t *testing.T) {
	ops := []string{
		"put-overwrite",
		"put-sibling",
		"delete",
		"collapse-unary",
		"rangedel-partial",
		"rangedel-all",
		"drop",
		"load",
		"drop-lenient",
		"relocate-above",
		"relocate-below",
	}
	refKinds := []string{"leaf-valext", "leaf-keyext", "branch-sepext"}

	for _, refKind := range refKinds {
		for _, leafIdx := range []int{0, 1} {
			for _, op := range ops {
				var ll Leaf = node.LeafInterleaved{}
				leafName := "interleaved"
				if leafIdx == 1 {
					ll = node.LeafSegregated{}
					leafName = "segregated"
				}
				t.Run(fmt.Sprintf("%s/%s/%s", refKind, leafName, op), func(t *testing.T) {
					var bl Branch = node.BranchSegregated{}
					cfg := node.Config{PageSize: 4096, GroupTarget: 8}
					cfg.InlineT = cfg.InlineThreshold()
					mp := newMemPager()

					ovfValLen := uint64(node.UnitSize + 300) // 1 head + 2 followers = 3 units
					longKeyA := append([]byte("m/key-"), bytes.Repeat([]byte{'k'}, cfg.InlineT+200)...)
					longSepZ := append([]byte("z/sep-"), bytes.Repeat([]byte{'s'}, cfg.InlineT+200)...)

					// Build a valid committed victim tree (and for collapse-unary, wrap under a 2-child root
					// where deletingPtr0 promotes the committed child carrying the corrupt extent ref!).
					buildCommittedExt := func(content []byte) node.UnitID {
						h, hb, body := mp.AllocExtent(uint64(len(content)))
						clear(hb)
						hb[0] = node.PageOverflowHead
						le.PutUint64(hb[node.ExtentLenOff:], uint64(len(content)))
						copy(body, content)
						return h
					}

					l0, l0Buf := mp.AllocFrames(1, 1)
					clear(l0Buf)
					ll.Build(&cfg, l0Buf, []node.Entry{{Key: []byte("a/0"), Val: []byte("va")}})

					var targetLeaf, targetBranch, rootID node.UnitID
					var oldExtHead node.UnitID
					var livePayload []byte

					switch refKind {
					case "leaf-valext":
						livePayload = bytes.Repeat([]byte{'V'}, int(ovfValLen))
						oldExtHead = buildCommittedExt(bytes.Repeat([]byte{'O'}, int(ovfValLen)))
						targetLeaf, _ = mp.AllocFrames(1, 1)
						tb := mp.Run(targetLeaf, 1)
						clear(tb)
						ll.Build(&cfg, tb, []node.Entry{
							{Key: []byte("m/target"), ValExt: &node.ExtentRef{Page: oldExtHead, Len: ovfValLen}},
							{Key: []byte("m/keep"), Val: []byte("vk")},
						})
						rbID, rb := mp.AllocFrames(1, 1)
						clear(rb)
						bl.Build(&cfg, rb, []node.Sep{{Key: []byte("m"), Ptr: targetLeaf}}, l0)
						rootID = rbID
					case "leaf-keyext":
						tail := longKeyA[cfg.InlineT:]
						livePayload = bytes.Repeat([]byte{'K'}, len(tail))
						oldExtHead = buildCommittedExt(tail)
						targetLeaf, _ = mp.AllocFrames(1, 1)
						tb := mp.Run(targetLeaf, 1)
						clear(tb)
						ll.Build(&cfg, tb, []node.Entry{
							{Key: longKeyA[:cfg.InlineT], KeyExt: &node.KeyExtentRef{Page: oldExtHead, Len: uint32(len(longKeyA))}, Val: []byte("v-ke")},
							{Key: []byte("z/keep"), Val: []byte("vk")},
						})
						rbID, rb := mp.AllocFrames(1, 1)
						clear(rb)
						bl.Build(&cfg, rb, []node.Sep{{Key: []byte("m"), Ptr: targetLeaf}}, l0)
						rootID = rbID
					case "branch-sepext":
						tail := longSepZ[cfg.InlineT:]
						livePayload = bytes.Repeat([]byte{'S'}, len(tail))
						oldExtHead = buildCommittedExt(tail)
						lRight, lRightBuf := mp.AllocFrames(1, 1)
						clear(lRightBuf)
						ll.Build(&cfg, lRightBuf, []node.Entry{{Key: append(bytes.Clone(longSepZ), '1'), Val: []byte("vr")}})
						lMid, lMidBuf := mp.AllocFrames(1, 1)
						clear(lMidBuf)
						ll.Build(&cfg, lMidBuf, []node.Entry{{Key: []byte("m/0"), Val: []byte("vm")}})
						targetBranch, _ = mp.AllocFrames(1, 1)
						tb := mp.Run(targetBranch, 1)
						clear(tb)
						bl.Build(&cfg, tb, []node.Sep{
							{Key: longSepZ[:cfg.InlineT], KeyExt: &node.KeyExtentRef{Page: oldExtHead, Len: uint32(len(longSepZ))}, Ptr: lRight},
						}, lMid)
						if op == "collapse-unary" {
							rbID, rb := mp.AllocFrames(1, 1)
							clear(rb)
							bl.Build(&cfg, rb, []node.Sep{{Key: []byte("m"), Ptr: targetBranch}}, l0)
							rootID = rbID
						} else {
							rootID = targetBranch
						}
					}
					mp.commitAll()
					boundAbove := mp.next

					// Allocate "src"'s live batch-writable overflow extent of the exact same length!
					liveHead := buildCommittedExt(livePayload)
					liveUnits := node.ExtentRunUnits(uint64(len(livePayload)))
					boundBelow := mp.next + 10

					// Remap the committed leaf/branch's extent reference in place to liveHead!
					remapFn := func(id node.UnitID) (node.UnitID, bool) {
						if id == oldExtHead {
							return liveHead, true
						}
						return 0, false
					}
					if targetLeaf != 0 {
						n, err := ll.RemapExtents(&cfg, mp.Run(targetLeaf, 1), remapFn)
						if err != nil || n != 1 {
							t.Fatalf("leaf.RemapExtents: n=%d err=%v", n, err)
						}
					} else {
						n, err := bl.RemapSepExtents(&cfg, mp.Run(targetBranch, 1), remapFn)
						if err != nil || n != 1 {
							t.Fatalf("branch.RemapSepExtents: n=%d err=%v", n, err)
						}
					}

					tr := NewWriter(cfg, ll, bl, rootID, mp, nil)
					checkLiveUnretired := func() {
						t.Helper()
						for u := 0; u < liveUnits; u++ {
							uid := liveHead + node.UnitID(u)
							if mp.retired[uid] != 0 {
								t.Fatalf("%s retired live extent unit %d (%d times)!", op, uid, mp.retired[uid])
							}
						}
					}

					if op == "drop-lenient" {
						var faults, skipped int
						if err := tr.DropLenient(func(id node.UnitID, units int, err error) {
							if id != liveHead || !errors.Is(err, errCommittedRefsWritable) {
								t.Fatalf("DropLenient skip = (%d, %d, %v), want (%d, 0, errCommittedRefsWritable)", id, units, err, liveHead)
							}
							faults++
							skipped += units
						}); err != nil {
							t.Fatalf("DropLenient err: %v", err)
						}
						if faults != 1 || skipped != 0 {
							t.Fatalf("DropLenient faults=%d skipped=%d, want 1 and 0", faults, skipped)
						}
						checkLiveUnretired()
						return
					}

					var err error
					switch op {
					case "put-overwrite":
						switch refKind {
						case "leaf-valext":
							err = tr.Put([]byte("m/target"), []byte("inline-replacement"))
						case "leaf-keyext":
							k := append(bytes.Clone(longKeyA[:cfg.InlineT]), livePayload...)
							err = tr.Put(k, []byte("replace-ke"))
						case "branch-sepext":
							err = tr.Put([]byte("m/0"), []byte("replace-m0"))
						}
					case "put-sibling":
						err = tr.Put([]byte("m/sibling"), []byte("sib"))
					case "delete":
						switch refKind {
						case "leaf-valext":
							_, err = tr.Delete([]byte("m/target"))
						case "leaf-keyext":
							k := append(bytes.Clone(longKeyA[:cfg.InlineT]), livePayload...)
							_, err = tr.Delete(k)
						case "branch-sepext":
							_, err = tr.Delete([]byte("m/0"))
						}
					case "collapse-unary":
						// Delete the sole entry "a/0" in Ptr0 (l0), forcing unary root collapse to promote
						// targetLeaf or targetBranch (still committed on disk) to root!
						_, err = tr.Delete([]byte("a/0"))
					case "rangedel-partial":
						err = tr.DeleteRange([]byte("m"), []byte("z~"))
					case "rangedel-all":
						err = tr.DeleteRange(nil, nil)
					case "drop":
						err = tr.Drop()
					case "load":
						done := false
						err = tr.Load(func() ([]byte, []byte, bool, error) {
							if done {
								return nil, nil, false, nil
							}
							done = true
							return []byte("fresh"), []byte("v"), true, nil
						})
					case "relocate-above":
						_, _, err = tr.RelocateRange(boundAbove, ^node.UnitID(0), 32, func(int, int, int) bool { return true }, nil)
					case "relocate-below":
						_, _, err = tr.RelocateRange(boundBelow, ^node.UnitID(0), 32, func(int, int, int) bool { return true }, nil)
					}
					if !errors.Is(err, ErrCorrupt) || !errors.Is(err, errCommittedRefsWritable) || !strings.Contains(err.Error(), "committed frame references uncommitted writable unit") {
						t.Fatalf("%s err = %v, want errCommittedRefsWritable", op, err)
					}
					checkLiveUnretired()
				})
			}
		}
	}
}

// TestMemPagerExactFrameBoundsStraddlesAndInteriors verifies that memPager
// enforces exact declared frame widths across AllocFrames(32, 1),
// AllocFrames(16, 2), AllocWindowFrames, and AllocExtent (rejecting multi-frame
// straddles, interior units W+1, prefix truncations n < frame, and overflow
// followers across Writable, Run, Frame, ReadJudged, Shadow, and Readable),
// and that trees reject cross-geometry straddles/interiors with
// errCommittedRefsWritable.
func TestMemPagerExactFrameBoundsStraddlesAndInteriors(t *testing.T) {
	mp := newMemPager()
	s1, _ := mp.AllocFrames(32, 1)
	s2, _ := mp.AllocFrames(16, 2)
	sw, _, ok := mp.AllocWindowFrames(4, 2)
	if !ok {
		t.Fatal("AllocWindowFrames refused")
	}
	extHead, hb, body := mp.AllocExtent(uint64(2*memUnitSize + 100))
	clear(hb)
	hb[0] = node.PageOverflowHead
	le.PutUint64(hb[node.ExtentLenOff:], uint64(2*memUnitSize+100))
	for i := range body {
		body[i] = 0x5c
	}

	// Exact frame heads succeed; multi-frame straddles fail.
	if mp.Writable(s1, 1) == nil || mp.Run(s1, 1) == nil || !mp.Readable(s1, 1) {
		t.Fatal("s1 single-unit head rejected")
	}
	if mp.Writable(s1, 2) != nil || mp.Run(s1, 2) != nil || mp.Readable(s1, 2) {
		t.Fatal("s1 2-frame straddle accepted")
	}
	if _, err := mp.Frame(s1, 2); err == nil {
		t.Fatal("Frame(s1, 2) straddle accepted")
	}
	if _, err := mp.ReadJudged(nil, s1, 2); err == nil {
		t.Fatal("ReadJudged(s1, 2) straddle accepted")
	}
	if _, _, err := mp.Shadow(s1, 2); err == nil {
		t.Fatal("Shadow(s1, 2) straddle accepted")
	}

	// 8 KiB frames (AllocFrames(16, 2) and AllocWindowFrames(4, 2)):
	// head n=2 succeeds; prefix n=1, straddle n=4, interior +1 (n=1 or n=2) fail.
	for _, base := range []node.UnitID{s2, sw} {
		if mp.Writable(base, 2) == nil || mp.Run(base, 2) == nil || !mp.Readable(base, 2) {
			t.Fatalf("base %d 2-unit head rejected", base)
		}
		for _, bad := range []struct {
			id node.UnitID
			n  int
		}{
			{base, 1},     // prefix truncation
			{base, 4},     // 2-frame straddle
			{base + 1, 1}, // interior unit as 4 KiB
			{base + 1, 2}, // interior straddle into next 8 KiB frame
		} {
			if mp.Writable(bad.id, bad.n) != nil || mp.Run(bad.id, bad.n) != nil || mp.Readable(bad.id, bad.n) {
				t.Fatalf("bad (%d, %d) accepted by Writable/Run/Readable", bad.id, bad.n)
			}
			if _, err := mp.Frame(bad.id, bad.n); err == nil {
				t.Fatalf("Frame(%d, %d) accepted", bad.id, bad.n)
			}
			if _, err := mp.ReadJudged(nil, bad.id, bad.n); err == nil {
				t.Fatalf("ReadJudged(%d, %d) accepted", bad.id, bad.n)
			}
			if _, _, err := mp.Shadow(bad.id, bad.n); err == nil {
				t.Fatalf("Shadow(%d, %d) accepted", bad.id, bad.n)
			}
		}
	}

	// Overflow extent: head n=1 frame + Readable(extHead, 4) + ExtentBody succeed;
	// head n=2 frame and follower n=1 fail.
	if mp.Writable(extHead, 1) == nil || !mp.Readable(extHead, 4) || mp.Readable(extHead, 5) {
		t.Fatal("extHead 1-unit frame or 4-unit Readable rejected")
	}
	if got, err := mp.ExtentBody(extHead, hb, uint64(2*memUnitSize+100)); err != nil || len(got) != 2*memUnitSize+100 {
		t.Fatalf("ExtentBody: len=%d err=%v", len(got), err)
	}
	if mp.Writable(extHead, 2) != nil || mp.Run(extHead, 2) != nil {
		t.Fatal("extHead 2-unit frame accepted")
	}
	if mp.Writable(extHead+1, 1) != nil || mp.Run(extHead+1, 1) != nil || mp.Readable(extHead+1, 1) {
		t.Fatal("overflow follower accepted as frame")
	}

	// Tree-level cross-geometry rejection: an 8 KiB tree whose committed root
	// references [s1, s1+2) across a 32x1-unit slab, and a 4 KiB tree whose
	// committed root references s2 (prefix n=1) or s2+1 (interior n=1) of an
	// 8 KiB frame, must both fail with errCommittedRefsWritable even when
	// ResetWriter initializes from a dirty root (rootMaxEpoch = 2).
	mpT := newMemPager()
	slab4, _ := mpT.AllocFrames(32, 1)
	slab8, _ := mpT.AllocFrames(16, 2)

	cfg8 := node.Config{PageSize: 8192, GroupTarget: 8}
	tr8 := NewWriter(cfg8, node.LeafInterleaved{}, node.BranchPlain{}, slab4, mpT, nil)
	if _, _, err := tr8.Get([]byte("k")); !errors.Is(err, errCommittedRefsWritable) {
		t.Fatalf("8K tree on 32x4K slab Get err = %v, want errCommittedRefsWritable", err)
	}
	if err := tr8.Put([]byte("k"), []byte("v")); !errors.Is(err, errCommittedRefsWritable) {
		t.Fatalf("8K tree on 32x4K slab Put err = %v, want errCommittedRefsWritable", err)
	}

	cfg4 := node.Config{PageSize: 4096, GroupTarget: 8}
	for _, target := range []node.UnitID{slab8, slab8 + 1} {
		tr4 := NewWriter(cfg4, node.LeafInterleaved{}, node.BranchPlain{}, target, mpT, nil)
		if _, _, err := tr4.Get([]byte("k")); !errors.Is(err, errCommittedRefsWritable) {
			t.Fatalf("4K tree on 8K unit %d Get err = %v, want errCommittedRefsWritable", target, err)
		}
		if err := tr4.Put([]byte("k"), []byte("v")); !errors.Is(err, errCommittedRefsWritable) {
			t.Fatalf("4K tree on 8K unit %d Put err = %v, want errCommittedRefsWritable", target, err)
		}
	}
}

// TestWriteTxReadAndProbeEpochMonotonicity verifies that write-transaction
// read and presence-probe paths (Get plain/quiescent/hintProbe/buffered
// in-page sid/sidecar chain/checkNextOnStop, Delete present/absent on buffered
// and unbuffered trees, Cursor plain/pinned-leaf/SetSuffixBounds/mergeCursor,
// and EstimateSpan) enforce non-increasing allocation epochs starting from
// t.rootMaxEpoch while read-only NewReader views incur zero false rejections.
func TestWriteTxReadAndProbeEpochMonotonicity(t *testing.T) {
	// 1. ResetWriterBound on a corrupt committed root pointing to a live Epoch-2
	// root (both unbuffered and buffered, with SuffixWidth > 0 for SetSuffixBounds).
	for _, buffered := range []bool{false, true} {
		t.Run(fmt.Sprintf("corrupt-root-bound/buffered=%v", buffered), func(t *testing.T) {
			cfg := node.Config{
				PageSize:    4096,
				GroupTarget: 8,
				SuffixWidth: 4,
				Checksums:   false,
				BufferFence: buffered,
				SpillDepth:  2,
			}
			ll := node.LeafInterleaved{}
			var bl Branch = node.BranchSegregated{}
			var bb BufferedBranch
			if buffered {
				bl = node.BranchBuffered{}
				bb = node.BranchBuffered{}
			}
			cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
			cfg.InlineT = cfg.InlineThreshold()

			mp := newMemPager()
			mp.commitAll()

			// Build a live Epoch-2 multi-leaf tree "src" in the open batch.
			src := NewWriter(cfg, ll, bl, 0, mp, nil)
			for i := 0; i < 24; i++ {
				k := fmt.Sprintf("k/%04d/0001", i)
				if err := src.Put([]byte(k), bytes.Repeat([]byte{'v'}, 260)); err != nil {
					t.Fatal(err)
				}
			}
			liveRoot := src.Root()
			if mp.MaxAllocEpoch(liveRoot, 1) != 2 {
				t.Fatalf("liveRoot %d epoch = %d, want 2", liveRoot, mp.MaxAllocEpoch(liveRoot, 1))
			}

			// Bind victim via ResetWriterBound (as pando does from a committed RegRecord.Root).
			openVictim := func() *Tree {
				v := &Tree{}
				v.ResetWriterBound(cfg, ll, bl, bb, liveRoot, mp, nil)
				return v
			}

			if _, _, err := openVictim().Get([]byte("k/0000/0001")); !errors.Is(err, errCommittedRefsWritable) {
				t.Fatalf("Get err = %v, want errCommittedRefsWritable", err)
			}
			if _, err := openVictim().Delete([]byte("k/0000/0001")); !errors.Is(err, errCommittedRefsWritable) {
				t.Fatalf("Delete present err = %v, want errCommittedRefsWritable", err)
			}
			if _, err := openVictim().Delete([]byte("k/9999/0001")); !errors.Is(err, errCommittedRefsWritable) {
				t.Fatalf("Delete absent err = %v, want errCommittedRefsWritable", err)
			}
			for _, bnds := range [][2][]byte{
				{nil, nil},
				{nil, []byte("k/0010/0001")},
				{[]byte("k/0002/0001"), nil},
				{[]byte("k/0002/0001"), []byte("k/0010/0001")},
			} {
				if _, err := openVictim().EstimateSpan(bnds[0], bnds[1]); !errors.Is(err, errCommittedRefsWritable) {
					t.Fatalf("EstimateSpan(%q,%q) err = %v, want errCommittedRefsWritable", bnds[0], bnds[1], err)
				}
			}
			for _, sfxMode := range []string{"none", "match", "empty"} {
				v := openVictim()
				for _, step := range []func(*Cursor) bool{
					(*Cursor).First,
					(*Cursor).Last,
					func(c *Cursor) bool { return c.SeekGE([]byte("k/0005/0001")) },
					func(c *Cursor) bool { return c.SeekLT([]byte("k/0005/0001")) },
				} {
					c := v.Cursor()
					switch sfxMode {
					case "match":
						c.SetSuffixBounds([]byte("0000"), []byte("0009"))
					case "empty":
						c.SetSuffixBounds([]byte("9999"), []byte("0000"))
					}
					if step(c) || !errors.Is(c.Err(), errCommittedRefsWritable) {
						t.Fatalf("Cursor (%s) err = %v, want errCommittedRefsWritable", sfxMode, c.Err())
					}
				}
			}
		})
	}

	// 2. Write-tx read paths over committed tree with corrupt leaf ValExt, leaf KeyExt
	// (including hintProbe and pinned-leaf SeekGroup!), branch SepExtentRef, and
	// buffered branch in-page hit sid + early sidecar hit SidecarNext!
	t.Run("corrupt-child-extent-and-sidecar-reads", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 2, InlineT: 64}
		ll, bl := node.LeafInterleaved{}, node.BranchSegregated{}
		cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()

		mp := newMemPager()
		buildExt := func(payload []byte) node.UnitID {
			h, hb, body := mp.AllocExtent(uint64(len(payload)))
			clear(hb)
			hb[0] = node.PageOverflowHead
			le.PutUint64(hb[node.ExtentLenOff:], uint64(len(payload)))
			copy(body, payload)
			return h
		}

		longPfx := append([]byte("m/"), bytes.Repeat([]byte{'P'}, 62)...) // exact 64B InlineT resident prefix!
		key1 := append(bytes.Clone(longPfx), bytes.Repeat([]byte{'1'}, 40)...)
		key2 := append(bytes.Clone(longPfx), bytes.Repeat([]byte{'5'}, 40)...)
		key3 := append(bytes.Clone(longPfx), bytes.Repeat([]byte{'9'}, 40)...)
		ovfVal := bytes.Repeat([]byte{'V'}, 4500)

		extV := buildExt(ovfVal)
		extK1 := buildExt(key1[64:])
		extK2 := buildExt(key2[64:])
		extK3 := buildExt(key3[64:])

		l0, l0Buf := mp.AllocFrames(1, 1)
		clear(l0Buf)
		ll.Build(&cfg, l0Buf, []node.Entry{
			{Key: []byte("a/0"), Val: []byte("va0")},
			{Key: []byte("a/1"), Val: []byte("va1")},
		})

		// Leaf l1 has GroupTarget=2: group 0 starts with "m/0" (ValExt), "m/1";
		// group 1 starts with key2 (KeyExt restart!), key3 (KeyExt).
		l1, l1Buf := mp.AllocFrames(1, 1)
		clear(l1Buf)
		ll.Build(&cfg, l1Buf, []node.Entry{
			{Key: []byte("m/0"), ValExt: &node.ExtentRef{Page: extV, Len: uint64(len(ovfVal))}},
			{Key: []byte("m/1"), Val: []byte("vm1")},
			{Key: key1[:64], KeyExt: &node.KeyExtentRef{Page: extK1, Len: uint32(len(key1))}, Val: []byte("vk1")},
			{Key: key2[:64], KeyExt: &node.KeyExtentRef{Page: extK2, Len: uint32(len(key2))}, Val: []byte("vk2")},
			{Key: key3[:64], KeyExt: &node.KeyExtentRef{Page: extK3, Len: uint32(len(key3))}, Val: []byte("vk3")},
		})

		rootID, rootBuf := mp.AllocFrames(1, 1)
		clear(rootBuf)
		bl.Build(&cfg, rootBuf, []node.Sep{{Key: []byte("m"), Ptr: l1}}, l0)
		mp.commitAll()

		// Allocate live Epoch-2 replacements for extV and extK2 (group-2 restart key!) in open batch.
		liveExtV := buildExt(bytes.Repeat([]byte{'L'}, len(ovfVal)))
		liveExtK2 := buildExt(bytes.Repeat([]byte{'5'}, 40))

		_, err := ll.RemapExtents(&cfg, l1Buf, func(id node.UnitID) (node.UnitID, bool) {
			switch id {
			case extV:
				return liveExtV, true
			case extK2:
				return liveExtK2, true
			}
			return 0, false
		})
		if err != nil {
			t.Fatal(err)
		}

		tr := &Tree{}
		tr.ResetWriterBound(cfg, ll, bl, nil, rootID, mp, nil)

		// First Get("m/1") arms hintID = l1 (hintEpoch = 0) cleanly!
		if v, ok, err := tr.Get([]byte("m/1")); err != nil || !ok || string(v) != "vm1" {
			t.Fatalf("Get(m/1) = (%q, %v, %v)", v, ok, err)
		}
		// Second Get("m/0") hits hintProbe on l1 and reads ValExt -> must reject liveExtV!
		if _, _, err := tr.Get([]byte("m/0")); !errors.Is(err, errCommittedRefsWritable) {
			t.Fatalf("hintProbe Get(m/0) ValExt err = %v, want errCommittedRefsWritable", err)
		}
		// Third Get(probe tying longPfx) hits hintProbe -> SeekGroup/Search tcFn -> must reject liveExtK2!
		probeTie := append(bytes.Clone(longPfx), bytes.Repeat([]byte{'4'}, 40)...)
		if _, _, err := tr.Get(probeTie); !errors.Is(err, errCommittedRefsWritable) {
			t.Fatalf("Get(probeTie) KeyExt err = %v, want errCommittedRefsWritable", err)
		}

		// Cursor: First -> SeekGE("m/0") lands on group 0 of l1 (pinning leaf l1 with leafEpoch=0);
		// Value() rejects liveExtV, and pinned-leaf SeekGE(probeTie) rejects liveExtK2 in SeekGroup!
		c := tr.Cursor()
		if !c.SeekGE([]byte("m/0")) {
			t.Fatalf("SeekGE(m/0) failed: %v", c.Err())
		}
		if _, err := c.Value(); !errors.Is(err, errCommittedRefsWritable) {
			t.Fatalf("Cursor.Value() ValExt err = %v, want errCommittedRefsWritable", err)
		}
		if c.SeekGE(probeTie) || !errors.Is(c.Err(), errCommittedRefsWritable) {
			t.Fatalf("pinned Cursor.SeekGE(probeTie) err = %v, want errCommittedRefsWritable", c.Err())
		}
		// EstimateSpan tying group restart KeyExt must also reject liveExtK2!
		if _, err := tr.EstimateSpan([]byte("a/0"), probeTie); !errors.Is(err, errCommittedRefsWritable) {
			t.Fatalf("EstimateSpan KeyExt err = %v, want errCommittedRefsWritable", err)
		}

		// Read-only NewReader over the exact same pages sees t.w == nil (no batch-epoch check).
		rd := NewReader(cfg, ll, bl, rootID, mp)
		if v, ok, err := rd.Get([]byte("m/0")); err != nil || !ok || len(v) != len(ovfVal) {
			t.Fatalf("NewReader Get(m/0) = (len=%d, %v, %v)", len(v), ok, err)
		}
	})

	t.Run("buffered-inpage-hit-sid-and-early-chain-next-epoch", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 8, SpillDepth: 3, BufferFence: true}
		ll, bl := node.LeafInterleaved{}, node.BranchBuffered{}
		cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
		cfg.InlineT = cfg.InlineThreshold()

		mp := newMemPager()
		l0, l0Buf := mp.AllocFrames(1, 1)
		clear(l0Buf)
		ll.Build(&cfg, l0Buf, []node.Entry{{Key: []byte("a/0"), Val: []byte("va")}})
		l1, l1Buf := mp.AllocFrames(1, 1)
		clear(l1Buf)
		ll.Build(&cfg, l1Buf, []node.Entry{{Key: []byte("z/0"), Val: []byte("vz")}})

		sHead, sHeadBuf := mp.AllocFrames(1, 1)
		clear(sHeadBuf)
		node.InitSidecar(&cfg, sHeadBuf)

		rootID, rootBuf := mp.AllocFrames(1, 1)
		clear(rootBuf)
		bl.Build(&cfg, rootBuf, []node.Sep{{Key: []byte("m"), Ptr: l1}}, l0)
		if !setSidecar(bl, &cfg, rootBuf, sHeadBuf, sHead) {
			t.Fatal("setSidecar")
		}
		if !appendMessage(bl, &cfg, rootBuf, node.Msg{Op: opPut, Key: []byte("a/side"), Val: []byte("vs")}) {
			t.Fatal("appendMessage")
		}
		if !spillMessage(bl, &cfg, rootBuf, sHeadBuf, &node.Scratch{}, node.Msg{Op: opPut, Key: []byte("a/inpage"), Val: []byte("vi")}) {
			t.Fatal("spillMessage")
		}
		node.SetSubtreeBuffered(rootBuf, true)
		mp.commitAll()

		// Allocate a live Epoch-2 sidecar in the open batch.
		liveSide, liveSideBuf := mp.AllocFrames(1, 1)
		clear(liveSideBuf)
		node.InitSidecar(&cfg, liveSideBuf)

		// (a) Early hit in sHead ("a/side") whose SidecarNext points to liveSide!
		node.SetSidecarNext(sHeadBuf, liveSide)
		tr := &Tree{}
		tr.ResetWriterBound(cfg, ll, bl, bl, rootID, mp, nil)
		if _, _, err := tr.Get([]byte("a/side")); !errors.Is(err, errCommittedRefsWritable) {
			t.Fatalf("Get(a/side) checkNextOnStop err = %v, want errCommittedRefsWritable", err)
		}
		// mergeCursor pushLevel must also reject sHead -> liveSide!
		c := tr.Cursor()
		if c.First() || !errors.Is(c.Err(), errCommittedRefsWritable) {
			t.Fatalf("mergeCursor First err = %v, want errCommittedRefsWritable", c.Err())
		}

		// (b) In-page hit ("a/inpage") when root's direct sidecar link points to liveSide!
		if ok, err := bl.RelinkSidecar(&cfg, rootBuf, liveSide); err != nil || !ok {
			t.Fatalf("RelinkSidecar: ok=%v err=%v", ok, err)
		}
		if _, _, err := tr.Get([]byte("a/inpage")); !errors.Is(err, errCommittedRefsWritable) {
			t.Fatalf("Get(a/inpage) direct sid epoch err = %v, want errCommittedRefsWritable", err)
		}
	})
}

// TestDropLenientEpochRejectionDedupAndCommittedUnitCount verifies that:
//  1. Multiple corrupt pointers (duplicate child pointers and duplicate branch
//     sidecar links) to the same epoch-rejected target frame W or partial
//     overlap [W-1, W+1) dispatch through unreadable, deduplicate via rejected
//     to emit 1 fault per distinct target, and count only unretired committed units.
//  2. Corrupt extent references straddling committed and batch-dirty units
//     charge only unretired committed units to SkippedUnits.
func TestDropLenientEpochRejectionDedupAndCommittedUnitCount(t *testing.T) {
	t.Run("duplicate-child-and-sidecar-pointers-dedup-and-exact-committed-units", func(t *testing.T) {
		cfg := node.Config{PageSize: 8192, GroupTarget: 8, SpillDepth: 2, BufferFence: true}
		ll, bl := node.LeafInterleaved{}, node.BranchBuffered{}
		cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
		cfg.InlineT = cfg.InlineThreshold()

		for _, off := range []int{0, -1} {
			mp := newMemPager()
			l0, l0Buf := mp.AllocFrames(1, 2)
			clear(l0Buf)
			ll.Build(&cfg, l0Buf, []node.Entry{{Key: []byte("a/0"), Val: []byte("va")}})

			b1, b1Buf := mp.AllocFrames(1, 2)
			clear(b1Buf)
			b2, b2Buf := mp.AllocFrames(1, 2)
			clear(b2Buf)
			rootID, rootBuf := mp.AllocFrames(1, 2)
			clear(rootBuf)
			bl.Build(&cfg, rootBuf, []node.Sep{{Key: []byte("r"), Ptr: b2}}, b1)
			node.SetSubtreeBuffered(rootBuf, true)

			// Trailing committed 2-unit leaf right before commit frontier so W-1 is committed & unretired!
			_, padBuf := mp.AllocFrames(1, 2)
			clear(padBuf)
			ll.Build(&cfg, padBuf, []node.Entry{{Key: []byte("p/0"), Val: []byte("vp")}})
			mp.commitAll()

			// Live dirty 2-unit frame [W, W+2) and live dirty sidecar [S, S+2).
			wID, wBuf := mp.AllocFrames(1, 2)
			clear(wBuf)
			ll.Build(&cfg, wBuf, []node.Entry{{Key: []byte("live"), Val: []byte("v")}})
			sID, sBuf := mp.AllocFrames(1, 2)
			clear(sBuf)
			node.InitSidecar(&cfg, sBuf)

			badChild := node.UnitID(int(wID) + off)
			badSide := node.UnitID(int(sID) + off)

			// Both b1 and b2 link badSide (2 duplicate sidecar pointers!) AND point 3 child slots to badChild!
			bl.Build(&cfg, b1Buf, []node.Sep{{Key: []byte("m"), Ptr: badChild}}, badChild)
			if !setSidecar(bl, &cfg, b1Buf, sBuf, sID) {
				t.Fatal("setSidecar b1")
			}
			if ok, err := bl.RelinkSidecar(&cfg, b1Buf, badSide); err != nil || !ok {
				t.Fatalf("RelinkSidecar b1: %v", err)
			}
			node.SetSubtreeBuffered(b1Buf, true)

			bl.Build(&cfg, b2Buf, []node.Sep{{Key: []byte("t"), Ptr: badChild}}, l0)
			if !setSidecar(bl, &cfg, b2Buf, sBuf, sID) {
				t.Fatal("setSidecar b2")
			}
			if ok, err := bl.RelinkSidecar(&cfg, b2Buf, badSide); err != nil || !ok {
				t.Fatalf("RelinkSidecar b2: %v", err)
			}
			node.SetSubtreeBuffered(b2Buf, true)

			tr := &Tree{}
			tr.ResetWriterBound(cfg, ll, bl, bl, rootID, mp, nil)
			faultCounts := map[node.UnitID]int{}
			totalSkipped := 0
			if err := tr.DropLenient(func(id node.UnitID, units int, ferr error) {
				if !errors.Is(ferr, errCommittedRefsWritable) {
					t.Fatalf("off=%d DropLenient fault (%d, %d): %v", off, id, units, ferr)
				}
				faultCounts[id]++
				totalSkipped += units
			}); err != nil {
				t.Fatalf("off=%d DropLenient err: %v", off, err)
			}
			// 3 pointers to badChild + 2 pointers to badSide must emit 1 fault each (2 total)!
			if len(faultCounts) != 2 || faultCounts[badChild] != 1 || faultCounts[badSide] != 1 {
				t.Fatalf("off=%d faultCounts = %v, want {%d:1, %d:1}", off, faultCounts, badChild, badSide)
			}
			// For off=0: [W,W+2) and [S,S+2) are 100% dirty -> 0 skipped.
			// For off=-1: [W-1,W+1) has 1 committed unretired unit (W-1) + 1 dirty unit (W),
			// while [S-1,S+1) = [W+1,S+1) has 2 dirty units -> 1 skipped total!
			wantSkipped := 0
			if off == -1 {
				wantSkipped = 1
			}
			if totalSkipped != wantSkipped {
				t.Fatalf("off=%d totalSkipped = %d, want %d", off, totalSkipped, wantSkipped)
			}
			for _, u := range []node.UnitID{wID, wID + 1, sID, sID + 1} {
				if mp.retired[u] != 0 {
					t.Fatalf("off=%d retired live dirty unit %d", off, u)
				}
			}
		}
	})

	t.Run("straddling-extent-ref-counts-only-committed-units", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 8}
		ll, bl := node.LeafInterleaved{}, node.BranchSegregated{}
		cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
		cfg.InlineT = cfg.InlineThreshold()

		mp := newMemPager()
		leafID, leafBuf := mp.AllocFrames(1, 1)
		clear(leafBuf)
		// Place a 2-unit committed extent [extHead, extHead+2) right at the end of committed space
		// so [extHead, extHead+3) straddles 2 committed units + 1 dirty unit!
		extHead, hb, body := mp.AllocExtent(3000) // 1 head + 1 follower = 2 committed units
		clear(hb)
		hb[0] = node.PageOverflowHead
		le.PutUint64(hb[node.ExtentLenOff:], 3000)
		clear(body)

		// Corrupt entry's ValExt claims 5000 bytes (1 head + 2 followers = 3 units: [extHead, extHead+3))!
		ll.Build(&cfg, leafBuf, []node.Entry{
			{Key: []byte("k"), ValExt: &node.ExtentRef{Page: extHead, Len: 5000}},
		})
		mp.commitAll()

		// Allocate a live dirty frame right at extHead+2!
		dirtyID, dirtyBuf := mp.AllocFrames(1, 1)
		if dirtyID != extHead+2 {
			t.Fatalf("dirtyID = %d, want %d", dirtyID, extHead+2)
		}
		clear(dirtyBuf)
		ll.Build(&cfg, dirtyBuf, []node.Entry{{Key: []byte("live"), Val: []byte("v")}})

		tr := &Tree{}
		tr.ResetWriterBound(cfg, ll, bl, nil, leafID, mp, nil)
		faults, skipped := 0, 0
		if err := tr.DropLenient(func(id node.UnitID, units int, ferr error) {
			if id != extHead || !errors.Is(ferr, errCommittedRefsWritable) {
				t.Fatalf("extent skip = (%d, %d, %v)", id, units, ferr)
			}
			faults++
			skipped += units
		}); err != nil {
			t.Fatalf("DropLenient: %v", err)
		}
		if faults != 1 || skipped != 2 {
			t.Fatalf("straddling extent faults=%d skipped=%d, want 1 and 2 (2 committed + 0 dirty)", faults, skipped)
		}
		if mp.retired[dirtyID] != 0 {
			t.Fatal("dirty unit retired")
		}
	})

	t.Run("retired-overflow-extent-units-in-dropSet-excluded-from-skipped-units", func(t *testing.T) {
		// 1. On both 4 KiB (runUnits == 1 -> target E+1 lies 100% inside retired [E, E+3) -> 0 SkippedUnits)
		// and 8 KiB (runUnits == 2 -> target E+1 lies 100% inside [E, E+3) -> 0 SkippedUnits, while target
		// K+2 straddles K+2 in [K, K+3) + K+3 unretired committed -> 1 SkippedUnits!), verify DropLenient
		// excludes committed overflow-extent units already retired into t.dropSet across both corrupt child
		// pointers and corrupt buffered-branch sidecar pointers!
		for _, pageSize := range []int{4096, 8192} {
			runUnits := pageSize / 4096
			cfg := node.Config{
				PageSize:    pageSize,
				GroupTarget: 8,
				SpillDepth:  2,
				BufferFence: true,
			}
			ll, bl := node.LeafInterleaved{}, node.BranchBuffered{}
			cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
			cfg.InlineT = cfg.InlineThreshold()

			mp := newMemPager()
			mp.judgeErr = map[node.UnitID]error{}

			// Commit leaf 0 holding a 3-unit value extent [valExt, valExt+3) and a 3-unit key extent [keyExt, keyExt+3),
			// followed immediately by 1 unretired committed pad unit right at keyExt+3 so 8 KiB [keyExt+2, keyExt+4)
			// straddles 1 retired extent unit (keyExt+2) + 1 unretired committed unit (keyExt+3)!
			extBodyLen := uint64(4096 + 300) // 1 head + 2 followers = 3 units
			valExt, vhb, vbody := mp.AllocExtent(extBodyLen)
			clear(vhb)
			vhb[0] = node.PageOverflowHead
			le.PutUint64(vhb[node.ExtentLenOff:], extBodyLen)
			clear(vbody)

			longKey := append([]byte("a/long-"), bytes.Repeat([]byte{'k'}, cfg.InlineT+int(extBodyLen))...)
			keyTailLen := uint64(len(longKey) - cfg.InlineT)
			keyExt, khb, kbody := mp.AllocExtent(keyTailLen)
			clear(khb)
			khb[0] = node.PageOverflowHead
			le.PutUint64(khb[node.ExtentLenOff:], keyTailLen)
			copy(kbody, longKey[cfg.InlineT:])

			padCommitted, padBuf := mp.AllocFrames(1, 1)
			if padCommitted != keyExt+node.UnitID(node.ExtentRunUnits(keyTailLen)) {
				t.Fatalf("unexpected padCommitted=%d after keyExt=%d", padCommitted, keyExt)
			}
			clear(padBuf)
			padBuf[0] = byte(node.PageLeafInterleaved)

			l0, l0Buf := mp.AllocFrames(1, runUnits)
			clear(l0Buf)
			ll.Build(&cfg, l0Buf, []node.Entry{
				{Key: []byte("a/0"), ValExt: &node.ExtentRef{Page: valExt, Len: extBodyLen}},
				{Key: longKey[:cfg.InlineT], KeyExt: &node.KeyExtentRef{Page: keyExt, Len: uint32(len(longKey))}, Val: []byte("vk")},
			})

			rightBranch, rbBuf := mp.AllocFrames(1, runUnits)
			clear(rbBuf)
			dummySide, dsBuf := mp.AllocFrames(1, runUnits)
			clear(dsBuf)
			node.InitSidecar(&cfg, dsBuf)

			// Right sibling branch (visited AFTER leaf 0 retires [valExt, valExt+3) and [keyExt, keyExt+4) into t.dropSet!)
			// has sidecar pointer -> valExt+1 (100% inside retired [valExt, valExt+3)!)
			// and child pointers -> valExt+1 (0 unretired units) and keyTailLast (straddling keyTailLast + padCommitted on 8 KiB!).
			keyUnits := node.ExtentRunUnits(keyTailLen)
			keyTailLast := keyExt + node.UnitID(keyUnits-1)
			bl.Build(&cfg, rbBuf, []node.Sep{{Key: []byte("t"), Ptr: keyTailLast}}, valExt+1)
			if !setSidecar(bl, &cfg, rbBuf, dsBuf, dummySide) {
				t.Fatal("setSidecar rightBranch")
			}
			if ok, err := bl.RelinkSidecar(&cfg, rbBuf, valExt+1); err != nil || !ok {
				t.Fatalf("RelinkSidecar rightBranch: %v", err)
			}
			node.SetSubtreeBuffered(rbBuf, true)

			rootID, rootBuf := mp.AllocFrames(1, runUnits)
			clear(rootBuf)
			bl.Build(&cfg, rootBuf, []node.Sep{{Key: []byte("m"), Ptr: rightBranch}}, l0)
			node.SetSubtreeBuffered(rootBuf, true)
			mp.commitAll()

			tr := &Tree{}
			tr.ResetWriterBound(cfg, ll, bl, bl, rootID, mp, nil)
			skippedByID := map[node.UnitID]int{}
			faultCount := 0
			if err := tr.DropLenient(func(id node.UnitID, units int, _ error) {
				faultCount++
				skippedByID[id] += units
			}); err != nil {
				t.Fatalf("pageSize=%d DropLenient: %v", pageSize, err)
			}

			// valExt+1 was named TWICE (once by rightBranch's sidecar link, once by Ptr0) -> deduplicated to 1 fault with 0 SkippedUnits!
			// keyTailLast was named ONCE: on 4 KiB (runUnits=1) [keyTailLast, keyTailLast+1) is in t.dropSet -> 0 SkippedUnits;
			// on 8 KiB (runUnits=2) [keyTailLast, keyTailLast+2) = {keyTailLast (retired), padCommitted (unretired)} -> 1 SkippedUnits!
			wantStraddle := runUnits - 1
			if faultCount != 2 || skippedByID[valExt+1] != 0 || skippedByID[keyTailLast] != wantStraddle {
				t.Fatalf("pageSize=%d faultCount=%d skippedByID=%v, want 2 faults with {%d:0, %d:%d}",
					pageSize, faultCount, skippedByID, valExt+1, keyTailLast, wantStraddle)
			}
		}

		// 2. Plain (!Checksums && !Encrypted) retireExtent headPage/length refusal overlapping
		// already-retired t.dropSet extent units AND ancestor branch in seen!
		cfg := node.Config{PageSize: 4096, GroupTarget: 8, Checksums: false}
		ll, bl := node.LeafInterleaved{}, node.BranchSegregated{}
		cfg.LeafType, cfg.BranchType = ll.Type(), bl.Type()
		cfg.InlineT = cfg.InlineThreshold()

		mp := newMemPager()
		extLen := uint64(4096 + 200) // 3 units [e0, e0+3)
		e0, ehb0, ebody0 := mp.AllocExtent(extLen)
		clear(ehb0)
		ehb0[0] = node.PageOverflowHead
		le.PutUint64(ehb0[node.ExtentLenOff:], extLen)
		clear(ebody0)

		// Unretired committed frame right at e0+3 so corrupt 3-unit ValExt{Page: e0+1, Len: extLen} ([e0+1, e0+4))
		// has 2 units already in t.dropSet (e0+1, e0+2) and 1 genuinely unretired committed unit (e0+3)!
		unret, unretBuf := mp.AllocFrames(1, 1)
		if unret != e0+3 {
			t.Fatalf("unret = %d, want %d", unret, e0+3)
		}
		clear(unretBuf)
		unretBuf[0] = byte(node.PageLeafInterleaved)

		l0, l0Buf := mp.AllocFrames(1, 1)
		clear(l0Buf)
		ll.Build(&cfg, l0Buf, []node.Entry{
			{Key: []byte("a/0"), ValExt: &node.ExtentRef{Page: e0, Len: extLen}},
		})

		l1, l1Buf := mp.AllocFrames(1, 1)
		clear(l1Buf)
		rootID, rootBuf := mp.AllocFrames(1, 1)
		clear(rootBuf)
		// l1 has two corrupt ValExts on a plain store:
		// - ValExt{Page: unret, Len: 100} ([unret, unret+2) = {e0+3 unretired, l0 retired!}) -> headPage(unret) fails (0x01 != 0x06) -> 1 SkippedUnit!
		// - ValExt{Page: rootID, Len: 100} ([rootID, rootID+1)? No, Len=100 is 2 units [rootID, rootID+2); use rootID as last allocated + 1 pad so Readable is true!)
		padAfterRoot, padAfterRootBuf := mp.AllocFrames(1, 1)
		if padAfterRoot != rootID+1 {
			t.Fatalf("padAfterRoot = %d, want %d", padAfterRoot, rootID+1)
		}
		clear(padAfterRootBuf)
		padAfterRootBuf[0] = byte(node.PageLeafInterleaved)

		ll.Build(&cfg, l1Buf, []node.Entry{
			{Key: []byte("m/1"), ValExt: &node.ExtentRef{Page: unret, Len: 100}},
			{Key: []byte("m/2"), ValExt: &node.ExtentRef{Page: rootID, Len: 100}},
		})
		bl.Build(&cfg, rootBuf, []node.Sep{{Key: []byte("m"), Ptr: l1}}, l0)
		mp.commitAll()

		tr := &Tree{}
		tr.ResetWriterBound(cfg, ll, bl, nil, rootID, mp, nil)
		gotSkips := map[node.UnitID]int{}
		if err := tr.DropLenient(func(id node.UnitID, units int, _ error) {
			gotSkips[id] = units
		}); err != nil {
			t.Fatalf("plain DropLenient: %v", err)
		}
		// [unret, unret+2) = {unret (unretired), l0 (retired in t.dropSet)} -> 1 SkippedUnit!
		// [rootID, rootID+2) = {rootID (in seen, retired on root leave!), padAfterRoot (unretired)} -> 1 SkippedUnit!
		if gotSkips[unret] != 1 || gotSkips[rootID] != 1 {
			t.Fatalf("plain retireExtent skips = %v, want {%d:1, %d:1}", gotSkips, unret, rootID)
		}
	})
}
