package pager

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"testing"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
	"pgregory.net/rapid"
)

// TestPropPagerReclaimPinAndCrashStateMachine drives Pager across Anchored and
// every-commit modes over memVFS with multi-unit runs, extents, Shadow, Abort,
// Snapshot pins (including exact [AllocSeq, RetireSeq) boundaries), circuit
// exclusions, ArmRelease frontier shrink, and both reboot() and rebootSubset()
// crash recovery.
func TestPropPagerReclaimPinAndCrashStateMachine(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		anchored := rapid.Bool().Draw(t, "anchored")
		checksums := rapid.Bool().Draw(t, "checksums")
		noWindows := rapid.Bool().Draw(t, "noWindows")

		v := newMemVFSSized(4 << 20)
		v.noWindows = noWindows
		p, err := openOrCreate("", Options{
			poisonRecycled: true,
			MaxSize:        4 << 20,
			VFS:            v,
			Checksums:      checksums,
			Anchored:       anchored,
		})
		if err != nil {
			t.Fatal(err)
		}
		liveClosed := false
		defer func() {
			if !liveClosed {
				_ = p.Close()
			}
		}()

		// Initial durable commit 1 so recovery always has a valid slot.
		if err := p.Commit(0); err != nil {
			t.Fatal(err)
		}
		if anchored {
			if err := p.Checkpoint(); err != nil {
				t.Fatal(err)
			}
		}
		lastDurableAnchor := p.anchorSeq()

		var published *Snap
		published = p.SnapshotPublish(func(s *Snap) { published = s })

		type liveObj struct {
			first node.UnitID
			n     int
			isExt bool
		}
		type heldPin struct {
			snap   *Snap
			stripe int
			stamps map[node.UnitID][2]byte
		}

		var curLive []liveObj
		stateStamps := map[uint64]map[node.UnitID][2]byte{
			p.meta.Seq: {},
		}
		var pins []heldPin
		defer func() {
			for _, hp := range pins {
				hp.snap.Release(hp.stripe)
			}
		}()

		captureCurrentStamps := func() map[node.UnitID][2]byte {
			out := make(map[node.UnitID][2]byte, len(curLive)*2)
			for _, obj := range curLive {
				for u := 0; u < obj.n; u++ {
					id := obj.first + node.UnitID(u)
					b := p.Unit(id)
					out[id] = [2]byte{b[0], b[1]}
				}
			}
			return out
		}

		checkConservation := func() {
			hw := p.highWater
			seen := make([]uint8, hw)
			for _, obj := range curLive {
				for u := 0; u < obj.n; u++ {
					id := obj.first + node.UnitID(u)
					if id < metaUnits || id >= hw {
						t.Fatalf("live unit %d outside [%d, %d)", id, metaUnits, hw)
					}
					if seen[id] != 0 {
						t.Fatalf("unit %d double-accounted (live vs %d)", id, seen[id])
					}
					seen[id] = 1
				}
			}
			for _, seg := range p.rpl {
				if seg.id < metaUnits || seg.id >= hw || seen[seg.id] != 0 {
					t.Fatalf("RPL seg %d invalid/overlapping (hw=%d seen=%v)", seg.id, hw, seen)
				}
				seen[seg.id] = 2
			}
			p.walkListed(0, int(p.meta.RPLHeadSkip), func(e rplEntry) {
				for u := node.UnitID(0); u < node.UnitID(e.count); u++ {
					id := e.first + u
					if id < metaUnits || id >= hw {
						t.Fatalf("listed unit %d outside [%d, %d)", id, metaUnits, hw)
					}
					if seen[id] != 0 {
						t.Fatalf("listed unit %d overlaps %d", id, seen[id])
					}
					seen[id] = 3
				}
			})
			for id := node.UnitID(metaUnits); id < hw; id++ {
				if seen[id] == 0 {
					t.Fatalf("unit %d unaccounted in [2, %d)", id, hw)
				}
			}
			if len(p.rpl) == 0 && (p.meta.RPLHead != 0 || p.meta.RPLTail != 0 || p.meta.RPLHeadSkip != 0) {
				t.Fatalf("empty RPL left non-zero meta: %+v", p.meta)
			}
		}

		checkProtected := func() {
			if anc, ok := stateStamps[p.anchorSeq()]; ok {
				for id, want := range anc {
					b := p.Unit(id)
					if b == nil || b[0] != want[0] || b[1] != want[1] {
						t.Fatalf("anchor@%d unit %d overwritten", p.anchorSeq(), id)
					}
				}
			}
			for _, hp := range pins {
				for id, want := range hp.stamps {
					off := int64(id) * UnitSize
					if hp.snap.m[off] != want[0] || hp.snap.m[off+1] != want[1] {
						t.Fatalf("pin@%d unit %d overwritten", hp.snap.Seq(), id)
					}
				}
			}
		}

		nSteps := rapid.IntRange(14, 30).Draw(t, "steps")
		var barred *node.UnitRange
		for step := 0; step < nSteps; step++ {
			op := rapid.IntRange(0, 7).Draw(t, fmt.Sprintf("op%d", step))
			switch op {
			case 0, 1, 2:
				// Commit batch with AllocFrames / AllocExtent / Shadow / Retire.
				kind := rapid.IntRange(0, 2).Draw(t, fmt.Sprintf("ak%d", step))
				var newObj liveObj
				stamp := byte(step*13 + 7)
				switch kind {
				case 0:
					n := rapid.SampledFrom([]int{1, 2, 4}).Draw(t, fmt.Sprintf("an%d", step))
					id, buf := p.AllocFrames(1, n)
					clear(buf)
					buf[0] = node.PageLeafInterleaved
					buf[1] = stamp
					for u := 1; u < n; u++ {
						buf[u*UnitSize] = 0x22
						buf[u*UnitSize+1] = stamp + byte(u)
					}
					newObj = liveObj{first: id, n: n}
				case 1:
					cLen := uint64(rapid.SampledFrom([]int{128, 4200}).Draw(t, fmt.Sprintf("el%d", step)))
					id, head, content := p.AllocExtent(cLen)
					clear(head)
					head[0] = node.PageOverflowHead
					binary.LittleEndian.PutUint64(head[node.ExtentLenOff:], cLen)
					for i := range content[:cLen] {
						content[i] = stamp
					}
					// Note: pager stamps head trailing digest; caller stamps RunDigest if verifying content.
					newObj = liveObj{first: id, n: node.ExtentRunUnits(cLen), isExt: true}
				default:
					if len(curLive) > 0 && !curLive[0].isExt {
						src := curLive[0]
						nid, buf, serr := p.Shadow(src.first, src.n)
						if serr != nil {
							t.Fatalf("Shadow: %v", serr)
						}
						buf[1] = stamp
						for u := 0; u < src.n; u++ {
							p.Retire(src.first + node.UnitID(u))
						}
						curLive = curLive[1:]
						newObj = liveObj{first: nid, n: src.n}
					} else {
						id, buf := p.AllocRun(1)
						clear(buf)
						buf[0] = node.PageLeafInterleaved
						buf[1] = stamp
						newObj = liveObj{first: id, n: 1}
					}
				}
				if barred != nil {
					for u := 0; u < newObj.n; u++ {
						uid := newObj.first + node.UnitID(u)
						if uid >= barred.Lo && uid < barred.Hi {
							t.Fatalf("allocated unit %d inside active circuit exclusion [%d, %d)", uid, barred.Lo, barred.Hi)
						}
					}
				}
				if len(curLive) > 0 && (rapid.Bool().Draw(t, fmt.Sprintf("ret%d", step)) || len(curLive) > 5) {
					vIdx := rapid.IntRange(0, len(curLive)-1).Draw(t, fmt.Sprintf("vIdx%d", step))
					vic := curLive[vIdx]
					curLive = append(curLive[:vIdx], curLive[vIdx+1:]...)
					for u := 0; u < vic.n; u++ {
						p.Retire(vic.first + node.UnitID(u))
					}
				}
				curLive = append(curLive, newObj)
				if err := p.Commit(newObj.first); err != nil {
					t.Fatalf("Commit: %v", err)
				}
				p.SnapshotPublish(func(s *Snap) { published = s })
				if !anchored {
					lastDurableAnchor = p.anchorSeq()
				}
				stateStamps[p.meta.Seq] = captureCurrentStamps()
				checkConservation()
				checkProtected()

			case 3:
				// Open-batch allocations + Retire followed by Abort rollback!
				hwBefore := p.highWater
				metaBefore := p.meta
				_, buf := p.AllocFrames(1, 2)
				buf[0] = 0x01
				if len(curLive) > 0 {
					p.Retire(curLive[0].first)
				}
				p.Abort()
				if p.meta != metaBefore || p.highWater != hwBefore {
					t.Fatalf("Abort failed to restore meta/frontier: hw %d->%d", hwBefore, p.highWater)
				}
				checkConservation()
				checkProtected()

			case 4:
				// Pin current published snapshot.
				if len(pins) < 4 {
					st := published.Acquire()
					pins = append(pins, heldPin{
						snap:   published,
						stripe: st,
						stamps: maps.Clone(stateStamps[published.Seq()]),
					})
				}

			case 5:
				// Release a held pin.
				if len(pins) > 0 {
					idx := rapid.IntRange(0, len(pins)-1).Draw(t, fmt.Sprintf("relIdx%d", step))
					pins[idx].snap.Release(pins[idx].stripe)
					pins = append(pins[:idx], pins[idx+1:]...)
				}

			case 6:
				// Toggle circuit exclusion or arm frontier release.
				if barred == nil && p.highWater >= 12 {
					r := node.UnitRange{Lo: 4, Hi: 8}
					p.SetCircuitExclusions([]node.UnitRange{r})
					barred = &r
				} else {
					p.SetCircuitExclusions(nil)
					barred = nil
					p.ArmRelease()
				}

			case 7:
				if err := p.Checkpoint(); err != nil {
					t.Fatalf("Checkpoint: %v", err)
				}
				lastDurableAnchor = p.anchorSeq()
				checkConservation()
				checkProtected()
			}
		}

		// Crash-recovery verification BEFORE p.Close() under both all-lost
		// reboot() and 3 subset-persistence rebootSubset() draws!
		rvExact := v.reboot()
		subsetSeeds := []uint64{1, 42, rapid.Uint64().Draw(t, "subsetSeed")}
		var subsets []*memVFS
		for _, sd := range subsetSeeds {
			subsets = append(subsets, v.rebootSubset(sd))
		}
		liveClosed = true
		_ = p.Close()

		verifyRebootImage := func(label string, img *memVFS, exactAnchor bool) {
			rp, err := Open("", Options{MaxSize: 4 << 20, VFS: img, Checksums: checksums, Anchored: anchored})
			if err != nil {
				t.Fatalf("%s Open: %v", label, err)
			}
			defer rp.Close()
			if rp.Quarantined() != 0 {
				t.Fatalf("%s quarantined %d RPL segments", label, rp.Quarantined())
			}
			if exactAnchor && rp.meta.Seq != lastDurableAnchor {
				t.Fatalf("%s seq=%d, want exact lastDurableAnchor=%d", label, rp.meta.Seq, lastDurableAnchor)
			}
			if rp.meta.Seq < lastDurableAnchor {
				t.Fatalf("%s seq=%d < lastDurableAnchor=%d", label, rp.meta.Seq, lastDurableAnchor)
			}
			wantStamps, ok := stateStamps[rp.meta.Seq]
			if !ok {
				t.Fatalf("%s recovered unknown seq %d", label, rp.meta.Seq)
			}
			for id, want := range wantStamps {
				b := rp.Unit(id)
				if b == nil || b[0] != want[0] || b[1] != want[1] {
					t.Fatalf("%s seq=%d unit %d bytes mismatch", label, rp.meta.Seq, id)
				}
			}
		}
		verifyRebootImage("reboot", rvExact, true)
		for idx, sub := range subsets {
			verifyRebootImage(fmt.Sprintf("rebootSubset[%d]", idx), sub, false)
		}
	})
}

// TestPagerSpaceAndRefusalTable pins Open/Create refusal verdicts, foreign
// version/UnitSize gates, MaxSize bounds, and pre-slot vs post-slot barrier
// fault latching via a deterministic table.
func TestPagerSpaceAndRefusalTable(t *testing.T) {
	// Build a valid 2-commit image for derivative corruption/config tests.
	makeValidVFS := func() *memVFS {
		v := newMemVFSSized(1 << 20)
		p, err := Create("", Options{MaxSize: 1 << 20, VFS: v, Checksums: true})
		if err != nil {
			t.Fatal(err)
		}
		id, buf := p.AllocRun(4)
		buf[0] = 0x01
		if err := p.Commit(id); err != nil {
			t.Fatal(err)
		}
		_ = p.Close()
		return v
	}

	openCases := []struct {
		name        string
		prep        func() (*memVFS, Options)
		wantCorrupt bool
		wantKind    error
	}{
		{
			name: "empty-file-open-is-structure-corrupt",
			prep: func() (*memVFS, Options) {
				v := newMemVFSSized(1 << 20)
				return v, Options{MaxSize: 1 << 20, VFS: v, Checksums: true}
			},
			wantCorrupt: true,
			wantKind:    node.ErrStructure,
		},
		{
			name: "zeroed-two-blocks-never-a-store-is-structure-corrupt",
			prep: func() (*memVFS, Options) {
				v := newMemVFSSized(1 << 20)
				_ = v.Truncate(8192)
				_ = v.Sync()
				return v, Options{MaxSize: 1 << 20, VFS: v, Checksums: true}
			},
			wantCorrupt: true,
			wantKind:    node.ErrStructure,
		},
		{
			name: "magic-bearing-both-slots-torn-is-digest-corrupt",
			prep: func() (*memVFS, Options) {
				v := makeValidVFS()
				// Corrupt digest byte in slot A (and slot B if present).
				v.corrupt(75)
				if file.HasMagic(v.durable[file.SlotBOffset : file.SlotBOffset+file.SlotSize]) {
					v.corrupt(file.SlotBOffset + 75)
				}
				return v, Options{MaxSize: 1 << 20, VFS: v, Checksums: true}
			},
			wantCorrupt: true,
			wantKind:    node.ErrDigest,
		},
		{
			name: "foreign-format-version-is-config-refusal-not-corrupt",
			prep: func() (*memVFS, Options) {
				v := newMemVFSSized(1 << 20)
				_ = v.Truncate(8192)
				var slot [file.SlotSize]byte
				file.EncodeMeta(slot[:], file.Meta{Version: file.FormatVersion + 1, UnitSize: 4096, Seq: 1, HighWater: 2})
				_ = v.Pwrite(slot[:], 0)
				_ = v.Sync()
				return v, Options{MaxSize: 1 << 20, VFS: v, Checksums: true}
			},
			wantCorrupt: false,
			wantKind:    nil,
		},
		{
			name: "non-4096-unitsize-is-structure-corrupt",
			prep: func() (*memVFS, Options) {
				v := newMemVFSSized(1 << 20)
				_ = v.Truncate(8192)
				var slot [file.SlotSize]byte
				file.EncodeMeta(slot[:], file.Meta{Version: file.FormatVersion, UnitSize: 8192, Seq: 1, HighWater: 2})
				_ = v.Pwrite(slot[:], 0)
				_ = v.Sync()
				return v, Options{MaxSize: 1 << 20, VFS: v, Checksums: true}
			},
			wantCorrupt: true,
			wantKind:    node.ErrStructure,
		},
		{
			name: "maxsize-below-frontier-is-errmaxsize-not-corrupt",
			prep: func() (*memVFS, Options) {
				v := makeValidVFS()
				return v, Options{MaxSize: 3 * UnitSize, VFS: v, Checksums: true}
			},
			wantCorrupt: false,
			wantKind:    ErrMaxSize,
		},
	}

	for _, tc := range openCases {
		t.Run(tc.name, func(t *testing.T) {
			_, opt := tc.prep()
			p, err := Open("", opt)
			if err == nil {
				_ = p.Close()
				t.Fatal("Open unexpectedly succeeded")
			}
			if errors.Is(err, node.ErrCorrupt) != tc.wantCorrupt {
				t.Fatalf("errors.Is(ErrCorrupt)=%v, want %v (err=%v)", errors.Is(err, node.ErrCorrupt), tc.wantCorrupt, err)
			}
			if tc.wantKind != nil && !errors.Is(err, tc.wantKind) {
				t.Fatalf("err=%v, want errors.Is(%v)", err, tc.wantKind)
			}
		})
	}

	// Barrier failure latching table: pre-slot data barrier vs post-slot barrier vs anchored Checkpoint.
	t.Run("every-commit-data-barrier-fail-discards-without-fault-latch", func(t *testing.T) {
		v := makeValidVFS()
		p, err := Open("", Options{MaxSize: 1 << 20, VFS: v, Checksums: true})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		v.failSyncs = 1
		id, buf := p.AllocRun(1)
		buf[0] = 0x01
		if err := p.Commit(id); err == nil {
			t.Fatal("expected Commit to fail on data barrier")
		}
		p.Abort()
		if p.Faulted() != nil {
			t.Fatalf("pre-slot data barrier failure latched Faulted: %v", p.Faulted())
		}
		// Subsequent commit succeeds cleanly!
		id2, buf2 := p.AllocRun(1)
		buf2[0] = 0x01
		if err := p.Commit(id2); err != nil {
			t.Fatalf("recovery commit after discarded data barrier failed: %v", err)
		}
		_ = bytes.Equal
	})

	t.Run("every-commit-slot-barrier-fail-latches-errfaulted", func(t *testing.T) {
		v := makeValidVFS()
		p, err := Open("", Options{MaxSize: 1 << 20, VFS: v, Checksums: true})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		v.skipSyncs = 1
		v.failSyncs = 1
		id, buf := p.AllocRun(1)
		buf[0] = 0x01
		err = p.Commit(id)
		if !errors.Is(err, ErrFaulted) || !errors.Is(p.Faulted(), ErrFaulted) {
			t.Fatalf("slot barrier fail err=%v Faulted()=%v, want ErrFaulted", err, p.Faulted())
		}
	})
}
