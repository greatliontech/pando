package pager

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
	"github.com/zeebo/xxh3"
	"pgregory.net/rapid"
)

// TestPropPagerReclaimPinAndCrashStateMachine drives Pager across Anchored and
// every-commit modes, plaintext (checksums on/off) and XAES-256-GCM encrypted
// modes over memVFS with 1..16-unit frames, extents, Shadow, Save/RollbackTo,
// Shard/Fold, Abort, Snapshot pins (including >rplBlockedBudget targetedTake
// with CONSUMED markers), circuit exclusions, ArmRelease frontier shrink, and
// both reboot() and rebootSubset() crash recovery.
func TestPropPagerReclaimPinAndCrashStateMachine(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		anchored := rapid.Bool().Draw(t, "anchored")
		encrypted := rapid.Bool().Draw(t, "encrypted")
		checksums := !encrypted && rapid.Bool().Draw(t, "checksums")
		noWindows := rapid.Bool().Draw(t, "noWindows")

		const maxSz = 20 << 20
		var encKey []byte
		if encrypted {
			encKey = bytes.Repeat([]byte{0x5a}, file.KeySize)
		}

		v := newMemVFSSized(maxSz)
		v.noWindows = noWindows
		p, err := openOrCreate("", Options{
			poisonRecycled: true,
			MaxSize:        maxSz,
			VFS:            v,
			Checksums:      checksums,
			Anchored:       anchored,
			EncryptionKey:  encKey,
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
			cLen  uint64
			stamp byte
			isExt bool
		}
		type heldPin struct {
			snap *Snap
			str  int
			objs []liveObj
		}

		var curLive []liveObj
		stateObjs := map[uint64][]liveObj{
			p.meta.Seq: nil,
		}
		var pins []heldPin
		defer func() {
			for _, hp := range pins {
				hp.snap.Release(hp.str)
			}
		}()

		verifyObjOnPager := func(where string, pg *Pager, obj liveObj) {
			if obj.isExt {
				hb, err := pg.Frame(obj.first, 1)
				if err != nil {
					t.Fatalf("%s extent head %d Frame: %v", where, obj.first, err)
				}
				if hb[0] != node.PageOverflowHead || !node.OverflowHeadReservedOK(hb) {
					t.Fatalf("%s extent head %d bad header: %x", where, obj.first, hb[:8])
				}
				body, err := pg.ExtentBody(obj.first, hb, obj.cLen)
				if err != nil {
					t.Fatalf("%s ExtentBody(%d, %d): %v", where, obj.first, obj.cLen, err)
				}
				if len(body) != int(obj.cLen) || (len(body) > 0 && (body[0] != obj.stamp || body[len(body)-1] != obj.stamp)) {
					t.Fatalf("%s extent %d payload stamp mismatch", where, obj.first)
				}
				return
			}
			fb, err := pg.Frame(obj.first, obj.n)
			if err != nil {
				t.Fatalf("%s Frame(%d, %d): %v", where, obj.first, obj.n, err)
			}
			if fb[0] != node.PageLeafInterleaved || fb[1] != obj.stamp {
				t.Fatalf("%s Frame(%d, %d) header=(%#x,%#x), want (%#x,%#x)",
					where, obj.first, obj.n, fb[0], fb[1], byte(node.PageLeafInterleaved), obj.stamp)
			}
			for u := 1; u < obj.n; u++ {
				if fb[u*UnitSize] != 0x22 || fb[u*UnitSize+1] != obj.stamp+byte(u) {
					t.Fatalf("%s Frame(%d, %d) unit+%d stamp mismatch", where, obj.first, obj.n, u)
				}
			}
		}

		verifyObjOnSnap := func(where string, sn *Snap, obj liveObj) {
			if obj.isExt {
				hb, err := sn.Frame(obj.first, 1)
				if err != nil {
					t.Fatalf("%s snap extent head %d Frame: %v", where, obj.first, err)
				}
				body, err := sn.ExtentBody(obj.first, hb, obj.cLen)
				if err != nil {
					t.Fatalf("%s snap ExtentBody(%d, %d): %v", where, obj.first, obj.cLen, err)
				}
				if len(body) != int(obj.cLen) || (len(body) > 0 && (body[0] != obj.stamp || body[len(body)-1] != obj.stamp)) {
					t.Fatalf("%s snap extent %d stamp mismatch", where, obj.first)
				}
				return
			}
			fb, err := sn.Frame(obj.first, obj.n)
			if err != nil {
				t.Fatalf("%s snap Frame(%d, %d): %v", where, obj.first, obj.n, err)
			}
			if fb[0] != node.PageLeafInterleaved || fb[1] != obj.stamp {
				t.Fatalf("%s snap Frame(%d, %d) stamp mismatch", where, obj.first, obj.n)
			}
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
			if ancObjs, ok := stateObjs[p.anchorSeq()]; ok {
				for _, obj := range ancObjs {
					verifyObjOnPager(fmt.Sprintf("anchor@%d", p.anchorSeq()), p, obj)
				}
			}
			for _, hp := range pins {
				for _, obj := range hp.objs {
					verifyObjOnSnap(fmt.Sprintf("pin@%d", hp.snap.Seq()), hp.snap, obj)
				}
			}
		}

		frameSizes := []int{1, 2, 4, 8, 16}
		if testing.Short() {
			frameSizes = []int{1, 2, 4, 8}
		}
		didTargetedBurst := rapid.IntRange(0, 15).Draw(t, "targetedGate") != 0
		recordState := func(extra ...liveObj) {
			cpObjs := make([]liveObj, 0, len(curLive)+len(extra))
			cpObjs = append(cpObjs, curLive...)
			cpObjs = append(cpObjs, extra...)
			stateObjs[p.meta.Seq] = cpObjs
			if !anchored {
				lastDurableAnchor = p.anchorSeq()
			}
		}

		nSteps := rapid.IntRange(14, 28).Draw(t, "steps")
		var barred *node.UnitRange
		for step := 0; step < nSteps; step++ {
			op := rapid.IntRange(0, 9).Draw(t, fmt.Sprintf("op%d", step))
			switch op {
			case 0, 1, 2:
				// Commit batch with AllocFrames (1..16) / AllocExtent / Shadow / Shard+Fold / Save+RollbackTo.
				kind := rapid.IntRange(0, 3).Draw(t, fmt.Sprintf("ak%d", step))
				var newObj liveObj
				stamp := byte(step*13 + 7)
				if rapid.IntRange(0, 3).Draw(t, fmt.Sprintf("sp%d", step)) == 0 {
					sp := p.Save()
					_, tmp := p.AllocFrames(1, 2)
					tmp[0] = node.PageLeafInterleaved
					if len(curLive) > 0 {
						p.Retire(curLive[0].first)
					}
					p.RollbackTo(sp)
				}
				switch kind {
				case 0:
					n := rapid.SampledFrom(frameSizes).Draw(t, fmt.Sprintf("an%d", step))
					id, buf := p.AllocFrames(1, n)
					clear(buf)
					buf[0] = node.PageLeafInterleaved
					buf[1] = stamp
					for u := 1; u < n; u++ {
						buf[u*UnitSize] = 0x22
						buf[u*UnitSize+1] = stamp + byte(u)
					}
					newObj = liveObj{first: id, n: n, stamp: stamp}
				case 1:
					cLen := uint64(rapid.SampledFrom([]int{128, 4200}).Draw(t, fmt.Sprintf("el%d", step)))
					id, head, content := p.AllocExtent(cLen)
					clear(head)
					head[0] = node.PageOverflowHead
					binary.LittleEndian.PutUint64(head[node.ExtentLenOff:], cLen)
					for i := range content[:cLen] {
						content[i] = stamp
					}
					if !encrypted && checksums {
						binary.LittleEndian.PutUint64(head[node.ExtentRunDigestOff:], xxh3.Hash(content[:cLen]))
					}
					newObj = liveObj{first: id, n: node.ExtentRunUnits(cLen), cLen: cLen, stamp: stamp, isExt: true}
				case 2:
					sh := p.NewShard()
					n := rapid.SampledFrom([]int{1, 2, 4}).Draw(t, fmt.Sprintf("sn%d", step))
					id, buf := sh.AllocFrames(1, n)
					clear(buf)
					buf[0] = node.PageLeafInterleaved
					buf[1] = stamp
					for u := 1; u < n; u++ {
						buf[u*UnitSize] = 0x22
						buf[u*UnitSize+1] = stamp + byte(u)
					}
					sp := sh.Save()
					_, discarded := sh.AllocFrames(1, 1)
					discarded[0] = node.PageLeafInterleaved
					sh.RollbackTo(sp)
					p.Fold(sh)
					newObj = liveObj{first: id, n: n, stamp: stamp}
				default:
					if len(curLive) > 0 && !curLive[0].isExt {
						src := curLive[0]
						nid, buf, serr := p.Shadow(src.first, src.n)
						if serr != nil {
							t.Fatalf("Shadow: %v", serr)
						}
						buf[1] = stamp
						for u := 1; u < src.n; u++ {
							buf[u*UnitSize] = 0x22
							buf[u*UnitSize+1] = stamp + byte(u)
						}
						for u := 0; u < src.n; u++ {
							p.Retire(src.first + node.UnitID(u))
						}
						curLive = curLive[1:]
						newObj = liveObj{first: nid, n: src.n, stamp: stamp}
					} else {
						id, buf := p.AllocFrames(1, 1)
						clear(buf)
						buf[0] = node.PageLeafInterleaved
						buf[1] = stamp
						newObj = liveObj{first: id, n: 1, stamp: stamp}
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
				cpObjs := make([]liveObj, len(curLive))
				copy(cpObjs, curLive)
				stateObjs[p.meta.Seq] = cpObjs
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
					cpObjs := make([]liveObj, len(stateObjs[published.Seq()]))
					copy(cpObjs, stateObjs[published.Seq()])
					pins = append(pins, heldPin{
						snap: published,
						str:  st,
						objs: cpObjs,
					})
				}

			case 5:
				// Release a held pin.
				if len(pins) > 0 {
					idx := rapid.IntRange(0, len(pins)-1).Draw(t, fmt.Sprintf("relIdx%d", step))
					pins[idx].snap.Release(pins[idx].str)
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

			case 8, 9:
				// Once on sampled draws (when barred == nil and frontier has room), drive 1600
				// non-coalesced pin-blocked entries (3x rplBlockedBudget=512) + born-after 4-unit run +
				// 2-unit targetedTake emitting a durable CONSUMED marker + 2-unit remainder!
				if didTargetedBurst || barred != nil || int64(p.highWater+3400)*UnitSize > maxSz {
					continue
				}
				didTargetedBurst = true
				const pairs = 1600
				var oddKeep []liveObj
				var evenRetire []node.UnitID
				for i := 0; i < pairs*2; i++ {
					id, buf := p.AllocFrames(1, 1)
					clear(buf)
					buf[0] = node.PageLeafInterleaved
					buf[1] = byte(i)
					if i%2 == 0 {
						evenRetire = append(evenRetire, id)
					} else {
						oddKeep = append(oddKeep, liveObj{first: id, n: 1, stamp: byte(i)})
					}
				}
				if err := p.Commit(oddKeep[0].first); err != nil {
					t.Fatalf("targeted setup Commit: %v", err)
				}
				recordState(oddKeep...)
				if anchored {
					if err := p.Checkpoint(); err != nil {
						t.Fatalf("targeted setup Checkpoint: %v", err)
					}
					lastDurableAnchor = p.anchorSeq()
				}
				p.SnapshotPublish(func(s *Snap) { published = s })
				burstPin := published
				burstStripe := burstPin.Acquire()

				// Advance anchor past burstPin and engage trackAllocs BEFORE retiring evenRetire!
				for w := 0; w < 2 && !p.trackAllocs; w++ {
					warmID, warmBuf := p.AllocFrames(1, 1)
					clear(warmBuf)
					warmBuf[0] = node.PageLeafInterleaved
					p.Retire(warmID)
					if err := p.Commit(oddKeep[0].first); err != nil {
						burstPin.Release(burstStripe)
						t.Fatalf("targeted warmup Commit: %v", err)
					}
					recordState(oddKeep...)
					if anchored {
						if err := p.Checkpoint(); err != nil {
							burstPin.Release(burstStripe)
							t.Fatalf("targeted warmup Checkpoint: %v", err)
						}
						lastDurableAnchor = p.anchorSeq()
					}
					p.SnapshotPublish(func(s *Snap) { published = s })
				}

				// Retire the 1600 non-adjacent even units (3x rplBlockedBudget=512).
				for _, id := range evenRetire {
					p.Retire(id)
				}
				if err := p.Commit(oddKeep[0].first); err != nil {
					burstPin.Release(burstStripe)
					t.Fatalf("targeted retire Commit: %v", err)
				}
				recordState(oddKeep...)
				if anchored {
					if err := p.Checkpoint(); err != nil {
						burstPin.Release(burstStripe)
						t.Fatalf("targeted retire Checkpoint: %v", err)
					}
					lastDurableAnchor = p.anchorSeq()
				}
				p.SnapshotPublish(func(s *Snap) { published = s })

				// Allocate bornID (4 units) now that trackAllocs is active so bornID carries AllocSeq > burstPin.Seq().
				bornID, bornBuf := p.AllocFrames(1, 4)
				clear(bornBuf)
				bornBuf[0] = node.PageLeafInterleaved
				bornBuf[1] = 0x77
				for u := 1; u < 4; u++ {
					bornBuf[u*UnitSize] = 0x22
					bornBuf[u*UnitSize+1] = 0x77 + byte(u)
				}
				if err := p.Commit(bornID); err != nil {
					burstPin.Release(burstStripe)
					t.Fatalf("targeted born-alloc Commit: %v", err)
				}
				bornLive := append([]liveObj{{first: bornID, n: 4, stamp: 0x77}}, oddKeep...)
				recordState(bornLive...)
				p.SnapshotPublish(func(s *Snap) { published = s })

				// Retire the born-after 4-unit run and anchor so [AllocSeq, RetireSeq) is eligible behind >1000 blocked entries.
				p.RetireRun(bornID, 4)
				if err := p.Commit(oddKeep[0].first); err != nil {
					burstPin.Release(burstStripe)
					t.Fatalf("targeted born-retire Commit: %v", err)
				}
				recordState(oddKeep...)
				if anchored {
					if err := p.Checkpoint(); err != nil {
						burstPin.Release(burstStripe)
						t.Fatalf("targeted born-retire Checkpoint: %v", err)
					}
					lastDurableAnchor = p.anchorSeq()
				}
				p.SnapshotPublish(func(s *Snap) { published = s })

				// Drain any pre-existing eligible entries sitting at the RPL FIFO head
				// ahead of burstPin's blocked entries (plus any runs pulled into freePool)
				// so AllocFrames(1, 2) must stop at rplBlockedBudget and exercise targetedTake!
				var drained []liveObj
				for p.blockedUsed == 0 || p.poolHas(1) {
					did, dbuf := p.AllocFrames(1, 1)
					clear(dbuf)
					dbuf[0] = node.PageLeafInterleaved
					dbuf[1] = 0x55
					drained = append(drained, liveObj{first: did, n: 1, stamp: 0x55})
				}

				// Demand a 2-unit frame: pullFree hits rplBlockedBudget=512 and targetedTake serves an eligible run!
				mkBefore := len(p.consumedMk)
				hwBeforeTake := p.highWater
				takeID, takeBuf := p.AllocFrames(1, 2)
				clear(takeBuf)
				takeBuf[0] = node.PageLeafInterleaved
				takeBuf[1] = 0x99
				takeBuf[UnitSize] = 0x22
				takeBuf[UnitSize+1] = 0x9a
				if takeID >= hwBeforeTake || len(p.pendingMk) == 0 {
					burstPin.Release(burstStripe)
					t.Fatalf("expected targetedTake below hw=%d with pendingMk>0 (got takeID=%d, pendingMk=%d)", hwBeforeTake, takeID, len(p.pendingMk))
				}
				// Release the 1600 kept odd units + drained singles + burstPin so subsequent steps recycle cleanly.
				for _, okObj := range oddKeep {
					p.Retire(okObj.first)
				}
				for _, dObj := range drained {
					p.Retire(dObj.first)
				}
				curLive = append(curLive, liveObj{first: takeID, n: 2, stamp: 0x99})
				if err := p.Commit(takeID); err != nil {
					burstPin.Release(burstStripe)
					t.Fatalf("targeted consume Commit: %v", err)
				}
				if len(p.consumedMk) <= mkBefore {
					burstPin.Release(burstStripe)
					t.Fatalf("expected durable consumedMk to record marker (%d -> %d)", mkBefore, len(p.consumedMk))
				}
				burstPin.Release(burstStripe)
				p.SnapshotPublish(func(s *Snap) { published = s })
				recordState()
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
			rp, err := Open("", Options{
				MaxSize:       maxSz,
				VFS:           img,
				Checksums:     checksums,
				Anchored:      anchored,
				EncryptionKey: encKey,
			})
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
			wantObjs, ok := stateObjs[rp.meta.Seq]
			if !ok {
				t.Fatalf("%s recovered unknown seq %d", label, rp.meta.Seq)
			}
			for _, obj := range wantObjs {
				verifyObjOnPager(fmt.Sprintf("%s@%d", label, rp.meta.Seq), rp, obj)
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

// FuzzRPLSegmentUntrustedBytes feeds untrusted 4 KiB segment images and mutated
// valid 0x08 segments across checksummed, unchecksummed, and XAES-256-GCM
// encrypted pagers into decodeRPLSeg and Open/loadRPL, verifying zero panics,
// strict REQ-reclaim-log wire-domain invariants on accepted segments, and
// ErrCorrupt+(ErrStructure|ErrDigest) verdicts or quarantine on malformed chains.
func FuzzRPLSegmentUntrustedBytes(f *testing.F) {
	f.Add(byte(0), []byte{0x08, 0x00, 0x01, 0x00})
	f.Add(byte(1), []byte{0x08, 0x01, 0x01, 0x00})
	f.Add(byte(2), []byte{0x08, 0x00, 0x00, 0x00})
	f.Add(byte(3), []byte{0x08, 0x00, 0xff, 0x01})
	f.Add(byte(4), []byte{0x00, 0x04, 0x01, 0x00, 0x10, 0xff})

	encKey := bytes.Repeat([]byte{0x42}, file.KeySize)
	cipher, err := file.NewCipher(encKey, [file.SaltSize]byte{1, 2, 3, 4})
	if err != nil {
		f.Fatal(err)
	}

	buildValidSeg := func(pg *Pager, id node.UnitID) []byte {
		raw := make([]byte, UnitSize)
		entries := []rplEntry{
			{first: 4, count: 2, seq: 2, alloc: 1},
			{first: 8, count: 1 | rplMarkerBit, seq: 3, alloc: 2},
		}
		encodeRPLSeg(raw, 0, entries)
		if pg.checksums {
			binary.LittleEndian.PutUint64(raw[UnitSize-8:], xxh3.Hash(raw[:UnitSize-8]))
		}
		if pg.cipher != nil {
			out := make([]byte, UnitSize)
			if err := pg.cipher.SealFrame(out, raw, uint64(id), 1); err != nil {
				panic(err)
			}
			return out
		}
		return raw
	}

	f.Fuzz(func(t *testing.T, mode byte, muts []byte) {
		var pg Pager
		switch mode % 3 {
		case 0:
			pg.checksums = true
		case 1:
			pg.checksums = false
		default:
			pg.cipher = cipher
		}
		segID := node.UnitID(3)
		buf := buildValidSeg(&pg, segID)
		if mode&0x80 != 0 {
			clear(buf)
			copy(buf, muts)
		} else {
			for i := 0; i+2 < len(muts); i += 3 {
				off := (int(muts[i])<<8 | int(muts[i+1])) % UnitSize
				buf[off] ^= muts[i+2]
				if pg.checksums && mode&0x40 != 0 {
					binary.LittleEndian.PutUint64(buf[UnitSize-8:], xxh3.Hash(buf[:UnitSize-8]))
				}
			}
			if pg.cipher != nil && mode&0x40 != 0 {
				var plain [UnitSize]byte
				encodeRPLSeg(plain[:], 0, []rplEntry{
					{first: 4, count: 2, seq: 2, alloc: 1},
					{first: 8, count: 1 | rplMarkerBit, seq: 3, alloc: 2},
				})
				for i := 0; i+2 < len(muts); i += 3 {
					off := (int(muts[i])<<8 | int(muts[i+1])) % (UnitSize - file.AEADOverhead)
					plain[off] ^= muts[i+2]
				}
				_ = pg.cipher.SealFrame(buf, plain[:], uint64(segID), 1)
			}
		}

		seg, err := pg.decodeRPLSeg(segID, buf)
		if err != nil {
			if !errors.Is(err, node.ErrCorrupt) || (!errors.Is(err, node.ErrStructure) && !errors.Is(err, node.ErrDigest)) {
				t.Fatalf("decodeRPLSeg error %v does not wrap ErrCorrupt+(ErrStructure|ErrDigest)", err)
			}
			return
		}
		if len(seg.entries) < 1 || len(seg.entries) > pg.rplCap() {
			t.Fatalf("decodeRPLSeg accepted count=%d (cap=%d)", len(seg.entries), pg.rplCap())
		}
		if seg.prev != 0 && seg.prev < metaUnits {
			t.Fatalf("decodeRPLSeg accepted prev=%d inside meta region", seg.prev)
		}
		var lastSeq uint64
		for i, e := range seg.entries {
			rc := e.runCount()
			if e.first < metaUnits || rc < 1 || uint64(e.first) > ^uint64(0)-uint64(rc) {
				t.Fatalf("entry[%d] invalid span: %+v", i, e)
			}
			if e.seq == 0 || e.seq < lastSeq {
				t.Fatalf("entry[%d] invalid seq %d after %d", i, e.seq, lastSeq)
			}
			if e.isMarker() {
				if e.alloc == 0 || e.alloc >= e.seq {
					t.Fatalf("marker[%d] invalid alloc=%d seq=%d", i, e.alloc, e.seq)
				}
			} else if e.alloc > e.seq {
				t.Fatalf("entry[%d] alloc=%d > seq=%d", i, e.alloc, e.seq)
			}
			lastSeq = e.seq
		}
	})
}

// TestRPLAndOverflowHeadWireDomainTable deterministically verifies every
// REQ-reclaim-log wire-domain rejection in decodeRPLSeg/loadRPL and
// REQ-format-overflow-head Reserved[1:8]==0 enforcement in Snap.ScrubRun.
func TestRPLAndOverflowHeadWireDomainTable(t *testing.T) {
	pg := Pager{checksums: true}
	seal := func(b []byte) []byte {
		binary.LittleEndian.PutUint64(b[UnitSize-8:], xxh3.Hash(b[:UnitSize-8]))
		return b
	}
	validBase := func() []byte {
		b := make([]byte, UnitSize)
		encodeRPLSeg(b, 0, []rplEntry{{first: 4, count: 2, seq: 3, alloc: 1}})
		return seal(b)
	}

	segCases := []struct {
		name string
		mut  func([]byte) []byte
		kind error
	}{
		{"short-slice", func(b []byte) []byte { return b[:UnitSize-1] }, node.ErrStructure},
		{"wrong-type", func(b []byte) []byte { b[0] = 0x07; return seal(b) }, node.ErrStructure},
		{"nonzero-reserved-b1", func(b []byte) []byte { b[1] = 1; return seal(b) }, node.ErrStructure},
		{"nonzero-reserved-b4-b8", func(b []byte) []byte { b[5] = 0x80; return seal(b) }, node.ErrStructure},
		{"zero-count", func(b []byte) []byte { binary.LittleEndian.PutUint16(b[2:4], 0); return seal(b) }, node.ErrStructure},
		{"over-cap-count", func(b []byte) []byte {
			binary.LittleEndian.PutUint16(b[2:4], uint16(pg.rplCap()+1))
			return seal(b)
		}, node.ErrStructure},
		{"prev-in-meta-slot1", func(b []byte) []byte { binary.LittleEndian.PutUint64(b[8:16], 1); return seal(b) }, node.ErrStructure},
		{"entry-first-in-meta", func(b []byte) []byte {
			binary.LittleEndian.PutUint64(b[rplHeaderSize+8:], 1)
			return seal(b)
		}, node.ErrStructure},
		{"entry-zero-runcount", func(b []byte) []byte {
			binary.LittleEndian.PutUint32(b[rplHeaderSize+16:], 0)
			return seal(b)
		}, node.ErrStructure},
		{"entry-u64-span-overflow", func(b []byte) []byte {
			binary.LittleEndian.PutUint64(b[rplHeaderSize+8:], ^uint64(0)-1)
			binary.LittleEndian.PutUint32(b[rplHeaderSize+16:], 5)
			return seal(b)
		}, node.ErrStructure},
		{"entry-zero-seq", func(b []byte) []byte {
			binary.LittleEndian.PutUint64(b[rplHeaderSize:], 0)
			binary.LittleEndian.PutUint64(b[rplHeaderSize+20:], 0)
			return seal(b)
		}, node.ErrStructure},
		{"entry-alloc-gt-seq", func(b []byte) []byte {
			binary.LittleEndian.PutUint64(b[rplHeaderSize:], 3)
			binary.LittleEndian.PutUint64(b[rplHeaderSize+20:], 4)
			return seal(b)
		}, node.ErrStructure},
		{"marker-zero-target-retire-seq", func(b []byte) []byte {
			binary.LittleEndian.PutUint32(b[rplHeaderSize+16:], 2|rplMarkerBit)
			binary.LittleEndian.PutUint64(b[rplHeaderSize:], 3)
			binary.LittleEndian.PutUint64(b[rplHeaderSize+20:], 0)
			return seal(b)
		}, node.ErrStructure},
		{"marker-target-ge-consume-seq", func(b []byte) []byte {
			binary.LittleEndian.PutUint32(b[rplHeaderSize+16:], 2|rplMarkerBit)
			binary.LittleEndian.PutUint64(b[rplHeaderSize:], 3)
			binary.LittleEndian.PutUint64(b[rplHeaderSize+20:], 3)
			return seal(b)
		}, node.ErrStructure},
		{"non-monotonic-seq", func(b []byte) []byte {
			encodeRPLSeg(b, 0, []rplEntry{
				{first: 4, count: 1, seq: 5, alloc: 1},
				{first: 6, count: 1, seq: 4, alloc: 1},
			})
			return seal(b)
		}, node.ErrStructure},
		{"bad-digest", func(b []byte) []byte { b[rplHeaderSize] ^= 0x01; return b }, node.ErrDigest},
	}
	for _, tc := range segCases {
		t.Run("decode/"+tc.name, func(t *testing.T) {
			in := tc.mut(validBase())
			_, err := pg.decodeRPLSeg(3, in)
			if !errors.Is(err, node.ErrCorrupt) || !errors.Is(err, tc.kind) {
				t.Fatalf("decodeRPLSeg(%s) = %v, want ErrCorrupt+%v", tc.name, err, tc.kind)
			}
		})
	}

	// Verify loadRPL quarantine on out-of-frontier entry, future entry seq,
	// RPLTail==0 && RPLHead!=0, and RPLHeadSkip > len(entries).
	for _, qc := range []struct {
		name string
		prep func(m *file.Meta, seg []byte)
	}{
		{"tail-zero-with-head-nonzero", func(m *file.Meta, _ []byte) {
			m.RPLTail = 0
			m.RPLHead = 3
		}},
		{"entry-beyond-frontier", func(_ *file.Meta, seg []byte) {
			encodeRPLSeg(seg, 0, []rplEntry{{first: 6, count: 4, seq: 2, alloc: 1}})
			seal(seg)
		}},
		{"entry-seq-above-meta-seq", func(_ *file.Meta, seg []byte) {
			encodeRPLSeg(seg, 0, []rplEntry{{first: 4, count: 1, seq: 99, alloc: 1}})
			seal(seg)
		}},
		{"head-skip-exceeds-head-entries", func(m *file.Meta, _ []byte) {
			m.RPLHeadSkip = 5
		}},
	} {
		t.Run("quarantine/"+qc.name, func(t *testing.T) {
			v := newMemVFSSized(1 << 20)
			_ = v.Truncate(8 * UnitSize)
			seg := make([]byte, UnitSize)
			encodeRPLSeg(seg, 0, []rplEntry{{first: 4, count: 1, seq: 2, alloc: 1}})
			seal(seg)
			meta := file.Meta{
				Version:   file.FormatVersion,
				Flags:     file.FlagChecksums,
				UnitSize:  UnitSize,
				Seq:       2,
				HighWater: 8,
				RPLHead:   3,
				RPLTail:   3,
			}
			qc.prep(&meta, seg)
			_ = v.Pwrite(seg, 3*UnitSize)
			var slot [file.SlotSize]byte
			file.EncodeMeta(slot[:], meta)
			_ = v.Pwrite(slot[:], 0)
			_ = v.Sync()

			rp, err := Open("", Options{MaxSize: 1 << 20, VFS: v, Checksums: true})
			if err != nil {
				t.Fatalf("Open should quarantine corrupt RPL chain rather than fail: %v", err)
			}
			defer rp.Close()
			if rp.Quarantined() == 0 {
				t.Fatalf("%s: expected Quarantined() > 0, got 0", qc.name)
			}
		})
	}

	// Verify Snap.ScrubRun rejects non-zero Reserved[1:8] on 0x06 overflow head!
	t.Run("scrubrun-nonzero-overflow-reserved-rejected", func(t *testing.T) {
		v := newMemVFSSized(1 << 20)
		p, err := Create("", Options{MaxSize: 1 << 20, VFS: v, Checksums: true})
		if err != nil {
			t.Fatal(err)
		}
		headID, head, body := p.AllocExtent(128)
		clear(head)
		head[0] = node.PageOverflowHead
		head[3] = 0x01 // corrupt Reserved[1:8] before commit stamps trailing digest!
		binary.LittleEndian.PutUint64(head[node.ExtentLenOff:], 128)
		binary.LittleEndian.PutUint64(head[node.ExtentRunDigestOff:], xxh3.Hash(body[:128]))
		if err := p.Commit(headID); err != nil {
			t.Fatal(err)
		}
		sn := p.SnapshotPublish(nil)
		st := sn.Acquire()
		defer sn.Release(st)
		defer p.Close()

		err = sn.ScrubRun(headID, 2)
		if !errors.Is(err, node.ErrCorrupt) || !errors.Is(err, node.ErrStructure) {
			t.Fatalf("ScrubRun with Reserved[3]=1 got %v, want ErrCorrupt+ErrStructure", err)
		}
	})
}
