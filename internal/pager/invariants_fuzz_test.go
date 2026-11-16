package pager

import (
	"sync/atomic"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// FuzzPagerReclaimConservationConsumeAndInterval quantifies
// REQ-reclaim-conservation, REQ-reclaim-consume (clauses 1, 2, 3),
// REQ-reclaim-interval, and REQ-reclaim-pin over fuzzed commit, retire,
// multi-unit allocation, snapshot pin/release, and checkpoint streams.
func FuzzPagerReclaimConservationConsumeAndInterval(f *testing.F) {
	f.Add([]byte{0x00, 0x00, 0x01, 0x02, 0x03, 0x00, 0x02, 0x04, 0x01, 0x03})
	f.Add([]byte{0x01, 0x00, 0x02, 0x01, 0x00, 0x04, 0x00, 0x01, 0x02, 0x03, 0x00, 0x01})
	// Boundary seed (every-commit mode): lagging pin P0@1 engages trackAllocs,
	// R4 is born with AllocSeq=4, P1 pins seq=4 (s == e.alloc), R4 retires at
	// seq=5 ([4, 5)), and subsequent commits test the exact lower bound e.alloc <= s.
	f.Add([]byte{
		0x00,
		0x00, 0x00,
		0x02, 0x00,
		0x00, 0x08,
		0x00, 0x08,
		0x00, 0x08,
		0x02, 0x00,
		0x00, 0x08,
		0x00, 0x00,
		0x00, 0x00,
		0x00, 0x00,
	})
	// Dense churn seed driving segment drain (clause 3), blocked cycling
	// (clause 2), and remainder re-retirement (clause 1).
	dense := []byte{0x01}
	for i := 0; i < 48; i++ {
		dense = append(dense, byte(i%5), byte(1+(i%3)))
	}
	f.Add(dense)

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 3 {
			return
		}
		anchored := data[0]&1 != 0
		v := newMemVFSSized(2 << 20)
		p, err := openOrCreate("", Options{
			poisonRecycled: true,
			MaxSize:        2 << 20,
			VFS:            v,
			Checksums:      true,
			Anchored:       anchored,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()

		var published atomic.Pointer[Snap]
		initial := p.SnapshotPublish(published.Store)
		_ = initial

		type liveRun struct {
			first    node.UnitID
			n        int
			allocSeq uint64
		}
		type heldPin struct {
			snap   *Snap
			stripe int
			live   map[node.UnitID]byte // unit -> stamp byte at pin time
		}

		var curLive []liveRun
		stateUnits := map[uint64]map[node.UnitID]byte{
			p.meta.Seq: {},
		}
		var pins []heldPin

		checkConservation := func() {
			hw := p.highWater
			seen := make([]uint8, hw)
			// 1. Live data runs of current committed state.
			for _, r := range curLive {
				for u := node.UnitID(0); u < node.UnitID(r.n); u++ {
					id := r.first + u
					if id < metaUnits || id >= hw {
						t.Fatalf("live unit %d outside [%d, %d)", id, metaUnits, hw)
					}
					if seen[id] != 0 {
						t.Fatalf("unit %d double-accounted (live vs %d)", id, seen[id])
					}
					seen[id] = 1
				}
			}
			// 2. Live RPL segment chain.
			for _, seg := range p.rpl {
				if seg.id < metaUnits || seg.id >= hw {
					t.Fatalf("RPL segment %d outside [%d, %d)", seg.id, metaUnits, hw)
				}
				if seen[seg.id] != 0 {
					t.Fatalf("RPL segment %d overlaps kind %d", seg.id, seen[seg.id])
				}
				seen[seg.id] = 2
			}
			// 3. Unsuppressed listed RPL entries from durable cursor.
			p.walkListed(0, int(p.meta.RPLHeadSkip), func(e rplEntry) {
				for u := node.UnitID(0); u < node.UnitID(e.count); u++ {
					id := e.first + u
					if id < metaUnits || id >= hw {
						t.Fatalf("listed RPL unit %d outside [%d, %d)", id, metaUnits, hw)
					}
					if seen[id] != 0 {
						t.Fatalf("listed RPL unit %d overlaps kind %d", id, seen[id])
					}
					seen[id] = 3
				}
			})
			for id := node.UnitID(metaUnits); id < hw; id++ {
				if seen[id] == 0 {
					t.Fatalf("unit %d omitted from conservation partition (hw=%d)", id, hw)
				}
			}
			// Clause 3 of REQ-reclaim-consume: empty RPL resets all three meta fields to 0.
			if len(p.rpl) == 0 {
				if p.meta.RPLHead != 0 || p.meta.RPLTail != 0 || p.meta.RPLHeadSkip != 0 {
					t.Fatalf("empty RPL left non-zero meta fields: head=%d tail=%d skip=%d",
						p.meta.RPLHead, p.meta.RPLTail, p.meta.RPLHeadSkip)
				}
			} else if p.meta.RPLHead == 0 || p.meta.RPLTail == 0 {
				t.Fatalf("non-empty RPL has zero head/tail: head=%d tail=%d", p.meta.RPLHead, p.meta.RPLTail)
			}
		}

		checkProtectedStates := func() {
			// Verify anchor state and every live pin still observe intact bytes
			// (REQ-reclaim-interval, REQ-reclaim-pin).
			if ancMap, ok := stateUnits[p.anchorSeq()]; ok {
				for id, wantByte := range ancMap {
					got := p.Unit(id)
					if got == nil || got[1] != wantByte {
						t.Fatalf("anchor seq %d unit %d overwritten (want %#x)", p.anchorSeq(), id, wantByte)
					}
				}
			}
			for _, hp := range pins {
				for id, wantByte := range hp.live {
					off := int64(id) * UnitSize
					if hp.snap.m[off+1] != wantByte {
						t.Fatalf("pinned seq %d unit %d mutated in place", hp.snap.Seq(), id)
					}
				}
			}
		}

		defer func() {
			for _, hp := range pins {
				hp.snap.Release(hp.stripe)
			}
		}()

		for i := 1; i+1 < len(data); i += 2 {
			op, arg := data[i]%5, data[i+1]
			switch op {
			case 0, 1:
				// Commit allocating 1, 2, or 4 units and optionally retiring an old live run.
				n := 1 << (arg % 3) // 1, 2, or 4
				nextSeq := p.meta.Seq + 1
				stamp := byte(nextSeq*17 + uint64(i))
				id, buf := p.AllocRun(n)
				for u := 0; u < n; u++ {
					off := u * UnitSize
					buf[off] = 0x01 // valid leaf type byte for digest framing
					buf[off+1] = stamp + byte(u)
				}
				if len(curLive) > 0 && (arg&0x08 != 0 || len(curLive) > 6) {
					victimIdx := int(arg>>4) % len(curLive)
					victim := curLive[victimIdx]
					curLive = append(curLive[:victimIdx], curLive[victimIdx+1:]...)
					for u := 0; u < victim.n; u++ {
						p.Retire(victim.first + node.UnitID(u))
					}
				}
				curLive = append(curLive, liveRun{first: id, n: n, allocSeq: nextSeq})
				if err := p.Commit(id); err != nil {
					t.Fatalf("Commit: %v", err)
				}
				p.SnapshotPublish(published.Store)
				snapMap := make(map[node.UnitID]byte, len(curLive)*2)
				for _, r := range curLive {
					for u := 0; u < r.n; u++ {
						uid := r.first + node.UnitID(u)
						snapMap[uid] = p.Unit(uid)[1]
					}
				}
				stateUnits[p.meta.Seq] = snapMap
				checkConservation()
				checkProtectedStates()

			case 2:
				// Acquire pin via pin-then-revalidate protocol (REQ-reclaim-pin).
				if len(pins) >= 4 {
					continue
				}
				var s *Snap
				var stripe int
				for {
					cand := published.Load()
					st := cand.Acquire()
					if published.Load() == cand {
						s, stripe = cand, st
						break
					}
					cand.Release(st)
				}
				cp := make(map[node.UnitID]byte, len(stateUnits[s.Seq()]))
				for k, val := range stateUnits[s.Seq()] {
					cp[k] = val
				}
				pins = append(pins, heldPin{snap: s, stripe: stripe, live: cp})
				if floor := p.ReclaimFloor(); floor > s.Seq() {
					t.Fatalf("ReclaimFloor %d > newly pinned seq %d", floor, s.Seq())
				}

			case 3:
				// Release an existing pin so blocked entries become eligible.
				if len(pins) > 0 {
					idx := int(arg) % len(pins)
					pins[idx].snap.Release(pins[idx].stripe)
					pins = append(pins[:idx], pins[idx+1:]...)
				}

			case 4:
				if err := p.Checkpoint(); err != nil {
					t.Fatalf("Checkpoint: %v", err)
				}
				if p.anchorSeq() != p.meta.Seq {
					t.Fatalf("after Checkpoint, anchorSeq=%d != seq=%d", p.anchorSeq(), p.meta.Seq)
				}
				checkConservation()
				checkProtectedStates()
			}
		}
	})
}

// FuzzPagerAnchorBarrierOrder quantifies REQ-reclaim-anchor across
// every-commit and anchored sync modes under barrier and write failures:
// anchor advances only after both the data barrier and the subsequent
// meta-slot barrier succeed in order, and crash recovery always lands at
// or ahead of the last completed anchor.
func FuzzPagerAnchorBarrierOrder(f *testing.F) {
	f.Add([]byte{0x00, 0x01, 0x02, 0x03, 0x04})
	f.Add([]byte{0x01, 0x00, 0x03, 0x01, 0x02, 0x04})
	f.Add([]byte{0x00, 0x02, 0x00, 0x01})

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 2 {
			return
		}
		anchored := data[0]&1 != 0
		v := newMemVFSSized(1 << 20)
		p, err := openOrCreate("", Options{
			MaxSize:   1 << 20,
			VFS:       v,
			Checksums: true,
			Anchored:  anchored,
		})
		if err != nil {
			t.Fatal(err)
		}
		// Mirror Create's durable commit 1 (slot A) before running operations.
		if err := p.Commit(0); err != nil {
			t.Fatal(err)
		}
		if anchored {
			if err := p.Checkpoint(); err != nil {
				t.Fatal(err)
			}
		}
		lastDurableAnchor := p.anchorSeq()
		liveClosed := false
		defer func() {
			if !liveClosed {
				_ = p.Close()
			}
		}()

		for i := 1; i < len(data); i++ {
			act := data[i] % 5
			prevAnchor := p.anchorSeq()
			switch act {
			case 0, 1:
				id, buf := p.AllocRun(1)
				buf[0] = 0x01
				buf[1] = byte(i)
				if err := p.Commit(id); err != nil {
					if p.Faulted() != nil {
						goto verifyReboot
					}
					p.Abort()
					continue
				}
				if !anchored {
					if p.anchorSeq() <= prevAnchor || v.unsynced {
						t.Fatalf("every-commit Commit advanced without clean barrier: anchor %d->%d unsynced=%v",
							prevAnchor, p.anchorSeq(), v.unsynced)
					}
					lastDurableAnchor = p.anchorSeq()
				} else if p.anchorSeq() != prevAnchor {
					t.Fatalf("anchored Commit advanced anchor without Checkpoint: %d->%d", prevAnchor, p.anchorSeq())
				}

			case 2:
				if err := p.Checkpoint(); err != nil {
					goto verifyReboot
				}
				if p.anchorSeq() != p.meta.Seq || v.unsynced {
					t.Fatalf("Checkpoint returned nil with anchor=%d seq=%d unsynced=%v",
						p.anchorSeq(), p.meta.Seq, v.unsynced)
				}
				lastDurableAnchor = p.anchorSeq()

			case 3:
				// Fail the first barrier (data barrier): anchor must NOT advance.
				v.skipSyncs = 0
				v.failSyncs = 1
				if anchored {
					_ = p.Checkpoint()
				} else {
					id, buf := p.AllocRun(1)
					buf[0] = 0x01
					if err := p.Commit(id); err != nil {
						p.Abort()
					}
				}
				v.failSyncs = 0
				if p.anchorSeq() != prevAnchor {
					t.Fatalf("failed pre-slot data barrier advanced anchor %d -> %d", prevAnchor, p.anchorSeq())
				}
				if p.Faulted() != nil {
					goto verifyReboot
				}

			case 4:
				// Pass data barrier (skipSyncs=1) and fail post-slot barrier:
				// anchor must NOT advance in memory and pager must latch Faulted.
				v.skipSyncs = 1
				v.failSyncs = 1
				if anchored {
					_ = p.Checkpoint()
				} else {
					id, buf := p.AllocRun(1)
					buf[0] = 0x01
					_ = p.Commit(id)
				}
				v.skipSyncs, v.failSyncs = 0, 0
				if p.anchorSeq() != prevAnchor {
					t.Fatalf("failed post-slot barrier advanced in-memory anchor %d -> %d", prevAnchor, p.anchorSeq())
				}
				if p.Faulted() != nil {
					goto verifyReboot
				}
			}
		}

	verifyReboot:
		wasFaulted := p.Faulted() != nil
		// Snapshot the durable crash image BEFORE Close so an unanchored live
		// pager is crash-tested without Close's clean checkpoint masking
		// uncheckpointed state.
		rv := v.reboot()
		liveClosed = true
		_ = p.Close()
		rp, err := Open("", Options{MaxSize: 1 << 20, VFS: rv, Checksums: true, Anchored: anchored})
		if err != nil {
			t.Fatalf("reboot Open: %v", err)
		}
		defer rp.Close()
		if !wasFaulted && rp.meta.Seq != lastDurableAnchor {
			t.Fatalf("unfaulted crash reboot recovered seq %d, want exact lastDurableAnchor %d", rp.meta.Seq, lastDurableAnchor)
		}
		if rp.meta.Seq < lastDurableAnchor {
			t.Fatalf("reboot recovered seq %d < lastDurableAnchor %d", rp.meta.Seq, lastDurableAnchor)
		}
	})
}
