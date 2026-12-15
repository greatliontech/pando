package pager

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

func TestPagerWriteImageMaintReachLeakAndDefragPrimitives(t *testing.T) {
	p, err := Create("", Options{Memory: true, Checksums: true, MaxSize: 16 << 20})
	if err != nil {
		t.Fatalf("Create(Memory): %v", err)
	}
	defer func() { _ = p.Close() }()

	if p.MetaUnitCount() != 2 {
		t.Fatalf("MetaUnitCount = %d, want 2", p.MetaUnitCount())
	}
	if p.MaxUnits() != (16<<20)/UnitSize {
		t.Fatalf("MaxUnits = %d, want %d", p.MaxUnits(), (16<<20)/UnitSize)
	}

	// MarkLeak overrides SettleLeak within the same batch; next SettleLeak clears it.
	p.SettleLeak()
	p.MarkLeak()
	p.SettleLeak() // must NOT override MarkLeak in the same batch!
	var ids []node.UnitID
	for i := 0; i < 8; i++ {
		id, buf := p.AllocFrames(1, 1)
		buf[0] = node.PageLeafInterleaved
		ids = append(ids, id)
	}
	if err := p.Commit(ids[len(ids)-1]); err != nil {
		t.Fatalf("Commit 1: %v", err)
	}
	if !p.LeakPending() {
		t.Fatal("LeakPending = false after MarkLeak + SettleLeak in same batch, want true")
	}

	// Pin Seq 1 snapshot so MaintStates includes current + anchor + pinned snap.
	sn1 := p.Snapshot()
	stripe := sn1.AcquireHint(0)
	defer sn1.Release(stripe)
	if sn1.Refs() != 1 {
		t.Fatalf("sn1.Refs() = %d, want 1", sn1.Refs())
	}

	// Second batch: retire half the frames, allocate one new root, test BatchReach & RetiredInRange.
	p.Retire(ids[0])
	p.Retire(ids[1])
	p.Retire(ids[2])
	if got := p.RetiredInRange(ids[0], ids[2]); got != 2 {
		t.Fatalf("RetiredInRange = %d, want 2", got)
	}
	newRoot, rbuf := p.AllocFrames(1, 1)
	rbuf[0] = node.PageLeafInterleaved

	var batchSeen []node.UnitID
	p.BatchReach(func(first node.UnitID, count int) {
		for u := 0; u < count; u++ {
			batchSeen = append(batchSeen, first+node.UnitID(u))
		}
	})
	for _, want := range []node.UnitID{ids[0], ids[1], ids[2], newRoot} {
		if !slices.Contains(batchSeen, want) {
			t.Fatalf("BatchReach %v missing unit %d", batchSeen, want)
		}
	}

	p.SettleLeak()
	if err := p.Commit(newRoot); err != nil {
		t.Fatalf("Commit 2: %v", err)
	}
	if p.LeakPending() {
		t.Fatal("LeakPending = true after SettleLeak commit, want false")
	}
	if p.RPLUnits() == 0 {
		t.Fatal("RPLUnits = 0 after retiring pages into RPL")
	}

	states, err := p.MaintStates()
	if err != nil || len(states) < 3 {
		t.Fatalf("MaintStates = (len=%d, %v), want >= 3", len(states), err)
	}

	var rplSeen []node.UnitID
	p.RPLReach(func(first node.UnitID, count int) {
		for u := 0; u < count; u++ {
			rplSeen = append(rplSeen, first+node.UnitID(u))
		}
	})
	if !slices.Contains(rplSeen, ids[0]) {
		t.Fatalf("RPLReach %v missing retired unit %d", rplSeen, ids[0])
	}

	// Exercise DefragTargetsScratch, CircuitExclusionCount, and ClearQuarantinedThrough.
	p.SetCircuitExclusions([]node.UnitRange{{Lo: 2, Hi: 6}})
	if p.CircuitExclusionCount() != 1 {
		t.Fatalf("CircuitExclusionCount = %d, want 1", p.CircuitExclusionCount())
	}
	_ = p.DefragTargetsScratch(4, 2)
	_ = p.DefragTargetsScratch(4, 2)
	_ = p.DefragTargetsScratch(4, 0)
	p.SetCircuitExclusions(nil)
	p.ClearQuarantinedThrough(p.Meta().Seq)
	_ = p.ReleaseOwed()

	// WriteImage from memory-backed Snap onto real OS disk file, then Open and verify!
	sn2 := p.Snapshot()
	imgPath := filepath.Join(t.TempDir(), "cloned.pando")
	if err := WriteImage(context.Background(), imgPath, sn2, func(yield func(first node.UnitID, n int) error) error {
		return yield(newRoot, 1)
	}); err != nil {
		t.Fatalf("WriteImage: %v", err)
	}
	reopened, err := Open(imgPath, Options{Checksums: true})
	if err != nil {
		t.Fatalf("Open(WriteImage output): %v", err)
	}
	defer reopened.Close()
	if reopened.Meta().Root != uint64(newRoot) || !reopened.LeakPending() {
		t.Fatalf("reopened Meta = (Root=%d, LeakPending=%v), want (%d, true)", reopened.Meta().Root, reopened.LeakPending(), newRoot)
	}

	// WriteImage must refuse an out-of-bounds run with ErrStructure and leave path absent.
	badPath := filepath.Join(t.TempDir(), "bad.pando")
	if err := WriteImage(context.Background(), badPath, sn2, func(yield func(first node.UnitID, n int) error) error {
		return yield(p.HighWater()+100, 1)
	}); !errors.Is(err, node.ErrStructure) {
		t.Fatalf("WriteImage(out-of-bounds) = %v, want ErrStructure", err)
	}

	// Pre-canceled and mid-run canceled WriteImage must return ctx.Err() and leave dir clean.
	cancelDir := t.TempDir()
	preCtx, preCancel := context.WithCancel(context.Background())
	preCancel()
	if err := WriteImage(preCtx, filepath.Join(cancelDir, "pre.pando"), sn2, func(yield func(first node.UnitID, n int) error) error {
		t.Fatal("reached should not run when ctx is pre-canceled")
		return nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("WriteImage(pre-canceled) = %v, want context.Canceled", err)
	}
	midCtx, midCancel := context.WithCancel(context.Background())
	var yieldErr error
	if err := WriteImage(midCtx, filepath.Join(cancelDir, "mid.pando"), sn2, func(yield func(first node.UnitID, n int) error) error {
		if err := yield(newRoot, 1); err != nil {
			return err
		}
		midCancel()
		yieldErr = yield(newRoot, 1)
		return yieldErr
	}); !errors.Is(err, context.Canceled) || !errors.Is(yieldErr, context.Canceled) {
		t.Fatalf("WriteImage(mid-canceled) = (%v, yieldErr=%v), want context.Canceled from yield", err, yieldErr)
	}
	if entries, err := os.ReadDir(cancelDir); err != nil || len(entries) != 0 {
		t.Fatalf("canceled WriteImage leaked files in dir: entries=%v err=%v", entries, err)
	}
}
