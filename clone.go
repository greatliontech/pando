package pando

import (
	"context"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
)

// CloneTo writes a standalone, consistent sparse store file at path holding
// the exact database state pinned by this snapshot while concurrent readers,
// writers, and maintenance continue undisturbed on the source DB.
//
// path must not already exist (returns an error wrapping fs.ErrExist
// otherwise). Every copied page and overflow run is re-verified against its
// checksum or AEAD tag during the copy, and corruption aborts with ErrCorrupt and
// leaves path absent. Works from any source durability mode or an in-memory
// store (Options.Memory). Encrypted clones require the same EncryptionKey when
// opened.
//
// ctx is honored on entry (with ErrSnapshotClosed and ErrFaulted taking
// precedence), during the reachability and verification walk, between 16 MiB
// image write chunks, and prior to atomic installation at path. On cancellation
// before installation, any temporary file is removed so path remains absent and
// sn remains usable.
func (sn *Snapshot) CloneTo(ctx context.Context, path string) error {
	if !sn.gate.enter() {
		return ErrSnapshotClosed
	}
	defer sn.gate.exit()
	if err := sn.db.p.Faulted(); err != nil {
		return translateErr(err)
	}
	if ctx != nil && ctx.Done() == nil {
		ctx = nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if pager.WindowsShrinkGate {
		sn.db.p.ShrinkRLock()
		defer sn.db.p.ShrinkRUnlock()
	}
	reached, err := sn.db.reachOf(ctx, sn.s)
	if err != nil {
		return translateErr(err)
	}
	return translateErr(pager.WriteImage(ctx, path, sn.s, reached.runs))
}

// reachOf marks every unit the pinned state reaches, reading through
// the pin: the registry's frames and every named tree's frames,
// sidecar chains and extent runs, each frame and run re-verified
// against its digest as it is reached, caches notwithstanding — a
// frame rotted since the open verified it would otherwise be copied
// into the image as truth, and an image carries no page the pinned state
// cannot vouch for. The meta region is not marked: an image writes
// its own slot.
func (db *DB) reachOf(ctx context.Context, s *pager.Snap) (*markSet, error) {
	mark := newMarkSet(s.HighWater())
	if err := db.walkReach(ctx, s.Root(), s, &reachWalk{mark: mark, verify: s.ScrubFrame, run: s.ScrubRun}); err != nil {
		return nil, err
	}
	return mark, nil
}

// runs yields the marked units as maximal ascending runs.
func (m *markSet) runs(yield func(first node.UnitID, n int) error) error {
	for id := node.UnitID(0); id < m.hw; {
		if m.bits[id>>6] == 0 {
			id = (id>>6 + 1) << 6
			continue
		}
		if !m.has(id) {
			id++
			continue
		}
		start := id
		for id < m.hw && m.has(id) {
			id++
		}
		if err := yield(start, int(id-start)); err != nil {
			return err
		}
	}
	return nil
}
