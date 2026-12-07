package pando

import (
	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
)

// CloneTo writes a store file at path holding exactly the state this
// snapshot pins (REQ-core-clone): the pinned meta as the image's slot
// and every unit the state reaches — the registry, every tree's node
// frames, sidecar chains and extent runs — byte-identical at the same
// unit id, each frame and run verified against its digest as it is
// read, so a rotten source refuses with ErrCorrupt and leaves nothing
// at the path. The path must not exist (fs.ErrExist otherwise); the
// image lands whole or not at all under the creation discipline.
// Writers, other snapshots and maintenance continue on the source
// throughout. Opening the image yields a store observably identical
// to a View of this snapshot; the units the state does not reach are
// holes the image's first leak sweep returns to its pool.
func (sn *Snapshot) CloneTo(path string) error {
	if !sn.gate.enter() {
		return ErrSnapshotClosed
	}
	defer sn.gate.exit()
	if err := sn.db.p.Faulted(); err != nil {
		return translateErr(err)
	}
	if pager.WindowsShrinkGate {
		sn.db.p.ShrinkRLock()
		defer sn.db.p.ShrinkRUnlock()
	}
	reached, err := sn.db.reachOf(sn.s)
	if err != nil {
		return translateErr(err)
	}
	return translateErr(pager.WriteImage(path, sn.s, reached.runs))
}

// reachOf marks every unit the pinned state reaches, reading through
// the pin: the registry's frames and every named tree's frames,
// sidecar chains and extent runs, each frame and run re-verified
// against its digest as it is reached, caches notwithstanding — a
// frame rotted since the open verified it would otherwise be copied
// into the image as truth; an image carries no page the pinned state
// cannot vouch for. The meta region is not marked: an image writes
// its own slot.
func (db *DB) reachOf(s *pager.Snap) (*markSet, error) {
	mark := newMarkSet(s.HighWater())
	if err := db.walkReach(s.Root(), s, &reachWalk{mark: mark, verify: s.ScrubFrame, run: s.ScrubRun}); err != nil {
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
