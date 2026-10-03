package pando

import (
	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
	"github.com/greatliontech/pando/internal/tree"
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
		return err
	}
	reached, err := sn.db.reachOf(sn.s)
	if err != nil {
		return err
	}
	return sn.db.p.WriteImage(path, sn.s, reached.runs)
}

// reachOf marks every unit the pinned state reaches, reading through
// the pin: the registry's frames and every named tree's frames,
// sidecar chains and extent runs, each re-verified against its digest
// as it is reached with the verification cache bypassed — the walk's
// own reads trust the open's verified set, and a frame rotted since
// the open verified it would otherwise be copied into the image as
// truth. The meta region is not marked: an image writes its own slot.
// The first fault ends the walk.
func (db *DB) reachOf(s *pager.Snap) (*markSet, error) {
	mark := newMarkSet(s.HighWater())
	var fault error
	frame := func(id node.UnitID, units int) error {
		mark.run(id, units)
		if err := s.ScrubFrame(id, units); err != nil {
			if fault == nil {
				fault = err
			}
			return err
		}
		return nil
	}
	run := func(head node.UnitID, units int) {
		mark.run(head, units)
		if err := s.ScrubRun(head, units); err != nil && fault == nil {
			fault = err
		}
	}
	var reg tree.Tree
	db.resetRegistry(&reg, s.Root(), s, nil)
	err := reg.ReachRecords(frame, run, nil, nil)
	if fault != nil {
		return nil, fault
	}
	if err != nil {
		return nil, err
	}
	err = db.eachTree(&reg, s, nil, func(name string, t *tree.Tree) error {
		if err := t.ReachRecords(frame, run, nil, nil); err != nil {
			return err
		}
		return fault
	})
	if fault != nil {
		return nil, fault
	}
	return mark, err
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
