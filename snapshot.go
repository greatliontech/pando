package pando

import (
	"errors"

	"github.com/greatliontech/pando/internal/pager"
)

// Snapshot is a long-lived pinned read view of one committed database state.
// Reads through Snapshot.View and online backups via Snapshot.CloneTo observe
// that exact state regardless of concurrent or subsequent commits and
// maintenance.
//
// Snapshot is safe for concurrent use by multiple goroutines, including Close.
// Holding a Snapshot prevents space referenced by the pinned state from being
// reclaimed or compacted, and DB.Close blocks until all open Snapshots are
// closed — always close Snapshots promptly when done. Do not call
// Snapshot.Close or DB.Close from inside a Snapshot.View closure.
type Snapshot struct {
	db      *DB
	s       *pager.Snap
	stripe  int
	slotIdx int
	// gate is the engine's close gate at snapshot scope: Views enter
	// it for their whole closure so a concurrent Close cannot drop
	// the pin mid-read (the pin is what keeps reuse away from this
	// state's pages while borrowed slices are live), and a View
	// nested inside a View under a pending Close is refused at once
	// rather than deadlocked (see closeGate).
	gate closeGate
}

// Snapshot pins the latest committed state and returns a Snapshot handle.
// Fails with ErrClosed once DB.Close has begun, ErrFaulted if the DB has
// latched, or ErrReadersFull if all CrossProcessOptions.MaxReaders slots are
// occupied. Always call Snapshot.Close when finished.
func (db *DB) Snapshot() (*Snapshot, error) {
	mu, gidx, ok := db.gate.enter()
	if !ok {
		return nil, ErrClosed
	}
	defer db.gate.exit(mu)
	if err := db.p.Faulted(); err != nil {
		return nil, translateErr(err)
	}
	if db.coord != nil {
		slotIdx, err := db.coord.AcquireReaderSlot()
		if err != nil {
			if errors.Is(err, pager.ErrCoordinatorClosed) {
				return nil, ErrClosed
			}
			return nil, translateErr(err)
		}
		s, stripe, err := db.p.AcquireSharedSnap(slotIdx, gidx, &db.committed)
		if err != nil {
			db.coord.ReleaseReaderSlot(slotIdx)
			return nil, translateErr(err)
		}
		db.p.ShrinkRLock()
		db.reconcileAdoptedTreeUnits(s, s.Root(), s.Seq())
		db.p.ShrinkRUnlock()
		db.snapGate.Add(1)
		return &Snapshot{db: db, s: s, stripe: stripe, slotIdx: slotIdx}, nil
	}
	s, stripe := pinSnapHint(&db.committed, gidx)
	db.snapGate.Add(1)
	return &Snapshot{db: db, s: s, stripe: stripe, slotIdx: -1}, nil
}

// Seq returns the commit sequence number pinned by this snapshot.
func (sn *Snapshot) Seq() uint64 { return sn.s.Seq() }

// View runs fn against the snapshot's pinned state. Borrowed value slices
// returned by Tree.Get and Cursor.Value are read-only and valid only until fn
// returns. Do not modify them, and copy if needed longer. Returns
// ErrSnapshotClosed once Close has begun. fn must not call Snapshot.Close or
// DB.Close.
func (sn *Snapshot) View(fn func(*Tx) error) error {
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
	return translateErr(sn.db.runView(sn.s, fn))
}

// Close releases the snapshot pin after waiting for any in-flight Views and
// CloneTo calls to finish. Close is idempotent and always returns nil, and
// subsequent Views and CloneTo calls return ErrSnapshotClosed.
func (sn *Snapshot) Close() error {
	// The release runs inside the shut: no View is inside and none can
	// enter, and a concurrent Close that loses returns only after the
	// pin is gone — after Close, the engine's close and reclamation
	// past this state may proceed, whichever caller's Close it was.
	sn.gate.shut(func() {
		sn.s.Release(sn.stripe)
		if sn.slotIdx >= 0 {
			sn.db.coord.ReleaseReaderSlot(sn.slotIdx)
		}
		sn.db.snapGate.Done()
	})
	return nil
}
