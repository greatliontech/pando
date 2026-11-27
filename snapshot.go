package pando

import (
	"errors"

	"github.com/greatliontech/pando/internal/pager"
)

// ErrSnapshotClosed reports a View on a closed Snapshot.
const ErrSnapshotClosed errSentinel = "pando: snapshot closed"

// Snapshot is a long-lived pinned read view of one committed state:
// reads through it observe that state regardless of later commits,
// and every borrowed slice stays valid until Close. An open snapshot
// keeps every unit its state references off-limits to reuse and
// compaction; churn born after the pin recycles normally, so the
// space cost of holding one is bounded by the pinned state plus its
// unreclaimed history, not by ongoing writes — still, hold snapshots
// for as long as needed and no longer. Safe for concurrent use by any
// number of goroutines, Close included: a View that began before a
// concurrent Close completes under the pin; Close is idempotent. A
// View closure must not call this snapshot's Close (the view gate is
// held shared for the closure's duration and is not upgradeable) nor
// DB.Close (which waits for every open snapshot) — either composition
// deadlocks, exactly as an Update closure must not call Update.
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

// Snapshot pins the newest committed state and returns the handle.
// Refused, at once, once Close has begun (REQ-reclaim-close-drain).
func (db *DB) Snapshot() (*Snapshot, error) {
	mu, gidx, ok := db.gate.enter()
	if !ok {
		return nil, ErrClosed
	}
	defer db.gate.exit(mu)
	if err := db.p.Faulted(); err != nil {
		return nil, err
	}
	if db.coord != nil {
		slotIdx, err := db.coord.AcquireReaderSlot()
		if err != nil {
			if errors.Is(err, pager.ErrCoordinatorClosed) {
				return nil, ErrClosed
			}
			return nil, err
		}
		s, stripe, err := db.p.AcquireSharedSnap(slotIdx, gidx, &db.committed)
		if err != nil {
			db.coord.ReleaseReaderSlot(slotIdx)
			return nil, err
		}
		db.snapGate.Add(1)
		return &Snapshot{db: db, s: s, stripe: stripe, slotIdx: slotIdx}, nil
	}
	s, stripe := pinSnapHint(&db.committed, gidx)
	db.snapGate.Add(1)
	return &Snapshot{db: db, s: s, stripe: stripe, slotIdx: -1}, nil
}

// Seq is the commit seq this snapshot pins.
func (sn *Snapshot) Seq() uint64 { return sn.s.Seq() }

// View runs fn against the snapshot's state. Borrowed slices obey the
// usual closure lifetime; the snapshot itself outlives any number of
// Views until Close. Reads nested inside fn belong on fn's own Tx; a
// View issued from inside fn once this snapshot's Close is pending
// returns ErrSnapshotClosed at once rather than deadlocking against
// it.
func (sn *Snapshot) View(fn func(*Tx) error) error {
	if !sn.gate.enter() {
		return ErrSnapshotClosed
	}
	defer sn.gate.exit()
	if err := sn.db.p.Faulted(); err != nil {
		return err
	}
	if pager.WindowsShrinkGate {
		sn.db.p.ShrinkRLock()
		defer sn.db.p.ShrinkRUnlock()
	}
	return sn.db.runView(sn.s, fn)
}

// Close releases the pin, waiting out in-flight Views. Idempotent;
// after it, Views refuse and the engine's close (and reclamation past
// this state) may proceed.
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
