package pando

import (
	"errors"
	"sync"

	"github.com/greatliontech/pando/internal/pager"
)

// ErrSnapshotClosed reports a View on a closed Snapshot.
var ErrSnapshotClosed = errors.New("pando: snapshot closed")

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
	db     *DB
	s      *pager.Snap
	stripe int
	// mu mirrors the DB's close gate at snapshot scope: Views hold it
	// shared for their whole closure so a concurrent Close cannot
	// drop the pin mid-read (the pin is what keeps reuse away from
	// this state's pages while borrowed slices are live).
	mu     sync.RWMutex
	closed bool
}

// Snapshot pins the newest committed state and returns the handle.
// Refused once Close has begun (REQ-reclaim-close-drain: new
// acquisitions refuse once closing begins).
func (db *DB) Snapshot() (*Snapshot, error) {
	db.closeMu.RLock()
	defer db.closeMu.RUnlock()
	if db.closed {
		return nil, ErrClosed
	}
	s, stripe := pinSnap(db.committed.Load)
	db.snapGate.Add(1)
	return &Snapshot{db: db, s: s, stripe: stripe}, nil
}

// Seq is the commit seq this snapshot pins.
func (sn *Snapshot) Seq() uint64 { return sn.s.Seq() }

// View runs fn against the snapshot's state. Borrowed slices obey the
// usual closure lifetime; the snapshot itself outlives any number of
// Views until Close.
func (sn *Snapshot) View(fn func(*Tx) error) error {
	sn.mu.RLock()
	defer sn.mu.RUnlock()
	if sn.closed {
		return ErrSnapshotClosed
	}
	return sn.db.runView(sn.s, fn)
}

// Close releases the pin, waiting out in-flight Views. Idempotent;
// after it, Views refuse and the engine's close (and reclamation past
// this state) may proceed.
func (sn *Snapshot) Close() error {
	sn.mu.Lock()
	defer sn.mu.Unlock()
	if sn.closed {
		return nil
	}
	sn.closed = true
	sn.s.Release(sn.stripe)
	sn.db.snapGate.Done()
	return nil
}
