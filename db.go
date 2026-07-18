package pando

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/greatliontech/pando/internal/pager"
)

// ErrClosed reports an operation on a closed database.
var ErrClosed = errors.New("pando: database closed")

// Options configures Open. The zero value is ready to use.
type Options struct {
	// PageSize is fixed at creation (default 4096); reopening adopts the
	// file's.
	PageSize int
	// MaxSize bounds the mapping reservation (default 1 TiB; virtual
	// address space is the only cost).
	MaxSize int64
	// NoChecksums disables page digests at creation. Checksums are on by
	// default; reopening adopts the file's setting.
	NoChecksums bool
	// Anchored selects the anchored sync mode: Update returns once its
	// batch publishes in memory — no barrier per commit — and
	// Checkpoint (or Close) makes everything since the last anchor
	// durable in one barrier pair. A crash loses at most the commits
	// since the last anchor, never consistency. Default: every commit
	// syncs.
	Anchored bool
}

// DB is one open database: many concurrent snapshot readers, one
// serialized write path with group commit.
type DB struct {
	p         *pager.Pager
	committed atomic.Pointer[pager.Snap]

	// cat caches resolved registry entries per registry root; viewPool
	// recycles read-transaction state (a View is otherwise a fistful of
	// allocations on a sub-microsecond path); writeTx is the committer's
	// persistent batch transaction, reset per batch.
	cat      atomic.Pointer[catalog]
	viewPool sync.Pool
	writeTx  *Tx

	writeq  chan *update
	closing chan struct{}
	wg      sync.WaitGroup

	// closeMu orders Update senders and live Views against Close: both
	// hold the read side (Update for the send, View for the whole
	// closure — borrowed slices reference the mapping, and Close unmaps
	// it), Close flips closed under the write side. So once Close
	// proceeds, no send can slip in after the committer's final drain (a
	// bare select on the closing channel could: with buffer space both
	// cases are ready and the send may win the race), and no View still
	// holds mapping memory when the unmap happens.
	closeMu sync.RWMutex
	closed  bool

	stats dbStats
}

type dbStats struct {
	commits, batches, updates, updateErrors atomic.Uint64
	applyNanos, syncNanos                   atomic.Uint64
	retiredPages                            atomic.Uint64
	// reusedPages mirrors the pager's counter: written by the committer
	// after each batch (the pager itself is single-goroutine state).
	reusedPages atomic.Uint64
}

// Stats is a snapshot of the engine's counters. ApplyNanos and
// SyncNanos split the write path at the apply/publication boundary:
// apply time crowding the sync window is the evidence that triggers
// parallel apply.
type Stats struct {
	Commits      uint64 // durable root swaps
	Batches      uint64 // write batches (>= Commits: all-failed batches publish nothing)
	Updates      uint64 // Update closures run
	UpdateErrors uint64 // closures that returned an error (rolled back)
	ApplyNanos   uint64 // time applying closures
	SyncNanos    uint64 // time in commit I/O (write + fsync + meta)
	RetiredPages uint64 // pages handed to reclamation by committed batches
	ReusedPages  uint64 // allocations served from the retired-page log this open
	Quarantined  uint64 // retired-page-log truncations found at open (leaked segments)
}

// update is one queued Update closure and its reply channel; a
// checkpoint request rides the same queue with a nil fn.
type update struct {
	fn         func(*Tx) error
	checkpoint bool
	done       chan struct{}
	err        error
	panicVal   any
}

// Open opens or creates the database at path.
func Open(path string, opt Options) (*DB, error) {
	p, err := pager.Open(path, pager.Options{
		PageSize:  opt.PageSize,
		MaxSize:   opt.MaxSize,
		Checksums: !opt.NoChecksums,
		Anchored:  opt.Anchored,
	})
	if err != nil {
		return nil, err
	}
	db := &DB{
		p:       p,
		writeq:  make(chan *update, 256),
		closing: make(chan struct{}),
	}
	db.viewPool.New = func() any { return &Tx{} }
	db.writeTx = &Tx{}
	db.committed.Store(p.Snapshot())
	db.wg.Add(1)
	go db.committer()
	return db, nil
}

// publishCatEntry adds a resolved registry entry to the catalog for
// regRoot, replacing the map wholesale. Concurrent publishers may drop
// each other's entries — only repeated resolution work, never wrong
// results: entries are pure functions of the immutable registry root.
func (db *DB) publishCatEntry(seq uint64, name string, ent catEntry) {
	old := db.cat.Load()
	m := make(map[string]catEntry, 8)
	if old != nil && old.seq == seq {
		for k, v := range old.m {
			m[k] = v
		}
	}
	m[name] = ent
	db.cat.Store(&catalog{seq: seq, m: m})
}

// Close shuts the write path down and closes the file. In-flight
// updates finish; queued ones that lost the race fail with ErrClosed.
func (db *DB) Close() error {
	db.closeMu.Lock()
	if db.closed {
		db.closeMu.Unlock()
		return ErrClosed
	}
	db.closed = true
	db.closeMu.Unlock()
	close(db.closing)
	db.wg.Wait()
	return db.p.Close()
}

// View runs fn over a read-only snapshot of the latest committed state.
// Borrowed slices returned by reads are valid until fn returns; Close
// waits for live Views before unmapping. fn must not call Close, and
// nesting Update inside a View can deadlock against a concurrent Close
// — run writes from their own goroutine instead.
func (db *DB) View(fn func(*Tx) error) error {
	db.closeMu.RLock()
	defer db.closeMu.RUnlock()
	if db.closed {
		return ErrClosed
	}
	s := pinSnap(db.committed.Load)
	tx := db.viewPool.Get().(*Tx)
	tx.reset(db, s, nil, s.Root(), s.Meta().Seq)
	err := fn(tx)
	tx.release()
	s.Release()
	db.viewPool.Put(tx)
	return err
}

// pinSnap acquires the newest published snapshot, pin-then-revalidate:
// after the pin lands, re-load the published state; if it moved, retry
// on the newer one. The total order over these sequentially consistent
// atomics is what guarantees any reclaim-floor scan running after a
// later publication observes the pin — a pin that failed revalidation
// is released before any page access, so pages it might have
// referenced are never read.
func pinSnap(load func() *pager.Snap) *pager.Snap {
	s := load()
	for {
		s.Acquire()
		s2 := load()
		if s2 == s {
			return s
		}
		s.Release()
		s = s2
	}
}

// Update queues fn for the write path and waits for its outcome: fn ran
// against the serialized write state and its changes are durable — in
// anchored sync, published, becoming durable at the next Checkpoint or
// Close — or fn failed (error or panic) and its changes were rolled
// back; other closures in the same batch are isolated from the
// failure. Batching is the engine's: closures queued together commit
// under one fsync. fn must not call Update on the same DB (the write
// path is single).
func (db *DB) Update(fn func(*Tx) error) error {
	u := &update{fn: fn, done: make(chan struct{})}
	db.closeMu.RLock()
	if db.closed {
		db.closeMu.RUnlock()
		return ErrClosed
	}
	// The send may block on a full queue; the committer is still
	// draining it (Close cannot pass closeMu until this send lands).
	db.writeq <- u
	db.closeMu.RUnlock()
	<-u.done
	if u.panicVal != nil {
		panic(u.panicVal)
	}
	return u.err
}

// Checkpoint durably anchors every Update that returned success before
// Checkpoint returned: one barrier pair covering everything since the
// last anchor. Meaningful in anchored sync (where commits publish in
// memory); in every-commit sync it is a no-op. Close checkpoints
// implicitly — ErrClosed from a closing database is non-confirmation,
// not non-durability.
func (db *DB) Checkpoint() error {
	u := &update{checkpoint: true, done: make(chan struct{})}
	db.closeMu.RLock()
	if db.closed {
		db.closeMu.RUnlock()
		return ErrClosed
	}
	db.writeq <- u
	db.closeMu.RUnlock()
	<-u.done
	return u.err
}

// Stats returns a snapshot of the engine's counters.
func (db *DB) Stats() Stats {
	return Stats{
		Commits:      db.stats.commits.Load(),
		Batches:      db.stats.batches.Load(),
		Updates:      db.stats.updates.Load(),
		UpdateErrors: db.stats.updateErrors.Load(),
		ApplyNanos:   db.stats.applyNanos.Load(),
		SyncNanos:    db.stats.syncNanos.Load(),
		RetiredPages: db.stats.retiredPages.Load(),
		ReusedPages:  db.stats.reusedPages.Load(),
		Quarantined:  db.p.Quarantined(),
	}
}

// committer is the write path: it owns the pager exclusively, collects
// queued updates into batches, applies them serially with per-closure
// savepoint isolation, and publishes each batch through one root swap.
// Apply and publication are separate stages with an explicit boundary —
// the seam commit pipelining and parallel apply slot into later.
func (db *DB) committer() {
	defer db.wg.Done()
	for {
		var u *update
		select {
		case <-db.closing:
			db.drainClosed()
			return
		case u = <-db.writeq:
		}
		batch := []*update{u}
		for len(batch) < cap(db.writeq) {
			select {
			case u2 := <-db.writeq:
				batch = append(batch, u2)
			default:
				goto collected
			}
		}
	collected:
		db.runBatch(batch)
	}
}

// drainClosed fails every update that raced Close into the queue.
func (db *DB) drainClosed() {
	for {
		select {
		case u := <-db.writeq:
			u.err = ErrClosed
			close(u.done)
		default:
			return
		}
	}
}

// applyOne runs one closure under a savepoint, converting a panic into
// a rollback plus re-panic at the caller.
func (db *DB) applyOne(tx *Tx, u *update) {
	sp := db.p.Save()
	ts := tx.snap()
	defer func() {
		if r := recover(); r != nil {
			u.panicVal = r
			u.err = fmt.Errorf("pando: update panicked")
		}
		if u.err == nil && tx.poisoned != nil {
			// The closure swallowed a mutating-operation failure; the
			// half-applied state must not commit.
			u.err = fmt.Errorf("pando: update rolled back, a mutation failed mid-flight: %w", tx.poisoned)
		}
		if u.err != nil {
			db.p.RollbackTo(sp)
			tx.restore(ts)
			db.stats.updateErrors.Add(1)
		}
	}()
	u.err = u.fn(tx)
}

// runBatch applies a batch and publishes it.
func (db *DB) runBatch(batch []*update) {
	db.stats.batches.Add(1)
	t0 := time.Now()
	tx := db.writeTx
	tx.reset(db, db.p, db.p, db.p.Root(), db.p.Meta().Seq)
	defer tx.release()
	ckpt := false
	for _, u := range batch {
		if u.checkpoint {
			ckpt = true
			continue
		}
		db.stats.updates.Add(1)
		db.applyOne(tx, u)
	}
	db.stats.applyNanos.Add(uint64(time.Since(t0)))
	var commitErr error
	if tx.anyDirty() {
		commitErr = tx.flushRegistry()
		retired := uint64(len(db.p.Retired()))
		t1 := time.Now()
		if commitErr == nil {
			commitErr = db.p.Commit(tx.reg.Root())
		}
		db.stats.syncNanos.Add(uint64(time.Since(t1)))
		if commitErr != nil {
			db.p.Abort()
		} else {
			db.stats.commits.Add(1)
			db.stats.retiredPages.Add(retired)
			db.stats.reusedPages.Store(db.p.ReusedPages())
			db.committed.Store(db.p.Snapshot())
		}
	} else {
		db.p.Abort()
	}
	var ckptErr error
	if ckpt {
		// After the batch's publication: the checkpoint covers every
		// commit accepted before it, including this batch's.
		ckptErr = db.p.Checkpoint()
	}
	for _, u := range batch {
		if u.checkpoint {
			u.err = ckptErr
		} else if u.err == nil && commitErr != nil {
			u.err = commitErr
		}
		close(u.done)
	}
}
