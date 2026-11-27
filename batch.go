package pando

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/greatliontech/pando/internal/pager"
)

// update is one queued Update closure and its reply channel; a
// checkpoint request rides the same queue with a nil fn.
type update struct {
	fn         func(*Tx) error
	scope      []string // declared write scope; nil = whole database
	scopeBuf   []string
	pooled     bool
	checkpoint bool
	// first marks a creation's initializing update: its batch
	// publishes even when the closure wrote nothing, since the first
	// commit is what makes the created file a store (REQ-core-create).
	first    bool
	done     chan struct{}
	err      error
	panicVal any
}

func (u *update) signalDone() {
	if u.pooled {
		u.done <- struct{}{}
		return
	}
	close(u.done)
}

func (db *DB) acquireUpdate() *update {
	return db.updatePool.Get().(*update)
}

func (db *DB) checkWritable() error {
	mu, _, ok := db.gate.enter()
	if !ok {
		return ErrClosed
	}
	err := db.p.Faulted()
	readOnly := db.p.ReadOnly()
	db.gate.exit(mu)
	if err != nil {
		return err
	}
	if readOnly {
		return ErrReadOnly
	}
	return nil
}

func (db *DB) releaseUpdate(u *update) {
	if !u.pooled {
		return
	}
	u.fn = nil
	clear(u.scopeBuf[:cap(u.scopeBuf)])
	u.scopeBuf = u.scopeBuf[:0]
	u.scope = nil
	u.checkpoint = false
	u.first = false
	u.err = nil
	u.panicVal = nil
	db.updatePool.Put(u)
}

func (db *DB) enqueueFirst(fn func(*Tx) error) error {
	u := db.acquireUpdate()
	u.fn = fn
	u.first = true
	return db.enqueue(u)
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
	if db.p.ReadOnly() {
		return db.checkWritable()
	}
	u := db.acquireUpdate()
	u.fn = fn
	return db.enqueue(u)
}

// enqueue submits one update to the write path and waits for its
// batch's outcome, re-raising a closure panic in the caller.
func (db *DB) enqueue(u *update) error {
	mu, _, ok := db.gate.enter()
	if !ok {
		db.releaseUpdate(u)
		return ErrClosed
	}
	if err := db.p.Faulted(); err != nil {
		db.gate.exit(mu)
		db.releaseUpdate(u)
		return err
	}
	if db.p.ReadOnly() {
		db.gate.exit(mu)
		db.releaseUpdate(u)
		return ErrReadOnly
	}
	select {
	case db.writeq <- u:
	default:
		db.stats.waiters.Add(1)
		db.writeq <- u
		db.stats.waiters.Add(^uint64(0))
	}
	db.gate.exit(mu)
	<-u.done
	panicVal := u.panicVal
	err := u.err
	db.releaseUpdate(u)
	if panicVal != nil {
		panic(panicVal)
	}
	return err
}

// UpdateScoped is Update with a declared write scope: fn may read any
// tree but write only the named ones — an out-of-scope write returns
// ErrOutOfScope to the closure, and creating or dropping a tree
// requires its name in the scope. Closures whose scopes share no tree
// may apply concurrently within one batch; the published state is
// always equivalent to applying the batch serially in arrival order,
// and closures with intersecting scopes (or any unscoped Update in
// the batch) keep their relative order. Reads of trees a concurrent
// closure writes see the start-of-batch state. A nil or empty scope
// declares the empty set — the closure may read anything and write
// nothing (use Update for the undeclared whole-database scope).
func (db *DB) UpdateScoped(scope []string, fn func(*Tx) error) error {
	if db.p.ReadOnly() {
		return db.checkWritable()
	}
	u := db.acquireUpdate()
	u.fn = fn
	if u.scopeBuf == nil {
		u.scopeBuf = make([]string, 0, max(4, len(scope)))
	}
	u.scopeBuf = append(u.scopeBuf[:0], scope...)
	u.scope = u.scopeBuf
	return db.enqueue(u)
}

// Checkpoint durably anchors every Update that returned success before
// Checkpoint returned: one barrier pair covering everything since the
// last anchor. Meaningful in anchored sync (where commits publish in
// memory); in every-commit sync it is a no-op. Close checkpoints
// implicitly.
func (db *DB) Checkpoint() error {
	if db.p.ReadOnly() {
		return db.checkWritable()
	}
	u := db.acquireUpdate()
	u.checkpoint = true
	return db.enqueue(u)
}

// committer is the write path: it owns the pager exclusively, collects
// queued updates into batches, applies them — serially with
// per-closure savepoint isolation, or fanned over worker groups when
// the batch's declared scopes partition — and publishes each batch
// through one root swap.
func (db *DB) committer() {
	defer db.wg.Done()
	var batchBuf []*update
	for {
		var u *update
		select {
		case <-db.closing:
			db.drainClosed()
			return
		case u = <-db.writeq:
		}
		db.stats.applying.Add(1)
		batch := append(batchBuf[:0], u)
		for len(batch) < cap(db.writeq) {
			select {
			case u2 := <-db.writeq:
				db.stats.applying.Add(1)
				batch = append(batch, u2)
			default:
				goto collected
			}
		}
	collected:
		db.runBatch(batch)
		clear(batch)
		batchBuf = batch[:0]
	}
}

// drainClosed fails every update that raced Close into the queue.
func (db *DB) drainClosed() {
	for {
		select {
		case u := <-db.writeq:
			u.err = ErrClosed
			u.signalDone()
		default:
			return
		}
	}
}

// applyOne runs one closure under a savepoint, converting a panic into
// a rollback plus re-panic at the caller.
func (db *DB) applyOne(tx *Tx, u *update, rollback func()) {
	ts := tx.snap()
	defer func() {
		if r := recover(); r != nil {
			u.panicVal = r
			u.err = fmt.Errorf("pando: update panicked")
		}
		if u.err == nil && tx.poisoned != nil {
			u.err = fmt.Errorf("pando: update rolled back, a mutation failed mid-flight: %w", tx.poisoned)
		}
		if u.err != nil {
			rollback()
			tx.restore(ts)
			db.stats.updateErrors.Add(1)
		}
	}()
	u.err = u.fn(tx)
}

// partitionScoped groups a batch's scoped updates by scope
// intersection (union-find over tree names): closures naming a common
// tree share a group and keep arrival order; disjoint groups commute.
// Returns nil when the batch must run serially — any unscoped update,
// any checkpoint-only batch, or fewer than two groups.
func partitionScoped(batch []*update) [][]*update {
	if len(batch) < 2 {
		return nil
	}
	scopedCount := 0
	for _, u := range batch {
		if u.checkpoint {
			continue
		}
		if u.scope == nil {
			return nil
		}
		scopedCount++
	}
	if scopedCount < 2 {
		return nil
	}
	find := map[string]int{} // tree name -> group id
	parent := []int{}
	var root func(int) int
	root = func(x int) int {
		for parent[x] != x {
			parent[x] = parent[parent[x]]
			x = parent[x]
		}
		return x
	}
	groupOf := make([]int, len(batch))
	for i, u := range batch {
		if u.checkpoint {
			groupOf[i] = -1
			continue
		}
		if u.scope == nil {
			return nil
		}
		g := -1
		for _, name := range u.scope {
			if prev, ok := find[name]; ok {
				pr := root(prev)
				if g == -1 {
					g = pr
				} else if pr != root(g) {
					parent[pr] = root(g)
				}
			}
		}
		if g == -1 {
			g = len(parent)
			parent = append(parent, g)
		}
		for _, name := range u.scope {
			find[name] = g
		}
		groupOf[i] = g
	}
	byRoot := map[int][]*update{}
	order := []int{}
	for i, u := range batch {
		if groupOf[i] < 0 {
			continue
		}
		r := root(groupOf[i])
		if _, ok := byRoot[r]; !ok {
			order = append(order, r)
		}
		byRoot[r] = append(byRoot[r], u)
	}
	if len(order) < 2 {
		return nil
	}
	groups := make([][]*update, 0, len(order))
	for _, r := range order {
		groups = append(groups, byRoot[r])
	}
	return groups
}

// applyParallel fans a partitioned batch's groups over worker
// goroutines: each group applies its closures serially against its
// own pager shard and scoped transaction, then the leader folds every
// shard into the open batch and replays the groups' registry intents.
func (db *DB) applyParallel(leader *Tx, groups [][]*update) error {
	n := len(groups)
	if cap(db.groupShards) < n {
		db.groupShards = make([]*pager.Shard, n)
	}
	shards := db.groupShards[:n]
	if cap(db.groupActive) < n {
		db.groupActive = make([]*Tx, n)
	}
	txs := db.groupActive[:n]
	regRoot, seq := leader.regRoot, leader.seq
	var wg sync.WaitGroup
	for i, g := range groups {
		sh := db.p.NewShard()
		gtx := db.acquireGroupTx(sh, regRoot, seq)
		shards[i], txs[i] = sh, gtx
		wg.Add(1)
		go func(g []*update, sh *pager.Shard, gtx *Tx) {
			defer wg.Done()
			for _, u := range g {
				db.stats.updates.Add(1)
				gtx.setScope(u.scope)
				sp := sh.Save()
				db.applyOne(gtx, u, func() { sh.RollbackTo(sp) })
				gtx.clearScope()
			}
		}(g, sh, gtx)
	}
	wg.Wait()
	var foldErr error
	for i := range groups {
		db.p.Fold(shards[i])
		if foldErr == nil {
			foldErr = txs[i].foldInto(leader)
		}
		db.releaseGroupTx(txs[i])
		shards[i], txs[i] = nil, nil
	}
	return foldErr
}

func (db *DB) failBatch(batch []*update, err error) {
	db.stats.applying.Store(0)
	for _, u := range batch {
		u.err = err
		u.signalDone()
	}
}

// runBatch applies a batch and publishes it.
func (db *DB) runBatch(batch []*update) {
	db.stats.batches.Add(1)
	t0 := time.Now()
	tx := db.writeTx
	if freshHandles {
		tx = &Tx{}
	}
	if err := db.p.Faulted(); err != nil {
		db.failBatch(batch, err)
		return
	}
	if db.coord != nil {
		releaseWriter, werr := db.coord.AcquireWriter(context.Background(), db.closing)
		if werr != nil {
			if errors.Is(werr, pager.ErrCoordinatorClosed) {
				werr = ErrClosed
			}
			db.failBatch(batch, werr)
			return
		}
		defer releaseWriter()

		adopted, serr := db.p.SyncFromDiskForWrite(&db.committed)
		if serr != nil {
			if db.p.Faulted() != nil {
				db.notifyFaultWaiters()
			}
			db.failBatch(batch, serr)
			return
		}
		if adopted {
			db.p.SetCircuitExclusions(nil)
			db.defrag = nil
			if db.p.LeakPending() {
				db.recordSkip(db.p.Meta().Seq, 0)
			}
			db.coord.PublishCommit(db.p.Meta().Seq)
			db.notifyWaiters()
		}
	}
	tx.reset(db, db.p, db.p, db.p.Root(), db.p.Meta().Seq)
	ckpt := false
	for _, u := range batch {
		if u.checkpoint {
			ckpt = true
		}
	}
	batchDefrag := db.saveDefrag()
	var commitErr error
	if groups := partitionScoped(batch); groups != nil {
		db.stats.parallelBatches.Add(1)
		commitErr = db.applyParallel(tx, groups)
	} else {
		for _, u := range batch {
			if u.checkpoint {
				continue
			}
			db.stats.updates.Add(1)
			if u.scope != nil {
				tx.setScope(u.scope)
			}
			sp := db.p.Save()
			dsp := db.saveDefrag()
			db.applyOne(tx, u, func() {
				db.p.RollbackTo(sp)
				db.restoreDefrag(dsp)
			})
			tx.clearScope()
		}
	}
	db.stats.applyNanos.Add(uint64(time.Since(t0)))
	first := false
	for _, u := range batch {
		if u.first && u.err == nil {
			first = true
		}
	}
	if commitErr != nil {
		db.p.Abort()
	} else if tx.anyDirty() || first {
		pureDataBatch := !(tx.regReady && tx.regState.Dirty()) && len(tx.dropped) == 0 && len(tx.created) == 0
		commitErr = tx.flushRegistry()
		retired := uint64(len(db.p.Retired()))
		t1 := time.Now()
		if commitErr == nil {
			if tx.skipFaults > 0 {
				db.p.MarkLeak()
			}
			commitErr = db.p.Commit(tx.currentRegRoot())
		}
		db.stats.syncNanos.Add(uint64(time.Since(t1)))
		if commitErr != nil {
			db.p.Abort()
			db.restoreDefrag(batchDefrag)
			if db.p.Faulted() != nil {
				db.notifyFaultWaiters()
			}
		} else {
			db.stats.commits.Add(1)
			db.stats.retiredUnits.Add(retired)
			db.stats.reusedUnits.Store(db.p.ReusedUnits())
			if pureDataBatch {
				db.advanceCatalog(tx, db.p.Meta().Seq)
			}
			db.p.SnapshotPublish(&db.committed)
			if tx.skipFaults > 0 {
				db.recordSkip(db.p.Meta().Seq, tx.skipped)
			}
			if db.coord != nil {
				db.coord.PublishCommit(db.p.Meta().Seq)
			}
			db.notifyWaiters()
		}
	} else {
		db.p.Abort()
	}
	if db.defrag != nil && db.defrag.completed {
		db.p.SetCircuitExclusions(nil)
		db.defrag = nil
	}
	var ckptErr error
	if ckpt {
		ckptErr = db.p.Checkpoint()
		if ckptErr == nil && db.coord != nil {
			db.coord.PublishCommit(db.p.Meta().Seq)
		} else if ckptErr != nil && db.p.Faulted() != nil {
			db.notifyFaultWaiters()
		}
	}
	tx.release()
	db.stats.applying.Store(0)
	for _, u := range batch {
		if u.checkpoint {
			u.err = ckptErr
		} else if u.err == nil && commitErr != nil {
			u.err = commitErr
		}
		u.signalDone()
	}
}
