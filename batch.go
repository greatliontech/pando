package pando

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/greatliontech/pando/internal/pager"
)

const (
	updateQueued   uint32 = 0
	updateRunning  uint32 = 1
	updateCanceled uint32 = 2
)

// update is one queued Update closure and its reply channel; a
// checkpoint request rides the same queue with a nil fn.
type update struct {
	fn         func(*Tx) error
	ctx        context.Context
	scope      []string // declared write scope; nil = whole database
	scopeBuf   []string
	state      atomic.Uint32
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
		return translateErr(err)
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
	u.ctx = nil
	u.state.Store(updateQueued)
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

// UpdateContext is Update honoring ctx prior to closure execution: if ctx
// is already done on entry, cancels while waiting for a saturated write
// queue, or cancels while queued before fn begins (including while waiting
// for <path>.lock's cross-process writer grant), fn is never called and
// ctx.Err() is returned (with ErrClosed, ErrFaulted, and ErrReadOnly taking
// precedence on closed, faulted, or read-only handles). Once fn begins
// executing, UpdateContext waits for the batch outcome so a committed
// transaction is never reported as canceled.
func (db *DB) UpdateContext(ctx context.Context, fn func(*Tx) error) error {
	if ctx == nil || ctx.Done() == nil {
		return db.Update(fn)
	}
	if db.p.ReadOnly() {
		return db.checkWritable()
	}
	u := db.acquireUpdate()
	u.fn = fn
	u.ctx = ctx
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
		return translateErr(err)
	}
	if db.p.ReadOnly() {
		db.gate.exit(mu)
		db.releaseUpdate(u)
		return ErrReadOnly
	}
	ctx := u.ctx
	var ctxDone <-chan struct{}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			db.gate.exit(mu)
			db.releaseUpdate(u)
			return err
		}
		ctxDone = ctx.Done()
		u.state.Store(updateQueued)
	}
	select {
	case db.writeq <- u:
	default:
		db.stats.waiters.Add(1)
		select {
		case db.writeq <- u:
			db.stats.waiters.Add(^uint64(0))
		case <-db.waitClose:
			db.stats.waiters.Add(^uint64(0))
			db.gate.exit(mu)
			db.releaseUpdate(u)
			return ErrClosed
		case <-ctxDone:
			db.stats.waiters.Add(^uint64(0))
			db.gate.exit(mu)
			ctxErr := ctx.Err()
			db.releaseUpdate(u)
			if db.gate.closing.Load() {
				return ErrClosed
			}
			if err := db.p.Faulted(); err != nil {
				return translateErr(err)
			}
			return ctxErr
		}
	}
	db.gate.exit(mu)
	if ctxDone != nil {
		select {
		case <-u.done:
		case <-ctxDone:
			if u.state.CompareAndSwap(updateQueued, updateCanceled) {
				if db.gate.closing.Load() {
					return ErrClosed
				}
				if err := db.p.Faulted(); err != nil {
					return translateErr(err)
				}
				return ctx.Err()
			}
			<-u.done
		}
	} else {
		<-u.done
	}
	panicVal := u.panicVal
	err := translateErr(u.err)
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

// UpdateScopedContext is UpdateScoped honoring ctx prior to closure
// execution with the same cancellation guarantees as UpdateContext.
func (db *DB) UpdateScopedContext(ctx context.Context, scope []string, fn func(*Tx) error) error {
	if ctx == nil || ctx.Done() == nil {
		return db.UpdateScoped(scope, fn)
	}
	if db.p.ReadOnly() {
		return db.checkWritable()
	}
	u := db.acquireUpdate()
	u.fn = fn
	u.ctx = ctx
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

// CheckpointContext is Checkpoint honoring ctx prior to checkpoint execution:
// if ctx is already done on entry, cancels while waiting for a saturated write
// queue, or cancels before the checkpoint begins (including while waiting for
// <path>.lock's cross-process writer grant), ctx.Err() is returned (with
// ErrClosed, ErrFaulted, and ErrReadOnly taking precedence). Once the
// checkpoint begins executing, CheckpointContext waits for its outcome.
func (db *DB) CheckpointContext(ctx context.Context) error {
	if ctx == nil || ctx.Done() == nil {
		return db.Checkpoint()
	}
	if db.p.ReadOnly() {
		return db.checkWritable()
	}
	u := db.acquireUpdate()
	u.checkpoint = true
	u.ctx = ctx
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
			if u.ctx != nil && !u.state.CompareAndSwap(updateQueued, updateRunning) {
				db.releaseUpdate(u)
				continue
			}
			u.err = ErrClosed
			u.signalDone()
		default:
			return
		}
	}
}

func claimUpdate(u *update) bool {
	if u.ctx == nil {
		return true
	}
	if !u.state.CompareAndSwap(updateQueued, updateRunning) {
		return false
	}
	if err := u.ctx.Err(); err != nil {
		u.err = err
		return false
	}
	return true
}

func allBatchDone(batch []*update) bool {
	for _, u := range batch {
		if u.ctx == nil {
			return false
		}
		if u.state.Load() != updateCanceled && u.ctx.Err() == nil {
			return false
		}
	}
	return len(batch) > 0
}

func batchAcquireCtx(batch []*update) (context.Context, func()) {
	if len(batch) == 0 {
		return context.Background(), nil
	}
	firstCtx := batch[0].ctx
	if firstCtx == nil {
		return context.Background(), nil
	}
	sameCtx := true
	for i := 1; i < len(batch); i++ {
		if batch[i].ctx == nil {
			return context.Background(), nil
		}
		if batch[i].ctx != firstCtx {
			sameCtx = false
		}
	}
	if sameCtx {
		return firstCtx, nil
	}
	ctxs := make([]context.Context, len(batch))
	for i, u := range batch {
		ctxs[i] = u.ctx
	}
	bctx, cancel := context.WithCancel(context.Background())
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for _, c := range ctxs {
			select {
			case <-c.Done():
			case <-stop:
				return
			}
		}
		cancel()
	}()
	return bctx, func() {
		close(stop)
		<-done
		cancel()
	}
}

// applyOne runs one closure under an already-captured savepoint (shardSP when
// sh != nil, or db.saveSP + db.updateDefragSP on the serial path), converting
// a panic into a rollback plus re-panic at the caller without escaping a
// rollback closure onto the heap.
func (db *DB) applyOne(tx *Tx, u *update, sh *pager.Shard, shardSP pager.ShardSavepoint) {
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
			if sh != nil {
				sh.RollbackTo(shardSP)
			} else {
				db.p.RollbackTo(db.saveSP)
				db.restoreDefrag(&db.updateDefragSP)
			}
			tx.restore(ts)
			db.stats.updateErrors.Add(1)
		}
	}()
	u.err = u.fn(tx)
}

func ufRoot(parent []int, x int) int {
	for parent[x] != x {
		parent[x] = parent[parent[x]]
		x = parent[x]
	}
	return x
}

// partitionScoped groups a batch's scoped updates by scope
// intersection (union-find over tree names) using committer-confined
// scratch buffers on db: closures naming a common tree share a group
// and keep arrival order; disjoint groups commute. Returns nil when
// the batch must run serially — any unscoped update, any checkpoint-only
// batch, or fewer than two groups.
func (db *DB) partitionScoped(batch []*update) [][]*update {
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
	if db.partFind == nil {
		db.partFind = make(map[string]int, 16)
	} else {
		clear(db.partFind)
	}
	find := db.partFind
	parent := db.partParent[:0]
	if cap(db.partGroupOf) < len(batch) {
		db.partGroupOf = make([]int, len(batch))
	}
	groupOf := db.partGroupOf[:len(batch)]
	for i, u := range batch {
		if u.checkpoint {
			groupOf[i] = -1
			continue
		}
		if u.scope == nil {
			clear(find)
			return nil
		}
		g := -1
		for _, name := range u.scope {
			if prev, ok := find[name]; ok {
				pr := ufRoot(parent, prev)
				if g == -1 {
					g = pr
				} else if gr := ufRoot(parent, g); pr != gr {
					parent[pr] = gr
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
	clear(find)
	db.partParent = parent[:0]

	if cap(db.partSlot) < len(parent) {
		db.partSlot = make([]int, len(parent))
	}
	slot := db.partSlot[:len(parent)]
	for i := range slot {
		slot[i] = -1
	}
	nGroups := 0
	for i, u := range batch {
		if groupOf[i] < 0 {
			continue
		}
		r := ufRoot(parent, groupOf[i])
		idx := slot[r]
		if idx < 0 {
			idx = nGroups
			slot[r] = idx
			nGroups++
			if idx < cap(db.partGroups) {
				db.partGroups = db.partGroups[:nGroups]
				db.partGroups[idx] = db.partGroups[idx][:0]
			} else {
				db.partGroups = append(db.partGroups, nil)
			}
		}
		db.partGroups[idx] = append(db.partGroups[idx], u)
	}
	if nGroups < 2 {
		for i := 0; i < nGroups; i++ {
			clear(db.partGroups[i])
			db.partGroups[i] = db.partGroups[i][:0]
		}
		return nil
	}
	return db.partGroups[:nGroups]
}

func (db *DB) runShardGroup(g []*update, sh *pager.Shard, gtx *Tx) {
	var sp pager.ShardSavepoint
	for _, u := range g {
		if !claimUpdate(u) {
			continue
		}
		db.stats.updates.Add(1)
		gtx.setScope(u.scope)
		sh.SaveInto(&sp)
		db.applyOne(gtx, u, sh, sp)
		gtx.clearScope()
	}
}

// applyParallel fans a partitioned batch's groups across n-1 worker
// goroutines while executing groups[0] inline on the committer
// goroutine: each group applies its closures serially against its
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
	for i := 0; i < n; i++ {
		sh := db.p.NewShard()
		shards[i] = sh
		txs[i] = db.acquireGroupTx(sh, regRoot, seq)
	}
	var wg sync.WaitGroup
	wg.Add(n - 1)
	for i := 1; i < n; i++ {
		go func(g []*update, sh *pager.Shard, gtx *Tx) {
			defer wg.Done()
			db.runShardGroup(g, sh, gtx)
		}(groups[i], shards[i], txs[i])
	}
	db.runShardGroup(groups[0], shards[0], txs[0])
	wg.Wait()
	var foldErr error
	for i := range groups {
		db.p.Fold(shards[i])
		if foldErr == nil {
			foldErr = txs[i].foldInto(leader)
		}
		db.releaseGroupTx(txs[i])
		shards[i], txs[i] = nil, nil
		clear(groups[i])
		groups[i] = groups[i][:0]
	}
	return foldErr
}

func (db *DB) failBatch(batch []*update, err error) {
	err = translateErr(err)
	db.stats.applying.Store(0)
	for _, u := range batch {
		if u.ctx != nil {
			if !u.state.CompareAndSwap(updateQueued, updateRunning) {
				if u.state.Load() == updateCanceled {
					db.releaseUpdate(u)
					continue
				}
			} else if cerr := u.ctx.Err(); cerr != nil && !errors.Is(err, ErrClosed) && !errors.Is(err, ErrFaulted) {
				u.err = cerr
				u.signalDone()
				continue
			}
		}
		u.err = err
		u.signalDone()
	}
}

// runBatch applies a batch and publishes it.
func (db *DB) runBatch(batch []*update) {
	if err := db.p.Faulted(); err != nil {
		db.failBatch(batch, err)
		return
	}
	if batch[0].ctx != nil && allBatchDone(batch) {
		db.failBatch(batch, context.Canceled)
		return
	}
	db.stats.batches.Add(1)
	t0 := time.Now()
	tx := db.writeTx
	if freshHandles {
		tx = &Tx{}
	}
	if db.coord != nil {
		bctx, stopBatchCtx := batchAcquireCtx(batch)
		werr := db.coord.AcquireWriterDirect(bctx, db.waitClose)
		if stopBatchCtx != nil {
			stopBatchCtx()
		}
		if werr != nil {
			if errors.Is(werr, pager.ErrCoordinatorClosed) {
				werr = ErrClosed
			}
			db.failBatch(batch, werr)
			return
		}
		defer db.coord.ReleaseWriter()

		if batch[0].ctx != nil && allBatchDone(batch) {
			db.failBatch(batch, context.Canceled)
			return
		}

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
	db.saveDefragInto(&db.batchDefragSP)
	var commitErr error
	if groups := db.partitionScoped(batch); groups != nil {
		db.stats.parallelBatches.Add(1)
		commitErr = db.applyParallel(tx, groups)
	} else {
		for _, u := range batch {
			if u.checkpoint || !claimUpdate(u) {
				continue
			}
			db.stats.updates.Add(1)
			if u.scope != nil {
				tx.setScope(u.scope)
			}
			db.p.SaveInto(&db.saveSP)
			db.saveDefragInto(&db.updateDefragSP)
			db.applyOne(tx, u, nil, pager.ShardSavepoint{})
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
			db.restoreDefrag(&db.batchDefragSP)
			if db.p.Faulted() != nil {
				db.notifyFaultWaiters()
			}
		} else {
			db.stats.commits.Add(1)
			db.stats.retiredUnits.Add(retired)
			db.stats.reusedUnits.Store(db.p.ReusedUnits())
			db.advanceCatalog(tx, db.p.Meta().Seq)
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
	ckpt := false
	for _, u := range batch {
		if !u.checkpoint {
			continue
		}
		if claimUpdate(u) {
			ckpt = true
		} else if u.err != nil {
			if ferr := db.p.Faulted(); ferr != nil {
				u.err = ferr
			}
		}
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
		if u.ctx != nil && u.state.Load() == updateCanceled {
			db.releaseUpdate(u)
			continue
		}
		if u.checkpoint {
			if u.err == nil {
				u.err = ckptErr
			}
		} else if u.err == nil && commitErr != nil {
			u.err = commitErr
		}
		u.signalDone()
	}
}
