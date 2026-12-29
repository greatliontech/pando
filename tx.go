package pando

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
	"github.com/greatliontech/pando/internal/tree"
)

const (
	txInitRestCap    = 7
	txMaxRestTrees   = 31
	txMaxFreeHandles = 64
)

type openTreeSlot struct {
	name string
	h    *Tree
}

type pendingTreeUnits struct {
	name      string
	units     *tree.UnitCounters
	created   bool // true if created via CreateTree in this tx/shard
	folded    bool // true once folded from a parallel shard gtx into leader
	surviving bool // whether name remained open at commit/fold
}

type pendingUnitsSnap struct {
	created bool
	kinds   tree.UnitKinds
}

// Tx is a database transaction — read-only inside View and Snapshot.View, or
// read-write inside Update, UpdateScoped, and Create/OpenOrCreate initializers.
//
// Tx is not safe for concurrent use. The Tx handle, every Tree and Cursor
// opened from it, and all borrowed value slices are valid only until the
// enclosing closure returns. Using a released handle panics (deterministically
// under -race).
//
// In a write transaction, if any mutating call returns a non-nil error
// mid-flight, Tx becomes abort-only (poisoned) and rolls back even if the
// closure subsequently returns nil.
type Tx struct {
	db            *DB
	r             tree.PageReader
	w             tree.PageWriter // nil in views
	regR          tree.PageReader // reader passed to lazy registry init (sh.CommittedReader() in worker shards)
	regRoot       node.UnitID     // the registry root this transaction started from
	seq           uint64          // the commit sequence it started from (catalog key)
	regReady      bool
	regState      tree.Tree
	open0Name     string
	open0         *Tree
	openRest      []openTreeSlot
	open          map[string]*Tree
	openOversized bool

	// freelists: handle, tree, and cursor objects live across pool
	// cycles so warm closures allocate nothing, whereas under -race builds
	// (freshHandles) nothing is pooled so post-closure use panics
	// deterministically.
	freeT  []*tree.Tree
	freeH  []*Tree
	freeC  []*Cursor
	freeTC []*tree.Cursor

	// poisoned makes the closure abort-only: a mutating operation failed
	// mid-flight and the batch holds half-applied state.
	poisoned error

	scoped              bool
	scopeSlice          []string
	scope               map[string]bool
	scopeMap            map[string]bool
	nameBuf             []byte
	recBuf              [tree.RegRecordSize]byte
	dropped             []string
	skipped, skipFaults int
	created             []string
	pendingUnits        []pendingTreeUnits
	snapPending         []pendingUnitsSnap
	deferRegistry       bool
	folded              []catNamedEntry
	catBatch            []catNamedEntry

	snapNames  []string
	snapRoots  []node.UnitID
	snapDirty  []bool
	snapEpochs []uint8
	snapEnts   []catEntry
	maintUnits tree.UnitCounters
}

func (tx *Tx) findPendingUnitCounter(name string, created bool) *tree.UnitCounters {
	for i := range tx.pendingUnits {
		if tx.pendingUnits[i].name == name {
			if created {
				tx.pendingUnits[i].created = true
			}
			return tx.pendingUnits[i].units
		}
	}
	return nil
}

// pendingUnitCounter allocates and stages a new per-tree counter for name once
// findPendingUnitCounter has confirmed name is not yet in tx.pendingUnits.
func (tx *Tx) pendingUnitCounter(name string, created bool) *tree.UnitCounters {
	c := new(tree.UnitCounters)
	tx.pendingUnits = append(tx.pendingUnits, pendingTreeUnits{
		name:    name,
		units:   c,
		created: created,
	})
	return c
}

func (tx *Tx) keyBytes(name string) []byte {
	tx.nameBuf = append(tx.nameBuf[:0], name...)
	return tx.nameBuf
}

func (tx *Tx) inScope(name string) bool {
	if tx.scope != nil {
		return tx.scope[name]
	}
	return slices.Contains(tx.scopeSlice, name)
}

const errReleasedTxMsg = "pando: transaction handle used after closure returned"

func (tx *Tx) writable(verb, name string) error {
	if tx != nil && tx.w != nil && !tx.scoped {
		return nil
	}
	return tx.writableSlow(verb, name)
}

func (tx *Tx) writableSlow(verb, name string) error {
	if tx == nil || tx.db == nil {
		panic(errReleasedTxMsg)
	}
	if tx.w == nil {
		return ErrReadOnly
	}
	if tx.inScope(name) {
		return nil
	}
	return fmt.Errorf("%w: %s %q", ErrOutOfScope, verb, name)
}

func (tx *Tx) reg() *tree.Tree {
	if !tx.regReady {
		w := tx.w
		if tx.deferRegistry {
			w = nil
		}
		tx.db.resetRegistry(&tx.regState, tx.regRoot, tx.regR, w)
		tx.regReady = true
	}
	if tx.deferRegistry {
		tx.regState.ClearHint()
	}
	return &tx.regState
}

func (tx *Tx) currentRegRoot() node.UnitID {
	if tx.regReady {
		return tx.regState.Root()
	}
	return tx.regRoot
}

func (tx *Tx) getOpen(name string) (*Tree, bool) {
	if tx.open0 != nil && tx.open0Name == name {
		return tx.open0, true
	}
	for i := range tx.openRest {
		if tx.openRest[i].name == name {
			return tx.openRest[i].h, true
		}
	}
	if len(tx.open) > 0 {
		h, ok := tx.open[name]
		return h, ok
	}
	return nil, false
}

func (tx *Tx) putOpen(name string, h *Tree) {
	if tx.open0 == nil {
		tx.open0Name, tx.open0 = name, h
		return
	}
	if len(tx.openRest) < txMaxRestTrees {
		if cap(tx.openRest) == 0 {
			tx.openRest = make([]openTreeSlot, 0, txInitRestCap)
		}
		tx.openRest = append(tx.openRest, openTreeSlot{name: name, h: h})
		return
	}
	if tx.open == nil {
		tx.open = map[string]*Tree{}
	}
	tx.open[name] = h
	if len(tx.open) > txMaxFreeHandles {
		tx.openOversized = true
	}
}

func (tx *Tx) reset(db *DB, r tree.PageReader, w tree.PageWriter, regRoot node.UnitID, seq uint64) {
	tx.resetWith(db, r, w, r, regRoot, seq, false)
}

func (tx *Tx) resetWith(db *DB, r tree.PageReader, w tree.PageWriter, regR tree.PageReader, regRoot node.UnitID, seq uint64, deferRegistry bool) {
	tx.db, tx.r, tx.w, tx.regR, tx.regRoot, tx.seq = db, r, w, regR, regRoot, seq
	tx.regReady = false
	tx.poisoned = nil
	tx.clearScope()
	clear(tx.dropped)
	tx.dropped = tx.dropped[:0]
	clear(tx.created)
	tx.created = tx.created[:0]
	clear(tx.pendingUnits)
	tx.pendingUnits = tx.pendingUnits[:0]
	tx.snapPending = tx.snapPending[:0]
	clear(tx.folded)
	tx.folded = tx.folded[:0]
	clear(tx.catBatch)
	tx.catBatch = tx.catBatch[:0]
	tx.skipped, tx.skipFaults = 0, 0
	tx.deferRegistry = deferRegistry
	if tx.open == nil {
		tx.openOversized = false
	}
}

func (tx *Tx) clearScope() {
	tx.scoped = false
	tx.scope = nil
	tx.scopeSlice = nil
}

func (tx *Tx) setScope(names []string) {
	tx.scoped = true
	if len(names) <= 8 {
		tx.scope = nil
		tx.scopeSlice = names
		return
	}
	tx.scopeSlice = nil
	if tx.scopeMap == nil {
		tx.scopeMap = make(map[string]bool, len(names))
	} else {
		clear(tx.scopeMap)
	}
	for _, n := range names {
		tx.scopeMap[n] = true
	}
	tx.scope = tx.scopeMap
}

func (db *DB) acquireGroupTx(sh *pager.Shard, regRoot node.UnitID, seq uint64) *Tx {
	var tx *Tx
	if !freshHandles && len(db.groupTxs) > 0 {
		last := len(db.groupTxs) - 1
		tx = db.groupTxs[last]
		db.groupTxs[last] = nil
		db.groupTxs = db.groupTxs[:last]
	} else {
		tx = &Tx{}
	}
	tx.resetWith(db, sh, sh, sh.CommittedReader(), regRoot, seq, true)
	return tx
}

func (db *DB) releaseGroupTx(tx *Tx) {
	tx.release()
	if !freshHandles && len(db.groupTxs) < 64 {
		db.groupTxs = append(db.groupTxs, tx)
	}
}

func (tx *Tx) release() {
	tx.db, tx.r, tx.w, tx.regR = nil, nil, nil, nil
	tx.clearScope()
	tx.poisoned = nil
	if len(tx.dropped) > 0 {
		clear(tx.dropped)
		tx.dropped = tx.dropped[:0]
	}
	if len(tx.created) > 0 {
		clear(tx.created)
		tx.created = tx.created[:0]
	}
	if cap(tx.pendingUnits) > txMaxFreeHandles {
		tx.pendingUnits = nil
	} else if len(tx.pendingUnits) > 0 {
		clear(tx.pendingUnits)
		tx.pendingUnits = tx.pendingUnits[:0]
	}
	if cap(tx.snapPending) > txMaxFreeHandles {
		tx.snapPending = nil
	} else {
		tx.snapPending = tx.snapPending[:0]
	}
	if len(tx.folded) > 0 {
		clear(tx.folded)
		tx.folded = tx.folded[:0]
	}
	if len(tx.catBatch) > 0 {
		clear(tx.catBatch)
		tx.catBatch = tx.catBatch[:0]
	}
	if len(tx.snapNames) > 0 {
		clear(tx.snapNames)
		tx.snapNames = tx.snapNames[:0]
		tx.snapRoots = tx.snapRoots[:0]
		tx.snapDirty = tx.snapDirty[:0]
		tx.snapEpochs = tx.snapEpochs[:0]
		clear(tx.snapEnts)
		tx.snapEnts = tx.snapEnts[:0]
	}
	if tx.regReady {
		tx.regState.ReleasePages()
		tx.regReady = false
	}
	if tx.open0 != nil {
		tx.discardHandle(tx.open0)
		tx.open0Name, tx.open0 = "", nil
	}
	for i := range tx.openRest {
		tx.discardHandle(tx.openRest[i].h)
		tx.openRest[i] = openTreeSlot{}
	}
	tx.openRest = tx.openRest[:0]
	dropOpenMap := tx.openOversized || len(tx.open) > txMaxFreeHandles
	for name, h := range tx.open {
		tx.discardHandle(h)
		if !dropOpenMap {
			delete(tx.open, name)
		}
	}
	if dropOpenMap {
		tx.open = nil
		tx.openOversized = false
	}
}

// discard poisons an open tree handle and every cursor opened from it
// so retained references panic on post-closure or post-drop use, and
// pools scrubbed instances when !freshHandles (REQ-batch-handle-lifetime).
func (tx *Tx) discard(name string) {
	var h *Tree
	if tx.open0 != nil && tx.open0Name == name {
		h = tx.open0
		tx.open0Name, tx.open0 = "", nil
	} else {
		foundRest := false
		for i := range tx.openRest {
			if tx.openRest[i].name == name {
				h = tx.openRest[i].h
				last := len(tx.openRest) - 1
				tx.openRest[i] = tx.openRest[last]
				tx.openRest[last] = openTreeSlot{}
				tx.openRest = tx.openRest[:last]
				foundRest = true
				break
			}
		}
		if !foundRest {
			h = tx.open[name]
			delete(tx.open, name)
		}
	}
	if h != nil {
		tx.discardHandle(h)
	}
}

func (tx *Tx) discardHandle(h *Tree) {
	for i, cur := range h.cursors {
		tc := cur.c
		cur.c = nil
		h.cursors[i] = nil
		if !freshHandles && tc != nil {
			tc.ReleasePages()
			if len(tx.freeTC) < txMaxFreeHandles {
				tx.freeTC = append(tx.freeTC, tc)
			}
			if len(tx.freeC) < txMaxFreeHandles {
				tx.freeC = append(tx.freeC, cur)
			}
		}
	}
	if cap(h.cursors) > txMaxFreeHandles {
		h.cursors = nil
	} else {
		h.cursors = h.cursors[:0]
	}
	if !freshHandles {
		h.t.ReleasePages()
		if len(tx.freeT) < txMaxFreeHandles {
			tx.freeT = append(tx.freeT, h.t)
		}
		if len(tx.freeH) < txMaxFreeHandles {
			tx.freeH = append(tx.freeH, h)
		}
	}
	h.name = ""
	h.ent = catEntry{}
	h.t, h.tx = nil, nil
}

func (tx *Tx) allocTree() *tree.Tree {
	if n := len(tx.freeT); n > 0 {
		t := tx.freeT[n-1]
		tx.freeT = tx.freeT[:n-1]
		return t
	}
	return &tree.Tree{}
}

func (tx *Tx) allocHandle() *Tree {
	if n := len(tx.freeH); n > 0 {
		h := tx.freeH[n-1]
		tx.freeH = tx.freeH[:n-1]
		return h
	}
	return &Tree{}
}

func (tx *Tx) allocCursor() *Cursor {
	if n := len(tx.freeC); n > 0 {
		c := tx.freeC[n-1]
		tx.freeC = tx.freeC[:n-1]
		return c
	}
	return &Cursor{}
}

func (tx *Tx) allocTreeCursor() *tree.Cursor {
	if n := len(tx.freeTC); n > 0 {
		c := tx.freeTC[n-1]
		tx.freeTC = tx.freeTC[:n-1]
		return c
	}
	return &tree.Cursor{}
}

func (tx *Tx) poison(err error) error {
	if err != nil && tx.poisoned == nil {
		tx.poisoned = err
	}
	return err
}

// Seq returns the transaction's commit sequence number: the pinned committed
// sequence (>= 1, matching Snapshot.Seq) in read views, or the batch's
// candidate commit sequence (baseSeq + 1, which is 1 inside Create's
// initializer and is published if and only if the batch commits) in write
// transactions.
func (tx *Tx) Seq() uint64 {
	if tx == nil || tx.db == nil {
		panic(errReleasedTxMsg)
	}
	if tx.w != nil {
		return tx.seq + 1
	}
	return tx.seq
}

// Tree opens an existing named tree within tx, returning ErrTreeNotFound if
// name does not exist.
func (tx *Tx) Tree(name string) (*Tree, error) {
	h, _, err := tx.openExistingTree(name, false)
	return h, err
}

func (tx *Tx) openExistingTree(name string, lazyUnits bool) (*Tree, bool, error) {
	if tx == nil || tx.db == nil {
		panic(errReleasedTxMsg)
	}
	if h, ok := tx.getOpen(name); ok {
		return h, false, nil
	}
	if len(tx.dropped) > 0 && tx.wasDropped(name) {
		return nil, false, fmt.Errorf("%w: %q", ErrTreeNotFound, name)
	}
	if cat := tx.db.cat.Load(); cat != nil && cat.seq == tx.seq {
		if ent := cat.lookup(name); ent != nil {
			h, scratch := tx.openHandleMode(name, ent, ent.rec.Root, lazyUnits, false)
			return h, scratch, nil
		}
	}
	ent, err := tx.resolve(name)
	if err != nil {
		return nil, false, translateErr(err)
	}
	h, scratch := tx.openHandleMode(name, &ent, ent.rec.Root, lazyUnits, false)
	return h, scratch, nil
}

// CreateTree creates a new named tree with cfg and returns its handle. Returns
// ErrReadOnly in a read view, ErrOutOfScope if name is outside an UpdateScoped
// write scope, ErrTreeExists if name already exists, or an error if cfg is
// invalid.
func (tx *Tx) CreateTree(name string, cfg TreeConfig) (*Tree, error) {
	if err := tx.writable("create", name); err != nil {
		return nil, err
	}
	if _, open := tx.getOpen(name); open {
		return nil, fmt.Errorf("%w: %q", ErrTreeExists, name)
	}
	if _, ok, err := tx.reg().Get(tx.keyBytes(name)); err != nil {
		err = translateErr(err)
		if errors.Is(err, ErrCorrupt) {
			tx.poison(err)
		}
		return nil, err
	} else if ok && !tx.wasDropped(name) {
		return nil, fmt.Errorf("%w: %q", ErrTreeExists, name)
	}
	if cfg.GroupTarget == 0 {
		cfg.GroupTarget = 16
	}
	lrow, brow, err := rowsFor(cfg)
	if err != nil {
		return nil, err
	}
	if cfg.SuffixWidth < 0 || cfg.SuffixWidth > 0xffff {
		return nil, fmt.Errorf("pando: suffix width %d outside [0, 65535]", cfg.SuffixWidth)
	}
	if cfg.GroupTarget < 1 || cfg.GroupTarget > 255 {
		return nil, fmt.Errorf("pando: group target %d outside [1, 255]", cfg.GroupTarget)
	}
	pol, err := policyByte(cfg)
	if err != nil {
		return nil, err
	}
	if err := geometryDomainCheck(uint8(cfg.NodeSize)); err != nil {
		return nil, fmt.Errorf("pando: %v", err)
	}
	rec := tree.RegRecord{
		SuffixWidth: uint16(cfg.SuffixWidth),
		GroupTarget: uint8(cfg.GroupTarget),
		LeafType:    lrow.impl.Type(),
		BranchType:  brow.impl.Type(),
		Policy:      pol,
		SpillDepth:  cfg.SidecarDepth,
		NodeSizeExp: uint8(cfg.NodeSize),
	}
	nc, err := tx.db.geometryConfig(rec)
	if err != nil {
		return nil, translateErr(err)
	}
	if err := nc.Validate(); err != nil {
		return nil, fmt.Errorf("pando: %s", strings.TrimPrefix(err.Error(), "node: "))
	}
	if !tx.deferRegistry {
		if err := tx.reg().Put(tx.keyBytes(name), tree.EncodeRegRecordInto(&tx.recBuf, rec)); err != nil {
			return nil, translateErr(tx.poison(err))
		}
	} else {
		tx.created = append(tx.created, name)
	}
	bb, _ := brow.impl.(tree.BufferedBranch)
	ent := catEntry{rec: rec, cfg: nc, leaf: lrow, branch: brow, bb: bb}
	return tx.openHandle(name, &ent, 0, true), nil
}

func (tx *Tx) finishDropTree(name string) error {
	if !tx.deferRegistry {
		if _, err := tx.reg().Delete(tx.keyBytes(name)); err != nil {
			return translateErr(tx.poison(err))
		}
	} else if !slices.Contains(tx.created, name) {
		if _, _, err := tx.reg().Get(tx.keyBytes(name)); err != nil {
			return translateErr(tx.poison(err))
		}
	}
	tx.dropped = append(tx.dropped, name)
	tx.discard(name)
	return nil
}

// DropTree deletes the named tree, invalidates any existing Tree and Cursor
// handles for it in tx, and retires all of its pages for reclamation. Re-verifies
// every page pointer during the drop and aborts with ErrCorrupt (poisoning tx)
// if any page fails verification — use DropTreeLenient to drop a damaged tree.
func (tx *Tx) DropTree(name string) error {
	if err := tx.writable("drop", name); err != nil {
		return err
	}
	h, err := tx.Tree(name)
	if err != nil {
		if errors.Is(err, ErrCorrupt) {
			tx.poison(err)
		}
		return err
	}
	if err := h.t.Drop(); err != nil {
		return translateErr(tx.poison(err))
	}
	return tx.finishDropTree(name)
}

// DropFault describes one corrupt or unreadable page or extent run skipped by
// Tx.DropTreeLenient.
type DropFault struct {
	Page  uint64 // starting 4 KiB unit ID of the skipped page or extent run
	Units int    // number of 4 KiB units skipped
	Err   error  // verification or structural error encountered
}

// DropReport summarizes the damaged pages skipped by Tx.DropTreeLenient and
// left for DB.SweepLeaked to reclaim.
type DropReport struct {
	Faults       []DropFault
	SkippedUnits int
}

// DropTreeLenient deletes a tree that DropTree refuses due to corruption,
// retiring every verified page and skipping damaged subtrees. Skipped units
// are reported in DropReport and reclaimed by a subsequent DB.SweepLeaked
// (or automatically when Options.Maintenance is enabled).
func (tx *Tx) DropTreeLenient(name string) (DropReport, error) {
	var rep DropReport
	if err := tx.writable("drop", name); err != nil {
		return rep, err
	}
	h, err := tx.Tree(name)
	if err != nil {
		if errors.Is(err, ErrCorrupt) {
			tx.poison(err)
		}
		return rep, err
	}
	err = h.t.DropLenient(func(id node.UnitID, units int, err error) {
		rep.Faults = append(rep.Faults, DropFault{Page: uint64(id), Units: units, Err: translateErr(err)})
		rep.SkippedUnits += units
	})
	if err != nil {
		return DropReport{}, translateErr(tx.poison(err))
	}
	if err := tx.finishDropTree(name); err != nil {
		return DropReport{}, err
	}
	tx.skipped += rep.SkippedUnits
	tx.skipFaults += len(rep.Faults)
	return rep, nil
}

type txSnap struct {
	regRoot             node.UnitID
	regDirty            bool
	regEpoch            uint8
	names               []string
	roots               []node.UnitID
	dirty               []bool
	epochs              []uint8
	ents                []catEntry
	pending             []pendingUnitsSnap
	droppedLen          int
	createdLen          int
	skipped, skipFaults int
}

func (tx *Tx) snap() txSnap {
	clear(tx.snapNames)
	clear(tx.snapEnts)
	names := tx.snapNames[:0]
	roots := tx.snapRoots[:0]
	dirty := tx.snapDirty[:0]
	epochs := tx.snapEpochs[:0]
	ents := tx.snapEnts[:0]
	appendHandle := func(name string, h *Tree) {
		names = append(names, name)
		roots = append(roots, h.t.Root())
		dirty = append(dirty, h.t.Dirty())
		epochs = append(epochs, h.t.RootMaxEpoch())
		ent := h.ent
		ent.units = nil
		ents = append(ents, ent)
	}
	if tx.open0 != nil {
		appendHandle(tx.open0Name, tx.open0)
	}
	for _, sl := range tx.openRest {
		appendHandle(sl.name, sl.h)
	}
	for name, h := range tx.open {
		appendHandle(name, h)
	}
	tx.snapNames = names
	tx.snapRoots = roots
	tx.snapDirty = dirty
	tx.snapEpochs = epochs
	tx.snapEnts = ents
	pending := tx.snapPending[:0]
	for i := range tx.pendingUnits {
		pending = append(pending, pendingUnitsSnap{
			created: tx.pendingUnits[i].created,
			kinds:   tx.pendingUnits[i].units.Snapshot(),
		})
	}
	tx.snapPending = pending
	regRoot := tx.regRoot
	regDirty := false
	regEpoch := uint8(0)
	if tx.regReady {
		regRoot = tx.regState.Root()
		regDirty = tx.regState.Dirty()
		regEpoch = tx.regState.RootMaxEpoch()
	}
	return txSnap{
		regRoot:    regRoot,
		regDirty:   regDirty,
		regEpoch:   regEpoch,
		names:      names,
		roots:      roots,
		dirty:      dirty,
		epochs:     epochs,
		ents:       ents,
		pending:    pending,
		droppedLen: len(tx.dropped),
		createdLen: len(tx.created),
		skipped:    tx.skipped,
		skipFaults: tx.skipFaults,
	}
}

func (tx *Tx) restore(s txSnap) {
	tx.poisoned = nil
	if tx.regReady {
		tx.regState.SetRoot(s.regRoot, s.regDirty, s.regEpoch)
	} else {
		tx.regRoot = s.regRoot
	}
	clear(tx.created[s.createdLen:])
	tx.created = tx.created[:s.createdLen]
	for i, ps := range s.pending {
		tx.pendingUnits[i].created = ps.created
		tx.pendingUnits[i].units.Reset()
		tx.pendingUnits[i].units.AddKinds(ps.kinds)
	}
	clear(tx.pendingUnits[len(s.pending):])
	tx.pendingUnits = tx.pendingUnits[:len(s.pending)]
	tx.skipped, tx.skipFaults = s.skipped, s.skipFaults
	var reDropped map[string]struct{}
	if len(tx.dropped) > s.droppedLen {
		reDropped = map[string]struct{}{}
		for _, name := range tx.dropped[s.droppedLen:] {
			reDropped[name] = struct{}{}
		}
		clear(tx.dropped[s.droppedLen:])
	}
	tx.dropped = tx.dropped[:s.droppedLen]
	kept := map[string]struct{}{}
	for i, name := range s.names {
		kept[name] = struct{}{}
		_, rd := reDropped[name]
		if h, ok := tx.getOpen(name); ok {
			if !rd {
				h.t.SetRoot(s.roots[i], s.dirty[i], s.epochs[i])
				h.ent.rec.Root = s.roots[i]
				continue
			}
			tx.discard(name)
		}
		ent := s.ents[i]
		tx.openHandle(name, &ent, s.roots[i], false).t.SetRoot(s.roots[i], s.dirty[i], s.epochs[i])
	}
	if tx.open0 != nil {
		if _, ok := kept[tx.open0Name]; !ok {
			tx.discard(tx.open0Name)
		}
	}
	for i := len(tx.openRest) - 1; i >= 0; i-- {
		if _, ok := kept[tx.openRest[i].name]; !ok {
			tx.discard(tx.openRest[i].name)
		}
	}
	for name := range tx.open {
		if _, ok := kept[name]; !ok {
			tx.discard(name)
		}
	}
}

func (tx *Tx) anyDirty() bool {
	if tx.regReady && tx.regState.Dirty() {
		return true
	}
	if tx.open0 != nil && tx.open0.t.Dirty() {
		return true
	}
	for i := range tx.openRest {
		if tx.openRest[i].h.t.Dirty() {
			return true
		}
	}
	for _, h := range tx.open {
		if h.t.Dirty() {
			return true
		}
	}
	return false
}

func (tx *Tx) wasDropped(name string) bool {
	for _, d := range tx.dropped {
		if d == name {
			return true
		}
	}
	return false
}

func (tx *Tx) foldInto(leader *Tx) error {
	leader.skipped += tx.skipped
	leader.skipFaults += tx.skipFaults
	for _, pu := range tx.pendingUnits {
		h, open := tx.getOpen(pu.name)
		k := pu.units.Snapshot()
		if k == (tree.UnitKinds{}) && (!open || (!pu.created && !h.t.Dirty())) {
			continue
		}
		leader.pendingUnits = append(leader.pendingUnits, pendingTreeUnits{
			name:      pu.name,
			units:     pu.units,
			created:   pu.created,
			folded:    true,
			surviving: open,
		})
	}
	var leaderReg *tree.Tree
	if len(tx.dropped) > 0 || len(tx.created) > 0 {
		leaderReg = leader.reg()
	}
	for i, name := range tx.dropped {
		if _, err := leaderReg.Delete(tx.keyBytes(name)); err != nil {
			return fmt.Errorf("pando: registry fold: %w", err)
		}
		if slices.Contains(tx.dropped[:i], name) {
			continue
		}
		if _, ok := tx.getOpen(name); !ok {
			leader.dropped = append(leader.dropped, name)
		}
	}
	for i, name := range tx.created {
		if slices.Contains(tx.created[:i], name) {
			continue
		}
		if h, ok := tx.getOpen(name); ok && !h.t.Dirty() {
			ent := h.ent
			ent.rec.Root = h.t.Root()
			if err := leaderReg.Put(tx.keyBytes(name), tree.EncodeRegRecordInto(&tx.recBuf, ent.rec)); err != nil {
				return fmt.Errorf("pando: registry fold: %w", err)
			}
			leader.folded = append(leader.folded, catNamedEntry{name: name, ent: ent})
		}
	}
	return tx.writeRoots(leader, "fold")
}

func (tx *Tx) freezeOpenEpochs() {
	if tx.regReady {
		tx.regState.FreezeRootEpoch()
	}
	if tx.open0 != nil {
		tx.open0.t.FreezeRootEpoch()
	}
	for _, sl := range tx.openRest {
		sl.h.t.FreezeRootEpoch()
	}
	for _, h := range tx.open {
		h.t.FreezeRootEpoch()
	}
}

func (tx *Tx) flushRegistry() error {
	return tx.writeRoots(tx, "flush")
}

func (tx *Tx) writeRoots(dst *Tx, what string) error {
	if tx.open0 != nil && tx.open0.t.Dirty() {
		ent := tx.open0.ent
		ent.rec.Root = tx.open0.t.Root()
		if err := dst.reg().Put(tx.keyBytes(tx.open0Name), tree.EncodeRegRecordInto(&tx.recBuf, ent.rec)); err != nil {
			return fmt.Errorf("pando: registry %s: %w", what, err)
		}
		if dst != tx {
			dst.folded = append(dst.folded, catNamedEntry{name: tx.open0Name, ent: ent})
		}
	}
	for _, sl := range tx.openRest {
		if !sl.h.t.Dirty() {
			continue
		}
		ent := sl.h.ent
		ent.rec.Root = sl.h.t.Root()
		if err := dst.reg().Put(tx.keyBytes(sl.name), tree.EncodeRegRecordInto(&tx.recBuf, ent.rec)); err != nil {
			return fmt.Errorf("pando: registry %s: %w", what, err)
		}
		if dst != tx {
			dst.folded = append(dst.folded, catNamedEntry{name: sl.name, ent: ent})
		}
	}
	for name, h := range tx.open {
		if !h.t.Dirty() {
			continue
		}
		ent := h.ent
		ent.rec.Root = h.t.Root()
		if err := dst.reg().Put(tx.keyBytes(name), tree.EncodeRegRecordInto(&tx.recBuf, ent.rec)); err != nil {
			return fmt.Errorf("pando: registry %s: %w", what, err)
		}
		if dst != tx {
			dst.folded = append(dst.folded, catNamedEntry{name: name, ent: ent})
		}
	}
	return nil
}
