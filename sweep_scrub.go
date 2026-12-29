package pando

import (
	"context"
	"errors"
	"fmt"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
	"github.com/greatliontech/pando/internal/tree"
)

// SweepLeaked scans all acquirable states (current, durable anchor, and live
// snapshots) and returns any orphaned 4 KiB units — such as space left behind
// by Tx.DropTreeLenient, Snapshot.CloneTo sparse holes, or quarantined
// retired-page-log recovery — back to the free pool. Returns the number of
// reclaimed units, or ErrCorrupt if any reachable page fails verification.
//
// ctx is honored before execution begins (with ErrClosed, ErrFaulted, and
// ErrReadOnly taking precedence) and during the read-only reachability mark
// phase (rolling back with zero side effects on cancellation). Once retirement
// mutations begin, SweepLeaked waits for the batch outcome.
func (db *DB) SweepLeaked(ctx context.Context) (int, error) {
	if ctx != nil && ctx.Done() == nil {
		ctx = nil
	}
	swept := 0
	var oldestMarked uint64
	err := db.Update(ctx, func(tx *Tx) error {
		mark, oldest, err := db.markAcquirable(ctx)
		if err != nil {
			return err
		}
		oldestMarked = oldest
		if newest, ok := db.newestSkip(); (!ok || newest <= oldest) && tx.skipFaults == 0 && db.p.LeakPending() {
			db.p.SettleLeak()
			tx.reg().Touch()
		}
		db.p.RPLReach(func(first node.UnitID, count int) { mark.run(first, count) })
		db.p.BatchReach(func(first node.UnitID, count int) { mark.run(first, count) })
		var leaked []node.UnitID
		for id := db.p.MetaUnitCount(); id < db.p.HighWater(); id++ {
			if !mark.has(id) {
				leaked = append(leaked, id)
			}
		}
		if len(leaked) > 0 {
			tx.w.Retire(leaked...)
			tx.reg().Touch()
		}
		swept = len(leaked)
		return nil
	})
	if err == nil {
		db.p.ClearQuarantinedThrough(oldestMarked)
		db.clearSkipsThrough(oldestMarked)
		db.stats.sweptUnits.Add(uint64(swept))
	}
	return swept, err
}

// markSet is the sweep's and clone's reachability bitmap over [0, highWater).
type markSet struct {
	bits []uint64
	hw   node.UnitID
}

func newMarkSet(hw node.UnitID) *markSet {
	return &markSet{bits: make([]uint64, (int(hw)+63)/64), hw: hw}
}
func (m *markSet) page(id node.UnitID) {
	if id < m.hw {
		m.bits[id>>6] |= 1 << (id & 63)
	}
}
func (m *markSet) run(first node.UnitID, count int) {
	if count <= 0 || first >= m.hw {
		return
	}
	lim := int(min(uint64(count), uint64(m.hw-first)))
	for i := 0; i < lim; i++ {
		m.page(first + node.UnitID(i))
	}
}
func (m *markSet) has(id node.UnitID) bool {
	return id < m.hw && m.bits[id>>6]&(1<<(id&63)) != 0
}

// markAcquirable marks every page reachable from every acquirable
// state, plus the meta region, and reports the oldest marked state's
// commit seq.
func (db *DB) markAcquirable(ctx context.Context) (*markSet, uint64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
	}
	hw := db.p.HighWater()
	mark := newMarkSet(hw)
	mark.run(0, int(db.p.MetaUnitCount()))
	states, err := db.p.MaintStates()
	if err != nil {
		return nil, 0, err
	}
	oldest := ^uint64(0)
	distinct := 0
	for i, m := range states {
		if m.Seq < oldest {
			oldest = m.Seq
		}
		if m.Root == 0 {
			continue
		}
		dup := false
		for _, prev := range states[:i] {
			if prev.Root != 0 && prev.Seq == m.Seq && prev.Root == m.Root {
				dup = true
				break
			}
		}
		if !dup {
			distinct++
		}
	}
	snap := db.committed.Load()
	rw := reachWalk{
		mark:   mark,
		verify: snap.ScrubFrame,
	}
	if distinct > 1 {
		rw.enableDedup(hw)
	}
	for i, m := range states {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, 0, err
			}
		}
		if m.Root == 0 {
			continue
		}
		dup := false
		for _, prev := range states[:i] {
			if prev.Root != 0 && prev.Seq == m.Seq && prev.Root == m.Root {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		if err := db.walkReach(ctx, node.UnitID(m.Root), snap, &rw); err != nil {
			return nil, 0, err
		}
	}
	return mark, oldest, nil
}

type reachWalk struct {
	mark   *markSet
	verify func(id node.UnitID, units int) error
	run    func(head node.UnitID, units int) error

	db       *DB
	r        tree.PageReader
	ctx      context.Context
	regCfg   node.Config
	regLeaf  tree.Leaf
	reg      tree.Tree
	tr       tree.Tree
	kb       []byte
	raws     [][]byte
	fault    error
	extFault bool

	dedup       bool
	hw          node.UnitID
	regSeen     *markSet
	curSeen     *markSet
	seenRecords map[[tree.RegRecordSize]byte]struct{}
	treeSeen    map[[8]byte]*markSet
	regSkipFn   func(node.UnitID) bool
	regDoneFn   func(node.UnitID)
	treeSkipFn  func(node.UnitID) bool
	treeDoneFn  func(node.UnitID)

	frameFn    func(node.UnitID, int) error
	runFn      func(node.UnitID, int) error
	regLeafFn  func(node.UnitID, []byte) error
	regEntryFn func([]byte, []byte, *node.KeyExtentRef, *node.ExtentRef)
}

func (w *reachWalk) enableDedup(hw node.UnitID) {
	w.dedup = true
	w.hw = hw
	w.regSeen = newMarkSet(hw)
	w.seenRecords = make(map[[tree.RegRecordSize]byte]struct{}, 16)
	w.treeSeen = make(map[[8]byte]*markSet, 4)
	w.regSkipFn = w.regSeen.has
	w.regDoneFn = w.regSeen.page
	w.treeSkipFn = func(id node.UnitID) bool { return w.curSeen.has(id) }
	w.treeDoneFn = func(id node.UnitID) { w.curSeen.page(id) }
}

func (w *reachWalk) latch(err error) {
	if w.fault == nil {
		w.fault = err
	}
}

func (w *reachWalk) onFrame(id node.UnitID, units int) error {
	w.mark.run(id, units)
	if w.regCfg.Encrypted || w.reg.FreshlyVerified() || w.tr.FreshlyVerified() {
		// Encrypted frames were already decrypted and AEAD-authenticated
		// directly from disk via ReadJudged during visitRec / walkChain,
		// and cold unencrypted frames were just digest-verified by Frame.
		return nil
	}
	if err := w.verify(id, units); err != nil {
		w.latch(err)
		return err
	}
	return nil
}

func (w *reachWalk) onRun(head node.UnitID, units int) error {
	w.mark.run(head, units)
	if w.run != nil {
		if err := w.run(head, units); err != nil {
			w.latch(err)
			return err
		}
		return nil
	}
	if !w.r.Readable(head, units) {
		err := fmt.Errorf("%w: sweep of run %d+%d: unreadable extent run", ErrStructure, head, units)
		w.latch(err)
		return err
	}
	return nil
}

func (w *reachWalk) onRegEntry(_, v []byte, _ *node.KeyExtentRef, ve *node.ExtentRef) {
	if ve != nil {
		w.extFault = true
		return
	}
	// Inline values in LeafInterleaved.DecodeAll slice b directly.
	w.raws = append(w.raws, v)
}

func (w *reachWalk) onRegLeaf(id node.UnitID, b []byte) error {
	if w.fault != nil {
		return w.fault
	}
	if w.ctx != nil {
		if err := w.ctx.Err(); err != nil {
			w.latch(err)
			return err
		}
	}
	w.raws = w.raws[:0]
	w.extFault = false
	if derr := w.regLeaf.DecodeAll(&w.regCfg, b, &w.kb, w.regEntryFn); derr != nil {
		err := fmt.Errorf("%w: registry page %d: %w", tree.ErrCorrupt, id, derr)
		w.latch(err)
		return err
	}
	if w.extFault {
		err := fmt.Errorf("%w: registry record carried as an extent", tree.ErrCorrupt)
		w.latch(err)
		return err
	}
	for _, raw := range w.raws {
		if w.ctx != nil {
			if err := w.ctx.Err(); err != nil {
				w.latch(err)
				return err
			}
		}
		ent, rec, serr := w.db.serveRecord(raw)
		if serr != nil {
			w.latch(serr)
			return serr
		}
		if rec.Root == 0 {
			continue
		}
		var recKey [tree.RegRecordSize]byte
		if w.dedup {
			recKey = [tree.RegRecordSize]byte(raw)
			if _, ok := w.seenRecords[recKey]; ok {
				continue
			}
			stratKey := [8]byte(raw[8:16])
			seen := w.treeSeen[stratKey]
			if seen == nil {
				seen = newMarkSet(w.hw)
				w.treeSeen[stratKey] = seen
			}
			w.curSeen = seen
		}
		ent.reader(&w.tr, rec.Root, w.r)
		if terr := w.tr.ReachDedupContext(w.ctx, w.frameFn, w.runFn, nil, w.treeSkipFn, w.treeDoneFn); terr != nil {
			w.latch(terr)
			return w.fault
		}
		if w.fault != nil {
			return w.fault
		}
		if w.dedup {
			w.seenRecords[recKey] = struct{}{}
		}
	}
	return nil
}

// walkReach marks every unit the state rooted at root reaches through
// r in a single structural pass over the registry and every named tree:
// each registry leaf is verified and decoded whole before any of its
// records are served, and the first verification, structural,
// record-decode, or cancellation error aborts the walk.
func (db *DB) walkReach(ctx context.Context, root node.UnitID, r tree.PageReader, w *reachWalk) error {
	if ctx != nil && ctx.Done() == nil {
		ctx = nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	w.db = db
	w.r = r
	w.ctx = ctx
	w.fault = nil
	if w.regLeaf == nil {
		w.regLeaf = db.regLeaf
		w.regCfg = db.regCfg
		w.frameFn = w.onFrame
		w.runFn = w.onRun
		w.regLeafFn = w.onRegLeaf
		w.regEntryFn = w.onRegEntry
	}
	db.resetRegistry(&w.reg, root, r, nil)
	err := w.reg.ReachDedupContext(ctx, w.frameFn, w.runFn, w.regLeafFn, w.regSkipFn, w.regDoneFn)
	if w.fault != nil {
		return w.fault
	}
	return err
}

// ScrubFault describes one integrity or structural fault reported by DB.Scrub.
type ScrubFault struct {
	Page uint64 // starting 4 KiB unit ID of the damaged page or extent run (0 if not page-specific)
	Err  error  // error wrapping ErrCorrupt (and ErrDigest or ErrStructure)
}

// ScrubReport summarizes a DB.Scrub verification pass.
type ScrubReport struct {
	Units  int          // total 4 KiB node units verified (multi-unit nodes count their full run)
	Runs   int          // total overflow extent runs verified
	Faults []ScrubFault // all integrity or structural faults discovered across the store
}

// Scrub re-verifies the checksum or AEAD authentication tag and structural
// validity of every node and overflow run reachable from the current committed
// state, bypassing verification caches.
//
// Scrub walks the entire database to collect every reachable fault into
// rep.Faults rather than stopping at the first corrupt tree or non-root
// registry page. If any fault is found, Scrub returns both the complete rep
// and a non-nil error wrapping ErrCorrupt (plus ErrDigest and/or ErrStructure
// matching the discovered fault kinds). Only a clean scrub returns (rep, nil).
//
// ctx is honored on entry (with ErrClosed and ErrFaulted taking precedence)
// and across visited frames, sidecars, extent runs, and trees. On cancellation,
// Scrub stops promptly and returns the partial rep verified so far together
// with ctx.Err() (without adding ctx.Err() to rep.Faults or wrapping it in
// ErrCorrupt).
func (db *DB) Scrub(ctx context.Context) (ScrubReport, error) {
	var rep ScrubReport
	if ctx != nil && ctx.Done() == nil {
		ctx = nil
	}
	if ctx != nil {
		if cerr := ctx.Err(); cerr != nil {
			mu, _, ok := db.gate.enter()
			if !ok {
				return rep, ErrClosed
			}
			faulted := db.p.Faulted()
			db.gate.exit(mu)
			if faulted != nil {
				return rep, translateErr(faulted)
			}
			return rep, cerr
		}
	}
	err := db.View(func(tx *Tx) error {
		reg := tx.reg()
		snap, ok := tx.r.(*pager.Snap)
		if !ok {
			return fmt.Errorf("pando: scrub requires a snapshot reader")
		}
		encrypted := db.p.Encrypted()
		scrubT := tx.allocTree()
		defer func() {
			scrubT.ReleasePages()
			if !freshHandles && len(tx.freeT) < txMaxFreeHandles {
				tx.freeT = append(tx.freeT, scrubT)
			}
		}()
		chargeDigest := func(units int, err error) {
			if errors.Is(err, pager.ErrPageDigest) {
				rep.Units += units
			}
		}
		verify := func(id node.UnitID, units int) error {
			rep.Units += units
			if encrypted || reg.FreshlyVerified() || scrubT.FreshlyVerified() {
				// Encrypted node/sidecar frames were already decrypted and
				// AEAD-authenticated cache-free via ReadJudged, and cold
				// unencrypted frames were just digest-verified by Frame.
				return nil
			}
			err := snap.ScrubFrame(id, units)
			if err != nil {
				rep.Faults = append(rep.Faults, ScrubFault{Page: uint64(id), Err: err})
			}
			return err
		}
		verifyRun := func(head node.UnitID, units int) {
			rep.Runs++
			if err := snap.ScrubRun(head, units); err != nil {
				rep.Faults = append(rep.Faults, ScrubFault{Page: uint64(head), Err: err})
			}
		}
		unreadable := func(id node.UnitID, err error) bool {
			chargeDigest(scrubT.FrameUnits(), err)
			rep.Faults = append(rep.Faults, ScrubFault{Page: uint64(id), Err: err})
			return true
		}
		scrubTree := func(t *tree.Tree) error {
			err := t.ScrubRecordsContext(ctx, verify, verifyRun, nil, unreadable)
			if isCtxErr(ctx, err) {
				return err
			}
			if err != nil && !errors.Is(err, tree.ErrRootRejected) {
				chargeDigest(t.FrameUnits(), err)
				rep.Faults = append(rep.Faults, ScrubFault{Page: uint64(t.Root()), Err: err})
			}
			return nil
		}
		regLeaf := db.regLeaf
		regCfg := db.regCfg
		var kb []byte
		type record struct {
			name string
			v    []byte
			ext  bool
		}
		var records []record
		var rootErr error
		var cancelErr error
		err := reg.ScrubRecordsContext(
			ctx,
			func(id node.UnitID, units int) error {
				if err := verify(id, units); err != nil {
					rep.Faults[len(rep.Faults)-1] = ScrubFault{Page: uint64(id), Err: fmt.Errorf("registry page %d: its records unverified, none served, nothing under it reached: %w", id, err)}
					return err
				}
				return nil
			},
			verifyRun,
			func(id node.UnitID, b []byte) {
				if cancelErr != nil {
					return
				}
				if ctx != nil {
					if cerr := ctx.Err(); cerr != nil {
						cancelErr = cerr
						return
					}
				}
				clear(records)
				records = records[:0]
				if err := regLeaf.DecodeAll(&regCfg, b, &kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
					records = append(records, record{name: string(k), v: v, ext: ve != nil})
				}); err != nil {
					werr := fmt.Errorf("registry page %d malformed, its records unverified, none served: %w: %w", id, tree.ErrCorrupt, err)
					rep.Faults = append(rep.Faults, ScrubFault{Page: uint64(id), Err: werr})
					if id == reg.Root() {
						rootErr = werr
					}
					return
				}
				for _, r := range records {
					if ctx != nil {
						if cerr := ctx.Err(); cerr != nil {
							cancelErr = cerr
							return
						}
					}
					if r.ext {
						rep.Faults = append(rep.Faults, ScrubFault{Err: fmt.Errorf("tree %q: %w: registry record carried as an extent", r.name, tree.ErrCorrupt)})
						continue
					}
					ent, rec, err := db.serveRecord(r.v)
					if err != nil {
						rep.Faults = append(rep.Faults, ScrubFault{Err: fmt.Errorf("tree %q: %w", r.name, err)})
						continue
					}
					ent.reader(scrubT, rec.Root, tx.r)
					if cerr := scrubTree(scrubT); cerr != nil {
						cancelErr = cerr
						return
					}
				}
			},
			func(id node.UnitID, err error) bool {
				chargeDigest(1, err)
				rep.Faults = append(rep.Faults, ScrubFault{Page: uint64(id), Err: fmt.Errorf("registry page %d unreadable or malformed, its records unverified, none served: %w", id, err)})
				return true
			},
		)
		if cancelErr != nil {
			return cancelErr
		}
		if isCtxErr(ctx, err) {
			return err
		}
		if err != nil {
			if !errors.Is(err, tree.ErrRootRejected) {
				if errors.Is(err, pager.ErrPageDigest) {
					chargeDigest(1, err)
					werr := fmt.Errorf("registry page %d: its records unverified, none served, nothing under it reached: %w", reg.Root(), err)
					rep.Faults = append(rep.Faults, ScrubFault{Page: uint64(reg.Root()), Err: werr})
					return fmt.Errorf("%w: %w", tree.ErrRootRejected, werr)
				}
				werr := fmt.Errorf("registry page %d unreadable or malformed, its records unverified, none served: %w", reg.Root(), err)
				rep.Faults = append(rep.Faults, ScrubFault{Page: uint64(reg.Root()), Err: werr})
				return werr
			}
			return err
		}
		return rootErr
	})
	db.stats.scrubbedUnits.Add(uint64(rep.Units))
	db.stats.scrubFaults.Add(uint64(len(rep.Faults)))
	for i := range rep.Faults {
		rep.Faults[i].Err = translateErr(rep.Faults[i].Err)
	}
	if err != nil {
		return rep, translateErr(err)
	}
	if len(rep.Faults) > 0 {
		return rep, scrubFaultsErr(rep.Faults)
	}
	return rep, nil
}

func scrubFaultsErr(faults []ScrubFault) error {
	if len(faults) == 1 {
		return faults[0].Err
	}
	first := faults[0].Err
	hasDigest := errors.Is(first, ErrDigest)
	hasStruct := errors.Is(first, ErrStructure)
	var extra error
	for _, f := range faults[1:] {
		if !hasDigest && errors.Is(f.Err, ErrDigest) {
			extra = f.Err
			break
		}
		if !hasStruct && errors.Is(f.Err, ErrStructure) {
			extra = f.Err
			break
		}
	}
	if extra != nil {
		return fmt.Errorf("pando: scrub found %d faults: %w; %w", len(faults), first, extra)
	}
	return fmt.Errorf("pando: scrub found %d faults: %w", len(faults), first)
}

func isCtxErr(ctx context.Context, err error) bool {
	if ctx == nil || err == nil {
		return false
	}
	cerr := ctx.Err()
	if cerr == nil {
		return false
	}
	if errors.Is(err, cerr) {
		return true
	}
	if (errors.Is(cerr, context.Canceled) && errors.Is(err, context.Canceled)) ||
		(errors.Is(cerr, context.DeadlineExceeded) && errors.Is(err, context.DeadlineExceeded)) {
		return true
	}
	return err.Error() == cerr.Error() && !errors.Is(err, node.ErrCorrupt) && !errors.Is(err, tree.ErrRootRejected)
}
