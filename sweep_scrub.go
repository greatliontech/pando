package pando

import (
	"errors"
	"fmt"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
	"github.com/greatliontech/pando/internal/tree"
)

// SweepLeaked reclaims leaked units: everything allocated but
// unreachable from every acquirable state (current, anchor, pinned
// snapshots), not accounted by the retired-page log, and not meta
// (REQ-maint-sweep).
func (db *DB) SweepLeaked() (int, error) {
	swept := 0
	var oldestMarked uint64
	err := db.Update(func(tx *Tx) error {
		mark, oldest, err := db.markAcquirable()
		if err != nil {
			return err
		}
		oldestMarked = oldest
		if newest, ok := db.newestSkip(); (!ok || newest <= oldest) && tx.skipFaults == 0 && db.p.LeakPending() {
			db.p.SettleLeak()
			tx.reg.Touch()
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
			tx.reg.Touch()
		}
		swept = len(leaked)
		return nil
	})
	if err == nil {
		db.p.ResetQuarantined()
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
	return m.bits[id>>6]&(1<<(id&63)) != 0
}

// markAcquirable marks every page reachable from every acquirable
// state, plus the meta region, and reports the oldest marked state's
// commit seq.
func (db *DB) markAcquirable() (*markSet, uint64, error) {
	mark := newMarkSet(db.p.HighWater())
	mark.run(0, int(db.p.MetaUnitCount()))
	states := db.p.MaintStates()
	oldest := ^uint64(0)
	rw := reachWalk{
		mark:   mark,
		verify: db.committed.Load().ScrubFrame,
	}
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
		if dup {
			continue
		}
		if err := db.walkReach(node.UnitID(m.Root), db.p, &rw); err != nil {
			return nil, 0, err
		}
	}
	return mark, oldest, nil
}

// markState marks one state's full reachable set: its registry tree
// and every named tree (walkReach).
func (db *DB) markState(m file.Meta, mark *markSet) error {
	return db.walkReach(node.UnitID(m.Root), db.p, &reachWalk{
		mark:   mark,
		verify: db.committed.Load().ScrubFrame,
	})
}

type reachWalk struct {
	mark   *markSet
	verify func(id node.UnitID, units int) error
	run    func(head node.UnitID, units int) error

	db       *DB
	r        tree.PageReader
	regCfg   node.Config
	regLeaf  tree.Leaf
	reg      tree.Tree
	tr       tree.Tree
	kb       []byte
	raws     [][]byte
	fault    error
	extFault bool

	frameFn    func(node.UnitID, int) error
	runFn      func(node.UnitID, int)
	regLeafFn  func(node.UnitID, []byte)
	regEntryFn func([]byte, []byte, *node.KeyExtentRef, *node.ExtentRef)
}

func (w *reachWalk) latch(err error) {
	if w.fault == nil {
		w.fault = err
	}
}

func (w *reachWalk) onFrame(id node.UnitID, units int) error {
	w.mark.run(id, units)
	if w.regCfg.Encrypted {
		// Encrypted frames were already decrypted and AEAD-authenticated
		// directly from disk via ReadJudged during visitRec / walkChain.
		return nil
	}
	if err := w.verify(id, units); err != nil {
		w.latch(err)
		return err
	}
	return nil
}

func (w *reachWalk) onRun(head node.UnitID, units int) {
	w.mark.run(head, units)
	if w.run != nil {
		if err := w.run(head, units); err != nil {
			w.latch(err)
		}
		return
	}
	if !w.r.Readable(head, units) {
		w.latch(fmt.Errorf("%w: sweep of run %d+%d: unreadable extent run", ErrStructure, head, units))
	}
}

func (w *reachWalk) onRegEntry(_, v []byte, _ *node.KeyExtentRef, ve *node.ExtentRef) {
	if ve != nil {
		w.extFault = true
		return
	}
	// Inline values in LeafInterleaved.DecodeAll slice b directly.
	w.raws = append(w.raws, v)
}

func (w *reachWalk) onRegLeaf(id node.UnitID, b []byte) {
	if w.fault != nil {
		return
	}
	w.raws = w.raws[:0]
	w.extFault = false
	if derr := w.regLeaf.DecodeAll(&w.regCfg, b, &w.kb, w.regEntryFn); derr != nil {
		w.latch(fmt.Errorf("%w: registry page %d: %w", tree.ErrCorrupt, id, derr))
		return
	}
	if w.extFault {
		w.latch(fmt.Errorf("%w: registry record carried as an extent", tree.ErrCorrupt))
		return
	}
	for _, raw := range w.raws {
		ent, rec, serr := w.db.serveRecord(raw)
		if serr != nil {
			w.latch(serr)
			return
		}
		ent.reader(&w.tr, rec.Root, w.r)
		if terr := w.tr.ReachRecords(w.frameFn, w.runFn, nil, nil); terr != nil {
			w.latch(terr)
			return
		}
		if w.fault != nil {
			return
		}
	}
}

// walkReach marks every unit the state rooted at root reaches through
// r in a single structural pass over the registry and every named tree:
// each registry leaf is verified and decoded whole before any of its
// records are served, and the first verification, structural, or
// record-decode fault aborts the walk.
func (db *DB) walkReach(root node.UnitID, r tree.PageReader, w *reachWalk) error {
	w.db = db
	w.r = r
	w.fault = nil
	if w.regLeaf == nil {
		w.regLeaf, _ = tree.RegistryLayouts()
		w.regCfg = tree.RegistryConfig(db.p.Checksums(), db.p.Encrypted())
		w.frameFn = w.onFrame
		w.runFn = w.onRun
		w.regLeafFn = w.onRegLeaf
		w.regEntryFn = w.onRegEntry
	}
	db.resetRegistry(&w.reg, root, r, nil)
	err := w.reg.ReachRecords(w.frameFn, w.runFn, w.regLeafFn, nil)
	if w.fault != nil {
		return w.fault
	}
	return err
}

// ScrubFault is one fault a scrub surfaced: a digest mismatch
// (ErrDigest) or a structure the digest accepted that refuses to
// parse (ErrStructure), each against the page or the run's head that
// holds it.
type ScrubFault struct {
	Page uint64 // page id, or the run's head; 0 = no page named
	Err  error
}

// ScrubReport summarizes a scrub pass.
type ScrubReport struct {
	Units  int // node units verified — a node counts its whole frame run (REQ-maint-scrub)
	Runs   int // extent runs verified
	Faults []ScrubFault
}

// Scrub re-verifies the stored digest and structural validity of every
// node and extent run reachable from the current committed state,
// bypassing verification caches (REQ-maint-scrub).
func (db *DB) Scrub() (ScrubReport, error) {
	var rep ScrubReport
	err := db.View(func(tx *Tx) error {
		reg := &tx.reg
		snap, ok := tx.r.(*pager.Snap)
		if !ok {
			return fmt.Errorf("pando: scrub requires a snapshot reader")
		}
		encrypted := db.p.Encrypted()
		var scrubT tree.Tree
		defer scrubT.ReleasePages()
		chargeEncryptedDigest := func(units int, err error) {
			if encrypted && errors.Is(err, pager.ErrPageDigest) {
				rep.Units += units
			}
		}
		verify := func(id node.UnitID, units int) error {
			rep.Units += units
			if encrypted {
				// Encrypted node/sidecar frames were already decrypted and
				// AEAD-authenticated cache-free via ReadJudged.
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
			chargeEncryptedDigest(scrubT.FrameUnits(), err)
			rep.Faults = append(rep.Faults, ScrubFault{Page: uint64(id), Err: err})
			return true
		}
		scrubTree := func(t *tree.Tree) {
			err := t.ScrubRecords(verify, verifyRun, nil, unreadable)
			if err != nil && !errors.Is(err, tree.ErrRootRejected) {
				chargeEncryptedDigest(t.FrameUnits(), err)
				rep.Faults = append(rep.Faults, ScrubFault{Page: uint64(t.Root()), Err: err})
			}
		}
		regLeaf, _ := tree.RegistryLayouts()
		regCfg := tree.RegistryConfig(db.p.Checksums(), encrypted)
		var kb []byte
		var rootErr error
		err := reg.ScrubRecords(
			func(id node.UnitID, units int) error {
				if err := verify(id, units); err != nil {
					rep.Faults[len(rep.Faults)-1] = ScrubFault{Page: uint64(id), Err: fmt.Errorf("registry page %d: its records unverified, none served, nothing under it reached: %w", id, err)}
					return err
				}
				return nil
			},
			verifyRun,
			func(id node.UnitID, b []byte) {
				type record struct {
					name string
					v    []byte
					ext  bool
				}
				var records []record
				if err := regLeaf.DecodeAll(&regCfg, b, &kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
					records = append(records, record{name: string(k), v: append([]byte(nil), v...), ext: ve != nil})
				}); err != nil {
					werr := fmt.Errorf("registry page %d malformed, its records unverified, none served: %w: %w", id, tree.ErrCorrupt, err)
					rep.Faults = append(rep.Faults, ScrubFault{Page: uint64(id), Err: werr})
					if id == reg.Root() {
						rootErr = werr
					}
					return
				}
				for _, r := range records {
					if r.ext {
						rep.Faults = append(rep.Faults, ScrubFault{Err: fmt.Errorf("tree %q: %w: registry record carried as an extent", r.name, tree.ErrCorrupt)})
						continue
					}
					ent, rec, err := db.serveRecord(r.v)
					if err != nil {
						rep.Faults = append(rep.Faults, ScrubFault{Err: fmt.Errorf("tree %q: %w", r.name, err)})
						continue
					}
					ent.reader(&scrubT, rec.Root, tx.r)
					scrubTree(&scrubT)
				}
			},
			func(id node.UnitID, err error) bool {
				chargeEncryptedDigest(1, err)
				rep.Faults = append(rep.Faults, ScrubFault{Page: uint64(id), Err: fmt.Errorf("registry page %d unreadable or malformed, its records unverified, none served: %w", id, err)})
				return true
			},
		)
		if err != nil {
			if !errors.Is(err, tree.ErrRootRejected) {
				if encrypted && errors.Is(err, pager.ErrPageDigest) {
					chargeEncryptedDigest(1, err)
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
	return rep, err
}
