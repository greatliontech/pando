package pando

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/greatliontech/hamt"
	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
	"github.com/greatliontech/pando/internal/tree"
)

// LeafLayout selects a tree's leaf encoding.
type LeafLayout uint8

const (
	// LeafInterleaved stores keys and values together — the latency
	// floor for point reads.
	LeafInterleaved LeafLayout = iota
	// LeafSegregated separates key and value regions — density and scan
	// locality where prefixes survive.
	LeafSegregated
)

// BranchLayout selects a tree's branch encoding.
type BranchLayout uint8

const (
	// BranchPlain stores full separator bytes — small hot trees.
	BranchPlain BranchLayout = iota
	// BranchSegregated shares the separators' prefix — fanout for large
	// trees.
	BranchSegregated
	// BranchBuffered is the segregated branch with a message buffer
	// (B-epsilon).
	BranchBuffered
)

// DrainPolicy selects how a full message buffer empties.
type DrainPolicy uint8

const (
	// DrainFull delivers the whole buffer to its children.
	DrainFull DrainPolicy = iota
	// DrainFullest handles a full, unlinked branch during enqueue by
	// trying the child band with the most message bytes first. Linked
	// branches, insufficient space after a partial drain and descent
	// for a direct oversized write require full drains.
	DrainFullest
)

// NodeSize selects a tree's node page size (4 KiB through 64 KiB).
// The zero value (Node4KiB) uses 4 KiB nodes.
type NodeSize uint8

const (
	// Node4KiB uses 4 KiB (1 allocation unit) tree nodes.
	Node4KiB NodeSize = 0
	// Node8KiB uses 8 KiB (2 allocation units) tree nodes.
	Node8KiB NodeSize = 1
	// Node16KiB uses 16 KiB (4 allocation units) tree nodes.
	Node16KiB NodeSize = 2
	// Node32KiB uses 32 KiB (8 allocation units) tree nodes.
	Node32KiB NodeSize = 3
	// Node64KiB uses 64 KiB (16 allocation units) tree nodes.
	Node64KiB NodeSize = 4
)

// Bytes returns the node size in bytes, or 0 if s is outside Node4KiB..Node64KiB.
func (s NodeSize) Bytes() int {
	if s > Node64KiB {
		return 0
	}
	return UnitSize << s
}

// TreeConfig configures a tree at Tx.CreateTree time and is persisted in the
// database registry. The zero value creates a standard byte-ordered B+tree
// with LeafInterleaved, BranchPlain, GroupTarget 16, SuffixWidth 0, and
// Node4KiB nodes.
type TreeConfig struct {
	// SuffixWidth declares a fixed-width trailing version suffix in bytes
	// (0..65535, where 0 disables suffixes). When non-zero, keys of equal length sharing the
	// first len(key)-SuffixWidth bytes belong to the same logical key,
	// enabling Cursor.NextLogical and per-page suffix pruning via
	// Cursor.SetSuffixBounds.
	SuffixWidth int
	// GroupTarget tunes the leaf prefix-compression restart-group interval
	// (1..255, where 0 defaults to 16). Larger values improve key compression,
	// while smaller values reduce binary-search decode work on point reads.
	GroupTarget int
	// Leaf selects the leaf page encoding (LeafInterleaved or LeafSegregated).
	Leaf LeafLayout
	// Branch selects the interior branch encoding (BranchPlain,
	// BranchSegregated, or B-epsilon BranchBuffered).
	Branch BranchLayout

	// BufferFence stores a 50-byte [min, max] key-prefix fence on each
	// BranchBuffered node to skip in-page buffer searches for point lookups
	// outside the buffered prefix range. Setting BufferFence to true is
	// rejected by CreateTree unless Branch == BranchBuffered.
	BufferFence bool
	// BufferReservePercent targets a gap for messages and their bookkeeping
	// in BranchBuffered nodes, as a percentage of node size (0..95 in steps
	// of 5). Zero packs separators densely. Higher targets reduce fanout.
	// Two separators, splits and subset rebuilds may use the full page.
	// Other branch layouts require zero.
	BufferReservePercent uint8
	// SidecarDepth sets the maximum sidecar buffer chain depth (0..255) per
	// buffered branch before draining to children. Non-zero values are
	// rejected by CreateTree unless Branch == BranchBuffered.
	SidecarDepth uint8
	// Drain selects how a full BranchBuffered message buffer flushes to
	// children (DrainFull or DrainFullest). Other branch layouts require
	// the zero value, DrainFull.
	Drain DrainPolicy

	// NodeSize selects the tree's node page size (Node4KiB through Node64KiB,
	// default Node4KiB).
	NodeSize NodeSize
}

// catEntry is one resolved registry entry: the record plus its bound
// layouts, node configuration, and optional cached write-attribution counters,
// valid for one committed sequence.
type catEntry struct {
	rec    tree.RegRecord
	cfg    node.Config
	leaf   leafRow
	branch branchRow
	bb     tree.BufferedBranch
	units  *tree.UnitCounters
}

func (ent *catEntry) reader(t *tree.Tree, root node.UnitID, r tree.PageReader) {
	t.ResetReaderBound(ent.cfg, ent.leaf.impl, ent.branch.impl, ent.bb, root, r)
}

func (ent *catEntry) writer(t *tree.Tree, root node.UnitID, w tree.PageWriter, units *tree.UnitCounters) {
	t.ResetWriterBound(ent.cfg, ent.leaf.impl, ent.branch.impl, ent.bb, root, w, units)
}

const catMaxSliceEntries = 31

type catNamedEntry struct {
	name string
	ent  catEntry
}

func catEntrySpecEqual(a, b catEntry) bool {
	return a.rec == b.rec && a.cfg == b.cfg && a.leaf.pub == b.leaf.pub && a.branch.pub == b.branch.pub
}

func catEntryEqual(a, b catEntry) bool {
	return catEntrySpecEqual(a, b) && a.units == b.units
}

// catalog caches resolved registry entries for one committed state,
// keyed by commit sequence. Tier 0 keeps a single entry inline so
// single-tree workloads pay zero slice or map allocations. Tier 1 adds a
// flat slice up to 32 trees. Tier 2 (> 32 trees) promotes exclusively into
// a persistent 32-way CHAMP map (hamt.Map[string, *catEntry], clearing has0
// and entries) so commits and concurrent reader fills share unchanged
// subtrees and immutable *catEntry values in O(log32 T) instead of cloning
// the full catalog.
type catalog struct {
	seq     uint64
	has0    bool
	name0   string
	ent0    catEntry
	entries []catNamedEntry
	m       hamt.Map[string, *catEntry]
}

func (cat *catalog) empty() bool {
	return !cat.has0 && len(cat.entries) == 0 && cat.m.Len() == 0
}

func (cat *catalog) hasName(name string) bool {
	return cat.lookup(name) != nil
}

func (cat *catalog) lookup(name string) *catEntry {
	if cat.has0 && cat.name0 == name {
		return &cat.ent0
	}
	return cat.lookupSlow(name)
}

func (cat *catalog) lookupSlow(name string) *catEntry {
	for i := range cat.entries {
		if cat.entries[i].name == name {
			return &cat.entries[i].ent
		}
	}
	if cat.m.Len() > 0 {
		p, _ := cat.m.Get(name)
		return p
	}
	return nil
}

func (cat *catalog) delete(name string) {
	if cat.m.Len() > 0 {
		cat.m = cat.m.Delete(name)
		return
	}
	if !cat.has0 {
		return
	}
	if cat.name0 == name {
		if n := len(cat.entries); n > 0 {
			last := n - 1
			cat.name0, cat.ent0 = cat.entries[last].name, cat.entries[last].ent
			if last == 0 {
				cat.entries = nil
			} else {
				cat.entries[last] = catNamedEntry{}
				cat.entries = cat.entries[:last]
			}
			return
		}
		cat.has0, cat.name0, cat.ent0 = false, "", catEntry{}
		cat.entries = nil
		return
	}
	for i := range cat.entries {
		if cat.entries[i].name == name {
			last := len(cat.entries) - 1
			cat.entries[i] = cat.entries[last]
			if last == 0 {
				cat.entries = nil
			} else {
				cat.entries[last] = catNamedEntry{}
				cat.entries = cat.entries[:last]
			}
			return
		}
	}
}

func (cat *catalog) promoteWithBatch(tail []catNamedEntry) {
	base := 0
	if cat.has0 {
		base = 1 + len(cat.entries)
	}
	slab := make([]catEntry, base+len(tail))
	b := hamt.NewBuilder[string, *catEntry]()
	off := 0
	if cat.has0 {
		slab[0] = cat.ent0
		b.Set(cat.name0, &slab[0])
		off = 1
		for i := range cat.entries {
			slab[off] = cat.entries[i].ent
			b.Set(cat.entries[i].name, &slab[off])
			off++
		}
	}
	for i := range tail {
		slab[off] = tail[i].ent
		b.Set(tail[i].name, &slab[off])
		off++
	}
	cat.m = b.Map()
	cat.has0, cat.name0, cat.ent0 = false, "", catEntry{}
	cat.entries = nil
}

func (cat *catalog) put(name string, ent catEntry, extraCap int) {
	if cat.m.Len() > 0 {
		if prev, ok := cat.m.Get(name); ok && catEntryEqual(*prev, ent) {
			return
		}
		p := new(catEntry)
		*p = ent
		cat.m = cat.m.Set(name, p)
		return
	}
	if !cat.has0 || cat.name0 == name {
		cat.has0, cat.name0, cat.ent0 = true, name, ent
		return
	}
	for i := range cat.entries {
		if cat.entries[i].name == name {
			cat.entries[i].ent = ent
			return
		}
	}
	if len(cat.entries) < catMaxSliceEntries {
		if cap(cat.entries) == 0 && extraCap > 1 {
			cat.entries = make([]catNamedEntry, 0, min(catMaxSliceEntries, extraCap))
		}
		cat.entries = append(cat.entries, catNamedEntry{name: name, ent: ent})
		return
	}
	var one [1]catNamedEntry
	one[0] = catNamedEntry{name: name, ent: ent}
	cat.promoteWithBatch(one[:])
}

func cloneCatalogBase(old *catalog, seq uint64, extra int) catalog {
	next := catalog{seq: seq}
	if old == nil || old.seq != seq {
		return next
	}
	if old.m.Len() > 0 {
		next.m = old.m
		return next
	}
	next.has0, next.name0, next.ent0 = old.has0, old.name0, old.ent0
	if len(old.entries) > 0 {
		if extra > 0 && len(old.entries)+extra <= catMaxSliceEntries {
			next.entries = make([]catNamedEntry, len(old.entries), len(old.entries)+extra)
			copy(next.entries, old.entries)
		} else {
			next.entries = slices.Clone(old.entries)
		}
	}
	return next
}

func (db *DB) publishCatEntry(seq uint64, name string, ent catEntry) {
	for {
		old := db.cat.Load()
		if old != nil && old.seq > seq {
			return
		}
		if old != nil && old.seq == seq {
			if prev := old.lookup(name); prev != nil && catEntrySpecEqual(*prev, ent) {
				return
			}
		}
		var next catalog
		if old == nil || old.seq != seq || old.empty() {
			next = catalog{seq: seq, has0: true, name0: name, ent0: ent}
		} else {
			next = cloneCatalogBase(old, seq, 1)
			next.put(name, ent, 1)
		}
		if db.cat.CompareAndSwap(old, &next) {
			return
		}
	}
}

func (db *DB) advanceCatalog(tx *Tx, newSeq uint64) {
	singleTree := len(tx.dropped) == 0 && len(tx.folded) == 0 &&
		tx.open0 != nil && len(tx.openRest) == 0 && len(tx.open) == 0
	noDelta := len(tx.dropped) == 0 && len(tx.folded) == 0 &&
		tx.open0 == nil && len(tx.openRest) == 0 && len(tx.open) == 0
	if !singleTree && !noDelta && len(tx.folded) == 0 {
		if tx.open0 != nil {
			ent := tx.open0.ent
			ent.rec.Root = tx.open0.t.Root()
			tx.folded = append(tx.folded, catNamedEntry{name: tx.open0Name, ent: ent})
		}
		for _, sl := range tx.openRest {
			ent := sl.h.ent
			ent.rec.Root = sl.h.t.Root()
			tx.folded = append(tx.folded, catNamedEntry{name: sl.name, ent: ent})
		}
		for name, h := range tx.open {
			ent := h.ent
			ent.rec.Root = h.t.Root()
			tx.folded = append(tx.folded, catNamedEntry{name: name, ent: ent})
		}
	}

	for {
		old := db.cat.Load()
		if old != nil && old.seq > newSeq {
			return
		}
		if singleTree {
			if old == nil || old.seq != tx.seq ||
				(len(old.entries) == 0 && old.m.Len() == 0 && (!old.has0 || old.name0 == tx.open0Name)) {
				ent := tx.open0.ent
				ent.rec.Root = tx.open0.t.Root()
				if db.cat.CompareAndSwap(old, &catalog{seq: newSeq, has0: true, name0: tx.open0Name, ent0: ent}) {
					return
				}
				continue
			}
			if len(tx.folded) == 0 {
				ent := tx.open0.ent
				ent.rec.Root = tx.open0.t.Root()
				tx.folded = append(tx.folded, catNamedEntry{name: tx.open0Name, ent: ent})
			}
		} else if noDelta {
			var next catalog
			if old != nil && old.seq == tx.seq {
				next = *old
			}
			next.seq = newSeq
			if db.cat.CompareAndSwap(old, &next) {
				return
			}
			continue
		}

		upserts := tx.folded
		if old != nil && old.seq == tx.seq && old.m.Len() > 0 {
			nDeletes := 0
			var lastDel string
			for i, name := range tx.dropped {
				if slices.Contains(tx.dropped[:i], name) {
					continue
				}
				if _, open := tx.getOpen(name); open {
					continue
				}
				if _, ok := old.m.Get(name); ok {
					nDeletes++
					lastDel = name
				}
			}
			clear(tx.catBatch)
			changed := tx.catBatch[:0]
			for i := range upserts {
				kv := upserts[i]
				if prev, ok := old.m.Get(kv.name); ok && catEntryEqual(*prev, kv.ent) {
					continue
				}
				changed = append(changed, kv)
			}
			tx.catBatch = changed

			next := catalog{seq: newSeq}
			switch {
			case nDeletes == 0 && len(changed) == 0:
				next.m = old.m
			case nDeletes == 1 && len(changed) == 0:
				next.m = old.m.Delete(lastDel)
			case nDeletes == 0 && len(changed) == 1:
				p := new(catEntry)
				*p = changed[0].ent
				next.m = old.m.Set(changed[0].name, p)
			default:
				b := old.m.Builder()
				if nDeletes > 0 {
					for _, name := range tx.dropped {
						if _, open := tx.getOpen(name); !open {
							b.Delete(name)
						}
					}
				}
				if len(changed) > 0 {
					slab := make([]catEntry, len(changed))
					for i := range changed {
						slab[i] = changed[i].ent
						b.Set(changed[i].name, &slab[i])
					}
				}
				next.m = b.Map()
			}
			if db.cat.CompareAndSwap(old, &next) {
				return
			}
			continue
		}

		extra := len(upserts)
		if old != nil && old.seq == tx.seq {
			extra = 0
			anyChanged := false
			for i := range upserts {
				if prev := old.lookup(upserts[i].name); prev == nil {
					extra++
					anyChanged = true
				} else if !catEntryEqual(*prev, upserts[i].ent) {
					anyChanged = true
				}
			}
			nDel := 0
			for i, name := range tx.dropped {
				if slices.Contains(tx.dropped[:i], name) {
					continue
				}
				if _, open := tx.getOpen(name); !open && old.hasName(name) {
					nDel++
				}
			}
			if extra == 0 && nDel == 0 && !anyChanged {
				next := *old
				next.seq = newSeq
				if db.cat.CompareAndSwap(old, &next) {
					return
				}
				continue
			}
			extra = max(0, extra-nDel)
		}
		next := cloneCatalogBase(old, tx.seq, extra)
		next.seq = newSeq
		for _, name := range tx.dropped {
			if _, open := tx.getOpen(name); !open {
				next.delete(name)
			}
		}
		if next.empty() && len(upserts) > 1+catMaxSliceEntries {
			next.promoteWithBatch(upserts)
		} else {
			for i := range upserts {
				kv := upserts[i]
				if next.has0 && len(next.entries) == catMaxSliceEntries && !next.hasName(kv.name) {
					next.promoteWithBatch(upserts[i:])
					break
				}
				next.put(kv.name, kv.ent, len(upserts)-i)
			}
		}
		if db.cat.CompareAndSwap(old, &next) {
			return
		}
	}
}

func (db *DB) resetRegistry(t *tree.Tree, root node.UnitID, r tree.PageReader, w tree.PageWriter) {
	if w != nil {
		t.ResetWriterBound(db.regCfg, db.regLeaf, db.regBranch, nil, root, w, &db.regUnits)
		return
	}
	t.ResetReaderBound(db.regCfg, db.regLeaf, db.regBranch, nil, root, r)
}

type leafRow struct {
	pub  LeafLayout
	impl tree.Leaf
}

type branchRow struct {
	pub  BranchLayout
	impl tree.Branch
}

// layoutTable is the one mapping between a layout's public name and
// the implementation that serves it.
type layoutTable struct {
	leaf   [2]leafRow
	branch [3]branchRow
}

// layoutRows returns the table by value so no package-level mutable
// slice exists. TestLayoutTableMatchesNodeTypes in catalog_test.go pins
// exact parity with node.LeafTypes() and node.BranchTypes().
func layoutRows() layoutTable {
	return layoutTable{
		leaf: [2]leafRow{
			{LeafInterleaved, node.LeafInterleaved{}},
			{LeafSegregated, node.LeafSegregated{}},
		},
		branch: [3]branchRow{
			{BranchPlain, node.BranchPlain{}},
			{BranchSegregated, node.BranchSegregated{}},
			{BranchBuffered, node.BranchBuffered{}},
		},
	}
}

func rowsFor(cfg TreeConfig) (leafRow, branchRow, error) {
	rows := layoutRows()
	li := slices.IndexFunc(rows.leaf[:], func(r leafRow) bool { return r.pub == cfg.Leaf })
	if li < 0 {
		return leafRow{}, branchRow{}, fmt.Errorf("pando: unknown leaf layout %d", cfg.Leaf)
	}
	bi := slices.IndexFunc(rows.branch[:], func(r branchRow) bool { return r.pub == cfg.Branch })
	if bi < 0 {
		return leafRow{}, branchRow{}, fmt.Errorf("pando: unknown branch layout %d", cfg.Branch)
	}
	return rows.leaf[li], rows.branch[bi], nil
}

func rowsOf(rec tree.RegRecord) (leafRow, branchRow, error) {
	rows := layoutRows()
	li := slices.IndexFunc(rows.leaf[:], func(r leafRow) bool { return r.impl.Type() == rec.LeafType })
	if li < 0 {
		return leafRow{}, branchRow{}, fmt.Errorf("%w: registry names unknown leaf layout %#x", tree.ErrCorrupt, rec.LeafType)
	}
	bi := slices.IndexFunc(rows.branch[:], func(r branchRow) bool { return r.impl.Type() == rec.BranchType })
	if bi < 0 {
		return leafRow{}, branchRow{}, fmt.Errorf("%w: registry names unknown branch layout %#x", tree.ErrCorrupt, rec.BranchType)
	}
	return rows.leaf[li], rows.branch[bi], nil
}

func (db *DB) serve(rec tree.RegRecord) (catEntry, error) {
	l, b, err := rowsOf(rec)
	if err != nil {
		return catEntry{}, err
	}
	cfg, err := db.geometryConfig(rec)
	if err != nil {
		return catEntry{}, err
	}
	if err := cfg.Validate(); err != nil {
		return catEntry{}, fmt.Errorf("%w: %v", tree.ErrCorrupt, err)
	}
	bb, _ := b.impl.(tree.BufferedBranch)
	return catEntry{rec: rec, cfg: cfg, leaf: l, branch: b, bb: bb}, nil
}

func (db *DB) serveRecord(raw []byte) (catEntry, tree.RegRecord, error) {
	rec, err := tree.DecodeRegRecord(raw)
	if err != nil {
		return catEntry{}, tree.RegRecord{}, err
	}
	ent, err := db.serve(rec)
	return ent, rec, err
}

func (db *DB) geometryConfig(rec tree.RegRecord) (node.Config, error) {
	if err := geometryDomainCheck(rec.NodeSizeExp); err != nil {
		return node.Config{}, fmt.Errorf("%w: %v", tree.ErrCorrupt, err)
	}
	return db.nodeConfig(rec), nil
}

func geometryDomainCheck(exp uint8) error {
	if exp > tree.MaxNodeSizeExp {
		return fmt.Errorf("node-size exponent %d beyond the structural cap %d", exp, tree.MaxNodeSizeExp)
	}
	return nil
}

func (db *DB) nodeConfig(rec tree.RegRecord) node.Config {
	cfg := node.Config{
		PageSize:     pager.UnitSize << rec.NodeSizeExp,
		GroupTarget:  int(rec.GroupTarget),
		SuffixWidth:  int(rec.SuffixWidth),
		LeafType:     rec.LeafType,
		BranchType:   rec.BranchType,
		Checksums:    db.p.Checksums(),
		Encrypted:    db.p.Encrypted(),
		BufferFence:  rec.Policy&tree.PolicyFence != 0,
		SpillDepth:   int(rec.SpillDepth),
		DrainFullest: rec.Policy&tree.PolicyDrainFullest != 0,
	}
	cfg.BufferReserve = uint16(cfg.PageSize * int(rec.BufferReservePercent()) / 100)
	if cfg.PageSize >= node.UnitSize && cfg.PageSize <= node.MaxPageSize {
		cfg.InlineT = node.DeriveInlineT(&cfg)
	}
	return cfg
}

func policyByte(cfg TreeConfig) (byte, error) {
	p, err := tree.ReservePolicy(cfg.BufferReservePercent)
	if err != nil {
		return 0, err
	}
	if cfg.BufferFence {
		p |= tree.PolicyFence
	}
	switch cfg.Drain {
	case DrainFull:
	case DrainFullest:
		p |= tree.PolicyDrainFullest
	default:
		return 0, fmt.Errorf("pando: unknown drain policy %d", cfg.Drain)
	}
	if (p != 0 || cfg.SidecarDepth != 0) && cfg.Branch != BranchBuffered {
		return 0, fmt.Errorf("pando: flush policy requires the buffered branch layout")
	}
	return p, nil
}

func (tx *Tx) resolve(name string) (catEntry, error) {
	raw, ok, err := tx.reg().Get(tx.keyBytes(name))
	if err != nil {
		return catEntry{}, err
	}
	if !ok {
		return catEntry{}, fmt.Errorf("%w: %q", ErrTreeNotFound, name)
	}
	ent, _, err := tx.db.serveRecord(raw)
	if err != nil {
		return catEntry{}, err
	}
	if !(tx.regReady && tx.regState.Dirty()) {
		tx.db.publishCatEntry(tx.seq, name, ent)
	}
	return ent, nil
}

func buildSeededCatalog(seq uint64, seeded []catNamedEntry) catalog {
	switch {
	case len(seeded) == 0:
		return catalog{seq: seq}
	case len(seeded) == 1:
		return catalog{seq: seq, has0: true, name0: seeded[0].name, ent0: seeded[0].ent}
	case len(seeded) <= 1+catMaxSliceEntries:
		return catalog{
			seq:     seq,
			has0:    true,
			name0:   seeded[0].name,
			ent0:    seeded[0].ent,
			entries: slices.Clone(seeded[1:]),
		}
	default:
		cat := catalog{seq: seq}
		cat.promoteWithBatch(seeded)
		return cat
	}
}

func (db *DB) verifyAndSeedRegistry(tx *Tx) error {
	var seeded []catNamedEntry
	err := walkRegistry(tx.reg(), nil, nil, func(name string, raw []byte) {
		if ent, _, serr := db.serveRecord(raw); serr == nil {
			seeded = append(seeded, catNamedEntry{name: name, ent: ent})
		}
	})
	if err != nil {
		return err
	}
	if len(seeded) > 0 {
		initCat := buildSeededCatalog(tx.seq, seeded)
		db.cat.CompareAndSwap(nil, &initCat)
	}
	return nil
}

// Trees returns all tree names in half-open [lo, hi) in ascending byte order
// as seen by tx (reflecting committed state plus tx's own uncommitted creates
// and drops). A nil lo is unbounded below and a nil hi is unbounded above —
// pass (nil, nil) to list every tree.
func (tx *Tx) Trees(lo, hi []byte) ([]string, error) {
	if tx == nil || tx.db == nil {
		panic(errReleasedTxMsg)
	}
	var names []string
	err := walkRegistry(tx.reg(), lo, hi, func(name string, _ []byte) {
		if tx.deferRegistry && tx.wasDropped(name) {
			return
		}
		names = append(names, name)
	})
	if err != nil {
		return nil, translateErr(err)
	}
	if tx.deferRegistry {
		for _, name := range tx.created {
			if (lo != nil && name < string(lo)) || (hi != nil && name >= string(hi)) {
				continue
			}
			if _, ok := tx.getOpen(name); !ok {
				continue
			}
			if !slices.Contains(names, name) {
				names = append(names, name)
			}
		}
		slices.Sort(names)
	}
	return names, nil
}

func walkRegistry(reg *tree.Tree, lo, hi []byte, f func(name string, raw []byte)) error {
	c := reg.Cursor()
	var prev []byte
	prevSet := false
	start := false
	if lo == nil {
		start = c.First()
	} else {
		start = c.SeekGE(lo)
	}
	for ok := start; ok; ok = c.Next() {
		k := c.Key()
		if prevSet && bytes.Compare(k, prev) <= 0 {
			return fmt.Errorf("%w: registry entries out of ascending byte order", tree.ErrCorrupt)
		}
		if hi != nil && bytes.Compare(k, hi) >= 0 {
			break
		}
		prev = append(prev[:0], k...)
		prevSet = true
		raw, err := c.Value()
		if err != nil {
			return err
		}
		f(string(k), raw)
	}
	return c.Err()
}
