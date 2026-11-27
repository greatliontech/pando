package pando

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
	"github.com/greatliontech/pando/internal/tree"
)

// ErrTreeNotFound reports an open of a tree the registry does not hold.
const ErrTreeNotFound errSentinel = "pando: tree not found"

// ErrTreeExists reports a create of a name the registry already holds.
const ErrTreeExists errSentinel = "pando: tree already exists"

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
	// DrainFullest delivers only the fullest child band, keeping the
	// rest buffered.
	DrainFullest
)

// TreeConfig is a tree's per-creation configuration; the zero value is
// a plain byte-ordered tree with derived defaults.
type TreeConfig struct {
	// SuffixWidth declares a fixed-width trailing version suffix; byte
	// order over the whole key is version order. 0 = no suffix.
	SuffixWidth int
	// GroupTarget tunes the leaf restart-group size (default 16).
	GroupTarget int
	Leaf        LeafLayout
	Branch      BranchLayout

	// Flush policy — meaningful only with Branch: BranchBuffered.
	BufferFence  bool
	SidecarDepth uint8
	Drain        DrainPolicy

	// NodeSizeExp declares the tree's node size as
	// 4096 x 2^NodeSizeExp bytes (REQ-format-node-geometry), in 0..4
	// (4..64 KiB).
	NodeSizeExp uint8
}

// catEntry is one resolved registry entry: the record plus its bound
// layouts and node configuration, valid for one committed sequence.
type catEntry struct {
	rec    tree.RegRecord
	cfg    node.Config
	leaf   leafRow
	branch branchRow
	bb     tree.BufferedBranch
}

func (ent *catEntry) reader(t *tree.Tree, root node.UnitID, r tree.PageReader) {
	t.ResetReaderBound(ent.cfg, ent.leaf.impl, ent.branch.impl, ent.bb, root, r)
}

func (ent *catEntry) writer(t *tree.Tree, root node.UnitID, w tree.PageWriter, units *tree.UnitCounters) {
	t.ResetWriterBound(ent.cfg, ent.leaf.impl, ent.branch.impl, ent.bb, root, w, units)
}

// catalog caches resolved registry entries for one committed state,
// keyed by commit sequence, keeping the first entry inline so single-tree
// workloads pay neither map allocation nor hash probing.
type catalog struct {
	seq   uint64
	has0  bool
	name0 string
	ent0  catEntry
	m     map[string]catEntry
}

func (cat *catalog) lookup(name string) (catEntry, bool) {
	if cat.has0 && cat.name0 == name {
		return cat.ent0, true
	}
	if len(cat.m) > 0 {
		ent, ok := cat.m[name]
		return ent, ok
	}
	return catEntry{}, false
}

func (db *DB) publishCatEntry(seq uint64, name string, ent catEntry) {
	old := db.cat.Load()
	if old != nil && old.seq > seq {
		return
	}
	if old == nil || old.seq != seq || (!old.has0 && len(old.m) == 0) {
		db.cat.Store(&catalog{seq: seq, has0: true, name0: name, ent0: ent})
		return
	}
	if old.has0 && old.name0 == name {
		var m map[string]catEntry
		if len(old.m) > 0 {
			m = make(map[string]catEntry, len(old.m))
			for k, v := range old.m {
				m[k] = v
			}
		}
		db.cat.Store(&catalog{seq: seq, has0: true, name0: name, ent0: ent, m: m})
		return
	}
	capHint := max(8, len(old.m)+4)
	m := make(map[string]catEntry, capHint)
	for k, v := range old.m {
		m[k] = v
	}
	m[name] = ent
	db.cat.Store(&catalog{seq: seq, has0: old.has0, name0: old.name0, ent0: old.ent0, m: m})
}

func (db *DB) advanceCatalog(tx *Tx, newSeq uint64) {
	old := db.cat.Load()
	if old != nil && old.seq > newSeq {
		return
	}
	if tx.open0 != nil && len(tx.open) == 0 &&
		(old == nil || old.seq != tx.seq || (len(old.m) == 0 && (!old.has0 || old.name0 == tx.open0Name))) {
		ent := tx.open0.ent
		ent.rec.Root = tx.open0.t.Root()
		db.cat.Store(&catalog{seq: newSeq, has0: true, name0: tx.open0Name, ent0: ent})
		return
	}
	var next catalog
	next.seq = newSeq
	if old != nil && old.seq == tx.seq {
		next.has0, next.name0, next.ent0 = old.has0, old.name0, old.ent0
		if len(old.m) > 0 {
			next.m = make(map[string]catEntry, len(old.m)+len(tx.open))
			for k, v := range old.m {
				next.m[k] = v
			}
		}
	}
	put := func(name string, ent catEntry) {
		if !next.has0 || next.name0 == name {
			next.has0, next.name0, next.ent0 = true, name, ent
			return
		}
		if next.m == nil {
			next.m = make(map[string]catEntry, max(8, len(tx.open)+1))
		}
		next.m[name] = ent
	}
	if tx.open0 != nil {
		ent := tx.open0.ent
		ent.rec.Root = tx.open0.t.Root()
		put(tx.open0Name, ent)
	}
	for name, h := range tx.open {
		ent := h.ent
		ent.rec.Root = h.t.Root()
		put(name, ent)
	}
	if next.has0 || len(next.m) > 0 {
		db.cat.Store(&next)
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
// slice exists; layouts_test.go pins exact parity with node.LeafTypes()
// and node.BranchTypes().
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
	if cfg.PageSize >= node.UnitSize && cfg.PageSize <= node.MaxPageSize {
		cfg.InlineT = node.DeriveInlineT(&cfg)
	}
	return cfg
}

func policyByte(cfg TreeConfig) (byte, error) {
	var p byte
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
	if cat := tx.db.cat.Load(); cat != nil && cat.seq == tx.seq {
		if ent, ok := cat.lookup(name); ok {
			return ent, nil
		}
	}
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
	tx.db.publishCatEntry(tx.seq, name, ent)
	return ent, nil
}

// Trees enumerates, in byte order, the tree names in [lo, hi) from the
// transaction's own state (REQ-core-tree-enumeration).
func (tx *Tx) Trees(lo, hi []byte) ([]string, error) {
	var names []string
	err := walkRegistry(tx.reg(), lo, hi, func(name string) error {
		if tx.deferRegistry && tx.wasDropped(name) {
			return nil
		}
		names = append(names, name)
		return nil
	})
	if err != nil {
		return nil, err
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

func walkRegistry(reg *tree.Tree, lo, hi []byte, f func(name string) error) error {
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
		if _, err := c.Value(); err != nil {
			return err
		}
		if err := f(string(k)); err != nil {
			return err
		}
	}
	return c.Err()
}
