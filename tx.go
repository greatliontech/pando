package pando

import (
	"errors"
	"fmt"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/tree"
)

// ErrTreeNotFound reports an open of a tree the registry does not hold.
var ErrTreeNotFound = errors.New("pando: tree not found")

// ErrTreeExists reports a create of a name the registry already holds.
var ErrTreeExists = errors.New("pando: tree already exists")

// ErrReadOnly reports a mutation through a read-only transaction.
var ErrReadOnly = errors.New("pando: read-only transaction")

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
}

// Tx is one transaction: read-only over a pinned snapshot (View) or the
// write path's serialized batch state (Update). Not safe for concurrent
// use.
type Tx struct {
	db   *DB
	r    tree.PageReader
	w    tree.PageWriter // nil in views
	reg  *tree.Tree
	open map[string]*Tree

	// poisoned makes the closure abort-only: a mutating operation failed
	// mid-flight and the batch holds half-applied state. The write path
	// rolls the closure back even if it swallowed the error — committing
	// the residue is never an option.
	poisoned error
}

// poison records a mutating-operation failure at the transaction level.
func (tx *Tx) poison(err error) error {
	if err != nil && tx.poisoned == nil {
		tx.poisoned = err
	}
	return err
}

// Tree is a handle on one named tree within a transaction.
type Tree struct {
	tx   *Tx
	name string
	rec  tree.RegRecord
	t    *tree.Tree
}

func layoutBytes(cfg TreeConfig) (byte, byte, error) {
	var lt, bt byte
	switch cfg.Leaf {
	case LeafInterleaved:
		lt = node.PageLeafInterleaved
	case LeafSegregated:
		lt = node.PageLeafSegregated
	default:
		return 0, 0, fmt.Errorf("pando: unknown leaf layout %d", cfg.Leaf)
	}
	switch cfg.Branch {
	case BranchPlain:
		bt = node.PageBranchPlain
	case BranchSegregated:
		bt = node.PageBranchSegBase
	default:
		return 0, 0, fmt.Errorf("pando: unknown branch layout %d", cfg.Branch)
	}
	return lt, bt, nil
}

func layoutsOf(rec tree.RegRecord) (tree.Leaf, tree.Branch, error) {
	var l tree.Leaf
	var b tree.Branch
	switch rec.LeafType {
	case node.PageLeafInterleaved:
		l = node.LeafInterleaved{}
	case node.PageLeafSegregated:
		l = node.LeafSegregated{}
	default:
		return nil, nil, fmt.Errorf("%w: registry names unknown leaf layout %#x", tree.ErrCorrupt, rec.LeafType)
	}
	switch rec.BranchType {
	case node.PageBranchPlain:
		b = node.BranchPlain{}
	case node.PageBranchSegBase:
		b = node.BranchSegregated{}
	default:
		return nil, nil, fmt.Errorf("%w: registry names unknown branch layout %#x", tree.ErrCorrupt, rec.BranchType)
	}
	return l, b, nil
}

func (tx *Tx) nodeConfig(rec tree.RegRecord) node.Config {
	return node.Config{
		PageSize:    tx.db.p.PageSize(),
		GroupTarget: int(rec.GroupTarget),
		SuffixWidth: int(rec.SuffixWidth),
		Checksums:   tx.db.p.Checksums(),
	}
}

// Tree opens an existing named tree.
func (tx *Tx) Tree(name string) (*Tree, error) {
	if h, ok := tx.open[name]; ok {
		return h, nil
	}
	raw, ok, err := tx.reg.Get([]byte(name))
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTreeNotFound, name)
	}
	rec, err := tree.DecodeRegRecord(raw)
	if err != nil {
		return nil, err
	}
	l, b, err := layoutsOf(rec)
	if err != nil {
		return nil, err
	}
	var t *tree.Tree
	if tx.w != nil {
		t = tree.NewWriter(tx.nodeConfig(rec), l, b, rec.Root, tx.w)
	} else {
		t = tree.NewReader(tx.nodeConfig(rec), l, b, rec.Root, tx.r)
	}
	h := &Tree{tx: tx, name: name, rec: rec, t: t}
	tx.open[name] = h
	return h, nil
}

// CreateTree creates a named tree with cfg. The creation is part of the
// transaction: it commits with the batch or rolls back with the
// closure.
func (tx *Tx) CreateTree(name string, cfg TreeConfig) (*Tree, error) {
	if tx.w == nil {
		return nil, ErrReadOnly
	}
	if _, ok, err := tx.reg.Get([]byte(name)); err != nil {
		return nil, err
	} else if ok {
		return nil, fmt.Errorf("%w: %q", ErrTreeExists, name)
	}
	if cfg.GroupTarget == 0 {
		cfg.GroupTarget = 16
	}
	lt, bt, err := layoutBytes(cfg)
	if err != nil {
		return nil, err
	}
	if cfg.SuffixWidth < 0 || cfg.SuffixWidth > 0xffff {
		return nil, fmt.Errorf("pando: suffix width %d outside [0, 65535]", cfg.SuffixWidth)
	}
	if cfg.GroupTarget < 1 || cfg.GroupTarget > 255 {
		return nil, fmt.Errorf("pando: group target %d outside [1, 255]", cfg.GroupTarget)
	}
	rec := tree.RegRecord{
		SuffixWidth: uint16(cfg.SuffixWidth),
		GroupTarget: uint8(cfg.GroupTarget),
		LeafType:    lt,
		BranchType:  bt,
	}
	nc := tx.nodeConfig(rec)
	if err := nc.Validate(); err != nil {
		return nil, err
	}
	if err := tx.reg.Put([]byte(name), tree.EncodeRegRecord(rec)); err != nil {
		return nil, tx.poison(err)
	}
	l, b, err := layoutsOf(rec)
	if err != nil {
		return nil, err
	}
	h := &Tree{tx: tx, name: name, rec: rec, t: tree.NewWriter(nc, l, b, 0, tx.w)}
	tx.open[name] = h
	return h, nil
}

// Get returns the value under key, borrowed: valid until the
// transaction's closure returns. ok is false when absent.
func (t *Tree) Get(key []byte) (val []byte, ok bool, err error) {
	return t.t.Get(key)
}

// Put stores val under key, replacing any existing value.
func (t *Tree) Put(key, val []byte) error {
	if t.tx.w == nil {
		return ErrReadOnly
	}
	return t.tx.poison(t.t.Put(key, val))
}

// Delete removes key's entry; ok reports whether it existed.
func (t *Tree) Delete(key []byte) (bool, error) {
	if t.tx.w == nil {
		return false, ErrReadOnly
	}
	ok, err := t.t.Delete(key)
	return ok, t.tx.poison(err)
}

// txSnap is the transaction-level half of a savepoint: tree roots and
// the open set, restored when a closure fails (the pager rolls back the
// page-level half).
type txSnap struct {
	regRoot  node.PageID
	regDirty bool
	names    []string
	roots    []node.PageID
	dirty    []bool
}

func (tx *Tx) snap() txSnap {
	s := txSnap{regRoot: tx.reg.Root(), regDirty: tx.reg.Dirty()}
	for name, h := range tx.open {
		s.names = append(s.names, name)
		s.roots = append(s.roots, h.t.Root())
		s.dirty = append(s.dirty, h.t.Dirty())
	}
	return s
}

func (tx *Tx) restore(s txSnap) {
	tx.poisoned = nil // the poisoned state is being discarded
	tx.reg.SetRoot(s.regRoot, s.regDirty)
	kept := map[string]struct{}{}
	for i, name := range s.names {
		kept[name] = struct{}{}
		if h, ok := tx.open[name]; ok {
			h.t.SetRoot(s.roots[i], s.dirty[i])
		}
	}
	for name := range tx.open {
		if _, ok := kept[name]; !ok {
			delete(tx.open, name) // opened or created by the failed closure
		}
	}
}

// anyDirty reports whether the batch changed anything worth publishing.
func (tx *Tx) anyDirty() bool {
	if tx.reg.Dirty() {
		return true
	}
	for _, h := range tx.open {
		if h.t.Dirty() {
			return true
		}
	}
	return false
}

// flushRegistry writes every dirty tree's root into the registry — the
// step that makes the batch's root swap cover all its trees. An error
// fails the whole batch: publishing a root swap that misses a tree
// would break commit atomicity.
func (tx *Tx) flushRegistry() error {
	for name, h := range tx.open {
		if !h.t.Dirty() {
			continue
		}
		rec := h.rec
		rec.Root = h.t.Root()
		if err := tx.reg.Put([]byte(name), tree.EncodeRegRecord(rec)); err != nil {
			return fmt.Errorf("pando: registry flush: %w", err)
		}
	}
	return nil
}
