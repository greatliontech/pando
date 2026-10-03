package pando

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/tree"
)

// ErrTreeNotFound reports an open of a tree the registry does not hold.
var ErrTreeNotFound = errors.New("pando: tree not found")

// ErrTreeExists reports a create of a name the registry already holds.
var ErrTreeExists = errors.New("pando: tree already exists")

// ErrReadOnly reports a mutation through a read-only transaction.
var ErrReadOnly = errors.New("pando: read-only transaction")

// ErrReservedName refuses a tree name carrying the byte 0x00: such
// names are the engine's own (REQ-core-reserved-names) — a consumer
// can neither create nor open one, and enumeration omits them.
var ErrReservedName = errors.New("pando: tree name carries the reserved byte 0x00")

// reservedName reports whether name is in the engine's reserved form:
// any name carrying the byte 0x00.
func reservedName(name string) bool { return strings.IndexByte(name, 0) >= 0 }

// ErrUnsorted reports a bulk-load source that yielded a key not
// strictly above its predecessor.
var ErrUnsorted = tree.ErrUnsorted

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
	// (B-epsilon): writes enter interior buffers and cascade down in
	// batches, absorbing scattered small-write fan-out; reads and
	// scans merge the buffers transparently. Burst-local workloads
	// measured net-negative under buffering — prefer BranchSegregated
	// there; an unbuffered tree pays nothing for this option existing.
	// Reads pay the merge over the buffers: seeks and reverse steps
	// measured moderately more expensive than the plain tree even
	// with the cursor's lazy descent — buffering earns its keep on
	// write-heavy keyspaces whose read path tolerates that premium.
	BranchBuffered
)

// TreeConfig is a tree's per-creation configuration; the zero value is
// a plain byte-ordered tree with derived defaults. It is also the
// engine's default recommendation: measured cheapest for the
// version-suffixed MVCC profile (apply and newest-first reads), and
// the design default for read-dominated DNS serving, whose burst-local
// writes measured net-negative under buffering — the buffered variants
// are per-keyspace opt-ins.
type TreeConfig struct {
	// SuffixWidth declares a fixed-width trailing version suffix; byte
	// order over the whole key is version order. 0 = no suffix.
	SuffixWidth int
	// GroupTarget tunes the leaf restart-group size (default 16).
	GroupTarget int
	Leaf        LeafLayout
	Branch      BranchLayout

	// Flush policy — meaningful only with Branch: BranchBuffered (any
	// other branch layout refuses these at CreateTree). The zero
	// values are the original behavior: unfenced buffers, no sidecar,
	// full drains.

	// BufferFence puts the key-prefix fence band on buffered pages:
	// out-of-band point reads skip the message run (~8x cheaper miss)
	// for a small per-append cost.
	BufferFence bool
	// SidecarDepth lets full in-page message runs spill into a CHAIN
	// of up to this many sidecar overflow pages before a drain is
	// forced — deeper buffering per node (each chain page multiplies
	// the node's capacity) at the cost of up to depth extra page
	// reads on buffered lookups. 0 = no sidecar; 1 = the single
	// sidecar. The type IS the bound: the registry record stores one
	// byte, so an out-of-range depth is unrepresentable rather than
	// checked.
	SidecarDepth uint8
	// Drain selects the drain variant. With SidecarDepth set, a
	// buffer whose chain is exhausted always drains in full — the
	// collected content spans many windows and a kept remainder
	// has one window to re-fit into — so DrainFullest then applies
	// only while a page is sidecar-free.
	Drain DrainPolicy

	// NodeSizeExp declares the tree's node size as
	// UnitSize x 2^NodeSizeExp bytes (REQ-format-node-geometry) — the
	// per-tree geometry axis. 0 = single-unit nodes, the default.
	// The node size is capped at 64 KiB (the in-node offset domain),
	// so the legal exponent range depends on the database's unit:
	// CreateTree refuses a size beyond the domain.
	NodeSizeExp uint8
}

// WindowPolicy selects the map-write window path (Options.Windows).
type WindowPolicy int

const (
	// WindowsAuto takes the window path except on a filesystem
	// detected to allocate copy-on-write.
	WindowsAuto WindowPolicy = iota
	// WindowsOff takes the slab path throughout.
	WindowsOff
	// WindowsOn takes the window path whatever the filesystem's
	// type, the caller guaranteeing the space or accepting a full
	// disk's fault.
	WindowsOn
)

// DrainPolicy selects how a full message buffer empties.
type DrainPolicy uint8

const (
	// DrainFull delivers the whole buffer to its children.
	DrainFull DrainPolicy = iota
	// DrainFullest delivers only the fullest child band, keeping the
	// rest buffered — smaller write bursts per drain, more drains.
	DrainFullest
)

// catEntry is one resolved registry entry: the record plus its bound
// layouts and node configuration, valid for one registry root.
type catEntry struct {
	rec    tree.RegRecord
	cfg    node.Config
	leaf   leafRow
	branch branchRow
}

// reader points t at the entry's tree rooted at root, read through r;
// writer at the same tree written through w, its allocations charged
// to units. The two sites that compose an entry's configuration and
// layouts into a tree.
func (ent *catEntry) reader(t *tree.Tree, root node.UnitID, r tree.PageReader) {
	t.ResetReader(ent.cfg, ent.leaf.impl, ent.branch.impl, root, r)
}

func (ent *catEntry) writer(t *tree.Tree, root node.UnitID, w tree.PageWriter, units *tree.UnitCounters) {
	t.ResetWriter(ent.cfg, ent.leaf.impl, ent.branch.impl, root, w, units)
}

// openHandle opens the transaction's handle on the entry's tree
// rooted at root and registers it under name: a writer charging the
// tree's own unit counters under an update, a reader over the view
// otherwise. The one site a handle is built at — the create, the
// resolve and the rollback rebuild all open through it.
func (tx *Tx) openHandle(name string, ent catEntry, root node.UnitID) *Tree {
	t := tx.allocTree()
	if tx.w != nil {
		ent.writer(t, root, tx.w, tx.db.treeUnitCounter(name))
	} else {
		ent.reader(t, root, tx.r)
	}
	h := tx.allocHandle()
	*h = Tree{tx: tx, name: name, rec: ent.rec, leaf: ent.leaf, branch: ent.branch, t: t}
	tx.open[name] = h
	return h
}

// catalog caches resolved registry entries for one committed state,
// keyed by the commit sequence — monotone and never reused, where a
// registry-root page id recurs now that reclamation reuses ids.
// Replaced wholesale (copy-on-write map); racing publishers lose
// nothing but repeated work.
type catalog struct {
	seq uint64
	m   map[string]catEntry
}

// Tx is one transaction: read-only over a pinned snapshot (View) or the
// write path's serialized batch state (Update). Not safe for concurrent
// use. Transactions, tree handles, and borrowed slices are all valid
// only until the closure returns — the state is pooled.
type Tx struct {
	db      *DB
	r       tree.PageReader
	w       tree.PageWriter // nil in views
	regRoot node.UnitID     // the registry root this transaction started from
	seq     uint64          // the commit sequence it started from (catalog key)
	reg     tree.Tree
	open    map[string]*Tree

	// freelists: handle and tree objects live across pool cycles so
	// their addresses stay stable while in use.
	freeT []*tree.Tree
	freeH []*Tree

	// poisoned makes the closure abort-only: a mutating operation failed
	// mid-flight and the batch holds half-applied state. The write path
	// rolls the closure back even if it swallowed the error — committing
	// the residue is never an option.
	poisoned error

	// scope is the declared write scope (nil = unscoped: the whole
	// database). A scoped transaction may read anything; writes to
	// trees outside the scope are refused with ErrOutOfScope. Applied
	// in a worker group (deferRegistry) its registry is a reader over
	// the committed root — creates and drops are recorded as intents
	// the batch leader replays serially; applied serially it writes
	// the registry as any update does.
	scope   map[string]bool
	dropped []string
	// skipped and skipFaults count what this transaction's lenient
	// drops left to the sweep — the units, and the faults — recorded
	// as the leak signal when the batch publishes, never for a
	// rolled-back closure (the closure snapshot carries them).
	skipped, skipFaults int
	created             []string
	// deferRegistry marks a worker-group transaction whose registry is
	// a reader: creates and drops become intents the leader replays.
	// Scope CHECKS apply wherever scope is set — serial scheduling
	// included; only the registry mode differs.
	deferRegistry bool
}

// ErrOutOfScope reports a write to a tree outside the update's
// declared scope.
var ErrOutOfScope = errors.New("pando: tree outside the update's declared write scope")

// writable is the one write gate every mutation entry point runs: nil
// on a writable transaction whose scope covers name (nil scope = the
// whole database), ErrReadOnly through a view, ErrOutOfScope (wrapped
// with the verb and name) for an out-of-scope write. The refusal
// construction lives in its own function so the happy path stays
// inlinable at the callers (budget-checked: the gate must not put a
// call on the value-mutation paths).
func (tx *Tx) writable(verb, name string) error {
	if tx.w != nil && (tx.scope == nil || tx.scope[name]) {
		return nil
	}
	return tx.writeRefusal(verb, name)
}

func (tx *Tx) writeRefusal(verb, name string) error {
	if tx.w == nil {
		return ErrReadOnly
	}
	return fmt.Errorf("%w: %s %q", ErrOutOfScope, verb, name)
}

// reset re-points the pooled transaction at a view or the write state.
func (tx *Tx) reset(db *DB, r tree.PageReader, w tree.PageWriter, regRoot node.UnitID, seq uint64) {
	tx.db, tx.r, tx.w, tx.regRoot, tx.seq = db, r, w, regRoot, seq
	// poisoned needs no clearing here: a closure that poisoned the
	// transaction is a failed closure, and its rollback (restore)
	// cleared the record. scope neither: the serial path sets it per
	// scoped update and clears it after the closure, and a group
	// transaction is built fresh (newGroupTx), never pooled or reset.
	// deferRegistry and the create intents are a group transaction's
	// alone, so they are never set on a transaction that is reset;
	// the drop list is appended on both paths.
	tx.dropped = tx.dropped[:0]
	tx.skipped, tx.skipFaults = 0, 0
	if tx.open == nil {
		tx.open = map[string]*Tree{}
	}
	db.resetRegistry(&tx.reg, regRoot, r, w)
}

// resetRegistry points t at the registry tree rooted at root: a
// writer through w when w is non-nil (charging the registry's own
// unit counters), else a reader over r. The one site that composes
// the registry's layouts, its node configuration from this
// database's pager, and its counters into a tree — every registry
// tree, a transaction's or the maintenance passes', is built here.
func (db *DB) resetRegistry(t *tree.Tree, root node.UnitID, r tree.PageReader, w tree.PageWriter) {
	regLeaf, regBranch := tree.RegistryLayouts()
	cfg := tree.RegistryConfig(db.p.UnitSize(), db.p.Checksums())
	if w != nil {
		t.ResetWriter(cfg, regLeaf, regBranch, root, w, &db.regUnits)
		return
	}
	t.ResetReader(cfg, regLeaf, regBranch, root, r)
}

// newGroupTx builds a worker group's transaction over the group's
// shard with no declared write scope yet — each closure sets exactly
// its own: trees write through the shard, the registry is a reader
// over the committed root, and registry mutations become intents for
// the leader. Built fresh per group, never pooled.
func newGroupTx(db *DB, rw tree.PageWriter, regRoot node.UnitID, seq uint64) *Tx {
	tx := &Tx{db: db, r: rw, w: rw, regRoot: regRoot, seq: seq, deferRegistry: true, open: map[string]*Tree{}}
	db.resetRegistry(&tx.reg, regRoot, rw, nil)
	return tx
}

// release returns the transaction's handles to the freelists and
// poisons the seams, so a retained *Tx or *Tree panics on its next use
// instead of silently aliasing a later transaction's state — in
// production until the pooled object is reissued to a later closure,
// which revives the stale reference along with it; under the race
// build nothing is reissued (REQ-batch-handle-lifetime). Handles and
// borrowed slices must not be retained past the closure.
func (tx *Tx) release() {
	tx.db, tx.r, tx.w = nil, nil, nil
	for name := range tx.open {
		tx.discard(name)
	}
}

// discard nils an open handle's pointers, so retained references panic
// instead of aliasing later state, and pools it — the race build keeps
// nothing, so the freelists stay empty and the allocators never reuse
// (REQ-batch-handle-lifetime); the one place the build decides.
func (tx *Tx) discard(name string) {
	h := tx.open[name]
	if !freshHandles {
		tx.freeT = append(tx.freeT, h.t)
		tx.freeH = append(tx.freeH, h)
	}
	h.t, h.tx = nil, nil
	delete(tx.open, name)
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

// poison records a mutating-operation failure at the transaction level.
func (tx *Tx) poison(err error) error {
	if err != nil && tx.poisoned == nil {
		tx.poisoned = err
	}
	return err
}

// Tree is a handle on one named tree within a transaction, valid only
// until the transaction's closure returns — the state is pooled.
type Tree struct {
	tx     *Tx
	name   string
	rec    tree.RegRecord
	leaf   leafRow // the rows the record resolved to: what Config reads back
	branch branchRow
	t      *tree.Tree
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
// the implementation that serves it; the byte a registry record
// persists is the implementation's own page type (Type()), never a
// second column that could disagree with it. Every direction —
// encoding a configuration, resolving a record, reading a record
// back as a configuration — is a lookup in the same row.
type layoutTable struct {
	leaf   [2]leafRow
	branch [3]branchRow
}

// layoutRows returns the table by value: a constant in all but name,
// held by no package-level variable — a package-level slice is
// writable state a test binary shares with every symbol it measures,
// and a mutation campaign cannot verify a package around one. (The
// package's error sentinels are variables too; they are never
// written, and the tooling treats them as such.)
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

// rowsFor resolves a configuration's layout names to their rows — the
// bytes the record persists and the implementations that serve them;
// an unknown name is the caller's error.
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

// rowsOf resolves a record's layout bytes to their rows — the
// implementations that serve the tree and the names a handle reads
// back; a byte naming no layout is a corrupt record.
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

// serve resolves a registry record into everything a tree needs to be
// served — its node configuration (the geometry's one derivation) and
// its layout rows — the one path the catalog, the rollback rebuild and
// the engine's record walks share.
func (db *DB) serve(rec tree.RegRecord) (catEntry, error) {
	cfg, err := db.geometryConfig(rec)
	if err != nil {
		return catEntry{}, err
	}
	l, b, err := rowsOf(rec)
	if err != nil {
		return catEntry{}, err
	}
	return catEntry{rec: rec, cfg: cfg, leaf: l, branch: b}, nil
}

// policyByte renders the flush-policy knobs into the registry record's
// policy bits, refusing them on non-buffered branch layouts.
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

// resolve looks a tree's registry entry up: catalog hit for this
// transaction's registry root, or a registry descent that then
// publishes the entry for later transactions at the same root.
func (tx *Tx) resolve(name string) (catEntry, error) {
	if cat := tx.db.cat.Load(); cat != nil && cat.seq == tx.seq {
		if ent, ok := cat.m[name]; ok {
			return ent, nil
		}
	}
	raw, ok, err := tx.reg.Get([]byte(name))
	if err != nil {
		return catEntry{}, err
	}
	if !ok {
		return catEntry{}, fmt.Errorf("%w: %q", ErrTreeNotFound, name)
	}
	rec, err := tree.DecodeRegRecord(raw)
	if err != nil {
		return catEntry{}, err
	}
	ent, err := tx.db.serve(rec)
	if err != nil {
		return catEntry{}, err
	}
	tx.db.publishCatEntry(tx.seq, name, ent)
	return ent, nil
}

// Trees enumerates, in byte order, the consumer-openable tree names in
// the range [lo, hi) — a nil lo starts at the first name, a nil hi runs
// to the last — from the same state the transaction's reads observe:
// the committed state it started from with its own creates and drops
// applied, on every transaction kind (REQ-core-tree-enumeration).
// Names in the engine's reserved form are omitted. The names are owned
// copies. The cost is proportional to the trees in range.
func (tx *Tx) Trees(lo, hi []byte) ([]string, error) { return tx.trees(lo, hi, false) }

// walkRegistry is the one walk over a registry tree: every record
// with a name in [lo, hi) — nil bounds open-ended — in byte order,
// its name handed to f as an owned string with its encoded value
// borrowed for the call. Every enumeration of the registry, a
// transaction's or the engine's, goes through it; what a caller makes
// of the value — nothing, for a name walk; a decode, routed as that
// caller's contract says, for a record walk — is the caller's.
func walkRegistry(reg *tree.Tree, lo, hi []byte, f func(name string, raw []byte) error) error {
	c := reg.Cursor()
	for ok := c.SeekGE(lo); ok; ok = c.Next() {
		k := c.Key()
		if hi != nil && bytes.Compare(k, hi) >= 0 {
			break
		}
		v, err := c.Value()
		if err != nil {
			return err
		}
		if err := f(string(k), v); err != nil {
			return err
		}
	}
	return c.Err()
}

// trees is Trees with the reserved names included when all is set —
// the maintenance loop's walk, which serves every tree the registry
// holds.
func (tx *Tx) trees(lo, hi []byte, all bool) ([]string, error) {
	var names []string
	err := walkRegistry(&tx.reg, lo, hi, func(name string, _ []byte) error {
		if !all && reservedName(name) {
			return nil
		}
		// A serial transaction's registry already reflects its drops
		// (and a drop's re-creation puts the key back); a deferred-
		// registry transaction reads the committed root and carries
		// its drops and creates as intents, applied here.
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
			if (lo != nil && name < string(lo)) || (hi != nil && name >= string(hi)) || (!all && reservedName(name)) {
				continue
			}
			if _, ok := tx.open[name]; !ok {
				continue // created, then dropped again in this transaction
			}
			if !slices.Contains(names, name) {
				names = append(names, name)
			}
		}
		slices.Sort(names)
	}
	return names, nil
}

// Tree opens an existing named tree. A name in the engine's reserved
// form is refused (REQ-core-reserved-names); the engine's own walks
// open through tree, which serves every registry entry.
func (tx *Tx) Tree(name string) (*Tree, error) {
	if reservedName(name) {
		return nil, fmt.Errorf("%w: %q", ErrReservedName, name)
	}
	return tx.tree(name)
}

// tree is Tree without the reserved-name gate: the open the
// maintenance loop's walks use, since a reserved-form tree is a tree
// like any other to the engine.
func (tx *Tx) tree(name string) (*Tree, error) {
	if _, ok := tx.open[name]; !ok && tx.wasDropped(name) {
		return nil, fmt.Errorf("%w: %q", ErrTreeNotFound, name)
	}
	if h, ok := tx.open[name]; ok {
		return h, nil
	}
	ent, err := tx.resolve(name)
	if err != nil {
		return nil, err
	}
	return tx.openHandle(name, ent, ent.rec.Root), nil
}

// CreateTree creates a named tree with cfg. The creation is part of the
// transaction: it commits with the batch or rolls back with the
// closure.
func (tx *Tx) CreateTree(name string, cfg TreeConfig) (*Tree, error) {
	if err := tx.writable("create", name); err != nil {
		return nil, err
	}
	if reservedName(name) {
		return nil, fmt.Errorf("%w: %q", ErrReservedName, name)
	}
	if _, open := tx.open[name]; open {
		return nil, fmt.Errorf("%w: %q", ErrTreeExists, name)
	}
	if _, ok, err := tx.reg.Get([]byte(name)); err != nil {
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
	if err := geometryDomainCheck(tx.db.p.UnitSize(), cfg.NodeSizeExp); err != nil {
		return nil, fmt.Errorf("pando: %v", err)
	}
	rec := tree.RegRecord{
		SuffixWidth: uint16(cfg.SuffixWidth),
		GroupTarget: uint8(cfg.GroupTarget),
		LeafType:    lrow.impl.Type(),
		BranchType:  brow.impl.Type(),
		Policy:      pol,
		SpillDepth:  cfg.SidecarDepth,
		NodeSizeExp: cfg.NodeSizeExp,
	}
	nc, err := tx.db.geometryConfig(rec)
	if err != nil {
		return nil, err
	}
	if err := nc.Validate(); err != nil {
		return nil, err
	}
	if !tx.deferRegistry {
		if err := tx.reg.Put([]byte(name), tree.EncodeRegRecord(rec)); err != nil {
			return nil, tx.poison(err)
		}
	} else {
		// The entry lands when the leader replays the intent (the open
		// handle carries the record; created is the unconditional list
		// — an empty created tree still registers). A same-batch
		// conflict on the name is impossible: closures naming one tree
		// share a group.
		tx.created = append(tx.created, name)
	}
	return tx.openHandle(name, catEntry{rec: rec, cfg: nc, leaf: lrow, branch: brow}, 0), nil
}

// DropTree removes the named tree in this transaction: its registry
// entry is deleted and every unit it reaches — interior, leaves, key
// and value extents — is retired in the same commit, by structural
// walk rather than per-key deletion. The walk re-verifies every
// frame it reads page names from: a frame rotted after its
// verification, a run a retirement cannot vouch for, or a run named
// twice refuses the drop with ErrCorrupt and retires nothing —
// DropTreeLenient drops such a tree. Open handles on the tree become
// invalid; the drop commits with the batch or rolls back with the
// closure.
func (tx *Tx) DropTree(name string) error {
	if err := tx.writable("drop", name); err != nil {
		return err
	}
	h, err := tx.Tree(name)
	if err != nil {
		return err
	}
	if err := h.t.Drop(); err != nil {
		return tx.poison(err)
	}
	if !tx.deferRegistry {
		if _, err := tx.reg.Delete([]byte(name)); err != nil {
			return tx.poison(err)
		}
	}
	// Recorded in both modes: the catalog cache is keyed by the
	// committed seq, so a same-transaction re-open by name must be
	// refused here, not answered from the cache.
	tx.dropped = append(tx.dropped, name)
	// The handle is dead: retained pointers panic deterministically
	// instead of resurrecting the tree through a stale root.
	tx.discard(name)
	return nil
}

// DropFault is one thing a lenient drop could not vouch for: a node
// or sidecar frame the walk's judge rejected or could not read (with
// everything beneath it), a page the walk accepted but could not
// parse (retired itself; what it named unreached), or an extent run
// a retirement refused.
type DropFault struct {
	Page  node.UnitID // the frame, or the run's head
	Units int         // units the fault names that went unretired: a frame's run, a run's length as its reference says it (a rotted reference counting as it reads); 0 for a parsed-but-malformed page, a frame reached twice, or a run of unknowable length
	Err   error       // the verdict, wrapping ErrCorrupt
}

// DropReport is what a lenient drop left to the sweep.
type DropReport struct {
	Faults       []DropFault
	SkippedUnits int // the sum of the faults' units — a signal, not a measure: the pages beneath a skipped frame are not counted, a rotted reference counts as it reads
}

// DropTreeLenient is DropTree for a tree the strict drop refuses: the
// registry entry is removed and everything the drop's judged walk
// vouches for is retired, each frame once, while whatever it cannot
// — a frame the judge rejects or the walk cannot read, with
// everything beneath it; an extent run a retirement refuses; a frame
// reached twice through a rotted pointer; the whole tree, when its
// root is refused; the walk's remainder, when the depth bound ends
// it, what it retired before the bound staying retired — is skipped
// and reported, never retired (a page
// the walk accepted but could not parse is retired itself, what the
// failed parse named reported). The skipped units are left to the
// leak-reclaim sweep, which reclaims them by complement once no
// acquirable state reaches the tree: the drop's faults are recorded
// against its commit as a leak signal — surfaced as
// Stats.SkippedUnits, arming the maintenance loop's sweep as the
// quarantine count does — once the drop's batch publishes, and the
// record clears only when a sweep completes over states none of
// which precedes the drop's commit (a pinned snapshot, or the anchor
// state before the next checkpoint in anchored sync, still reaches
// the tree; a sweep over such a state marks the skipped units
// reachable, or refuses with the fault where a frame rotted, and
// the signal stays armed) (REQ-reclaim-drop-lenient). A healthy tree
// reports no fault.
func (tx *Tx) DropTreeLenient(name string) (DropReport, error) {
	var rep DropReport
	if err := tx.writable("drop", name); err != nil {
		return rep, err
	}
	h, err := tx.Tree(name)
	if err != nil {
		return rep, err
	}
	err = h.t.DropLenient(func(id node.UnitID, units int, err error) {
		rep.Faults = append(rep.Faults, DropFault{Page: id, Units: units, Err: err})
		rep.SkippedUnits += units
	})
	if err != nil {
		return DropReport{}, tx.poison(err)
	}
	if !tx.deferRegistry {
		if _, err := tx.reg.Delete([]byte(name)); err != nil {
			return DropReport{}, tx.poison(err)
		}
	}
	tx.skipped += rep.SkippedUnits
	tx.skipFaults += len(rep.Faults)
	tx.dropped = append(tx.dropped, name)
	tx.discard(name)
	return rep, nil
}

// Config returns the tree's configuration as the registry persists it:
// the creation-normalized record — defaults filled at CreateTree, never
// a caller's zero values — so a consumer's declared shape and the
// tree's agree by check rather than by discipline
// (REQ-strat-registry-config). The layouts come from the rows the
// record resolved to when the handle was made.
func (t *Tree) Config() TreeConfig {
	cfg := TreeConfig{
		SuffixWidth:  int(t.rec.SuffixWidth),
		GroupTarget:  int(t.rec.GroupTarget),
		Leaf:         t.leaf.pub,
		Branch:       t.branch.pub,
		BufferFence:  t.rec.Policy&tree.PolicyFence != 0,
		SidecarDepth: t.rec.SpillDepth,
		NodeSizeExp:  t.rec.NodeSizeExp,
	}
	if t.rec.Policy&tree.PolicyDrainFullest != 0 {
		cfg.Drain = DrainFullest
	}
	return cfg
}

// Get returns the value under key, borrowed: valid until the
// transaction's closure returns or, in a write transaction, until the
// tree is next mutated — batch pages are rewritten in place. ok is
// false when absent.
func (t *Tree) Get(key []byte) (val []byte, ok bool, err error) {
	return t.t.Get(key)
}

// Put stores val under key, replacing any existing value.
func (t *Tree) Put(key, val []byte) error {
	if err := t.tx.writable("write", t.name); err != nil {
		return err
	}
	return t.tx.poison(t.t.Put(key, val))
}

// Load replaces the tree's contents with the pairs next yields, in
// strictly ascending key order — the bulk-load path for zone-transfer
// receive, backfill, and snapshot install: the tree is built bottom-up
// into fresh pages (through map-write windows where the platform
// offers them), denser and far cheaper than the same pairs put one by
// one, and any prior contents are dropped. key and val are valid only
// until the following call; ok=false ends the stream. An out-of-order
// key fails with ErrUnsorted, a source error is returned as is, and
// either leaves the transaction abort-only. Like every write, nothing
// is visible until the transaction commits.
func (t *Tree) Load(next func() (key, val []byte, ok bool, err error)) error {
	if err := t.tx.writable("write", t.name); err != nil {
		return err
	}
	return t.tx.poison(t.t.Load(next))
}

// DeleteRange removes every key k with lo <= k < hi — the structural
// range delete: subtrees strictly inside the range retire wholesale
// (zone purge, changelog pruning), only the boundary paths are
// rewritten, and work is proportional to the retired units plus the
// boundary entries. nil lo means from the start, nil hi through the
// end; an empty range is a no-op. Like every write, nothing is
// visible until the transaction commits.
func (t *Tree) DeleteRange(lo, hi []byte) error {
	if err := t.tx.writable("write", t.name); err != nil {
		return err
	}
	return t.tx.poison(t.t.DeleteRange(lo, hi))
}

// Delete removes key's entry; ok reports whether it existed.
func (t *Tree) Delete(key []byte) (bool, error) {
	if err := t.tx.writable("write", t.name); err != nil {
		return false, err
	}
	ok, err := t.t.Delete(key)
	return ok, t.tx.poison(err)
}

// txSnap is the transaction-level half of a savepoint: tree roots and
// the open set, restored when a closure fails (the pager rolls back the
// page-level half).
type txSnap struct {
	regRoot  node.UnitID
	regDirty bool
	names    []string
	roots    []node.UnitID
	dirty    []bool
	recs     []tree.RegRecord
	// The registry intent lists are closure-scoped state too: a failed
	// closure's drop or create must not survive its rollback into the
	// leader's replay.
	droppedLen int
	createdLen int
	// A failed closure's lenient drops arm nothing: the counts rewind
	// with the closure.
	skipped, skipFaults int
}

func (tx *Tx) snap() txSnap {
	s := txSnap{regRoot: tx.reg.Root(), regDirty: tx.reg.Dirty(),
		droppedLen: len(tx.dropped), createdLen: len(tx.created),
		skipped: tx.skipped, skipFaults: tx.skipFaults}
	for name, h := range tx.open {
		s.names = append(s.names, name)
		s.roots = append(s.roots, h.t.Root())
		s.dirty = append(s.dirty, h.t.Dirty())
		s.recs = append(s.recs, h.rec)
	}
	return s
}

func (tx *Tx) restore(s txSnap) {
	tx.poisoned = nil // the poisoned state is being discarded
	tx.reg.SetRoot(s.regRoot, s.regDirty)
	tx.created = tx.created[:s.createdLen]
	tx.skipped, tx.skipFaults = s.skipped, s.skipFaults
	// Names the failed closure dropped: DropTree destroyed their
	// handles at drop time (and a recreate may have replaced them with
	// a different-layout tree), so rolling the drop back means
	// rebuilding the handle from the snapshot's record — pointer
	// identity is unreliable under pooling, name membership is not.
	var reDropped map[string]struct{}
	if len(tx.dropped) > s.droppedLen {
		reDropped = map[string]struct{}{}
		for _, name := range tx.dropped[s.droppedLen:] {
			reDropped[name] = struct{}{}
		}
	}
	tx.dropped = tx.dropped[:s.droppedLen]
	kept := map[string]struct{}{}
	for i, name := range s.names {
		kept[name] = struct{}{}
		_, rd := reDropped[name]
		if h, ok := tx.open[name]; ok && !rd {
			h.t.SetRoot(s.roots[i], s.dirty[i])
			continue
		} else if ok {
			// Drop-then-recreate by the failed closure: the current
			// handle is a different tree; discard it.
			tx.discard(name)
		}
		if !rd {
			continue // only DropTree removes an open handle; recorded above
		}
		rec := s.recs[i]
		ent, err := tx.db.serve(rec)
		if err != nil {
			// Unreachable: the record was served when the handle was
			// first opened. Failing silently here would reproduce the
			// exact lost-write fault this rebuild exists to prevent.
			panic(fmt.Sprintf("pando: rollback cannot rebuild %q: %v", name, err))
		}
		tx.openHandle(name, ent, s.roots[i]).t.SetRoot(s.roots[i], s.dirty[i])
	}
	for name := range tx.open {
		if _, ok := kept[name]; !ok {
			// Opened or created by the failed closure.
			tx.discard(name)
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
// wasDropped reports a scoped drop intent for name in this
// transaction.
func (tx *Tx) wasDropped(name string) bool {
	for _, d := range tx.dropped {
		if d == name {
			return true
		}
	}
	return false
}

// foldInto replays a scoped group's registry intents into the batch
// leader's transaction: drops first, then every created or dirty
// tree's record. Names across groups are disjoint by the partition,
// so replay order across groups is immaterial.
func (tx *Tx) foldInto(leader *Tx) error {
	leader.skipped += tx.skipped
	leader.skipFaults += tx.skipFaults
	for _, name := range tx.dropped {
		if _, err := leader.reg.Delete([]byte(name)); err != nil {
			return fmt.Errorf("pando: registry fold: %w", err)
		}
	}
	for _, name := range tx.created {
		if h, ok := tx.open[name]; ok && !h.t.Dirty() {
			rec := h.rec
			rec.Root = h.t.Root()
			if err := leader.reg.Put([]byte(name), tree.EncodeRegRecord(rec)); err != nil {
				return fmt.Errorf("pando: registry fold: %w", err)
			}
		}
	}
	return tx.writeRoots(&leader.reg, "fold")
}

func (tx *Tx) flushRegistry() error {
	return tx.writeRoots(&tx.reg, "flush")
}

// writeRoots stamps every dirty open tree's root into reg — the one
// mechanism behind the serial flush and the parallel fold.
func (tx *Tx) writeRoots(reg *tree.Tree, what string) error {
	for name, h := range tx.open {
		if !h.t.Dirty() {
			continue
		}
		rec := h.rec
		rec.Root = h.t.Root()
		if err := reg.Put([]byte(name), tree.EncodeRegRecord(rec)); err != nil {
			return fmt.Errorf("pando: registry %s: %w", what, err)
		}
	}
	return nil
}

// Cursor iterates a tree in key order: First/Last/SeekGE/SeekLT
// position it, Next/Prev/NextLogical move it. Key and Value views are
// valid until the next positioning call; the cursor itself — like every
// handle — dies when the transaction's closure returns, and any
// mutation of the tree invalidates it.
type Cursor struct {
	c *tree.Cursor
}

// Cursor opens a cursor over the tree's current state.
func (t *Tree) Cursor() *Cursor { return &Cursor{c: t.t.Cursor()} }

// First positions at the smallest key.
func (c *Cursor) First() bool { return c.c.First() }

// Last positions at the greatest key.
func (c *Cursor) Last() bool { return c.c.Last() }

// SeekGE positions at the first entry with key >= probe.
func (c *Cursor) SeekGE(probe []byte) bool { return c.c.SeekGE(probe) }

// SeekLT positions at the last entry with key < probe — the strict
// predecessor. (The strict successor composes: SeekGE, then Next on an
// exact hit.)
func (c *Cursor) SeekLT(probe []byte) bool { return c.c.SeekLT(probe) }

// Next advances to the following entry.
func (c *Cursor) Next() bool { return c.c.Next() }

// Prev steps to the preceding entry.
func (c *Cursor) Prev() bool { return c.c.Prev() }

// NextLogical advances past the remaining versions of the current
// logical key (per the tree's declared suffix width), landing on the
// next logical key's first entry.
func (c *Cursor) NextLogical() bool { return c.c.NextLogical() }

// Valid reports whether the cursor stands on an entry; Err
// distinguishes failure from exhaustion.
func (c *Cursor) Valid() bool { return c.c.Valid() }

// Err returns the error that invalidated the cursor, if any.
func (c *Cursor) Err() error { return c.c.Err() }

// Key returns the current full key, valid until the next positioning
// call.
func (c *Cursor) Key() []byte { return c.c.Key() }

// Value returns the current value, borrowed from the snapshot.
func (c *Cursor) Value() ([]byte, error) { return c.c.Value() }

// PrefixEnd returns the smallest key greater than every key carrying
// prefix — the exclusive upper bound of a prefix scan. nil means no
// such key exists (the prefix is empty or all 0xFF): scan to the end.
func PrefixEnd(prefix []byte) []byte {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] != 0xff {
			end := append([]byte(nil), prefix[:i+1]...)
			end[i]++
			return end
		}
	}
	return nil
}
