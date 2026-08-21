// Package trace generates the synthetic protodb-shaped workload the
// comparison suite consumes — a stand-in matched to protodb's
// substrate contracts (kv-contract.md, consensus-contract.md,
// mvcc.md; the corpus's unmodeled axes are named in
// comparebench/results/README.md) until protodb's kv-seam recording
// wrapper produces real traces (re-run against those when they
// exist).
//
// Shape modeled: writes arrive as raft-apply BATCHES, one atomic
// multi-keyspace batch per applied entry (data + index + opt-in chg +
// meta), and ONE commit HLC stamps every versioned write in a batch
// (kv-contract B2: the commit assigns one HLC to all of them).
// Ops are LOGICAL: keyspace + class-local logical key + commit TS +
// value. Each arm encodes them with its engine's production encoding
// (encode.go) and is charged the bytes its own encoding carries
// (kv-contract K2: protodb owns the encoding per engine) — the trace
// never bakes one engine's key bytes in. Values are rng-filled
// (incompressible): a compressing rival must not be handed
// artificially compressible bytes by the stand-in — both arms state
// their compression posture instead. Index keys scatter by a hash of
// (term, doc), not by doc id: a real inverted index does not share
// the document tree's locality. Logical-key access is uniform — the
// conservative stand-in; the real trace supplies the true skew.
package trace

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
)

// Keyspace classifies an op the way protodb's engine-interface does:
// versioned keyspaces carry the per-logical-key version dimension
// (kv-contract K2); plain keyspaces are byte-ordered point keys
// (K3). The chg keyspace orders by a big-endian HLC in the key BODY —
// byte order equals time order with no engine help.
type Keyspace uint8

const (
	KSData   Keyspace = iota // versioned documents
	KSIndex                  // versioned index entries
	KSMeta                   // plain engine metadata (lastApplied)
	KSChg                    // plain change feed, HLC-ordered key body
	KSIntent                 // plain write intents
	KSTxn                    // plain transaction records
)

// Versioned reports whether the keyspace carries the version
// dimension (an op in it must be encoded with its commit TS).
func (ks Keyspace) Versioned() bool { return ks == KSData || ks == KSIndex }

// Op is one logical write within a batch. Logical is the class-local
// key with no version suffix and no keyspace prefix — the arm's
// encoder adds whatever its engine's layout needs. TS is the batch's
// commit HLC for versioned keyspaces and 0 for plain ones. Delete
// marks a point delete (Val nil).
type Op struct {
	KS      Keyspace
	Logical []byte
	TS      uint64
	Val     []byte
	Delete  bool
}

// Batch is one raft-apply batch: atomic across keyspaces, one commit
// TS for every versioned op in it (each op carries it).
type Batch struct {
	Ops []Op
}

// Config shapes the generator. Use Default and override; the zero
// value is invalid (New panics on LogicalKeys == 0).
type Config struct {
	Seed        uint64
	LogicalKeys int // distinct logical document keys
	BatchOps    int // document writes per apply batch
	DocMin      int // document payload bounds (inclusive)
	DocMax      int
	IndexPerDoc int // index entries per document write
	IndexVal    int // index entry payload size (a COVERING index's blob; the contract default is EMPTY — bracket {0, 24} when gating on index volume, indexes.md "Value: empty by default; for covering indexes, value = concatenated covered fields")
	// WithChg adds one change-feed entry per document write, keyed by
	// ASCENDING HLC (plain big-endian, unlike the version suffixes)
	// so changed-since-T is a forward scan from T. Off by default: it
	// grows per-batch logical bytes, so runs with and without it are
	// not write-amp-comparable.
	WithChg bool
	// TxnFrac routes this share of doc writes through the replicated
	// intent tail (mvcc.md §Intents): the
	// write's batch carries an intent-set (plain intent/ key, value =
	// envelope header + doc payload); ResolveDelay batches later the
	// commit resolves it — version write + index entries (+ chg) at
	// the RESOLVE batch's commit TS, intent delete (deferred while a
	// newer intent on the same logical key is still pending), and,
	// at a txn's LAST write, its txn-record set — cleaned another
	// ResolveDelay later. 0 = every write is the direct tail. Runs
	// with different TxnFrac are not write-amp-comparable.
	TxnFrac float64
	// ResolveDelay is the batch distance from intent-set to resolve
	// (and resolve to txn-record cleanup). Default() carries 1.
	ResolveDelay int
	// TxnWrites groups this many consecutive intent writes into one
	// transaction (one txn record per group, set at the last write's
	// resolve). 1 = one txn per write, the maximal txn-record churn;
	// protodb transactions span many writes, so this knob brackets a
	// modeling choice the txn-record churn is sensitive to.
	// Default() carries 1.
	TxnWrites int
	// IndexChurn is the per-index-slot probability that a REPEAT doc
	// write changed that indexed value. protodb's index maintenance
	// is diff-based (indexes.md: update [a,b,c]->[a,b,d] deletes c's
	// entry, inserts d's, keeps a and b): an unchanged entry writes
	// NOTHING, a changed one writes an MVCC tombstone version under
	// the old index key plus an insert under the new one. Churn is
	// workload-dependent with no contract constant, so this is a
	// BRACKET knob like TxnFrac — runs with different IndexChurn are
	// not index-volume-comparable. Default() carries 0.5 (matches the
	// retired same-key-re-insert stream's op COUNT in expectation
	// while carrying the honest tombstone+new-key shape). A doc's first
	// write always inserts all its slots at generation 0.
	IndexChurn float64
}

// Default is the modeled distribution set. LogicalKeys is sized so a
// standard run revisits keys heavily: version-append adjacency — the
// write shape that most discriminates the arms — is exercised, not
// just insert.
func Default() Config {
	return Config{
		Seed:         0xBEEF,
		LogicalKeys:  50000,
		BatchOps:     16,
		DocMin:       256,
		DocMax:       2048,
		IndexPerDoc:  2,
		IndexVal:     24,
		ResolveDelay: 1,
		TxnWrites:    1,
		IndexChurn:   0.5,
	}
}

// Gen streams batches deterministically. Each Next allocates fresh
// memory; the caller owns the returned batch indefinitely. HLC
// exposes the generator's clock so a read phase can pick a
// changed-since horizon that exists in the data. The arm accounts
// logical bytes itself at encode time (per-arm encoding, per-arm
// denominator); Writes and RepeatWrites let a run report its
// version-append fraction.
type Gen struct {
	cfg     Config
	rng     *rand.Rand
	hlc     uint64
	touched []bool
	// idxGen is each (logical, slot)'s current value generation: the
	// diff-based index model's state — churn tombstones the old
	// generation's key and inserts under the next.
	idxGen  []uint32
	pending []pendingTxn
	// liveIntents counts pending (unresolved) intents per logical
	// key: a resolve emits the intent point-delete only when it is
	// the LAST pending intent on that key — an earlier resolve must
	// not destroy a newer txn's live envelope (reachable whenever
	// two in-flight intents overlap: same batch, or any
	// ResolveDelay > 1 window).
	liveIntents map[uint32]int
	// curTxnID/curTxnLeft group consecutive intent writes into
	// TxnWrites-sized transactions.
	curTxnID   []byte
	curTxnLeft int

	Batches      uint64
	Writes       uint64
	RepeatWrites uint64
	// DocWrites counts doc writes INITIATED (direct or intent-set);
	// Writes counts committed versions (direct + resolves), so an
	// intent write appears in Writes only once its resolve lands.
	DocWrites uint64
	// IntentWrites counts doc writes routed through the intent tail.
	IntentWrites uint64
	// TxnRecords counts txn-record sets (one per completed group).
	TxnRecords uint64
}

// pendingTxn is an intent awaiting its resolve batch (stage
// resolve), then a txn record awaiting cleanup (stage txnGC).
type pendingTxn struct {
	due     uint64
	stage   uint8 // 0 = resolve, 1 = txnGC
	logical uint32
	val     []byte // doc payload (stage resolve)
	txnID   []byte
	// lastOfTxn marks the group's final write: its resolve carries
	// the txn-record set and queues the record's cleanup.
	lastOfTxn bool
}

// New returns a generator over cfg.
func New(cfg Config) *Gen {
	if cfg.LogicalKeys <= 0 || cfg.DocMax < cfg.DocMin {
		panic("trace: invalid config")
	}
	if cfg.TxnFrac < 0 || cfg.TxnFrac > 1 {
		panic("trace: TxnFrac must be in [0, 1]")
	}
	if cfg.IndexChurn < 0 || cfg.IndexChurn > 1 {
		panic("trace: IndexChurn out of [0, 1]: a wrong probability runs a wrong workload under a config echo that looks valid")
	}
	if cfg.IndexVal != 0 && cfg.IndexVal < 8 {
		panic("trace: IndexVal must be 0 (the contract's empty non-covering value) or >= 8 (the uniqueness stamp needs 8 bytes; 1..7 would additionally make live entries collide with the tombstone sentinel)")
	}
	// No silent defaulting: a zero or negative value would run a
	// wrong workload under a config echo that looks valid (negative
	// TxnWrites never completes a group — zero txn records; negative
	// ResolveDelay wraps due past uint64 — every envelope leaks).
	// Default() carries the 1s; New refuses anything below.
	if cfg.ResolveDelay < 1 {
		panic("trace: ResolveDelay must be >= 1 (Default carries 1)")
	}
	if cfg.TxnWrites < 1 {
		panic("trace: TxnWrites must be >= 1 (Default carries 1)")
	}
	return &Gen{
		cfg:         cfg,
		rng:         rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9E37)),
		hlc:         uint64(1) << 40,
		touched:     make([]bool, cfg.LogicalKeys),
		idxGen:      make([]uint32, cfg.LogicalKeys*cfg.IndexPerDoc),
		liveIntents: make(map[uint32]int),
	}
}

// Next produces the next apply batch. One hlc tick per batch: every
// versioned op in the batch carries the batch's commit TS. A batch
// carries, in order: the txn stages that fall due this batch
// (resolves — committed doc form + intent delete + txn record — then
// txn-record cleanups), then the batch's new doc writes (direct, or
// intent-set with the resolve queued), then lastApplied.
func (g *Gen) Next() Batch {
	g.Batches++
	g.hlc++
	ts := g.hlc
	ops := make([]Op, 0, g.cfg.BatchOps*(6+g.cfg.IndexPerDoc)+1)

	// emitDoc appends the COMMITTED form of one doc write at this
	// batch's TS: the data version, the chg entry, the index entries.
	// Both the direct tail and a resolve go through it, so the
	// version-write counters mean the same thing on every path.
	emitDoc := func(logical uint32, val []byte) {
		g.Writes++
		repeat := g.touched[logical]
		if repeat {
			g.RepeatWrites++
		}
		g.touched[logical] = true
		ops = append(ops, Op{KS: KSData, Logical: fmt.Appendf(nil, "%08x", logical), TS: ts, Val: val})
		if g.cfg.WithChg {
			// Key body mirrors protodb's chg layout: a 12-byte
			// commit-HLC field (8-byte wall here, 4-byte logical
			// zeroed — the trace clock is one counter) plus a 4-byte
			// disambiguator standing in for their seq (the doc id:
			// entries within one batch share the commit TS, so they
			// order by doc id rather than write order, and two
			// commits of one key in one batch collapse their entry —
			// a direct write can also share a batch and TS with an
			// intent's resolve of the same key, so the collision
			// window grows with TxnFrac; rare either way at the
			// default shape). The value
			// carries the {coll_id, pk, op}-class payload (~20B) — an
			// empty value would measure a degenerate densest-page
			// shape no rival feed can match.
			var ck [16]byte
			binary.BigEndian.PutUint64(ck[:], ts)
			binary.BigEndian.PutUint32(ck[8:], 0)
			binary.BigEndian.PutUint32(ck[12:], logical)
			cv := make([]byte, 20)
			binary.LittleEndian.PutUint64(cv, g.rng.Uint64())
			binary.LittleEndian.PutUint64(cv[8:], g.rng.Uint64())
			binary.LittleEndian.PutUint32(cv[16:], g.rng.Uint32())
			ops = append(ops, Op{KS: KSChg, Logical: append([]byte(nil), ck[:]...), Val: cv})
		}
		// Diff-based index maintenance (indexes.md): a first write
		// inserts every slot at generation 0; a repeat write churns
		// each slot with probability IndexChurn — an MVCC tombstone
		// version (the sentinel envelope) under the OLD live key,
		// then an insert under the next generation's key — and writes
		// nothing for unchanged slots. Two writes to one logical in
		// one batch can churn a slot twice at one commit TS — a
		// born-dead entry, the same same-key/same-batch collapse
		// class the chg comment above flags; ~4e-4 of index ops at
		// the default shape.
		for x := 0; x < g.cfg.IndexPerDoc; x++ {
			slot := int(logical)*g.cfg.IndexPerDoc + x
			if repeat {
				if g.rng.Float64() >= g.cfg.IndexChurn {
					continue // entry unchanged: diff maintenance writes nothing
				}
				old := IndexLogicalGen(logical, x, int(g.idxGen[slot]))
				ops = append(ops, Op{KS: KSIndex, Logical: old, TS: ts, Val: IndexTombstoneMarker})
				g.idxGen[slot]++
			}
			// The rng draw is consumed regardless of IndexVal: the
			// {0, 24} gate bracket isolates the value-byte term, and a
			// skipped draw at IndexVal=0 would fork the whole
			// downstream stream between the bracket's legs.
			stamp := g.rng.Uint64()
			var iv []byte
			if g.cfg.IndexVal > 0 {
				iv = make([]byte, g.cfg.IndexVal)
				binary.LittleEndian.PutUint64(iv, stamp)
			}
			ops = append(ops, Op{KS: KSIndex, Logical: IndexLogicalGen(logical, x, int(g.idxGen[slot])), TS: ts, Val: iv})
		}
	}

	// Due txn stages. The in-place filter is safe: each scanned entry
	// appends at most one entry to rest (keep, or resolve→txnGC), so
	// the write index never passes the read index. Two in-flight
	// intents on one logical key model as intent overwrite at set
	// time; the DELETE is deferred to the last pending resolve
	// (liveIntents) — an earlier resolve must not destroy a newer
	// txn's live envelope. protodb's write-write conflict would
	// serialize the txns; the byte cost here is the same.
	rest := g.pending[:0]
	for _, p := range g.pending {
		if p.due != g.Batches {
			rest = append(rest, p)
			continue
		}
		switch p.stage {
		case 0: // resolve: committed form + (last) intent delete + txn record at group end
			emitDoc(p.logical, p.val)
			if g.liveIntents[p.logical]--; g.liveIntents[p.logical] == 0 {
				delete(g.liveIntents, p.logical)
				ops = append(ops, Op{KS: KSIntent, Logical: fmt.Appendf(nil, "%08x", p.logical), Delete: true})
			}
			if p.lastOfTxn {
				g.TxnRecords++
				tv := make([]byte, 48)
				binary.LittleEndian.PutUint64(tv, g.rng.Uint64())
				binary.LittleEndian.PutUint64(tv[8:], g.rng.Uint64())
				ops = append(ops, Op{KS: KSTxn, Logical: p.txnID, Val: tv})
				rest = append(rest, pendingTxn{due: g.Batches + uint64(g.cfg.ResolveDelay), stage: 1, txnID: p.txnID})
			}
		case 1: // txn-record cleanup
			ops = append(ops, Op{KS: KSTxn, Logical: p.txnID, Delete: true})
		}
	}
	g.pending = rest

	// New doc writes.
	for i := 0; i < g.cfg.BatchOps; i++ {
		g.DocWrites++
		logical := g.rng.Uint32N(uint32(g.cfg.LogicalKeys))
		val := make([]byte, g.cfg.DocMin+g.rng.IntN(g.cfg.DocMax-g.cfg.DocMin+1))
		for j := 0; j+8 <= len(val); j += 8 {
			binary.LittleEndian.PutUint64(val[j:], g.rng.Uint64())
		}
		if g.cfg.TxnFrac > 0 && g.rng.Float64() < g.cfg.TxnFrac {
			// The intent tail: an envelope modeling IntentValue's
			// byte cost — txn_id(16) ∥ seq(4) ∥ anchor_key (the
			// logical, per "every emitted intent carries it") ∥ 12B
			// standing in for the proto field/oneof framing — then
			// the doc payload. The real IntentValue nests a
			// DocumentFieldOp; this flat stand-in matches its size
			// class, not its structure. The commit resolves
			// ResolveDelay batches later.
			g.IntentWrites++
			if g.curTxnLeft == 0 {
				g.curTxnID = make([]byte, 16)
				binary.LittleEndian.PutUint64(g.curTxnID, g.rng.Uint64())
				binary.LittleEndian.PutUint64(g.curTxnID[8:], g.rng.Uint64())
				g.curTxnLeft = g.cfg.TxnWrites
			}
			g.curTxnLeft--
			logicalKey := fmt.Appendf(nil, "%08x", logical)
			env := make([]byte, 0, 32+len(logicalKey)+len(val))
			env = append(env, g.curTxnID...)
			env = binary.BigEndian.AppendUint32(env, uint32(g.cfg.TxnWrites-g.curTxnLeft))
			env = append(env, logicalKey...)
			env = append(env, make([]byte, 12)...)
			env = append(env, val...)
			ops = append(ops, Op{KS: KSIntent, Logical: logicalKey, Val: env})
			g.liveIntents[logical]++
			g.pending = append(g.pending, pendingTxn{
				due: g.Batches + uint64(g.cfg.ResolveDelay), stage: 0,
				logical: logical, val: val, txnID: g.curTxnID,
				lastOfTxn: g.curTxnLeft == 0,
			})
		} else {
			emitDoc(logical, val)
		}
	}

	// lastApplied rides every batch (protodb: one kv batch per applied
	// entry, lastApplied included) — an overwrite-hot fixed key.
	la := fmt.Appendf(nil, "%016x", g.Batches)
	ops = append(ops, Op{KS: KSMeta, Logical: []byte("lastApplied"), Val: la})
	return Batch{Ops: ops}
}

// IndexTombstoneMarker is the MVCC index tombstone envelope — one
// reserved sentinel byte, exactly protodb's (encoding.md: "tombstone
// value = single reserved sentinel byte"; engine-interface.md: MVCC
// deletes are tombstone-flagged Puts, never Batch.Delete). The ONE
// home for the predicate: the generator emits through it and the
// arms' read funnels filter through IsIndexTombstone, so the two
// cannot drift.
var IndexTombstoneMarker = []byte{0x00}

// IsIndexTombstone reports whether an index version's value is the
// tombstone envelope.
func IsIndexTombstone(v []byte) bool { return len(v) == 1 && v[0] == 0x00 }

// VisibleEntry is the read funnels' visibility rule — the ONE home:
// protodb's reader skips index tombstones (indexes.md "skipping
// tombstones"); every other keyspace's newest version is visible.
// Both arms count scan entries through this predicate.
func VisibleEntry(ks Keyspace, v []byte) bool {
	return !(ks == KSIndex && IsIndexTombstone(v))
}

// IndexLogicalGen derives the index keyspace's class-local logical
// key for a document's x-th index entry at value-generation gen —
// THE single home of the derivation: the generator writes through it
// and the arms' read probes reach it via LiveIndexKey, so the two
// cannot drift (a drifted probe would be common-mode across arms and
// invisible to the cross-arm fingerprints, which compare arms, not
// probes-to-corpus). Scatter by joint (logical, x, gen) hash: index
// locality must not mirror document locality, gen models the indexed
// VALUE changing on churn (the new value lands elsewhere in the
// keyspace), and folding the terms before the >>24 would lose them
// almost always.
func IndexLogicalGen(logical uint32, x, gen int) []byte {
	h := (uint64(logical)*0x9E3779B97F4A7C15 ^ (uint64(x)+1)*0xBF58476D1CE4E5B9 ^ (uint64(gen)+1)*0x94D049BB133111EB) >> 24
	return fmt.Appendf(nil, "%010x", h)
}

// Read-probe derivations — THE single home (the two arms call these,
// so their probe streams cannot drift apart; a drifted probe would be
// common-mode across arms and invisible to the cross-arm
// fingerprints). ScanDoc picks the r-th probed document; ScanProbe
// and PointProbe render the doc-keyspace logical keys the scan and
// point classes target.
func (g *Gen) ScanDoc(r int) uint32 {
	return uint32(r) * 2654435761 % uint32(g.cfg.LogicalKeys)
}

func (g *Gen) ScanProbe(r int) []byte {
	return fmt.Appendf(nil, "%08x", g.ScanDoc(r))
}

func (g *Gen) PointProbe(r int) []byte {
	return fmt.Appendf(nil, "%08x", uint32(r)*2246822519%uint32(g.cfg.LogicalKeys))
}

// IndexProbe is the index-scan class's probe: the CURRENT index key
// of the r-th probed document's first slot. read_ts=past callers
// note: churn mints keys through the run, so a live key may have no
// version at an old horizon — the past index-scan measures a
// skip-heavy walk over a partially-unborn keyspace (a stated
// property of the class, common-mode across arms).
func (g *Gen) IndexProbe(r int) []byte {
	return g.LiveIndexKey(g.ScanDoc(r), 0)
}

// LiveIndexKey is the CURRENT index key for a document's x-th slot —
// what a read probe must target after churn has moved the entry
// through generations. Valid once the write phase is done (the read
// phases run after it).
func (g *Gen) LiveIndexKey(logical uint32, x int) []byte {
	return IndexLogicalGen(logical, x, int(g.idxGen[int(logical)*g.cfg.IndexPerDoc+x]))
}

// HLC is the generator's current clock value.
func (g *Gen) HLC() uint64 { return g.hlc }

// ChgHorizon builds the class-local chg key-body prefix (through the
// 12-byte HLC field) for a given horizon — the changed-since-T seek
// target. Arms encode it like any chg logical key.
func ChgHorizon(hlc uint64) []byte {
	var ck [12]byte
	binary.BigEndian.PutUint64(ck[:], hlc)
	return append([]byte(nil), ck[:]...)
}

// BulkGen streams the bulk-build corpus as LOGICAL pairs — strictly
// ascending fixed-width hex logicals, one commit TS each — that each
// arm encodes with its engine's production encoding (kv-contract K2,
// exactly like the batch trace). Payloads are pooled rng bytes made
// per-pair-unique by an 8-byte counter stamp: generation must cost
// noise next to the build being measured, and repeated payload
// blocks would hand a compressing rival dictionary matches (the
// 1024-payload pool's repeat period, in pairs, exceeds any plausible
// compression block for every legal payload size). Both arms consume
// this same source. Payload must be at least 8 bytes for the stamp;
// callers enforce it up front.
type BulkGen struct {
	N       int
	Payload int
	Seed    uint64

	i       int
	hlc     uint64
	logical []byte
	pool    [][]byte
}

// NewBulk returns the shared bulk corpus source.
func NewBulk(n, payload int, seed uint64) *BulkGen {
	rng := rand.New(rand.NewPCG(seed, seed^0xB01D))
	const poolN = 1024
	pool := make([][]byte, poolN)
	for i := range pool {
		p := make([]byte, payload)
		for j := 0; j+8 <= len(p); j += 8 {
			binary.LittleEndian.PutUint64(p[j:], rng.Uint64())
		}
		pool[i] = p
	}
	return &BulkGen{N: n, Payload: payload, Seed: seed, hlc: uint64(1) << 40, pool: pool}
}

// Next yields the next logical pair; ok=false at the end. The
// returned slices are valid until the following call (the loader
// contract on both arms); the caller encodes with its arm's encoder
// (PandoKey/PebbleKey over a KSData op at ts).
func (b *BulkGen) Next() (logical []byte, ts uint64, v []byte, ok bool) {
	if b.i >= b.N {
		return nil, 0, nil, false
	}
	b.i++
	b.hlc++
	var hx [16]byte
	const digits = "0123456789abcdef"
	n := uint64(b.i)
	for d := 15; d >= 0; d-- {
		hx[d] = digits[n&0xf]
		n >>= 4
	}
	b.logical = append(b.logical[:0], hx[:]...)
	v = b.pool[b.i&1023]
	binary.LittleEndian.PutUint64(v, uint64(b.i)) // per-pair uniqueness stamp
	return b.logical, b.hlc, v, true
}
