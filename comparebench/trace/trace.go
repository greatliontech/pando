// Package trace generates the synthetic protodb-shaped workload the
// comparison suite consumes — a stand-in matched to protodb's
// substrate contracts (kv-contract.md, consensus-contract.md,
// mvcc.md; coordinates in docs/issues/pebble-comparison.md) until
// protodb's kv-seam recording wrapper produces real traces (re-run
// against those when they exist).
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
	IndexVal    int // index entry payload size
	// WithChg adds one change-feed entry per document write, keyed by
	// ASCENDING HLC (plain big-endian, unlike the version suffixes)
	// so changed-since-T is a forward scan from T. Off by default: it
	// grows per-batch logical bytes, so runs with and without it are
	// not write-amp-comparable.
	WithChg bool
}

// Default is the modeled distribution set. LogicalKeys is sized so a
// standard run revisits keys heavily: version-append adjacency — the
// charter's discriminating premise — is exercised, not just insert.
func Default() Config {
	return Config{
		Seed:        0xBEEF,
		LogicalKeys: 50000,
		BatchOps:    16,
		DocMin:      256,
		DocMax:      2048,
		IndexPerDoc: 2,
		IndexVal:    24,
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

	Batches      uint64
	Writes       uint64
	RepeatWrites uint64
}

// New returns a generator over cfg.
func New(cfg Config) *Gen {
	if cfg.LogicalKeys <= 0 || cfg.DocMax < cfg.DocMin {
		panic("trace: invalid config")
	}
	return &Gen{
		cfg:     cfg,
		rng:     rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9E37)),
		hlc:     uint64(1) << 40,
		touched: make([]bool, cfg.LogicalKeys),
	}
}

// Next produces the next apply batch. One hlc tick per batch: every
// versioned op in the batch carries the batch's commit TS.
func (g *Gen) Next() Batch {
	g.Batches++
	g.hlc++
	ts := g.hlc
	ops := make([]Op, 0, g.cfg.BatchOps*(2+g.cfg.IndexPerDoc)+1)
	for i := 0; i < g.cfg.BatchOps; i++ {
		logical := g.rng.Uint32N(uint32(g.cfg.LogicalKeys))
		g.Writes++
		if g.touched[logical] {
			g.RepeatWrites++
		}
		g.touched[logical] = true
		val := make([]byte, g.cfg.DocMin+g.rng.IntN(g.cfg.DocMax-g.cfg.DocMin+1))
		for j := 0; j+8 <= len(val); j += 8 {
			binary.LittleEndian.PutUint64(val[j:], g.rng.Uint64())
		}
		ops = append(ops, Op{KS: KSData, Logical: fmt.Appendf(nil, "%08x", logical), TS: ts, Val: val})
		if g.cfg.WithChg {
			// Key body mirrors protodb's chg layout: a 12-byte
			// commit-HLC field (8-byte wall here, 4-byte logical
			// zeroed — the trace clock is one counter) plus a 4-byte
			// disambiguator standing in for their seq (the doc id:
			// entries within one batch share the commit TS, so they
			// order by doc id rather than write order, and a doc
			// written twice in one batch collapses its entry —
			// ~0.24% of batches at the default shape). The value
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
		for x := 0; x < g.cfg.IndexPerDoc; x++ {
			// Scatter by term-hash: index locality must not mirror
			// document locality. (logical, x) hash jointly — a `+x`
			// folded before a >>24 loses x almost always, and with one
			// commit TS per batch the entries would collapse to one
			// key: phantom logical bytes, half the index keyspace.
			h := (uint64(logical)*0x9E3779B97F4A7C15 ^ (uint64(x)+1)*0xBF58476D1CE4E5B9) >> 24
			iv := make([]byte, g.cfg.IndexVal)
			binary.LittleEndian.PutUint64(iv, g.rng.Uint64())
			ops = append(ops, Op{KS: KSIndex, Logical: fmt.Appendf(nil, "%010x", h), TS: ts, Val: iv})
		}
	}
	// lastApplied rides every batch (protodb: one kv batch per applied
	// entry, lastApplied included) — an overwrite-hot fixed key.
	la := fmt.Appendf(nil, "%016x", g.Batches)
	ops = append(ops, Op{KS: KSMeta, Logical: []byte("lastApplied"), Val: la})
	return Batch{Ops: ops}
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

// BulkGen streams the bulk-build corpus: strictly ascending keys
// (fixed-width hex logical, one inverted-HLC version each) with
// pooled rng payloads made per-pair-unique by an 8-byte counter
// stamp — generation must cost noise next to the build being
// measured, and repeated payload blocks would hand a compressing
// rival dictionary matches (the 1024-payload pool's repeat period,
// in pairs, exceeds any plausible compression block for every legal
// payload size). Both arms consume this same source. Payload must be
// at least 8 bytes for the stamp; callers enforce it up front.
type BulkGen struct {
	N       int
	Payload int
	Seed    uint64

	i    int
	hlc  uint64
	key  []byte
	pool [][]byte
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

// Next yields the next sorted pair; ok=false at the end. Returned
// slices are valid until the following call (Load's contract).
func (b *BulkGen) Next() (k, v []byte, ok bool) {
	if b.i >= b.N {
		return nil, nil, false
	}
	b.i++
	b.hlc++
	b.key = append(b.key[:0], "doc/"...)
	var hx [16]byte
	const digits = "0123456789abcdef"
	n := uint64(b.i)
	for d := 15; d >= 0; d-- {
		hx[d] = digits[n&0xf]
		n >>= 4
	}
	b.key = append(b.key, hx[:]...)
	var sfx [12]byte
	binary.BigEndian.PutUint64(sfx[:8], ^b.hlc)
	binary.BigEndian.PutUint32(sfx[8:], ^uint32(0))
	b.key = append(b.key, sfx[:]...)
	v = b.pool[b.i&1023]
	binary.LittleEndian.PutUint64(v, uint64(b.i)) // per-pair uniqueness stamp
	return b.key, v, true
}
