// Package trace generates the synthetic protodb-shaped workload the
// comparison suite consumes — a stand-in matched to the distributions
// in docs/issues/pebble-comparison.md until protodb's kv-seam
// recording wrapper produces real traces (re-run against those when
// they exist).
//
// Shape modeled: writes arrive as raft-apply BATCHES, one atomic
// multi-tree batch per applied entry (data + index + opt-in chg +
// meta); keys are
// HLC-version-suffixed with the bare 12-byte inverted HLC, so a
// logical key's versions are byte-adjacent and new versions are
// inserts NEXT TO existing keys; values are small-to-medium documents
// plus tiny index entries. Payloads are rng-filled (incompressible):
// a compressing rival must not be handed artificially compressible
// bytes by the stand-in — both arms state their compression posture
// instead. Index keys scatter by a hash of (term, doc), not by doc
// id: a real inverted index does not share the document tree's
// locality. Logical-key access is uniform — the conservative
// stand-in; the real trace supplies the true skew.
package trace

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
)

// Op is one write within a batch.
type Op struct {
	Tree string
	Key  []byte
	Val  []byte
}

// Batch is one raft-apply batch: atomic across trees.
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
	// WithChg adds one change-feed entry per document write to a chg
	// tree, keyed by ASCENDING HLC (plain big-endian, unlike the
	// version suffixes) so changed-since-T is a forward scan from T.
	// Off by default: it grows per-batch logical bytes, so runs with
	// and without it are not write-amp-comparable.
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
// changed-since horizon that exists in the data.
type Gen struct {
	cfg     Config
	rng     *rand.Rand
	hlc     uint64
	touched []bool
	// LogicalBytes counts key+value bytes handed to the engine — the
	// write-amp denominator. Writes and RepeatWrites let a run report
	// its version-append fraction.
	LogicalBytes uint64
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

// suffix appends the bare 12-byte inverted HLC.
func (g *Gen) suffix(b []byte) []byte {
	g.hlc++
	var s [12]byte
	binary.BigEndian.PutUint64(s[:8], ^g.hlc)
	binary.BigEndian.PutUint32(s[8:], ^uint32(0))
	return append(b, s[:]...)
}

// Next produces the next apply batch.
func (g *Gen) Next() Batch {
	g.Batches++
	ops := make([]Op, 0, g.cfg.BatchOps*(1+g.cfg.IndexPerDoc)+1)
	for i := 0; i < g.cfg.BatchOps; i++ {
		logical := g.rng.Uint32N(uint32(g.cfg.LogicalKeys))
		g.Writes++
		if g.touched[logical] {
			g.RepeatWrites++
		}
		g.touched[logical] = true
		docKey := g.suffix(fmt.Appendf(nil, "doc/%08x", logical))
		val := make([]byte, g.cfg.DocMin+g.rng.IntN(g.cfg.DocMax-g.cfg.DocMin+1))
		for j := 0; j+8 <= len(val); j += 8 {
			binary.LittleEndian.PutUint64(val[j:], g.rng.Uint64())
		}
		ops = append(ops, Op{Tree: "data", Key: docKey, Val: val})
		g.LogicalBytes += uint64(len(docKey) + len(val))
		if g.cfg.WithChg {
			// Key mirrors protodb's chg layout: a 12-byte commit-HLC
			// field (8-byte wall here, 4-byte logical zeroed — the
			// trace clock is one counter) plus a 4-byte disambiguator
			// standing in for their seq. The value carries the
			// {coll_id, pk, op}-class payload (~20B) — an empty value
			// would measure a degenerate densest-page shape no rival
			// feed can match.
			var ck [2 + 12 + 4]byte
			ck[0], ck[1] = 'c', '/'
			binary.BigEndian.PutUint64(ck[2:], g.hlc)
			binary.BigEndian.PutUint32(ck[10:], 0)
			binary.BigEndian.PutUint32(ck[14:], logical)
			cv := make([]byte, 20)
			binary.LittleEndian.PutUint64(cv, g.rng.Uint64())
			binary.LittleEndian.PutUint64(cv[8:], g.rng.Uint64())
			binary.LittleEndian.PutUint32(cv[16:], g.rng.Uint32())
			ops = append(ops, Op{Tree: "chg", Key: append([]byte(nil), ck[:]...), Val: cv})
			g.LogicalBytes += uint64(len(ck) + len(cv))
		}
		for x := 0; x < g.cfg.IndexPerDoc; x++ {
			// Scatter by term-hash: index locality must not mirror
			// document locality.
			h := (uint64(logical)*0x9E3779B97F4A7C15 + uint64(x)) >> 24
			idxKey := g.suffix(fmt.Appendf(nil, "idx/%010x", h))
			iv := make([]byte, g.cfg.IndexVal)
			binary.LittleEndian.PutUint64(iv, g.rng.Uint64())
			ops = append(ops, Op{Tree: "index", Key: idxKey, Val: iv})
			g.LogicalBytes += uint64(len(idxKey) + len(iv))
		}
	}
	// lastApplied rides every batch (protodb: one kv batch per applied
	// entry, lastApplied included) — an overwrite-hot fixed key.
	la := fmt.Appendf(nil, "%016x", g.Batches)
	ops = append(ops, Op{Tree: "meta", Key: []byte("lastApplied"), Val: la})
	g.LogicalBytes += uint64(len("lastApplied") + len(la))
	return Batch{Ops: ops}
}

// HLC is the generator's current clock value.
func (g *Gen) HLC() uint64 { return g.hlc }

// ChgKeyAt builds the chg-tree key prefix (through the 12-byte HLC
// field) for a given horizon — the changed-since-T seek target.
func ChgKeyAt(hlc uint64) []byte {
	var ck [14]byte
	ck[0], ck[1] = 'c', '/'
	binary.BigEndian.PutUint64(ck[2:], hlc)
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
