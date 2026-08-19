// Package trace generates the synthetic protodb-shaped workload the
// comparison suite consumes — a stand-in matched to the distributions
// in docs/issues/pebble-comparison.md until protodb's kv-seam
// recording wrapper produces real traces (re-run against those when
// they exist).
//
// Shape modeled: writes arrive as raft-apply BATCHES, one atomic
// multi-tree batch per applied entry (data + index + meta); keys are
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
// memory; the caller owns the returned batch indefinitely.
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
