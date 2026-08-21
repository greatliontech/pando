// Package idxleaf is the index-leaf encoding spike: candidate wire
// encodings for the index write-amplification residual, measured
// against the shipped layouts on contract-derived corpora, before
// anything is
// specced. The decomposition that scopes it
// (comparebench/results/16l-decomp-*): under index-only high epsilon
// the index tree's pages split ~58% leaf COWs / ~32% buffer churn /
// ~10% sidecar. The spike's own model finding (density_test.go):
// leaf DENSITY cannot materially reduce the leaf-COW count — at
// thousands of leaves a scattered batch touches ~one leaf per entry
// at any plausible density — so the COW-count levers are drain
// amortization (buffer capacity, msgrun.go) while leaf encoding
// moves space and read locality only.
//
// Corpus authority: protodb's index contract (protodb's
// docs/specs/indexes.md). Keys are
// idx/<coll>/<idx_id>/<encoded_key_fields>/<pk>
// with a 12-byte bit-inverted HLC suffix (kv-contract K2's byte-lex
// route); values are covering blobs — 1 byte (format marker, no
// covered fields, the common case) to tens of bytes. The trace's
// hash-scattered stand-in is kept as the adversarial worst case; the
// contract-shaped arms carry the prefix structure the stand-in
// erases. Corpus bias decided both prior wire spikes — the arms
// bracket cardinality rather than betting on one shape.
package idxleaf

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
)

// Entry is one index put as the leaf tier sees it: full key
// (body ∥ 12B inverted-HLC suffix) and the covering-blob value.
type Entry struct {
	Key, Val []byte
}

// SuffixWidth is the MVCC version-suffix width every arm uses
// (protodb's HLC, kv-contract K2).
const SuffixWidth = 12

// Arm generates one corpus shape. Entries come back SORTED by key —
// the resident order a leaf stream sees — with generation order
// (the write/scatter order) available separately for touch modeling.
type Arm struct {
	Name string
	// Gen produces n logical index writes with the arm's key shape and
	// value size, versioned per the MVCC write pattern: repeatFrac of
	// writes append a new version to an existing logical key (ascending
	// HLC, so descending inverted suffix), the rest mint new keys.
	Gen func(n int, valSize int, seed uint64) []Entry
}

// invertedHLC renders ts as the 12-byte bit-inverted suffix (leading
// 8 bytes wall clock, 4 bytes logical counter — protodb's shape).
func invertedHLC(ts uint64, ctr uint32) []byte {
	var s [SuffixWidth]byte
	binary.BigEndian.PutUint64(s[:], ts)
	binary.BigEndian.PutUint32(s[8:], ctr)
	for i := range s {
		s[i] ^= 0xFF
	}
	return s[:]
}

// repeatFrac mirrors the trace's measured version-append share: ~0.9
// of index writes at steady state land on an existing logical key.
const repeatFrac = 0.9

// versionedKeys drives the shared MVCC write pattern over an
// arm-specific key-body generator: bodyOf(i) is the i-th DISTINCT
// logical key body, in the arm's own distribution.
func versionedKeys(n, valSize int, seed uint64, bodyOf func(i int) []byte) []Entry {
	rng := rand.New(rand.NewPCG(seed, 0xC0FFEE))
	var bodies [][]byte
	out := make([]Entry, 0, n)
	ts := uint64(1 << 40)
	for range n {
		ts += uint64(rng.IntN(1000)) + 1
		var body []byte
		if len(bodies) > 0 && rng.Float64() < repeatFrac {
			body = bodies[rng.IntN(len(bodies))]
		} else {
			body = bodyOf(len(bodies))
			bodies = append(bodies, body)
		}
		val := make([]byte, valSize)
		val[0] = 0x01 // coveringFormatV1 marker
		for i := 1; i < valSize; i++ {
			val[i] = byte(rng.UintN(256))
		}
		key := append(append([]byte(nil), body...), invertedHLC(ts, uint32(rng.UintN(1<<20)))...)
		out = append(out, Entry{Key: key, Val: val})
	}
	slices.SortFunc(out, func(a, b Entry) int { return bytes.Compare(a.Key, b.Key) })
	return out
}

// idxHeader is the modeled fixed key head: the idx/ keyspace byte,
// coll id, and idx id (protodb encodes these as typed segments; a
// 4-byte fixed model keeps the arm focused on the value/pk axes the
// candidates differ on).
func idxHeader() []byte { return []byte{'i', 0x01, 0x01, 0x00} }

// Arms are the corpus shapes every candidate measures against.
var Arms = []Arm{
	{
		// The trace's stand-in, kept verbatim as the adversarial
		// worst case: 40-bit-hash hex logicals — near-zero shared
		// prefix, uniform scatter (mirrors trace.IndexLogical).
		Name: "hash",
		Gen: func(n, valSize int, seed uint64) []Entry {
			return versionedKeys(n, valSize, seed, func(i int) []byte {
				h := (uint64(i)*0x9E3779B97F4A7C15 ^ 0xBF58476D1CE4E5B9) >> 24
				return fmt.Appendf(nil, "%010x", h)
			})
		},
	},
	{
		// High-cardinality contract shape: unique order-preserving
		// values (email-like) under the shared idx header, then the
		// 8-byte pk segment. Values scatter (insertion point follows
		// the value), but the header and domain tail carry real
		// shared prefix.
		Name: "unique",
		Gen: func(n, valSize int, seed uint64) []Entry {
			rng := rand.New(rand.NewPCG(seed, 0x5EED))
			return versionedKeys(n, valSize, seed, func(i int) []byte {
				b := append([]byte(nil), idxHeader()...)
				b = fmt.Appendf(b, "u%08x@example.com", rng.Uint32())
				b = append(b, 0x00)
				b = binary.BigEndian.AppendUint64(b, uint64(i)*2654435761)
				return b
			})
		},
	},
	{
		// Low-cardinality contract shape: eight region-like values;
		// within one value the pk segment orders a long run —
		// clustered inserts, long shared prefixes.
		Name: "clustered",
		Gen: func(n, valSize int, seed uint64) []Entry {
			regions := []string{"ap-south", "ap-north", "eu-cent", "eu-west", "sa-east", "us-cent", "us-east", "us-west"}
			rng := rand.New(rand.NewPCG(seed, 0xC1A5))
			return versionedKeys(n, valSize, seed, func(i int) []byte {
				b := append([]byte(nil), idxHeader()...)
				b = append(b, regions[rng.IntN(len(regions))]...)
				b = append(b, 0x00)
				b = binary.BigEndian.AppendUint64(b, uint64(i)*2654435761)
				return b
			})
		},
	},
}

// ValSizes brackets the covering-blob axis: the bare format marker
// (the no-covering common case) and the trace's 24-byte model (a
// covered-fields envelope).
var ValSizes = []int{1, 24}
