// Package bufbranch is the buffered-branch (B-epsilon) measurement spike:
// buffer encodings at page tier, and a tree-level touch-count model driven
// by the measured constants. Write streams are synthesized from the layered
// consumer's own contracts — postings, geo covers, multi-emit index tuples —
// in arrival order, because burst shape and key scatter ARE the workload.
package bufbranch

import (
	"encoding/binary"
	"math"
	"math/rand/v2"
	"sort"
)

// Msg is one buffered write: a put of Key with a small Val.
type Msg struct {
	Key, Val []byte
}

// Stream is a named, deterministic, arrival-ordered message sequence.
type Stream struct {
	Name string
	Msgs []Msg
	// Bursts holds the message count of each arrival burst (one document,
	// one geometry cover, one multi-emit fan-out) — the consumer's natural
	// commit unit, which the tree-tier model uses as its dirty-page epoch.
	Bursts []int
}

func rnd(seed uint64) *rand.Rand { return rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)) }

func randBytes(r *rand.Rand, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return b
}

// zipf is a precomputed-CDF Zipf sampler over ranks [0, n) with exponent s —
// deterministic and rand/v2-compatible (the stdlib sampler is v1-only).
type zipf struct {
	cdf []float64
}

func newZipf(n int, s float64) *zipf {
	z := &zipf{cdf: make([]float64, n)}
	sum := 0.0
	for i := 0; i < n; i++ {
		sum += 1 / math.Pow(float64(i+1), s)
		z.cdf[i] = sum
	}
	for i := range z.cdf {
		z.cdf[i] /= sum
	}
	return z
}

func (z *zipf) draw(r *rand.Rand) int {
	u := r.Float64()
	return sort.SearchFloat64s(z.cdf, u)
}

// Postings: the fulltext maintenance stream — one message per (token,
// document) pair, arriving document-at-a-time. Each document is a burst of
// unique tokens drawn zipf-fashion from a shared vocabulary, so a single
// commit scatters inserts across the whole token keyspace: the canonical
// buffered-tree feast. Key: token bytes, 0x00, document id (8B). Value:
// term-frequency/positions blob, 4-20 bytes.
func Postings(nDocs int) Stream {
	r := rnd(101)
	const vocabSize = 50_000
	letters := "abcdefghijklmnopqrstuvwxyz"
	vocab := make([][]byte, 0, vocabSize)
	// Unique words: random generation collides badly at short lengths, and
	// two ranks aliasing one word alias distinct (token,doc) keys.
	dedup := make(map[string]struct{}, vocabSize)
	for len(vocab) < vocabSize {
		w := make([]byte, 3+r.IntN(10))
		for j := range w {
			w[j] = letters[r.IntN(len(letters))]
		}
		if _, dup := dedup[string(w)]; dup {
			continue
		}
		dedup[string(w)] = struct{}{}
		vocab = append(vocab, w)
	}
	z := newZipf(vocabSize, 1.07)
	var msgs []Msg
	var bursts []int
	seen := make(map[int]struct{}, 256)
	for d := 0; d < nDocs; d++ {
		doc := randBytes(r, 8)
		nTok := 50 + r.IntN(200)
		clear(seen)
		start := len(msgs)
		for len(seen) < nTok {
			t := z.draw(r)
			if _, dup := seen[t]; dup {
				continue
			}
			seen[t] = struct{}{}
			var k []byte
			k = append(k, vocab[t]...)
			k = append(k, 0x00)
			k = append(k, doc...)
			msgs = append(msgs, Msg{Key: k, Val: randBytes(r, 4+r.IntN(16))})
		}
		bursts = append(bursts, len(msgs)-start)
	}
	return Stream{Name: "postings", Msgs: msgs, Bursts: bursts}
}

// GeoCovers: per geometry, a burst of 4-12 hierarchically clustered cell
// ids — cells of one cover share high bits (a common spatial prefix), while
// successive geometries land anywhere. Burst-local clustering with
// burst-to-burst scatter: the opposite locality profile from Postings.
// Key: cell id (8B big-endian), primary key (8B).
func GeoCovers(nGeoms int) Stream {
	r := rnd(202)
	var msgs []Msg
	var bursts []int
	for g := 0; g < nGeoms; g++ {
		center := r.Uint64()
		pk := randBytes(r, 8)
		n := 4 + r.IntN(9)
		for c := 0; c < n; c++ {
			level := 8 + r.IntN(12) // bits of low-order variation
			cell := (center &^ (1<<level - 1)) | (r.Uint64() & (1<<level - 1))
			var k []byte
			k = binary.BigEndian.AppendUint64(k, cell)
			k = append(k, pk...)
			msgs = append(msgs, Msg{Key: k, Val: nil})
		}
		bursts = append(bursts, n)
	}
	return Stream{Name: "geo", Msgs: msgs, Bursts: bursts}
}

// MultiEmit: composite secondary-index maintenance — per document, one
// entry per indexed field. Field 0 is timestamp-like (ascending: the
// right-edge append shape), field 1 is a low-cardinality enum (hot spots),
// field 2 is high-cardinality random. Key: field id, value bytes, 0x00,
// primary key (8B).
func MultiEmit(nDocs int) Stream {
	r := rnd(303)
	enum := newZipf(100, 1.2)
	ts := uint64(1_700_000_000_000)
	var msgs []Msg
	var bursts []int
	for d := 0; d < nDocs; d++ {
		pk := randBytes(r, 8)
		ts += uint64(1 + r.IntN(1000))
		emit := func(field byte, val []byte) {
			k := []byte{field}
			k = append(k, val...)
			k = append(k, 0x00)
			k = append(k, pk...)
			msgs = append(msgs, Msg{Key: k, Val: nil})
		}
		emit(0, binary.BigEndian.AppendUint64(nil, ts))
		emit(1, []byte{byte(enum.draw(r))})
		emit(2, randBytes(r, 12))
		bursts = append(bursts, 3)
	}
	return Stream{Name: "multiemit", Msgs: msgs, Bursts: bursts}
}

// Streams returns the three workloads at model scale.
func Streams() []Stream {
	return []Stream{Postings(2000), GeoCovers(25000), MultiEmit(80000)}
}
