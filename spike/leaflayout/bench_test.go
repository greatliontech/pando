package leaflayout

import (
	"bytes"
	"testing"
)

// Sink defeats dead-code elimination.
var Sink uint64

type fixture struct {
	page []byte
	keys [][]byte // keys resident in the page
	miss [][]byte // keys guaranteed absent
}

func build(l Layout, c Corpus) fixture {
	page := make([]byte, PageSize)
	n := l.Build(page, c.Entries)
	f := fixture{page: page}
	for _, e := range c.Entries[:n] {
		f.keys = append(f.keys, e.Key)
		m := bytes.Clone(e.Key)
		m[len(m)-1] ^= 0xa5
		if !present(c.Entries[:n], m) {
			f.miss = append(f.miss, m)
		}
	}
	// Shuffle probe orders: sorted round-robin is periodic and
	// predictor-friendly, unlike real lookups.
	r := rnd(9)
	r.Shuffle(len(f.keys), func(i, j int) { f.keys[i], f.keys[j] = f.keys[j], f.keys[i] })
	r.Shuffle(len(f.miss), func(i, j int) { f.miss[i], f.miss[j] = f.miss[j], f.miss[i] })
	return f
}

func forAll(b *testing.B, fn func(b *testing.B, l Layout, f fixture)) {
	for _, c := range Corpora() {
		for _, l := range Layouts() {
			f := build(l, c)
			b.Run(c.Name+"/"+l.Name(), func(b *testing.B) { fn(b, l, f) })
		}
	}
}

// BenchmarkSearchHit: point lookup of resident keys, round-robin across the
// whole page so every restart group gets probed.
func BenchmarkSearchHit(b *testing.B) {
	forAll(b, func(b *testing.B, l Layout, f fixture) {
		var kb []byte
		for i := 0; b.Loop(); i++ {
			v, ok := l.Search(f.page, f.keys[i%len(f.keys)], &kb)
			if !ok {
				b.Fatal("miss on resident key")
			}
			Sink += uint64(len(v))
		}
	})
}

// BenchmarkSearchHitValue: as SearchHit but also touches the value's first
// and last byte — surfaces the segregated layouts' extra cache line.
func BenchmarkSearchHitValue(b *testing.B) {
	forAll(b, func(b *testing.B, l Layout, f fixture) {
		var kb []byte
		for i := 0; b.Loop(); i++ {
			v, ok := l.Search(f.page, f.keys[i%len(f.keys)], &kb)
			if !ok {
				b.Fatal("miss on resident key")
			}
			if len(v) > 0 {
				Sink += uint64(v[0]) + uint64(v[len(v)-1])
			}
		}
	})
}

// BenchmarkSearchMiss: point lookup of absent keys that share a page-resident
// prefix (last byte mutated), the realistic miss shape.
func BenchmarkSearchMiss(b *testing.B) {
	forAll(b, func(b *testing.B, l Layout, f fixture) {
		var kb []byte
		for i := 0; b.Loop(); i++ {
			if _, ok := l.Search(f.page, f.miss[i%len(f.miss)], &kb); ok {
				b.Fatal("hit on absent key")
			}
		}
	})
}

// BenchmarkDecodeKeys: full-page decode touching keys only — the splice
// fallback and rebuild path, and the workload where gmdb measured its ~24%
// win over grove's field order.
func BenchmarkDecodeKeys(b *testing.B) {
	forAll(b, func(b *testing.B, l Layout, f fixture) {
		var kb []byte
		for b.Loop() {
			l.DecodeAll(f.page, &kb, func(k, v []byte) {
				Sink += uint64(len(k)) + uint64(k[0])
			})
		}
	})
}

// BenchmarkScan: full-page decode touching keys and value bytes — the cursor
// range-scan shape.
func BenchmarkScan(b *testing.B) {
	forAll(b, func(b *testing.B, l Layout, f fixture) {
		var kb []byte
		for b.Loop() {
			l.DecodeAll(f.page, &kb, func(k, v []byte) {
				Sink += uint64(len(k)) + uint64(k[0])
				if len(v) > 0 {
					Sink += uint64(v[0]) + uint64(v[len(v)-1])
				}
			})
		}
	})
}
