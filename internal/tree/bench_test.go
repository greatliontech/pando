package tree

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"sort"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// benchTree builds an n-entry tree over the arena pager and returns a
// committed reader plus the key set.
func benchTree(b *testing.B, lc layoutCase, n int) (*memPager, *Tree, [][]byte) {
	b.Helper()
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	m := newMemPager(cfg.PageSize)
	tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m)
	keys := make([][]byte, n)
	for i := 0; i < n; i++ {
		keys[i] = []byte(fmt.Sprintf("zone%02d.example.com/host-%06d/A", i%8, i))
		if err := tr.Put(keys[i], []byte(fmt.Sprintf("rdata-%032d", i))); err != nil {
			b.Fatal(err)
		}
	}
	m.commitAll()
	rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
	return m, rd, keys
}

// BenchmarkTreeGet is the point-get path over a committed tree: descent
// dispatch, page access, leaf search, value borrow.
func BenchmarkTreeGet(b *testing.B) {
	for _, lc := range layoutCases()[:2] {
		b.Run(lc.name, func(b *testing.B) {
			_, rd, keys := benchTree(b, lc, 100_000)
			rng := rand.New(rand.NewPCG(1, 2))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				k := keys[rng.IntN(len(keys))]
				v, ok, err := rd.Get(k)
				if err != nil || !ok || len(v) == 0 {
					b.Fatalf("get %s: %v %v", k, ok, err)
				}
			}
		})
	}
}

// BenchmarkTreePut is the batch-local upsert path over a committed
// tree: shadow descent (amortizing to in-place after the first touch),
// splice, occasional split.
func BenchmarkTreePut(b *testing.B) {
	for _, lc := range layoutCases()[:2] {
		b.Run(lc.name, func(b *testing.B) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16}
			m, rd, _ := benchTree(b, lc, 100_000)
			tr := NewWriter(cfg, lc.leaf, lc.branch, rd.Root(), m)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				k := []byte(fmt.Sprintf("zone%02d.example.com/host-%06d/TXT", i%8, i))
				if err := tr.Put(k, []byte("payload-0123456789")); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkTreeAscendingPut is the append workload: right-edge splits,
// rightmost descent.
func BenchmarkTreeAscendingPut(b *testing.B) {
	for _, lc := range layoutCases()[:2] {
		b.Run(lc.name, func(b *testing.B) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16}
			m := newMemPager(cfg.PageSize)
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				k := []byte(fmt.Sprintf("chg/%016d", i))
				if err := tr.Put(k, []byte("0123456789abcdef")); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkCursorScan is full-tree iteration throughput.
func BenchmarkCursorScan(b *testing.B) {
	for _, lc := range layoutCases()[:2] {
		b.Run(lc.name, func(b *testing.B) {
			_, rd, keys := benchTree(b, lc, 100_000)
			b.ResetTimer()
			n := 0
			cur := rd.Cursor()
			for i := 0; i < b.N; i++ {
				if !cur.Valid() {
					if !cur.First() {
						b.Fatal(cur.Err())
					}
				}
				n += len(cur.Key())
				if !cur.Next() {
					cur = rd.Cursor()
				}
			}
			_ = keys
		})
	}
}

// BenchmarkSeekGE is cold-position latency.
func BenchmarkSeekGE(b *testing.B) {
	for _, lc := range layoutCases()[:2] {
		b.Run(lc.name, func(b *testing.B) {
			_, rd, keys := benchTree(b, lc, 100_000)
			rng := rand.New(rand.NewPCG(5, 6))
			cur := rd.Cursor()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if !cur.SeekGE(keys[rng.IntN(len(keys))]) {
					b.Fatal(cur.Err())
				}
			}
		})
	}
}

// BenchmarkCorrelatedGets is the DNS query shape: clusters of adjacent
// gets within one view — the descent hint's target. BenchmarkScatteredGets
// is its adversary: uncorrelated probes where the hint mostly misses and
// only costs.
func BenchmarkCorrelatedGets(b *testing.B) {
	_, rd, keys := benchTree(b, layoutCases()[0], 100_000)
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i], keys[j]) < 0 })
	rng := rand.New(rand.NewPCG(7, 8))
	b.ResetTimer()
	for i := 0; i < b.N; i += 8 {
		base := rng.IntN(len(keys) - 8)
		for j := 0; j < 8; j++ {
			if _, ok, err := rd.Get(keys[base+j]); !ok || err != nil {
				b.Fatal(ok, err)
			}
		}
	}
}

func BenchmarkScatteredGets(b *testing.B) {
	_, rd, keys := benchTree(b, layoutCases()[0], 100_000)
	rng := rand.New(rand.NewPCG(9, 10))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok, err := rd.Get(keys[rng.IntN(len(keys))]); !ok || err != nil {
			b.Fatal(ok, err)
		}
	}
}
