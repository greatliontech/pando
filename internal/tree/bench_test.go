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

// BenchmarkNextLogicalCollapse measures version-collapse against the
// plain scan on a version-heavy tree: 2000 logical keys x 50 versions.
// The delta-header skip's candidate win is the gap between these two.
func BenchmarkNextLogicalCollapse(b *testing.B) {
	const w = 12
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, SuffixWidth: w}
	lc := layoutCases()[0]
	m := newMemPager(cfg.PageSize)
	tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m)
	for k := 0; k < 2000; k++ {
		for v := 0; v < 50; v++ {
			key := append([]byte(fmt.Sprintf("row/%06d/", k)), make([]byte, w)...)
			key[len(key)-8] = byte(v >> 8)
			key[len(key)-7] = byte(v)
			if err := tr.Put(key, []byte("v")); err != nil {
				b.Fatal(err)
			}
		}
	}
	m.commitAll()
	rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
	b.Run("collapse", func(b *testing.B) {
		cur := rd.Cursor()
		rows := 0
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if !cur.Valid() {
				if !cur.First() {
					b.Fatal(cur.Err())
				}
				rows = 0
			}
			rows++
			if !cur.NextLogical() {
				if rows != 2000 {
					b.Fatalf("collapse surfaced %d rows", rows)
				}
				cur = rd.Cursor()
			}
		}
		b.ReportMetric(50, "versions/row")
	})
	b.Run("plain-scan", func(b *testing.B) {
		cur := rd.Cursor()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if !cur.Valid() {
				if !cur.First() {
					b.Fatal(cur.Err())
				}
			}
			if !cur.Next() {
				cur = rd.Cursor()
			}
		}
	})
}

// BenchmarkSuffixWritePath measures put throughput on a suffix tree —
// the workload where branch-bounds maintenance (widen per level,
// recompute per rebuild) is on the write path.
func BenchmarkSuffixWritePath(b *testing.B) {
	const w = 12
	for _, width := range []int{0, w} {
		b.Run(fmt.Sprintf("suffix-%d", width), func(b *testing.B) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, SuffixWidth: width}
			lc := layoutCases()[0]
			m := newMemPager(cfg.PageSize)
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m)
			rng := rand.New(rand.NewPCG(11, 12))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				key := append([]byte(fmt.Sprintf("row/%06d/", rng.IntN(100_000))), make([]byte, w)...)
				le2 := uint64(i)
				for j := 0; j < 8; j++ {
					key[len(key)-8+j] = byte(le2 >> (56 - 8*j))
				}
				if err := tr.Put(key, []byte("payload-16bytes!")); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkAbsentCorrelated is the NXDOMAIN shape: clusters of absent
// probes falling in one leaf's range — the containment bounds' target.
func BenchmarkAbsentCorrelated(b *testing.B) {
	_, rd, keys := benchTree(b, layoutCases()[0], 100_000)
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i], keys[j]) < 0 })
	rng := rand.New(rand.NewPCG(13, 14))
	b.ResetTimer()
	for i := 0; i < b.N; i += 8 {
		base := rng.IntN(len(keys) - 8)
		for j := 0; j < 8; j++ {
			probe := append(append([]byte{}, keys[base+j]...), '~')
			if _, ok, err := rd.Get(probe); ok || err != nil {
				b.Fatal(ok, err)
			}
		}
	}
}
