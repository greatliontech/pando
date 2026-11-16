package tree

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// benchTree builds an n-entry tree over the arena pager and returns a
// committed reader plus the key set. val shapes each entry's value
// (nil = the default small inline rdata).
func benchTree(b *testing.B, lc layoutCase, n int, val func(i int) []byte) (*memPager, *Tree, [][]byte) {
	b.Helper()
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	m := newMemPager()
	tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
	keys := make([][]byte, n)
	for i := 0; i < n; i++ {
		keys[i] = []byte(fmt.Sprintf("zone%02d.example.com/host-%06d/A", i%8, i))
		v := []byte(fmt.Sprintf("rdata-%032d", i))
		if val != nil {
			v = val(i)
		}
		if err := tr.Put(keys[i], v); err != nil {
			b.Fatal(err)
		}
	}
	m.commitAll()
	rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
	return m, rd, keys
}

// BenchmarkTreeGet is the point-get path over a committed tree: descent
// dispatch, page access, leaf search, value borrow. The extent arm
// stores every value overflow-backed, so each get pays the head read
// and the run borrow on top of the descent.
func BenchmarkTreeGet(b *testing.B) {
	big := bytes.Repeat([]byte{0x5C}, 2048)
	for _, lc := range layoutCases()[:2] {
		for _, arm := range []struct {
			name string
			val  func(i int) []byte
		}{
			{lc.name, nil},
			{lc.name + "/extent", func(int) []byte { return big }},
		} {
			b.Run(arm.name, func(b *testing.B) {
				_, rd, keys := benchTree(b, lc, 100_000, arm.val)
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
}

// BenchmarkTreePut is the batch-local upsert path over a committed
// tree: shadow descent (amortizing to in-place after the first touch),
// splice, occasional split.
func BenchmarkTreePut(b *testing.B) {
	for _, lc := range layoutCases()[:2] {
		b.Run(lc.name, func(b *testing.B) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16}
			m, rd, _ := benchTree(b, lc, 100_000, nil)
			tr := NewWriter(cfg, lc.leaf, lc.branch, rd.Root(), m, nil)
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

// BenchmarkTreeDensePut is the density-gap workload: keys sharing a
// long prefix in random order, so in-place inserts pack pages denser
// than a target-cadence rebuild reproduces and most splits escalate
// the group target before a pivot is found — the split path's worst
// case, where the pivot search's cost is the cost. Two geometries: a
// 4 KiB page under a 700-byte prefix, and a 64 KiB page under a
// 1500-byte prefix, where a split's merged set runs to a thousand
// entries and the candidate scan is longest.
func BenchmarkTreeDensePut(b *testing.B) {
	for _, g := range []struct {
		name       string
		page, plen int
	}{{"p4k-700", 4096, 700}, {"p64k-1500", 65536, 1500}} {
		prefix := strings.Repeat("k", g.plen)
		for _, lc := range layoutCases()[:2] {
			b.Run(g.name+"/"+lc.name, func(b *testing.B) {
				cfg := node.Config{PageSize: g.page, GroupTarget: 16}
				m := newMemPager()
				tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
				rng := rand.New(rand.NewPCG(1, 1))
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					k := []byte(prefix + fmt.Sprintf("/%08d", rng.IntN(1<<24)))
					if err := tr.Put(k, []byte("v")); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(tr.splitEscalations)/float64(b.N), "escalations/op")
			})
		}
	}
}

// BenchmarkTreeAscendingPut is the append workload: right-edge splits,
// rightmost descent.
func BenchmarkTreeAscendingPut(b *testing.B) {
	for _, lc := range layoutCases()[:2] {
		b.Run(lc.name, func(b *testing.B) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16}
			m := newMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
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
			_, rd, keys := benchTree(b, lc, 100_000, nil)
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
			_, rd, keys := benchTree(b, lc, 100_000, nil)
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

// BenchmarkSeekLT measures strict-predecessor seek latency across plain
// and sidecar-buffered trees (DNSSEC NSEC/NSEC3 and reverse-scan entry).
func BenchmarkSeekLT(b *testing.B) {
	for _, v := range []struct {
		name    string
		branch  Branch
		sidecar int
	}{
		{"plain", node.BranchSegregated{}, 0},
		{"buffered-sidecar", node.BranchBuffered{}, 1},
	} {
		b.Run(v.name, func(b *testing.B) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: v.sidecar}
			m := newMemPager()
			tr := NewWriter(cfg, node.LeafInterleaved{}, v.branch, 0, m, nil)
			keys := make([][]byte, 50_000)
			for i := range keys {
				keys[i] = []byte(fmt.Sprintf("zone%02d.example.com/host-%06d/A", i%8, i))
				if err := tr.Put(keys[i], []byte("rdata-0123456789abcdef")); err != nil {
					b.Fatal(err)
				}
			}
			m.commitAll()
			rd := NewReader(cfg, node.LeafInterleaved{}, v.branch, tr.Root(), m)
			cur := rd.Cursor()
			cur.SeekLT(keys[len(keys)-1])
			rng := rand.New(rand.NewPCG(17, 18))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				k := keys[1+rng.IntN(len(keys)-1)]
				if !cur.SeekLT(k) {
					b.Fatal(cur.Err())
				}
			}
		})
	}
}

// BenchmarkSuffixNextLogical measures combined SetSuffixBounds pruning
// and NextLogical version collapse across plain and buffered trees.
// Rows are partitioned into 10 suffix epochs encoded in the leading
// 8-byte suffix prefix (REQ-format-suffix-bounds), so [700, 799] prunes
// 90% of leaves/subtrees via page suffix bounds while collapsing 20
// versions per row across the matching 100 rows.
func BenchmarkSuffixNextLogical(b *testing.B) {
	const w = 12
	for _, v := range []struct {
		name   string
		branch Branch
	}{
		{"plain", node.BranchSegregated{}},
		{"buffered", node.BranchBuffered{}},
	} {
		b.Run(v.name, func(b *testing.B) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, SuffixWidth: w}
			m := newMemPager()
			tr := NewWriter(cfg, node.LeafSegregated{}, v.branch, 0, m, nil)
			for row := 0; row < 1000; row++ {
				epoch := uint64(row / 100)
				for ver := uint64(0); ver < 20; ver++ {
					key := append([]byte(fmt.Sprintf("row/%06d/", row)), make([]byte, w)...)
					binary.BigEndian.PutUint64(key[len(key)-w:], epoch*100+ver)
					if err := tr.Put(key, []byte("val-0123456789")); err != nil {
						b.Fatal(err)
					}
				}
			}
			m.commitAll()
			rd := NewReader(cfg, node.LeafSegregated{}, v.branch, tr.Root(), m)
			var lo, hi [w]byte
			binary.BigEndian.PutUint64(lo[:8], 700)
			binary.BigEndian.PutUint64(hi[:8], 799)
			cur := rd.Cursor()
			cur.SetSuffixBounds(lo[:], hi[:])
			if cur.Err() != nil {
				b.Fatal(cur.Err())
			}
			for ok := cur.First(); ok; ok = cur.NextLogical() {
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rows := 0
				for ok := cur.First(); ok; ok = cur.NextLogical() {
					rows++
				}
				if cur.Err() != nil || rows != 100 {
					b.Fatalf("rows=%d err=%v", rows, cur.Err())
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
	_, rd, keys := benchTree(b, layoutCases()[0], 100_000, nil)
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
	_, rd, keys := benchTree(b, layoutCases()[0], 100_000, nil)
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
	m := newMemPager()
	tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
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
			m := newMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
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
	_, rd, keys := benchTree(b, layoutCases()[0], 100_000, nil)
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

// Buffered-vs-plain shape benchmarks: the write shapes the epsilon dial
// is decided on. Scattered small writes are buffering's target;
// burst-local writes measured net-negative under buffering in the
// spike — both twins run so the per-tree guidance carries numbers.
// Small commit batches over a deep tree are the shape buffering exists
// for (the raft-apply profile: a few ops per fsync): plain shadowing
// pays a root-to-leaf path per touched leaf per commit, buffered pays
// the root page until drains amortize the rest. Commit boundaries
// approximate pages WRITTEN via the allocation counter — ns/op alone
// would misprice buffering, whose message handling costs CPU while
// saving I/O. Measured at depth 3 with 8-op commits.
func benchWritePair(b *testing.B, name string, key func(i int) []byte) {
	for _, v := range []struct {
		name                    string
		branch                  Branch
		sidecar, fullest, fence bool
	}{
		{"plain", node.BranchSegregated{}, false, false, false},
		{"buffered", node.BranchBuffered{}, false, false, false},
		{"buffered-fence", node.BranchBuffered{}, false, false, true},
		{"buffered-sidecar", node.BranchBuffered{}, true, false, false},
		{"buffered-fullest", node.BranchBuffered{}, false, true, false},
		{"buffered-all", node.BranchBuffered{}, true, true, true},
	} {
		b.Run(name+"/"+v.name, func(b *testing.B) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16,
				SpillDepth: boolDepth(v.sidecar), DrainFullest: v.fullest, BufferFence: v.fence}
			var m *memPager
			var tr *Tree
			seed := func() {
				m = newMemPager()
				tr = NewWriter(cfg, node.LeafInterleaved{}, v.branch, 0, m, nil)
				for i := 0; i < 30000; i++ {
					if err := tr.Put(key(i), []byte("seed-value-0000")); err != nil {
						b.Fatal(err)
					}
				}
				m.commitAll()
				tr = NewWriter(cfg, node.LeafInterleaved{}, v.branch, tr.Root(), m, nil)
			}
			seed()
			pages, ops := 0, 0
			start := m.next
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := tr.Put(key(30000+i), []byte("bench-value-000")); err != nil {
					b.Fatal(err)
				}
				ops++
				if i%8 == 7 {
					m.commitAll()
					tr.ResetWriter(cfg, node.LeafInterleaved{}, v.branch, tr.Root(), m, nil)
				}
				if m.next > 50000 {
					// The arena pager never reclaims; reseed outside
					// the timer before it exhausts.
					b.StopTimer()
					pages += int(m.next - start)
					seed()
					start = m.next
					b.StartTimer()
				}
			}
			pages += int(m.next - start)
			b.ReportMetric(float64(pages)/float64(ops), "pages/op")
		})
	}
}

func BenchmarkWriteScattered(b *testing.B) {
	benchWritePair(b, "scattered", func(i int) []byte {
		return []byte(fmt.Sprintf("post/%016x/%016x", uint64(i)*2654435761, uint64(i)*0x9E3779B9))
	})
}

func BenchmarkWriteBurstLocal(b *testing.B) {
	benchWritePair(b, "burstlocal", func(i int) []byte {
		return []byte(fmt.Sprintf("burst/%05d/%04d", i/512, i%512))
	})
}

func BenchmarkWriteHotspot(b *testing.B) {
	benchWritePair(b, "hotspot", func(i int) []byte {
		if i < 30000 {
			return []byte(fmt.Sprintf("hot/wide/%08d", i))
		}
		return []byte(fmt.Sprintf("hot/band/%03d", i%192))
	})
}

// BenchmarkBufferedGet prices the read tax of consulting buffers along
// the descent (plain twin = the zero-tax baseline).
func BenchmarkBufferedGet(b *testing.B) {
	for _, v := range []struct {
		name   string
		branch Branch
	}{
		{"plain", node.BranchSegregated{}},
		{"buffered", node.BranchBuffered{}},
	} {
		b.Run(v.name, func(b *testing.B) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16}
			m := newMemPager()
			tr := NewWriter(cfg, node.LeafInterleaved{}, v.branch, 0, m, nil)
			keys := make([][]byte, 30000)
			for i := range keys {
				keys[i] = []byte(fmt.Sprintf("post/%08x", uint32(i*2654435761)))
				if err := tr.Put(keys[i], []byte("value-00000000")); err != nil {
					b.Fatal(err)
				}
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, ok, err := tr.Get(keys[i%len(keys)]); !ok || err != nil {
					b.Fatal(ok, err)
				}
			}
		})
	}
}

// BenchmarkBufferedScan prices the merge cursor against the plain
// cursor on identical content.
func BenchmarkBufferedScan(b *testing.B) {
	for _, v := range []struct {
		name   string
		branch Branch
	}{
		{"plain", node.BranchSegregated{}},
		{"buffered", node.BranchBuffered{}},
	} {
		b.Run(v.name, func(b *testing.B) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16}
			m := newMemPager()
			tr := NewWriter(cfg, node.LeafInterleaved{}, v.branch, 0, m, nil)
			for i := 0; i < 30000; i++ {
				k := []byte(fmt.Sprintf("post/%08x", uint32(i*2654435761)))
				if err := tr.Put(k, []byte("value-00000000")); err != nil {
					b.Fatal(err)
				}
			}
			b.ResetTimer()
			ents := 0
			for i := 0; i < b.N; i++ {
				c := tr.Cursor()
				for ok := c.First(); ok; ok = c.Next() {
					ents++
				}
				if c.Err() != nil {
					b.Fatal(c.Err())
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(ents), "ns/entry")
		})
	}
}

// BenchmarkDeleteRange: purging one prefix (a tenth of the tree) via
// the structural range delete versus the same purge as per-key
// deletes. The range form's work is boundary + retired pages; the
// per-key form descends once per key.
func BenchmarkDeleteRange(b *testing.B) {
	const n = 100000
	build := func() (*memPager, *Tree) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 16}
		m := newMemPager()
		tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, 0, m, nil)
		for i := 0; i < n; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("z%02d/%06d", i%10, i)), []byte("v")); err != nil {
				b.Fatal(err)
			}
		}
		return m, tr
	}
	b.Run("range", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			_, tr := build()
			b.StartTimer()
			if err := tr.DeleteRange([]byte("z04/"), []byte("z05/")); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("perkey", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			_, tr := build()
			keys := make([][]byte, 0, n/10)
			for j := 0; j < n; j++ {
				if j%10 == 4 {
					keys = append(keys, []byte(fmt.Sprintf("z%02d/%06d", 4, j)))
				}
			}
			b.StartTimer()
			for _, k := range keys {
				if _, err := tr.Delete(k); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	// The small-window form: boundary work only.
	b.Run("window64", func(b *testing.B) {
		_, tr := build()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			lo := []byte(fmt.Sprintf("z%02d/%06d", i%10, (i*640)%n))
			hi := append(append([]byte(nil), lo...), 0xFF)
			if err := tr.DeleteRange(lo, hi); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkBufferedGetPolicy prices point reads through message
// buffers across the flush-policy matrix: in-band hits pay the run
// search, out-of-band misses are what the fence exists to skip, and a
// linked sidecar adds a second run to consult.
func BenchmarkBufferedGetPolicy(b *testing.B) {
	for _, v := range []struct {
		name                    string
		sidecar, fullest, fence bool
	}{
		{"base", false, false, false},
		{"fence", false, false, true},
		{"sidecar", true, false, false},
		{"all", true, true, true},
	} {
		cfg := node.Config{PageSize: 4096, GroupTarget: 16,
			SpillDepth: boolDepth(v.sidecar), DrainFullest: v.fullest, BufferFence: v.fence}
		m := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
		for i := 0; i < 30000; i++ {
			k := []byte(fmt.Sprintf("post/%016x", uint64(i)*2654435761))
			if err := tr.Put(k, []byte("seed-value-0000")); err != nil {
				b.Fatal(err)
			}
		}
		// A band of buffered (undrained) writes clustered under one
		// prefix: reads inside the band are in-band for the fence,
		// reads of seeded keys elsewhere are out-of-band.
		for i := 0; i < 200; i++ {
			k := []byte(fmt.Sprintf("hot/%08d", i))
			if err := tr.Put(k, []byte("hot-value")); err != nil {
				b.Fatal(err)
			}
		}
		b.Run("outofband/"+v.name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				k := []byte(fmt.Sprintf("post/%016x", uint64(i%30000)*2654435761))
				if _, _, err := tr.Get(k); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("inband/"+v.name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				k := []byte(fmt.Sprintf("hot/%08d", i%200))
				if _, _, err := tr.Get(k); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkReach is the structural walk over a committed tree —
// the sweep's mark phase and the scrub's itinerary ride it. Values
// alternate inline and extent-backed so the walk pays both the child
// descent and the extent-reference scan; the header-only typed scans
// are what keep this off the decode path.
func BenchmarkReach(b *testing.B) {
	for _, lc := range layoutCases()[:2] {
		b.Run(lc.name, func(b *testing.B) {
			big := bytes.Repeat([]byte{0x5C}, 2048)
			_, rd, _ := benchTree(b, lc, 50_000, func(i int) []byte {
				if i%4 == 0 {
					return big
				}
				return []byte(fmt.Sprintf("rdata-%032d", i))
			})
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				pages, runs := 0, 0
				err := rd.Reach(func(node.UnitID, int) { pages++ }, func(node.UnitID, int) { runs++ })
				if err != nil || pages == 0 || runs == 0 {
					b.Fatalf("reach: %v pages=%d runs=%d", err, pages, runs)
				}
			}
		})
	}
}

// boolDepth maps the bench variant's sidecar toggle onto the
// chain-depth config (true = the single-sidecar shape).
func boolDepth(b bool) int {
	if b {
		return 1
	}
	return 0
}

// BenchmarkDropExtents drops a tree whose values live in extents: the
// drop retires every run, and a retirement reads each run's head to
// agree on its length — cold heads, one page read (and, with
// checksums, one digest) per extent.
// BenchmarkDropTailTree drops a small tree whose pages sit past a
// large one — the arm that sees a retirement set sized by the file
// rather than the tree, which BenchmarkDropExtents cannot (its tree
// fills its file).
func BenchmarkDropTailTree(b *testing.B) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, Checksums: true}
	m := newMemPager()
	m.next += 1 << 26 // the tree's pages past 64 Mi units of file
	for b.Loop() {
		b.StopTimer()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m, nil)
		for i := 0; i < 50; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("s%06d", i)), []byte("v")); err != nil {
				b.Fatal(err)
			}
		}
		m.commitAll()
		w := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, tr.Root(), m, nil)
		b.StartTimer()
		if err := w.Drop(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDropExtents(b *testing.B) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, Checksums: true}
	val := bytes.Repeat([]byte{'v'}, 5000)
	for b.Loop() {
		b.StopTimer()
		m := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m, nil)
		for i := 0; i < 2000; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), val); err != nil {
				b.Fatal(err)
			}
		}
		m.commitAll()
		w := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, tr.Root(), m, nil)
		b.StartTimer()
		if err := w.Drop(); err != nil {
			b.Fatal(err)
		}
	}
}
