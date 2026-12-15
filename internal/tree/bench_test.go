package tree

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sort"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

const benchProbeMask = (1 << 16) - 1

func appendPadDec(dst []byte, v uint64, width int) []byte {
	var tmp [20]byte
	i := len(tmp)
	for v >= 10 {
		i--
		tmp[i] = byte('0' + v%10)
		v /= 10
	}
	i--
	tmp[i] = byte('0' + v)
	for pad := width - (len(tmp) - i); pad > 0; pad-- {
		dst = append(dst, '0')
	}
	return append(dst, tmp[i:]...)
}

func appendPadHex(dst []byte, v uint64, width int) []byte {
	const hex = "0123456789abcdef"
	var tmp [16]byte
	i := len(tmp)
	for v >= 16 {
		i--
		tmp[i] = hex[v&0xf]
		v >>= 4
	}
	i--
	tmp[i] = hex[v]
	for pad := width - (len(tmp) - i); pad > 0; pad-- {
		dst = append(dst, '0')
	}
	return append(dst, tmp[i:]...)
}

// benchTree builds an n-entry tree over the arena pager and returns a
// committed reader plus the key set. val shapes each entry's value
// (nil = the default small inline rdata).
func benchTree(b *testing.B, lc layoutCase, n int, val func(i int) []byte) (*memPager, *Tree, [][]byte) {
	b.Helper()
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	m := newBenchMemPager()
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
//
//gofresh:pure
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
				idxs := make([]int, benchProbeMask+1)
				for i := range idxs {
					idxs[i] = rng.IntN(len(keys))
				}
				var sink int
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; b.Loop(); i++ {
					k := keys[idxs[i&benchProbeMask]]
					v, ok, err := rd.Get(k)
					if err != nil || !ok || len(v) == 0 {
						b.Fatalf("get %s: %v %v", k, ok, err)
					}
					sink += len(v)
				}
				runtime.KeepAlive(sink)
			})
		}
	}
}

// BenchmarkTreePut is the batch-local upsert path over a committed
// tree: shadow descent (amortizing to in-place after the first touch),
// splice, occasional split.
//
//gofresh:pure
func BenchmarkTreePut(b *testing.B) {
	payload := []byte("payload-0123456789")
	for _, lc := range layoutCases()[:2] {
		b.Run(lc.name, func(b *testing.B) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16}
			m, rd, _ := benchTree(b, lc, 100_000, nil)
			tr := NewWriter(cfg, lc.leaf, lc.branch, rd.Root(), m, nil)
			var kbuf [64]byte
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				k := append(kbuf[:0], "zone"...)
				k = appendPadDec(k, uint64(i%8), 2)
				k = append(k, ".example.com/host-"...)
				k = appendPadDec(k, uint64(i), 6)
				k = append(k, "/TXT"...)
				if err := tr.Put(k, payload); err != nil {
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
//
//gofresh:pure
func BenchmarkTreeDensePut(b *testing.B) {
	val := []byte("v")
	for _, g := range []struct {
		name       string
		page, plen int
	}{{"p4k-700", 4096, 700}, {"p64k-1500", 65536, 1500}} {
		prefix := strings.Repeat("k", g.plen)
		for _, lc := range layoutCases()[:2] {
			b.Run(g.name+"/"+lc.name, func(b *testing.B) {
				cfg := node.Config{PageSize: g.page, GroupTarget: 16}
				m := newBenchMemPager()
				tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
				rng := rand.New(rand.NewPCG(1, 1))
				nums := make([]uint32, benchProbeMask+1)
				for i := range nums {
					nums[i] = uint32(rng.IntN(1 << 24))
				}
				kbuf := make([]byte, 0, g.plen+16)
				kbuf = append(kbuf, prefix...)
				kbuf = append(kbuf, '/')
				baseLen := len(kbuf)
				iters := 0
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					k := appendPadDec(kbuf[:baseLen], uint64(nums[iters&benchProbeMask]), 8)
					if err := tr.Put(k, val); err != nil {
						b.Fatal(err)
					}
					iters++
				}
				b.ReportMetric(float64(tr.splitEscalations)/float64(max(1, iters)), "escalations/op")
			})
		}
	}
}

// BenchmarkTreeAscendingPut is the append workload: right-edge splits,
// rightmost descent.
//
//gofresh:pure
func BenchmarkTreeAscendingPut(b *testing.B) {
	val := []byte("0123456789abcdef")
	for _, lc := range layoutCases()[:2] {
		b.Run(lc.name, func(b *testing.B) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16}
			m := newBenchMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
			var kbuf [32]byte
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				k := appendPadDec(append(kbuf[:0], "chg/"...), uint64(i), 16)
				if err := tr.Put(k, val); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkCursorScan is full-tree iteration throughput.
//
//gofresh:pure
func BenchmarkCursorScan(b *testing.B) {
	for _, lc := range layoutCases()[:2] {
		b.Run(lc.name, func(b *testing.B) {
			_, rd, _ := benchTree(b, lc, 100_000, nil)
			cur := rd.Cursor()
			b.ReportAllocs()
			b.ResetTimer()
			n := 0
			for b.Loop() {
				if !cur.Valid() {
					if !cur.First() {
						b.Fatal(cur.Err())
					}
				}
				n += len(cur.Key())
				if !cur.Next() {
					cur.Reset(rd)
				}
			}
			_ = n
		})
	}
}

// BenchmarkSeekGE is cold-position latency.
//
//gofresh:pure
func BenchmarkSeekGE(b *testing.B) {
	for _, lc := range layoutCases()[:2] {
		b.Run(lc.name, func(b *testing.B) {
			_, rd, keys := benchTree(b, lc, 100_000, nil)
			rng := rand.New(rand.NewPCG(5, 6))
			idxs := make([]int, benchProbeMask+1)
			for i := range idxs {
				idxs[i] = rng.IntN(len(keys))
			}
			cur := rd.Cursor()
			var sink int
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				if !cur.SeekGE(keys[idxs[i&benchProbeMask]]) {
					b.Fatal(cur.Err())
				}
				sink += len(cur.Key())
			}
			runtime.KeepAlive(sink)
		})
	}
}

// BenchmarkSeekLT measures strict-predecessor seek latency across plain
// and sidecar-buffered trees (DNSSEC NSEC/NSEC3 and reverse-scan entry).
//
//gofresh:pure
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
			m := newBenchMemPager()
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
			idxs := make([]int, benchProbeMask+1)
			for i := range idxs {
				idxs[i] = 1 + rng.IntN(len(keys)-1)
			}
			var sink int
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				k := keys[idxs[i&benchProbeMask]]
				if !cur.SeekLT(k) {
					b.Fatal(cur.Err())
				}
				sink += len(cur.Key())
			}
			runtime.KeepAlive(sink)
		})
	}
}

// BenchmarkSuffixNextLogical measures combined SetSuffixBounds pruning
// and NextLogical version collapse across plain and buffered trees.
// Rows are partitioned into 10 suffix epochs encoded in the leading
// 8-byte suffix prefix (REQ-format-suffix-bounds), so [700, 799] prunes
// 90% of leaves/subtrees via page suffix bounds while collapsing 20
// versions per row across the matching 100 rows.
//
//gofresh:pure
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
			m := newBenchMemPager()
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
			for b.Loop() {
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
//
//gofresh:pure
func BenchmarkCorrelatedGets(b *testing.B) {
	_, rd, keys := benchTree(b, layoutCases()[0], 100_000, nil)
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i], keys[j]) < 0 })
	rng := rand.New(rand.NewPCG(7, 8))
	bases := make([]int, benchProbeMask+1)
	for i := range bases {
		bases[i] = rng.IntN(len(keys) - 8)
	}
	var sink int
	b.ReportAllocs()
	b.ResetTimer()
	var base int
	for i := 0; b.Loop(); i++ {
		if i&7 == 0 {
			base = bases[(i>>3)&benchProbeMask]
		}
		v, ok, err := rd.Get(keys[base+(i&7)])
		if !ok || err != nil {
			b.Fatal(ok, err)
		}
		sink += len(v)
	}
	runtime.KeepAlive(sink)
}

//gofresh:pure
func BenchmarkScatteredGets(b *testing.B) {
	_, rd, keys := benchTree(b, layoutCases()[0], 100_000, nil)
	rng := rand.New(rand.NewPCG(9, 10))
	idxs := make([]int, benchProbeMask+1)
	for i := range idxs {
		idxs[i] = rng.IntN(len(keys))
	}
	var sink int
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		v, ok, err := rd.Get(keys[idxs[i&benchProbeMask]])
		if !ok || err != nil {
			b.Fatal(ok, err)
		}
		sink += len(v)
	}
	runtime.KeepAlive(sink)
}

// BenchmarkNextLogicalCollapse measures version-collapse against the
// plain scan on a version-heavy tree: 2000 logical keys x 50 versions.
// The delta-header skip's candidate win is the gap between these two.
//
//gofresh:pure
func BenchmarkNextLogicalCollapse(b *testing.B) {
	const w = 12
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, SuffixWidth: w}
	lc := layoutCases()[0]
	m := newBenchMemPager()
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
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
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
				cur.Reset(rd)
			}
		}
		b.ReportMetric(50, "versions/row")
	})
	b.Run("plain-scan", func(b *testing.B) {
		cur := rd.Cursor()
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if !cur.Valid() {
				if !cur.First() {
					b.Fatal(cur.Err())
				}
			}
			if !cur.Next() {
				cur.Reset(rd)
			}
		}
	})
}

// BenchmarkSuffixWritePath measures put throughput on a suffix tree —
// the workload where branch-bounds maintenance (widen per level,
// recompute per rebuild) is on the write path.
//
//gofresh:pure
func BenchmarkSuffixWritePath(b *testing.B) {
	const w = 12
	payload := []byte("payload-16bytes!")
	for _, width := range []int{0, w} {
		b.Run(fmt.Sprintf("suffix-%d", width), func(b *testing.B) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, SuffixWidth: width}
			lc := layoutCases()[0]
			m := newBenchMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
			rng := rand.New(rand.NewPCG(11, 12))
			rows := make([]uint32, benchProbeMask+1)
			for i := range rows {
				rows[i] = uint32(rng.IntN(100_000))
			}
			var kbuf [32]byte
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				k := appendPadDec(append(kbuf[:0], "row/"...), uint64(rows[i&benchProbeMask]), 6)
				k = append(k, '/')
				var sfx [w]byte
				binary.BigEndian.PutUint64(sfx[w-8:], uint64(i))
				k = append(k, sfx[:]...)
				if err := tr.Put(k, payload); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkAbsentCorrelated is the NXDOMAIN shape: clusters of absent
// probes falling in one leaf's range — the containment bounds' target.
//
//gofresh:pure
func BenchmarkAbsentCorrelated(b *testing.B) {
	_, rd, keys := benchTree(b, layoutCases()[0], 100_000, nil)
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i], keys[j]) < 0 })
	probes := make([][]byte, len(keys))
	for i, k := range keys {
		probes[i] = append(bytes.Clone(k), '~')
	}
	rng := rand.New(rand.NewPCG(13, 14))
	bases := make([]int, benchProbeMask+1)
	for i := range bases {
		bases[i] = rng.IntN(len(probes) - 8)
	}
	b.ReportAllocs()
	b.ResetTimer()
	var base int
	for i := 0; b.Loop(); i++ {
		if i&7 == 0 {
			base = bases[(i>>3)&benchProbeMask]
		}
		if _, ok, err := rd.Get(probes[base+(i&7)]); ok || err != nil {
			b.Fatal(ok, err)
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
// saving I/O. Measured at depth 3 with 8-op commits; CoW checkpoint
// rewind bounds arena growth without StopTimer rebuilds.
func benchWritePair(b *testing.B, name string, key func(dst []byte, i int) []byte) {
	seedVal := []byte("seed-value-0000")
	benchVal := []byte("bench-value-000")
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
			m := newBenchMemPager()
			tr := NewWriter(cfg, node.LeafInterleaved{}, v.branch, 0, m, nil)
			var kbuf [64]byte
			for i := 0; i < 30000; i++ {
				if err := tr.Put(key(kbuf[:0], i), seedVal); err != nil {
					b.Fatal(err)
				}
			}
			m.commitAll()
			baseRoot := tr.Root()
			cp := m.save()
			tr.ResetWriter(cfg, node.LeafInterleaved{}, v.branch, baseRoot, m, nil)
			pages, ops := 0, 0
			start := m.next
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				if err := tr.Put(key(kbuf[:0], 30000+i), benchVal); err != nil {
					b.Fatal(err)
				}
				ops++
				if i%8 == 7 {
					m.commitAll()
					tr.ResetWriter(cfg, node.LeafInterleaved{}, v.branch, tr.Root(), m, nil)
				}
				if m.next > 50000 {
					pages += int(m.next - start)
					m.restore(cp)
					tr.ResetWriter(cfg, node.LeafInterleaved{}, v.branch, baseRoot, m, nil)
					start = m.next
				}
			}
			pages += int(m.next - start)
			b.ReportMetric(float64(pages)/float64(max(1, ops)), "pages/op")
		})
	}
}

//gofresh:pure
func BenchmarkWriteScattered(b *testing.B) {
	benchWritePair(b, "scattered", func(dst []byte, i int) []byte {
		dst = append(dst, "post/"...)
		dst = appendPadHex(dst, uint64(i)*2654435761, 16)
		dst = append(dst, '/')
		return appendPadHex(dst, uint64(i)*0x9E3779B9, 16)
	})
}

//gofresh:pure
func BenchmarkWriteBurstLocal(b *testing.B) {
	benchWritePair(b, "burstlocal", func(dst []byte, i int) []byte {
		dst = append(dst, "burst/"...)
		dst = appendPadDec(dst, uint64(i/512), 5)
		dst = append(dst, '/')
		return appendPadDec(dst, uint64(i%512), 4)
	})
}

//gofresh:pure
func BenchmarkWriteHotspot(b *testing.B) {
	benchWritePair(b, "hotspot", func(dst []byte, i int) []byte {
		if i < 30000 {
			dst = append(dst, "hot/wide/"...)
			return appendPadDec(dst, uint64(i), 8)
		}
		dst = append(dst, "hot/band/"...)
		return appendPadDec(dst, uint64(i%192), 3)
	})
}

// BenchmarkBufferedGet prices the read tax of consulting buffers along
// the descent (plain twin = the zero-tax baseline).
//
//gofresh:pure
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
			m := newBenchMemPager()
			tr := NewWriter(cfg, node.LeafInterleaved{}, v.branch, 0, m, nil)
			keys := make([][]byte, 30000)
			for i := range keys {
				keys[i] = []byte(fmt.Sprintf("post/%08x", uint32(i*2654435761)))
				if err := tr.Put(keys[i], []byte("value-00000000")); err != nil {
					b.Fatal(err)
				}
			}
			m.commitAll()
			rd := NewReader(cfg, node.LeafInterleaved{}, v.branch, tr.Root(), m)
			var sink int
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				val, ok, err := rd.Get(keys[i%len(keys)])
				if !ok || err != nil {
					b.Fatal(ok, err)
				}
				sink += len(val)
			}
			runtime.KeepAlive(sink)
		})
	}
}

// BenchmarkBufferedScan prices the merge cursor against the plain
// cursor on identical content.
//
//gofresh:pure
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
			m := newBenchMemPager()
			tr := NewWriter(cfg, node.LeafInterleaved{}, v.branch, 0, m, nil)
			for i := 0; i < 30000; i++ {
				k := []byte(fmt.Sprintf("post/%08x", uint32(i*2654435761)))
				if err := tr.Put(k, []byte("value-00000000")); err != nil {
					b.Fatal(err)
				}
			}
			m.commitAll()
			rd := NewReader(cfg, node.LeafInterleaved{}, v.branch, tr.Root(), m)
			c := rd.Cursor()
			var sink int
			b.ReportAllocs()
			b.ResetTimer()
			ents := 0
			for b.Loop() {
				for ok := c.First(); ok; ok = c.Next() {
					ents++
					sink += len(c.Key())
				}
				if c.Err() != nil {
					b.Fatal(c.Err())
				}
			}
			runtime.KeepAlive(sink)
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(max(1, ents)), "ns/entry")
		})
	}
}

// BenchmarkDeleteRange: purging one prefix (a tenth of the tree) via
// the structural range delete versus the same purge as per-key
// deletes, plus a 64-key boundary window. Base committed pages are
// immutable under CoW, so rewinding memPager resets the 100k-key tree
// in nanoseconds with zero StopTimer rebuilds and pure DeleteRange
// profiles.
//
//gofresh:pure
func BenchmarkDeleteRange(b *testing.B) {
	const n = 100000
	cfg := node.Config{PageSize: 4096, GroupTarget: 16}
	buildCommitted := func(b *testing.B) (*memPager, node.UnitID, memCheckpoint) {
		b.Helper()
		m := newBenchMemPager()
		tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, 0, m, nil)
		val := []byte("v")
		var kbuf [16]byte
		for i := 0; i < n; i++ {
			k := append(kbuf[:0], 'z')
			k = appendPadDec(k, uint64(i%10), 2)
			k = append(k, '/')
			k = appendPadDec(k, uint64(i), 6)
			if err := tr.Put(k, val); err != nil {
				b.Fatal(err)
			}
		}
		m.commitAll()
		return m, tr.Root(), m.save()
	}
	b.Run("range", func(b *testing.B) {
		m, baseRoot, cp := buildCommitted(b)
		tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, baseRoot, m, nil)
		lo := []byte("z04/")
		hi := []byte("z05/")
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			m.restore(cp)
			tr.ResetWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, baseRoot, m, nil)
			if err := tr.DeleteRange(lo, hi); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("perkey", func(b *testing.B) {
		m, baseRoot, cp := buildCommitted(b)
		tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, baseRoot, m, nil)
		keys := make([][]byte, 0, n/10)
		for j := 4; j < n; j += 10 {
			keys = append(keys, []byte(fmt.Sprintf("z04/%06d", j)))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			m.restore(cp)
			tr.ResetWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, baseRoot, m, nil)
			for _, k := range keys {
				if _, err := tr.Delete(k); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	// 64-key window form: boundary leaf/branch work only, rewound each
	// iteration so every op deletes 64 live keys instead of an already
	// emptied span.
	b.Run("window64", func(b *testing.B) {
		m, baseRoot, cp := buildCommitted(b)
		tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, baseRoot, m, nil)
		type span struct{ lo, hi []byte }
		var windows []span
		for z := 0; z < 10; z++ {
			for base := 0; base+640 <= n; base += 640 {
				windows = append(windows, span{
					lo: []byte(fmt.Sprintf("z%02d/%06d", z, base)),
					hi: []byte(fmt.Sprintf("z%02d/%06d", z, base+640)),
				})
			}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			m.restore(cp)
			tr.ResetWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, baseRoot, m, nil)
			w := windows[i%len(windows)]
			if err := tr.DeleteRange(w.lo, w.hi); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkBufferedGetPolicy prices point reads through message
// buffers across the flush-policy matrix: in-band hits pay the run
// search, out-of-band misses are what the fence exists to skip, and a
// linked sidecar adds a second run to consult.
//
//gofresh:pure
func BenchmarkBufferedGetPolicy(b *testing.B) {
	outKeys := make([][]byte, 30000)
	for i := range outKeys {
		outKeys[i] = []byte(fmt.Sprintf("post/%016x", uint64(i)*2654435761))
	}
	inKeys := make([][]byte, 200)
	for i := range inKeys {
		inKeys[i] = []byte(fmt.Sprintf("hot/%08d", i))
	}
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
		m := newBenchMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
		for _, k := range outKeys {
			if err := tr.Put(k, []byte("seed-value-0000")); err != nil {
				b.Fatal(err)
			}
		}
		// A band of buffered (undrained) writes clustered under one
		// prefix: reads inside the band are in-band for the fence,
		// reads of seeded keys elsewhere are out-of-band.
		for _, k := range inKeys {
			if err := tr.Put(k, []byte("hot-value")); err != nil {
				b.Fatal(err)
			}
		}
		m.commitAll()
		rd := NewReader(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, tr.Root(), m)
		b.Run("outofband/"+v.name, func(b *testing.B) {
			var sink int
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				val, ok, err := rd.Get(outKeys[i%len(outKeys)])
				if !ok || err != nil {
					b.Fatal(ok, err)
				}
				sink += len(val)
			}
			runtime.KeepAlive(sink)
		})
		b.Run("inband/"+v.name, func(b *testing.B) {
			var sink int
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				val, ok, err := rd.Get(inKeys[i%len(inKeys)])
				if !ok || err != nil {
					b.Fatal(ok, err)
				}
				sink += len(val)
			}
			runtime.KeepAlive(sink)
		})
	}
}

// BenchmarkReach is the structural walk over a committed tree —
// the sweep's mark phase and the scrub's itinerary ride it. Values
// alternate inline and extent-backed so the walk pays both the child
// descent and the extent-reference scan; the header-only typed scans
// are what keep this off the decode path.
//
//gofresh:pure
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
			var pages, runs int
			onPage := func(node.UnitID, int) { pages++ }
			onRun := func(node.UnitID, int) { runs++ }
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				pages, runs = 0, 0
				err := rd.Reach(onPage, onRun)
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

// BenchmarkDropTailTree drops a small tree whose pages sit past a
// large one — the arm that sees a retirement set sized by the file
// rather than the tree, which BenchmarkDropExtents cannot (its tree
// fills its file). Drop never mutates committed pages, so rewinding
// memPager avoids per-iteration tree rebuilds and StopTimer pauses.
//
//gofresh:pure
func BenchmarkDropTailTree(b *testing.B) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, Checksums: true}
	m := newBenchMemPager()
	m.next += 1 << 26 // the tree's pages past 64 Mi units of file
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m, nil)
	for i := 0; i < 50; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("s%06d", i)), []byte("v")); err != nil {
			b.Fatal(err)
		}
	}
	m.commitAll()
	root := tr.Root()
	cp := m.save()
	w := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, root, m, nil)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		m.restore(cp)
		w.ResetWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, root, m, nil)
		if err := w.Drop(); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkDropExtents drops a tree whose values live in extents: the
// drop retires every run over a committed fixture rewound via CoW
// checkpoint, avoiding 10 MiB of per-iteration extent allocation noise.
//
//gofresh:pure
func BenchmarkDropExtents(b *testing.B) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, Checksums: true}
	val := bytes.Repeat([]byte{'v'}, 5000)
	m := newBenchMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m, nil)
	for i := 0; i < 2000; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), val); err != nil {
			b.Fatal(err)
		}
	}
	m.commitAll()
	root := tr.Root()
	cp := m.save()
	w := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, root, m, nil)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		m.restore(cp)
		w.ResetWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, root, m, nil)
		if err := w.Drop(); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkCursorReverseScan measures full-tree reverse iteration (Last + Prev)
// across plain, buffered, and sidecar-buffered trees.
//
//gofresh:pure
func BenchmarkCursorReverseScan(b *testing.B) {
	for _, v := range []struct {
		name    string
		branch  Branch
		sidecar int
	}{
		{"plain", node.BranchSegregated{}, 0},
		{"buffered", node.BranchBuffered{}, 0},
		{"buffered-sidecar", node.BranchBuffered{}, 1},
	} {
		b.Run(v.name, func(b *testing.B) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: v.sidecar, BufferFence: true}
			m := newBenchMemPager()
			tr := NewWriter(cfg, node.LeafSegregated{}, v.branch, 0, m, nil)
			for i := 0; i < 30_000; i++ {
				k := []byte(fmt.Sprintf("post/%08x", uint32(i*2654435761)))
				if err := tr.Put(k, []byte("value-00000000")); err != nil {
					b.Fatal(err)
				}
			}
			m.commitAll()
			rd := NewReader(cfg, node.LeafSegregated{}, v.branch, tr.Root(), m)
			c := rd.Cursor()
			var sink int
			b.ReportAllocs()
			b.ResetTimer()
			ents := 0
			for b.Loop() {
				for ok := c.Last(); ok; ok = c.Prev() {
					ents++
					sink += len(c.Key())
				}
				if c.Err() != nil {
					b.Fatal(c.Err())
				}
			}
			runtime.KeepAlive(sink)
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(max(1, ents)), "ns/entry")
		})
	}
}

// BenchmarkTreeLoad measures standalone bottom-up sorted Tree.Load over
// memPager across interleaved and segregated leaves.
//
//gofresh:pure
func BenchmarkTreeLoad(b *testing.B) {
	const n = 50_000
	type kv struct{ k, v []byte }
	pairs := make([]kv, n)
	for i := range pairs {
		pairs[i] = kv{
			k: []byte(fmt.Sprintf("zone%02d.example.com/host-%06d/A", i/6250, i)),
			v: []byte("rdata-0123456789abcdef0123456789"),
		}
	}
	for _, lc := range layoutCases()[:2] {
		b.Run(lc.name, func(b *testing.B) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16}
			m := newBenchMemPager()
			cp := m.save()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
			b.ReportAllocs()
			b.ResetTimer()
			iters := 0
			for b.Loop() {
				m.restore(cp)
				tr.ResetWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
				idx := 0
				if err := tr.Load(func() ([]byte, []byte, bool, error) {
					if idx >= len(pairs) {
						return nil, nil, false, nil
					}
					p := pairs[idx]
					idx++
					return p.k, p.v, true, nil
				}); err != nil {
					b.Fatal(err)
				}
				iters++
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(max(1, iters)*n), "ns/pair")
		})
	}
}

// BenchmarkBufferedCursorOps exercises SeekGE, SeekLT, ReverseScan, and
// Prev<->Next DirectionSwitch across empty-buffer (Load-built) versus
// populated-sidecar-and-tombstone BranchBuffered trees.
//
//gofresh:pure
func BenchmarkBufferedCursorOps(b *testing.B) {
	const baseN = 30_000
	baseKeys := make([][]byte, baseN)
	for i := range baseKeys {
		baseKeys[i] = []byte(fmt.Sprintf("acct/%08d/entry", i))
	}
	val := []byte("payload-0123456789abcdef")
	updVal := []byte("updated-fedcba9876543210")

	for _, mode := range []struct {
		name     string
		populate bool
	}{
		{"empty-buf", false},
		{"populated-sidecar-tombstone", true},
	} {
		b.Run(mode.name, func(b *testing.B) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: 1, BufferFence: true}
			m := newBenchMemPager()
			tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, 0, m, nil)
			loadIdx := 0
			if err := tr.Load(func() ([]byte, []byte, bool, error) {
				if loadIdx >= len(baseKeys) {
					return nil, nil, false, nil
				}
				k := baseKeys[loadIdx]
				loadIdx++
				return k, val, true, nil
			}); err != nil {
				b.Fatal(err)
			}
			m.commitAll()

			liveCount := baseN
			if mode.populate {
				tr = NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, tr.Root(), m, nil)
				for j := 0; j < 3_000; j++ {
					idx := int((uint64(j)*2654435761)%uint64(baseN-4)) + 2
					if j%3 == 0 {
						del, err := tr.Delete(baseKeys[idx])
						if err != nil {
							b.Fatal(err)
						}
						if del {
							liveCount--
						}
					} else {
						if err := tr.Put(baseKeys[idx], updVal); err != nil {
							b.Fatal(err)
						}
					}
				}
				m.commitAll()
			}
			rd := NewReader(cfg, node.LeafSegregated{}, node.BranchBuffered{}, tr.Root(), m)
			rng := rand.New(rand.NewPCG(31, 32))
			geProbes := make([][]byte, benchProbeMask+1)
			ltProbes := make([][]byte, benchProbeMask+1)
			midProbes := make([][]byte, benchProbeMask+1)
			for i := 0; i <= benchProbeMask; i++ {
				geProbes[i] = baseKeys[rng.IntN(baseN-100)]
				ltProbes[i] = baseKeys[100+rng.IntN(baseN-100)]
				midProbes[i] = baseKeys[200+rng.IntN(baseN-400)]
			}

			b.Run("SeekGE", func(b *testing.B) {
				cur := rd.Cursor()
				var sink int
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; b.Loop(); i++ {
					if !cur.SeekGE(geProbes[i&benchProbeMask]) {
						b.Fatal(cur.Err())
					}
					sink += len(cur.Key())
				}
				runtime.KeepAlive(sink)
			})
			b.Run("SeekLT", func(b *testing.B) {
				cur := rd.Cursor()
				var sink int
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; b.Loop(); i++ {
					if !cur.SeekLT(ltProbes[i&benchProbeMask]) {
						b.Fatal(cur.Err())
					}
					sink += len(cur.Key())
				}
				runtime.KeepAlive(sink)
			})
			b.Run("ReverseScan", func(b *testing.B) {
				cur := rd.Cursor()
				var sink int
				ents := 0
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					n := 0
					for ok := cur.Last(); ok; ok = cur.Prev() {
						n++
						sink += len(cur.Key())
					}
					if cur.Err() != nil || n != liveCount {
						b.Fatalf("n=%d want=%d err=%v", n, liveCount, cur.Err())
					}
					ents += n
				}
				runtime.KeepAlive(sink)
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(max(1, ents)), "ns/entry")
			})
			b.Run("DirectionSwitch", func(b *testing.B) {
				cur := rd.Cursor()
				var sink int
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; b.Loop(); i++ {
					if !cur.SeekGE(midProbes[i&benchProbeMask]) {
						b.Fatal(cur.Err())
					}
					sink += len(cur.Key())
					if !cur.Next() {
						b.Fatal(cur.Err())
					}
					sink += len(cur.Key())
					if !cur.Prev() {
						b.Fatal(cur.Err())
					}
					sink += len(cur.Key())
					if !cur.Next() {
						b.Fatal(cur.Err())
					}
					sink += len(cur.Key())
				}
				runtime.KeepAlive(sink)
			})
		})
	}
}

// BenchmarkBufferedFlushAndDelete prices sustained Put + Delete tombstone
// churn forcing BranchBuffered buffer drains, sidecar spills, and leaf
// splits/rebuilds.
//
//gofresh:pure
func BenchmarkBufferedFlushAndDelete(b *testing.B) {
	const seedN = 20_000
	seedKeys := make([][]byte, seedN)
	for i := range seedKeys {
		seedKeys[i] = []byte(fmt.Sprintf("kv/%08x", uint32(i*2654435761)))
	}
	val := []byte("val-0123456789abcdef01234567")
	for _, v := range []struct {
		name    string
		sidecar int
	}{
		{"base", 0},
		{"sidecar", 1},
	} {
		b.Run(v.name, func(b *testing.B) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: v.sidecar, BufferFence: true}
			m := newBenchMemPager()
			tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, 0, m, nil)
			for _, k := range seedKeys {
				if err := tr.Put(k, val); err != nil {
					b.Fatal(err)
				}
			}
			m.commitAll()
			baseRoot := tr.Root()
			cp := m.save()
			tr.ResetWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, baseRoot, m, nil)

			var kbuf [32]byte
			pages, ops := 0, 0
			start := m.next
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				if i&1 == 0 {
					k := append(kbuf[:0], "kv/"...)
					k = appendPadHex(k, uint64(seedN+i)*2654435761, 8)
					if err := tr.Put(k, val); err != nil {
						b.Fatal(err)
					}
				} else {
					if _, err := tr.Delete(seedKeys[(i>>1)%len(seedKeys)]); err != nil {
						b.Fatal(err)
					}
				}
				ops++
				if m.next > 45_000 {
					pages += int(m.next - start)
					m.restore(cp)
					tr.ResetWriter(cfg, node.LeafSegregated{}, node.BranchBuffered{}, baseRoot, m, nil)
					start = m.next
				}
			}
			pages += int(m.next - start)
			b.ReportMetric(float64(pages)/float64(max(1, ops)), "pages/op")
		})
	}
}

// BenchmarkScrubRecords measures ScrubRecordsContext structural validation across
// plain, suffix, overflow-extent, and BranchBuffered trees.
//
//gofresh:pure
func BenchmarkScrubRecords(b *testing.B) {
	runCase := func(b *testing.B, rd *Tree, wantRuns bool) {
		var pages, runs, leaves int
		var byteSink int
		onPage := func(node.UnitID, int) error {
			pages++
			return nil
		}
		onRun := func(node.UnitID, int) {
			runs++
		}
		onLeaf := func(_ node.UnitID, lb []byte) {
			leaves++
			byteSink += len(lb)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			pages, runs, leaves = 0, 0, 0
			if err := rd.ScrubRecordsContext(nil, onPage, onRun, onLeaf, nil); err != nil {
				b.Fatal(err)
			}
			if pages == 0 || leaves == 0 || (wantRuns && runs == 0) {
				b.Fatalf("pages=%d leaves=%d runs=%d", pages, leaves, runs)
			}
		}
		runtime.KeepAlive(byteSink)
	}

	b.Run("plain", func(b *testing.B) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 16, Checksums: true}
		m := newBenchMemPager()
		tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, 0, m, nil)
		for i := 0; i < 20_000; i++ {
			k := []byte(fmt.Sprintf("plain/%08d", i))
			if err := tr.Put(k, []byte("val-0123456789abcdef")); err != nil {
				b.Fatal(err)
			}
		}
		m.commitAll()
		rd := NewReader(cfg, node.LeafSegregated{}, node.BranchSegregated{}, tr.Root(), m)
		runCase(b, rd, false)
	})

	b.Run("suffix", func(b *testing.B) {
		const w = 12
		cfg := node.Config{PageSize: 4096, GroupTarget: 16, SuffixWidth: w, Checksums: true}
		m := newBenchMemPager()
		tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, 0, m, nil)
		for i := 0; i < 20_000; i++ {
			k := append([]byte(fmt.Sprintf("sfx/%08d/", i)), make([]byte, w)...)
			binary.BigEndian.PutUint64(k[len(k)-w:], uint64(i))
			if err := tr.Put(k, []byte("val-0123456789abcdef")); err != nil {
				b.Fatal(err)
			}
		}
		m.commitAll()
		rd := NewReader(cfg, node.LeafSegregated{}, node.BranchSegregated{}, tr.Root(), m)
		runCase(b, rd, false)
	})

	b.Run("overflow", func(b *testing.B) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 16, Checksums: true}
		m := newBenchMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchSegregated{}, 0, m, nil)
		big := bytes.Repeat([]byte{0x42}, 5000)
		small := []byte("inline-0123456789")
		for i := 0; i < 5_000; i++ {
			v := small
			if i%4 == 0 {
				v = big
			}
			if err := tr.Put([]byte(fmt.Sprintf("ovf/%08d", i)), v); err != nil {
				b.Fatal(err)
			}
		}
		m.commitAll()
		rd := NewReader(cfg, node.LeafInterleaved{}, node.BranchSegregated{}, tr.Root(), m)
		runCase(b, rd, true)
	})

	b.Run("buffered", func(b *testing.B) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 16, SpillDepth: 1, BufferFence: true, Checksums: true}
		m := newBenchMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
		for i := 0; i < 20_000; i++ {
			k := []byte(fmt.Sprintf("buf/%08x", uint32(i*2654435761)))
			if err := tr.Put(k, []byte("val-0123456789abcdef")); err != nil {
				b.Fatal(err)
			}
		}
		for i := 0; i < 1_000; i++ {
			k := []byte(fmt.Sprintf("buf/%08x", uint32(i*2654435761)))
			if i%2 == 0 {
				if _, err := tr.Delete(k); err != nil {
					b.Fatal(err)
				}
			} else if err := tr.Put(k, []byte("upd-fedcba9876543210")); err != nil {
				b.Fatal(err)
			}
		}
		m.commitAll()
		rd := NewReader(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, tr.Root(), m)
		runCase(b, rd, false)
	})
}

//gofresh:pure
func BenchmarkCursorPrefixAndBounds(b *testing.B) {
	for _, lc := range []struct {
		name   string
		leaf   Leaf
		branch Branch
	}{
		{"ivl-plain", node.LeafInterleaved{}, node.BranchPlain{}},
		{"seg-segb", node.LeafSegregated{}, node.BranchSegregated{}},
		{"ivl-buf", node.LeafInterleaved{}, node.BranchBuffered{}},
	} {
		b.Run(lc.name, func(b *testing.B) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, Checksums: true, BufferFence: true, SpillDepth: 1}
			m := newBenchMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
			for p := 0; p < 100; p++ {
				for i := 0; i < 64; i++ {
					k := []byte(fmt.Sprintf("tenant/%04d/row/%04d", p, i))
					if err := tr.Put(k, []byte("value-payload-0123456789abcdef")); err != nil {
						b.Fatal(err)
					}
				}
			}
			m.commitAll()
			rd := NewReader(cfg, lc.leaf, lc.branch, tr.Root(), m)
			prefix := []byte("tenant/0042/")
			lo := []byte("tenant/0042/row/0000")
			hi := []byte("tenant/0042/row/0064")

			b.Run("SetPrefix", func(b *testing.B) {
				c := rd.Cursor()
				c.SetPrefix(prefix)
				for ok := c.First(); ok; ok = c.Next() {
					_ = c.Key()
				}
				b.ReportAllocs()
				for b.Loop() {
					c.SetPrefix(prefix)
					n := 0
					for ok := c.First(); ok; ok = c.Next() {
						n += len(c.Key())
					}
					if n == 0 || c.Err() != nil {
						b.Fatalf("n=%d err=%v", n, c.Err())
					}
				}
			})

			b.Run("SetBounds", func(b *testing.B) {
				c := rd.Cursor()
				c.SetBounds(lo, hi)
				for ok := c.First(); ok; ok = c.Next() {
					_ = c.Key()
				}
				b.ReportAllocs()
				for b.Loop() {
					c.SetBounds(lo, hi)
					n := 0
					for ok := c.First(); ok; ok = c.Next() {
						n += len(c.Key())
					}
					if n == 0 || c.Err() != nil {
						b.Fatalf("n=%d err=%v", n, c.Err())
					}
				}
			})

			b.Run("ManualSeekAndCompare", func(b *testing.B) {
				c := rd.Cursor()
				if !c.SeekGE(prefix) {
					b.Fatal("warmup SeekGE missed")
				}
				b.ReportAllocs()
				for b.Loop() {
					end, hasEnd := AppendPrefixEnd(nil, prefix)
					n := 0
					for ok := c.SeekGE(prefix); ok; ok = c.Next() {
						k := c.Key()
						if hasEnd && bytes.Compare(k, end) >= 0 {
							break
						}
						n += len(k)
					}
					if n == 0 || c.Err() != nil {
						b.Fatalf("n=%d err=%v", n, c.Err())
					}
				}
			})
		})
	}
}
