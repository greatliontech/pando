package pando

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

// benchDir allocates a benchmark directory on the working directory's real
// filesystem — never TMPDIR, which may be tmpfs where fsync is a no-op and
// CoW filesystem window detection sees tmpfs instead of NVMe storage.
func benchDir(b *testing.B) string {
	b.Helper()
	dir, err := os.MkdirTemp(".", "bench-db-*")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

func appendBenchDec(dst []byte, v uint64, width int) []byte {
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

// benchDB opens a database on the real filesystem — never the build
// directory's tmpfs, which lies about fsync (TempDir honors TMPDIR).
func benchDB(b *testing.B) *DB {
	b.Helper()
	dir := benchDir(b)
	db, err := openOrCreate(filepath.Join(dir, "db.pando"), Options{})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 50_000; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("host-%06d", i)), []byte(fmt.Sprintf("rdata-%032d", i))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}
	return db
}

// BenchmarkViewGet is the end-to-end read path: snapshot acquisition,
// registry lookup, tree open, point get with a borrowed value.
//
//gofresh:pure
func BenchmarkViewGet(b *testing.B) {
	db := benchDB(b)
	rng := rand.New(rand.NewPCG(3, 4))
	keys := make([][]byte, 50_000)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("host-%06d", i))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k := keys[rng.IntN(len(keys))]
		if err := db.View(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			_, ok, err := tr.Get(k)
			if !ok || err != nil {
				return fmt.Errorf("get: %v %v", ok, err)
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkUpdateCommit is one full durable commit per operation: the
// serialized floor (fsync-bound; the group-commit variant amortizes
// it).
//
//gofresh:pure
func BenchmarkUpdateCommit(b *testing.B) {
	db := benchDB(b)
	val := []byte("v")
	var kbuf [16]byte
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k := appendBenchDec(append(kbuf[:0], "k-"...), uint64(i), 9)
		if err := db.Update(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			return tr.Put(k, val)
		}); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	st := db.Stats()
	b.ReportMetric(float64(st.Updates)/float64(max(1, st.Commits)), "updates/commit")
}

// BenchmarkUpdateGroupCommit runs parallel updaters: concurrent
// closures coalesce into shared fsyncs, and per-update latency amortizes
// by the grouping factor.
//
//gofresh:pure
func BenchmarkUpdateGroupCommit(b *testing.B) {
	db := benchDB(b)
	val := []byte("v")
	var seq atomic.Uint64
	b.SetParallelism(8)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var kbuf [16]byte
		for pb.Next() {
			i := seq.Add(1)
			k := appendBenchDec(append(kbuf[:0], "g-"...), i, 9)
			if err := db.Update(func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				return tr.Put(k, val)
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.StopTimer()
	st := db.Stats()
	b.ReportMetric(float64(st.Updates)/float64(max(1, st.Commits)), "updates/commit")
}

// BenchmarkBulkLoad: one commit installing N sorted pairs — the
// zone-transfer / snapshot-install shape — through Load versus the
// same pairs put one by one in one transaction. Pairs are prebuilt as
// byte slices outside the timer and installed into fresh trees on a
// live DB on the real filesystem, with zero StopTimer pauses or string
// allocations inside the timed loop. Reports ns per pair.
//
//gofresh:pure
func BenchmarkBulkLoad(b *testing.B) {
	const n = 100000
	type kv struct{ k, v []byte }
	pairs := make([]kv, n)
	for i := range pairs {
		k := fmt.Sprintf("example.com/host-%07d/A", i)
		pairs[i] = kv{
			k: []byte(k),
			v: []byte("rdata-" + k[len(k)-9:]),
		}
	}
	run := func(b *testing.B, load bool) {
		dir := benchDir(b)
		db, err := openOrCreate(filepath.Join(dir, "bl.pando"), Options{})
		if err != nil {
			b.Fatal(err)
		}
		defer db.Close()
		names := make([]string, max(b.N, 1))
		for i := range names {
			names[i] = fmt.Sprintf("z%06d", i)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			name := names[i]
			if err := db.Update(func(tx *Tx) error {
				tr, err := tx.CreateTree(name, TreeConfig{})
				if err != nil {
					return err
				}
				if load {
					idx := 0
					return tr.Load(func() ([]byte, []byte, bool, error) {
						if idx >= len(pairs) {
							return nil, nil, false, nil
						}
						p := pairs[idx]
						idx++
						return p.k, p.v, true, nil
					})
				}
				for _, p := range pairs {
					if err := tr.Put(p.k, p.v); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/n, "ns/pair")
	}
	b.Run("load", func(b *testing.B) { run(b, true) })
	b.Run("put", func(b *testing.B) { run(b, false) })
}

// BenchmarkScopedParallelApply: N updates with real apply cost (200
// puts each) across 6 disjoint trees, submitted concurrently — scoped
// (parallel apply within batches) versus unscoped (serial apply).
// Workers and tree names/scopes are preallocated outside the timed loop
// and keys format into stack buffers so the measurement prices parallel
// CoW apply + commit rather than goroutine spawn or fmt.Sprintf churn.
//
//gofresh:pure
func BenchmarkScopedParallelApply(b *testing.B) {
	run := func(b *testing.B, scoped bool) {
		const trees, updates, puts = 6, 24, 200
		val := []byte("value-payload-0123456789")
		dir := benchDir(b)
		db, err := openOrCreate(filepath.Join(dir, "sp.pando"), Options{})
		if err != nil {
			b.Fatal(err)
		}
		var treeNames [trees]string
		var scopes [trees][]string
		for i := 0; i < trees; i++ {
			treeNames[i] = fmt.Sprintf("t%d", i)
			scopes[i] = []string{treeNames[i]}
		}
		if err := db.Update(func(tx *Tx) error {
			for i := 0; i < trees; i++ {
				if _, err := tx.CreateTree(treeNames[i], TreeConfig{}); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			db.Close()
			b.Fatal(err)
		}

		var roundCh [updates]chan int
		var doneWg sync.WaitGroup
		var exitWg sync.WaitGroup
		for u := 0; u < updates; u++ {
			roundCh[u] = make(chan int, 1)
			exitWg.Add(1)
			go func(u int, ch <-chan int) {
				defer exitWg.Done()
				name := treeNames[u%trees]
				scope := scopes[u%trees]
				var kbuf [20]byte
				for r := range ch {
					fn := func(tx *Tx) error {
						tr, err := tx.Tree(name)
						if err != nil {
							return err
						}
						for k := 0; k < puts; k++ {
							key := appendBenchDec(append(kbuf[:0], 'r'), uint64(r), 4)
							key = appendBenchDec(append(key, "/u"...), uint64(u), 2)
							key = appendBenchDec(append(key, "/k"...), uint64(k), 3)
							if err := tr.Put(key, val); err != nil {
								return err
							}
						}
						return nil
					}
					var uerr error
					if scoped {
						uerr = db.UpdateScoped(scope, fn)
					} else {
						uerr = db.Update(fn)
					}
					if uerr != nil {
						panic(uerr)
					}
					doneWg.Done()
				}
			}(u, roundCh[u])
		}
		b.Cleanup(func() {
			for u := 0; u < updates; u++ {
				close(roundCh[u])
			}
			exitWg.Wait()
			db.Close()
		})

		b.ReportAllocs()
		b.ResetTimer()
		for r := 0; r < b.N; r++ {
			doneWg.Add(updates)
			for u := 0; u < updates; u++ {
				roundCh[u] <- r
			}
			doneWg.Wait()
		}
	}
	b.Run("scoped", func(b *testing.B) { run(b, true) })
	b.Run("serial", func(b *testing.B) { run(b, false) })
}

// Maintenance-op costs: the sweep's full reachability walk on a
// healthy database, the scrub's re-hash throughput, the converged
// compaction step (pure walk, no movement), and a steady-state
// write+maintain mix where every iteration both fragments and
// compacts — the amortized cost consumers would see from a
// maintenance loop running beside churn.
//
//gofresh:pure
func BenchmarkMaintenance(b *testing.B) {
	seed := func(b *testing.B) *DB {
		b.Helper()
		dir := benchDir(b)
		db, err := openOrCreate(filepath.Join(dir, "maint.pando"), Options{})
		if err != nil {
			b.Fatal(err)
		}
		if err := db.Update(func(tx *Tx) error {
			tr, err := tx.CreateTree("t", TreeConfig{})
			if err != nil {
				return err
			}
			for i := 0; i < 20000; i++ {
				v := fmt.Sprintf("value-%d", i)
				if i%17 == 0 {
					v += string(make([]byte, 2000))
				}
				if err := tr.Put([]byte(fmt.Sprintf("k/%08d", i)), []byte(v)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			db.Close()
			b.Fatal(err)
		}
		return db
	}
	prebuildChurnKeys := func() [][]byte {
		ks := make([][]byte, 19041)
		for i := range ks {
			ks[i] = []byte(fmt.Sprintf("k/%08d", i))
		}
		return ks
	}
	b.Run("sweep-healthy", func(b *testing.B) {
		db := seed(b)
		defer db.Close()
		pages := float64(db.p.HighWater())
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := db.SweepLeaked(); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(pages, "file-pages")
	})
	b.Run("scrub", func(b *testing.B) {
		db := seed(b)
		defer db.Close()
		b.ReportAllocs()
		b.ResetTimer()
		var pages int
		for i := 0; i < b.N; i++ {
			rep, err := db.Scrub()
			if err != nil {
				b.Fatal(err)
			}
			pages = rep.Units
		}
		b.ReportMetric(float64(pages), "pages")
	})
	b.Run("compact-converged", func(b *testing.B) {
		db := seed(b)
		defer db.Close()
		for i := 0; i < 30; i++ {
			if _, err := db.CompactStep(256); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := db.CompactStep(256); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("churn-only", func(b *testing.B) {
		db := seed(b)
		defer db.Close()
		ks := prebuildChurnKeys()
		var vbuf [32]byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := db.Update(func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				lo := (i * 37) % 19000
				if err := tr.DeleteRange(ks[lo], ks[lo+40]); err != nil {
					return err
				}
				for j := 0; j < 40; j++ {
					v := appendBenchDec(append(vbuf[:0], "re-"...), uint64(i), 1)
					v = appendBenchDec(append(v, '-'), uint64(j), 1)
					if err := tr.Put(ks[lo+j], v); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("steady-churn", func(b *testing.B) {
		db := seed(b)
		defer db.Close()
		ks := prebuildChurnKeys()
		var vbuf [32]byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := db.Update(func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				lo := (i * 37) % 19000
				if err := tr.DeleteRange(ks[lo], ks[lo+40]); err != nil {
					return err
				}
				for j := 0; j < 40; j++ {
					v := appendBenchDec(append(vbuf[:0], "re-"...), uint64(i), 1)
					v = appendBenchDec(append(v, '-'), uint64(j), 1)
					if err := tr.Put(ks[lo+j], v); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
			// The loop's cadenced mode — the path production runs
			// every tick; the unconditional public path is the
			// explicit-caller shape and carries no skip dynamics.
			if _, err := db.compactStep(64, true, false); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(db.Stats().RelocatedUnits)/float64(b.N), "relocated/op")
		b.ReportMetric(float64(db.Stats().ReleasedUnits)/float64(b.N), "released/op")
		b.ReportMetric(float64(db.stats.maintSkips.Load())/float64(b.N), "skips/op")
		b.ReportMetric(float64(db.stats.maintTailFree.Load())/float64(b.N), "tailfree/op")
	})
	b.Run("drop", func(b *testing.B) {
		db := seed(b)
		defer db.Close()
		type kv struct{ k, v []byte }
		pairs := make([]kv, 2000)
		for j := range pairs {
			v := fmt.Sprintf("value-%d", j)
			if j%17 == 0 {
				v += string(make([]byte, 2000))
			}
			pairs[j] = kv{
				k: []byte(fmt.Sprintf("d/%08d", j)),
				v: []byte(v),
			}
		}
		pool := min(max(b.N, 1), 256)
		names := make([]string, pool)
		for p := range names {
			names[p] = fmt.Sprintf("d%d", p)
		}
		build := func() error {
			return db.Update(func(tx *Tx) error {
				for _, name := range names {
					tr, err := tx.CreateTree(name, TreeConfig{})
					if err != nil {
						return err
					}
					idx := 0
					if err := tr.Load(func() ([]byte, []byte, bool, error) {
						if idx >= len(pairs) {
							return nil, nil, false, nil
						}
						p := pairs[idx]
						idx++
						return p.k, p.v, true, nil
					}); err != nil {
						return err
					}
				}
				return nil
			})
		}
		if err := build(); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		next := 0
		for i := 0; i < b.N; i++ {
			if next == pool {
				b.StopTimer()
				if err := build(); err != nil {
					b.Fatal(err)
				}
				next = 0
				b.StartTimer()
			}
			name := names[next]
			next++
			if err := db.Update(func(tx *Tx) error { return tx.DropTree(name) }); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkViewParallel hammers concurrent Views — one pin per read,
// the DNS query shape. The striped pin counters exist for exactly
// this profile: a single counter is a shared cache line here.
//
//gofresh:pure
func BenchmarkViewParallel(b *testing.B) {
	db := benchDB(b)
	key := []byte("host-000500")
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := db.View(func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				_, _, err = tr.Get(key)
				return err
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
}
