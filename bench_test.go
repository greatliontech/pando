package pando

import (
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"testing"
)

// benchDB opens a database on the real filesystem — never the build
// directory's tmpfs, which lies about fsync (TempDir honors TMPDIR).
func benchDB(b *testing.B) *DB {
	b.Helper()
	dir, err := os.MkdirTemp(".", "bench-db-*")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { os.RemoveAll(dir) })
	db, err := openOrCreate(dir+"/db.pando", Options{})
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
func BenchmarkViewGet(b *testing.B) {
	db := benchDB(b)
	rng := rand.New(rand.NewPCG(3, 4))
	keys := make([][]byte, 50_000)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("host-%06d", i))
	}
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
func BenchmarkUpdateCommit(b *testing.B) {
	db := benchDB(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := db.Update(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			return tr.Put([]byte(fmt.Sprintf("k-%09d", i)), []byte("v"))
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
func BenchmarkUpdateGroupCommit(b *testing.B) {
	db := benchDB(b)
	var seq atomic.Uint64
	b.SetParallelism(8)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			i := seq.Add(1)
			if err := db.Update(func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				return tr.Put([]byte(fmt.Sprintf("g-%09d", i)), []byte("v"))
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
// same pairs put one by one in one transaction. Reports ns per pair.
func BenchmarkBulkLoad(b *testing.B) {
	const n = 100000
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("example.com/host-%07d/A", i)
	}
	val := func(k string) string { return "rdata-" + k[len(k)-9:] }
	run := func(b *testing.B, load bool) {
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			path := b.TempDir() + "/bl.pando"
			db, err := openOrCreate(path, Options{})
			if err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
			err = db.Update(func(tx *Tx) error {
				tr, err := tx.CreateTree("z", TreeConfig{})
				if err != nil {
					return err
				}
				if load {
					return tr.Load(loadSource(keys, val))
				}
				for _, k := range keys {
					if err := tr.Put([]byte(k), []byte(val(k))); err != nil {
						return err
					}
				}
				return nil
			})
			b.StopTimer()
			if err != nil {
				b.Fatal(err)
			}
			db.Close()
			os.Remove(path)
			b.StartTimer()
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/n, "ns/pair")
	}
	b.Run("load", func(b *testing.B) { run(b, true) })
	b.Run("put", func(b *testing.B) { run(b, false) })
}

// BenchmarkScopedParallelApply: N updates with real apply cost (200
// puts each) across 6 disjoint trees, submitted concurrently — scoped
// (parallel apply within batches) versus unscoped (serial apply).
// Wall time per round is the metric; the win is bounded by apply's
// share against commit I/O.
func BenchmarkScopedParallelApply(b *testing.B) {
	run := func(b *testing.B, scoped bool) {
		const trees, updates, puts = 6, 24, 200
		path := b.TempDir() + "/sp.pando"
		db, err := openOrCreate(path, Options{})
		if err != nil {
			b.Fatal(err)
		}
		defer db.Close()
		if err := db.Update(func(tx *Tx) error {
			for i := 0; i < trees; i++ {
				if _, err := tx.CreateTree(fmt.Sprintf("t%d", i), TreeConfig{}); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		for r := 0; r < b.N; r++ {
			var wg sync.WaitGroup
			for u := 0; u < updates; u++ {
				wg.Add(1)
				go func(r, u int) {
					defer wg.Done()
					name := fmt.Sprintf("t%d", u%trees)
					fn := func(tx *Tx) error {
						tr, err := tx.Tree(name)
						if err != nil {
							return err
						}
						for k := 0; k < puts; k++ {
							key := fmt.Sprintf("r%04d/u%02d/k%03d", r, u, k)
							if err := tr.Put([]byte(key), []byte("value-payload-0123456789")); err != nil {
								return err
							}
						}
						return nil
					}
					var err error
					if scoped {
						err = db.UpdateScoped([]string{name}, fn)
					} else {
						err = db.Update(fn)
					}
					if err != nil {
						panic(err)
					}
				}(r, u)
			}
			wg.Wait()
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
func BenchmarkMaintenance(b *testing.B) {
	seed := func(b *testing.B) *DB {
		b.Helper()
		db, err := openOrCreate(b.TempDir()+"/maint.pando", Options{})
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
			b.Fatal(err)
		}
		return db
	}
	b.Run("sweep-healthy", func(b *testing.B) {
		db := seed(b)
		defer db.Close()
		pages := float64(db.p.HighWater())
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
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := db.Update(func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				lo := (i * 37) % 19000
				if err := tr.DeleteRange(
					[]byte(fmt.Sprintf("k/%08d", lo)),
					[]byte(fmt.Sprintf("k/%08d", lo+40))); err != nil {
					return err
				}
				for j := 0; j < 40; j++ {
					if err := tr.Put([]byte(fmt.Sprintf("k/%08d", lo+j)), []byte(fmt.Sprintf("re-%d-%d", i, j))); err != nil {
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
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := db.Update(func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				lo := (i * 37) % 19000
				if err := tr.DeleteRange(
					[]byte(fmt.Sprintf("k/%08d", lo)),
					[]byte(fmt.Sprintf("k/%08d", lo+40))); err != nil {
					return err
				}
				for j := 0; j < 40; j++ {
					if err := tr.Put([]byte(fmt.Sprintf("k/%08d", lo+j)), []byte(fmt.Sprintf("re-%d-%d", i, j))); err != nil {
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
		// The drop walk: enumerate-and-retire over a whole subtree.
		// Fixture trees build in BULK batches outside the timer: with
		// per-iteration setup the untimed work dominates the process
		// ~200:1, so profiles see no drop samples at all and each
		// timed section starts in setup's heap/cache shadow. (Rule of
		// thumb this file follows: per-iteration StopTimer setup is
		// acceptable only when the timed section dominates it, as in
		// BenchmarkBulkLoad; otherwise amortize in bulk.)
		db := seed(b)
		defer db.Close()
		const pool = 16
		build := func() error {
			return db.Update(func(tx *Tx) error {
				for p := 0; p < pool; p++ {
					tr, err := tx.CreateTree(fmt.Sprintf("d%d", p), TreeConfig{})
					if err != nil {
						return err
					}
					for j := 0; j < 2000; j++ {
						v := fmt.Sprintf("value-%d", j)
						if j%17 == 0 {
							v += string(make([]byte, 2000))
						}
						if err := tr.Put([]byte(fmt.Sprintf("d/%08d", j)), []byte(v)); err != nil {
							return err
						}
					}
				}
				return nil
			})
		}
		if err := build(); err != nil {
			b.Fatal(err)
		}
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
			name := fmt.Sprintf("d%d", next)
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
func BenchmarkViewParallel(b *testing.B) {
	db := benchDB(b)
	key := []byte("host-000500")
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
