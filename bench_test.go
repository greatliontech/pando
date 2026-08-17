package pando

import (
	"fmt"
	"math/rand/v2"
	"os"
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
	db, err := Open(dir+"/db.pando", Options{})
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
			db, err := Open(path, Options{})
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
