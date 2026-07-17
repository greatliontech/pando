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
