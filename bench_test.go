package pando

import (
	"bytes"
	"context"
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	probes := make([][]byte, 4096)
	for i := range probes {
		probes[i] = keys[rng.IntN(len(keys))]
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		k := probes[i&4095]
		if err := db.View(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			v, ok, err := tr.Get(k)
			if !ok || len(v) == 0 || err != nil {
				return fmt.Errorf("get: %v len=%d %v", ok, len(v), err)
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
	for i := 0; b.Loop(); i++ {
		k := appendBenchDec(append(kbuf[:0], "k-"...), uint64(i), 9)
		if err := db.Update(context.Background(), func(tx *Tx) error {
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
			if err := db.Update(context.Background(), func(tx *Tx) error {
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
// same pairs put one by one in one transaction. Pairs and a bounded
// pool of tree names are prebuilt outside the timer, dropping and
// reclaiming the pool under StopTimer when cycled so neither registry
// depth nor string formatting affects the timed loop. Reports ns/pair.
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
		const pool = 64
		names := make([]string, pool)
		for i := range names {
			names[i] = fmt.Sprintf("z%06d", i)
		}
		iters := 0
		next := 0
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if next == len(names) {
				b.StopTimer()
				if err := db.Update(context.Background(), func(tx *Tx) error {
					for _, nm := range names {
						if err := tx.DropTree(nm); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					b.Fatal(err)
				}
				next = 0
				b.StartTimer()
			}
			name := names[next]
			next++
			if err := db.Update(context.Background(), func(tx *Tx) error {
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
			iters++
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(max(1, iters))/n, "ns/pair")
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
		if err := db.Update(context.Background(), func(tx *Tx) error {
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
						uerr = db.UpdateScoped(context.Background(), scope, fn)
					} else {
						uerr = db.Update(context.Background(), fn)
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
		for r := 0; b.Loop(); r++ {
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
		if err := db.Update(context.Background(), func(tx *Tx) error {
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
		for b.Loop() {
			if _, err := db.SweepLeaked(context.Background()); err != nil {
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
		for b.Loop() {
			rep, err := db.Scrub(context.Background())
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
			if _, err := db.CompactStep(context.Background(), 256); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if _, err := db.CompactStep(context.Background(), 256); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("defrag-converged", func(b *testing.B) {
		db := seed(b)
		defer db.Close()
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			return tr.DeleteRange([]byte("k/00001000"), []byte("k/00012000"))
		}); err != nil {
			b.Fatal(err)
		}
		for i := 0; i < 16; i++ {
			if _, err := db.DefragStep(context.Background(), 256); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if _, err := db.DefragStep(context.Background(), 256); err != nil {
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
		for i := 0; b.Loop(); i++ {
			if err := db.Update(context.Background(), func(tx *Tx) error {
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
		iters := 0
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			if err := db.Update(context.Background(), func(tx *Tx) error {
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
			if _, err := db.compactStep(context.Background(), 64, true, false); err != nil {
				b.Fatal(err)
			}
			iters++
		}
		denom := float64(max(1, iters))
		b.ReportMetric(float64(db.Stats().RelocatedUnits)/denom, "relocated/op")
		b.ReportMetric(float64(db.Stats().ReleasedUnits)/denom, "released/op")
		b.ReportMetric(float64(db.stats.maintSkips.Load())/denom, "skips/op")
		b.ReportMetric(float64(db.stats.maintTailFree.Load())/denom, "tailfree/op")
	})
	b.Run("steady-defrag", func(b *testing.B) {
		db := seed(b)
		defer db.Close()
		ks := prebuildChurnKeys()
		var vbuf [32]byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			if err := db.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				lo := (i * 53) % 19000
				if err := tr.DeleteRange(ks[lo], ks[lo+40]); err != nil {
					return err
				}
				for j := 0; j < 40; j++ {
					v := appendBenchDec(append(vbuf[:0], "df-"...), uint64(i), 1)
					v = appendBenchDec(append(v, '-'), uint64(j), 1)
					if err := tr.Put(ks[lo+j], v); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
			if _, err := db.DefragStep(context.Background(), 64); err != nil {
				b.Fatal(err)
			}
		}
	})
	for _, lenient := range []bool{false, true} {
		armName := "drop"
		if lenient {
			armName = "drop-lenient"
		}
		b.Run(armName, func(b *testing.B) {
			db := seed(b)
			defer db.Close()
			type kv struct{ k, v []byte }
			pairs := make([]kv, 500)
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
			const pool = 2048
			names := make([]string, pool)
			for p := range names {
				names[p] = fmt.Sprintf("d%d", p)
			}
			build := func() error {
				return db.Update(context.Background(), func(tx *Tx) error {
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
				if err := db.Update(context.Background(), func(tx *Tx) error {
					if lenient {
						_, err := tx.DropTreeLenient(name)
						return err
					}
					return tx.DropTree(name)
				}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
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
				v, ok, err := tr.Get(key)
				if err != nil {
					return err
				}
				if !ok || len(v) == 0 {
					return fmt.Errorf("get: ok=%v len=%d", ok, len(v))
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkAnchoredUpdateAndCheckpoint measures in-memory anchored commit
// latency versus explicit Checkpoint anchoring over 32-commit batches.
//
//gofresh:pure
func BenchmarkAnchoredUpdateAndCheckpoint(b *testing.B) {
	b.Run("update", func(b *testing.B) {
		dir := benchDir(b)
		db, err := openOrCreate(filepath.Join(dir, "anc.pando"), Options{Anchored: true})
		if err != nil {
			b.Fatal(err)
		}
		defer db.Close()
		if err := db.Update(context.Background(), func(tx *Tx) error {
			_, err := tx.CreateTree("t", TreeConfig{})
			return err
		}); err != nil {
			b.Fatal(err)
		}
		val := []byte("anchored-value-payload-0123456789")
		var kbuf [20]byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			k := appendBenchDec(append(kbuf[:0], "ak/"...), uint64(i&65535), 8)
			if err := db.Update(context.Background(), func(tx *Tx) error {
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
	b.Run("checkpoint-32", func(b *testing.B) {
		dir := benchDir(b)
		db, err := openOrCreate(filepath.Join(dir, "anc-ckpt.pando"), Options{Anchored: true})
		if err != nil {
			b.Fatal(err)
		}
		defer db.Close()
		if err := db.Update(context.Background(), func(tx *Tx) error {
			_, err := tx.CreateTree("t", TreeConfig{})
			return err
		}); err != nil {
			b.Fatal(err)
		}
		val := []byte("anchored-value-payload-0123456789")
		var kbuf [20]byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			for j := 0; j < 32; j++ {
				k := appendBenchDec(append(kbuf[:0], "ck/"...), uint64((i*32+j)&65535), 8)
				if err := db.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.Tree("t")
					if err != nil {
						return err
					}
					return tr.Put(k, val)
				}); err != nil {
					b.Fatal(err)
				}
			}
			if err := db.Checkpoint(context.Background()); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkTxDeleteAndDeleteRange measures steady-state point Delete+Put and
// 32-key DeleteRange+Put cycles on an anchored DB.
//
//gofresh:pure
func BenchmarkTxDeleteAndDeleteRange(b *testing.B) {
	seedAnchored := func(b *testing.B) (*DB, [][]byte) {
		b.Helper()
		dir := benchDir(b)
		db, err := openOrCreate(filepath.Join(dir, "del.pando"), Options{Anchored: true})
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { db.Close() })
		const n = 16384
		keys := make([][]byte, n+64)
		for i := range keys {
			keys[i] = []byte(fmt.Sprintf("dk/%08d", i))
		}
		val := []byte("value-payload-0123456789")
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.CreateTree("t", TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated})
			if err != nil {
				return err
			}
			for i := 0; i < n; i++ {
				if err := tr.Put(keys[i], val); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
		return db, keys
	}
	b.Run("delete", func(b *testing.B) {
		db, keys := seedAnchored(b)
		val := []byte("value-payload-0123456789")
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			k := keys[(i*2654435761)&16383]
			if err := db.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				if _, err := tr.Delete(k); err != nil {
					return err
				}
				return tr.Put(k, val)
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("delete-range-32", func(b *testing.B) {
		db, keys := seedAnchored(b)
		val := []byte("value-payload-0123456789")
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			lo := (i * 97) & 16351
			if err := db.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				if err := tr.DeleteRange(keys[lo], keys[lo+32]); err != nil {
					return err
				}
				for j := 0; j < 32; j++ {
					if err := tr.Put(keys[lo+j], val); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkReadOnlyOpenAndView measures zero-allocation point reads (serial,
// warm encrypted, and parallel) over quiescent stores opened with
// Options.ReadOnly.
//
//gofresh:pure
func BenchmarkReadOnlyOpenAndView(b *testing.B) {
	const nKeys = 16384
	encKey := bytes.Repeat([]byte{0x51}, 32)
	dir := benchDir(b)
	plainPath := filepath.Join(dir, "ro-plain.pando")
	encPath := filepath.Join(dir, "ro-enc.pando")

	keys := make([][]byte, nKeys)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("ro/%08d", i))
	}
	val := bytes.Repeat([]byte{'R'}, 64)
	seed := func(path string, key []byte) {
		db, err := Create(path, Options{EncryptionKey: key}, func(tx *Tx) error {
			tr, err := tx.CreateTree("t", TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated})
			if err != nil {
				return err
			}
			for _, k := range keys {
				if err := tr.Put(k, val); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			b.Fatal(err)
		}
		if err := db.Close(); err != nil {
			b.Fatal(err)
		}
	}
	seed(plainPath, nil)
	seed(encPath, encKey)

	rng := rand.New(rand.NewPCG(29, 31))
	probes := make([][]byte, 4096)
	for i := range probes {
		probes[i] = keys[rng.IntN(len(keys))]
	}

	b.Run("plain-get", func(b *testing.B) {
		ro, err := Open(plainPath, Options{ReadOnly: true})
		if err != nil {
			b.Fatal(err)
		}
		defer ro.Close()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			k := probes[i&4095]
			if err := ro.View(func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				v, ok, err := tr.Get(k)
				if err != nil || !ok || len(v) == 0 {
					return fmt.Errorf("get: ok=%v len=%d err=%v", ok, len(v), err)
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("encrypted-get", func(b *testing.B) {
		ro, err := Open(encPath, Options{ReadOnly: true, EncryptionKey: encKey})
		if err != nil {
			b.Fatal(err)
		}
		defer ro.Close()
		if err := ro.View(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			for _, k := range keys {
				if _, ok, err := tr.Get(k); err != nil || !ok {
					return fmt.Errorf("warm get: ok=%v err=%v", ok, err)
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			k := probes[i&4095]
			if err := ro.View(func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				v, ok, err := tr.Get(k)
				if err != nil || !ok || len(v) == 0 {
					return fmt.Errorf("get: ok=%v len=%d err=%v", ok, len(v), err)
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("parallel-get", func(b *testing.B) {
		ro, err := Open(plainPath, Options{ReadOnly: true})
		if err != nil {
			b.Fatal(err)
		}
		defer ro.Close()
		var seq atomic.Uint64
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				k := probes[seq.Add(1)&4095]
				if err := ro.View(func(tx *Tx) error {
					tr, err := tx.Tree("t")
					if err != nil {
						return err
					}
					v, ok, err := tr.Get(k)
					if err != nil || !ok || len(v) == 0 {
						return fmt.Errorf("get: ok=%v len=%d err=%v", ok, len(v), err)
					}
					return nil
				}); err != nil {
					b.Fatal(err)
				}
			}
		})
	})
}

// BenchmarkMemoryStore measures Options{Memory: true} across zero-alloc point
// Views, single-caller Updates, 8-way group commits, and parallel disjoint
// UpdateScoped batches without filesystem I/O.
//
//gofresh:pure
func BenchmarkMemoryStore(b *testing.B) {
	seedMem := func(b *testing.B, nTrees int) (*DB, [][]byte) {
		b.Helper()
		const nKeys = 8192
		keys := make([][]byte, nKeys)
		for i := range keys {
			keys[i] = fmt.Appendf(nil, "mk/%08d", i)
		}
		val := bytes.Repeat([]byte{'M'}, 64)
		db, err := OpenOrCreate("", Options{Memory: true, MaxSize: 256 << 20}, func(tx *Tx) error {
			for t := 0; t < nTrees; t++ {
				name := fmt.Sprintf("t%d", t)
				tr, err := tx.CreateTree(name, TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated})
				if err != nil {
					return err
				}
				if t == 0 {
					for _, k := range keys {
						if err := tr.Put(k, val); err != nil {
							return err
						}
					}
				}
			}
			return nil
		})
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = db.Close() })
		return db, keys
	}

	b.Run("view-get", func(b *testing.B) {
		db, keys := seedMem(b, 1)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			k := keys[(i*2654435761)&8191]
			if err := db.View(func(tx *Tx) error {
				tr, err := tx.Tree("t0")
				if err != nil {
					return err
				}
				v, ok, err := tr.Get(k)
				if err != nil || !ok || len(v) == 0 {
					return fmt.Errorf("get: (%d, %v, %v)", len(v), ok, err)
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("update-commit", func(b *testing.B) {
		db, keys := seedMem(b, 1)
		val := bytes.Repeat([]byte{'U'}, 64)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			k := keys[(i*2654435761)&8191]
			if err := db.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("t0")
				if err != nil {
					return err
				}
				return tr.Put(k, val)
			}); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("group-commit-8", func(b *testing.B) {
		const workers = 8
		db, keys := seedMem(b, 1)
		val := bytes.Repeat([]byte{'G'}, 64)
		var roundCh [workers]chan int
		var doneWg sync.WaitGroup
		var exitWg sync.WaitGroup
		for w := 0; w < workers; w++ {
			roundCh[w] = make(chan int, 1)
			exitWg.Add(1)
			go func(w int, ch <-chan int) {
				defer exitWg.Done()
				for r := range ch {
					k := keys[((r*workers+w)*97)&8191]
					if err := db.Update(context.Background(), func(tx *Tx) error {
						tr, err := tx.Tree("t0")
						if err != nil {
							return err
						}
						return tr.Put(k, val)
					}); err != nil {
						panic(err)
					}
					doneWg.Done()
				}
			}(w, roundCh[w])
		}
		b.Cleanup(func() {
			for w := 0; w < workers; w++ {
				close(roundCh[w])
			}
			exitWg.Wait()
		})
		b.ReportAllocs()
		b.ResetTimer()
		for r := 0; b.Loop(); r++ {
			doneWg.Add(workers)
			for w := 0; w < workers; w++ {
				roundCh[w] <- r
			}
			doneWg.Wait()
		}
	})

	b.Run("scoped-parallel-6", func(b *testing.B) {
		const trees, updates, puts = 6, 12, 64
		db, _ := seedMem(b, trees)
		val := bytes.Repeat([]byte{'S'}, 48)
		var treeNames [trees]string
		var scopes [trees][]string
		for i := 0; i < trees; i++ {
			treeNames[i] = fmt.Sprintf("t%d", i)
			scopes[i] = []string{treeNames[i]}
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
					if err := db.UpdateScoped(context.Background(), scope, func(tx *Tx) error {
						tr, err := tx.Tree(name)
						if err != nil {
							return err
						}
						for k := 0; k < puts; k++ {
							key := appendBenchDec(append(kbuf[:0], "s/"...), uint64((r&255)*puts+k), 6)
							key = appendBenchDec(append(key, '/'), uint64(u), 2)
							if err := tr.Put(key, val); err != nil {
								return err
							}
						}
						return nil
					}); err != nil {
						panic(err)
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
		})
		b.ReportAllocs()
		b.ResetTimer()
		for r := 0; b.Loop(); r++ {
			doneWg.Add(updates)
			for u := 0; u < updates; u++ {
				roundCh[u] <- r
			}
			doneWg.Wait()
		}
	})
}

// BenchmarkMultiTreeAndSnapshotView measures Tx.Tree handle reuse and catalog
// lookup across 1 tree (open0 fast slot), 7 trees (typical bookkeeping schema),
// 16 trees (openRest + catalog.entries slice), and 36 trees (tx.open +
// catalog.m persistent CHAMP map) on DB.View, single-process Snapshot.View,
// and anchored DB.Update.
//
//gofresh:pure
func BenchmarkMultiTreeAndSnapshotView(b *testing.B) {
	for _, nTrees := range []int{1, 7, 16, 36} {
		b.Run(fmt.Sprintf("trees=%d", nTrees), func(b *testing.B) {
			dir := benchDir(b)
			names := make([]string, nTrees)
			for i := range names {
				names[i] = fmt.Sprintf("tree-%02d", i)
			}
			const nKeys = 1024
			keys := make([][]byte, nKeys)
			for i := range keys {
				keys[i] = fmt.Appendf(nil, "k/%06d", i)
			}
			val := bytes.Repeat([]byte{'T'}, 48)
			db, err := Create(filepath.Join(dir, "mt.pando"), Options{Anchored: true}, func(tx *Tx) error {
				for _, name := range names {
					tr, err := tx.CreateTree(name, TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated})
					if err != nil {
						return err
					}
					for _, k := range keys {
						if err := tr.Put(k, val); err != nil {
							return err
						}
					}
				}
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = db.Close() })

			if err := db.View(func(tx *Tx) error {
				for _, name := range names {
					tr, err := tx.Tree(name)
					if err != nil {
						return err
					}
					if _, ok, err := tr.Get(keys[0]); err != nil || !ok {
						return fmt.Errorf("warm %s: (%v, %v)", name, ok, err)
					}
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}

			sn, err := db.Snapshot()
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = sn.Close() })

			b.Run("db-view", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; b.Loop(); i++ {
					k := keys[i&(nKeys-1)]
					if err := db.View(func(tx *Tx) error {
						for _, name := range names {
							tr, err := tx.Tree(name)
							if err != nil {
								return err
							}
							if _, ok, err := tr.Get(k); err != nil || !ok {
								return fmt.Errorf("%s get: (%v, %v)", name, ok, err)
							}
						}
						return nil
					}); err != nil {
						b.Fatal(err)
					}
				}
			})

			b.Run("snapshot-view", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; b.Loop(); i++ {
					k := keys[i&(nKeys-1)]
					if err := sn.View(func(tx *Tx) error {
						for _, name := range names {
							tr, err := tx.Tree(name)
							if err != nil {
								return err
							}
							if _, ok, err := tr.Get(k); err != nil || !ok {
								return fmt.Errorf("%s get: (%v, %v)", name, ok, err)
							}
						}
						return nil
					}); err != nil {
						b.Fatal(err)
					}
				}
			})

			b.Run("anchored-update", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; b.Loop(); i++ {
					k := keys[i&(nKeys-1)]
					target := names[i%len(names)]
					if err := db.Update(context.Background(), func(tx *Tx) error {
						for _, name := range names {
							tr, err := tx.Tree(name)
							if err != nil {
								return err
							}
							if name == target {
								if err := tr.Put(k, val); err != nil {
									return err
								}
							} else if _, ok, err := tr.Get(k); err != nil || !ok {
								return fmt.Errorf("%s get: (%v, %v)", name, ok, err)
							}
						}
						return nil
					}); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

// BenchmarkUpdateContextAndWaitCommit measures UpdateContext overhead (with
// context.Background fast path and a live cancellable context) and
// single-process WaitCommit (both immediate already-committed return and
// writer-to-waiter broadcast wake).
//
//gofresh:pure
func BenchmarkUpdateContextAndWaitCommit(b *testing.B) {
	db, err := OpenOrCreate("", Options{Memory: true, MaxSize: 128 << 20}, func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated})
		if err != nil {
			return err
		}
		return tr.Put([]byte("seed"), []byte("v"))
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })

	const nKeys = 4096
	keys := make([][]byte, nKeys)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "uc/%06d", i)
	}
	val := bytes.Repeat([]byte{'C'}, 48)

	b.Run("update-ctx-background", func(b *testing.B) {
		bg := context.Background()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			k := keys[i&(nKeys-1)]
			if err := db.Update(bg, func(tx *Tx) error {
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

	b.Run("update-ctx-cancelable", func(b *testing.B) {
		liveCtx, cancel := context.WithCancel(context.Background())
		defer cancel()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			k := keys[i&(nKeys-1)]
			if err := db.Update(liveCtx, func(tx *Tx) error {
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

	b.Run("waitcommit-already-committed", func(b *testing.B) {
		bg := context.Background()
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if _, err := db.WaitCommit(bg, 0); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("waitcommit-wake-roundtrip", func(b *testing.B) {
		bg := context.Background()
		reqCh := make(chan int, 1)
		exitCh := make(chan struct{})
		go func() {
			defer close(exitCh)
			for idx := range reqCh {
				k := keys[idx&(nKeys-1)]
				if err := db.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.Tree("t")
					if err != nil {
						return err
					}
					return tr.Put(k, val)
				}); err != nil {
					panic(err)
				}
			}
		}()
		b.Cleanup(func() {
			close(reqCh)
			<-exitCh
		})
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			cur := db.committed.Load().Seq()
			reqCh <- i
			if _, err := db.WaitCommit(bg, cur); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkCatalogScale isolates catalog lookup, per-commit advancement,
// multi-tree batch updates, parallel UpdateScoped folding, and CreateTree /
// DropTree churn across 16..4096 named trees over an in-memory store.
//
//gofresh:pure
func BenchmarkCatalogScale(b *testing.B) {
	const nKeys = 64
	keys := make([][]byte, nKeys)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "ck/%06d", i)
	}
	val := bytes.Repeat([]byte{'K'}, 48)

	for _, nTrees := range []int{16, 256, 1024, 4096} {
		b.Run(fmt.Sprintf("trees=%d", nTrees), func(b *testing.B) {
			mask := nTrees - 1
			names := make([]string, nTrees)
			scopes := make([][]string, nTrees)
			for i := range names {
				names[i] = fmt.Sprintf("cat-tree-%05d", i)
				scopes[i] = []string{names[i]}
			}

			seedCatalogDB := func(b *testing.B) *DB {
				b.Helper()
				db, err := OpenOrCreate("", Options{Memory: true, MaxSize: 1 << 30}, func(tx *Tx) error {
					for _, name := range names {
						tr, err := tx.CreateTree(name, TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated})
						if err != nil {
							return err
						}
						for _, k := range keys {
							if err := tr.Put(k, val); err != nil {
								return err
							}
						}
					}
					return nil
				})
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(func() { _ = db.Close() })
				if err := db.View(func(tx *Tx) error {
					for _, name := range names {
						tr, err := tx.Tree(name)
						if err != nil {
							return err
						}
						if _, ok, err := tr.Get(keys[0]); err != nil || !ok {
							return fmt.Errorf("warm %s: (%v, %v)", name, ok, err)
						}
					}
					return nil
				}); err != nil {
					b.Fatal(err)
				}
				return db
			}

			b.Run("db-view-1", func(b *testing.B) {
				db := seedCatalogDB(b)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; b.Loop(); i++ {
					name := names[(i*97)&mask]
					k := keys[i&(nKeys-1)]
					if err := db.View(func(tx *Tx) error {
						tr, err := tx.Tree(name)
						if err != nil {
							return err
						}
						v, ok, err := tr.Get(k)
						if err != nil || !ok || len(v) == 0 {
							return fmt.Errorf("get %s: (%d, %v, %v)", name, len(v), ok, err)
						}
						return nil
					}); err != nil {
						b.Fatal(err)
					}
				}
			})

			b.Run("update-1", func(b *testing.B) {
				db := seedCatalogDB(b)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; b.Loop(); i++ {
					name := names[(i*97)&mask]
					k := keys[i&(nKeys-1)]
					if err := db.Update(context.Background(), func(tx *Tx) error {
						tr, err := tx.Tree(name)
						if err != nil {
							return err
						}
						return tr.Put(k, val)
					}); err != nil {
						b.Fatal(err)
					}
				}
			})

			b.Run("update-batch8", func(b *testing.B) {
				db := seedCatalogDB(b)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; b.Loop(); i++ {
					k := keys[i&(nKeys-1)]
					base := i * 8
					if err := db.Update(context.Background(), func(tx *Tx) error {
						for j := 0; j < 8; j++ {
							tr, err := tx.Tree(names[((base+j)*97)&mask])
							if err != nil {
								return err
							}
							if err := tr.Put(k, val); err != nil {
								return err
							}
						}
						return nil
					}); err != nil {
						b.Fatal(err)
					}
				}
			})

			b.Run("scoped-parallel-4", func(b *testing.B) {
				const workers = 4
				db := seedCatalogDB(b)
				var roundCh [workers]chan int
				var doneWg sync.WaitGroup
				var exitWg sync.WaitGroup
				for w := 0; w < workers; w++ {
					roundCh[w] = make(chan int, 1)
					exitWg.Add(1)
					go func(w int, ch <-chan int) {
						defer exitWg.Done()
						for r := range ch {
							idx := ((r*workers + w) * 97) & mask
							k := keys[(r+w)&(nKeys-1)]
							if err := db.UpdateScoped(context.Background(), scopes[idx], func(tx *Tx) error {
								tr, err := tx.Tree(names[idx])
								if err != nil {
									return err
								}
								return tr.Put(k, val)
							}); err != nil {
								panic(err)
							}
							doneWg.Done()
						}
					}(w, roundCh[w])
				}
				b.Cleanup(func() {
					for w := 0; w < workers; w++ {
						close(roundCh[w])
					}
					exitWg.Wait()
				})
				b.ReportAllocs()
				b.ResetTimer()
				for r := 0; b.Loop(); r++ {
					doneWg.Add(workers)
					for w := 0; w < workers; w++ {
						roundCh[w] <- r
					}
					doneWg.Wait()
					k := keys[r&(nKeys-1)]
					nProbe := min(nTrees, 36)
					if err := db.View(func(tx *Tx) error {
						for p := 0; p < nProbe; p++ {
							probe := names[((r*workers+workers+p)*97)&mask]
							tr, err := tx.Tree(probe)
							if err != nil {
								return err
							}
							if _, ok, err := tr.Get(k); err != nil || !ok {
								return fmt.Errorf("probe %s: (%v, %v)", probe, ok, err)
							}
						}
						return nil
					}); err != nil {
						b.Fatal(err)
					}
				}
			})

			b.Run("create-drop-view", func(b *testing.B) {
				db := seedCatalogDB(b)
				const eph = "ephemeral-bench-tree"
				nProbe := min(nTrees, 36)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; b.Loop(); i++ {
					if err := db.Update(context.Background(), func(tx *Tx) error {
						tr, err := tx.CreateTree(eph, TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated})
						if err != nil {
							return err
						}
						return tr.Put(keys[0], val)
					}); err != nil {
						b.Fatal(err)
					}
					if err := db.View(func(tx *Tx) error {
						for p := 0; p < nProbe; p++ {
							probe := names[((i*36+p)*97)&mask]
							tr, err := tx.Tree(probe)
							if err != nil {
								return err
							}
							if _, ok, err := tr.Get(keys[0]); err != nil || !ok {
								return fmt.Errorf("probeA %s: (%v, %v)", probe, ok, err)
							}
						}
						return nil
					}); err != nil {
						b.Fatal(err)
					}
					if err := db.Update(context.Background(), func(tx *Tx) error {
						return tx.DropTree(eph)
					}); err != nil {
						b.Fatal(err)
					}
					if err := db.View(func(tx *Tx) error {
						for p := 0; p < nProbe; p++ {
							probe := names[((i*36+18+p)*97)&mask]
							tr, err := tx.Tree(probe)
							if err != nil {
								return err
							}
							if _, ok, err := tr.Get(keys[1]); err != nil || !ok {
								return fmt.Errorf("probeB %s: (%v, %v)", probe, ok, err)
							}
						}
						return nil
					}); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

// BenchmarkStats measures zero-allocation DB.Stats polling and per-live-tree
// DB.TreeStats snapshotting across multi-tree stores with committed drops
// folded out of the live map.
//
//gofresh:pure
func BenchmarkStats(b *testing.B) {
	val := bytes.Repeat([]byte{'S'}, 64)
	for _, nLive := range []int{16, 256, 1024} {
		b.Run(fmt.Sprintf("live=%d", nLive), func(b *testing.B) {
			db, err := Create("", Options{Memory: true, MaxSize: 512 << 20}, func(tx *Tx) error {
				for i := range nLive {
					tr, cerr := tx.CreateTree(fmt.Sprintf("live-%04d", i), TreeConfig{})
					if cerr != nil {
						return cerr
					}
					if perr := tr.Put([]byte("k"), val); perr != nil {
						return perr
					}
				}
				for i := range nLive {
					tr, cerr := tx.CreateTree(fmt.Sprintf("drop-%04d", i), TreeConfig{})
					if cerr != nil {
						return cerr
					}
					if perr := tr.Put([]byte("k"), val); perr != nil {
						return perr
					}
				}
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = db.Close() })
			if err := db.Update(context.Background(), func(tx *Tx) error {
				for i := range nLive {
					if derr := tx.DropTree(fmt.Sprintf("drop-%04d", i)); derr != nil {
						return derr
					}
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}

			b.Run("stats", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				var sink uint64
				for b.Loop() {
					st := db.Stats()
					sink += st.Commits + st.DroppedTreeUnits + st.RegistryUnits
				}
				if sink == 0 {
					b.Fatal("unexpected zero Stats sink")
				}
			})

			b.Run("tree-stats", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				var sink int
				for b.Loop() {
					ts := db.TreeStats()
					sink += len(ts.TreeUnits)
				}
				if sink == 0 {
					b.Fatal("unexpected zero TreeStats sink")
				}
			})
		})
	}
}
