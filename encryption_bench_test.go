package pando

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

// BenchmarkEncryptedViewGet measures warm (plainCache hit, 0 allocs/op) point
// reads and cold (decrypt + authenticate after clearing plainCache outside the
// timer) full-tree scans on an encrypted store over the real filesystem.
//
//gofresh:pure
func BenchmarkEncryptedViewGet(b *testing.B) {
	key := bytes.Repeat([]byte{0x61}, 32)
	const nKeys = 16384
	dir := benchDir(b)
	path := filepath.Join(dir, "enc-view.pando")
	db, err := Create(path, Options{EncryptionKey: key}, func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated})
		if err != nil {
			return err
		}
		val := bytes.Repeat([]byte{'v'}, 64)
		for i := 0; i < nKeys; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("key/%08d", i)), val); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	keys := make([][]byte, nKeys)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("key/%08d", i))
	}
	rng := rand.New(rand.NewPCG(19, 23))
	probes := make([][]byte, 4096)
	for i := range probes {
		probes[i] = keys[rng.IntN(len(keys))]
	}

	b.Run("warm", func(b *testing.B) {
		// Warm every leaf in plainCache before timing.
		if err := db.View(func(tx *Tx) error {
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
			if err := db.View(func(tx *Tx) error {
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

	b.Run("cold-tree-scan", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			db.p.ClearPlainCache()
			b.StartTimer()
			if err := db.View(func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				c := tr.Cursor()
				cnt := 0
				for ok := c.First(); ok; ok = c.Next() {
					cnt++
				}
				if cnt != nKeys {
					return fmt.Errorf("got %d keys, want %d", cnt, nKeys)
				}
				return c.Err()
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkEncryptedMVCCApply measures MVCC batch apply throughput and
// allocations on an encrypted store across plain and buffered-sidecar trees.
//
//gofresh:pure
func BenchmarkEncryptedMVCCApply(b *testing.B) {
	key := bytes.Repeat([]byte{0x62}, 32)
	const entriesPerBatch = 32
	const keySpace = 50000
	val := bytes.Repeat([]byte{0x42}, 128)
	for _, tc := range []struct {
		name string
		cfg  TreeConfig
	}{
		{"plain", TreeConfig{SuffixWidth: 12}},
		{"buffered-sidecar", TreeConfig{SuffixWidth: 12, Branch: BranchBuffered, SidecarDepth: 1, BufferFence: true}},
	} {
		b.Run("anchored/"+tc.name, func(b *testing.B) {
			dir := benchDir(b)
			path := filepath.Join(dir, "enc-pdb.pando")
			db, err := Create(path, Options{Anchored: true, EncryptionKey: key}, func(tx *Tx) error {
				tr, err := tx.CreateTree("rows", tc.cfg)
				if err != nil {
					return err
				}
				var kbuf []byte
				for i := uint32(0); i < keySpace; i++ {
					kbuf = pdbKey(kbuf, i, 1)
					if err := tr.Put(kbuf, val); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
			defer db.Close()

			rng := rand.New(rand.NewPCG(42, 99))
			const probeMask = (1 << 16) - 1
			logicalIDs := make([]uint32, probeMask+1)
			for i := range logicalIDs {
				logicalIDs[i] = rng.Uint32N(keySpace)
			}
			var hlc uint64 = 2
			probeIdx := 0
			var kbuf [32]byte
			iters := 0
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := db.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.Tree("rows")
					if err != nil {
						return err
					}
					for j := 0; j < entriesPerBatch; j++ {
						hlc++
						id := logicalIDs[probeIdx&probeMask]
						probeIdx++
						k := pdbKey(kbuf[:0], id, hlc)
						if err := tr.Put(k, val); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					b.Fatal(err)
				}
				iters++
			}
			b.StopTimer()
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(max(1, iters)*entriesPerBatch), "ns/entry")
		})
	}
}

// BenchmarkEncryptedScrubAndCloneTo measures full cache-bypassing Scrub and
// ciphertext-streaming Snapshot.CloneTo on an encrypted store.
//
//gofresh:pure
func BenchmarkEncryptedScrubAndCloneTo(b *testing.B) {
	key := bytes.Repeat([]byte{0x63}, 32)
	dir := benchDir(b)
	path := filepath.Join(dir, "enc-maint.pando")
	db, err := Create(path, Options{Anchored: true, EncryptionKey: key}, func(tx *Tx) error {
		tr, err := tx.CreateTree("data", TreeConfig{NodeSize: Node16KiB, Leaf: LeafSegregated, Branch: BranchSegregated})
		if err != nil {
			return err
		}
		val := bytes.Repeat([]byte{'D'}, 256)
		for i := 0; i < 20000; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("item/%08d", i)), val); err != nil {
				return err
			}
		}
		return tr.Put([]byte("overflow/0"), bytes.Repeat([]byte{'O'}, 16384))
	})
	if err != nil {
		b.Fatal(err)
	}
	if err := db.Checkpoint(context.Background()); err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	b.Run("scrub", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			rep, err := db.Scrub(context.Background())
			if err != nil || len(rep.Faults) != 0 {
				b.Fatalf("Scrub: err=%v faults=%v", err, rep.Faults)
			}
		}
	})

	b.Run("clone", func(b *testing.B) {
		sn, err := db.Snapshot()
		if err != nil {
			b.Fatal(err)
		}
		defer sn.Close()
		cloneDir := benchDir(b)
		const pool = 256
		dstPaths := make([]string, pool)
		for i := range dstPaths {
			dstPaths[i] = filepath.Join(cloneDir, fmt.Sprintf("clone-%d.pando", i))
		}
		b.ReportAllocs()
		b.ResetTimer()
		next := 0
		for i := 0; i < b.N; i++ {
			if next == len(dstPaths) {
				b.StopTimer()
				for _, p := range dstPaths {
					if err := os.Remove(p); err != nil {
						b.Fatal(err)
					}
				}
				next = 0
				b.StartTimer()
			}
			dst := dstPaths[next]
			next++
			if err := sn.CloneTo(context.Background(), dst); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkEncryptedUpdateCommit measures encrypted 4 KiB CoW + XAES-256-GCM
// sealing on anchored commits and durable group-commit batching.
//
//gofresh:pure
func BenchmarkEncryptedUpdateCommit(b *testing.B) {
	key := bytes.Repeat([]byte{0x64}, 32)
	const nSeed = 16384
	seed := func(b *testing.B, anchored bool) *DB {
		b.Helper()
		dir := benchDir(b)
		db, err := Create(filepath.Join(dir, "enc-upd.pando"), Options{
			Anchored:      anchored,
			EncryptionKey: key,
		}, func(tx *Tx) error {
			tr, err := tx.CreateTree("t", TreeConfig{})
			if err != nil {
				return err
			}
			val := bytes.Repeat([]byte{'s'}, 48)
			for i := 0; i < nSeed; i++ {
				if err := tr.Put([]byte(fmt.Sprintf("host-%06d", i)), val); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { db.Close() })
		return db
	}

	b.Run("4K-anchored", func(b *testing.B) {
		db := seed(b, true)
		val := []byte("encrypted-anchored-val-01234567")
		var kbuf [20]byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			k := appendBenchDec(append(kbuf[:0], "ek-"...), uint64(i&65535), 8)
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

	b.Run("group-commit", func(b *testing.B) {
		db := seed(b, false)
		val := []byte("encrypted-group-val-0123456789")
		var seq atomic.Uint64
		b.SetParallelism(8)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var kbuf [20]byte
			for pb.Next() {
				i := seq.Add(1)
				k := appendBenchDec(append(kbuf[:0], "eg-"...), i, 9)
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
	})
}

// BenchmarkEncryptedMaintenance measures converged compaction, converged
// defragmentation, and full-reachability leak sweeps on an encrypted store.
//
//gofresh:pure
func BenchmarkEncryptedMaintenance(b *testing.B) {
	key := bytes.Repeat([]byte{0x65}, 32)
	seed := func(b *testing.B) *DB {
		b.Helper()
		dir := benchDir(b)
		db, err := Create(filepath.Join(dir, "enc-maint-ops.pando"), Options{EncryptionKey: key}, func(tx *Tx) error {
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
		})
		if err != nil {
			b.Fatal(err)
		}
		return db
	}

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

	b.Run("sweep-healthy", func(b *testing.B) {
		db := seed(b)
		defer db.Close()
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if _, err := db.SweepLeaked(context.Background()); err != nil {
				b.Fatal(err)
			}
		}
	})
}
