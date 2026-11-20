package pando

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

// BenchmarkEncryptedViewGet measures warm (plainCache hit, 0 allocs/op) point
// reads and cold (ClearPlainCache decrypt + authenticate, zero StopTimer pauses)
// full-tree scans on an encrypted store over the real filesystem.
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
	keys := make([][]byte, nKeys)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("key/%08d", i))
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
			k := keys[(i*2654435761)&(nKeys-1)]
			if err := db.View(func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				_, ok, err := tr.Get(k)
				if err != nil || !ok {
					return fmt.Errorf("get: ok=%v err=%v", ok, err)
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
		for b.Loop() {
			db.p.ClearPlainCache()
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

	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
}

// BenchmarkEncryptedProtodbApply measures MVCC batch apply throughput and
// allocations on an encrypted store across plain and buffered-sidecar trees.
//
//gofresh:pure
func BenchmarkEncryptedProtodbApply(b *testing.B) {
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
			var hlc uint64 = 2
			var kbuf [32]byte
			iters := 0
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := db.Update(func(tx *Tx) error {
					tr, err := tx.Tree("rows")
					if err != nil {
						return err
					}
					for j := 0; j < entriesPerBatch; j++ {
						hlc++
						k := pdbKey(kbuf[:0], rng.Uint32N(keySpace), hlc)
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
		tr, err := tx.CreateTree("data", TreeConfig{NodeSizeExp: 2, Leaf: LeafSegregated, Branch: BranchSegregated})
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
	if err := db.Checkpoint(); err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	b.Run("scrub", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			rep, err := db.Scrub()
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
		dstPaths := make([]string, 4096)
		for i := range dstPaths {
			dstPaths[i] = filepath.Join(cloneDir, fmt.Sprintf("clone-%d.pando", i))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			dst := dstPaths[i%len(dstPaths)]
			if i >= len(dstPaths) {
				_ = os.Remove(dst)
			}
			if err := sn.CloneTo(dst); err != nil {
				b.Fatal(err)
			}
		}
	})
}
