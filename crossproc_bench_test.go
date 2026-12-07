package pando

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func seedCrossProcBenchDB(b *testing.B, path string, key []byte, nKeys int) [][]byte {
	b.Helper()
	keys := make([][]byte, nKeys)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("cp/%08d", i))
	}
	val := bytes.Repeat([]byte{'C'}, 64)
	db, err := Create(path, Options{
		EncryptionKey: key,
		CrossProcess:  &CrossProcessOptions{MaxReaders: 256, RetryInterval: 5 * time.Millisecond},
	}, func(tx *Tx) error {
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
	return keys
}

//gofresh:pure
func BenchmarkCrossProcessOpen(b *testing.B) {
	cpOpt := Options{
		CrossProcess: &CrossProcessOptions{MaxReaders: 128, RetryInterval: 5 * time.Millisecond},
	}

	b.Run("first-open", func(b *testing.B) {
		path := filepath.Join(benchDir(b), "cp-first.pando")
		seedCrossProcBenchDB(b, path, nil, 1024)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			db, err := Open(path, cpOpt)
			if err != nil {
				b.Fatal(err)
			}
			if err := db.Close(); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("peer-fast-attach", func(b *testing.B) {
		path := filepath.Join(benchDir(b), "cp-peer.pando")
		seedCrossProcBenchDB(b, path, nil, 1024)
		primary, err := Open(path, cpOpt)
		if err != nil {
			b.Fatal(err)
		}
		defer primary.Close()

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			peer, err := Open(path, cpOpt)
			if err != nil {
				b.Fatal(err)
			}
			if err := peer.Close(); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("open-or-create", func(b *testing.B) {
		path := filepath.Join(benchDir(b), "cp-ooc.pando")
		seedCrossProcBenchDB(b, path, nil, 1024)
		primary, err := Open(path, cpOpt)
		if err != nil {
			b.Fatal(err)
		}
		defer primary.Close()

		noInit := func(*Tx) error {
			return fmt.Errorf("unexpected init on existing CrossProcess store")
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			peer, err := OpenOrCreate(path, cpOpt, noInit)
			if err != nil {
				b.Fatal(err)
			}
			if err := peer.Close(); err != nil {
				b.Fatal(err)
			}
		}
	})
}

//gofresh:pure
func BenchmarkCrossProcessViewGet(b *testing.B) {
	const nKeys = 16384
	encKey := bytes.Repeat([]byte{0x6a}, 32)
	cpOpt := func(key []byte) Options {
		return Options{
			EncryptionKey: key,
			CrossProcess:  &CrossProcessOptions{MaxReaders: 512, RetryInterval: 5 * time.Millisecond},
		}
	}

	b.Run("plain-same-seq", func(b *testing.B) {
		path := filepath.Join(benchDir(b), "cp-vg-plain.pando")
		keys := seedCrossProcBenchDB(b, path, nil, nKeys)
		dbW, err := Open(path, cpOpt(nil))
		if err != nil {
			b.Fatal(err)
		}
		defer dbW.Close()
		dbR, err := Open(path, cpOpt(nil))
		if err != nil {
			b.Fatal(err)
		}
		defer dbR.Close()

		rng := rand.New(rand.NewPCG(31, 37))
		probes := make([][]byte, 4096)
		for i := range probes {
			probes[i] = keys[rng.IntN(len(keys))]
		}
		if err := dbR.View(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			_, _, err = tr.Get(probes[0])
			return err
		}); err != nil {
			b.Fatal(err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			k := probes[i&4095]
			if err := dbR.View(func(tx *Tx) error {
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

	b.Run("encrypted-same-seq", func(b *testing.B) {
		path := filepath.Join(benchDir(b), "cp-vg-enc.pando")
		keys := seedCrossProcBenchDB(b, path, encKey, nKeys)
		dbW, err := Open(path, cpOpt(encKey))
		if err != nil {
			b.Fatal(err)
		}
		defer dbW.Close()
		dbR, err := Open(path, cpOpt(encKey))
		if err != nil {
			b.Fatal(err)
		}
		defer dbR.Close()

		rng := rand.New(rand.NewPCG(41, 43))
		probes := make([][]byte, 4096)
		for i := range probes {
			probes[i] = keys[rng.IntN(len(keys))]
		}
		if err := dbR.View(func(tx *Tx) error {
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
			if err := dbR.View(func(tx *Tx) error {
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

	b.Run("plain-parallel", func(b *testing.B) {
		path := filepath.Join(benchDir(b), "cp-vg-par.pando")
		keys := seedCrossProcBenchDB(b, path, nil, nKeys)
		dbW, err := Open(path, cpOpt(nil))
		if err != nil {
			b.Fatal(err)
		}
		defer dbW.Close()
		dbR, err := Open(path, cpOpt(nil))
		if err != nil {
			b.Fatal(err)
		}
		defer dbR.Close()

		rng := rand.New(rand.NewPCG(47, 53))
		probes := make([][]byte, 4096)
		for i := range probes {
			probes[i] = keys[rng.IntN(len(keys))]
		}
		if err := dbR.View(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			_, _, err = tr.Get(probes[0])
			return err
		}); err != nil {
			b.Fatal(err)
		}

		var seq atomic.Uint64
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				k := probes[seq.Add(1)&4095]
				if err := dbR.View(func(tx *Tx) error {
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

//gofresh:pure
func BenchmarkCrossProcessSnapshotView(b *testing.B) {
	path := filepath.Join(benchDir(b), "cp-snap.pando")
	keys := seedCrossProcBenchDB(b, path, nil, 16384)
	cpOpt := Options{
		CrossProcess: &CrossProcessOptions{MaxReaders: 128, RetryInterval: 5 * time.Millisecond},
	}
	dbW, err := Open(path, cpOpt)
	if err != nil {
		b.Fatal(err)
	}
	defer dbW.Close()
	dbR, err := Open(path, cpOpt)
	if err != nil {
		b.Fatal(err)
	}
	defer dbR.Close()

	rng := rand.New(rand.NewPCG(59, 61))
	probes := make([][]byte, 4096)
	for i := range probes {
		probes[i] = keys[rng.IntN(len(keys))]
	}

	b.Run("per-call-view", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			k := probes[i&4095]
			if err := dbR.View(func(tx *Tx) error {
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

	b.Run("pinned-snapshot-view", func(b *testing.B) {
		sn, err := dbR.Snapshot()
		if err != nil {
			b.Fatal(err)
		}
		defer sn.Close()

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			k := probes[i&4095]
			if err := sn.View(func(tx *Tx) error {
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
}

//gofresh:pure
func BenchmarkCrossProcessUpdateCommit(b *testing.B) {
	cpOpt := Options{
		CrossProcess: &CrossProcessOptions{MaxReaders: 128, RetryInterval: 2 * time.Millisecond},
	}

	b.Run("single-writer-anchored-off", func(b *testing.B) {
		path := filepath.Join(benchDir(b), "cp-upd1.pando")
		seedCrossProcBenchDB(b, path, nil, 4096)
		db, err := Open(path, cpOpt)
		if err != nil {
			b.Fatal(err)
		}
		defer db.Close()

		val := []byte("cp-val-0123456789")
		var kbuf [20]byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			k := appendBenchDec(append(kbuf[:0], "cu-"...), uint64(i), 9)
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

	b.Run("alternating-two-handles", func(b *testing.B) {
		path := filepath.Join(benchDir(b), "cp-upd2.pando")
		seedCrossProcBenchDB(b, path, nil, 4096)
		dbA, err := Open(path, cpOpt)
		if err != nil {
			b.Fatal(err)
		}
		defer dbA.Close()
		dbB, err := Open(path, cpOpt)
		if err != nil {
			b.Fatal(err)
		}
		defer dbB.Close()

		handles := [2]*DB{dbA, dbB}
		val := []byte("cp-alt-0123456789")
		var kbuf [20]byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			k := appendBenchDec(append(kbuf[:0], "ca-"...), uint64(i), 9)
			if err := handles[i&1].Update(context.Background(), func(tx *Tx) error {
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
}

//gofresh:pure
func BenchmarkCrossProcessScopedParallelApply(b *testing.B) {
	b.Run("scopes-4", func(b *testing.B) {
		const trees, updates, puts = 4, 16, 64
		val := []byte("cp-scoped-value-0123456789")
		path := filepath.Join(benchDir(b), "cp-scoped.pando")
		var treeNames [trees]string
		var scopes [trees][]string
		for i := 0; i < trees; i++ {
			treeNames[i] = fmt.Sprintf("t%d", i)
			scopes[i] = []string{treeNames[i]}
		}
		db, err := Create(path, Options{
			CrossProcess: &CrossProcessOptions{MaxReaders: 128, RetryInterval: 5 * time.Millisecond},
		}, func(tx *Tx) error {
			for i := 0; i < trees; i++ {
				if _, err := tx.CreateTree(treeNames[i], TreeConfig{}); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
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
					err := db.UpdateScoped(context.Background(), scope, func(tx *Tx) error {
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
					})
					if err != nil {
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
	})
}

//gofresh:pure
func BenchmarkCrossProcessWaitCommit(b *testing.B) {
	cpOpt := Options{
		CrossProcess: &CrossProcessOptions{MaxReaders: 128, RetryInterval: 2 * time.Millisecond},
	}

	b.Run("already-committed-fastpath", func(b *testing.B) {
		path := filepath.Join(benchDir(b), "cp-wc-fast.pando")
		seedCrossProcBenchDB(b, path, nil, 64)
		dbW, err := Open(path, cpOpt)
		if err != nil {
			b.Fatal(err)
		}
		defer dbW.Close()
		if err := dbW.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			return tr.Put([]byte("bump"), []byte("1"))
		}); err != nil {
			b.Fatal(err)
		}
		dbR, err := Open(path, cpOpt)
		if err != nil {
			b.Fatal(err)
		}
		defer dbR.Close()

		ctx := context.Background()
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			seq, err := dbR.WaitCommit(ctx, 1)
			if err != nil || seq < 2 {
				b.Fatalf("WaitCommit(1) = (%d, %v), want (>=2, nil)", seq, err)
			}
		}
	})

	b.Run("writer-wake-roundtrip", func(b *testing.B) {
		path := filepath.Join(benchDir(b), "cp-wc-wake.pando")
		seedCrossProcBenchDB(b, path, nil, 64)
		dbW, err := Open(path, cpOpt)
		if err != nil {
			b.Fatal(err)
		}
		dbR, err := Open(path, cpOpt)
		if err != nil {
			dbW.Close()
			b.Fatal(err)
		}

		reqCh := make(chan int, 1)
		errCh := make(chan error, 1)
		var writerWG sync.WaitGroup
		writerWG.Add(1)
		go func() {
			defer writerWG.Done()
			val := []byte("wake")
			var kbuf [20]byte
			for step := range reqCh {
				k := appendBenchDec(append(kbuf[:0], "wk-"...), uint64(step), 8)
				if err := dbW.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.Tree("t")
					if err != nil {
						return err
					}
					return tr.Put(k, val)
				}); err != nil {
					select {
					case errCh <- err:
					default:
					}
					return
				}
			}
		}()
		b.Cleanup(func() {
			close(reqCh)
			writerWG.Wait()
			_ = dbR.Close()
			_ = dbW.Close()
		})

		curSeq, err := dbR.WaitCommit(context.Background(), 0)
		if err != nil {
			b.Fatal(err)
		}
		ctx := context.Background()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			reqCh <- i
			nextSeq, err := dbR.WaitCommit(ctx, curSeq)
			if err != nil || nextSeq <= curSeq {
				select {
				case werr := <-errCh:
					b.Fatalf("writer error: %v (WaitCommit: %d, %v)", werr, nextSeq, err)
				default:
				}
				b.Fatalf("WaitCommit(%d) = (%d, %v)", curSeq, nextSeq, err)
			}
			curSeq = nextSeq
		}
	})
}
