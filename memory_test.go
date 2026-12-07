package pando

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/greatliontech/pando/internal/pager"
)

// TestOptionsMemoryContractShrinkCloneAndConcurrency verifies REQ-core-memory:
// option validation (path == "", Open refusal, ReadOnly/CrossProcess refusals),
// Seq=1 initialization via Create and OpenOrCreate, lazy anonymous-VM page
// commitment, physical page release on shrink, Snapshot.CloneTo(dstPath) export
// to disk (reopenable in Single, ReadOnly, and CrossProcess modes), and
// concurrent race safety.
func TestOptionsMemoryContractShrinkCloneAndConcurrency(t *testing.T) {
	if _, err := Open("", Options{Memory: true}); err == nil || errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open(Memory:true) = %v, want non-ErrCorrupt config error", err)
	}
	nonEmptyPath := filepath.Join(t.TempDir(), "unexpected.pando")
	for _, verb := range []struct {
		name string
		fn   func() (*DB, error)
	}{
		{"Open-nonempty", func() (*DB, error) { return Open(nonEmptyPath, Options{Memory: true}) }},
		{"Create-nonempty", func() (*DB, error) { return Create(nonEmptyPath, Options{Memory: true}, nil) }},
		{"OpenOrCreate-nonempty", func() (*DB, error) { return OpenOrCreate(nonEmptyPath, Options{Memory: true}, nil) }},
		{"Create-ReadOnly", func() (*DB, error) { return Create("", Options{Memory: true, ReadOnly: true}, nil) }},
		{"OpenOrCreate-ReadOnly", func() (*DB, error) { return OpenOrCreate("", Options{Memory: true, ReadOnly: true}, nil) }},
		{"Create-CrossProcess", func() (*DB, error) {
			return Create("", Options{Memory: true, CrossProcess: &CrossProcessOptions{}}, nil)
		}},
		{"OpenOrCreate-CrossProcess", func() (*DB, error) {
			return OpenOrCreate("", Options{Memory: true, CrossProcess: &CrossProcessOptions{}}, nil)
		}},
		{"Create-too-small-MaxSize", func() (*DB, error) {
			return Create("", Options{Memory: true, MaxSize: 4096}, nil)
		}},
	} {
		if db, err := verb.fn(); err == nil {
			_ = db.Close()
			t.Fatalf("%s succeeded, want error", verb.name)
		}
	}
	if _, err := os.Stat(nonEmptyPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rejected Options.Memory call touched disk path %s: %v", nonEmptyPath, err)
	}
	if _, err := Create("", Options{Memory: true, ReadOnly: true}, nil); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("Memory+ReadOnly = %v, want ErrReadOnly", err)
	}

	var initSeq uint64
	db, err := OpenOrCreate("", Options{Memory: true}, func(tx *Tx) error {
		initSeq = tx.Seq()
		tr, err := tx.CreateTree("items", TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated})
		if err != nil {
			return err
		}
		return tr.Put([]byte("seed"), []byte("one"))
	})
	if err != nil {
		t.Fatalf("OpenOrCreate(Memory:true): %v", err)
	}
	defer func() { _ = db.Close() }()
	if initSeq != 1 {
		t.Fatalf("init Tx.Seq() = %d, want 1", initSeq)
	}
	st0 := db.Stats()
	if st0.MaxSizeUnits != (64<<30)/4096 {
		t.Fatalf("MaxSizeUnits = %d, want %d (64 GiB)", st0.MaxSizeUnits, (64<<30)/4096)
	}

	mv, ok := db.p.VFS().(*pager.MemoryVFS)
	if !ok {
		t.Fatalf("Memory DB VFS = %T, want *pager.MemoryVFS", db.p.VFS())
	}
	initialCommitted := mv.CommittedBytes()
	if initialCommitted == 0 || initialCommitted > 4<<20 {
		t.Fatalf("unexpected initial CommittedBytes = %d (expected small lazy granule)", initialCommitted)
	}

	bigPayload := bytes.Repeat([]byte{'M'}, 8192)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("items")
		if err != nil {
			return err
		}
		for i := 0; i < 600; i++ {
			if err := tr.Put(fmt.Appendf(nil, "bulk/%05d", i), bigPayload); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("bulk populate: %v", err)
	}
	peakCommitted := mv.CommittedBytes()
	if peakCommitted < 4<<20 {
		t.Fatalf("peakCommitted = %d, want >= 4 MiB", peakCommitted)
	}

	sn, err := db.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	clonePath := filepath.Join(t.TempDir(), "exported.pando")
	if err := sn.CloneTo(context.Background(), clonePath); err != nil {
		sn.Close()
		t.Fatalf("Snapshot.CloneTo from Memory DB: %v", err)
	}
	if err := sn.Close(); err != nil {
		t.Fatalf("Snapshot.Close: %v", err)
	}

	for _, reopenOpt := range []Options{
		{},
		{ReadOnly: true},
		{CrossProcess: &CrossProcessOptions{MaxReaders: 16}},
	} {
		diskDB, err := Open(clonePath, reopenOpt)
		if err != nil {
			t.Fatalf("Open(cloned file, %+v): %v", reopenOpt, err)
		}
		if err := diskDB.View(func(tx *Tx) error {
			tr, err := tx.Tree("items")
			if err != nil {
				return err
			}
			v, ok, err := tr.Get([]byte("bulk/00599"))
			if err != nil || !ok || !bytes.Equal(v, bigPayload) {
				return fmt.Errorf("cloned bulk/00599 = (len=%d, %v, %v)", len(v), ok, err)
			}
			return nil
		}); err != nil {
			diskDB.Close()
			t.Fatalf("cloned View (%+v): %v", reopenOpt, err)
		}
		if err := diskDB.Close(); err != nil {
			t.Fatalf("cloned Close (%+v): %v", reopenOpt, err)
		}
	}

	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("items")
		if err != nil {
			return err
		}
		return tr.DeleteRange([]byte("bulk/"), []byte("bulk0"))
	}); err != nil {
		t.Fatalf("DeleteRange: %v", err)
	}
	for i := 0; i < 24; i++ {
		rep, err := db.CompactStep(context.Background(), 256)
		if err != nil {
			t.Fatalf("CompactStep %d: %v", i, err)
		}
		if rep.Done && rep.Released == 0 && i > 2 {
			break
		}
	}
	shrunkCommitted := mv.CommittedBytes()
	if shrunkCommitted >= peakCommitted {
		t.Fatalf("MemoryVFS did not decommit shrunk tail: shrunk=%d >= peak=%d", shrunkCommitted, peakCommitted)
	}

	if err := db.Update(context.Background(), func(tx *Tx) error {
		_, err := tx.CreateTree("aux", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	startSeq := db.committed.Load().Seq()
	waitDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		seq, err := db.WaitCommit(ctx, startSeq)
		if err != nil {
			waitDone <- err
			return
		}
		if seq <= startSeq {
			waitDone <- fmt.Errorf("seq %d <= %d", seq, startSeq)
			return
		}
		waitDone <- nil
	}()

	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			treeName := "items"
			if w%2 == 1 {
				treeName = "aux"
			}
			for j := 0; j < 25; j++ {
				if err := db.UpdateScoped(context.Background(), []string{treeName}, func(tx *Tx) error {
					tr, err := tx.Tree(treeName)
					if err != nil {
						return err
					}
					return tr.Put(fmt.Appendf(nil, "c/%d/%03d", w, j), []byte("ok"))
				}); err != nil {
					t.Errorf("UpdateScopedContext: %v", err)
					return
				}
				if err := db.View(func(tx *Tx) error {
					tr, err := tx.Tree("items")
					if err != nil {
						return err
					}
					_, ok, err := tr.Get([]byte("seed"))
					if err != nil || !ok {
						return fmt.Errorf("seed get = (%v, %v)", ok, err)
					}
					return nil
				}); err != nil {
					t.Errorf("View: %v", err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	if err := <-waitDone; err != nil {
		t.Fatalf("WaitCommit on Memory DB: %v", err)
	}
	if leaked, err := db.SweepLeaked(context.Background()); err != nil || leaked != 0 {
		t.Fatalf("SweepLeaked = (%d, %v), want (0, nil)", leaked, err)
	}
}

// TestBackendModesOracleMatrix runs an identical multi-tree lifecycle (plain,
// segregated, buffered-sidecar, version-suffixed, multi-unit 16 KiB nodes, bulk
// Load, DeleteRange, DropTreeLenient, SweepLeaked, CompactStep, DefragStep, and
// Snapshot isolation) across all 8 memory and OS store backends against modelDB.
func TestBackendModesOracleMatrix(t *testing.T) {
	configs := []struct {
		name string
		cfg  TreeConfig
	}{
		{"plain", TreeConfig{Leaf: LeafInterleaved, Branch: BranchPlain}},
		{"seg16k", TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated, NodeSize: Node16KiB}},
		{"bufsfx", TreeConfig{
			Leaf:         LeafSegregated,
			Branch:       BranchBuffered,
			SuffixWidth:  8,
			SidecarDepth: 1,
			BufferFence:  true,
			Drain:        DrainFullest,
		}},
		{"temp", TreeConfig{Leaf: LeafInterleaved, Branch: BranchSegregated}},
	}

	for _, mode := range allBackendModes() {
		t.Run(mode.name, func(t *testing.T) {
			model := newModelDB()
			db, path := openBackendDB(t, mode, func(tx *Tx) error {
				for _, tc := range configs {
					if _, err := tx.CreateTree(tc.name, tc.cfg); err != nil {
						return err
					}
					model.CreateTree(tc.name, tc.cfg)
				}
				return nil
			})
			closed := false
			defer func() {
				if !closed {
					_ = db.Close()
				}
			}()

			bigVal := bytes.Repeat([]byte{0x5A}, 10_000)
			if err := db.Update(context.Background(), func(tx *Tx) error {
				for _, tc := range configs {
					tr, err := tx.Tree(tc.name)
					if err != nil {
						return err
					}
					for i := 0; i < 80; i++ {
						var k []byte
						if tc.cfg.SuffixWidth == 8 {
							k = fmt.Appendf(nil, "row/%03d/", i%20)
							var sfx [8]byte
							binary.BigEndian.PutUint64(sfx[:], ^uint64(i+1))
							k = append(k, sfx[:]...)
						} else {
							k = fmt.Appendf(nil, "key/%04d", i)
						}
						v := fmt.Appendf(nil, "%s-val-%04d", tc.name, i)
						if i == 7 {
							v = bigVal
						}
						if err := tr.Put(k, v); err != nil {
							return err
						}
						model.Put(tc.name, k, v)
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("populate Update: %v", err)
			}
			model.AssertMatches(t, db, true)

			snapModel := model.Clone()
			sn, err := db.Snapshot()
			if err != nil {
				t.Fatalf("Snapshot: %v", err)
			}

			var loaded [][2][]byte
			for i := 0; i < 50; i++ {
				k := fmt.Appendf(nil, "loaded/%04d", i)
				v := fmt.Appendf(nil, "lval-%04d", i)
				loaded = append(loaded, [2][]byte{k, v})
			}
			if err := db.Update(context.Background(), func(tx *Tx) error {
				trPlain, err := tx.Tree("plain")
				if err != nil {
					return err
				}
				idx := 0
				if err := trPlain.Load(func() ([]byte, []byte, bool, error) {
					if idx >= len(loaded) {
						return nil, nil, false, nil
					}
					p := loaded[idx]
					idx++
					return p[0], p[1], true, nil
				}); err != nil {
					return err
				}
				model.ReplaceAll("plain", loaded)

				trSeg, err := tx.Tree("seg16k")
				if err != nil {
					return err
				}
				lo, hi := []byte("key/0015"), []byte("key/0060")
				if err := trSeg.DeleteRange(lo, hi); err != nil {
					return err
				}
				model.DeleteRange("seg16k", lo, hi)

				if _, err := tx.DropTreeLenient("temp"); err != nil {
					return err
				}
				model.DropTree("temp")
				return nil
			}); err != nil {
				sn.Close()
				t.Fatalf("mutate UpdateContext: %v", err)
			}

			if err := sn.View(func(tx *Tx) error {
				tr, err := tx.Tree("temp")
				if err != nil {
					return err
				}
				v, ok, err := tr.Get([]byte("key/0007"))
				if err != nil || !ok || !bytes.Equal(v, bigVal) {
					return fmt.Errorf("pinned snapshot temp/key/0007 = (len=%d, %v, %v)", len(v), ok, err)
				}
				names, err := tx.Trees(nil, nil)
				if err != nil || len(names) != len(snapModel.trees) {
					return fmt.Errorf("pinned snapshot Trees = %v, err=%v", names, err)
				}
				return nil
			}); err != nil {
				sn.Close()
				t.Fatalf("Snapshot.View isolation check: %v", err)
			}
			if err := sn.Close(); err != nil {
				t.Fatalf("Snapshot.Close: %v", err)
			}

			if _, err := db.CompactStep(context.Background(), 64); err != nil {
				t.Fatalf("CompactStep: %v", err)
			}
			if _, err := db.DefragStep(context.Background(), 64); err != nil {
				t.Fatalf("DefragStep: %v", err)
			}
			if leaked, err := db.SweepLeaked(context.Background()); err != nil || leaked != 0 {
				t.Fatalf("SweepLeaked = (%d, %v), want (0, nil)", leaked, err)
			}
			model.AssertMatches(t, db, true)

			if !mode.opt.Memory {
				if err := db.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				closed = true
				reopenOpt := mode.opt
				db2, err := Open(path, reopenOpt)
				if err != nil {
					t.Fatalf("reopen Open: %v", err)
				}
				defer db2.Close()
				model.AssertMatches(t, db2, true)
			}
		})
	}
}
