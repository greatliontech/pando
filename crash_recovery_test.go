package pando

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"
)

// TestDeterministicSimVFSCrashAndSubsetTearMatrix drives root pando.DB over
// simVFS across {EveryCommit, Anchored} x {Plain, Encrypted} x {4K, 16K OS page}
// with multi-tree writes, DiskLimit ErrNoSpace aborts, Reboot, and multi-seed
// RebootSubset crash recovery against modelDB.
func TestDeterministicSimVFSCrashAndSubsetTearMatrix(t *testing.T) {
	encKey := bytes.Repeat([]byte{0x77}, 32)
	for _, tc := range []struct {
		name      string
		anchored  bool
		encrypted bool
		osPage    int64
	}{
		{"every-plain-4k", false, false, 4096},
		{"every-plain-16k", false, false, 16384},
		{"anchored-plain-4k", true, false, 4096},
		{"every-encrypted-4k", false, true, 4096},
		{"anchored-encrypted-16k", true, true, 16384},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sv := newSimVFS(16 << 20)
			sv.osPageSize = tc.osPage
			var key []byte
			if tc.encrypted {
				key = encKey
			}
			opt := Options{
				MaxSize:       16 << 20,
				Anchored:      tc.anchored,
				EncryptionKey: key,
			}

			anchorModel := newModelDB()
			liveModel := newModelDB()
			var commitStates []*modelDB

			db, err := createWithVFS("", opt, sv, func(tx *Tx) error {
				if _, err := tx.CreateTree("kv", TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated}); err != nil {
					return err
				}
				if _, err := tx.CreateTree("buf", TreeConfig{Branch: BranchBuffered, SidecarDepth: 1}); err != nil {
					return err
				}
				liveModel.CreateTree("kv", TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated})
				liveModel.CreateTree("buf", TreeConfig{Branch: BranchBuffered, SidecarDepth: 1})
				return nil
			})
			if err != nil {
				t.Fatalf("createWithVFS: %v", err)
			}
			anchorModel = liveModel.Clone()
			commitStates = append(commitStates, anchorModel)

			sv.SetDiskLimit(sv.size + 4096)
			limErr := db.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("kv")
				if err != nil {
					return err
				}
				return tr.Put([]byte("oversize"), bytes.Repeat([]byte{'Z'}, 32*4096))
			})
			sv.SetDiskLimit(-1)
			if !errors.Is(limErr, ErrNoSpace) || errors.Is(limErr, ErrFaulted) {
				_ = db.Close()
				t.Fatalf("DiskLimit Update = %v, want ErrNoSpace without ErrFaulted", limErr)
			}

			for step := 1; step <= 6; step++ {
				if err := db.Update(context.Background(), func(tx *Tx) error {
					kvT, err := tx.Tree("kv")
					if err != nil {
						return err
					}
					bufT, err := tx.Tree("buf")
					if err != nil {
						return err
					}
					for j := 0; j < 20; j++ {
						k := fmt.Appendf(nil, "s%02d/k%03d", step, j)
						v := fmt.Appendf(nil, "val-%02d-%03d", step, j)
						if err := kvT.Put(k, v); err != nil {
							return err
						}
						if err := bufT.Put(k, v); err != nil {
							return err
						}
						liveModel.Put("kv", k, v)
						liveModel.Put("buf", k, v)
					}
					return nil
				}); err != nil {
					_ = db.Close()
					t.Fatalf("step %d Update: %v", step, err)
				}
				snap := liveModel.Clone()
				commitStates = append(commitStates, snap)
				if !tc.anchored {
					anchorModel = snap
				} else if step == 3 {
					if err := db.Checkpoint(context.Background()); err != nil {
						_ = db.Close()
						t.Fatalf("Checkpoint: %v", err)
					}
					anchorModel = snap
				}
			}

			sv.ArmCrashAt(sv.Ops(), 0)
			_ = db.Close()
			if sv.wroteAfterClose {
				t.Fatal("detected write after WindowClose")
			}

			baseDur := append([]byte(nil), sv.durable[:sv.hi]...)
			baseVol := append([]byte(nil), sv.volatile[:sv.hi]...)
			baseDirty := make([]int64, 0, len(sv.dirty4K))
			for pg := range sv.dirty4K {
				baseDirty = append(baseDirty, pg)
			}
			baseSize, baseDurSize, baseHi := sv.size, sv.durSize, sv.hi

			for seed := uint64(1); seed <= 12; seed++ {
				copy(sv.durable[:baseHi], baseDur)
				copy(sv.volatile[:baseHi], baseVol)
				clear(sv.dirty4K)
				for _, pg := range baseDirty {
					sv.dirty4K[pg] = struct{}{}
				}
				sv.size, sv.durSize, sv.hi = baseSize, baseDurSize, baseHi

				rng := rand.New(rand.NewPCG(seed, seed*13+7))
				sv.RebootSubset(rng)
				sv.SetForbidWrite(true)
				roOpt := Options{
					MaxSize:       16 << 20,
					ReadOnly:      true,
					EncryptionKey: key,
				}
				recDB, err := openWithVFS("", roOpt, sv)
				if err != nil {
					t.Fatalf("seed %d RebootSubset openWithVFS: %v", seed, err)
				}
				sv.SetForbidWrite(false)

				var recSeq uint64
				_ = recDB.View(func(tx *Tx) error {
					recSeq = tx.Seq()
					return nil
				})
				minSeq := uint64(len(commitStates))
				if tc.anchored {
					minSeq = 4
				}
				if recSeq < minSeq || int(recSeq) > len(commitStates) {
					recDB.Close()
					t.Fatalf("seed %d recovered Seq = %d, want in [%d, %d]", seed, recSeq, minSeq, len(commitStates))
				}
				commitStates[recSeq-1].AssertMatches(t, recDB, true)
				if err := recDB.Close(); err != nil {
					t.Fatalf("seed %d Close: %v", seed, err)
				}
			}

			copy(sv.durable[:baseHi], baseDur)
			copy(sv.volatile[:baseHi], baseVol)
			clear(sv.dirty4K)
			for _, pg := range baseDirty {
				sv.dirty4K[pg] = struct{}{}
			}
			sv.size, sv.durSize, sv.hi = baseSize, baseDurSize, baseHi
			sv.Reboot()

			recDB, err := openWithVFS("", opt, sv)
			if err != nil {
				t.Fatalf("strict Reboot openWithVFS: %v", err)
			}
			defer recDB.Close()
			anchorModel.AssertMatches(t, recDB, true)
		})
	}
}
