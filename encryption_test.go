package pando

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/zeebo/xxh3"
	"pgregory.net/rapid"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

// TestEncryptedKeyConfigRefusalTable pins exact ErrInvalidKey configuration
// refusal (never wrapping ErrCorrupt, leaving zero temporary files) across
// invalid key lengths, missing/wrong keys on encrypted stores, keys passed to
// unencrypted stores, and caller key-slice zeroing after Create/Open.
func TestEncryptedKeyConfigRefusalTable(t *testing.T) {
	dir := t.TempDir()
	for _, klen := range []int{1, 15, 16, 31, 33, 64} {
		badKey := bytes.Repeat([]byte{0x11}, klen)
		target := filepath.Join(dir, fmt.Sprintf("bad-%d.pando", klen))
		if _, err := Create(target, Options{EncryptionKey: badKey}, nil); !errors.Is(err, ErrInvalidKey) || errors.Is(err, ErrCorrupt) {
			t.Fatalf("Create(keyLen=%d) = %v, want ErrInvalidKey (not ErrCorrupt)", klen, err)
		}
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != 0 {
			t.Fatalf("Create(keyLen=%d) left directory entries %v (err=%v)", klen, entries, err)
		}
	}

	// Create an encrypted store, zero the caller's key slice right after Create,
	// write data, close, and verify Open refusals and valid reopen.
	origKey := bytes.Repeat([]byte{0x88}, 32)
	callerKey := bytes.Clone(origKey)
	wrongKey := bytes.Repeat([]byte{0x89}, 32)
	encPath := filepath.Join(dir, "enc.pando")

	db, err := Create(encPath, Options{EncryptionKey: callerKey}, func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("secret-key"), []byte("CANARY-SECRET-VALUE-AT-REST"))
	})
	if err != nil {
		t.Fatal(err)
	}
	clear(callerKey) // caller wipes key immediately after Create
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		return tr.Put([]byte("secret-key-2"), []byte("CANARY-SECRET-VALUE-2-AT-REST"))
	}); err != nil {
		t.Fatalf("Update after caller key zeroing: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	raw, err := os.ReadFile(encPath)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte("CANARY-SECRET")) {
		t.Fatal("plaintext canary leaked onto disk")
	}

	// Missing key, wrong key, and invalid-length key on Open -> ErrInvalidKey (never ErrCorrupt).
	for _, tc := range []struct {
		name string
		key  []byte
	}{
		{"nil-key", nil},
		{"wrong-key", wrongKey},
		{"16B-key", origKey[:16]},
		{"33B-key", append(bytes.Clone(origKey), 0x01)},
	} {
		if _, err := Open(encPath, Options{EncryptionKey: tc.key}); !errors.Is(err, ErrInvalidKey) || errors.Is(err, ErrCorrupt) {
			t.Fatalf("Open(%s) = %v, want ErrInvalidKey (not ErrCorrupt)", tc.name, err)
		}
	}

	// Unencrypted store opened with a 32-byte key -> ErrInvalidKey (never ErrCorrupt).
	plainPath := filepath.Join(dir, "plain.pando")
	pdb, err := Create(plainPath, Options{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := pdb.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(plainPath, Options{EncryptionKey: origKey}); !errors.Is(err, ErrInvalidKey) || errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open(plain with key) = %v, want ErrInvalidKey (not ErrCorrupt)", err)
	}

	// Valid reopen + caller zeroing key right after Open.
	openKey := bytes.Clone(origKey)
	rdb, err := Open(encPath, Options{EncryptionKey: openKey})
	if err != nil {
		t.Fatalf("Open(valid key): %v", err)
	}
	clear(openKey)
	defer rdb.Close()
	if err := rdb.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		v, ok, err := tr.Get([]byte("secret-key-2"))
		if err != nil || !ok || string(v) != "CANARY-SECRET-VALUE-2-AT-REST" {
			return fmt.Errorf("got (%q, %v, %v)", v, ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestCompactRelocateDetectsPostOpenOverflowRot pins REQ-core-corruption-verdict
// clause 2 and REQ-maint-compact on overflow runs: if an overflow head or
// follower unit rots on disk AFTER a warm read populated pageVerified/runVerified
// (or plainCache when encrypted), CompactStep MUST bypass those caches, detect
// the rot with ErrCorrupt+ErrDigest, and never launder corrupted bytes into a
// freshly checksummed/sealed overflow run.
func TestCompactRelocateDetectsPostOpenOverflowRot(t *testing.T) {
	key := bytes.Repeat([]byte{0x91}, 32)
	for _, enc := range []bool{false, true} {
		for _, rotFollower := range []bool{false, true} {
			name := fmt.Sprintf("encrypted=%v/rotFollower=%v", enc, rotFollower)
			t.Run(name, func(t *testing.T) {
				var opt Options
				if enc {
					opt.EncryptionKey = key
				}
				db, path := openTemp(t, opt)
				defer db.Close()

				// Create low-unit free space, then place an overflow value high above it,
				// then delete the low keys so CompactStep relocates the high overflow run downward!
				bigVal := bytes.Repeat([]byte{0x3c}, 2*4096+77)
				if err := db.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.CreateTree("t", TreeConfig{})
					if err != nil {
						return err
					}
					for i := 0; i < 80; i++ {
						if err := tr.Put([]byte(fmt.Sprintf("pad/%04d", i)), bytes.Repeat([]byte{'p'}, 900)); err != nil {
							return err
						}
					}
					return tr.Put([]byte("zz-big"), bigVal)
				}); err != nil {
					t.Fatal(err)
				}
				if err := db.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.Tree("t")
					if err != nil {
						return err
					}
					return tr.DeleteRange([]byte("pad/"), []byte("pad~"))
				}); err != nil {
					t.Fatal(err)
				}

				// Locate zz-big's overflow head unit and warm all read caches (pageVerified, runVerified, plainCache)!
				var extHead node.UnitID
				if err := db.View(func(tx *Tx) error {
					tr, err := tx.Tree("t")
					if err != nil {
						return err
					}
					got, ok, err := tr.Get([]byte("zz-big"))
					if err != nil || !ok || !bytes.Equal(got, bigVal) {
						return fmt.Errorf("warm Get failed: ok=%v err=%v", ok, err)
					}
					return tr.t.Reach(func(node.UnitID, int) {}, func(head node.UnitID, _ int) {
						extHead = head
					})
				}); err != nil {
					t.Fatal(err)
				}
				if extHead == 0 {
					t.Fatal("failed to locate overflow extent head")
				}

				// Flip 1 byte in the live backing file while DB remains open with warm caches!
				targetUnit := extHead
				if rotFollower {
					targetUnit = extHead + 1
				}
				f, err := os.OpenFile(path, os.O_RDWR, 0)
				if err != nil {
					t.Fatal(err)
				}
				off := int64(targetUnit)*4096 + 128
				var b [1]byte
				if _, err := f.ReadAt(b[:], off); err != nil {
					_ = f.Close()
					t.Fatal(err)
				}
				b[0] ^= 0x01
				if _, err := f.WriteAt(b[:], off); err != nil {
					_ = f.Close()
					t.Fatal(err)
				}
				_ = f.Close()

				_, cerr := db.CompactStep(context.Background(), 6)
				if !errors.Is(cerr, ErrCorrupt) || !errors.Is(cerr, ErrDigest) {
					t.Fatalf("CompactStep over post-warm rotted overflow run = %v, want ErrCorrupt+ErrDigest", cerr)
				}
			})
		}
	}
}

// TestEncryptedWarmViewZeroAllocs verifies that warm encrypted point reads and
// bidirectional cursor scans allocate 0 B/op (0 allocs/op) across both plain
// and buffered-sidecar trees.
func TestEncryptedWarmViewZeroAllocs(t *testing.T) {
	if freshHandles {
		t.Skip("handle pooling disabled under -race")
	}
	key := bytes.Repeat([]byte{0xa5}, 32)
	for _, tc := range []struct {
		name string
		cfg  TreeConfig
	}{
		{"plain", TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated}},
		{"buffered-sidecar", TreeConfig{Leaf: LeafInterleaved, Branch: BranchBuffered, BufferFence: true, SidecarDepth: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, _ := openTemp(t, Options{EncryptionKey: key})
			defer db.Close()
			if err := db.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.CreateTree("t", tc.cfg)
				if err != nil {
					return err
				}
				for i := 0; i < 300; i++ {
					if err := tr.Put([]byte(fmt.Sprintf("k/%04d", i)), []byte("encrypted-value")); err != nil {
						return err
					}
				}
				return tr.Put([]byte("big"), bytes.Repeat([]byte{'X'}, 6000))
			}); err != nil {
				t.Fatal(err)
			}

			k150 := []byte("k/0150")
			k151 := []byte("k/0151")
			k200 := []byte("k/0200")
			probe := func() {
				if err := db.View(func(tx *Tx) error {
					tr, err := tx.Tree("t")
					if err != nil {
						return err
					}
					if _, ok, err := tr.Get(k150); err != nil || !ok {
						return fmt.Errorf("get k/0150: %v %v", ok, err)
					}
					c := tr.Cursor()
					if !c.SeekGE(k151) {
						return fmt.Errorf("seek k/0151 failed: %v", c.Err())
					}
					if v, err := c.Value(); err != nil || string(v) != "encrypted-value" {
						return fmt.Errorf("value k/0151: %q err=%v", v, err)
					}
					if !c.SeekLT(k200) || !c.Prev() || !c.Last() {
						return fmt.Errorf("reverse cursor failed: %v", c.Err())
					}
					return c.Err()
				}); err != nil {
					t.Fatal(err)
				}
			}
			probe() // warm plainCache and pools
			if got := testing.AllocsPerRun(50, probe); got != 0 {
				t.Fatalf("warm encrypted View allocs = %v, want 0", got)
			}
		})
	}
}

// TestPropEncryptedDBStateful verifies full encrypted DB equivalence against an
// in-memory sorted oracle across layouts, multi-unit geometries, SuffixWidth,
// overflow keys/values, UpdateScoped parallel shards, Load, DeleteRange,
// CompactStep, DefragStep, SweepLeaked, Scrub, CloneTo, and reopen.
func TestPropEncryptedDBStateful(t *testing.T) {
	rootDir := t.TempDir()
	var iter int
	rapid.Check(t, func(t *rapid.T) {
		iter++
		dir := filepath.Join(rootDir, fmt.Sprintf("run-%d", iter))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "enc.pando")
		key := rapid.SliceOfN(rapid.Byte(), 32, 32).Draw(t, "key")
		anchored := rapid.Bool().Draw(t, "anchored")
		exp := uint8(rapid.SampledFrom([]int{0, 1, 2, 3, 4}).Draw(t, "nodeSizeExp"))
		if testing.Short() && exp >= 2 {
			exp = 1
		}
		leaf := rapid.SampledFrom([]LeafLayout{LeafInterleaved, LeafSegregated}).Draw(t, "leaf")
		branch := rapid.SampledFrom([]BranchLayout{BranchPlain, BranchSegregated, BranchBuffered}).Draw(t, "branch")
		tcfgA := TreeConfig{
			NodeSize: NodeSize(exp),
			Leaf:     leaf,
			Branch:   branch,
		}
		if branch == BranchBuffered {
			tcfgA.BufferFence = rapid.Bool().Draw(t, "fence")
			tcfgA.SidecarDepth = uint8(rapid.IntRange(0, 2).Draw(t, "sidecar"))
		}
		tcfgB := TreeConfig{
			NodeSize:    Node8KiB,
			SuffixWidth: 8,
			Leaf:        LeafSegregated,
			Branch:      BranchBuffered,
			BufferFence: true,
		}

		const testMaxSize = 64 << 20
		db, err := Create(path, Options{Anchored: anchored, MaxSize: testMaxSize, EncryptionKey: key}, func(tx *Tx) error {
			if _, err := tx.CreateTree("a", tcfgA); err != nil {
				return err
			}
			_, err := tx.CreateTree("b", tcfgB)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if db != nil {
				_ = db.Close()
			}
		}()

		oracleA := map[string][]byte{}
		oracleB := map[string][]byte{}
		canary := []byte("CANARY-PROP-PLAINTEXT-MUST-NOT-LEAK")

		nSteps := rapid.IntRange(10, 22).Draw(t, "steps")
		for step := 0; step < nSteps; step++ {
			op := rapid.IntRange(0, 6).Draw(t, fmt.Sprintf("op%d", step))
			switch op {
			case 0, 1:
				// Put batch (inline + occasional overflow keys/values).
				cnt := rapid.IntRange(1, 12).Draw(t, fmt.Sprintf("cnt%d", step))
				type kv struct {
					k string
					v []byte
				}
				var batch []kv
				for j := 0; j < cnt; j++ {
					id := rapid.IntRange(0, 60).Draw(t, fmt.Sprintf("k%d_%d", step, j))
					k := fmt.Sprintf("k/%04d", id)
					if rapid.IntRange(0, 9).Draw(t, fmt.Sprintf("ko%d_%d", step, j)) == 0 {
						k = string(bytes.Repeat([]byte{'K'}, 2400)) + k
					}
					v := append(bytes.Clone(canary), fmt.Sprintf(":%d:%d", step, j)...)
					if rapid.IntRange(0, 7).Draw(t, fmt.Sprintf("vo%d_%d", step, j)) == 0 {
						v = append(bytes.Repeat([]byte{byte(step + 1)}, 5000), canary...)
					}
					batch = append(batch, kv{k, v})
				}
				if err := db.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.Tree("a")
					if err != nil {
						return err
					}
					for _, it := range batch {
						if err := tr.Put([]byte(it.k), it.v); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				for _, it := range batch {
					oracleA[it.k] = it.v
				}
			case 2:
				// DeleteRange on "a".
				loID := rapid.IntRange(0, 30).Draw(t, fmt.Sprintf("lo%d", step))
				hiID := rapid.IntRange(loID, 61).Draw(t, fmt.Sprintf("hi%d", step))
				lo := fmt.Sprintf("k/%04d", loID)
				hi := fmt.Sprintf("k/%04d", hiID)
				if err := db.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.Tree("a")
					if err != nil {
						return err
					}
					return tr.DeleteRange([]byte(lo), []byte(hi))
				}); err != nil {
					t.Fatal(err)
				}
				for k := range oracleA {
					if k >= lo && k < hi {
						delete(oracleA, k)
					}
				}
			case 3:
				// Disjoint parallel UpdateScoped across "a" and "b" (exercises encrypted Shard + Fold!).
				kA := fmt.Sprintf("k/%04d", rapid.IntRange(0, 60).Draw(t, fmt.Sprintf("sa%d", step)))
				vA := append(bytes.Clone(canary), []byte("-scoped")...)
				errs := make(chan error, 2)
				go func() {
					errs <- db.UpdateScoped(context.Background(), []string{"a"}, func(tx *Tx) error {
						tr, err := tx.Tree("a")
						if err != nil {
							return err
						}
						return tr.Put([]byte(kA), vA)
					})
				}()
				var bKey []byte
				var sfx [8]byte
				binary.BigEndian.PutUint64(sfx[:], uint64(step+1))
				bKey = append([]byte(fmt.Sprintf("row/%02d", step%4)), sfx[:]...)
				go func() {
					errs <- db.UpdateScoped(context.Background(), []string{"b"}, func(tx *Tx) error {
						tr, err := tx.Tree("b")
						if err != nil {
							return err
						}
						return tr.Put(bKey, canary)
					})
				}()
				for range 2 {
					if err := <-errs; err != nil {
						t.Fatal(err)
					}
				}
				oracleA[kA] = vA
				oracleB[string(bKey)] = canary
			case 4:
				// Sorted Load on "a".
				var keys []string
				for i := 0; i < 20; i++ {
					keys = append(keys, fmt.Sprintf("k/%04d", i*2))
				}
				slices.Sort(keys)
				val := append(bytes.Clone(canary), []byte("-loaded")...)
				if err := db.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.Tree("a")
					if err != nil {
						return err
					}
					idx := 0
					return tr.Load(func() ([]byte, []byte, bool, error) {
						if idx >= len(keys) {
							return nil, nil, false, nil
						}
						k := []byte(keys[idx])
						idx++
						return k, val, true, nil
					})
				}); err != nil {
					t.Fatal(err)
				}
				clear(oracleA)
				for _, k := range keys {
					oracleA[k] = val
				}
			case 5:
				// Maintenance: Checkpoint, CompactStep, DefragStep, Scrub.
				if anchored {
					if err := db.Checkpoint(context.Background()); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := db.CompactStep(context.Background(), 32); err != nil {
					t.Fatal(err)
				}
				if _, err := db.DefragStep(context.Background(), 32); err != nil {
					t.Fatal(err)
				}
				rep, err := db.Scrub(context.Background())
				if err != nil || len(rep.Faults) != 0 {
					t.Fatalf("Scrub: err=%v faults=%v", err, rep.Faults)
				}
			case 6:
				// Reopen cycle (anchored checkpoints on Close).
				if err := db.Close(); err != nil {
					db = nil
					t.Fatal(err)
				}
				db = nil
				rawBytes, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if bytes.Contains(rawBytes, canary) {
					t.Fatal("plaintext canary leaked onto encrypted store file")
				}
				db, err = Open(path, Options{Anchored: anchored, MaxSize: testMaxSize, EncryptionKey: key})
				if err != nil {
					t.Fatal(err)
				}
			}
		}

		// CloneTo + SweepLeaked + full oracle verification on both source and clone!
		sn, err := db.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		clonePath := filepath.Join(dir, "clone.pando")
		if err := sn.CloneTo(context.Background(), clonePath); err != nil {
			sn.Close()
			t.Fatalf("CloneTo: %v", err)
		}
		sn.Close()
		if err := db.Close(); err != nil {
			db = nil
			t.Fatal(err)
		}
		db = nil

		for _, p := range []string{path, clonePath} {
			cdb, err := Open(p, Options{MaxSize: testMaxSize, EncryptionKey: key})
			if err != nil {
				t.Fatalf("Open(%s): %v", p, err)
			}
			if _, err := cdb.SweepLeaked(context.Background()); err != nil {
				_ = cdb.Close()
				t.Fatalf("SweepLeaked(%s): %v", p, err)
			}
			srep, err := cdb.Scrub(context.Background())
			if err != nil || len(srep.Faults) != 0 {
				_ = cdb.Close()
				t.Fatalf("Scrub(%s): err=%v faults=%v", p, err, srep.Faults)
			}
			var wantKeys []string
			for k := range oracleA {
				wantKeys = append(wantKeys, k)
			}
			slices.Sort(wantKeys)
			if err := cdb.View(func(tx *Tx) error {
				tr, err := tx.Tree("a")
				if err != nil {
					return err
				}
				c := tr.Cursor()
				var gotKeys []string
				for ok := c.First(); ok; ok = c.Next() {
					v, err := c.Value()
					if err != nil {
						return err
					}
					k := string(c.Key())
					if !bytes.Equal(v, oracleA[k]) {
						return fmt.Errorf("key %q value mismatch", k)
					}
					gotKeys = append(gotKeys, k)
				}
				if err := c.Err(); err != nil {
					return err
				}
				if !slices.Equal(gotKeys, wantKeys) {
					return fmt.Errorf("keys mismatch: got %d, want %d", len(gotKeys), len(wantKeys))
				}
				tb, err := tx.Tree("b")
				if err != nil {
					return err
				}
				estB, err := tb.EstimateSpan(nil, nil)
				if err != nil {
					return err
				}
				if (len(oracleB) == 0 && estB != 0) || (len(oracleB) > 0 && estB != 1) {
					return fmt.Errorf("tree b EstimateSpan(nil,nil)=%v (len=%d)", estB, len(oracleB))
				}
				var wantB []string
				for kb := range oracleB {
					wantB = append(wantB, kb)
				}
				slices.Sort(wantB)
				cb := tb.Cursor()
				var gotB []string
				for ok := cb.First(); ok; ok = cb.Next() {
					vb, err := cb.Value()
					if err != nil {
						return err
					}
					kb := string(cb.Key())
					if !bytes.Equal(vb, oracleB[kb]) {
						return fmt.Errorf("tree b key %x value mismatch", kb)
					}
					gotB = append(gotB, kb)
				}
				if err := cb.Err(); err != nil {
					return err
				}
				if !slices.Equal(gotB, wantB) {
					return fmt.Errorf("tree b keys mismatch: got %d, want %d", len(gotB), len(wantB))
				}
				var minB, maxB [8]byte
				binary.BigEndian.PutUint64(maxB[:], uint64(nSteps+8))
				cb.SetSuffixBounds(minB[:], maxB[:])
				for ok := cb.First(); ok; ok = cb.NextLogical() {
					if _, err := cb.Value(); err != nil {
						return err
					}
				}
				return cb.Err()
			}); err != nil {
				_ = cdb.Close()
				t.Fatalf("Verify(%s): %v", p, err)
			}
			_ = cdb.Close()
		}
	})
}

// FuzzEncryptedTamperAndTransplantVerdicts mutates raw bytes, swaps encrypted
// units, and transplants units/slots across encrypted stores, verifying zero
// panics and strict ErrInvalidKey vs ErrCorrupt+ErrDigest partitioning.
func FuzzEncryptedTamperAndTransplantVerdicts(f *testing.F) {
	f.Add(byte(0), uint16(20), byte(0x01))
	f.Add(byte(1), uint16(88), byte(0x80))
	f.Add(byte(2), uint16(512), byte(0xff))
	f.Add(byte(3), uint16(0), byte(0x04))
	f.Add(byte(4), uint16(12), byte(0x11))
	f.Add(byte(5), uint16(0), byte(0x01))

	key1 := bytes.Repeat([]byte{0xc1}, 32)
	key2 := bytes.Repeat([]byte{0xc2}, 32)

	// Build two golden encrypted stores once outside f.Fuzz for fast cloning.
	baseDir := f.TempDir()

	buildGolden := func(name string, k []byte) []byte {
		p := filepath.Join(baseDir, name)
		db, err := Create(p, Options{EncryptionKey: k}, func(tx *Tx) error {
			tr, err := tx.CreateTree("t", TreeConfig{Branch: BranchBuffered, SidecarDepth: 1})
			if err != nil {
				return err
			}
			for i := 0; i < 120; i++ {
				if err := tr.Put([]byte(fmt.Sprintf("k/%04d", i)), bytes.Repeat([]byte{'v'}, 80)); err != nil {
					return err
				}
			}
			return tr.Put([]byte("overflow"), bytes.Repeat([]byte{'O'}, 6000))
		})
		if err != nil {
			f.Fatal(err)
		}
		// Second commit so both Slot A and Slot B are populated!
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			return tr.Put([]byte("k/0000"), []byte("updated"))
		}); err != nil {
			f.Fatal(err)
		}
		if err := db.Close(); err != nil {
			f.Fatal(err)
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			f.Fatal(err)
		}
		return raw
	}
	golden1 := buildGolden("g1.pando", key1)
	golden2 := buildGolden("g2.pando", key1) // same key, different per-store Salt!

	f.Fuzz(func(t *testing.T, mode byte, offset uint16, delta byte) {
		if delta == 0 {
			delta = 1
		}
		img := bytes.Clone(golden1)
		nUnits := len(img) / 4096
		if nUnits < 5 {
			t.Skip()
		}

		switch mode % 6 {
		case 0:
			// Flip byte in a data unit [2..nUnits-1).
			u := 2 + int(offset)%(nUnits-2)
			pos := u*4096 + int(offset)%4096
			img[pos] ^= delta
		case 1:
			// Swap two distinct data units in the same store (AAD firstUnit mismatch!).
			u1 := 2 + int(offset)%(nUnits-2)
			u2 := 2 + (int(offset)+1)%(nUnits-2)
			var tmp [4096]byte
			copy(tmp[:], img[u1*4096:(u1+1)*4096])
			copy(img[u1*4096:(u1+1)*4096], img[u2*4096:(u2+1)*4096])
			copy(img[u2*4096:(u2+1)*4096], tmp[:])
		case 2:
			// Transplant a data unit from golden2 (same key, different Salt -> AAD salt mismatch!).
			u := 2 + int(offset)%(min(nUnits, len(golden2)/4096)-2)
			copy(img[u*4096:(u+1)*4096], golden2[u*4096:(u+1)*4096])
		case 3:
			// Tamper ciphertext in BOTH meta slots and reseal outer XXH3!
			for _, slotOff := range []int{0, file.SlotBOffset} {
				pos := 16 + int(offset)%48
				img[slotOff+pos] ^= delta
				var span [88 + (file.EncryptedSlotSize - 96)]byte
				copy(span[0:88], img[slotOff:slotOff+88])
				copy(span[88:], img[slotOff+96:slotOff+file.EncryptedSlotSize])
				binary.LittleEndian.PutUint64(img[slotOff+88:slotOff+96], xxh3.Hash(span[:]))
			}
		case 4:
			// Arbitrary raw byte flip anywhere in the file (a 1-byte flip can damage at most one meta slot!).
			pos := int(offset) % len(img)
			img[pos] ^= delta
		case 5:
			// Transplant Slot B from golden2 (same key1, different StoreID/Salt!).
			copy(img[file.SlotBOffset:file.SlotBOffset+file.EncryptedSlotSize], golden2[file.SlotBOffset:file.SlotBOffset+file.EncryptedSlotSize])
		}

		p := filepath.Join(t.TempDir(), "fuzz.pando")
		if err := os.WriteFile(p, img, 0o600); err != nil {
			t.Fatal(err)
		}

		// At least one meta slot always retains a valid outer encrypted envelope across
		// modes 0..5, so wrong key2 must always fail with ErrInvalidKey and never wrap ErrCorrupt.
		if wdb, werr := Open(p, Options{EncryptionKey: key2}); werr == nil {
			_ = wdb.Close()
			t.Fatal("wrong key opened encrypted store")
		} else if !errors.Is(werr, ErrInvalidKey) || errors.Is(werr, ErrCorrupt) {
			t.Fatalf("wrong key Open(mode=%d) = %v, want ErrInvalidKey without ErrCorrupt", mode%6, werr)
		}

		db, err := Open(p, Options{EncryptionKey: key1})
		if err != nil {
			// Modes 3 (resealed meta tamper) and 5 (cross-store Slot B transplant) must return ErrCorrupt + ErrDigest!
			if (mode%6 == 3 || mode%6 == 5) && (!errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrDigest)) {
				t.Fatalf("mode %d meta tamper/transplant = %v, want ErrCorrupt+ErrDigest", mode%6, err)
			}
			return
		}
		defer db.Close()

		checkVerdict := func(where string, verr error) {
			if verr == nil {
				return
			}
			if !errors.Is(verr, ErrCorrupt) || (!errors.Is(verr, ErrDigest) && !errors.Is(verr, ErrStructure)) {
				t.Fatalf("%s error = %v, want ErrCorrupt+(ErrDigest|ErrStructure)", where, verr)
			}
		}

		// Exercise cold-cache Update (writableNode -> Shadow) before View warms plainCache.
		uerr := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			return tr.Put([]byte("k/0001"), []byte("cold-update"))
		})
		checkVerdict("Update", uerr)

		verr := db.View(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				checkVerdict("Tree", err)
				return nil
			}
			_, _, gerr := tr.Get([]byte("overflow"))
			checkVerdict("Get(overflow)", gerr)
			c := tr.Cursor()
			for ok := c.First(); ok; ok = c.Next() {
				_, _ = c.Value()
			}
			checkVerdict("Cursor", c.Err())
			return nil
		})
		checkVerdict("View", verr)
		rep, serr := db.Scrub(context.Background())
		checkVerdict("Scrub", serr)
		for _, flt := range rep.Faults {
			checkVerdict("ScrubFault", flt.Err)
		}
	})
}

// TestSweepLeakedRefusesCorruptHugeExtentLength pins that a corrupted leaf
// ValExt.Len (1<<50 or ^uint64(0)) inside an otherwise digest-valid frame
// neither hangs markSet.run nor wraps ExtentRunUnits to 1: SweepLeaked and
// Scrub both terminate immediately with ErrCorrupt + ErrStructure.
func TestSweepLeakedRefusesCorruptHugeExtentLength(t *testing.T) {
	p := filepath.Join(t.TempDir(), "db")
	origVal := bytes.Repeat([]byte("extent-payload-"), 600) // ~9000 B -> 3 follower units
	db, err := Create(p, Options{}, func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("big"), origVal)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, badLen := range []uint64{1 << 50, ^uint64(0)} {
		mut := bytes.Clone(raw)
		var lenBytes [8]byte
		binary.LittleEndian.PutUint64(lenBytes[:], uint64(len(origVal)))
		patched := false
		for u := 2; (u+1)*4096 <= len(mut); u++ {
			frame := mut[u*4096 : (u+1)*4096]
			if frame[0] != node.PageLeafInterleaved && frame[0] != node.PageLeafSegregated {
				continue
			}
			idx := bytes.Index(frame[:4088], lenBytes[:])
			if idx < 8 {
				continue
			}
			binary.LittleEndian.PutUint64(frame[idx:idx+8], badLen)
			binary.LittleEndian.PutUint64(frame[4088:4096], xxh3.Hash(frame[:4088]))
			patched = true
			break
		}
		if !patched {
			t.Fatal("failed to locate ValExt.Len in leaf frame")
		}
		badPath := filepath.Join(t.TempDir(), "db-bad")
		if err := os.WriteFile(badPath, mut, 0o600); err != nil {
			t.Fatal(err)
		}

		db2, err := Open(badPath, Options{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db2.SweepLeaked(context.Background()); !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrStructure) {
			db2.Close()
			t.Fatalf("badLen=%#x SweepLeaked = %v, want ErrCorrupt+ErrStructure", badLen, err)
		}
		rep, err := db2.Scrub(context.Background())
		db2.Close()
		if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrStructure) || len(rep.Faults) == 0 || !errors.Is(rep.Faults[0].Err, ErrCorrupt) || !errors.Is(rep.Faults[0].Err, ErrStructure) {
			t.Fatalf("badLen=%#x Scrub = (%+v, %v), want ErrCorrupt+ErrStructure and matching Fault", badLen, rep, err)
		}
	}
}
