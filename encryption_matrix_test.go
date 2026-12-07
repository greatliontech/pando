package pando

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

// TestEncryptedLenientDropSweepAndLargeExtents covers:
//  1. EncryptionKey × DropTree (fails with ErrCorrupt+ErrDigest on a tampered
//     child frame) -> DropTreeLenient (records DropFault and sets FlagLeakPending)
//     -> SweepLeaked (reclaims unreachable rotted encrypted runs without
//     decrypting them and settles FlagLeakPending);
//  2. EncryptionKey × >64 KiB overflow extents (>16 followers, exercising
//     non-retained encStageBuf, judgedExtent >MaxPageSize scrub/drop, and
//     Snap.ScrubRun heap-scratch fallback) across Get, Cursor, Scrub,
//     CompactStep relocation, DefragStep, and CloneTo.
func TestEncryptedLenientDropSweepAndLargeExtents(t *testing.T) {
	key := bytes.Repeat([]byte{0x5a}, 32)
	dir := t.TempDir()

	// Part 1: Encrypted DropTree -> DropTreeLenient -> SweepLeaked over rotted child frame.
	p1 := filepath.Join(dir, "lenient-enc.pando")
	db, err := Create(p1, Options{EncryptionKey: key}, func(tx *Tx) error {
		h, err := tx.CreateTree("healthy", TreeConfig{
			NodeSize:     Node8KiB,
			Leaf:         LeafSegregated,
			Branch:       BranchBuffered,
			BufferFence:  true,
			SidecarDepth: 1,
		})
		if err != nil {
			return err
		}
		for i := 0; i < 64; i++ {
			v := []byte(fmt.Sprintf("healthy-v-%03d", i))
			if i%8 == 0 {
				v = bytes.Repeat([]byte{'H'}, 6000)
			}
			if err := h.Put([]byte(fmt.Sprintf("h/%03d", i)), v); err != nil {
				return err
			}
		}

		vtr, err := tx.CreateTree("victim", TreeConfig{
			NodeSize: Node8KiB, // 8 KiB 2-unit frames
			Leaf:     LeafSegregated,
			Branch:   BranchSegregated,
		})
		if err != nil {
			return err
		}
		for i := 0; i < 240; i++ {
			val := bytes.Repeat([]byte{'V'}, 256)
			if i%20 == 0 {
				val = bytes.Repeat([]byte{'E'}, 9000) // multi-unit encrypted extent
			}
			if err := vtr.Put([]byte(fmt.Sprintf("v/%04d", i)), val); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// Deterministically locate a non-root child leaf frame of "victim".
	var victimRoot, victimChild node.UnitID
	if err := db.View(func(tx *Tx) error {
		vtr, err := tx.Tree("victim")
		if err != nil {
			return err
		}
		victimRoot = vtr.t.Root()
		return vtr.t.Reach(func(head node.UnitID, units int) {
			if head == victimRoot || victimChild != 0 {
				return
			}
			plain, rerr := tx.r.Frame(head, units)
			if rerr == nil && node.TypeOf(plain) == node.PageLeafSegregated {
				victimChild = head
			}
		}, func(node.UnitID, int) {})
	}); err != nil {
		t.Fatal(err)
	}
	if victimChild == 0 {
		t.Fatal("victim tree did not split into a branch + child leaf")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Flip 1 byte inside the tail unit (victimChild + 1) of the 2-unit encrypted child leaf.
	raw, err := os.ReadFile(p1)
	if err != nil {
		t.Fatal(err)
	}
	raw[int(victimChild+1)*4096+128] ^= 0x40
	if err := os.WriteFile(p1, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	db, err = Open(p1, Options{EncryptionKey: key})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()

	// Strict DropTree must fail with ErrCorrupt + ErrDigest and leave both trees intact.
	derr := db.Update(context.Background(), func(tx *Tx) error {
		return tx.DropTree("victim")
	})
	if !errors.Is(derr, ErrCorrupt) || !errors.Is(derr, ErrDigest) {
		t.Fatalf("DropTree(rotted victim) = %v, want ErrCorrupt+ErrDigest", derr)
	}

	// DropTreeLenient must record the child-frame fault at victimChild, drop "victim",
	// and set LeakPending without disturbing "healthy".
	var dropRep DropReport
	if err := db.Update(context.Background(), func(tx *Tx) error {
		var lerr error
		dropRep, lerr = tx.DropTreeLenient("victim")
		return lerr
	}); err != nil {
		t.Fatalf("DropTreeLenient(victim): %v", err)
	}
	if len(dropRep.Faults) == 0 {
		t.Fatal("DropTreeLenient reported 0 faults on rotted child frame")
	}
	sawVictimChild := false
	for _, flt := range dropRep.Faults {
		if !errors.Is(flt.Err, ErrCorrupt) || !errors.Is(flt.Err, ErrDigest) {
			t.Fatalf("DropFault = %+v, want ErrCorrupt+ErrDigest", flt)
		}
		if flt.Page == uint64(victimChild) {
			sawVictimChild = true
		}
	}
	if !sawVictimChild {
		t.Fatalf("DropReport.Faults = %+v, did not attribute head unit %d", dropRep.Faults, victimChild)
	}
	if db.committed.Load().Meta().Flags&file.FlagLeakPending == 0 {
		t.Fatal("expected FlagLeakPending after faulted DropTreeLenient")
	}

	// SweepLeaked must reclaim all leaked units from "victim" without attempting to
	// decrypt the unreachable rotted child leaf, and settle FlagLeakPending.
	reclaimed, err := db.SweepLeaked(context.Background())
	if err != nil {
		t.Fatalf("SweepLeaked: %v", err)
	}
	if reclaimed == 0 {
		t.Fatal("expected SweepLeaked to reclaim leaked units from victim, got 0")
	}
	if db.committed.Load().Meta().Flags&file.FlagLeakPending != 0 {
		t.Fatal("FlagLeakPending remained set after SweepLeaked")
	}
	srep, err := db.Scrub(context.Background())
	if err != nil || len(srep.Faults) != 0 {
		t.Fatalf("post-sweep Scrub = (%+v, %v)", srep, err)
	}
	if err := db.View(func(tx *Tx) error {
		if _, err := tx.Tree("victim"); !errors.Is(err, ErrTreeNotFound) {
			return fmt.Errorf("victim still present: %v", err)
		}
		h, err := tx.Tree("healthy")
		if err != nil {
			return err
		}
		for i := 0; i < 64; i++ {
			v, ok, err := h.Get([]byte(fmt.Sprintf("h/%03d", i)))
			if err != nil || !ok || len(v) == 0 {
				return fmt.Errorf("healthy h/%03d = (%dB, %v, %v)", i, len(v), ok, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = nil

	// Part 2: Encrypted >64 KiB overflow extents (>16 followers: 100 KiB = 25 followers,
	// 136 KiB = 34 followers) across Get, Cursor, Scrub, CompactStep, DefragStep, and CloneTo.
	p2 := filepath.Join(dir, "huge-extent-enc.pando")
	canary := []byte("HUGE-EXTENT-SECRET-CANARY-9911")
	payload100K := append(bytes.Repeat([]byte{0xa5}, 100*1024-len(canary)), canary...)
	payload136K := append(bytes.Repeat([]byte{0x3c}, 136*1024-len(canary)), canary...)
	hugeKey := append([]byte("hugekey/"), bytes.Repeat([]byte{'K'}, 70*1024)...)

	db2, err := Create(p2, Options{EncryptionKey: key, MaxSize: 64 << 20}, func(tx *Tx) error {
		tr, err := tx.CreateTree("blobs", TreeConfig{
			NodeSize: Node8KiB,
			Leaf:     LeafSegregated,
			Branch:   BranchSegregated,
		})
		if err != nil {
			return err
		}
		// Prefix filler deleted later so CompactStep relocates the >64 KiB extents downward!
		for i := 0; i < 24; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("a_pad/%02d", i)), bytes.Repeat([]byte{'P'}, 8192)); err != nil {
				return err
			}
		}
		if err := tr.Put([]byte("z/100k"), payload100K); err != nil {
			return err
		}
		if err := tr.Put([]byte("z/136k"), payload136K); err != nil {
			return err
		}
		return tr.Put(hugeKey, payload100K)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	// Delete low-unit filler so CompactStep relocates and re-encrypts the >64 KiB runs.
	if err := db2.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("blobs")
		if err != nil {
			return err
		}
		return tr.DeleteRange([]byte("a_pad/"), []byte("a_pad~"))
	}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := db2.CompactStep(context.Background(), 64); err != nil {
			t.Fatalf("CompactStep(%d): %v", i, err)
		}
	}
	if _, err := db2.DefragStep(context.Background(), 64); err != nil {
		t.Fatalf("DefragStep: %v", err)
	}

	verifyHuge := func(label string, h *DB) {
		t.Helper()
		rep, err := h.Scrub(context.Background())
		if err != nil || len(rep.Faults) != 0 {
			t.Fatalf("%s Scrub = (%+v, %v)", label, rep, err)
		}
		if err := h.View(func(tx *Tx) error {
			tr, err := tx.Tree("blobs")
			if err != nil {
				return err
			}
			for _, tc := range []struct {
				k    []byte
				want []byte
			}{
				{[]byte("z/100k"), payload100K},
				{[]byte("z/136k"), payload136K},
				{hugeKey, payload100K},
			} {
				got, ok, err := tr.Get(tc.k)
				if err != nil || !ok || !bytes.Equal(got, tc.want) {
					return fmt.Errorf("%s Get(%dB) = (%dB, %v, %v)", label, len(tc.k), len(got), ok, err)
				}
			}
			c := tr.Cursor()
			cnt := 0
			for ok := c.First(); ok; ok = c.Next() {
				v, verr := c.Value()
				if verr != nil || len(v) < 100*1024 {
					return fmt.Errorf("%s Cursor.Value = (%dB, %v)", label, len(v), verr)
				}
				cnt++
			}
			if err := c.Err(); err != nil || cnt != 3 {
				return fmt.Errorf("%s Cursor cnt=%d err=%v, want 3", label, cnt, err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	verifyHuge("source", db2)

	sn, err := db2.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	cloneP2 := filepath.Join(dir, "huge-clone.pando")
	if err := sn.CloneTo(context.Background(), cloneP2); err != nil {
		_ = sn.Close()
		t.Fatalf("CloneTo(>64KiB extents): %v", err)
	}
	_ = sn.Close()

	cdb2, err := Open(cloneP2, Options{EncryptionKey: key, MaxSize: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer cdb2.Close()
	verifyHuge("clone", cdb2)

	for _, fpath := range []string{p2, cloneP2} {
		diskBytes, err := os.ReadFile(fpath)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(diskBytes, canary) {
			t.Fatalf("plaintext canary leaked onto %s", fpath)
		}
	}
}

// TestMaxSizeExactFrontierBoundaryPlainEncryptedAndCrossProcess verifies:
//  1. Commits reaching exact HighWater*4096 == MaxSize succeed and reopen cleanly,
//     while +1 unit refuses with ErrMaxSize (without ErrCorrupt or ErrFaulted), and
//     reopening with MaxSize == (HighWater-1)*4096 refuses with ErrMaxSize;
//  2. Under CrossProcess with asymmetric MaxSize across two handles, when the larger
//     handle grows HighWater past the smaller handle's MaxSize, both View and Update
//     on the smaller handle refuse cleanly with ErrMaxSize.
func TestMaxSizeExactFrontierBoundaryPlainEncryptedAndCrossProcess(t *testing.T) {
	encKey := bytes.Repeat([]byte{0x7d}, 32)
	for _, tc := range []struct {
		name string
		key  []byte
	}{
		{name: "plain"},
		{name: "encrypted", key: encKey},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()

			// 1. Single-process exact frontier ceiling + +1 unit refusal + (HighWater-1) Open refusal.
			const exactUnits = 16
			const exactMaxBytes = int64(exactUnits * 4096)
			p := filepath.Join(dir, "exact.pando")
			db, err := Create(p, Options{MaxSize: exactMaxBytes, EncryptionKey: tc.key}, func(tx *Tx) error {
				tr, err := tx.CreateTree("t", TreeConfig{})
				if err != nil {
					return err
				}
				return tr.Put([]byte("init"), []byte("v0"))
			})
			if err != nil {
				t.Fatal(err)
			}

			// Allocate single-follower overflow values one commit at a time until
			// FrontierUnits reaches exactUnits or the next allocation hits ErrMaxSize.
			// First pad with 1-unit COW commits so we hit exactUnits == 16 precisely!
			for step := 0; db.Stats().FrontierUnits < exactUnits; step++ {
				// Each Update over an unpinned store with a fresh 3900 B value forces leaf splits
				// advancing FrontierUnits by 1..2 units; use 1-unit growth steps near the ceiling.
				valLen := 32
				if exactUnits-db.Stats().FrontierUnits >= 3 {
					valLen = 1800
				}
				uerr := db.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.Tree("t")
					if err != nil {
						return err
					}
					return tr.Put([]byte(fmt.Sprintf("k/%04d", step)), bytes.Repeat([]byte{'x'}, valLen))
				})
				if uerr != nil {
					t.Fatalf("step %d (frontier=%d/%d): unexpected error %v",
						step, db.Stats().FrontierUnits, exactUnits, uerr)
				}
				if step > 500 {
					t.Fatalf("did not reach exactUnits=%d (at %d)", exactUnits, db.Stats().FrontierUnits)
				}
			}
			if got := db.Stats().FrontierUnits; got != exactUnits {
				t.Fatalf("FrontierUnits = %d, want exact %d", got, exactUnits)
			}

			// Next commit requiring new units beyond exactMaxBytes (under a Snapshot pin so
			// retired units cannot be recycled!) must fail with ErrMaxSize and keep DB healthy.
			pin, err := db.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			overErr := db.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				return tr.Put([]byte("overflow-over-max"), bytes.Repeat([]byte{'Z'}, 8192))
			})
			_ = pin.Close()
			if !errors.Is(overErr, ErrMaxSize) || errors.Is(overErr, ErrCorrupt) || errors.Is(overErr, ErrFaulted) {
				t.Fatalf("+1 unit past MaxSize = %v, want ErrMaxSize without ErrCorrupt/ErrFaulted", overErr)
			}

			// Handle remains readable after ErrMaxSize!
			if err := db.View(func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				v, ok, err := tr.Get([]byte("init"))
				if err != nil || !ok || string(v) != "v0" {
					return fmt.Errorf("Get(init) = (%q, %v, %v)", v, ok, err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			// Reopen with exact HighWater*4096 succeeds; (HighWater-1)*4096 fails with ErrMaxSize.
			if _, badErr := Open(p, Options{MaxSize: exactMaxBytes - 4096, EncryptionKey: tc.key}); !errors.Is(badErr, ErrMaxSize) {
				t.Fatalf("Open(MaxSize = HighWater-1) = %v, want ErrMaxSize", badErr)
			}
			rdb, err := Open(p, Options{MaxSize: exactMaxBytes, EncryptionKey: tc.key})
			if err != nil {
				t.Fatalf("Open(exact MaxSize): %v", err)
			}
			if rep, serr := rdb.Scrub(context.Background()); serr != nil || len(rep.Faults) != 0 {
				_ = rdb.Close()
				t.Fatalf("reopen exact MaxSize Scrub = (%+v, %v)", rep, serr)
			}
			_ = rdb.Close()

			// 2. Asymmetric CrossProcess MaxSize: peer grows beyond hSmall's MaxSize.
			cpPath := filepath.Join(dir, "cp-asym.pando")
			cpCfg := &CrossProcessOptions{MaxReaders: 8, RetryInterval: 2 * time.Millisecond}
			hSmall, err := Create(cpPath, Options{
				MaxSize:       16 * 4096,
				EncryptionKey: tc.key,
				CrossProcess:  cpCfg,
			}, func(tx *Tx) error {
				tr, err := tx.CreateTree("kv", TreeConfig{})
				if err != nil {
					return err
				}
				return tr.Put([]byte("seed"), []byte("1"))
			})
			if err != nil {
				t.Fatal(err)
			}
			defer hSmall.Close()

			hLarge, err := Open(cpPath, Options{
				MaxSize:       64 * 4096,
				EncryptionKey: tc.key,
				CrossProcess:  cpCfg,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer hLarge.Close()

			// hLarge grows HighWater past 16 units (32 KiB extent = 9 units + nodes).
			if err := hLarge.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("kv")
				if err != nil {
					return err
				}
				for i := 0; i < 4; i++ {
					if err := tr.Put([]byte(fmt.Sprintf("big/%d", i)), bytes.Repeat([]byte{'L'}, 20*1024)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("hLarge Update: %v", err)
			}
			if hLarge.Stats().FrontierUnits <= 16 {
				t.Fatalf("hLarge FrontierUnits = %d, want > 16", hLarge.Stats().FrontierUnits)
			}

			// hSmall View, Snapshot, and Update must all fail cleanly with ErrMaxSize!
			if verr := hSmall.View(func(*Tx) error { return nil }); !errors.Is(verr, ErrMaxSize) || errors.Is(verr, ErrCorrupt) {
				t.Fatalf("hSmall View over outgrown store = %v, want ErrMaxSize", verr)
			}
			if _, serr := hSmall.Snapshot(); !errors.Is(serr, ErrMaxSize) || errors.Is(serr, ErrCorrupt) {
				t.Fatalf("hSmall Snapshot over outgrown store = %v, want ErrMaxSize", serr)
			}
			if uerr := hSmall.Update(context.Background(), func(*Tx) error { return nil }); !errors.Is(uerr, ErrMaxSize) || errors.Is(uerr, ErrCorrupt) {
				t.Fatalf("hSmall Update over outgrown store = %v, want ErrMaxSize", uerr)
			}

			// Meanwhile hLarge remains completely healthy.
			if rep, serr := hLarge.Scrub(context.Background()); serr != nil || len(rep.Faults) != 0 {
				t.Fatalf("hLarge Scrub = (%+v, %v)", rep, serr)
			}
		})
	}
}

// TestEncryptedMultiUnitTamperAndTransplantAttribution exercises NodeSizeExp 1..4
// (8..64 KiB) encrypted multi-unit 0x07 sidecars and interior branches under:
//  1. Tail-unit byte tamper on a multi-unit 0x07 sidecar;
//  2. Tail-unit byte tamper on a multi-unit interior branch;
//  3. Cross-store transplant of an entire multi-unit sealed branch frame (same key,
//     distinct StoreID/firstUnit AAD),
//
// verifying ErrCorrupt+ErrDigest across Scrub (attributed to the head unit ID),
// View, and cold-cache Update (Shadow).
func TestEncryptedMultiUnitTamperAndTransplantAttribution(t *testing.T) {
	key := bytes.Repeat([]byte{0x91}, 32)
	exps := []uint8{1, 2, 3, 4}
	if testing.Short() {
		exps = []uint8{1, 4} // 8 KiB and 64 KiB in -short; full 8..64 KiB otherwise
	}

	for _, exp := range exps {
		t.Run(fmt.Sprintf("exp=%d", exp), func(t *testing.T) {
			units := 1 << exp
			frameBytes := units * 4096
			dir := t.TempDir()

			buildStore := func(name string) (string, node.UnitID, node.UnitID) {
				p := filepath.Join(dir, name)
				db, err := Create(p, Options{EncryptionKey: key, MaxSize: 128 << 20}, func(tx *Tx) error {
					tr, err := tx.CreateTree("buf", TreeConfig{
						NodeSize:     NodeSize(exp),
						Leaf:         LeafSegregated,
						Branch:       BranchBuffered,
						BufferFence:  true,
						SidecarDepth: 1,
					})
					if err != nil {
						return err
					}
					// Bulk Load builds a clean multi-level B+tree with an interior branch root
					// even at 64 KiB (exp=4) without needing thousands of individual Puts!
					const nLoad = 320
					val := bytes.Repeat([]byte{'B'}, 600)
					idx := 0
					return tr.Load(func() ([]byte, []byte, bool, error) {
						if idx >= nLoad {
							return nil, nil, false, nil
						}
						k := []byte(fmt.Sprintf("k/%05d/%s", idx, bytes.Repeat([]byte{'p'}, 64)))
						idx++
						return k, val, true, nil
					})
				})
				if err != nil {
					t.Fatal(err)
				}
				// Now stream buffered Puts into the root branch until it spills a 0x07 sidecar!
				var branchHead, sideHead node.UnitID
				for batch := 0; batch < 24 && sideHead == 0; batch++ {
					if err := db.Update(context.Background(), func(tx *Tx) error {
						tr, err := tx.Tree("buf")
						if err != nil {
							return err
						}
						msgVal := bytes.Repeat([]byte{byte('a' + batch)}, 900)
						for j := 0; j < 24; j++ {
							k := []byte(fmt.Sprintf("m/%02d/%03d/%s", batch, j, bytes.Repeat([]byte{'q'}, 48)))
							if err := tr.Put(k, msgVal); err != nil {
								return err
							}
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					branchHead, sideHead = 0, 0
					if err := db.View(func(tx *Tx) error {
						tr, err := tx.Tree("buf")
						if err != nil {
							return err
						}
						return tr.t.Reach(func(head node.UnitID, u int) {
							plain, rerr := tx.r.Frame(head, u)
							if rerr != nil {
								return
							}
							switch node.TypeOf(plain) {
							case node.PageBranchSegBuffer:
								if branchHead == 0 {
									branchHead = head
								}
							case node.PageBufferSidecar:
								if sideHead == 0 {
									sideHead = head
								}
							}
						}, func(node.UnitID, int) {})
					}); err != nil {
						t.Fatal(err)
					}
				}
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				if branchHead == 0 || sideHead == 0 {
					t.Fatalf("exp=%d did not materialize both interior branch (%d) and sidecar (%d)",
						exp, branchHead, sideHead)
				}
				return p, branchHead, sideHead
			}

			srcPath, branchHead, sideHead := buildStore("s1.pando")
			donorPath, donorBranchHead, _ := buildStore("s2.pando")
			srcRaw, err := os.ReadFile(srcPath)
			if err != nil {
				t.Fatal(err)
			}
			donorRaw, err := os.ReadFile(donorPath)
			if err != nil {
				t.Fatal(err)
			}

			cases := []struct {
				name       string
				expectHead node.UnitID
				mutate     func(img []byte)
			}{
				{
					name:       "tamper-sidecar-tail-unit",
					expectHead: sideHead,
					mutate: func(img []byte) {
						// Flip 1 byte in the LAST unit of the multi-unit 0x07 sidecar!
						tailOff := int(sideHead+node.UnitID(units-1))*4096 + 200
						img[tailOff] ^= 0x80
					},
				},
				{
					name:       "tamper-branch-tail-unit",
					expectHead: branchHead,
					mutate: func(img []byte) {
						tailOff := int(branchHead+node.UnitID(units-1))*4096 + 200
						img[tailOff] ^= 0x20
					},
				},
				{
					name:       "cross-store-branch-transplant",
					expectHead: branchHead,
					mutate: func(img []byte) {
						dstOff := int(branchHead) * 4096
						srcOff := int(donorBranchHead) * 4096
						copy(img[dstOff:dstOff+frameBytes], donorRaw[srcOff:srcOff+frameBytes])
					},
				},
			}

			for _, c := range cases {
				t.Run(c.name, func(t *testing.T) {
					mut := bytes.Clone(srcRaw)
					c.mutate(mut)
					casePath := filepath.Join(dir, c.name+".pando")
					if err := os.WriteFile(casePath, mut, 0o600); err != nil {
						t.Fatal(err)
					}

					// 1. Fresh handle cold-cache Update (DeleteRange shadows branches and drains
					// 0x07 sidecars before plainCache has been warmed by any View).
					dbU, err := Open(casePath, Options{EncryptionKey: key, MaxSize: 128 << 20})
					if err != nil {
						t.Fatal(err)
					}
					uerr := dbU.Update(context.Background(), func(tx *Tx) error {
						tr, err := tx.Tree("buf")
						if err != nil {
							return err
						}
						return tr.DeleteRange([]byte("k/"), []byte("z/"))
					})
					_ = dbU.Close()
					if !errors.Is(uerr, ErrCorrupt) || !errors.Is(uerr, ErrDigest) {
						t.Fatalf("%s cold Update = %v, want ErrCorrupt+ErrDigest", c.name, uerr)
					}

					// 2. Fresh handle View + Scrub over the untouched tampered store.
					db, err := Open(casePath, Options{EncryptionKey: key, MaxSize: 128 << 20})
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()

					verr := db.View(func(tx *Tx) error {
						tr, err := tx.Tree("buf")
						if err != nil {
							return err
						}
						cur := tr.Cursor()
						for ok := cur.First(); ok; ok = cur.Next() {
						}
						return cur.Err()
					})
					if !errors.Is(verr, ErrCorrupt) || !errors.Is(verr, ErrDigest) {
						t.Fatalf("%s View = %v, want ErrCorrupt+ErrDigest", c.name, verr)
					}

					// 3. Scrub must report ErrCorrupt + ErrDigest attributed to expectHead!
					rep, serr := db.Scrub(context.Background())
					if !errors.Is(serr, ErrCorrupt) || !errors.Is(serr, ErrDigest) {
						t.Fatalf("%s Scrub top-level err = %v, want ErrCorrupt+ErrDigest", c.name, serr)
					}
					foundHead := false
					for _, flt := range rep.Faults {
						if !errors.Is(flt.Err, ErrCorrupt) || !errors.Is(flt.Err, ErrDigest) {
							t.Fatalf("%s ScrubFault = %+v, want ErrCorrupt+ErrDigest", c.name, flt)
						}
						if flt.Page == uint64(c.expectHead) {
							foundHead = true
						}
					}
					if !foundHead {
						t.Fatalf("%s Scrub faults = %+v, missing head unit %d", c.name, rep.Faults, c.expectHead)
					}
				})
			}
		})
	}
}

// TestEmptyDBCloneSweepScrubMaintAndWaitCommit covers an empty DB (Root == 0,
// zero user trees) across plain and encrypted, every-commit and anchored modes:
// Snapshot.CloneTo, reopen of cloned empty store (HighWater == 2, FlagLeakPending
// set), View, Scrub, CompactStep, DefragStep, SweepLeaked (clearing FlagLeakPending),
// and WaitCommit.
func TestEmptyDBCloneSweepScrubMaintAndWaitCommit(t *testing.T) {
	encKey := bytes.Repeat([]byte{0x44}, 32)
	for _, enc := range []bool{false, true} {
		for _, anchored := range []bool{false, true} {
			name := fmt.Sprintf("enc=%v/anchored=%v", enc, anchored)
			t.Run(name, func(t *testing.T) {
				dir := t.TempDir()
				var k []byte
				if enc {
					k = encKey
				}
				opt := Options{Anchored: anchored, EncryptionKey: k}
				srcPath := filepath.Join(dir, "empty.pando")

				db, err := Create(srcPath, opt, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()

				// WaitCommit(afterSeq=0) returns Seq=1 immediately; timed WaitCommit(afterSeq=1) times out cleanly.
				if seq, err := db.WaitCommit(context.Background(), 0); err != nil || seq != 1 {
					t.Fatalf("WaitCommit(0) on empty DB = (%d, %v), want (1, nil)", seq, err)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
				_, werr := db.WaitCommit(ctx, 1)
				cancel()
				if !errors.Is(werr, context.DeadlineExceeded) {
					t.Fatalf("WaitCommit(1) timeout on empty DB = %v, want DeadlineExceeded", werr)
				}

				checkEmptyOps := func(label string, h *DB) {
					t.Helper()
					if err := h.View(func(tx *Tx) error {
						names, err := tx.Trees(nil, nil)
						if err != nil || len(names) != 0 {
							return fmt.Errorf("Trees = (%v, %v), want empty", names, err)
						}
						return nil
					}); err != nil {
						t.Fatalf("%s View: %v", label, err)
					}
					if rep, err := h.Scrub(context.Background()); err != nil || len(rep.Faults) != 0 {
						t.Fatalf("%s Scrub = (%+v, %v)", label, rep, err)
					}
					if _, err := h.CompactStep(context.Background(), 16); err != nil {
						t.Fatalf("%s CompactStep: %v", label, err)
					}
					if _, err := h.DefragStep(context.Background(), 16); err != nil {
						t.Fatalf("%s DefragStep: %v", label, err)
					}
				}
				checkEmptyOps("source", db)
				if swept, err := db.SweepLeaked(context.Background()); err != nil || swept != 0 {
					t.Fatalf("source SweepLeaked = (%d, %v), want (0, nil)", swept, err)
				}

				sn, err := db.Snapshot()
				if err != nil {
					t.Fatal(err)
				}
				clonePath := filepath.Join(dir, "empty-clone.pando")
				if err := sn.CloneTo(context.Background(), clonePath); err != nil {
					_ = sn.Close()
					t.Fatalf("CloneTo(empty): %v", err)
				}
				_ = sn.Close()

				cdb, err := Open(clonePath, opt)
				if err != nil {
					t.Fatalf("Open(empty clone): %v", err)
				}
				st := cdb.Stats()
				leakSet := cdb.committed.Load().Meta().Flags&file.FlagLeakPending != 0
				if st.FrontierUnits != 2 || !leakSet {
					_ = cdb.Close()
					t.Fatalf("empty clone initial (FrontierUnits:%d, FlagLeakPending:%v), want (2, true)",
						st.FrontierUnits, leakSet)
				}
				checkEmptyOps("clone", cdb)
				if swept, err := cdb.SweepLeaked(context.Background()); err != nil || swept != 0 {
					_ = cdb.Close()
					t.Fatalf("empty clone SweepLeaked = (%d, %v), want (0, nil)", swept, err)
				}
				if cdb.committed.Load().Meta().Flags&file.FlagLeakPending != 0 {
					_ = cdb.Close()
					t.Fatal("empty clone FlagLeakPending remained set after SweepLeaked")
				}
				if err := cdb.Close(); err != nil {
					t.Fatal(err)
				}

				// Reopen empty clone to verify cleared FlagLeakPending persisted across Close+Open.
				cdb2, err := Open(clonePath, opt)
				if err != nil {
					t.Fatal(err)
				}
				defer cdb2.Close()
				if cdb2.committed.Load().Meta().Flags&file.FlagLeakPending != 0 {
					t.Fatal("empty clone FlagLeakPending reappeared after reopen")
				}
			})
		}
	}
}
