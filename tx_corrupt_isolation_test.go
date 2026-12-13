package pando

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/tree"
	"github.com/zeebo/xxh3"
)

// mutateDiskFrame reads an n-unit frame at firstUnit from a closed store file,
// authenticates/decrypts it (when encrypted), lets fn mutate the plaintext
// payload in place, re-computes its XXH3 frame digest or XAES-256-GCM AEAD
// trailer, and writes it back to disk so structural invariants can be tested
// across plain, checksummed, and encrypted stores without tripping digest checks.
func mutateDiskFrame(t *testing.T, path string, opt Options, firstUnit node.UnitID, unitCount int, fn func(plain []byte)) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	frameBytes := unitCount * UnitSize
	off := int(firstUnit) * UnitSize
	src := raw[off : off+frameBytes]

	if len(opt.EncryptionKey) > 0 {
		_, _, ciph, err := file.RecoverStore(
			raw[:file.EncryptedSlotSize],
			raw[file.SlotBOffset:file.SlotBOffset+file.EncryptedSlotSize],
			opt.EncryptionKey,
		)
		if err != nil {
			t.Fatalf("RecoverStore: %v", err)
		}
		plain := make([]byte, frameBytes)
		if err := ciph.OpenFrame(plain, src, uint64(firstUnit), uint32(unitCount)); err != nil {
			t.Fatalf("OpenFrame(%d+%d): %v", firstUnit, unitCount, err)
		}
		fn(plain)
		sealed := make([]byte, frameBytes)
		if err := ciph.SealFrame(sealed, plain, uint64(firstUnit), uint32(unitCount)); err != nil {
			t.Fatalf("SealFrame(%d+%d): %v", firstUnit, unitCount, err)
		}
		copy(src, sealed)
	} else {
		fn(src)
		if !opt.NoChecksums {
			d := xxh3.Hash(src[:frameBytes-8])
			binary.LittleEndian.PutUint64(src[frameBytes-8:], d)
		}
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestTxMutatingRegistryVerbsPoisonOnCorruption verifies REQ-batch-failure-isolation
// when Tx.CreateTree, Tx.DropTree, or Tx.DropTreeLenient encounters ErrCorrupt
// (either from a corrupt registry page in tx.reg().Get or a corrupt 16-byte
// RegRecord in tx.Tree): a write closure in Update or parallel UpdateScoped
// that swallows ErrCorrupt and mutates a healthy sibling tree MUST roll back
// completely with ErrCorrupt (while a disjoint sibling UpdateScoped closure in
// the same batch still commits!), whereas swallowing benign non-corruption
// errors (ErrTreeExists, ErrTreeNotFound, ErrOutOfScope, invalid TreeConfig)
// leaves the transaction unpoisoned so sibling mutations commit.
func TestTxMutatingRegistryVerbsPoisonOnCorruption(t *testing.T) {
	encKey := bytes.Repeat([]byte{0x42}, 32)
	modes := []struct {
		name string
		opt  Options
	}{
		{"plain", Options{NoChecksums: true}},
		{"checksums", Options{}},
		{"encrypted", Options{EncryptionKey: encKey}},
	}

	// 1. Corrupt 16-byte RegRecord for "badrec" (invalid LeafType 0x7f) ->
	// DropTree("badrec") and DropTreeLenient("badrec") return ErrCorrupt and poison tx!
	for _, m := range modes {
		for _, scoped := range []bool{false, true} {
			for _, verb := range []string{"DropTree", "DropTreeLenient"} {
				t.Run(fmt.Sprintf("bad-record/%s/scoped=%v/%s", m.name, scoped, verb), func(t *testing.T) {
					db, path := openTemp(t, m.opt)
					var regRoot node.UnitID
					if err := db.Update(context.Background(), func(tx *Tx) error {
						for _, name := range []string{"healthy", "other", "badrec"} {
							tr, err := tx.CreateTree(name, TreeConfig{})
							if err != nil {
								return err
							}
							if err := tr.Put([]byte("k"), []byte("orig-"+name)); err != nil {
								return err
							}
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					if err := db.View(func(tx *Tx) error {
						regRoot = tx.reg().Root()
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					if err := db.Close(); err != nil {
						t.Fatal(err)
					}

					// Corrupt "badrec"'s LeafType byte inside the registry root leaf and re-seal!
					mutateDiskFrame(t, path, m.opt, regRoot, 1, func(plain []byte) {
						needle := []byte("badrec")
						idx := bytes.Index(plain, needle)
						if idx < 0 {
							t.Fatal("badrec key not found in registry root leaf")
						}
						// LeafInterleaved restart/delta entry: value (16B RegRecord) immediately follows key bytes!
						recSlice := plain[idx+len(needle) : idx+len(needle)+tree.RegRecordSize]
						recSlice[11] = 0x7f // invalid LeafType -> ErrCorrupt + ErrStructure
					})

					db2, err := Open(path, m.opt)
					if err != nil {
						t.Fatal(err)
					}
					defer db2.Close()

					poisonBody := func(tx *Tx) error {
						h, err := tx.Tree("healthy")
						if err != nil {
							return err
						}
						if err := h.Put([]byte("before"), []byte("leaked-before")); err != nil {
							return err
						}
						var verr error
						if verb == "DropTree" {
							verr = tx.DropTree("badrec")
						} else {
							_, verr = tx.DropTreeLenient("badrec")
						}
						if !errors.Is(verr, ErrCorrupt) || !errors.Is(verr, ErrStructure) {
							return fmt.Errorf("%s(badrec) = %v, want ErrCorrupt+ErrStructure", verb, verr)
						}
						// Swallow verr and mutate healthy again!
						if err := h.Put([]byte("after"), []byte("leaked-after")); err != nil {
							return err
						}
						return nil
					}

					var txErr error
					if !scoped {
						txErr = db2.Update(context.Background(), poisonBody)
					} else {
						var errs [2]error
						runCoScoped(t, db2, []func() error{
							func() error {
								errs[0] = db2.UpdateScoped(context.Background(), []string{"healthy", "badrec"}, poisonBody)
								return nil
							},
							func() error {
								errs[1] = db2.UpdateScoped(context.Background(), []string{"other"}, func(tx *Tx) error {
									o, err := tx.Tree("other")
									if err != nil {
										return err
									}
									return o.Put([]byte("k"), []byte("committed-other"))
								})
								return nil
							},
						})
						if errs[1] != nil {
							t.Fatalf("disjoint sibling UpdateScoped failed: %v", errs[1])
						}
						txErr = errs[0]
					}
					if !errors.Is(txErr, ErrCorrupt) || !errors.Is(txErr, ErrStructure) || !strings.Contains(txErr.Error(), "rolled back") {
						t.Fatalf("swallowed %s ErrCorrupt result = %v, want rolled-back ErrCorrupt+ErrStructure", verb, txErr)
					}

					// Verify "healthy" rolled back completely (and in scoped mode, "other" committed!).
					if err := db2.View(func(tx *Tx) error {
						h, err := tx.Tree("healthy")
						if err != nil {
							return err
						}
						if v, ok, err := h.Get([]byte("k")); err != nil || !ok || string(v) != "orig-healthy" {
							return fmt.Errorf("healthy k = (%q, %v, %v)", v, ok, err)
						}
						for _, leaked := range []string{"before", "after"} {
							if _, ok, err := h.Get([]byte(leaked)); err != nil || ok {
								return fmt.Errorf("healthy leaked %q: ok=%v err=%v", leaked, ok, err)
							}
						}
						if scoped {
							o, err := tx.Tree("other")
							if err != nil {
								return err
							}
							if v, ok, err := o.Get([]byte("k")); err != nil || !ok || string(v) != "committed-other" {
								return fmt.Errorf("other k = (%q, %v, %v)", v, ok, err)
							}
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				})
			}
		}
	}

	// 2. Corrupt cold rightmost registry leaf after Open (allocating a fresh uncached
	// rightmost registry leaf via one post-Open Update so neither the digest-verified
	// bitset nor encrypted plainCache holds it!) so "a-healthy" on leaf 0 opens cleanly
	// while CreateTree("z-zzz-new", ...), DropTree("z-target"), and
	// DropTreeLenient("z-target") fail DIRECTLY inside tx.reg().Get(...) and poison tx!
	for _, m := range modes {
		for _, scoped := range []bool{false, true} {
			for _, verb := range []string{"CreateTree", "DropTree", "DropTreeLenient"} {
				t.Run(fmt.Sprintf("corrupt-reg-leaf/%s/scoped=%v/%s", m.name, scoped, verb), func(t *testing.T) {
					db, path := openTemp(t, m.opt)
					if err := db.Update(context.Background(), func(tx *Tx) error {
						for _, name := range []string{"a-healthy", "a-other"} {
							h, err := tx.CreateTree(name, TreeConfig{})
							if err != nil {
								return err
							}
							if err := h.Put([]byte("k"), []byte("orig-"+name)); err != nil {
								return err
							}
						}
						// Create enough long-named trees to split the 4 KiB registry into >= 2 leaves!
						for i := 0; i < 160; i++ {
							tname := fmt.Sprintf("m-pad-tree-%04d-%s", i, strings.Repeat("x", 32))
							if _, err := tx.CreateTree(tname, TreeConfig{}); err != nil {
								return err
							}
						}
						if _, err := tx.CreateTree("z-target", TreeConfig{}); err != nil {
							return err
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					if err := db.Close(); err != nil {
						t.Fatal(err)
					}

					db2, err := Open(path, m.opt)
					if err != nil {
						t.Fatal(err)
					}
					defer db2.Close()

					// Perform one post-Open registry insert on the rightmost leaf so the newly
					// committed rightRegLeaf has never been read through Frame / plainCache!
					if err := db2.Update(context.Background(), func(tx *Tx) error {
						_, err := tx.CreateTree("z-target-2", TreeConfig{})
						return err
					}); err != nil {
						t.Fatal(err)
					}
					var rightRegLeaf node.UnitID
					if err := db2.View(func(tx *Tx) error {
						rb := tx.r.Run(tx.regRoot, 1)
						if node.TypeOf(rb) != node.PageBranchPlain {
							return fmt.Errorf("expected split registry branch root, got %#x", node.TypeOf(rb))
						}
						var kids []node.UnitID
						if err := (node.BranchPlain{}).Children(&db2.regCfg, rb, func(id node.UnitID) {
							kids = append(kids, id)
						}); err != nil {
							return err
						}
						rightRegLeaf = kids[len(kids)-1]
						return nil
					}); err != nil {
						t.Fatal(err)
					}

					wantSubErr := ErrDigest
					if len(m.opt.EncryptionKey) == 0 {
						// Unencrypted newly committed frames already have runVerified set in
						// memory; corrupting byte 0 to a foreign page type makes tx.reg().Get
						// fail immediately inside nodePage/nodeKind on both plain and checksums.
						rotAt(t, path, rightRegLeaf, 0, []byte{0x7e})
						wantSubErr = ErrStructure
					} else {
						rotAt(t, path, rightRegLeaf, 64, []byte{0xde, 0xad, 0xbe, 0xef})
					}

					body := func(tx *Tx) error {
						h, err := tx.Tree("a-healthy")
						if err != nil {
							return err
						}
						if err := h.Put([]byte("k"), []byte("clobbered")); err != nil {
							return err
						}
						var verr error
						switch verb {
						case "CreateTree":
							_, verr = tx.CreateTree("z-zzz-new", TreeConfig{})
						case "DropTree":
							verr = tx.DropTree("z-target")
						case "DropTreeLenient":
							_, verr = tx.DropTreeLenient("z-target")
						}
						if !errors.Is(verr, ErrCorrupt) || !errors.Is(verr, wantSubErr) {
							return fmt.Errorf("%s = %v, want ErrCorrupt+%v", verb, verr, wantSubErr)
						}
						return nil // swallow!
					}

					var txErr error
					if !scoped {
						txErr = db2.Update(context.Background(), body)
					} else {
						var errs [2]error
						runCoScoped(t, db2, []func() error{
							func() error {
								errs[0] = db2.UpdateScoped(context.Background(), []string{"a-healthy", "z-zzz-new", "z-target"}, body)
								return nil
							},
							func() error {
								errs[1] = db2.UpdateScoped(context.Background(), []string{"a-other"}, func(tx *Tx) error {
									o, err := tx.Tree("a-other")
									if err != nil {
										return err
									}
									return o.Put([]byte("k"), []byte("committed-a-other"))
								})
								return nil
							},
						})
						if errs[1] != nil {
							t.Fatalf("disjoint sibling UpdateScoped failed: %v", errs[1])
						}
						txErr = errs[0]
					}
					if !errors.Is(txErr, ErrCorrupt) || !errors.Is(txErr, wantSubErr) || !strings.Contains(txErr.Error(), "rolled back") {
						t.Fatalf("swallowed %s reg-leaf rot = %v, want rolled-back ErrCorrupt+%v", verb, txErr, wantSubErr)
					}
					if err := db2.View(func(tx *Tx) error {
						h, err := tx.Tree("a-healthy")
						if err != nil {
							return err
						}
						v, ok, err := h.Get([]byte("k"))
						if err != nil || !ok || string(v) != "orig-a-healthy" {
							return fmt.Errorf("a-healthy k = (%q, %v, %v), want orig-a-healthy", v, ok, err)
						}
						if scoped {
							o, err := tx.Tree("a-other")
							if err != nil {
								return err
							}
							vo, ok, err := o.Get([]byte("k"))
							if err != nil || !ok || string(vo) != "committed-a-other" {
								return fmt.Errorf("a-other k = (%q, %v, %v), want committed-a-other", vo, ok, err)
							}
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				})
			}
		}
	}

	// 3. Benign non-corruption refusals (ErrTreeExists, ErrTreeNotFound, ErrOutOfScope,
	// invalid TreeConfig) MUST NOT poison Update or UpdateScoped!
	for _, scoped := range []bool{false, true} {
		t.Run(fmt.Sprintf("benign-refusals-do-not-poison/scoped=%v", scoped), func(t *testing.T) {
			db, _ := openTemp(t, Options{})
			defer db.Close()
			if err := db.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.CreateTree("healthy", TreeConfig{})
				if err != nil {
					return err
				}
				return tr.Put([]byte("k"), []byte("v0"))
			}); err != nil {
				t.Fatal(err)
			}

			body := func(tx *Tx) error {
				if _, err := tx.CreateTree("healthy", TreeConfig{}); !errors.Is(err, ErrTreeExists) {
					return fmt.Errorf("CreateTree existing = %v", err)
				}
				if _, err := tx.CreateTree("badcfg", TreeConfig{BufferFence: true, Branch: BranchPlain}); err == nil || errors.Is(err, ErrCorrupt) {
					return fmt.Errorf("CreateTree invalid cfg = %v", err)
				}
				if err := tx.DropTree("missing"); !errors.Is(err, ErrTreeNotFound) {
					return fmt.Errorf("DropTree missing = %v", err)
				}
				if _, err := tx.DropTreeLenient("missing"); !errors.Is(err, ErrTreeNotFound) {
					return fmt.Errorf("DropTreeLenient missing = %v", err)
				}
				if scoped {
					if err := tx.DropTree("out-of-scope"); !errors.Is(err, ErrOutOfScope) {
						return fmt.Errorf("DropTree out-of-scope = %v", err)
					}
				}
				h, err := tx.Tree("healthy")
				if err != nil {
					return err
				}
				return h.Put([]byte("k"), []byte("v1"))
			}

			var err error
			if scoped {
				err = db.UpdateScoped(context.Background(), []string{"healthy", "badcfg", "missing"}, body)
			} else {
				err = db.Update(context.Background(), body)
			}
			if err != nil {
				t.Fatalf("benign refusals poisoned transaction: %v", err)
			}
			if err := db.View(func(tx *Tx) error {
				h, err := tx.Tree("healthy")
				if err != nil {
					return err
				}
				v, ok, err := h.Get([]byte("k"))
				if err != nil || !ok || string(v) != "v1" {
					return fmt.Errorf("healthy k = (%q, %v, %v), want v1", v, ok, err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestReopenedStoreSidecarDepthAndOverlapAcrossModes tests reopened 4 KiB and
// 8 KiB stores across plain (NoChecksums), checksummed, and encrypted modes for
// SidecarDepth enforcement (exact limit valid; over-depth rejected on View Get,
// early Get hit, Cursor, Scrub, SweepLeaked, CompactStep, Put, and DropTree while
// DropTreeLenient + SweepLeaked recover cleanly) and public DeleteRange(nil, []byte{}).
func TestReopenedStoreSidecarDepthAndOverlapAcrossModes(t *testing.T) {
	encKey := bytes.Repeat([]byte{0x73}, 32)
	modes := []struct {
		name string
		opt  Options
	}{
		{"plain", Options{NoChecksums: true}},
		{"checksums", Options{}},
		{"encrypted", Options{EncryptionKey: encKey}},
	}
	for _, m := range modes {
		for _, ns := range []NodeSize{Node4KiB, Node8KiB} {
			units := 1 << uint(ns)
			t.Run(fmt.Sprintf("%s/%dKiB", m.name, units*4), func(t *testing.T) {
				db, path := openTemp(t, m.opt)
				cfg := TreeConfig{
					Leaf:                 LeafSegregated,
					Branch:               BranchBuffered,
					BufferFence:          true,
					BufferReservePercent: 25,
					SidecarDepth:         2,
					NodeSize:             ns,
				}
				// Write enough scattered messages to form a 2-page sidecar chain on root!
				var rootID, headID, tailID node.UnitID
				var headKey string
				valSize := 700 * units
				if err := db.Update(context.Background(), func(tx *Tx) error {
					pad, err := tx.CreateTree("pad", TreeConfig{})
					if err != nil {
						return err
					}
					for i := 0; i < 160; i++ {
						if err := pad.Put([]byte(fmt.Sprintf("pad/%04d", i)), bytes.Repeat([]byte{'p'}, 1200)); err != nil {
							return err
						}
					}
					tr, err := tx.CreateTree("buf", cfg)
					if err != nil {
						return err
					}
					// First split root into a branch.
					for i := 0; i < 24; i++ {
						if err := tr.Put([]byte(fmt.Sprintf("seed/%04d", i)), bytes.Repeat([]byte{'s'}, valSize)); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				for step := 0; step < 60 && tailID == 0; step++ {
					k := fmt.Sprintf("m/%04d", step)
					if err := db.Update(context.Background(), func(tx *Tx) error {
						tr, err := tx.Tree("buf")
						if err != nil {
							return err
						}
						return tr.Put([]byte(k), bytes.Repeat([]byte{'v'}, valSize/3))
					}); err != nil {
						t.Fatal(err)
					}
					_ = db.View(func(tx *Tx) error {
						tr, err := tx.Tree("buf")
						if err != nil {
							return err
						}
						var pages []node.UnitID
						_ = tr.t.Reach(func(id node.UnitID, _ int) {
							pages = append(pages, id)
						}, func(node.UnitID, int) {})
						// Inspect root branch and sidecars: Reach visits root node first, then sidecar chain newest-first!
						if len(pages) >= 4 {
							// Check if pages[1] and pages[2] are both sidecars!
							b1, e1 := tx.r.Frame(pages[1], units)
							b2, e2 := tx.r.Frame(pages[2], units)
							if e1 == nil && e2 == nil &&
								node.TypeOf(b1) == node.PageBufferSidecar &&
								node.TypeOf(b2) == node.PageBufferSidecar {
								rootID = pages[0]
								headID = pages[1]
								tailID = pages[2]
								// Grab the first message key stored in headID for an early Get hit!
								nc := db.nodeConfig(tr.ent.rec)
								if msg, err := node.SidecarAt(&nc, b1, 0); err == nil {
									headKey = string(msg.Key)
								}
							}
						}
						return nil
					})
				}
				if tailID == 0 || headKey == "" {
					t.Fatalf("failed to form 2-page sidecar chain (root=%d head=%d tail=%d headKey=%q)", rootID, headID, tailID, headKey)
				}

				// Public DeleteRange(nil, []byte{}) on live handle preserves open Cursor and 0 dirty effect!
				if err := db.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.Tree("buf")
					if err != nil {
						return err
					}
					c := tr.Cursor()
					if !c.First() || !c.Valid() {
						return fmt.Errorf("Cursor.First failed: %v", c.Err())
					}
					wantK := string(c.Key())
					if err := tr.DeleteRange(nil, []byte{}); err != nil {
						return err
					}
					if !c.Valid() || c.Err() != nil || string(c.Key()) != wantK {
						return fmt.Errorf("DeleteRange(nil, \"\") invalidated cursor: valid=%v err=%v key=%q", c.Valid(), c.Err(), c.Key())
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}

				// Drop "pad" and checkpoint once before closing so its retired low
				// units sit strictly below CommitSeq/ReclaimFloor, ensuring
				// CompactStep after reopen actively relocates "buf"'s high pages.
				if err := db.Update(context.Background(), func(tx *Tx) error {
					return tx.DropTree("pad")
				}); err != nil {
					t.Fatal(err)
				}
				if err := db.Checkpoint(context.Background()); err != nil {
					t.Fatal(err)
				}
				var regRoot node.UnitID
				_ = db.View(func(tx *Tx) error {
					regRoot = tx.reg().Root()
					return nil
				})
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}

				// Valid reopen at SidecarDepth=2 passes Scrub and View Get(headKey)!
				dbOK, err := Open(path, m.opt)
				if err != nil {
					t.Fatal(err)
				}
				if rep, err := dbOK.Scrub(context.Background()); err != nil || len(rep.Faults) != 0 {
					t.Fatalf("valid 2-sidecar Scrub: err=%v faults=%v", err, rep.Faults)
				}
				if err := dbOK.View(func(tx *Tx) error {
					tr, err := tx.Tree("buf")
					if err != nil {
						return err
					}
					_, ok, err := tr.Get([]byte(headKey))
					if err != nil || !ok {
						return fmt.Errorf("Get(%q): ok=%v err=%v", headKey, ok, err)
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if err := dbOK.Close(); err != nil {
					t.Fatal(err)
				}

				// Now lower persisted SpillDepth in "buf"'s registry record from 2 -> 1 (and re-seal!)
				// so the 2-page chain [headID -> tailID] exceeds SpillDepth=1!
				mutateDiskFrame(t, path, m.opt, regRoot, 1, func(plain []byte) {
					idx := bytes.Index(plain, []byte("buf"))
					if idx < 0 {
						t.Fatal("buf record not found in registry root")
					}
					recSlice := plain[idx+3 : idx+3+tree.RegRecordSize]
					if recSlice[14] != 2 {
						t.Fatalf("expected SpillDepth=2 at offset 14, got %d", recSlice[14])
					}
					recSlice[14] = 1
				})

				dbBad, err := Open(path, m.opt)
				if err != nil {
					t.Fatal(err)
				}
				defer dbBad.Close()

				checkStruct := func(what string, err error) {
					t.Helper()
					if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrStructure) {
						t.Fatalf("%s = %v, want ErrCorrupt + ErrStructure", what, err)
					}
				}

				// 1. View early Get(headKey) hit on headID (hop 0 == SpillDepth-1, SidecarNext == tailID != 0)!
				checkStruct("early Get(headKey)", dbBad.View(func(tx *Tx) error {
					tr, err := tx.Tree("buf")
					if err != nil {
						return err
					}
					_, _, err = tr.Get([]byte(headKey))
					return err
				}))

				// 2. View Cursor.First!
				checkStruct("Cursor.First", dbBad.View(func(tx *Tx) error {
					tr, err := tx.Tree("buf")
					if err != nil {
						return err
					}
					c := tr.Cursor()
					_ = c.First()
					return c.Err()
				}))

				// 3. Scrub, SweepLeaked, CompactStep, Update Put, and strict DropTree!
				rep, serr := dbBad.Scrub(context.Background())
				checkStruct("Scrub", serr)
				if len(rep.Faults) == 0 {
					t.Fatal("Scrub reported 0 faults")
				}
				_, swErr := dbBad.SweepLeaked(context.Background())
				checkStruct("SweepLeaked", swErr)

				var cmpErr error
				for step := 0; step < 4; step++ {
					var crep CompactReport
					crep, cmpErr = dbBad.CompactStep(context.Background(), 32)
					if cmpErr != nil || crep.Done {
						break
					}
				}
				checkStruct("CompactStep", cmpErr)

				checkStruct("Update Put shadow", dbBad.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.Tree("buf")
					if err != nil {
						return err
					}
					return tr.Put([]byte("tiny"), []byte("1"))
				}))

				checkStruct("DropTree", dbBad.Update(context.Background(), func(tx *Tx) error {
					return tx.DropTree("buf")
				}))

				// 4. DropTreeLenient succeeds, skips tailID's units, and SweepLeaked reclaims them!
				var drep DropReport
				if err := dbBad.Update(context.Background(), func(tx *Tx) error {
					var err error
					drep, err = tx.DropTreeLenient("buf")
					return err
				}); err != nil {
					t.Fatalf("DropTreeLenient: %v", err)
				}
				if len(drep.Faults) != 1 || drep.Faults[0].Page != uint64(tailID) || drep.SkippedUnits != units {
					t.Fatalf("DropReport = %+v, want page=%d units=%d", drep, tailID, units)
				}
				swept, err := dbBad.SweepLeaked(context.Background())
				if err != nil || swept < units {
					t.Fatalf("SweepLeaked after DropTreeLenient = (%d, %v), want >= %d", swept, err, units)
				}
			})
		}
	}
}

// TestTxCorruptCommittedRefsBatchWritableUnits verifies across plain,
// checksummed, and encrypted stores that within a single Update transaction a
// corrupt committed branch cannot alias or retire a batch-writable unit
// allocated earlier in the same Update (either a sibling tree/branch's live
// batch-allocated sidecar or a multi-unit overflow extent follower unit whose
// payload starts with forged 0x07 or 0x01 header bytes), rolling back the
// transaction completely with ErrCorrupt + ErrStructure.
func TestTxCorruptCommittedRefsBatchWritableUnits(t *testing.T) {
	encKey := bytes.Repeat([]byte{0x59}, 32)
	modes := []struct {
		name string
		opt  Options
	}{
		{"plain", Options{NoChecksums: true}},
		{"checksums", Options{}},
		{"encrypted", Options{EncryptionKey: encKey}},
	}

	for _, m := range modes {
		for _, aliasKind := range []string{"forged-0x07-sidecar", "forged-0x01-leaf"} {
			t.Run(m.name+"/"+aliasKind, func(t *testing.T) {
				db, path := openTemp(t, m.opt)
				bufCfg := TreeConfig{
					Leaf:         LeafInterleaved,
					Branch:       BranchBuffered,
					BufferFence:  true,
					SidecarDepth: 2,
				}
				if err := db.Update(context.Background(), func(tx *Tx) error {
					src, err := tx.CreateTree("src", TreeConfig{})
					if err != nil {
						return err
					}
					if err := src.Put([]byte("seed"), []byte("ok")); err != nil {
						return err
					}
					victim, err := tx.CreateTree("victim", bufCfg)
					if err != nil {
						return err
					}
					// Populate enough entries in "victim" to create a buffered branch root.
					for i := 0; i < 30; i++ {
						if err := victim.Put([]byte(fmt.Sprintf("v/%04d", i)), bytes.Repeat([]byte{'v'}, 450)); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if aliasKind == "forged-0x07-sidecar" {
					// Step writes until victim's root has an active linked sidecar!
					for step := 0; step < 40; step++ {
						if err := db.Update(context.Background(), func(tx *Tx) error {
							victim, err := tx.Tree("victim")
							if err != nil {
								return err
							}
							return victim.Put([]byte(fmt.Sprintf("sp/%04d", step)), bytes.Repeat([]byte{'s'}, 350))
						}); err != nil {
							t.Fatal(err)
						}
						linked := false
						_ = db.View(func(tx *Tx) error {
							vtr, err := tx.Tree("victim")
							if err != nil {
								return err
							}
							rb, err := tx.r.Frame(vtr.t.Root(), 1)
							if err == nil {
								nc := db.nodeConfig(vtr.ent.rec)
								_, has, serr := (node.BranchBuffered{}).Sidecar(&nc, rb)
								linked = serr == nil && has
							}
							return nil
						})
						if linked {
							break
						}
					}
				}

				// Inspect HighWater and victim's root ID so we know the exact unit ID
				// that the first fresh multi-unit overflow allocation after reopen will take!
				var victimRoot, futureFollower node.UnitID
				var victimNC node.Config
				if err := db.View(func(tx *Tx) error {
					vtr, err := tx.Tree("victim")
					if err != nil {
						return err
					}
					victimRoot = vtr.t.Root()
					rb, err := tx.r.Frame(victimRoot, 1)
					if err != nil {
						return err
					}
					victimNC = db.nodeConfig(vtr.ent.rec)
					if aliasKind == "forged-0x07-sidecar" {
						sid, has, err := (node.BranchBuffered{}).Sidecar(&victimNC, rb)
						if err != nil || !has || sid == 0 {
							return fmt.Errorf("expected linked sidecar on victim root, got (%d, %v, %v)", sid, has, err)
						}
					}
					// On a freshly opened DB, the 41-unit overflow extent (larger than any
					// coalesced free-pool run) allocated in Update takes [HighWater, HighWater+41),
					// so HighWater+1 is its first follower unit.
					futureFollower = node.UnitID(db.p.Meta().HighWater) + 1
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}

				// Corrupt committed victimRoot on disk to reference futureFollower (HighWater+1),
				// which will become a live batch-allocated overflow follower unit during Update.
				mutateDiskFrame(t, path, m.opt, victimRoot, 1, func(plain []byte) {
					if aliasKind == "forged-0x07-sidecar" {
						ok, err := (node.BranchBuffered{}).RelinkSidecar(&victimNC, plain, futureFollower)
						if err != nil || !ok {
							t.Fatalf("RelinkSidecar: ok=%v err=%v", ok, err)
						}
					} else {
						(node.BranchBuffered{}).SetChild(&victimNC, plain, -1, futureFollower)
					}
				})

				db2, err := Open(path, m.opt)
				if err != nil {
					t.Fatal(err)
				}
				defer db2.Close()

				// Craft a 41-unit overflow value (1 head + 40 follower units, larger than any
				// coalesced free-pool run so placement at [HighWater, HighWater+41) is deterministic)
				// whose first follower unit (HighWater+1, storing ovfVal[:UnitSize]) starts with
				// forged 0x07 sidecar or 0x01 leaf header bytes and invalid internal structure.
				ovfVal := make([]byte, 39*UnitSize+512)
				follower := ovfVal[:UnitSize]
				if aliasKind == "forged-0x07-sidecar" {
					follower[0] = node.PageBufferSidecar
					clear(follower[1:20])
					follower[len(follower)-4] = 0xff
					follower[len(follower)-3] = 0xff
				} else {
					follower[0] = (node.LeafInterleaved{}).Type()
					follower[4], follower[5] = 0xff, 0xff
				}

				txErr := db2.Update(context.Background(), func(tx *Tx) error {
					src, err := tx.Tree("src")
					if err != nil {
						return err
					}
					// Allocate the 41-unit overflow extent first (placing forged bytes in futureFollower).
					if err := src.Put([]byte("ovf"), ovfVal); err != nil {
						return err
					}
					if tx.w.Writable(futureFollower, 1) != nil {
						return fmt.Errorf("exempt overflow follower %d unexpectedly Writable", futureFollower)
					}
					if got := tx.w.MaxAllocEpoch(futureFollower, 1); got != 2 {
						return fmt.Errorf("MaxAllocEpoch(futureFollower=%d, 1) = %d, want 2", futureFollower, got)
					}
					victim, err := tx.Tree("victim")
					if err != nil {
						return err
					}
					if aliasKind == "forged-0x01-leaf" {
						// Direct read descent into futureFollower inside Update rejects the
						// uncommitted batch unit via write-transaction epoch monotonicity.
						_, _, gerr := victim.Get([]byte("000"))
						if !errors.Is(gerr, ErrCorrupt) || !errors.Is(gerr, ErrStructure) || !strings.Contains(gerr.Error(), "committed frame references uncommitted writable unit") {
							return fmt.Errorf("Get through exempt follower = %v, want ErrCorrupt + ErrStructure + 'committed frame references uncommitted writable unit'", gerr)
						}
					}
					// Touch victim with a small Put: shadowing victimRoot MUST reject futureFollower!
					return victim.Put([]byte("touch"), []byte("x"))
				})
				if !errors.Is(txErr, ErrCorrupt) || !errors.Is(txErr, ErrStructure) || !strings.Contains(txErr.Error(), "committed frame references uncommitted writable unit") {
					t.Fatalf("Update err = %v, want ErrCorrupt + ErrStructure + 'committed frame references uncommitted writable unit'", txErr)
				}

				// Verify "src" rolled back cleanly and its original "seed" entry is intact!
				if err := db2.View(func(tx *Tx) error {
					src, err := tx.Tree("src")
					if err != nil {
						return err
					}
					if _, ok, err := src.Get([]byte("ovf")); err != nil || ok {
						return fmt.Errorf("rolled-back ovf present: ok=%v err=%v", ok, err)
					}
					v, ok, err := src.Get([]byte("seed"))
					if err != nil || !ok || string(v) != "ok" {
						return fmt.Errorf("seed = (%q, %v, %v)", v, ok, err)
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

// TestCommittedOverflowFollowerNeverMarkedPageVerifiedOnSameOpenDB verifies on
// a checksummed store that after committing a multi-unit overflow extent
// (through both serial Update and parallel UpdateScoped shard folding) whose
// follower unit holds forged 0x01 leaf bytes without a valid trailing XXH3
// frame digest, Pager.Frame and Snap.Frame on the SAME open DB fail with
// ErrDigest while legitimate overflow value reads succeed.
func TestCommittedOverflowFollowerNeverMarkedPageVerifiedOnSameOpenDB(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()

	if err := db.Update(context.Background(), func(tx *Tx) error {
		for _, name := range []string{"serial", "scoped-a", "scoped-b"} {
			if _, err := tx.CreateTree(name, TreeConfig{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	makeForgedVal := func(tag byte) []byte {
		v := make([]byte, 2*UnitSize+300) // 1 head + 3 followers = 4 units
		v[0] = (node.LeafInterleaved{}).Type()
		for i := 16; i < len(v); i++ {
			v[i] = tag ^ byte(i)
		}
		return v
	}
	serialVal := makeForgedVal(0x21)
	scopedVal := makeForgedVal(0x5a)

	hwBeforeSerial := node.UnitID(db.p.Meta().HighWater)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("serial")
		if err != nil {
			return err
		}
		return tr.Put([]byte("ovf"), serialVal)
	}); err != nil {
		t.Fatal(err)
	}

	// Locate serial extent head in [hwBeforeSerial, hwAfterSerial).
	hwAfterSerial := node.UnitID(db.p.Meta().HighWater)
	var serialFollower node.UnitID
	for u := hwBeforeSerial; u < hwAfterSerial; u++ {
		if raw := db.p.Run(u, 1); len(raw) == UnitSize && raw[0] == node.PageOverflowHead && node.ExtentLen(raw) == uint64(len(serialVal)) {
			serialFollower = u + 1
			break
		}
	}
	if serialFollower == 0 {
		t.Fatal("failed to locate committed serial overflow follower")
	}

	hwBeforeScoped := node.UnitID(db.p.Meta().HighWater)
	runCoScoped(t, db, []func() error{
		func() error {
			return db.UpdateScoped(context.Background(), []string{"scoped-a"}, func(tx *Tx) error {
				tr, err := tx.Tree("scoped-a")
				if err != nil {
					return err
				}
				return tr.Put([]byte("ovf"), scopedVal)
			})
		},
		func() error {
			return db.UpdateScoped(context.Background(), []string{"scoped-b"}, func(tx *Tx) error {
				tr, err := tx.Tree("scoped-b")
				if err != nil {
					return err
				}
				return tr.Put([]byte("k"), []byte("v"))
			})
		},
	})
	hwAfterScoped := node.UnitID(db.p.Meta().HighWater)
	var scopedFollower node.UnitID
	for u := hwBeforeScoped; u < hwAfterScoped; u++ {
		if raw := db.p.Run(u, 1); len(raw) == UnitSize && raw[0] == node.PageOverflowHead && node.ExtentLen(raw) == uint64(len(scopedVal)) {
			scopedFollower = u + 1
			break
		}
	}
	if scopedFollower == 0 {
		t.Fatal("failed to locate committed scoped overflow follower")
	}

	for _, f := range []node.UnitID{serialFollower, scopedFollower} {
		if _, err := db.p.Frame(f, 1); !errors.Is(translateErr(err), ErrDigest) {
			t.Fatalf("same-open Pager.Frame(follower=%d, 1) = %v, want ErrDigest", f, err)
		}
	}
	if err := db.View(func(tx *Tx) error {
		for _, f := range []node.UnitID{serialFollower, scopedFollower} {
			if _, err := tx.r.Frame(f, 1); !errors.Is(translateErr(err), ErrDigest) {
				return fmt.Errorf("same-open Snap.Frame(follower=%d, 1) = %v, want ErrDigest", f, err)
			}
		}
		sTr, err := tx.Tree("serial")
		if err != nil {
			return err
		}
		if got, ok, err := sTr.Get([]byte("ovf")); err != nil || !ok || !bytes.Equal(got, serialVal) {
			return fmt.Errorf("serial Get(ovf) = (len=%d, %v, %v)", len(got), ok, err)
		}
		aTr, err := tx.Tree("scoped-a")
		if err != nil {
			return err
		}
		if got, ok, err := aTr.Get([]byte("ovf")); err != nil || !ok || !bytes.Equal(got, scopedVal) {
			return fmt.Errorf("scoped-a Get(ovf) = (len=%d, %v, %v)", len(got), ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestTxCorruptCommittedRefsBatchUnitsAcrossVerbsModesAndGroupCommit verifies
// across plain, checksummed, and encrypted stores:
//  1. Two-step Put("a/1") + Put("z/0") on 0x03 (BranchPlain) and 0x04
//     (BranchSegregated) where committed branch Sep[0].Ptr points to "src"'s
//     live batch-writable leaf.
//  2. DropTree, DropTreeLenient (verifying "src"'s live units remain unretired,
//     SkippedUnits charges 0 for batch-dirty units, FlagLeakPending is armed,
//     and SweepLeaked succeeds), Load, DeleteRange(nil, nil), and DeleteRange
//     interior subtree drop over a corrupt committed tree referencing "src"'s
//     live batch-allocated leaf or sidecar.
//  3. Two-closure group-commit batches (C1 allocates on "src" and SaveInto
//     freezes those dirty units at epoch 1; C2 mutates or drops corrupt
//     committed "victim" referencing C1's frozen leaf, sidecar, or extent —
//     isolating C2's failure so C1 still commits intact, or committing both
//     under DropTreeLenient without retiring C1's units).
//  4. Corrupt committed leaf ValExt, leaf KeyExt, and branch SepExtentRef
//     referencing "src"'s live batch-allocated multi-unit overflow extent
//     across Put (overwriting and sibling key), Delete, collapseUnaryRoot,
//     DeleteRange, DropTree, DropTreeLenient, and CompactStep.
func TestTxCorruptCommittedRefsBatchUnitsAcrossVerbsModesAndGroupCommit(t *testing.T) {
	encKey := bytes.Repeat([]byte{0x9c}, 32)
	modes := []struct {
		name string
		opt  Options
	}{
		{"plain", Options{NoChecksums: true}},
		{"checksums", Options{}},
		{"encrypted", Options{EncryptionKey: encKey}},
	}

	assertRefsWritableErr := func(t *testing.T, what string, err error) {
		t.Helper()
		if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrStructure) || !strings.Contains(err.Error(), "committed frame references uncommitted writable unit") {
			t.Fatalf("%s = %v, want ErrCorrupt + ErrStructure + 'committed frame references uncommitted writable unit'", what, err)
		}
	}

	probeClone := func(t *testing.T, path string, opt Options, fn func(db *DB) node.UnitID) node.UnitID {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		probePath := path + ".probe"
		if err := os.WriteFile(probePath, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(probePath)
		pdb, err := Open(probePath, opt)
		if err != nil {
			t.Fatal(err)
		}
		defer pdb.Close()
		return fn(pdb)
	}

	// 1. Two-step Put("a/1") + Put("z/0") on 0x03 BranchPlain and 0x04 BranchSegregated.
	for _, m := range modes {
		for _, br := range []struct {
			name   string
			layout BranchLayout
			impl   tree.Branch
		}{
			{"plain", BranchPlain, node.BranchPlain{}},
			{"segregated", BranchSegregated, node.BranchSegregated{}},
		} {
			t.Run("two-step-branch/"+m.name+"/"+br.name, func(t *testing.T) {
				db, path := openTemp(t, m.opt)
				tcfg := TreeConfig{Leaf: LeafInterleaved, Branch: br.layout}
				if err := db.Update(context.Background(), func(tx *Tx) error {
					src, err := tx.CreateTree("src", tcfg)
					if err != nil {
						return err
					}
					if err := src.Put([]byte("seed"), []byte("ok")); err != nil {
						return err
					}
					v, err := tx.CreateTree("victim", tcfg)
					if err != nil {
						return err
					}
					for i := 0; i < 16; i++ {
						k := fmt.Sprintf("a/%04d", i)
						if i >= 8 {
							k = fmt.Sprintf("z/%04d", i)
						}
						if err := v.Put([]byte(k), bytes.Repeat([]byte{'v'}, 420)); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}

				var victimRoot, futureLeaf node.UnitID
				var victimNC node.Config
				if err := db.View(func(tx *Tx) error {
					v, err := tx.Tree("victim")
					if err != nil {
						return err
					}
					victimRoot = v.t.Root()
					victimNC = db.nodeConfig(v.ent.rec)
					rb, err := tx.r.Frame(victimRoot, 1)
					if err != nil {
						return err
					}
					if node.TypeOf(rb) != br.impl.Type() || br.impl.SepCount(&victimNC, rb) < 1 {
						return fmt.Errorf("expected split %s root, got type=%#x seps=%d", br.name, node.TypeOf(rb), br.impl.SepCount(&victimNC, rb))
					}
					// Fresh reopen has empty free pool, so src's first leaf shadow lands at HighWater!
					futureLeaf = node.UnitID(db.p.Meta().HighWater)
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}

				// Corrupt Sep[0].Ptr on committed victimRoot to point to futureLeaf!
				mutateDiskFrame(t, path, m.opt, victimRoot, 1, func(plain []byte) {
					br.impl.SetChild(&victimNC, plain, 0, futureLeaf)
				})

				db2, err := Open(path, m.opt)
				if err != nil {
					t.Fatal(err)
				}
				defer db2.Close()

				txErr := db2.Update(context.Background(), func(tx *Tx) error {
					src, err := tx.Tree("src")
					if err != nil {
						return err
					}
					if err := src.Put([]byte("z/0008"), []byte("src-owned")); err != nil {
						return err
					}
					if src.t.Root() != futureLeaf {
						return fmt.Errorf("src root = %d, want futureLeaf=%d", src.t.Root(), futureLeaf)
					}
					v, err := tx.Tree("victim")
					if err != nil {
						return err
					}
					err1 := v.Put([]byte("a/9999"), []byte("step1"))
					assertRefsWritableErr(t, "Step 1 Put(a/9999)", err1)
					// Even if caller swallows err1 and tries Step 2 Put(z/0008), tree & tx are poisoned!
					if err2 := v.Put([]byte("z/0008"), []byte("clobber")); err2 == nil {
						return fmt.Errorf("expected Step 2 Put to fail on poisoned tree")
					}
					return nil
				})
				assertRefsWritableErr(t, "rolled-back Update", txErr)

				if err := db2.View(func(tx *Tx) error {
					src, err := tx.Tree("src")
					if err != nil {
						return err
					}
					if _, ok, err := src.Get([]byte("z/0008")); err != nil || ok {
						return fmt.Errorf("rolled-back z/0008 present: ok=%v err=%v", ok, err)
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			})
		}
	}

	// 2 & 3. Retiring walks (DropTree, DropTreeLenient, Load, DeleteRange(nil, nil),
	// DeleteRange interior drop) AND 2-closure group-commit batches across leaf & sidecar
	// targets on plain, checksummed, and encrypted stores.
	for _, m := range modes {
		for _, targetKind := range []string{"leaf", "sidecar"} {
			for _, groupBatch := range []bool{false, true} {
				for _, verb := range []string{"DropTree", "DropTreeLenient", "Load", "DeleteRangeAll", "DeleteRangeInterior", "Put"} {
					if groupBatch && verb != "Put" && verb != "DropTree" && verb != "DropTreeLenient" && verb != "DeleteRangeInterior" {
						continue
					}
					t.Run(fmt.Sprintf("retire-and-group/%s/%s/group=%v/%s", m.name, targetKind, groupBatch, verb), func(t *testing.T) {
						db, path := openTemp(t, m.opt)
						bufCfg := TreeConfig{
							Leaf:                 LeafInterleaved,
							Branch:               BranchBuffered,
							BufferFence:          true,
							BufferReservePercent: 25,
							SidecarDepth:         2,
						}
						if err := db.Update(context.Background(), func(tx *Tx) error {
							src, err := tx.CreateTree("src", bufCfg)
							if err != nil {
								return err
							}
							if targetKind == "leaf" {
								if err := src.Put([]byte("seed"), []byte("ok")); err != nil {
									return err
								}
							} else {
								// Split src into a buffered branch root ready to arm a sidecar on next spill!
								for i := 0; i < 20; i++ {
									if err := src.Put([]byte(fmt.Sprintf("s/%04d", i)), bytes.Repeat([]byte{'s'}, 500)); err != nil {
										return err
									}
								}
							}
							v, err := tx.CreateTree("victim", bufCfg)
							if err != nil {
								return err
							}
							// Build >= 3 children ("a/*", "m/*", "z/*") so ["l", "y") drops interior child "m/*" wholesale!
							for i := 0; i < 30; i++ {
								pfx := "a"
								if i >= 10 && i < 20 {
									pfx = "m"
								} else if i >= 20 {
									pfx = "z"
								}
								if err := v.Put([]byte(fmt.Sprintf("%s/%04d", pfx, i)), bytes.Repeat([]byte{'v'}, 420)); err != nil {
									return err
								}
							}
							return nil
						}); err != nil {
							t.Fatal(err)
						}

						// Drain/arm victim as needed: for sidecar target, arm a committed sidecar on victim's root;
						// for leaf target, force a drain on victim so Sep[0].Ptr covers interior child ["m", "z").
						if targetKind == "sidecar" {
							for step := 0; step < 40; step++ {
								if err := db.Update(context.Background(), func(tx *Tx) error {
									v, err := tx.Tree("victim")
									if err != nil {
										return err
									}
									return v.Put([]byte(fmt.Sprintf("vs/%04d", step)), bytes.Repeat([]byte{'q'}, 350))
								}); err != nil {
									t.Fatal(err)
								}
								hasSide := false
								_ = db.View(func(tx *Tx) error {
									v, _ := tx.Tree("victim")
									rb, err := tx.r.Frame(v.t.Root(), 1)
									if err == nil {
										nc := db.nodeConfig(v.ent.rec)
										_, hasSide, _ = (node.BranchBuffered{}).Sidecar(&nc, rb)
									}
									return nil
								})
								if hasSide {
									break
								}
							}
							// Also fill src's root buffer right up to the brink so one burst in Update arms a fresh sidecar!
						} else {
							// Force drain on victim by writing an oversized value so victim root has >= 2 separators and empty buffer.
							if err := db.Update(context.Background(), func(tx *Tx) error {
								v, err := tx.Tree("victim")
								if err != nil {
									return err
								}
								return v.Put([]byte("z/ovf"), bytes.Repeat([]byte{'Z'}, 3600))
							}); err != nil {
								t.Fatal(err)
							}
						}

						var victimRoot, futureUnit node.UnitID
						var victimNC node.Config
						if err := db.View(func(tx *Tx) error {
							v, err := tx.Tree("victim")
							if err != nil {
								return err
							}
							victimRoot = v.t.Root()
							victimNC = db.nodeConfig(v.ent.rec)
							rb, err := tx.r.Frame(victimRoot, 1)
							if err != nil {
								return err
							}
							if targetKind == "sidecar" {
								if _, has, err := (node.BranchBuffered{}).Sidecar(&victimNC, rb); err != nil || !has {
									return fmt.Errorf("expected sidecar on victimRoot: has=%v err=%v", has, err)
								}
							} else {
								if (node.BranchBuffered{}).SepCount(&victimNC, rb) < 2 {
									return fmt.Errorf("expected >= 2 seps on victimRoot, got %d", (node.BranchBuffered{}).SepCount(&victimNC, rb))
								}
							}
							return nil
						}); err != nil {
							t.Fatal(err)
						}
						if err := db.Close(); err != nil {
							t.Fatal(err)
						}

						doSrcAlloc := func(pdb *DB, tx *Tx) (node.UnitID, error) {
							src, err := tx.Tree("src")
							if err != nil {
								return 0, err
							}
							if targetKind == "leaf" {
								if err := src.Put([]byte("live-k"), []byte("live-v")); err != nil {
									return 0, err
								}
								return src.t.Root(), nil
							}
							nc := pdb.nodeConfig(src.ent.rec)
							var oldSid node.UnitID
							if rb0, err := tx.r.Frame(src.t.Root(), 1); err == nil && node.TypeOf(rb0) == (node.BranchBuffered{}).Type() {
								oldSid, _, _ = (node.BranchBuffered{}).Sidecar(&nc, rb0)
							}
							for i := 0; i < 40; i++ {
								if err := src.Put([]byte(fmt.Sprintf("sp/%04d", i)), bytes.Repeat([]byte{'m'}, 260)); err != nil {
									return 0, err
								}
								rb := tx.w.Run(src.t.Root(), 1)
								if sid, has, err := (node.BranchBuffered{}).Sidecar(&nc, rb); err == nil && has && sid != oldSid && tx.w.MaxAllocEpoch(sid, 1) == 2 {
									return sid, nil
								}
							}
							return 0, fmt.Errorf("failed to arm fresh batch-dirty sidecar on src")
						}

						futureUnit = probeClone(t, path, m.opt, func(pdb *DB) node.UnitID {
							var got node.UnitID
							if err := pdb.Update(context.Background(), func(tx *Tx) error {
								var err error
								got, err = doSrcAlloc(pdb, tx)
								return err
							}); err != nil {
								t.Fatal(err)
							}
							return got
						})

						mutateDiskFrame(t, path, m.opt, victimRoot, 1, func(plain []byte) {
							if targetKind == "sidecar" {
								ok, err := (node.BranchBuffered{}).RelinkSidecar(&victimNC, plain, futureUnit)
								if err != nil || !ok {
									t.Fatalf("RelinkSidecar: ok=%v err=%v", ok, err)
								}
							} else {
								// Sep[0].Ptr is the interior child covering the middle key band!
								(node.BranchBuffered{}).SetChild(&victimNC, plain, 0, futureUnit)
							}
						})

						db2, err := Open(path, m.opt)
						if err != nil {
							t.Fatal(err)
						}
						defer db2.Close()

						allocOnSrc := func(tx *Tx) error {
							got, err := doSrcAlloc(db2, tx)
							if err != nil {
								return err
							}
							if got != futureUnit {
								return fmt.Errorf("src allocated %d, want %d", got, futureUnit)
							}
							return nil
						}

						var drep DropReport
						runVictimVerb := func(tx *Tx) error {
							if groupBatch {
								if got := tx.w.MaxAllocEpoch(futureUnit, 1); got != 1 {
									return fmt.Errorf("group-commit C2 MaxAllocEpoch(%d) = %d, want 1 (frozen)", futureUnit, got)
								}
								if tx.w.Writable(futureUnit, 1) != nil {
									return fmt.Errorf("group-commit C2 unit %d unexpectedly Writable after SaveInto", futureUnit)
								}
							}
							switch verb {
							case "DropTree":
								return tx.DropTree("victim")
							case "DropTreeLenient":
								var err error
								drep, err = tx.DropTreeLenient("victim")
								return err
							case "Load":
								v, err := tx.Tree("victim")
								if err != nil {
									return err
								}
								done := false
								return v.Load(func() ([]byte, []byte, bool, error) {
									if done {
										return nil, nil, false, nil
									}
									done = true
									return []byte("loaded"), []byte("val"), true, nil
								})
							case "DeleteRangeAll":
								v, err := tx.Tree("victim")
								if err != nil {
									return err
								}
								return v.DeleteRange(nil, nil)
							case "DeleteRangeInterior":
								v, err := tx.Tree("victim")
								if err != nil {
									return err
								}
								var kb []byte
								rb, err := tx.r.Frame(v.t.Root(), 1)
								if err != nil {
									return err
								}
								sep0, err := (node.BranchBuffered{}).SepAt(&victimNC, rb, 0, &kb)
								if err != nil {
									return err
								}
								loKey := bytes.Clone(sep0.Key)
								var hiKey []byte
								if (node.BranchBuffered{}).SepCount(&victimNC, rb) >= 2 {
									sep1, err := (node.BranchBuffered{}).SepAt(&victimNC, rb, 1, &kb)
									if err != nil {
										return err
									}
									hiKey = bytes.Clone(sep1.Key)
								}
								return v.DeleteRange(loKey, hiKey)
							case "Put":
								v, err := tx.Tree("victim")
								if err != nil {
									return err
								}
								return v.Put([]byte("a/touch"), []byte("x"))
							}
							return nil
						}

						var c1Err, c2Err error
						if !groupBatch {
							c2Err = db2.Update(context.Background(), func(tx *Tx) error {
								if err := allocOnSrc(tx); err != nil {
									return err
								}
								return runVictimVerb(tx)
							})
						} else {
							runCoBatched(t, db2, []func() error{
								func() error {
									c1Err = db2.Update(context.Background(), allocOnSrc)
									return nil
								},
								func() error {
									c2Err = db2.Update(context.Background(), runVictimVerb)
									return nil
								},
							})
							if c1Err != nil {
								t.Fatalf("group-commit C1 failed: %v", c1Err)
							}
						}

						if verb == "DropTreeLenient" {
							if c2Err != nil {
								t.Fatalf("DropTreeLenient err: %v", c2Err)
							}
							if len(drep.Faults) != 1 || drep.Faults[0].Page != uint64(futureUnit) || drep.SkippedUnits != 0 {
								t.Fatalf("DropReport = %+v, want 1 fault at page %d with SkippedUnits=0", drep, futureUnit)
							}
							if !db2.p.LeakPending() {
								t.Fatal("expected FlagLeakPending armed after DropTreeLenient fault")
							}
							// Verify Scrub passes with 0 faults (proving "src"'s live unit was NEVER retired!)
							// and SweepLeaked reclaims victim's unretired committed pages cleanly!
							if srep, serr := db2.Scrub(context.Background()); serr != nil || len(srep.Faults) != 0 {
								t.Fatalf("Scrub after DropTreeLenient: err=%v faults=%v", serr, srep.Faults)
							}
							if _, swErr := db2.SweepLeaked(context.Background()); swErr != nil {
								t.Fatalf("SweepLeaked after DropTreeLenient: %v", swErr)
							}
						} else {
							assertRefsWritableErr(t, verb, c2Err)
						}

						// In group-commit mode OR DropTreeLenient, C1's mutations on "src" MUST be committed and intact!
						if groupBatch || verb == "DropTreeLenient" {
							if err := db2.View(func(tx *Tx) error {
								src, err := tx.Tree("src")
								if err != nil {
									return err
								}
								probeKey := []byte("live-k")
								if targetKind == "sidecar" {
									probeKey = []byte("sp/0000")
								}
								if _, ok, err := src.Get(probeKey); err != nil || !ok {
									return fmt.Errorf("src Get(%q): ok=%v err=%v", probeKey, ok, err)
								}
								return nil
							}); err != nil {
								t.Fatal(err)
							}
						}
					})
				}
			}
		}
	}

	// 4. Corrupt committed leaf ValExt, leaf KeyExt, and branch SepExtentRef referencing
	// "src"'s live batch-allocated [H, H+2) overflow extent across Put (overwrite & sibling),
	// Delete, collapseUnaryRoot, DeleteRange, DropTree, DropTreeLenient, and CompactStep
	// across plain, checksummed, and encrypted stores.
	for _, m := range modes {
		for _, refKind := range []string{"leaf-valext", "leaf-keyext", "branch-sepext"} {
			for _, verb := range []string{
				"PutOverwrite",
				"PutSibling",
				"Delete",
				"CollapseUnary",
				"DeleteRange",
				"DropTree",
				"DropTreeLenient",
				"GroupCommitPut",
				"CompactStep",
			} {
				t.Run(fmt.Sprintf("extent-ref/%s/%s/%s", m.name, refKind, verb), func(t *testing.T) {
					db, path := openTemp(t, m.opt)
					tcfg := TreeConfig{Leaf: LeafInterleaved, Branch: BranchSegregated}
					ovfVal := bytes.Repeat([]byte{'O'}, UnitSize+600) // 1 head + 2 followers = 3 units
					longKey := append([]byte("m/longkey-"), bytes.Repeat([]byte{'k'}, 6500)...)
					longSepBase := append([]byte("z/longsep-"), bytes.Repeat([]byte{'s'}, 6500)...)
					longSepA := append(bytes.Clone(longSepBase), 'a')
					longSepB := append(bytes.Clone(longSepBase), 'b')
					longSepC := append(bytes.Clone(longSepBase), 'c')
					longSepD := append(bytes.Clone(longSepBase), 'd')

					if err := db.Update(context.Background(), func(tx *Tx) error {
						if verb == "CompactStep" {
							pad, err := tx.CreateTree("a-pad", tcfg)
							if err != nil {
								return err
							}
							for j := 0; j < 4; j++ {
								if err := pad.Put([]byte(fmt.Sprintf("pad-ovf-%d", j)), bytes.Repeat([]byte{'P'}, len(ovfVal))); err != nil {
									return err
								}
							}
							for i := 0; i < 40; i++ {
								if err := pad.Put([]byte(fmt.Sprintf("p/%04d", i)), bytes.Repeat([]byte{'p'}, 500)); err != nil {
									return err
								}
							}
						} else {
							src, err := tx.CreateTree("src", tcfg)
							if err != nil {
								return err
							}
							if err := src.Put([]byte("seed"), []byte("ok")); err != nil {
								return err
							}
						}

						v, err := tx.CreateTree("victim", tcfg)
						if err != nil {
							return err
						}
						// Ensure Ptr0 has a single entry "a/only" so Delete("a/only") triggers collapseUnaryRoot!
						if err := v.Put([]byte("a/only"), []byte("va")); err != nil {
							return err
						}
						switch refKind {
						case "leaf-valext":
							if err := v.Put([]byte("m/target"), ovfVal); err != nil {
								return err
							}
							for i := 0; i < 10; i++ {
								if err := v.Put([]byte(fmt.Sprintf("m/fill-%02d", i)), bytes.Repeat([]byte{'f'}, 380)); err != nil {
									return err
								}
							}
						case "leaf-keyext":
							if err := v.Put(longKey, []byte("v-lk")); err != nil {
								return err
							}
							for i := 0; i < 10; i++ {
								if err := v.Put([]byte(fmt.Sprintf("m/fill-%02d", i)), bytes.Repeat([]byte{'f'}, 380)); err != nil {
									return err
								}
							}
						case "branch-sepext":
							// Four overflow keys sharing a 2600-byte (> InlineT) prefix cannot fit in
							// a single 4 KiB leaf (~2000 resident bytes each), forcing a split between
							// two keys sharing longSepBase and producing a SepExtentRef on victim's branch!
							for i := 0; i < 10; i++ {
								if err := v.Put([]byte(fmt.Sprintf("m/fill-%02d", i)), bytes.Repeat([]byte{'f'}, 380)); err != nil {
									return err
								}
							}
							for idx, lk := range [][]byte{longSepA, longSepB, longSepC, longSepD} {
								if err := v.Put(lk, bytes.Repeat([]byte{byte('a' + idx)}, 200)); err != nil {
									return err
								}
							}
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}

					var moverExtLen int
					const compactBudget = 12
					if verb == "CompactStep" {
						if err := db.Update(context.Background(), func(tx *Tx) error {
							if err := tx.DropTree("a-pad"); err != nil {
								return err
							}
							mover, err := tx.CreateTree("a-mover", tcfg)
							if err != nil {
								return err
							}
							// Place a-mover's pages & overflow extent at the high tail of the file!
							switch refKind {
							case "leaf-valext":
								moverExtLen = len(ovfVal)
							case "leaf-keyext":
								v, _ := tx.Tree("victim")
								nc := db.nodeConfig(v.ent.rec)
								moverExtLen = len(longKey) - nc.InlineT
							case "branch-sepext":
								v, _ := tx.Tree("victim")
								nc := db.nodeConfig(v.ent.rec)
								_ = v.t.Reach(func(id node.UnitID, _ int) {
									b, err := tx.r.Frame(id, 1)
									if err == nil && node.TypeOf(b) == (node.BranchSegregated{}).Type() {
										_ = (node.BranchSegregated{}).SepExtentRefs(&nc, b, func(ke node.KeyExtentRef) {
											moverExtLen = int(ke.Len) - nc.InlineT
										})
									}
								}, func(node.UnitID, int) {})
							}
							return mover.Put([]byte("high-ovf"), bytes.Repeat([]byte{'M'}, moverExtLen))
						}); err != nil {
							t.Fatal(err)
						}
						if err := db.Checkpoint(context.Background()); err != nil {
							t.Fatal(err)
						}
					}

					// Locate the target leaf or branch page in "victim" holding the extent ref.
					var patchPage, oldExtHead, futureExtHead node.UnitID
					var patchIsLeaf bool
					var victimNC node.Config
					var extContentLen int
					if err := db.View(func(tx *Tx) error {
						v, err := tx.Tree("victim")
						if err != nil {
							return err
						}
						victimNC = db.nodeConfig(v.ent.rec)
						_ = v.t.Reach(func(id node.UnitID, _ int) {
							b, err := tx.r.Frame(id, 1)
							if err != nil {
								return
							}
							if refKind == "branch-sepext" && node.TypeOf(b) == (node.BranchSegregated{}).Type() {
								_ = (node.BranchSegregated{}).SepExtentRefs(&victimNC, b, func(ke node.KeyExtentRef) {
									patchPage = id
									patchIsLeaf = false
									oldExtHead = ke.Page
									extContentLen = int(ke.Len) - victimNC.InlineT
								})
							} else if refKind != "branch-sepext" && node.TypeOf(b) == (node.LeafInterleaved{}).Type() && node.ExtentCount(b) > 0 {
								_ = (node.LeafInterleaved{}).ExtentRefs(&victimNC, b,
									func(ke node.KeyExtentRef) {
										if refKind == "leaf-keyext" {
											patchPage = id
											patchIsLeaf = true
											oldExtHead = ke.Page
											extContentLen = int(ke.Len) - victimNC.InlineT
										}
									},
									func(ve node.ExtentRef) {
										if refKind == "leaf-valext" {
											patchPage = id
											patchIsLeaf = true
											oldExtHead = ve.Page
											extContentLen = int(ve.Len)
										}
									},
								)
							}
						}, func(node.UnitID, int) {})
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					if patchPage == 0 || oldExtHead == 0 || extContentLen <= 0 {
						t.Fatalf("failed to locate victim extent ref (%s): page=%d oldHead=%d len=%d", refKind, patchPage, oldExtHead, extContentLen)
					}
					if err := db.Close(); err != nil {
						t.Fatal(err)
					}

					liveVal := bytes.Repeat([]byte{'L'}, extContentLen)
					if refKind == "leaf-keyext" {
						liveVal = bytes.Clone(longKey[victimNC.InlineT:])
					}

					if verb == "CompactStep" {
						futureExtHead = probeClone(t, path, m.opt, func(pdb *DB) node.UnitID {
							var origMoverExt, movedExt node.UnitID
							_ = pdb.View(func(tx *Tx) error {
								mv, _ := tx.Tree("a-mover")
								_ = mv.t.Reach(func(node.UnitID, int) {}, func(h node.UnitID, _ int) { origMoverExt = h })
								return nil
							})
							if _, cerr := pdb.CompactStep(context.Background(), compactBudget); cerr != nil {
								t.Fatalf("probe CompactStep: %v", cerr)
							}
							_ = pdb.View(func(tx *Tx) error {
								mv, _ := tx.Tree("a-mover")
								_ = mv.t.Reach(func(node.UnitID, int) {}, func(h node.UnitID, _ int) { movedExt = h })
								return nil
							})
							if movedExt == 0 || movedExt == origMoverExt {
								t.Fatalf("probe CompactStep did not relocate a-mover extent (orig=%d new=%d)", origMoverExt, movedExt)
							}
							return movedExt
						})
					} else {
						futureExtHead = probeClone(t, path, m.opt, func(pdb *DB) node.UnitID {
							if err := pdb.Update(context.Background(), func(tx *Tx) error {
								src, err := tx.Tree("src")
								if err != nil {
									return err
								}
								return src.Put([]byte("live-ovf"), liveVal)
							}); err != nil {
								t.Fatal(err)
							}
							var got node.UnitID
							_ = pdb.View(func(tx *Tx) error {
								src, _ := tx.Tree("src")
								_ = src.t.Reach(func(node.UnitID, int) {}, func(h node.UnitID, _ int) { got = h })
								return nil
							})
							if got == 0 {
								t.Fatal("probe failed to locate src live-ovf extent head")
							}
							return got
						})
					}

					// Remap oldExtHead -> futureExtHead inside committed patchPage on disk and re-seal!
					mutateDiskFrame(t, path, m.opt, patchPage, 1, func(plain []byte) {
						remap := func(id node.UnitID) (node.UnitID, bool) {
							if id == oldExtHead {
								return futureExtHead, true
							}
							return 0, false
						}
						var n int
						var err error
						if patchIsLeaf {
							n, err = (node.LeafInterleaved{}).RemapExtents(&victimNC, plain, remap)
						} else {
							n, err = (node.BranchSegregated{}).RemapSepExtents(&victimNC, plain, remap)
						}
						if err != nil || n != 1 {
							t.Fatalf("Remap on patchPage=%d: n=%d err=%v", patchPage, n, err)
						}
					})

					db2, err := Open(path, m.opt)
					if err != nil {
						t.Fatal(err)
					}
					defer db2.Close()

					if verb == "CompactStep" {
						_, cerr := db2.CompactStep(context.Background(), compactBudget)
						assertRefsWritableErr(t, "CompactStep", cerr)
						// Verify "a-mover" rolled back cleanly and its original overflow value is intact!
						if err := db2.View(func(tx *Tx) error {
							mv, err := tx.Tree("a-mover")
							if err != nil {
								return err
							}
							got, ok, err := mv.Get([]byte("high-ovf"))
							if err != nil || !ok || len(got) != moverExtLen {
								return fmt.Errorf("a-mover high-ovf = (len=%d, %v, %v), want len=%d", len(got), ok, err, moverExtLen)
							}
							return nil
						}); err != nil {
							t.Fatal(err)
						}
						return
					}

					if verb == "GroupCommitPut" {
						var c1Err, c2Err error
						runCoBatched(t, db2, []func() error{
							func() error {
								c1Err = db2.Update(context.Background(), func(tx *Tx) error {
									src, err := tx.Tree("src")
									if err != nil {
										return err
									}
									return src.Put([]byte("live-ovf"), liveVal)
								})
								return nil
							},
							func() error {
								c2Err = db2.Update(context.Background(), func(tx *Tx) error {
									if got := tx.w.MaxAllocEpoch(futureExtHead, node.ExtentRunUnits(uint64(extContentLen))); got != 1 {
										return fmt.Errorf("group C2 MaxAllocEpoch(futureExtHead=%d) = %d, want 1", futureExtHead, got)
									}
									v, err := tx.Tree("victim")
									if err != nil {
										return err
									}
									if refKind == "branch-sepext" {
										return v.Put([]byte("z/sib"), []byte("s"))
									}
									return v.Put([]byte("m/sib"), []byte("s"))
								})
								return nil
							},
						})
						if c1Err != nil {
							t.Fatalf("group-commit extent C1 failed: %v", c1Err)
						}
						assertRefsWritableErr(t, "GroupCommitPut C2", c2Err)
						if err := db2.View(func(tx *Tx) error {
							src, err := tx.Tree("src")
							if err != nil {
								return err
							}
							got, ok, err := src.Get([]byte("live-ovf"))
							if err != nil || !ok || !bytes.Equal(got, liveVal) {
								return fmt.Errorf("src live-ovf after C2 rollback: len=%d ok=%v err=%v", len(got), ok, err)
							}
							return nil
						}); err != nil {
							t.Fatal(err)
						}
						return
					}

					var drep DropReport
					txErr := db2.Update(context.Background(), func(tx *Tx) error {
						src, err := tx.Tree("src")
						if err != nil {
							return err
						}
						if err := src.Put([]byte("live-ovf"), liveVal); err != nil {
							return err
						}
						if got := tx.w.MaxAllocEpoch(futureExtHead, node.ExtentRunUnits(uint64(extContentLen))); got != 2 {
							return fmt.Errorf("MaxAllocEpoch(futureExtHead=%d) = %d, want 2", futureExtHead, got)
						}
						switch verb {
						case "DropTree":
							return tx.DropTree("victim")
						case "DropTreeLenient":
							drep, err = tx.DropTreeLenient("victim")
							return err
						}
						v, err := tx.Tree("victim")
						if err != nil {
							return err
						}
						switch verb {
						case "PutOverwrite":
							if refKind == "leaf-valext" {
								return v.Put([]byte("m/target"), []byte("inline"))
							} else if refKind == "leaf-keyext" {
								return v.Put(longKey, []byte("new"))
							}
							return v.Put(longSepA, []byte("new"))
						case "PutSibling":
							if refKind == "branch-sepext" {
								return v.Put([]byte("z/sib"), []byte("s"))
							}
							return v.Put([]byte("m/sib"), []byte("s"))
						case "Delete":
							if refKind == "leaf-valext" {
								_, err = v.Delete([]byte("m/target"))
							} else if refKind == "leaf-keyext" {
								_, err = v.Delete(longKey)
							} else {
								_, err = v.Delete([]byte("m/fill-00"))
							}
							return err
						case "CollapseUnary":
							if refKind == "branch-sepext" {
								return v.DeleteRange([]byte("a"), []byte("m"))
							}
							if err := v.DeleteRange([]byte("a"), []byte("m")); err != nil {
								return err
							}
							return v.DeleteRange([]byte("n"), nil)
						case "DeleteRange":
							return v.DeleteRange([]byte("m"), nil)
						}
						return nil
					})

					if verb == "DropTreeLenient" {
						if txErr != nil {
							t.Fatalf("DropTreeLenient err: %v", txErr)
						}
						if len(drep.Faults) != 1 || drep.Faults[0].Page != uint64(futureExtHead) || drep.SkippedUnits != 0 {
							t.Fatalf("DropReport = %+v, want 1 fault at %d with SkippedUnits=0", drep, futureExtHead)
						}
						if !db2.p.LeakPending() {
							t.Fatal("expected FlagLeakPending after DropTreeLenient extent refusal")
						}
						if srep, serr := db2.Scrub(context.Background()); serr != nil || len(srep.Faults) != 0 {
							t.Fatalf("Scrub after DropTreeLenient: err=%v faults=%v", serr, srep.Faults)
						}
						if err := db2.View(func(tx *Tx) error {
							src, err := tx.Tree("src")
							if err != nil {
								return err
							}
							got, ok, err := src.Get([]byte("live-ovf"))
							if err != nil || !ok || !bytes.Equal(got, liveVal) {
								return fmt.Errorf("src live-ovf corrupted or retired: len=%d ok=%v err=%v", len(got), ok, err)
							}
							return nil
						}); err != nil {
							t.Fatal(err)
						}
					} else {
						assertRefsWritableErr(t, verb, txErr)
					}
				})
			}
		}
	}
}

// TestOpenDBCrossGeometryFrameDigestNotBypassedByVerifiedCache verifies on a
// single continuously open checksummed DB that warming 4 KiB frames (including
// a 0x03 BranchPlain root and a multi-unit 0x06 overflow extent head) and 8 KiB
// frames in p.pageVerified never allows corrupt cross-geometry RegRecord roots
// (Node8KiB -> 4 KiB branch or overflow head; Node4KiB -> 8 KiB frame) to
// bypass trailing frame-digest verification.
func TestOpenDBCrossGeometryFrameDigestNotBypassedByVerifiedCache(t *testing.T) {
	db, path := openTemp(t, Options{})
	cfg4Plain := TreeConfig{Leaf: LeafInterleaved, Branch: BranchPlain, NodeSize: Node4KiB}
	cfg8 := TreeConfig{Leaf: LeafInterleaved, Branch: BranchSegregated, NodeSize: Node8KiB}

	if err := db.Update(context.Background(), func(tx *Tx) error {
		t4, err := tx.CreateTree("four", cfg4Plain)
		if err != nil {
			return err
		}
		for i := 0; i < 20; i++ {
			if err := t4.Put([]byte(fmt.Sprintf("k/%04d", i)), bytes.Repeat([]byte{'v'}, 350)); err != nil {
				return err
			}
		}
		if err := t4.Put([]byte("k/ovf"), bytes.Repeat([]byte{'X'}, 9000)); err != nil {
			return err
		}
		t8, err := tx.CreateTree("eight", cfg8)
		if err != nil {
			return err
		}
		for i := 0; i < 24; i++ {
			if err := t8.Put([]byte(fmt.Sprintf("e/%04d", i)), bytes.Repeat([]byte{'e'}, 600)); err != nil {
				return err
			}
		}
		for _, bad := range []struct {
			name string
			cfg  TreeConfig
		}{
			{"xbad8-branch4", cfg8},
			{"ybad8-ext", cfg8},
			{"zbad4-frame8", cfg4Plain},
		} {
			tr, err := tx.CreateTree(bad.name, bad.cfg)
			if err != nil {
				return err
			}
			if err := tr.Put([]byte("seed"), []byte("s")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var regRoot, fourRoot, extHead, eightRoot node.UnitID
	if err := db.View(func(tx *Tx) error {
		regRoot = tx.reg().Root()
		t4, err := tx.Tree("four")
		if err != nil {
			return err
		}
		fourRoot = t4.t.Root()
		rb4, err := tx.r.Frame(fourRoot, 1)
		if err != nil {
			return err
		}
		if node.TypeOf(rb4) != node.PageBranchPlain {
			return fmt.Errorf("four root type = %#x, want 0x03 BranchPlain", node.TypeOf(rb4))
		}
		_ = t4.t.Reach(func(node.UnitID, int) {}, func(h node.UnitID, units int) {
			if units >= 3 {
				extHead = h
			}
		})
		t8, err := tx.Tree("eight")
		if err != nil {
			return err
		}
		eightRoot = t8.t.Root()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if fourRoot == 0 || extHead == 0 || eightRoot == 0 {
		t.Fatalf("missing fixture units: fourRoot=%d extHead=%d eightRoot=%d", fourRoot, extHead, eightRoot)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	mutateDiskFrame(t, path, Options{}, regRoot, 1, func(plain []byte) {
		patchRoot := func(name string, target node.UnitID) {
			needle := []byte(name)
			idx := bytes.Index(plain, needle)
			if idx < 0 {
				t.Fatalf("registry key %q not found", name)
			}
			recSlice := plain[idx+len(needle) : idx+len(needle)+tree.RegRecordSize]
			binary.LittleEndian.PutUint64(recSlice[:8], uint64(target))
		}
		patchRoot("xbad8-branch4", fourRoot)
		patchRoot("ybad8-ext", extHead)
		patchRoot("zbad4-frame8", eightRoot)
	})

	db2, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	// Warm p.pageVerified for four's 4 KiB frames + overflow head AND eight's 8 KiB frames.
	if err := db2.View(func(tx *Tx) error {
		t4, err := tx.Tree("four")
		if err != nil {
			return err
		}
		if v, ok, err := t4.Get([]byte("k/ovf")); err != nil || !ok || len(v) != 9000 {
			return fmt.Errorf("four Get(k/ovf) = (len=%d, %v, %v)", len(v), ok, err)
		}
		t8, err := tx.Tree("eight")
		if err != nil {
			return err
		}
		if _, ok, err := t8.Get([]byte("e/0000")); err != nil || !ok {
			return fmt.Errorf("eight Get(e/0000) = (%v, %v)", ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// On the SAME open db2, every cross-geometry root access must fail with ErrDigest!
	for _, name := range []string{"xbad8-branch4", "ybad8-ext", "zbad4-frame8"} {
		err := db2.View(func(tx *Tx) error {
			tr, err := tx.Tree(name)
			if err != nil {
				return err
			}
			_, _, err = tr.Get([]byte("k/0000"))
			return err
		})
		if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrDigest) {
			t.Fatalf("%s View Get err = %v, want ErrCorrupt + ErrDigest", name, err)
		}
	}
}

// TestTxCorruptRegRecordRootRefsLiveBatchRootAndMultiClosurePositiveControl
// verifies that a corrupt committed RegRecord.Root pointing to another tree's
// live uncommitted Epoch-2 root (same closure) or savepoint-frozen Epoch-1 root
// (2-closure group commit C1 -> SaveInto -> C2) is rejected with
// errCommittedRefsWritable across Put, Delete (buffered & unbuffered, present &
// absent keys), Get, Cursor (First/Last/SeekGE/SeekLT), EstimateSpan,
// DeleteRange, Load, DropTree, and DropTreeLenient, while multi-closure group
// commits that legitimately mutate, read, drop, and roll back a tree across
// C1 -> C2 -> C3 succeed with zero false positives.
func TestTxCorruptRegRecordRootRefsLiveBatchRootAndMultiClosurePositiveControl(t *testing.T) {
	encKey := bytes.Repeat([]byte{0x5d}, 32)
	modes := []struct {
		name string
		opt  Options
	}{
		{"plain", Options{NoChecksums: true}},
		{"checksums", Options{}},
		{"encrypted", Options{EncryptionKey: encKey}},
	}
	assertRefsWritableErr := func(t *testing.T, what string, err error) {
		t.Helper()
		if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrStructure) || !strings.Contains(err.Error(), "committed frame references uncommitted writable unit") {
			t.Fatalf("%s = %v, want ErrCorrupt + ErrStructure + 'committed frame references uncommitted writable unit'", what, err)
		}
	}
	probeClone := func(t *testing.T, path string, opt Options, fn func(db *DB) node.UnitID) node.UnitID {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		probePath := path + ".probe"
		if err := os.WriteFile(probePath, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(probePath)
		pdb, err := Open(probePath, opt)
		if err != nil {
			t.Fatal(err)
		}
		defer pdb.Close()
		return fn(pdb)
	}

	verbs := []string{
		"Put",
		"DeletePresent",
		"DeleteAbsent",
		"Get",
		"Cursor",
		"EstimateSpan",
		"DeleteRange",
		"Load",
		"DropTree",
		"DropTreeLenient",
	}

	for _, m := range modes {
		for _, buffered := range []bool{false, true} {
			tcfg := TreeConfig{Leaf: LeafInterleaved, Branch: BranchSegregated}
			if buffered {
				tcfg = TreeConfig{
					Leaf:                 LeafInterleaved,
					Branch:               BranchBuffered,
					BufferFence:          true,
					BufferReservePercent: 25,
					SidecarDepth:         2,
				}
			}

			// Positive control: 3-closure group commit C1 -> C2 (reads, mutates, drops, aborts) -> C3!
			t.Run(fmt.Sprintf("positive-control/%s/buffered=%v", m.name, buffered), func(t *testing.T) {
				db, _ := openTemp(t, m.opt)
				defer db.Close()

				if err := db.Update(context.Background(), func(tx *Tx) error {
					pre, err := tx.CreateTree("pre", tcfg)
					if err != nil {
						return err
					}
					for i := 0; i < 20; i++ {
						if err := pre.Put([]byte(fmt.Sprintf("p/%04d", i)), bytes.Repeat([]byte{'p'}, 300)); err != nil {
							return err
						}
					}
					x, err := tx.CreateTree("x", tcfg)
					if err != nil {
						return err
					}
					return x.Put([]byte("x/init"), []byte("v0"))
				}); err != nil {
					t.Fatal(err)
				}

				errAbortC2 := errors.New("intentional C2 rollback")
				var e1, e2, e3 error
				runCoBatched(t, db, []func() error{
					func() error {
						e1 = db.Update(context.Background(), func(tx *Tx) error {
							x, err := tx.Tree("x")
							if err != nil {
								return err
							}
							for i := 0; i < 24; i++ {
								if err := x.Put([]byte(fmt.Sprintf("x/%04d", i)), bytes.Repeat([]byte{'a'}, 320)); err != nil {
									return err
								}
							}
							return x.Put([]byte("x/ovf"), bytes.Repeat([]byte{'O'}, 6000))
						})
						return nil
					},
					func() error {
						e2 = db.Update(context.Background(), func(tx *Tx) error {
							// "x" now has an Epoch-1 root from C1 while tx handle keeps dirty=true (rootMaxEpoch=2).
							x, err := tx.Tree("x")
							if err != nil {
								return err
							}
							for _, k := range []string{"x/0000", "x/0001", "x/ovf"} {
								if _, ok, err := x.Get([]byte(k)); err != nil || !ok {
									return fmt.Errorf("C2 Get(%s): ok=%v err=%v", k, ok, err)
								}
							}
							c := x.Cursor()
							if !c.First() || !c.SeekGE([]byte("x/ovf")) {
								return fmt.Errorf("C2 Cursor seek failed: %v", c.Err())
							}
							if val, err := c.Value(); err != nil || len(val) != 6000 {
								return fmt.Errorf("C2 Cursor.Value: len=%d err=%v", len(val), err)
							}
							if _, err := x.EstimateSpan([]byte("x/0002"), []byte("x/0020")); err != nil {
								return fmt.Errorf("C2 EstimateSpan: %v", err)
							}
							if _, err := x.Delete([]byte("x/absent")); err != nil {
								return fmt.Errorf("C2 Delete absent: %v", err)
							}
							if ok, err := x.Delete([]byte("x/0005")); err != nil || !ok {
								return fmt.Errorf("C2 Delete present: ok=%v err=%v", ok, err)
							}
							if err := x.Put([]byte("x/c2-temp"), []byte("rolled-back")); err != nil {
								return fmt.Errorf("C2 Put: %v", err)
							}
							// Drop both dirty "x" AND committed-unchanged "pre", then abort C2!
							if err := tx.DropTree("x"); err != nil {
								return fmt.Errorf("C2 DropTree(x): %v", err)
							}
							if err := tx.DropTree("pre"); err != nil {
								return fmt.Errorf("C2 DropTree(pre): %v", err)
							}
							return errAbortC2
						})
						return nil
					},
					func() error {
						e3 = db.Update(context.Background(), func(tx *Tx) error {
							// After C2's restore, both "x" (Epoch 1, dirty=true) and "pre" (Epoch 0, dirty=false) must work!
							x, err := tx.Tree("x")
							if err != nil {
								return err
							}
							if _, ok, err := x.Get([]byte("x/0005")); err != nil || !ok {
								return fmt.Errorf("C3 Get(x/0005): ok=%v err=%v", ok, err)
							}
							if _, ok, err := x.Get([]byte("x/c2-temp")); err != nil || ok {
								return fmt.Errorf("C3 Get(x/c2-temp): ok=%v err=%v", ok, err)
							}
							if err := x.Put([]byte("x/from-c3"), []byte("c3-ok")); err != nil {
								return fmt.Errorf("C3 Put(x): %v", err)
							}
							pre, err := tx.Tree("pre")
							if err != nil {
								return err
							}
							if _, ok, err := pre.Get([]byte("p/0000")); err != nil || !ok {
								return fmt.Errorf("C3 Get(p/0000): ok=%v err=%v", ok, err)
							}
							return pre.Put([]byte("p/from-c3"), []byte("pre-c3"))
						})
						return nil
					},
				})
				if e1 != nil || !errors.Is(e2, errAbortC2) || e3 != nil {
					t.Fatalf("group outcomes = (%v, %v, %v), want (nil, errAbortC2, nil)", e1, e2, e3)
				}
				if rep, err := db.Scrub(context.Background()); err != nil || len(rep.Faults) != 0 {
					t.Fatalf("Scrub: err=%v faults=%v", err, rep.Faults)
				}
			})

			for _, groupBatch := range []bool{false, true} {
				for _, verb := range verbs {
					t.Run(fmt.Sprintf("corrupt-reg-root/%s/buffered=%v/group=%v/%s", m.name, buffered, groupBatch, verb), func(t *testing.T) {
						db, path := openTemp(t, m.opt)
						if err := db.Update(context.Background(), func(tx *Tx) error {
							src, err := tx.CreateTree("src", tcfg)
							if err != nil {
								return err
							}
							// Seed multiple leaves in "src" so src's future root is a multi-child branch
							// (exercising both buffered and unbuffered root branches!).
							for i := 0; i < 20; i++ {
								if err := src.Put([]byte(fmt.Sprintf("k/%04d", i)), bytes.Repeat([]byte{'s'}, 360)); err != nil {
									return err
								}
							}
							v, err := tx.CreateTree("victim", tcfg)
							if err != nil {
								return err
							}
							return v.Put([]byte("v/0"), []byte("orig"))
						}); err != nil {
							t.Fatal(err)
						}

						var regRoot node.UnitID
						_ = db.View(func(tx *Tx) error {
							regRoot = tx.reg().Root()
							return nil
						})
						if err := db.Close(); err != nil {
							t.Fatal(err)
						}

						futureSrcRoot := probeClone(t, path, m.opt, func(pdb *DB) node.UnitID {
							var got node.UnitID
							if err := pdb.Update(context.Background(), func(tx *Tx) error {
								src, err := tx.Tree("src")
								if err != nil {
									return err
								}
								if err := src.Put([]byte("k/live"), []byte("live-val")); err != nil {
									return err
								}
								got = src.t.Root()
								return nil
							}); err != nil {
								t.Fatal(err)
							}
							return got
						})

						// Corrupt committed "victim"'s RegRecord.Root on disk to point to futureSrcRoot!
						mutateDiskFrame(t, path, m.opt, regRoot, 1, func(plain []byte) {
							needle := []byte("victim")
							idx := bytes.Index(plain, needle)
							if idx < 0 {
								t.Fatal("victim key not found in registry root leaf")
							}
							recSlice := plain[idx+len(needle) : idx+len(needle)+tree.RegRecordSize]
							binary.LittleEndian.PutUint64(recSlice[:8], uint64(futureSrcRoot))
						})

						db2, err := Open(path, m.opt)
						if err != nil {
							t.Fatal(err)
						}
						defer db2.Close()

						runVictimVerb := func(tx *Tx, wantEpoch uint8) (DropReport, error) {
							if got := tx.w.MaxAllocEpoch(futureSrcRoot, 1); got != wantEpoch {
								return DropReport{}, fmt.Errorf("MaxAllocEpoch(futureSrcRoot=%d) = %d, want %d", futureSrcRoot, got, wantEpoch)
							}
							switch verb {
							case "DropTree":
								return DropReport{}, tx.DropTree("victim")
							case "DropTreeLenient":
								return tx.DropTreeLenient("victim")
							}
							v, err := tx.Tree("victim")
							if err != nil {
								return DropReport{}, err
							}
							switch verb {
							case "Put":
								return DropReport{}, v.Put([]byte("k/clobber"), []byte("bad"))
							case "DeletePresent":
								_, err := v.Delete([]byte("k/0000"))
								return DropReport{}, err
							case "DeleteAbsent":
								_, err := v.Delete([]byte("k/absent"))
								return DropReport{}, err
							case "Get":
								_, _, err := v.Get([]byte("k/0000"))
								return DropReport{}, err
							case "Cursor":
								var lastErr error
								for _, step := range []func(*Cursor) bool{
									func(c *Cursor) bool { return c.First() },
									func(c *Cursor) bool { return c.Last() },
									func(c *Cursor) bool { return c.SeekGE([]byte("k/0005")) },
									func(c *Cursor) bool { return c.SeekLT([]byte("k/0005")) },
								} {
									c := v.Cursor()
									if step(c) {
										return DropReport{}, fmt.Errorf("Cursor step unexpectedly succeeded")
									}
									if err := c.Err(); err == nil {
										return DropReport{}, fmt.Errorf("Cursor step returned false with nil Err()")
									} else if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "committed frame references uncommitted writable unit") {
										return DropReport{}, err
									} else {
										lastErr = err
									}
								}
								return DropReport{}, lastErr
							case "EstimateSpan":
								for _, bounds := range [][2][]byte{
									{nil, nil},
									{nil, []byte("k/0010")},
									{[]byte("k/0002"), nil},
									{[]byte("k/0002"), []byte("k/0010")},
								} {
									if _, err := v.EstimateSpan(bounds[0], bounds[1]); err == nil {
										return DropReport{}, fmt.Errorf("EstimateSpan(%q, %q) unexpectedly succeeded", bounds[0], bounds[1])
									} else if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "committed frame references uncommitted writable unit") {
										return DropReport{}, err
									}
								}
								_, err := v.EstimateSpan([]byte("k/0002"), []byte("k/0010"))
								return DropReport{}, err
							case "DeleteRange":
								return DropReport{}, v.DeleteRange([]byte("k/0002"), []byte("k/0010"))
							case "Load":
								done := false
								return DropReport{}, v.Load(func() ([]byte, []byte, bool, error) {
									if done {
										return nil, nil, false, nil
									}
									done = true
									return []byte("fresh"), []byte("v"), true, nil
								})
							}
							return DropReport{}, nil
						}

						var drep DropReport
						if !groupBatch {
							txErr := db2.Update(context.Background(), func(tx *Tx) error {
								src, err := tx.Tree("src")
								if err != nil {
									return err
								}
								if err := src.Put([]byte("k/live"), []byte("live-val")); err != nil {
									return err
								}
								if src.t.Root() != futureSrcRoot {
									return fmt.Errorf("src root = %d, want %d", src.t.Root(), futureSrcRoot)
								}
								drep, err = runVictimVerb(tx, 2)
								return err
							})
							if verb == "DropTreeLenient" {
								if txErr != nil {
									t.Fatalf("DropTreeLenient err: %v", txErr)
								}
								if len(drep.Faults) != 1 || drep.Faults[0].Page != uint64(futureSrcRoot) || drep.SkippedUnits != 0 {
									t.Fatalf("DropReport = %+v, want 1 fault at %d with SkippedUnits=0", drep, futureSrcRoot)
								}
								if srep, serr := db2.Scrub(context.Background()); serr != nil || len(srep.Faults) != 0 {
									t.Fatalf("Scrub after DropTreeLenient: err=%v faults=%v", serr, srep.Faults)
								}
								if err := db2.View(func(tx *Tx) error {
									src, err := tx.Tree("src")
									if err != nil {
										return err
									}
									v, ok, err := src.Get([]byte("k/live"))
									if err != nil || !ok || string(v) != "live-val" {
										return fmt.Errorf("src k/live = (%q, %v, %v)", v, ok, err)
									}
									return nil
								}); err != nil {
									t.Fatal(err)
								}
							} else {
								assertRefsWritableErr(t, verb, txErr)
							}
						} else {
							var c1Err, c2Err error
							runCoBatched(t, db2, []func() error{
								func() error {
									c1Err = db2.Update(context.Background(), func(tx *Tx) error {
										src, err := tx.Tree("src")
										if err != nil {
											return err
										}
										if err := src.Put([]byte("k/live"), []byte("live-val")); err != nil {
											return err
										}
										if src.t.Root() != futureSrcRoot {
											return fmt.Errorf("C1 src root = %d, want %d", src.t.Root(), futureSrcRoot)
										}
										return nil
									})
									return nil
								},
								func() error {
									c2Err = db2.Update(context.Background(), func(tx *Tx) error {
										var err error
										drep, err = runVictimVerb(tx, 1)
										return err
									})
									return nil
								},
							})
							if c1Err != nil {
								t.Fatalf("C1 failed: %v", c1Err)
							}
							if verb == "DropTreeLenient" {
								if c2Err != nil {
									t.Fatalf("C2 DropTreeLenient failed: %v", c2Err)
								}
								if len(drep.Faults) != 1 || drep.Faults[0].Page != uint64(futureSrcRoot) || drep.SkippedUnits != 0 {
									t.Fatalf("C2 DropReport = %+v, want 1 fault at %d with SkippedUnits=0", drep, futureSrcRoot)
								}
								if srep, serr := db2.Scrub(context.Background()); serr != nil || len(srep.Faults) != 0 {
									t.Fatalf("Scrub after group DropTreeLenient: err=%v faults=%v", serr, srep.Faults)
								}
							} else {
								assertRefsWritableErr(t, "group C2 "+verb, c2Err)
							}
							// C1's mutation on "src" must have committed intact!
							if err := db2.View(func(tx *Tx) error {
								src, err := tx.Tree("src")
								if err != nil {
									return err
								}
								v, ok, err := src.Get([]byte("k/live"))
								if err != nil || !ok || string(v) != "live-val" {
									return fmt.Errorf("src k/live after group commit = (%q, %v, %v)", v, ok, err)
								}
								return nil
							}); err != nil {
								t.Fatal(err)
							}
						}
					})
				}
			}
		}
	}
}

// TestViewMidUpdateCacheRepopulationAndPartialMultiUnitReuse verifies across
// checksummed and encrypted stores that:
//  1. When a db.Update reuses a retired 4 KiB unit U (as a digest-exempt
//     overflow follower) while a concurrent db.View runs mid-closure BEFORE
//     db.Update commits (reading the still-valid old bytes on disk and
//     re-populating pageVerified or plainCache mid-batch), post-writeback
//     invalidation evicts U so the next db.View on a corrupt tree pointing to
//     U fails with ErrCorrupt + ErrDigest.
//  2. Partial interior reuse of ONLY unit W+1 from a retired 8 KiB frame
//     [W, W+2) (leaving W untouched on disk, including mid-closure db.View
//     cache re-population) evicts (W, 2) from pageVerified and plainCache so
//     the next db.View fails with ErrCorrupt + ErrDigest.
//  3. Partial follower reuse of ONLY tail follower H+2 from a retired 3-unit
//     overflow extent [H, H+3) (leaving 0x06 head H and follower H+1 untouched
//     on disk, including mid-closure db.View cache re-population) evicts H from
//     runVerified and (H+1, 2, true) from plainCache so the next db.View fails
//     with ErrCorrupt + ErrDigest (node.ErrExtentRunDigest).
func TestViewMidUpdateCacheRepopulationAndPartialMultiUnitReuse(t *testing.T) {
	encKey := bytes.Repeat([]byte{0x6D}, 32)
	modes := []struct {
		name string
		opt  Options
	}{
		{"checksums", Options{}},
		{"encrypted", Options{EncryptionKey: encKey}},
	}

	readMetaRPLTail := func(t *testing.T, path string, opt Options) node.UnitID {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		m, _, _, err := file.RecoverStore(
			raw[:file.EncryptedSlotSize],
			raw[file.SlotBOffset:file.SlotBOffset+file.EncryptedSlotSize],
			opt.EncryptionKey,
		)
		if err != nil {
			t.Fatalf("RecoverStore: %v", err)
		}
		return node.UnitID(m.RPLTail)
	}

	for _, m := range modes {
		// 1. Mid-closure db.View re-populates (U, 1) while db.Update reuses U as an
		// exempt overflow follower carrying forged 0x01 leaf bytes!
		t.Run(m.name+"/mid-closure-4K-reused-as-exempt-follower", func(t *testing.T) {
			db, path := openTemp(t, m.opt)
			var pairFollower node.UnitID
			if err := db.Update(context.Background(), func(tx *Tx) error {
				src, err := tx.CreateTree("src", TreeConfig{})
				if err != nil {
					return err
				}
				if err := src.Put([]byte("s0"), []byte("v0")); err != nil {
					return err
				}
				bad, err := tx.CreateTree("bad", TreeConfig{})
				if err != nil {
					return err
				}
				if err := bad.Put([]byte("b0"), []byte("vb")); err != nil {
					return err
				}
				// Populate "victim" with enough keys to split into a branch + >= 2 contiguous 4 KiB leaves!
				victim, err := tx.CreateTree("victim", TreeConfig{})
				if err != nil {
					return err
				}
				for i := 0; i < 20; i++ {
					if err := victim.Put([]byte(fmt.Sprintf("v/%04d", i)), bytes.Repeat([]byte{'V'}, 300)); err != nil {
						return err
					}
				}
				// Find two adjacent 4 KiB leaves [L, L+1] in "victim" so a 2-unit AllocExtent([L, L+2))
				// reuses L as its 0x06 head and L+1 as its digest-exempt overflow follower!
				var leaves []node.UnitID
				_ = victim.t.Reach(func(id node.UnitID, _ int) {
					if b := tx.w.Run(id, 1); b != nil && node.TypeOf(b) == node.PageLeafInterleaved {
						leaves = append(leaves, id)
					}
				}, func(node.UnitID, int) {})
				for i := 0; i+1 < len(leaves); i++ {
					if leaves[i+1] == leaves[i]+1 {
						pairFollower = leaves[i+1]
						break
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if pairFollower == 0 {
				t.Fatal("failed to locate adjacent 4 KiB leaf pair in victim")
			}

			// Drop "victim" so [pairFollower-1, pairFollower+1) enters the RPL at Seq 2 (<= anchor!).
			if err := db.Update(context.Background(), func(tx *Tx) error {
				return tx.DropTree("victim")
			}); err != nil {
				t.Fatal(err)
			}
			var regRoot node.UnitID
			_ = db.View(func(tx *Tx) error {
				regRoot = tx.reg().Root()
				return nil
			})
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			// Corrupt "bad"'s RegRecord.Root to pairFollower (still a valid 4 KiB leaf on disk!).
			mutateDiskFrame(t, path, m.opt, regRoot, 1, func(plain []byte) {
				idx := bytes.Index(plain, []byte("bad"))
				if idx < 0 {
					t.Fatal("bad not found in registry root")
				}
				binary.LittleEndian.PutUint64(plain[idx+3:idx+3+8], uint64(pairFollower))
			})

			db2, err := Open(path, m.opt)
			if err != nil {
				t.Fatal(err)
			}
			defer db2.Close()

			// Build forged 2000-byte overflow value (1 head + 1 follower = 2 units) starting with 0x01 leaf bytes!
			forged := make([]byte, 2000)
			forged[0] = byte(node.PageLeafInterleaved)

			if err := db2.Update(context.Background(), func(tx *Tx) error {
				src, err := tx.Tree("src")
				if err != nil {
					return err
				}
				if err := src.Put([]byte("ovf"), forged); err != nil {
					return err
				}
				if got := tx.w.MaxAllocEpoch(pairFollower, 1); got != 2 {
					return fmt.Errorf("expected src overflow extent to reuse pairFollower=%d (epoch=%d)", pairFollower, got)
				}
				// PAUSED MID-CLOSURE BEFORE COMMIT: run a complete db2.View on "bad"!
				// Disk still holds the old valid leaf bytes, so this View succeeds and warms
				// pageVerified(pairFollower, 1) / plainCache(pairFollower, 1, false) mid-batch!
				return db2.View(func(rtx *Tx) error {
					bad, err := rtx.Tree("bad")
					if err != nil {
						return err
					}
					c := bad.Cursor()
					if !c.First() {
						return fmt.Errorf("mid-closure View on bad failed: %v", c.Err())
					}
					return nil
				})
			}); err != nil {
				t.Fatalf("Update with mid-closure View: %v", err)
			}

			// After Update finishes committing, "bad"'s root pairFollower now holds an exempt
			// overflow follower on disk; post-writeback invalidation MUST force digest/AEAD failure!
			viewErr := db2.View(func(rtx *Tx) error {
				bad, err := rtx.Tree("bad")
				if err != nil {
					return err
				}
				if _, _, gerr := bad.Get([]byte("v/0000")); gerr != nil {
					return gerr
				}
				c := bad.Cursor()
				_ = c.First()
				return c.Err()
			})
			if !errors.Is(viewErr, ErrCorrupt) || !errors.Is(viewErr, ErrDigest) {
				t.Fatalf("post-Commit View on bad = %v, want ErrCorrupt + ErrDigest", viewErr)
			}
		})

		// 2. Partial interior reuse of ONLY W+1 from retired 8 KiB frame [W, W+2) AND
		// partial follower reuse of ONLY H+2 from retired 3-unit overflow extent [H, H+3),
		// with BOTH pre-Update cache warm AND mid-closure db.View cache re-population!
		for _, kind := range []string{"8K-interior-unit", "extent-tail-follower"} {
			t.Run(m.name+"/partial-"+kind, func(t *testing.T) {
				db, path := openTemp(t, m.opt)
				var w8Head, extHead, sacLeaf node.UnitID
				extVal := bytes.Repeat([]byte("overflow-tail-check-"), 260) // 5200 B -> 1 head + 2 followers [extHead, extHead+3)

				if err := db.Update(context.Background(), func(tx *Tx) error {
					sac, err := tx.CreateTree("sac", TreeConfig{})
					if err != nil {
						return err
					}
					if err := sac.Put([]byte("s"), []byte("1")); err != nil {
						return err
					}
					sacLeaf = sac.t.Root()

					src, err := tx.CreateTree("src", TreeConfig{})
					if err != nil {
						return err
					}
					if err := src.Put([]byte("k0"), []byte("v0")); err != nil {
						return err
					}

					v8, err := tx.CreateTree("w-victim", TreeConfig{NodeSize: Node8KiB})
					if err != nil {
						return err
					}
					if err := v8.Put([]byte("wide-key"), bytes.Repeat([]byte{'W'}, 900)); err != nil {
						return err
					}
					w8Head = v8.t.Root()
					if _, err := tx.CreateTree("y-bad", TreeConfig{NodeSize: Node8KiB}); err != nil {
						return err
					}

					ve, err := tx.CreateTree("e-victim", TreeConfig{})
					if err != nil {
						return err
					}
					if err := ve.Put([]byte("big-key"), extVal); err != nil {
						return err
					}
					_ = ve.t.Reach(func(node.UnitID, int) {}, func(eh node.UnitID, pages int) {
						if pages == 3 {
							extHead = eh
						}
					})
					if _, err := tx.CreateTree("f-bad", TreeConfig{}); err != nil {
						return err
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if w8Head == 0 || extHead == 0 || sacLeaf == 0 {
					t.Fatalf("missing units: w8Head=%d extHead=%d sacLeaf=%d", w8Head, extHead, sacLeaf)
				}

				// Drop 1-unit "sac" so Seq 2 writes an 0x08 RPL segment at rplSeg.
				if err := db.Update(context.Background(), func(tx *Tx) error {
					return tx.DropTree("sac")
				}); err != nil {
					t.Fatal(err)
				}
				var regRoot node.UnitID
				_ = db.View(func(tx *Tx) error {
					regRoot = tx.reg().Root()
					return nil
				})
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}

				rplSeg := readMetaRPLTail(t, path, m.opt)
				targetUnit := w8Head + 1
				badTreeName := "y-bad"
				victimTreeName := "w-victim"
				probeKey := []byte("wide-key")
				if kind == "extent-tail-follower" {
					targetUnit = extHead + 2
					badTreeName = "f-bad"
					victimTreeName = "e-victim"
					probeKey = []byte("big-key")
				}

				// Point badTreeName's RegRecord.Root to victimTreeName's root, and rewrite the
				// 0x08 RPL segment to list a single 1-unit entry {first: targetUnit, count: 1},
				// leaving W / [H, H+2) completely untouched on disk!
				mutateDiskFrame(t, path, m.opt, regRoot, 1, func(plain []byte) {
					vIdx := bytes.Index(plain, []byte(victimTreeName))
					bIdx := bytes.Index(plain, []byte(badTreeName))
					if vIdx < 0 || bIdx < 0 {
						t.Fatalf("registry keys not found: vIdx=%d bIdx=%d", vIdx, bIdx)
					}
					vRoot := binary.LittleEndian.Uint64(plain[vIdx+len(victimTreeName) : vIdx+len(victimTreeName)+8])
					binary.LittleEndian.PutUint64(plain[bIdx+len(badTreeName):bIdx+len(badTreeName)+8], vRoot)
				})
				mutateDiskFrame(t, path, m.opt, rplSeg, 1, func(plain []byte) {
					// 0x08 RPL segment: 16B header (count u16 at [2:4]) + entry 0 {seq u64 [16:24], first u64 [24:32], count u32 [32:36], alloc u64 [36:44]}.
					binary.LittleEndian.PutUint16(plain[2:4], 1)
					binary.LittleEndian.PutUint64(plain[24:32], uint64(targetUnit))
					binary.LittleEndian.PutUint32(plain[32:36], 1)
					clear(plain[44 : UnitSize-file.AEADOverhead])
				})

				db2, err := Open(path, m.opt)
				if err != nil {
					t.Fatal(err)
				}
				defer db2.Close()

				// Warm read caches BEFORE Update AND re-warm mid-closure DURING Update!
				warmBad := func(phase string) error {
					return db2.View(func(rtx *Tx) error {
						tr, err := rtx.Tree(badTreeName)
						if err != nil {
							return err
						}
						v, ok, err := tr.Get(probeKey)
						if err != nil || !ok || len(v) == 0 {
							return fmt.Errorf("%s Get(%q): len=%d ok=%v err=%v", phase, probeKey, len(v), ok, err)
						}
						return nil
					})
				}
				if err := warmBad("pre-Update"); err != nil {
					t.Fatal(err)
				}

				if err := db2.Update(context.Background(), func(tx *Tx) error {
					src, err := tx.Tree("src")
					if err != nil {
						return err
					}
					// Shadowing "src"'s 1-unit root allocates 1 4-KiB unit from the RPL -> reuses targetUnit (W+1 or H+2)!
					if err := src.Put([]byte("k1"), []byte("v1")); err != nil {
						return err
					}
					if got := tx.w.MaxAllocEpoch(targetUnit, 1); got != 2 {
						return fmt.Errorf("expected targetUnit=%d reused in open batch, got epoch %d", targetUnit, got)
					}
					if kind == "8K-interior-unit" && tx.w.MaxAllocEpoch(w8Head, 1) != 0 {
						return fmt.Errorf("w8Head=%d was unexpectedly touched", w8Head)
					}
					if kind == "extent-tail-follower" && tx.w.MaxAllocEpoch(extHead, 2) != 0 {
						return fmt.Errorf("[extHead, extHead+2) was unexpectedly touched")
					}
					// Mid-closure View re-warms cache from still-intact disk bytes before Commit writeback!
					return warmBad("mid-closure")
				}); err != nil {
					t.Fatalf("Update reusing %d: %v", targetUnit, err)
				}

				// Post-Commit View MUST fail with ErrCorrupt + ErrDigest (and ErrExtentRunDigest for extent-tail-follower)!
				postErr := db2.View(func(rtx *Tx) error {
					tr, err := rtx.Tree(badTreeName)
					if err != nil {
						return err
					}
					_, _, err = tr.Get(probeKey)
					return err
				})
				if !errors.Is(postErr, ErrCorrupt) || !errors.Is(postErr, ErrDigest) {
					t.Fatalf("post-Commit View(%s) = %v, want ErrCorrupt + ErrDigest", badTreeName, postErr)
				}
				if kind == "extent-tail-follower" && !errors.Is(postErr, node.ErrExtentRunDigest) {
					t.Fatalf("post-Commit extent View err = %v, want node.ErrExtentRunDigest", postErr)
				}
			})
		}
	}
}
