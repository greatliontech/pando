package pando

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/tree"
)

// TestCorruptionVerdictsReachThePublicSentinel pins the public shape
// of every corruption verdict: a read through a rotten page, an open
// refusing a rotten registry or a file that is no store, a scrub's
// recorded fault, a sweep refused on a mismatch, and a record the
// engine cannot decode each reach the caller as ErrCorrupt by
// errors.Is, carrying ErrDigest where a stored digest failed and
// ErrStructure where the bytes are malformed.
func TestCorruptionVerdictsReachThePublicSentinel(t *testing.T) {
	both := func(t *testing.T, what string, err error, kind error) {
		t.Helper()
		if !errors.Is(err, ErrCorrupt) || !errors.Is(err, kind) {
			t.Fatalf("%s = %v: want ErrCorrupt and %v", what, err, kind)
		}
	}
	t.Run("read", func(t *testing.T) {
		db, path := openTemp(t, Options{})
		var root uint64
		if err := db.Update(func(tx *Tx) error {
			tr, err := tx.CreateTree("t", TreeConfig{})
			if err != nil {
				return err
			}
			for i := 0; i < 1000; i++ {
				if err := tr.Put([]byte(fmt.Sprintf("k%05d", i)), []byte("v")); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		// The root as the commit stamped it, read after the update.
		if err := db.View(func(tx *Tx) error {
			raw, ok, err := tx.reg.Get([]byte("t"))
			if err != nil || !ok {
				return fmt.Errorf("registry read: %v %v", ok, err)
			}
			rec, err := tree.DecodeRegRecord(raw)
			root = uint64(rec.Root)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		rotAt(t, path, node.UnitID(root), 512, []byte{0xFF, 0xFF, 0xFF, 0xFF})
		db, err := Open(path, Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		err = db.View(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			_, _, err = tr.Get([]byte("k00000"))
			return err
		})
		both(t, "a read through a rotten root", err, ErrDigest)
		rep, err := db.Scrub()
		if err != nil || len(rep.Faults) == 0 {
			t.Fatalf("scrub over the rotten root: %v, %d faults", err, len(rep.Faults))
		}
		both(t, "the scrub's fault", rep.Faults[0].Err, ErrDigest)
		_, err = db.SweepLeaked()
		both(t, "the sweep refused on the rotten root", err, ErrDigest)
	})
	t.Run("extent-run", func(t *testing.T) {
		// A follower of an overflow run carries no page digest of its
		// own: the run digest is its net, and its verdict is the
		// medium's — on the read and on the scrub alike.
		db, path := openTemp(t, Options{})
		if err := db.Update(func(tx *Tx) error {
			tr, err := tx.CreateTree("t", TreeConfig{})
			if err != nil {
				return err
			}
			return tr.Put([]byte("big"), bytes.Repeat([]byte{0xd7}, 2*4096+33))
		}); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		rotOverflowFollower(t, path, 0xd7)
		db, err := Open(path, Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		err = db.View(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			_, _, err = tr.Get([]byte("big"))
			return err
		})
		both(t, "a read through a rotten extent run", err, ErrDigest)
		rep, err := db.Scrub()
		if err != nil || len(rep.Faults) != 1 {
			t.Fatalf("scrub over the rotten run: %v, %d faults", err, len(rep.Faults))
		}
		both(t, "the scrub's fault on the run", rep.Faults[0].Err, ErrDigest)
	})
	t.Run("scrub-structure-without-checksums", func(t *testing.T) {
		// Without digests nothing is the medium's to report; a run
		// whose head is not an overflow head is the structure's, and
		// the scrub's fault says so.
		db, path := openTemp(t, Options{NoChecksums: true})
		if err := db.Update(func(tx *Tx) error {
			tr, err := tx.CreateTree("t", TreeConfig{})
			if err != nil {
				return err
			}
			return tr.Put([]byte("big"), bytes.Repeat([]byte{0xd7}, 2*4096+33))
		}); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		stomped := false
		for off := 2 * 4096; off < len(raw); off += 4096 {
			if raw[off] == node.PageOverflowHead {
				raw[off] = 0x7f
				stomped = true
			}
		}
		if !stomped {
			t.Fatal("no overflow head found to corrupt")
		}
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		db, err = Open(path, Options{NoChecksums: true})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		rep, err := db.Scrub()
		if err != nil || len(rep.Faults) == 0 {
			t.Fatalf("scrub over the stomped head: %v, %d faults", err, len(rep.Faults))
		}
		both(t, "the scrub's fault on a run with no overflow head", rep.Faults[0].Err, ErrStructure)
	})
	for _, arm := range []struct {
		name string
		rot  func(t *testing.T, path string, raw []byte)
	}{
		{"scrub-length-without-checksums", func(t *testing.T, path string, raw []byte) {
			// The head's stored length: the run no longer spans the
			// pages the entry implies.
			for off := 2 * 4096; off < len(raw); off += 4096 {
				if raw[off] == node.PageOverflowHead {
					binary.LittleEndian.PutUint64(raw[off+node.ExtentLenOff:], 1<<30)
					return
				}
			}
			t.Fatal("no overflow head found")
		}},
		{"scrub-unreadable-without-checksums", func(t *testing.T, path string, raw []byte) {
			// The leaf entry's extent length, sent past every frame the
			// store has: the run the entry names cannot be read at all.
			var want [8]byte
			binary.LittleEndian.PutUint64(want[:], 2*4096+33)
			for off := 2 * 4096; off < len(raw); off += 4096 {
				if node.TypeOf(raw[off:off+4096]) != node.PageLeafInterleaved {
					continue
				}
				if i := bytes.Index(raw[off:off+4096], want[:]); i >= 0 {
					binary.LittleEndian.PutUint64(raw[off+i:], 1<<40)
					return
				}
			}
			t.Fatal("no leaf entry carries the extent's length")
		}},
	} {
		t.Run(arm.name, func(t *testing.T) {
			db, path := openTemp(t, Options{NoChecksums: true})
			if err := db.Update(func(tx *Tx) error {
				tr, err := tx.CreateTree("t", TreeConfig{})
				if err != nil {
					return err
				}
				return tr.Put([]byte("big"), bytes.Repeat([]byte{0xd7}, 2*4096+33))
			}); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			arm.rot(t, path, raw)
			if err := os.WriteFile(path, raw, 0o644); err != nil {
				t.Fatal(err)
			}
			db, err = Open(path, Options{NoChecksums: true})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			rep, err := db.Scrub()
			if err != nil || len(rep.Faults) == 0 {
				t.Fatalf("scrub: %v, %d faults", err, len(rep.Faults))
			}
			both(t, "the scrub's fault", rep.Faults[0].Err, ErrStructure)
		})
	}
	t.Run("open-rotten-registry", func(t *testing.T) {
		db, path := openTemp(t, Options{})
		if err := db.Update(func(tx *Tx) error {
			_, err := tx.CreateTree("t", TreeConfig{})
			return err
		}); err != nil {
			t.Fatal(err)
		}
		root := db.committed.Load().Root()
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		rotAt(t, path, root, 512, []byte{0xFF, 0xFF})
		db2, err := Open(path, Options{})
		if err == nil {
			db2.Close()
			t.Fatal("the open accepted a rotten registry")
		}
		both(t, "an open over a rotten registry", err, ErrDigest)
	})
	for _, size := range []int{8192, 3 * 4096} {
		t.Run(fmt.Sprintf("open-no-store-%d", size), func(t *testing.T) {
			// A file that was never a store, at and past the meta
			// region's size: the structure's either way — size is no
			// evidence of a store without the magic.
			path := filepath.Join(t.TempDir(), "garbage")
			if err := os.WriteFile(path, bytes.Repeat([]byte{0xFF}, size), 0o644); err != nil {
				t.Fatal(err)
			}
			db, err := Open(path, Options{})
			if err == nil {
				db.Close()
				t.Fatal("the open accepted a file that is no store")
			}
			both(t, "an open of a file that is no store", err, ErrStructure)
		})
	}
	t.Run("malformed-record", func(t *testing.T) {
		db, _ := openTemp(t, Options{})
		defer db.Close()
		if err := db.Update(func(tx *Tx) error {
			bad := plantedRecord()
			bad.Policy = tree.PolicyFence // a policy on a plain branch: undecodable
			return tx.reg.Put([]byte("bad"), tree.EncodeRegRecord(bad))
		}); err != nil {
			t.Fatal(err)
		}
		err := db.View(func(tx *Tx) error { _, err := tx.Tree("bad"); return err })
		both(t, "a record the engine cannot decode", err, ErrStructure)
		rep, err := db.Scrub()
		if err != nil || len(rep.Faults) != 1 {
			t.Fatalf("scrub over the malformed record: %v, %d faults", err, len(rep.Faults))
		}
		both(t, "the scrub's fault on it", rep.Faults[0].Err, ErrStructure)
	})
}

// TestOpenCreatesOverAnEmptyFile pins the empty-file rule of
// REQ-core-corruption-verdict at the public surface: a 0-byte file —
// the residue of a creation refused or torn before its first write —
// is a store not yet created, which the open creates and the next
// open recovers; the malformed verdict begins at the first byte.
func TestOpenCreatesOverAnEmptyFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "empty")
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	db, err := Open(path, Options{})
	if err != nil {
		t.Fatalf("the open judged an empty file: %v", err)
	}
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, Options{})
	if err != nil {
		t.Fatalf("the reopen of the store created over the empty file: %v", err)
	}
	defer db.Close()
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		v, ok, err := tr.Get([]byte("k"))
		if err != nil || !ok || string(v) != "v" {
			return fmt.Errorf("get after reopen = %q, %v, %v", v, ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// verdictIs asserts err carries ErrCorrupt and the given kind.
func verdictIs(t *testing.T, what string, err error, kind error) {
	t.Helper()
	if !errors.Is(err, ErrCorrupt) || !errors.Is(err, kind) {
		t.Fatalf("%s = %v, want ErrCorrupt carrying %v", what, err, kind)
	}
}

// TestReadsOverAPageRottedAfterOpenAreAVerdict pins the reader's
// answer to rot after verification (REQ-core-corruption-verdict): a
// page verified once this open whose header rots afterwards — the
// restart count past the content, the rot first observed to crash a
// reader — is decoded by the next read as the structure's verdict,
// ErrCorrupt with ErrStructure beneath it, never a panic. Both the
// registry's own leaf and a tree's leaf.
func TestReadsOverAPageRottedAfterOpenAreAVerdict(t *testing.T) {
	regLeaf, _ := tree.RegistryLayouts()
	t.Run("registry-leaf", func(t *testing.T) {
		db, path := openTemp(t, Options{})
		defer db.Close()
		seedWideRegistry(t, db, 900)
		leaves := registryLeaves(t, db)
		if len(leaves) < 3 {
			t.Fatalf("fixture: the registry spans %d leaves, want at least 3", len(leaves))
		}
		var name string
		if err := db.View(func(tx *Tx) error {
			cfg := tree.RegistryConfig(db.p.UnitSize(), db.p.Checksums())
			var kb []byte
			return regLeaf.DecodeAll(&cfg, tx.r.Run(leaves[1], 1), &kb, func(k, _ []byte, _ *node.KeyExtentRef, _ *node.ExtentRef) {
				if name == "" {
					name = string(k)
				}
			})
		}); err != nil {
			t.Fatal(err)
		}
		// The leaf is verified: the read above went through the cache.
		rotAt(t, path, leaves[1], 4, []byte{0xFF, 0xFF})
		err := db.View(func(tx *Tx) error { _, err := tx.Tree(name); return err })
		verdictIs(t, "a tree looked up through a registry leaf rotted after its verification", err, ErrStructure)
	})
	t.Run("tree-leaf", func(t *testing.T) {
		db, path := openTemp(t, Options{})
		defer db.Close()
		var root uint64
		if err := db.Update(func(tx *Tx) error {
			tr, err := tx.CreateTree("t", TreeConfig{})
			if err != nil {
				return err
			}
			return tr.Put([]byte("k"), []byte("v"))
		}); err != nil {
			t.Fatal(err)
		}
		if err := db.View(func(tx *Tx) error {
			raw, ok, err := tx.reg.Get([]byte("t"))
			if err != nil || !ok {
				return fmt.Errorf("registry read: %v %v", ok, err)
			}
			rec, err := tree.DecodeRegRecord(raw)
			root = uint64(rec.Root)
			if err != nil {
				return err
			}
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			_, _, err = tr.Get([]byte("k")) // the leaf verified and cached
			return err
		}); err != nil {
			t.Fatal(err)
		}
		rotAt(t, path, node.UnitID(root), 4, []byte{0xFF, 0xFF})
		err := db.View(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			_, _, err = tr.Get([]byte("k"))
			return err
		})
		verdictIs(t, "a get through a leaf rotted after its verification", err, ErrStructure)
	})
}

// TestWritesOverAPageRottedAfterOpenAreAVerdict pins the writer's
// answer to rot after verification: a leaf verified this open whose
// data end rots past the content afterwards — the readers still
// parse it, and the delete's shift once copied past the page on it —
// is refused when a batch takes its copy: ErrCorrupt carrying
// ErrStructure, naming the committed page, the update refused, never
// a panic in the splice; the store stays usable for the next batch.
func TestWritesOverAPageRottedAfterOpenAreAVerdict(t *testing.T) {
	db, path := openTemp(t, Options{})
	defer db.Close()
	var root uint64
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *Tx) error {
		raw, ok, err := tx.reg.Get([]byte("t"))
		if err != nil || !ok {
			return fmt.Errorf("registry read: %v %v", ok, err)
		}
		rec, err := tree.DecodeRegRecord(raw)
		root = uint64(rec.Root)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	// The leaf's data end rotted past the page: the readers parse it
	// (the entries are intact), the writer's copy is refused.
	rotAt(t, path, node.UnitID(root), 6, []byte{0xFF, 0xFF})
	err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		_, err = tr.Delete([]byte("k"))
		return err
	})
	verdictIs(t, "a delete through a leaf rotted after its verification", err, ErrStructure)
	if !strings.Contains(err.Error(), fmt.Sprintf("page %d:", root)) {
		t.Fatalf("the verdict does not name the committed page %d: %v", root, err)
	}
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("u", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatalf("the batch after the refused one: %v", err)
	}
}

// TestRetirementRefusesAReferenceLongerThanItsHead pins the
// retirement's cross-check over the real pager: a value extent's
// reference rotted after its verification to a longer run — still
// readable, into the next extent's pages — is refused by the head's
// stored length when a delete would retire it, the batch refused,
// the neighbouring extent untouched. (The memory pager of the tree
// tests refuses a run crossing its allocation and cannot reach this
// check.)
func TestRetirementRefusesAReferenceLongerThanItsHead(t *testing.T) {
	db, path := openTemp(t, Options{})
	defer db.Close()
	big := bytes.Repeat([]byte{'v'}, 6000)
	big2 := bytes.Repeat([]byte{'w'}, 6000)
	var root uint64
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		for _, kv := range []struct{ k, v []byte }{{[]byte("a"), []byte("x")}, {[]byte("k"), big}, {[]byte("k2"), big2}} {
			if err := tr.Put(kv.k, kv.v); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *Tx) error {
		raw, ok, err := tx.reg.Get([]byte("t"))
		if err != nil || !ok {
			return fmt.Errorf("registry read: %v %v", ok, err)
		}
		rec, err := tree.DecodeRegRecord(raw)
		root = uint64(rec.Root)
		if err != nil {
			return err
		}
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		_, _, err = tr.Get([]byte("k")) // the leaf verified and cached
		return err
	}); err != nil {
		t.Fatal(err)
	}
	// The first reference's Len field: the first 8-byte 6000 on the
	// leaf (the references are the only 8-byte lengths there).
	page := make([]byte, 4096)
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.ReadAt(page, int64(root)*4096); err != nil {
		t.Fatal(err)
	}
	f.Close()
	var lenBytes [8]byte
	binary.LittleEndian.PutUint64(lenBytes[:], 6000)
	at := bytes.Index(page, lenBytes[:])
	if at < 8 {
		t.Fatal("fixture: the reference's length was not found on the leaf")
	}
	binary.LittleEndian.PutUint64(lenBytes[:], 12000)
	rotAt(t, path, node.UnitID(root), at, lenBytes[:])
	err = db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		_, err = tr.Delete([]byte("k"))
		return err
	})
	if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "the retiring reference says 12000") {
		t.Fatalf("a delete retiring a reference longer than its head = %v, want ErrCorrupt from the head's disagreement", err)
	}
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		v, ok, err := tr.Get([]byte("k2"))
		if err != nil || !ok || !bytes.Equal(v, big2) {
			return fmt.Errorf("the neighbouring extent after the refused retirement: ok %v err %v", ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
