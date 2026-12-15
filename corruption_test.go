package pando

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/tree"
	"github.com/zeebo/xxh3"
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
		if err := db.Update(context.Background(), func(tx *Tx) error {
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
			raw, ok, err := tx.reg().Get([]byte("t"))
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
		db, err := openOrCreate(path, Options{})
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
		rep, err := db.Scrub(context.Background())
		both(t, "scrub over the rotten root", err, ErrDigest)
		if len(rep.Faults) == 0 {
			t.Fatalf("scrub over the rotten root: %v, 0 faults", err)
		}
		both(t, "the scrub's fault", rep.Faults[0].Err, ErrDigest)
		_, err = db.SweepLeaked(context.Background())
		both(t, "the sweep refused on the rotten root", err, ErrDigest)
	})
	t.Run("extent-run", func(t *testing.T) {
		// A follower of an overflow run carries no page digest of its
		// own: the run digest is its net, and its verdict is the
		// medium's — on the read and on the scrub alike.
		db, path := openTemp(t, Options{})
		if err := db.Update(context.Background(), func(tx *Tx) error {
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
		db, err := openOrCreate(path, Options{})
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
		rep, err := db.Scrub(context.Background())
		both(t, "scrub over the rotten run", err, ErrDigest)
		if len(rep.Faults) != 1 {
			t.Fatalf("scrub over the rotten run: %v, %d faults", err, len(rep.Faults))
		}
		both(t, "the scrub's fault on the run", rep.Faults[0].Err, ErrDigest)
	})
	t.Run("scrub-structure-without-checksums", func(t *testing.T) {
		// Without digests nothing is the medium's to report; a run
		// whose head is not an overflow head is the structure's, and
		// the scrub's fault says so.
		db, path := openTemp(t, Options{NoChecksums: true})
		if err := db.Update(context.Background(), func(tx *Tx) error {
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
		db, err = openOrCreate(path, Options{NoChecksums: true})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		rep, err := db.Scrub(context.Background())
		both(t, "scrub over the stomped head", err, ErrStructure)
		if len(rep.Faults) == 0 {
			t.Fatalf("scrub over the stomped head: %v, 0 faults", err)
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
			if err := db.Update(context.Background(), func(tx *Tx) error {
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
			db, err = openOrCreate(path, Options{NoChecksums: true})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			rep, err := db.Scrub(context.Background())
			both(t, "scrub", err, ErrStructure)
			if len(rep.Faults) == 0 {
				t.Fatalf("scrub: %v, 0 faults", err)
			}
			both(t, "the scrub's fault", rep.Faults[0].Err, ErrStructure)
		})
	}
	t.Run("open-rotten-registry", func(t *testing.T) {
		db, path := openTemp(t, Options{})
		if err := db.Update(context.Background(), func(tx *Tx) error {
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
		db2, err := openOrCreate(path, Options{})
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
			db, err := openOrCreate(path, Options{})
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
		if err := db.Update(context.Background(), func(tx *Tx) error {
			bad := plantedRecord()
			bad.Policy = tree.PolicyFence // a policy on a plain branch: undecodable
			return tx.reg().Put([]byte("bad"), tree.EncodeRegRecord(bad))
		}); err != nil {
			t.Fatal(err)
		}
		err := db.View(func(tx *Tx) error { _, err := tx.Tree("bad"); return err })
		both(t, "a record the engine cannot decode", err, ErrStructure)
		rep, err := db.Scrub(context.Background())
		both(t, "scrub over the malformed record", err, ErrStructure)
		if len(rep.Faults) != 1 {
			t.Fatalf("scrub over the malformed record: %v, %d faults", err, len(rep.Faults))
		}
		both(t, "the scrub's fault on it", rep.Faults[0].Err, ErrStructure)
	})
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
			cfg := tree.RegistryConfig(db.p.Checksums(), db.p.Encrypted())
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
		// Clear the resolved-entry catalog so tx.Tree reads through the rotted registry leaf.
		db.cat.Store(nil)
		rotAt(t, path, leaves[1], 4, []byte{0xFF, 0xFF})
		err := db.View(func(tx *Tx) error { _, err := tx.Tree(name); return err })
		verdictIs(t, "a tree looked up through a registry leaf rotted after its verification", err, ErrStructure)
	})
	t.Run("tree-leaf", func(t *testing.T) {
		db, path := openTemp(t, Options{})
		defer db.Close()
		var root uint64
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.CreateTree("t", TreeConfig{})
			if err != nil {
				return err
			}
			return tr.Put([]byte("k"), []byte("v"))
		}); err != nil {
			t.Fatal(err)
		}
		if err := db.View(func(tx *Tx) error {
			raw, ok, err := tx.reg().Get([]byte("t"))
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
// is refused when a batch takes its copy, naming the committed page,
// the update refused, never a panic in the splice; the store stays
// usable for the next batch. On a checksummed store the copy's digest
// answers first (ErrDigest); without checksums the copy's structure
// does (ErrStructure).
func TestWritesOverAPageRottedAfterOpenAreAVerdict(t *testing.T) {
	for _, arm := range []struct {
		name  string
		opt   Options
		kind  error
		named string
	}{
		{"checksummed", Options{}, ErrDigest, "frame %d"},
		{"no-checksums", Options{NoChecksums: true}, ErrStructure, "page %d:"},
	} {
		t.Run(arm.name, func(t *testing.T) { writesOverARottedLeaf(t, arm.opt, arm.kind, arm.named) })
	}
}

func writesOverARottedLeaf(t *testing.T, opt Options, kind error, named string) {
	db, path := openTemp(t, opt)
	defer db.Close()
	var root uint64
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *Tx) error {
		raw, ok, err := tx.reg().Get([]byte("t"))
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
	err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		_, err = tr.Delete([]byte("k"))
		return err
	})
	verdictIs(t, "a delete through a leaf rotted after its verification", err, kind)
	if !strings.Contains(err.Error(), fmt.Sprintf(named, root)) {
		t.Fatalf("the verdict does not name the committed page %d: %v", root, err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
// retirement's answer, over the real pager, to a value extent's
// reference rotted after its verification to a longer run — still
// readable, into the next extent's pages: when a delete would retire
// it the batch is refused and the neighbouring extent is untouched.
// On a checksummed store the shadow's judged digest refuses the leaf
// (ErrDigest); without checksums the head's stored length disagrees
// with the reference. (The memory pager of the tree tests refuses a
// run crossing its allocation and cannot reach either.)
func TestRetirementRefusesAReferenceLongerThanItsHead(t *testing.T) {
	for _, arm := range []struct {
		name string
		opt  Options
		want string
	}{
		{"checksummed", Options{}, "stored digest mismatch"},
		{"no-checksums", Options{NoChecksums: true}, "the retiring reference says 12000"},
	} {
		t.Run(arm.name, func(t *testing.T) { retireALongerReference(t, arm.opt, arm.want) })
	}
}

// longerReferenceFixture makes tree t with two extent values and rots
// the first value's reference on the leaf to twice its length — a
// reference its run's head disagrees with — returning the leaf's root
// and the second value, which must survive every refused retirement.
func longerReferenceFixture(t *testing.T, db *DB, path string) (root uint64, big2 []byte) {
	t.Helper()
	big := bytes.Repeat([]byte{'v'}, 6000)
	big2 = bytes.Repeat([]byte{'w'}, 6000)
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
		raw, ok, err := tx.reg().Get([]byte("t"))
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
	return root, big2
}

func retireALongerReference(t *testing.T, opt Options, want string) {
	db, path := openTemp(t, opt)
	defer db.Close()
	_, big2 := longerReferenceFixture(t, db, path)
	err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		_, err = tr.Delete([]byte("k"))
		return err
	})
	if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), want) {
		t.Fatalf("a delete retiring a reference longer than its head = %v, want ErrCorrupt carrying %q", err, want)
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

// branchRoot returns the root of tree name, which the fixture made a
// branch by putting keys enough to split the leaf, verified and
// cached by a read.
func branchRoot(t *testing.T, db *DB, name string, keys int) uint64 {
	t.Helper()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree(name, TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < keys; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("%s-%06d", name, i)), bytes.Repeat([]byte{'v'}, 100)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var root uint64
	if err := db.View(func(tx *Tx) error {
		raw, ok, err := tx.reg().Get([]byte(name))
		if err != nil || !ok {
			return fmt.Errorf("registry read: %v %v", ok, err)
		}
		rec, err := tree.DecodeRegRecord(raw)
		if err != nil {
			return err
		}
		root = uint64(rec.Root)
		if node.TypeOf(tx.r.Run(rec.Root, 1)) == (node.LeafInterleaved{}).Type() {
			return fmt.Errorf("fixture: the root of %s is a leaf", name)
		}
		tr, err := tx.Tree(name)
		if err != nil {
			return err
		}
		_, _, err = tr.Get([]byte(fmt.Sprintf("%s-000000", name))) // the root verified and cached
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return root
}

// TestRetiringWalksJudgeAFrameRottedAfterOpen pins the judged walks
// (REQ-reclaim-drop-tree, REQ-maint-compact, REQ-core-corruption-
// verdict): a branch verified this open whose bytes rot afterwards —
// any byte, a child pointer among them — is judged again before a
// drop retires by it, a relocation follows it or a write shadows it,
// and refused as ErrCorrupt carrying ErrDigest; the operation is
// refused, the neighbouring tree intact.
func TestRetiringWalksJudgeAFrameRottedAfterOpen(t *testing.T) {
	update := func(op func(tx *Tx) error) func(db *DB) error {
		return func(db *DB) error { return db.Update(context.Background(), op) }
	}
	for _, arm := range []struct {
		name string
		run  func(db *DB) error
	}{
		{"drop", update(func(tx *Tx) error { return tx.DropTree("a") })},
		{"put", update(func(tx *Tx) error {
			tr, err := tx.Tree("a")
			if err != nil {
				return err
			}
			return tr.Put([]byte("a-000001"), []byte("w"))
		})},
		{"delete-range", update(func(tx *Tx) error {
			tr, err := tx.Tree("a")
			if err != nil {
				return err
			}
			return tr.DeleteRange([]byte("a-000100"), []byte("a-000900"))
		})},
		{"compact", func(db *DB) error { _, err := db.CompactStep(context.Background(), 64); return err }},
	} {
		t.Run(arm.name, func(t *testing.T) {
			db, path := openTemp(t, Options{})
			defer db.Close()
			// b first: its pages sit below a's, which end at the file's
			// tail — where a compaction step relocates from.
			// c's pages, dropped once a sits at the file's tail, are the
			// space below b and a that a compaction step relocates a's
			// tail into — repointing a's root through its shadow.
			branchRoot(t, db, "c", 3000)
			bRoot := node.UnitID(branchRoot(t, db, "b", 3000))
			root := node.UnitID(branchRoot(t, db, "a", 3000))
			if err := db.Update(context.Background(), func(tx *Tx) error { return tx.DropTree("c") }); err != nil {
				t.Fatal(err)
			}
			// The root branch's first child pointer rotted after its
			// verification to b's root: the cached verdict would serve
			// the frame as sound, and the walk would retire or rewrite
			// b's root as a's.
			var c0 node.UnitID
			if err := db.View(func(tx *Tx) error {
				raw, _, err := tx.reg().Get([]byte("a"))
				if err != nil {
					return err
				}
				rec, err := tree.DecodeRegRecord(raw)
				if err != nil {
					return err
				}
				c0 = node.BranchPlain{}.Ptr0(ptrTo(db.nodeConfig(rec)), tx.r.Run(root, 1))
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			rotPointer(t, db, path, root, c0, bRoot)
			err := arm.run(db)
			verdictIs(t, arm.name+" through a branch whose child pointer rotted after its verification", err, ErrDigest)
			if err := db.View(func(tx *Tx) error {
				tr, err := tx.Tree("b")
				if err != nil {
					return err
				}
				v, ok, err := tr.Get([]byte("b-002999"))
				if err != nil || !ok || len(v) != 100 {
					return fmt.Errorf("the neighbouring tree after the refused %s: ok %v err %v", arm.name, ok, err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// chainOf builds tree name as a buffered-branch tree with a sidecar
// chain of at least want pages under its root — keys put in small
// committed batches until the chain is there — and returns the chain,
// newest-first. Every page is cached as verified by its commit.
func chainOf(t *testing.T, db *DB, name string, want int) []node.UnitID {
	t.Helper()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		_, err := tx.CreateTree(name, TreeConfig{Branch: BranchBuffered, BufferFence: true, SidecarDepth: 2})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	next := 0
	for batch := 0; batch < 500; batch++ {
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree(name)
			if err != nil {
				return err
			}
			for i := 0; i < 20; i++ {
				if err := tr.Put([]byte(fmt.Sprintf("%s-%06d", name, next)), bytes.Repeat([]byte{'v'}, 100)); err != nil {
					return err
				}
				next++
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		var chain []node.UnitID
		if err := db.View(func(tx *Tx) error {
			raw, ok, err := tx.reg().Get([]byte(name))
			if err != nil || !ok {
				return fmt.Errorf("registry read: %v %v", ok, err)
			}
			rec, err := tree.DecodeRegRecord(raw)
			if err != nil {
				return err
			}
			cfg := db.nodeConfig(rec)
			page := tx.r.Run(rec.Root, 1)
			if node.TypeOf(page) != (node.BranchBuffered{}).Type() {
				return nil
			}
			sid, has, err := node.BranchBuffered{}.Sidecar(&cfg, page)
			if err != nil {
				return err
			}
			for ; has; has = sid != 0 {
				chain = append(chain, sid)
				sid = node.SidecarNext(tx.r.Run(sid, 1))
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if len(chain) >= want {
			return chain
		}
	}
	t.Fatalf("fixture: no sidecar chain of %d pages under %s after %d keys", want, name, next)
	return nil
}

// TestRetiringWalksJudgeAChainPageRottedAfterOpen pins the judged
// walks over a buffered branch's sidecar chain: a chain page verified
// this open whose bytes rot afterwards is judged again before a
// spill shadows it, a drain's disposal or a range delete retires by
// its link, a drop retires it or a relocation follows it — refused as
// ErrCorrupt carrying ErrDigest, the operation refused, the
// neighbouring tree intact.
func TestRetiringWalksJudgeAChainPageRottedAfterOpen(t *testing.T) {
	update := func(op func(tx *Tx) error) func(db *DB) error {
		return func(db *DB) error {
			return db.Update(context.Background(), op)
		}
	}

	// putUntil appends fresh keys until the buffer's next spill or
	// drain touches the chain: the first error is the operation's.
	putUntil := update(func(tx *Tx) error {
		tr, err := tx.Tree("a")
		if err != nil {
			return err
		}
		for i := 0; i < 5000; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("z-%06d", i)), bytes.Repeat([]byte{'w'}, 100)); err != nil {
				return err
			}
		}
		return nil
	})
	for _, arm := range []struct {
		name   string
		pages  int // chain length the fixture builds
		rotted int // the chain page rotted, newest-first
		run    func(db *DB) error
	}{
		{"spill", 1, 0, putUntil},
		{"drain", 2, 1, putUntil},
		{"delete-range", 1, 0, update(func(tx *Tx) error {
			tr, err := tx.Tree("a")
			if err != nil {
				return err
			}
			return tr.DeleteRange([]byte("a-000010"), []byte("a-000090"))
		})},
		{"drop", 1, 0, update(func(tx *Tx) error { return tx.DropTree("a") })},
		{"compact", 1, 0, func(db *DB) error { _, err := db.CompactStep(context.Background(), 64); return err }},
	} {
		t.Run(arm.name, func(t *testing.T) {
			db, path := openTemp(t, Options{})
			defer db.Close()
			// c's pages, dropped once a sits at the file's tail, are the
			// space a compaction step relocates a's tail into.
			branchRoot(t, db, "c", 3000)
			bChain := chainOf(t, db, "b", 1)
			chain := chainOf(t, db, "a", arm.pages)
			if err := db.Update(context.Background(), func(tx *Tx) error { return tx.DropTree("c") }); err != nil {
				t.Fatal(err)
			}
			// The chain page's link rotted after the page's verification
			// to b's sidecar: the cached verdict would serve the frame
			// as sound, and a walk retiring by the link would retire
			// b's page. (The link sits directly after the fixed header,
			// REQ-format-buffer-sidecar.)
			var link [8]byte
			binary.LittleEndian.PutUint64(link[:], uint64(bChain[0]))
			rotAt(t, path, chain[arm.rotted], 12, link[:])
			if err := db.View(func(tx *Tx) error {
				if got := node.SidecarNext(tx.r.Run(chain[arm.rotted], 1)); got != bChain[0] {
					return fmt.Errorf("fixture: the rotted link reads %d, want %d", got, bChain[0])
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			err := arm.run(db)
			verdictIs(t, arm.name+" through a chain page rotted after its verification", err, ErrDigest)
			if err := db.View(func(tx *Tx) error {
				tr, err := tx.Tree("b")
				if err != nil {
					return err
				}
				v, ok, err := tr.Get([]byte("b-000000"))
				if err != nil || !ok || len(v) != 100 {
					return fmt.Errorf("the neighbouring tree after the refused %s: ok %v err %v", arm.name, ok, err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// ptrTo is &v for a value in an expression.
func ptrTo[T any](v T) *T { return &v }

// treeRoot returns the committed root of tree name.
func treeRoot(t *testing.T, db *DB, name string) node.UnitID {
	t.Helper()
	var root node.UnitID
	if err := db.View(func(tx *Tx) error {
		raw, ok, err := tx.reg().Get([]byte(name))
		if err != nil || !ok {
			return fmt.Errorf("registry read: %v %v", ok, err)
		}
		rec, err := tree.DecodeRegRecord(raw)
		root = rec.Root
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return root
}

// rotPointer rots the 8-byte little-endian page id `from` on page id
// to name `to` — a child pointer or a chain link rotted to another
// tree's live page, the harm the judged walks refuse — and asserts
// the mapping shows the rot.
func rotPointer(t *testing.T, db *DB, path string, id node.UnitID, from, to node.UnitID) {
	t.Helper()
	var at int
	if err := db.View(func(tx *Tx) error {
		var want [8]byte
		binary.LittleEndian.PutUint64(want[:], uint64(from))
		at = bytes.Index(tx.r.Run(id, 1), want[:])
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if at < 0 {
		t.Fatalf("fixture: page %d holds no pointer to %d", id, from)
	}
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], uint64(to))
	rotAt(t, path, id, at, b[:])
}

// TestJudgedWalksOverTreesOfDifferentGeometry pins the judged
// copies' scratch across the trees one transaction walks: a drop of
// a single-unit tree followed by a drop of a four-unit tree, and a
// compaction step over both, run over one reused handle — the
// scratch grows to the larger node, never slices past its capacity.
func TestJudgedWalksOverTreesOfDifferentGeometry(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	for _, tr := range []struct {
		name string
		exp  uint8
	}{{"small", 0}, {"big", 2}} {
		if err := db.Update(context.Background(), func(tx *Tx) error {
			h, err := tx.CreateTree(tr.name, TreeConfig{NodeSize: NodeSize(tr.exp)})
			if err != nil {
				return err
			}
			for i := 0; i < 3000; i++ {
				if err := h.Put([]byte(fmt.Sprintf("%s-%06d", tr.name, i)), bytes.Repeat([]byte{'v'}, 100)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.CompactStep(context.Background(), 256); err != nil {
		t.Fatalf("a compaction step over both geometries: %v", err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		if err := tx.DropTree("small"); err != nil {
			return err
		}
		return tx.DropTree("big")
	}); err != nil {
		t.Fatalf("a drop of both geometries in one transaction: %v", err)
	}
}

// TestRangeDeleteRootCollapseJudgesThePromotedPage pins the range
// delete's root collapse (REQ-reclaim-range-delete,
// REQ-core-corruption-verdict): the zero-separator pass-through it
// retires and whose pointer it adopts as the root is judged first —
// a pointer rotted after the page's verification to another tree's
// root is refused as ErrCorrupt carrying ErrDigest, the tree's root
// unchanged, the other tree intact; unjudged, the tree would adopt
// the other tree's root and retire it with its next write.
func TestRangeDeleteRootCollapseJudgesThePromotedPage(t *testing.T) {
	db, path := openTemp(t, Options{})
	defer db.Close()
	bRoot := node.UnitID(branchRoot(t, db, "b", 3000))
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("a", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 40000; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("a-%06d", i)), bytes.Repeat([]byte{'v'}, 100)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var cfg node.Config
	if err := db.View(func(tx *Tx) error {
		raw, _, err := tx.reg().Get([]byte("a"))
		if err != nil {
			return err
		}
		rec, err := tree.DecodeRegRecord(raw)
		if err != nil {
			return err
		}
		cfg = db.nodeConfig(rec)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	plain := node.BranchPlain{}
	// sep0 returns a branch's first separator and first child; the
	// page must be a branch.
	sep0 := func(id node.UnitID) (key []byte, child node.UnitID) {
		if err := db.View(func(tx *Tx) error {
			page := tx.r.Run(id, 1)
			if node.TypeOf(page) != plain.Type() {
				return fmt.Errorf("fixture: page %d is not a plain branch", id)
			}
			var kb []byte
			s, err := plain.SepAt(&cfg, page, 0, &kb)
			if err != nil {
				return err
			}
			key, child = bytes.Clone(s.Key), plain.Ptr0(&cfg, page)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return key, child
	}
	rootSep0, c1 := sep0(treeRoot(t, db, "a"))
	c1Sep0, _ := sep0(c1) // c1 is a branch: the tree is three levels deep
	// C1 loses every child but its first: a committed zero-separator
	// pass-through below the root.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("a")
		if err != nil {
			return err
		}
		return tr.DeleteRange(c1Sep0, rootSep0)
	}); err != nil {
		t.Fatal(err)
	}
	root := treeRoot(t, db, "a")
	rootSep0, c1 = sep0(root)
	var c1Child node.UnitID
	if err := db.View(func(tx *Tx) error {
		page := tx.r.Run(c1, 1)
		if node.TypeOf(page) != plain.Type() || node.Count(page) != 0 {
			return fmt.Errorf("fixture: page %d is not a zero-separator branch", c1)
		}
		c1Child = plain.Ptr0(&cfg, page)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// The pass-through's one pointer rotted to b's root after its
	// verification (its commit cached it as verified).
	rotPointer(t, db, path, c1, c1Child, bRoot)
	// Everything from the root's second child on goes: the root
	// collapses onto the pass-through, and the pass-through's pointer
	// would become the tree's root.
	err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("a")
		if err != nil {
			return err
		}
		return tr.DeleteRange(rootSep0, nil)
	})
	verdictIs(t, "a root collapse onto a pass-through rotted after its verification", err, ErrDigest)
	if got := treeRoot(t, db, "a"); got != root {
		t.Fatalf("the refused collapse moved a's root %d -> %d", root, got)
	}
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("b")
		if err != nil {
			return err
		}
		v, ok, err := tr.Get([]byte("b-002999"))
		if err != nil || !ok || len(v) != 100 {
			return fmt.Errorf("the neighbouring tree after the refused collapse: ok %v err %v", ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestScrubContinuesPastAMalformedBranch pins the scrub's report over
// a branch the digest accepts whose structure refuses to parse — its
// child count rotted past its table (a store without checksums: no
// digest to fail first): the fault is recorded against that branch
// and the scrub goes on to the branch's siblings, so a leaf rotted
// under a later branch is surfaced too (REQ-maint-scrub: every
// mismatch). The sweep, with no such route, refuses as a whole.
func TestScrubContinuesPastAMalformedBranch(t *testing.T) {
	db, path := openTemp(t, Options{NoChecksums: true})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("a", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 40000; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("a-%06d", i)), bytes.Repeat([]byte{'v'}, 100)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var cfg node.Config
	if err := db.View(func(tx *Tx) error {
		raw, _, err := tx.reg().Get([]byte("a"))
		if err != nil {
			return err
		}
		rec, err := tree.DecodeRegRecord(raw)
		if err != nil {
			return err
		}
		cfg = db.nodeConfig(rec)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	plain := node.BranchPlain{}
	root := treeRoot(t, db, "a")
	// b1 is the root's first child, b2 its second — both branches
	// (the tree is three levels deep) — and leaf is b2's first child.
	var b1, b2, leaf node.UnitID
	if err := db.View(func(tx *Tx) error {
		page := tx.r.Run(root, 1)
		if node.TypeOf(page) != plain.Type() || node.Count(page) < 1 {
			return fmt.Errorf("fixture: the root is not a branch with two children")
		}
		var kb []byte
		s, err := plain.SepAt(&cfg, page, 0, &kb)
		if err != nil {
			return err
		}
		b1, b2 = plain.Ptr0(&cfg, page), s.Ptr
		if node.TypeOf(tx.r.Run(b1, 1)) != plain.Type() || node.TypeOf(tx.r.Run(b2, 1)) != plain.Type() {
			return fmt.Errorf("fixture: the root's children are not branches")
		}
		leaf = plain.Ptr0(&cfg, tx.r.Run(b2, 1))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// b1's child count rotted past its table; the leaf's type byte
	// rotted to one no layout owns.
	rotAt(t, path, b1, 2, []byte{0xFF, 0xFF})
	rotAt(t, path, leaf, 0, []byte{0x7f})
	rep, err := db.Scrub(context.Background())
	if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrStructure) {
		t.Fatalf("scrub err = %v, want ErrCorrupt+ErrStructure", err)
	}
	var sawB1, sawLeaf bool
	for _, f := range rep.Faults {
		switch f.Page {
		case uint64(b1):
			sawB1 = errors.Is(f.Err, ErrCorrupt) && errors.Is(f.Err, ErrStructure)
		case uint64(leaf):
			sawLeaf = errors.Is(f.Err, ErrCorrupt)
		case 0:
			t.Fatalf("a fault naming no page: %v", f.Err)
		}
	}
	if !sawB1 || !sawLeaf {
		t.Fatalf("scrub faults %v: want the malformed branch %d (ErrStructure) and the rotted leaf %d under its sibling", rep.Faults, b1, leaf)
	}
	if _, err := db.SweepLeaked(context.Background()); err == nil || !errors.Is(err, ErrCorrupt) {
		t.Fatalf("a sweep over the malformed branch = %v, want refused as ErrCorrupt", err)
	}
}

// TestScrubServesNoRecordOfAMalformedRegistryLeaf pins the scrub's
// registry walk over a registry leaf below the root the digest
// accepts whose structure refuses, on a store without checksums:
// its restart count rotted past the content, so its references
// refuse; or an entry's length rotted past the content, which the
// reference scan accepts and the record decode refuses part-way.
// Either way none of its records is served — a page whose structure
// refuses anywhere is untrusted whole — one fault against that leaf,
// the other leaves' trees scrubbed, the pass clean of any other
// fault.
func TestScrubServesNoRecordOfAMalformedRegistryLeaf(t *testing.T) {
	for _, arm := range []struct {
		name string
		off  int
		rot  []byte
		text string
	}{
		{"references", 4, []byte{0xFF, 0xFF}, "none served"},
		{"decode", 40, []byte{0xFF}, "malformed, its records unverified, none served"},
	} {
		t.Run(arm.name, func(t *testing.T) {
			db, path := openTemp(t, Options{NoChecksums: true})
			defer db.Close()
			seedWideRegistry(t, db, 900)
			leaves := registryLeaves(t, db)
			if len(leaves) < 3 {
				t.Fatalf("fixture: the registry spans %d leaves, want at least 3", len(leaves))
			}
			// The sound scrub's unit count, and the records on the leaf
			// about to rot: each names a one-unit tree the rotted scrub
			// must not serve.
			clean, err := db.Scrub(context.Background())
			if err != nil || len(clean.Faults) != 0 {
				t.Fatalf("fixture: the sound scrub = %+v %v", clean, err)
			}
			var records int
			if err := db.View(func(tx *Tx) error {
				regLeaf, _ := tree.RegistryLayouts()
				cfg := tree.RegistryConfig(db.p.Checksums(), db.p.Encrypted())
				var kb []byte
				return regLeaf.DecodeAll(&cfg, tx.r.Run(leaves[1], 1), &kb, func([]byte, []byte, *node.KeyExtentRef, *node.ExtentRef) { records++ })
			}); err != nil || records == 0 {
				t.Fatalf("fixture: the leaf's records: %d %v", records, err)
			}
			rotAt(t, path, leaves[1], arm.off, arm.rot)
			rep, err := db.Scrub(context.Background())
			if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrStructure) {
				t.Fatalf("scrub err = %v, want ErrCorrupt+ErrStructure", err)
			}
			if len(rep.Faults) != 1 || rep.Faults[0].Page != uint64(leaves[1]) || !errors.Is(rep.Faults[0].Err, ErrStructure) || !strings.Contains(rep.Faults[0].Err.Error(), arm.text) {
				t.Fatalf("scrub faults %v, want one against the registry leaf %d saying %q", rep.Faults, leaves[1], arm.text)
			}
			// Every other leaf's trees scrubbed, none of the malformed
			// leaf's: the leaf's own unit still verified, its trees'
			// units missing.
			if want := clean.Units - records; rep.Units != want {
				t.Fatalf("the scrub verified %d units, want %d: the sound %d less the %d trees the malformed leaf names", rep.Units, want, clean.Units, records)
			}
		})
	}
}

// TestAStoreThatLostItsOneSlotIsTheMediums pins the verdict's one
// rule for a magic-bearing slot: a store holding only its empty first
// commit — nothing past the meta region — whose slot A is changed on
// the platter, in its body or in its version bytes, is refused as the
// medium's (ErrDigest), never as malformed: a store at its path always
// holds a durable verifying slot, and a crash tears only the slot
// being replaced (REQ-core-corruption-verdict, REQ-core-create).
func TestAStoreThatLostItsOneSlotIsTheMediums(t *testing.T) {
	for _, arm := range []struct {
		name string
		rot  func(raw []byte)
	}{
		{"body", func(raw []byte) { raw[20] ^= 0xFF }},
		{"version-bytes", func(raw []byte) { clear(raw[8:12]) }},
	} {
		t.Run(arm.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db.pando")
			db, err := Create(path, Options{}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if len(raw) != 2*4096 {
				t.Fatalf("fixture: the one-slot store is %d bytes, want exactly its meta region", len(raw))
			}
			arm.rot(raw)
			if err := os.WriteFile(path, raw, 0o644); err != nil {
				t.Fatal(err)
			}
			db, err = Open(path, Options{})
			if err == nil {
				db.Close()
				t.Fatal("a store whose one slot changed opened")
			}
			verdictIs(t, "a store that lost its one slot", err, ErrDigest)
		})
	}
}

// TestOverflowHeadGolden pins the overflow run's head page against
// literal bytes of a real store file: Type 0x06 at offset 0, the
// reserved bytes 1:8 zero, RunDigest at 8:16 equal to XXH3-64 over the
// extent bytes, Len at 16:24 equal to the value's length, and the
// extent bytes starting at the first follower — the head holding none.
func TestOverflowHeadGolden(t *testing.T) {
	for _, noSum := range []bool{false, true} {
		t.Run(fmt.Sprintf("checksums=%v", !noSum), func(t *testing.T) { testOverflowHeadGolden(t, noSum) })
	}
}

func testOverflowHeadGolden(t *testing.T, noSum bool) {
	db, path := openTemp(t, Options{NoChecksums: noSum})
	big := bytes.Repeat([]byte{0xe3}, 2*4096+33)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("big"), big)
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
	const ps = 4096
	for off := 2 * ps; off+ps <= len(raw); off += ps {
		head := raw[off : off+ps]
		if head[0] != 0x06 {
			continue
		}
		if !bytes.Equal(head[1:8], make([]byte, 7)) {
			t.Fatalf("reserved bytes 1:8 = % x, want zero", head[1:8])
		}
		if got := binary.LittleEndian.Uint64(head[16:24]); got != uint64(len(big)) {
			t.Fatalf("Len at 16:24 = %d, want %d", got, len(big))
		}
		content := raw[off+ps : off+ps+len(big)]
		if !bytes.Equal(content, big) {
			t.Fatal("the extent bytes do not start at the first follower")
		}
		want := xxh3.Hash(big)
		if noSum {
			want = 0 // zero when checksums are disabled
		}
		if got := binary.LittleEndian.Uint64(head[8:16]); got != want {
			t.Fatalf("RunDigest at 8:16 = %#x, want %#x", got, want)
		}
		return
	}
	t.Fatal("no overflow head page in the file")
}

// TestMetaBytesPastTheSlotAreUnprotected pins the page-digest clause's
// meta exemption: a meta page's slot carries its own digest and the
// bytes past the slot are semantically empty — rotting them in both
// meta blocks leaves the store opening to its committed state.
func TestMetaBytesPastTheSlotAreUnprotected(t *testing.T) {
	db, path := openTemp(t, Options{})
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, off := range []int{file.SlotSize, 1000, 4095, file.SlotBOffset + file.SlotSize, file.SlotBOffset + 2000, 2*4096 - 1} {
		raw[off] ^= 0xff
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	db2, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatalf("rot past the meta slots refused the open: %v", err)
	}
	defer db2.Close()
	if err := db2.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		if v, ok, err := tr.Get([]byte("k")); err != nil || !ok || string(v) != "v" {
			return fmt.Errorf("k = %q,%v,%v", v, ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestRunDigestVerifiedOncePerOpen pins the run-digest clause's cadence:
// a run is verified on the first access to its committed version within
// one open — rot that lands after that access goes unnoticed by later
// reads of the same open, and the next open catches it.
func TestRunDigestVerifiedOncePerOpen(t *testing.T) {
	db, path := openTemp(t, Options{})
	big := bytes.Repeat([]byte{0xd9}, 2*4096+33)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("big"), big)
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	read := func(db *DB) ([]byte, error) {
		var got []byte
		err := db.View(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			v, _, err := tr.Get([]byte("big"))
			got = bytes.Clone(v)
			return err
		})
		return got, err
	}
	// A fresh open holds no verified state (the writing open marks
	// what it commits verified by construction): the first read here
	// is the verifying access.
	db2, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if v, err := read(db2); err != nil || !bytes.Equal(v, big) {
		t.Fatalf("first read: %v (bytes equal: %v)", err, bytes.Equal(v, big))
	}
	// The mapping is shared with the file: a write through another
	// descriptor is what the engine would read next.
	rotOverflowFollower(t, path, 0xd9)
	v, err := read(db2)
	if err != nil {
		t.Fatalf("a verified run was re-verified within the open: %v", err)
	}
	if bytes.Equal(v, big) {
		t.Fatal("the rot never reached the mapping: the second read is not evidence")
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}
	db3, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db3.Close()
	if _, err := read(db3); !errors.Is(err, ErrDigest) {
		t.Fatalf("fresh open read of the rotten run = %v, want ErrDigest", err)
	}
}

// TestScrubRejectsMalformedFramesBeforeChasingUntrustedPointers verifies that
// on checksum-free stores, Scrub validates each branch and leaf frame before
// walking child pointers or decoding overflow extent references.
func TestScrubRejectsMalformedFramesBeforeChasingUntrustedPointers(t *testing.T) {
	t.Run("interior-branch-halts-descent", func(t *testing.T) {
		db, path := openTemp(t, Options{NoChecksums: true})
		defer db.Close()
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.CreateTree("t", TreeConfig{Leaf: LeafInterleaved, Branch: BranchPlain})
			if err != nil {
				return err
			}
			// 700-byte shared prefix keeps truncated separators >700 bytes,
			// forcing ~5 separators per 4 KiB plain branch (height >= 3).
			stem := bytes.Repeat([]byte("p"), 700)
			val := bytes.Repeat([]byte("V"), 900)
			for i := 0; i < 150; i++ {
				k := fmt.Sprintf("%s/%08d", stem, i)
				if err := tr.Put([]byte(k), val); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		clean, err := db.Scrub(context.Background())
		if err != nil || len(clean.Faults) != 0 {
			t.Fatalf("clean scrub = %+v, %v", clean, err)
		}
		var b1 node.UnitID
		var b1Kids int
		if err := db.View(func(tx *Tx) error {
			raw, _, err := tx.reg().Get([]byte("t"))
			if err != nil {
				return err
			}
			rec, err := tree.DecodeRegRecord(raw)
			if err != nil {
				return err
			}
			cfg := db.nodeConfig(rec)
			plain := node.BranchPlain{}
			b1 = plain.Ptr0(&cfg, tx.r.Run(rec.Root, 1))
			if node.TypeOf(tx.r.Run(b1, 1)) != plain.Type() {
				return fmt.Errorf("root child %d is not a branch", b1)
			}
			kids, err := plain.AppendChildren(&cfg, tx.r.Run(b1, 1), nil)
			b1Kids = len(kids)
			return err
		}); err != nil || b1Kids == 0 {
			t.Fatalf("fixture: b1=%d kids=%d err=%v", b1, b1Kids, err)
		}
		// Rot ExtOrZero [10:12] on interior branch b1: AppendChildren would still
		// succeed, so Validate must reject b1 before descending into its kids.
		rotAt(t, path, b1, 10, []byte{0x01, 0x00})
		rep, err := db.Scrub(context.Background())
		if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrStructure) {
			t.Fatalf("scrub err = %v, want ErrCorrupt+ErrStructure", err)
		}
		if len(rep.Faults) != 1 || rep.Faults[0].Page != uint64(b1) || !errors.Is(rep.Faults[0].Err, ErrStructure) {
			t.Fatalf("faults = %v, want single ErrStructure on branch %d", rep.Faults, b1)
		}
		if rep.Units >= clean.Units {
			t.Fatalf("scrub verified %d units >= clean %d: descended beneath malformed branch", rep.Units, clean.Units)
		}
	})

	t.Run("segregated-leaf-voff-below-vbase-skips-phantom-extents", func(t *testing.T) {
		db, path := openTemp(t, Options{NoChecksums: true})
		defer db.Close()
		var leafID node.UnitID
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.CreateTree("t", TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated})
			if err != nil {
				return err
			}
			// Seed multiple leaves so the leftmost leaf sits below the root
			// with one ValExt entry (ExtentCount == 1) and long key bytes.
			if err := tr.Put(bytes.Repeat([]byte("a"), 64), bytes.Repeat([]byte("X"), 5000)); err != nil {
				return err
			}
			for i := 0; i < 200; i++ {
				if err := tr.Put([]byte(fmt.Sprintf("m/%060d", i)), bytes.Repeat([]byte("v"), 64)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := db.View(func(tx *Tx) error {
			raw, _, err := tx.reg().Get([]byte("t"))
			if err != nil {
				return err
			}
			rec, err := tree.DecodeRegRecord(raw)
			if err != nil {
				return err
			}
			cfg := db.nodeConfig(rec)
			segb := node.BranchSegregated{}
			page := tx.r.Run(rec.Root, 1)
			if node.TypeOf(page) != segb.Type() {
				return fmt.Errorf("root %d is not a segregated branch", rec.Root)
			}
			leafID = segb.Ptr0(&cfg, page)
			if node.TypeOf(tx.r.Run(leafID, 1)) != node.PageLeafSegregated {
				return fmt.Errorf("child %d is not a segregated leaf", leafID)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		// Fixed page header is 12 bytes; entry 0 is a restart at offset 12:
		// [Flags u8][KeyLen u16][VOff u16][key...]. Point entry 0's VOff
		// (bytes [15:17]) at offset 20 (inside entry 0's key bytes, below
		// VBase). Validate must reject voff < VBase before ExtentRefs
		// decodes key bytes as a phantom ExtentRef.
		rotAt(t, path, leafID, 15, []byte{20, 0})
		rep, err := db.Scrub(context.Background())
		if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrStructure) {
			t.Fatalf("scrub err = %v, want ErrCorrupt+ErrStructure", err)
		}
		if len(rep.Faults) != 1 || rep.Faults[0].Page != uint64(leafID) || !errors.Is(rep.Faults[0].Err, ErrStructure) {
			t.Fatalf("faults = %v, want single ErrStructure on leaf %d without phantom extent faults", rep.Faults, leafID)
		}
		if rep.Runs != 0 {
			t.Fatalf("rep.Runs = %d, want 0 (untrusted leaf extent refs must not be chased)", rep.Runs)
		}
	})
}

func TestScrubBufferedMessageContractNoChecksums(t *testing.T) {
	for _, tc := range []struct {
		name      string
		inSidecar bool
		badMsg    node.Msg
	}{
		{"branch-unknown-op", false, node.Msg{Op: 0x99, Key: []byte("k/000010"), Val: []byte("x")}},
		{"branch-del-with-val", false, node.Msg{Op: 0x02, Key: []byte("k/000010"), Val: []byte("bad")}},
		{"sidecar-unknown-op", true, node.Msg{Op: 0x99, Key: []byte("k/000010"), Val: []byte("x")}},
		{"sidecar-del-with-val", true, node.Msg{Op: 0x02, Key: []byte("k/000010"), Val: []byte("bad")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "msg-scrub.db")
			db, err := OpenOrCreate(path, Options{NoChecksums: true}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if err := db.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.CreateTree("buf", TreeConfig{
					Branch:       BranchBuffered,
					SidecarDepth: 1,
				})
				if err != nil {
					return err
				}
				for i := 0; i < 400; i++ {
					if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), bytes.Repeat([]byte{'v'}, 48)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}

			var rootID, sideID node.UnitID
			var cfg node.Config
			if err := db.View(func(tx *Tx) error {
				raw, ok, err := tx.reg().Get([]byte("buf"))
				if err != nil || !ok {
					return fmt.Errorf("registry lookup: ok=%v err=%v", ok, err)
				}
				ent, rec, err := db.serveRecord(raw)
				if err != nil {
					return err
				}
				cfg = ent.cfg
				rootID = rec.Root
				page := bytes.Clone(tx.r.Run(rootID, 1))
				bb := node.BranchBuffered{}
				sid, has, err := bb.Sidecar(&cfg, page)
				if err != nil {
					return err
				}
				if has {
					sideID = sid
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}

			bb := node.BranchBuffered{}
			var faultPage node.UnitID
			if tc.inSidecar {
				if sideID == 0 {
					// Spill once on disk by building a valid sidecar run + corrupt message on sideID
					// if the workload didn't leave a linked sidecar at root.
					if err := db.Update(context.Background(), func(tx *Tx) error {
						tr, err := tx.Tree("buf")
						if err != nil {
							return err
						}
						for i := 0; i < 60; i++ {
							if err := tr.Put([]byte(fmt.Sprintf("m/%06d", i)), bytes.Repeat([]byte{'s'}, 32)); err != nil {
								return err
							}
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					if err := db.View(func(tx *Tx) error {
						raw, _, _ := tx.reg().Get([]byte("buf"))
						_, rec, err := db.serveRecord(raw)
						if err != nil {
							return err
						}
						rootID = rec.Root
						sid, has, err := bb.Sidecar(&cfg, tx.r.Run(rootID, 1))
						if err != nil || !has {
							return fmt.Errorf("root %d has no linked sidecar (has=%v err=%v)", rootID, has, err)
						}
						sideID = sid
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				}
				sbuf := make([]byte, cfg.PageSize)
				node.InitSidecar(&cfg, sbuf)
				rootCopy := make([]byte, cfg.PageSize)
				if err := db.View(func(tx *Tx) error {
					copy(rootCopy, tx.r.Run(rootID, 1))
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if _, _, err := bb.ResetBuffer(&cfg, rootCopy); err != nil {
					t.Fatal(err)
				}
				if ok, err := bb.SetSidecar(&cfg, rootCopy, sbuf, sideID); err != nil || !ok {
					t.Fatalf("SetSidecar: ok=%v err=%v", ok, err)
				}
				if ok, err := bb.AppendMessage(&cfg, rootCopy, tc.badMsg); err != nil || !ok {
					t.Fatalf("AppendMessage: ok=%v err=%v", ok, err)
				}
				var sc node.Scratch
				if ok, err := bb.SpillMessage(&cfg, rootCopy, sbuf, &sc, node.Msg{Op: 1, Key: []byte("z/ok"), Val: []byte("ok")}); err != nil || !ok {
					t.Fatalf("SpillMessage: ok=%v err=%v", ok, err)
				}
				rotAt(t, path, rootID, 0, rootCopy)
				rotAt(t, path, sideID, 0, sbuf)
				faultPage = sideID
			} else {
				rootCopy := make([]byte, cfg.PageSize)
				if err := db.View(func(tx *Tx) error {
					copy(rootCopy, tx.r.Run(rootID, 1))
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if _, _, err := bb.ResetBuffer(&cfg, rootCopy); err != nil {
					t.Fatal(err)
				}
				if ok, err := bb.AppendMessage(&cfg, rootCopy, tc.badMsg); err != nil || !ok {
					t.Fatalf("AppendMessage: ok=%v err=%v", ok, err)
				}
				rotAt(t, path, rootID, 0, rootCopy)
				faultPage = rootID
			}

			rep, err := db.Scrub(context.Background())
			if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrStructure) {
				t.Fatalf("Scrub err = %v, want ErrCorrupt+ErrStructure", err)
			}
			if len(rep.Faults) != 1 || rep.Faults[0].Page != uint64(faultPage) || !errors.Is(rep.Faults[0].Err, ErrCorrupt) || !errors.Is(rep.Faults[0].Err, ErrStructure) {
				t.Fatalf("Scrub faults = %+v, want 1 ErrCorrupt+ErrStructure fault on page %d", rep.Faults, faultPage)
			}
		})
	}
}
