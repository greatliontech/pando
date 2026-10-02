package pando

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/greatliontech/pando/internal/tree"
)

// TestTreesEnumeratesRangeInByteOrder: Trees returns the names in
// [lo, hi) in byte order — nil bounds open-ended, an empty range empty,
// binary names ordered bytewise (REQ-core-tree-enumeration).
func TestTreesEnumeratesRangeInByteOrder(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	names := []string{"b", "a", "\xff", "ab", "c", "\x01", "abc", "b\x80"}
	if err := db.Update(func(tx *Tx) error {
		for _, n := range names {
			if _, err := tx.CreateTree(n, TreeConfig{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	slices.Sort(names)
	want := func(lo, hi string) []string {
		var out []string
		for _, n := range names {
			if (lo == "" || n >= lo) && (hi == "" || n < hi) {
				out = append(out, n)
			}
		}
		return out
	}
	bound := func(s string) []byte {
		if s == "" {
			return nil
		}
		return []byte(s)
	}
	if err := db.View(func(tx *Tx) error {
		for _, r := range [][2]string{{"", ""}, {"a", "c"}, {"ab", "ab\x00"}, {"b", "b"}, {"c", "a"}, {"\xff", ""}, {"", "\x01"}, {"zz", ""}} {
			got, err := tx.Trees(bound(r[0]), bound(r[1]))
			if err != nil {
				return err
			}
			if w := want(r[0], r[1]); !slices.Equal(got, w) {
				return fmt.Errorf("Trees(%q, %q) = %q, want %q", r[0], r[1], got, w)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestTreesSeesOwnCreatesAndDrops: a write transaction's enumeration
// reflects its own creates and drops before they commit, under the
// serial registry and the deferred registry of a parallel apply alike;
// a view sees the committed state only; a snapshot's view keeps the
// state it pinned.
func TestTreesSeesOwnCreatesAndDrops(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		for _, n := range []string{"a", "b", "c"} {
			if _, err := tx.CreateTree(n, TreeConfig{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	// Serial registry: the write transaction's own changes, then the
	// rollback of a failed closure.
	if err := db.Update(func(tx *Tx) error {
		if _, err := tx.CreateTree("d", TreeConfig{}); err != nil {
			return err
		}
		if err := tx.DropTree("b"); err != nil {
			return err
		}
		got, err := tx.Trees(nil, nil)
		if err != nil {
			return err
		}
		if want := []string{"a", "c", "d"}; !slices.Equal(got, want) {
			return fmt.Errorf("serial: %q, want %q", got, want)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	sentinel := errors.New("rolled back")
	if err := db.Update(func(tx *Tx) error {
		if _, err := tx.CreateTree("e", TreeConfig{}); err != nil {
			return err
		}
		return sentinel
	}); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	check := func(what string, enumerate func(func(*Tx) error) error, want []string) {
		t.Helper()
		if err := enumerate(func(tx *Tx) error {
			got, err := tx.Trees(nil, nil)
			if err != nil {
				return err
			}
			if !slices.Equal(got, want) {
				return fmt.Errorf("%s: %q, want %q", what, got, want)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	check("view after commit", db.View, []string{"a", "c", "d"})
	check("snapshot pinned before", snap.View, []string{"a", "b", "c"})
	// Deferred registry: disjoint scopes applied in one batch carry
	// their creates and drops as intents; each sees its own. The pair
	// is queued behind a stalled update so it co-batches (runCoScoped);
	// it repeats under fresh names until the batch actually partitioned
	// — the mode the test is about.
	var expect []string
	for attempt := 0; ; attempt++ {
		if attempt == 20 {
			t.Fatal("two disjoint scoped updates never partitioned into a parallel group")
		}
		n1, n2, n3 := fmt.Sprintf("x1-%d", attempt), fmt.Sprintf("x2-%d", attempt), fmt.Sprintf("x3-%d", attempt)
		victim := fmt.Sprintf("v-%d", attempt)
		if err := db.Update(func(tx *Tx) error {
			for _, n := range []string{victim, n3} {
				if _, err := tx.CreateTree(n, TreeConfig{}); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		var deferred [3]bool
		partitioned := runCoScoped(t, db, []func() error{
			func() error {
				return db.UpdateScoped([]string{n1, victim}, func(tx *Tx) error {
					deferred[0] = tx.deferRegistry
					if _, err := tx.CreateTree(n1, TreeConfig{}); err != nil {
						return err
					}
					if err := tx.DropTree(victim); err != nil {
						return err
					}
					got, err := tx.Trees(nil, nil)
					if err != nil {
						return err
					}
					if !slices.Contains(got, n1) || slices.Contains(got, victim) {
						return fmt.Errorf("own changes: %q lacks the create %q or shows the drop %q", got, n1, victim)
					}
					return nil
				})
			},
			func() error {
				return db.UpdateScoped([]string{n2}, func(tx *Tx) error {
					deferred[1] = tx.deferRegistry
					if _, err := tx.CreateTree(n2, TreeConfig{}); err != nil {
						return err
					}
					if err := tx.DropTree(n2); err != nil {
						return err
					}
					got, err := tx.Trees([]byte("x"), nil)
					if err != nil {
						return err
					}
					if slices.Contains(got, n2) {
						return fmt.Errorf("own changes: %q shows a tree created and dropped in this transaction", got)
					}
					return nil
				})
			},
			func() error {
				// A committed tree dropped and re-created under the
				// deferred registry: the committed key is hidden by the
				// drop intent and the name must come back through the
				// create intent.
				return db.UpdateScoped([]string{n3}, func(tx *Tx) error {
					deferred[2] = tx.deferRegistry
					if err := tx.DropTree(n3); err != nil {
						return err
					}
					if _, err := tx.CreateTree(n3, TreeConfig{}); err != nil {
						return err
					}
					got, err := tx.Trees([]byte("x"), nil)
					if err != nil {
						return err
					}
					if !slices.Contains(got, n3) {
						return fmt.Errorf("own changes: %q lacks the committed tree dropped and re-created here", got)
					}
					return nil
				})
			},
		})
		expect = append(expect, n1, n3)
		if partitioned && deferred[0] && deferred[1] && deferred[2] {
			break
		}
	}
	expect = append(expect, "a", "c", "d")
	slices.Sort(expect)
	check("view after the batches", db.View, expect)
}

// TestTreesMatchesModelUnderChurn: against a model of the namespace,
// random multi-step transactions — creates, drops, and drops followed
// by re-creation of the same name, through Update and through a scoped
// update run serially — keep every enumeration exact: inside the
// transaction after each step, after its commit, and after a rolled-
// back transaction, over random ranges.
func TestTreesMatchesModelUnderChurn(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	rng := rand.New(rand.NewPCG(4, 4))
	model := map[string]bool{}
	sorted := func(m map[string]bool, lo, hi string) []string {
		var out []string
		for n := range m {
			if (lo == "" || n >= lo) && (hi == "" || n < hi) {
				out = append(out, n)
			}
		}
		slices.Sort(out)
		return out
	}
	expect := func(tx *Tx, m map[string]bool, lo, hi string, what string) error {
		got, err := tx.Trees([]byte(lo), []byte(hi))
		if err != nil {
			return err
		}
		if want := sorted(m, lo, hi); !slices.Equal(got, want) {
			return fmt.Errorf("%s Trees(%q, %q) = %q, want %q", what, lo, hi, got, want)
		}
		return nil
	}
	sentinel := errors.New("rolled back")
	for round := 0; round < 80; round++ {
		lo, hi := fmt.Sprintf("t%02x", rng.IntN(48)), fmt.Sprintf("t%02x", rng.IntN(48))
		steps := 1 + rng.IntN(4)
		rollback := rng.IntN(5) == 0
		staged := map[string]bool{}
		for n := range model {
			staged[n] = true
		}
		var scope []string
		for s := 0; s < steps+1; s++ {
			scope = append(scope, fmt.Sprintf("t%02x", rng.IntN(48)))
		}
		body := func(tx *Tx) error {
			for s := 0; s < steps; s++ {
				name := scope[s]
				switch {
				case staged[name] && rng.IntN(3) == 0:
					// Drop, then re-create under the same name: the
					// registry key goes and comes back in one transaction.
					if err := tx.DropTree(name); err != nil {
						return err
					}
					delete(staged, name)
					if err := expect(tx, staged, lo, hi, fmt.Sprintf("round %d step %d after drop", round, s)); err != nil {
						return err
					}
					if _, err := tx.CreateTree(name, TreeConfig{}); err != nil {
						return err
					}
					staged[name] = true
				case staged[name]:
					if err := tx.DropTree(name); err != nil {
						return err
					}
					delete(staged, name)
				default:
					if _, err := tx.CreateTree(name, TreeConfig{}); err != nil {
						return err
					}
					staged[name] = true
				}
				if err := expect(tx, staged, lo, hi, fmt.Sprintf("round %d step %d", round, s)); err != nil {
					return err
				}
			}
			if rollback {
				return sentinel
			}
			return nil
		}
		var err error
		if rng.IntN(2) == 0 {
			err = db.Update(body)
		} else {
			err = db.UpdateScoped(scope, body) // alone in its batch: the serial scoped mode
		}
		switch {
		case rollback && errors.Is(err, sentinel):
		case rollback:
			t.Fatalf("round %d: rollback returned %v", round, err)
		case err != nil:
			t.Fatalf("round %d: %v", round, err)
		default:
			model = staged
		}
		if err := db.View(func(tx *Tx) error {
			return expect(tx, model, lo, hi, fmt.Sprintf("round %d committed", round))
		}); err != nil {
			t.Fatal(err)
		}
	}
	if len(model) == 0 {
		t.Fatal("the churn left no trees; the model exercised nothing")
	}
}

// TestTreesSeesRecreationAcrossBatchClosures: a name dropped by one
// closure and re-created by the next closure of the same group-commit
// batch is enumerated by the second — the batch's drop record must not
// hide a key the registry holds again.
func TestTreesSeesRecreationAcrossBatchClosures(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateTree("a", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for attempt := 0; attempt < 20; attempt++ {
		batches := db.Stats().Batches
		started := make(chan struct{})
		var wg sync.WaitGroup
		errs := make([]error, 2)
		wg.Add(2)
		go func() {
			defer wg.Done()
			errs[0] = db.Update(func(tx *Tx) error {
				close(started)
				time.Sleep(50 * time.Millisecond) // the next two queue behind this one
				return nil
			})
		}()
		<-started
		go func() {
			defer wg.Done()
			errs[1] = db.Update(func(tx *Tx) error { return tx.DropTree("a") })
		}()
		time.Sleep(5 * time.Millisecond) // the drop queues first; the re-create queues behind it
		var got []string
		err := db.Update(func(tx *Tx) error {
			if _, err := tx.CreateTree("a", TreeConfig{}); err != nil {
				return err
			}
			var err error
			got, err = tx.Trees(nil, nil)
			return err
		})
		wg.Wait()
		if errors.Is(err, ErrTreeExists) {
			// The queue order inverted under load: the re-create ran
			// first and the drop after it. "a" is gone; put it back and
			// try the pair again.
			if err := db.Update(func(tx *Tx) error {
				_, err := tx.CreateTree("a", TreeConfig{})
				return err
			}); err != nil {
				t.Fatal(err)
			}
			continue
		}
		for _, e := range append(errs, err) {
			if e != nil {
				t.Fatal(e)
			}
		}
		if !slices.Equal(got, []string{"a"}) {
			t.Fatalf("after a drop in the previous closure and a re-create in this one: %q, want [a]", got)
		}
		if db.Stats().Batches-batches == 2 {
			return // the stall's batch, then one batch holding the drop and the re-create
		}
	}
	t.Fatal("the drop and the re-create never shared a batch")
}

// TestTreeConfigReadsBackPersistedRecord: Config returns the record as
// the registry persists it — the creation-normalized form, defaults
// filled — identical through the creating handle, a later open, and a
// reopen of the database, for every layout and policy.
func TestTreeConfigReadsBackPersistedRecord(t *testing.T) {
	db, path := openTemp(t, Options{})
	cfgs := map[string]TreeConfig{
		"plain":    {},
		"seg":      {Leaf: LeafSegregated, Branch: BranchSegregated, SuffixWidth: 13, GroupTarget: 8},
		"buffered": {Branch: BranchBuffered, BufferFence: true, SidecarDepth: 3, Drain: DrainFullest, NodeSizeExp: 1},
	}
	want := map[string]TreeConfig{}
	if err := db.Update(func(tx *Tx) error {
		for name, cfg := range cfgs {
			tr, err := tx.CreateTree(name, cfg)
			if err != nil {
				return err
			}
			got := tr.Config()
			norm := cfg
			if norm.GroupTarget == 0 {
				norm.GroupTarget = 16 // the default the record persists
			}
			if got != norm {
				return fmt.Errorf("%s: created handle reads %+v, want %+v", name, got, norm)
			}
			want[name] = got
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	readBack := func(db *DB, what string) {
		t.Helper()
		if err := db.View(func(tx *Tx) error {
			for name, w := range want {
				tr, err := tx.Tree(name)
				if err != nil {
					return err
				}
				if got := tr.Config(); got != w {
					return fmt.Errorf("%s %s: %+v, want %+v", what, name, got, w)
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	readBack(db, "opened")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	readBack(db2, "reopened")
}

// TestReservedNamesRefused: a name carrying 0x00 can be neither created
// nor opened; a reserved-form record the registry holds (planted here,
// as a history split would) is omitted from enumeration; and a database
// whose reserved-form record has no logical partner fails to open
// (REQ-core-reserved-names).
func TestReservedNamesRefused(t *testing.T) {
	db, path := openTemp(t, Options{})
	if err := db.Update(func(tx *Tx) error {
		if _, err := tx.CreateTree("a\x00b", TreeConfig{}); !errors.Is(err, ErrReservedName) {
			return fmt.Errorf("create of a reserved name: %v", err)
		}
		if _, err := tx.Tree("a\x00history"); !errors.Is(err, ErrReservedName) {
			return fmt.Errorf("open of a reserved name: %v", err)
		}
		if _, err := tx.CreateTree("a", TreeConfig{}); err != nil {
			return err
		}
		// A paired history record, planted directly in the registry.
		return tx.reg.Put([]byte("a\x00history"), tree.EncodeRegRecord(plantedRecord()))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *Tx) error {
		got, err := tx.Trees(nil, nil)
		if err != nil {
			return err
		}
		if want := []string{"a"}; !slices.Equal(got, want) {
			return fmt.Errorf("enumeration %q, want %q", got, want)
		}
		if _, err := tx.Tree("a\x00history"); !errors.Is(err, ErrReservedName) {
			return fmt.Errorf("direct open of the planted history record: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatalf("a paired reserved record must open: %v", err)
	}
	// Drop the logical tree behind the registry's back: the history
	// record is now unpaired, and the next open must fail whole.
	if err := db2.Update(func(tx *Tx) error {
		_, err := tx.reg.Delete([]byte("a"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}
	if db3, err := openOrCreate(path, Options{}); err == nil {
		db3.Close()
		t.Fatal("a database with an unpaired reserved-form record opened")
	} else if !errors.Is(err, tree.ErrCorrupt) {
		t.Fatalf("unpaired reserved-form record: %v, want the corruption class", err)
	}
	if _, err := openOrCreate(path, Options{}); !errors.Is(err, tree.ErrCorrupt) {
		t.Fatalf("the refused open must not have altered the registry: %v", err)
	}
}

// plantedRecord is a registry record for a tree planted behind the
// public surface: an empty interleaved-leaf, plain-branch tree.
func plantedRecord() tree.RegRecord {
	l, b, _ := rowsFor(TreeConfig{})
	return tree.RegRecord{GroupTarget: 16, LeafType: l.impl.Type(), BranchType: b.impl.Type()}
}

// TestReservedFormsRefusedAtOpen: every reserved-form record that is
// not a logical name followed by the history suffix — a bare 0x00 name,
// a logical part carrying 0x00 itself — fails the open whole, while the
// well-formed pair opens (REQ-core-reserved-names).
func TestReservedFormsRefusedAtOpen(t *testing.T) {
	for _, form := range []struct {
		names []string
		ok    bool
	}{
		{[]string{"a\x00history"}, true},
		{[]string{"a\x00b"}, false},
		{[]string{"a\x00x\x00history"}, false},
		{[]string{"\x00history"}, false},
		// A history of a history: its logical part is present but is
		// itself reserved-form, so the record is malformed.
		{[]string{"a\x00history", "a\x00history\x00history"}, false},
	} {
		t.Run(fmt.Sprintf("%q", form.names), func(t *testing.T) {
			db, path := openTemp(t, Options{})
			if err := db.Update(func(tx *Tx) error {
				if _, err := tx.CreateTree("a", TreeConfig{}); err != nil {
					return err
				}
				for _, n := range form.names {
					if err := tx.reg.Put([]byte(n), tree.EncodeRegRecord(plantedRecord())); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db2, err := openOrCreate(path, Options{})
			if err == nil {
				db2.Close()
			}
			switch {
			case form.ok && err != nil:
				t.Fatalf("the paired form refused: %v", err)
			case !form.ok && !errors.Is(err, tree.ErrCorrupt):
				t.Fatalf("the malformed reserved record opened or failed outside the corruption class: %v", err)
			}
		})
	}
}

// TestMaintenanceServesReservedTrees: the engine's own walks open
// reserved-form trees like any other — compaction over a database
// holding a paired history record whose pages sit at the file's tail
// relocates them and shrinks the file, keeping the record's data —
// while the consumer's enumeration stays blind to them and the
// engine's own includes them. A walk blind to the history tree would
// leave its tail pages in place and the file at its size.
func TestMaintenanceServesReservedTrees(t *testing.T) {
	db, path := openTemp(t, Options{})
	// A history tree with real pages, allocated after "a"'s so they sit
	// at the tail: created under a public name, its record re-keyed to
	// the reserved form behind the surface.
	for _, n := range []string{"a", "h"} {
		if err := db.Update(func(tx *Tx) error {
			tr, err := tx.CreateTree(n, TreeConfig{})
			if err != nil {
				return err
			}
			for i := 0; i < 2000; i++ {
				if err := tr.Put([]byte(fmt.Sprintf("%s/%05d", n, i)), []byte(strings.Repeat("v", 40))); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Update(func(tx *Tx) error {
		raw, ok, err := tx.reg.Get([]byte("h"))
		if err != nil || !ok {
			return fmt.Errorf("history source record: %v %v", ok, err)
		}
		if err := tx.reg.Put([]byte("a\x00history"), slices.Clone(raw)); err != nil {
			return err
		}
		_, err = tx.reg.Delete([]byte("h"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("a")
		if err != nil {
			return err
		}
		return tr.DeleteRange([]byte("a/00000"), []byte("a/01900"))
	}); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 60; i++ {
		rep, err := db.CompactStep(512)
		if err != nil {
			t.Fatalf("compaction over a reserved-form tree: %v", err)
		}
		if rep.Done && rep.Moved == 0 && i > 2 {
			break
		}
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() >= before.Size() {
		t.Fatalf("the file did not shrink (%d -> %d): the history tree's tail pages were not relocated", before.Size(), after.Size())
	}
	if err := db.View(func(tx *Tx) error {
		public, err := tx.Trees(nil, nil)
		if err != nil {
			return err
		}
		if !slices.Equal(public, []string{"a"}) {
			return fmt.Errorf("consumer enumeration %q, want [a]", public)
		}
		own, err := tx.trees(nil, nil, true)
		if err != nil {
			return err
		}
		if !slices.Equal(own, []string{"a", "a\x00history"}) {
			return fmt.Errorf("engine enumeration %q, want the history record too", own)
		}
		h, err := tx.tree("a\x00history")
		if err != nil {
			return err
		}
		n := 0
		c := h.Cursor()
		for ok := c.First(); ok; ok = c.Next() {
			n++
		}
		if err := c.Err(); err != nil || n != 2000 {
			return fmt.Errorf("history tree after compaction: %d entries, %v", n, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestUndecodableRecordIsOneFaultNotAHalt: a registry record the engine
// cannot decode (planted: flush-policy bits on a plain branch) is
// still a name to the enumeration and no bar to opening the database;
// the scrub records it as one fault and continues over the other
// trees (REQ-maint-scrub); resolving it by name fails alone.
func TestUndecodableRecordIsOneFaultNotAHalt(t *testing.T) {
	db, path := openTemp(t, Options{})
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("ok", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	// The units reachable with only the registry and the served tree
	// on record, counted by the reachability walk, not the scrub: the
	// oracle for "continues over the other trees".
	want := reachableFrameUnits(t, db)
	if err := db.Update(func(tx *Tx) error {
		bad := plantedRecord()
		bad.Policy = tree.PolicyFence // a policy on a plain branch: undecodable
		return tx.reg.Put([]byte("bad"), tree.EncodeRegRecord(bad))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatalf("an undecodable ordinary record must not bar the open: %v", err)
	}
	defer db.Close()
	if err := db.View(func(tx *Tx) error {
		names, err := tx.Trees(nil, nil)
		if err != nil {
			return err
		}
		if !slices.Equal(names, []string{"bad", "ok"}) {
			return fmt.Errorf("enumeration %q, want [bad ok]", names)
		}
		if _, err := tx.Tree("bad"); err == nil || !errors.Is(err, tree.ErrCorrupt) {
			return fmt.Errorf("resolving the undecodable record: %v, want the corruption class", err)
		}
		_, err = tx.Tree("ok")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	rep, err := db.Scrub()
	if err != nil {
		t.Fatalf("scrub halted on an undecodable record: %v", err)
	}
	named := 0
	for _, f := range rep.Faults {
		if strings.Contains(f.Err.Error(), `"bad"`) {
			named++
		}
	}
	if named != 1 || len(rep.Faults) != 1 {
		t.Fatalf("scrub faults %v: want exactly one, naming the undecodable record", rep.Faults)
	}
	// The planted record adds no frame of its own (the registry leaf
	// is rewritten, not grown): a scrub that continued past it
	// verifies exactly the reachable units; one that stopped at it,
	// or skipped the served tree, verifies the registry alone.
	if rep.Units != want {
		t.Fatalf("scrub verified %d units after the undecodable record, want the %d reachable: the pass did not continue over the served tree", rep.Units, want)
	}
}
