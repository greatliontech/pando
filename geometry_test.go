package pando

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/tree"
)

// TestEngineGeometryEndToEnd serves per-tree node geometry through the
// whole engine: trees at exponents 0..4 (up to the 64 KiB domain edge)
// in one database, written with inline and overflow values, surviving
// close and reopen, with the leak sweep finding nothing to free
// (whole-frame reach marking — a head-only mark would sweep live tail
// units), scrub clean with whole-run unit charges, and a compaction
// step running to completion.
func TestEngineGeometryEndToEnd(t *testing.T) {
	exps := []uint8{0, 1, 2, 3, 4}
	db, path := openTemp(t, Options{})
	name := func(e uint8) string { return fmt.Sprintf("geo%d", e) }
	oracle := map[string]map[string]string{}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for _, e := range exps {
			cfg := TreeConfig{NodeSize: NodeSize(e)}
			if e == 1 {
				// One buffered arm with a sidecar chain: sidecar
				// frames are node-run-sized, and the engine walks
				// (mark, scrub) must expand them like any frame.
				cfg.Branch = BranchBuffered
				cfg.SidecarDepth = 2
			}
			tr, err := tx.CreateTree(name(e), cfg)
			if err != nil {
				return err
			}
			m := map[string]string{}
			for i := 0; i < 300; i++ {
				k := fmt.Sprintf("k/%06d", i)
				v := fmt.Sprintf("v/%d/%d", e, i)
				if i%37 == 0 { // overflow values: extent runs stay unit-granular
					v = v + string(make([]byte, 9000))
				}
				if err := tr.Put([]byte(k), []byte(v)); err != nil {
					return err
				}
				m[k] = v
			}
			oracle[name(e)] = m
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// The buffered arm, where the table has one, must REACH a sidecar
	// chain from the committed state, or the walks' sidecar expansion
	// below is exercised by nothing (a chain that drained before the
	// commit, or never formed, would let a head-only sidecar mark
	// pass). Whether a chain is live at a commit depends on where the
	// churn stops, so the arm churns a scattered keyspace in rounds
	// until one is.
	if slices.Contains(exps, 1) {
		for round := 0; reachableSidecars(t, db) == 0; round++ {
			if round == 32 {
				t.Fatal("the buffered arm reached no live sidecar chain")
			}
			if err := db.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree(name(1))
				if err != nil {
					return err
				}
				for i := round * 1000; i < (round+1)*1000; i++ {
					k := fmt.Sprintf("k/%08x", i*2654435761)
					v := fmt.Sprintf("v/1/%d", i)
					if err := tr.Put([]byte(k), []byte(v)); err != nil {
						return err
					}
					oracle[name(1)][k] = v
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
	}

	check := func(db *DB) {
		t.Helper()
		if err := db.View(func(tx *Tx) error {
			for _, e := range exps {
				tr, err := tx.Tree(name(e))
				if err != nil {
					return err
				}
				for k, want := range oracle[name(e)] {
					v, ok, err := tr.Get([]byte(k))
					if err != nil || !ok || string(v) != want {
						return fmt.Errorf("%s: Get(%q) = %v,%v, wrong or missing", name(e), k, ok, err)
					}
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	check(db)

	// The regression the whole-frame mark exists for: every unit of
	// every multi-unit frame is reachable, so the sweep frees NOTHING
	// — head-only marking would sweep live tails (and later reuse
	// would stomp committed node content).
	swept, err := db.SweepLeaked(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if swept != 0 {
		t.Fatalf("sweep freed %d live units under multi-unit frames", swept)
	}
	check(db)

	rep, err := db.Scrub(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Faults) != 0 {
		t.Fatalf("scrub faults on a clean multi-geometry database: %v", rep.Faults)
	}
	if rep.Units == 0 || rep.Runs == 0 {
		t.Fatalf("scrub walked nothing: units=%d runs=%d", rep.Units, rep.Runs)
	}
	// The whole-run charge, exact (REQ-maint-scrub): rep.Units equals
	// the reachable frame units summed over every tree at its own run
	// length — a per-node ++ undercounts every multi-unit tree.
	if want := reachableFrameUnits(t, db); rep.Units != want {
		t.Fatalf("scrub charged %d units, reachable frames hold %d", rep.Units, want)
	}

	if _, err := db.CompactStep(context.Background(), 256); err != nil {
		t.Fatal(err)
	}
	check(db)

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	check(db2)
}

// TestEngineGeometryScrubInterior pins engine-tier frame scrubbing: a
// corrupted byte in the SECOND unit of a two-unit node frame is a
// scrub fault — per-unit scrubbing would hash a mid-frame trailer that
// does not exist and miss interior damage entirely.
func TestEngineGeometryScrubInterior(t *testing.T) {
	db, path := openTemp(t, Options{})
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("g", TreeConfig{NodeSize: Node8KiB})
		if err != nil {
			return err
		}
		for i := 0; i < 200; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), []byte("v")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if rep, err := db.Scrub(context.Background()); err != nil || len(rep.Faults) != 0 {
		t.Fatalf("pre-corruption scrub: %v %v", rep.Faults, err)
	}
	// Find a leaf frame of tree g and corrupt a byte inside its
	// second unit, through the file after close.
	var frame uint64
	if err := db.View(func(tx *Tx) error {
		v, ok, err := tx.reg().Get([]byte("g"))
		if err != nil || !ok {
			return fmt.Errorf("registry read: %v %v", ok, err)
		}
		rec, err := tree.DecodeRegRecord(v)
		if err != nil {
			return err
		}
		frame = uint64(rec.Root)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	// The root frame's second unit, mid-content. 4096 is openTemp's
	// unit (the default; Options carries no override here).
	if _, err := f.WriteAt([]byte{0xFF}, int64(frame)*4096+4096+512); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	rep, err := db2.Scrub(context.Background())
	if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrDigest) {
		t.Fatalf("scrub over interior corruption err = %v, want ErrCorrupt+ErrDigest", err)
	}
	if len(rep.Faults) == 0 {
		t.Fatal("scrub missed interior corruption of a multi-unit frame")
	}
}

// TestCreateTreeGeometryValidation pins the create-time refusals: an
// exponent beyond the structural cap, and a node size beyond the
// 64 KiB domain for this database's unit, both refuse as INPUT
// validation — never as corruption, which is the reader's posture for
// a damaged record, not the answer to a caller's bad config.
func TestCreateTreeGeometryValidation(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	// Exponent 51: beyond the cap AND large enough that the domain
	// check's shift wraps (unit << 51 leaves the positive int range),
	// so only the cap guard can refuse it — an arm the domain check
	// could catch (e.g. 7) would test that check twice.
	err := db.Update(context.Background(), func(tx *Tx) error {
		_, err := tx.CreateTree("bad", TreeConfig{NodeSize: NodeSize(51)})
		return err
	})
	if err == nil || errors.Is(err, tree.ErrCorrupt) || !strings.Contains(err.Error(), "structural cap") {
		t.Fatalf("beyond-cap exponent = %v, want the cap guard's validation refusal", err)
	}
	err = db.Update(context.Background(), func(tx *Tx) error {
		_, err := tx.CreateTree("bad", TreeConfig{NodeSize: NodeSize(5)})
		return err
	})
	if err == nil || errors.Is(err, tree.ErrCorrupt) {
		t.Fatalf("beyond-domain node size = %v, want a validation refusal (not ErrCorrupt)", err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		_, err := tx.CreateTree("edge", TreeConfig{NodeSize: Node64KiB})
		return err
	}); err != nil {
		t.Fatalf("CreateTree refused the exactly-64KiB edge: %v", err)
	}
}

func eachServingTree(db *DB, reg *tree.Tree, r tree.PageReader, f func(tr *tree.Tree) error) error {
	c := reg.Cursor()
	for ok := c.First(); ok; ok = c.Next() {
		raw, err := c.Value()
		if err != nil {
			return err
		}
		ent, rec, err := db.serveRecord(raw)
		if err != nil {
			return err
		}
		var tr tree.Tree
		ent.reader(&tr, rec.Root, r)
		if err := f(&tr); err != nil {
			return err
		}
	}
	return c.Err()
}

// reachableSidecars counts the sidecar frames reachable from the
// committed state across every named tree — by the walk and the
// frame's type byte, so a retired chain's stale pages never count.
func reachableSidecars(t *testing.T, db *DB) int {
	t.Helper()
	n := 0
	if err := db.View(func(tx *Tx) error {
		return eachServingTree(db, tx.reg(), tx.r, func(tr *tree.Tree) error {
			return tr.Reach(func(id node.UnitID, units int) {
				if b := tx.r.Run(id, units); b != nil && node.TypeOf(b) == node.PageBufferSidecar {
					n++
				}
			}, func(node.UnitID, int) {})
		})
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

// reachableFrameUnits sums, over the registry tree and every named
// tree, the unit count of every reachable node and sidecar frame as
// the walk reports it — the scrub charge's oracle for CHARGING the
// reported length (a per-frame ++ undercounts it), not for the
// length itself: the walk reports the tree's own run length, whose
// correctness the tree package's conservation audit and the sweep
// assertion above pin.
func reachableFrameUnits(t *testing.T, db *DB) int {
	t.Helper()
	total := 0
	if err := db.View(func(tx *Tx) error {
		count := func(_ node.UnitID, units int) { total += units }
		if err := tx.reg().Reach(count, func(node.UnitID, int) {}); err != nil {
			return err
		}
		return eachServingTree(db, tx.reg(), tx.r, func(tr *tree.Tree) error {
			return tr.Reach(count, func(node.UnitID, int) {})
		})
	}); err != nil {
		t.Fatal(err)
	}
	return total
}

// TestBufferReservePolicy covers both byte domains independently: an
// invalid code must not wrap into a valid percentage (or vice versa).
func TestBufferReservePolicy(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	for i := range 256 {
		pol, err := policyByte(TreeConfig{Branch: BranchBuffered, BufferReservePercent: uint8(i)})
		if i >= 100 || i%5 != 0 {
			if err == nil {
				t.Fatalf("accepted %d percent", i)
			}
		} else if err != nil || int(pol) != i/5<<2 {
			t.Fatalf("%d percent: policy %#x, %v", i, pol, err)
		}
		for exp := uint8(0); exp <= 4; exp++ {
			raw := tree.EncodeRegRecord(tree.RegRecord{
				GroupTarget: 16, LeafType: node.PageLeafInterleaved, BranchType: node.PageBranchSegBuffer, NodeSizeExp: exp,
			})
			raw[13] = byte(i)
			rec, err := tree.DecodeRegRecord(raw)
			if i >= 80 {
				if !errors.Is(err, tree.ErrCorrupt) {
					t.Fatalf("invalid policy %#x: %v", i, err)
				}
				continue
			}
			pct := i / 4 * 5
			if err != nil || rec.Policy != byte(i) || int(rec.BufferReservePercent()) != pct {
				t.Fatalf("policy %#x: %+v, %v", i, rec, err)
			}
			cfg := db.nodeConfig(rec)
			if int(cfg.BufferReserve) != (4096<<exp)*pct/100 || cfg.BufferFence != (i&1 != 0) || cfg.DrainFullest != (i&2 != 0) {
				t.Fatalf("policy %#x: %+v", i, cfg)
			}
		}
	}
}

// TestNodeConfigCarriesThePolicyBits pins the record-to-configuration
// mapping of the flush-policy bits and the geometry fields: each
// policy bit sets exactly its own knob, the node size is the unit
// shifted by the exponent, and the counts carry over unchanged.
func TestNodeConfigCarriesThePolicyBits(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	base := tree.RegRecord{GroupTarget: 16, SuffixWidth: 3, SpillDepth: 2, NodeSizeExp: 1}
	for _, c := range []struct {
		policy       byte
		fence, drain bool
	}{
		{0, false, false},
		{tree.PolicyFence, true, false},
		{tree.PolicyDrainFullest, false, true},
		{tree.PolicyFence | tree.PolicyDrainFullest, true, true},
	} {
		rec := base
		rec.Policy = c.policy
		cfg := db.nodeConfig(rec)
		if cfg.BufferFence != c.fence || cfg.DrainFullest != c.drain {
			t.Errorf("policy %#x: fence %v drain %v, want %v %v", c.policy, cfg.BufferFence, cfg.DrainFullest, c.fence, c.drain)
		}
		if cfg.PageSize != db.p.UnitSize()<<1 || cfg.GroupTarget != 16 || cfg.SuffixWidth != 3 || cfg.SpillDepth != 2 {
			t.Errorf("policy %#x: geometry %+v", c.policy, cfg)
		}
	}
}
