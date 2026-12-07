package pando

import (
	"context"
	"testing"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

// TestMarkSetBounds pins the mark set's geometry: one word per 64
// units of the high water, rounded up; a page at the high water's
// edge marks, a page beyond it is ignored without being indexed.
func TestMarkSetBounds(t *testing.T) {
	for _, hw := range []node.UnitID{1, 63, 64, 65, 130} {
		m := newMarkSet(hw)
		if want := (int(hw) + 63) / 64; len(m.bits) != want {
			t.Fatalf("hw %d: %d words, want %d", hw, len(m.bits), want)
		}
		m.page(hw - 1)
		m.page(hw)
		for id := node.UnitID(0); id < hw; id++ {
			if got, want := m.has(id), id == hw-1; got != want {
				t.Fatalf("hw %d: has(%d) = %v, want %v", hw, id, got, want)
			}
		}
	}
}

// TestMarkAcquirableCoversTheMetaRegion pins the sweep's first marks:
// the meta units are reachable from no tree, and a sweep that did not
// mark them would free the file's head.
func TestMarkAcquirableCoversTheMetaRegion(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	mark, _, err := db.markAcquirable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for id := node.UnitID(0); id < db.p.MetaUnitCount(); id++ {
		if !mark.has(id) {
			t.Fatalf("meta unit %d unmarked", id)
		}
	}
}

// TestMarkAcquirableCoversEveryState pins the acquirable-state walk
// against a duplicate in its input: under the anchored mode a
// Checkpoint makes the anchor the published state, so the states
// list carries the same sequence twice before any pinned snapshot —
// a walk that stopped at the duplicate instead of skipping it would
// leave the older pinned state unmarked. The oracle is the union of
// every state's own marks: each must be inside the walk's.
func TestMarkAcquirableCoversEveryState(t *testing.T) {
	db, _ := openTemp(t, Options{Anchored: true})
	defer db.Close()
	seedMaint(t, db, 2, 400)
	sn, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer sn.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error { return tx.DropTree("t0") }); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(context.Background()); err != nil {
		t.Fatal(err)
	}
	states, err := db.p.MaintStates()
	if err != nil {
		t.Fatal(err)
	}
	if len(states) < 3 || states[0].Seq != states[1].Seq || states[2].Seq >= states[0].Seq {
		t.Fatalf("fixture: states %v, want the published state twice then an older pinned one", seqsOf(states))
	}
	mark, _, err := db.markAcquirable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for i, m := range states {
		own := newMarkSet(db.p.HighWater())
		if err := db.markState(m, own); err != nil {
			t.Fatal(err)
		}
		marked := 0
		for id := node.UnitID(0); id < db.p.HighWater(); id++ {
			if own.has(id) {
				marked++
				if !mark.has(id) {
					t.Fatalf("state %d (seq %d): unit %d reachable from it is unmarked by the walk", i, m.Seq, id)
				}
			}
		}
		if marked == 0 {
			t.Fatalf("state %d (seq %d) reaches nothing", i, m.Seq)
		}
	}
}

func (db *DB) markState(m file.Meta, mark *markSet) error {
	return db.walkReach(context.Background(), node.UnitID(m.Root), db.p, &reachWalk{
		mark:   mark,
		verify: db.committed.Load().ScrubFrame,
	})
}

func seqsOf(states []file.Meta) []uint64 {
	out := make([]uint64, len(states))
	for i, m := range states {
		out[i] = m.Seq
	}
	return out
}
