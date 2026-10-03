package pager

import (
	"bytes"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// anchoredOpen opens an anchored-sync pager over v.
func anchoredOpen(t *testing.T, v *memVFS) *Pager {
	t.Helper()
	p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 4096, MaxSize: 1 << 24, VFS: v, Checksums: true, Anchored: true})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// TestAnchoredRecoversToCheckpoint: commits publish in memory; a crash
// recovers to the last checkpoint, never a mid-air state; a graceful
// close loses nothing.
func TestAnchoredRecoversToCheckpoint(t *testing.T) {
	v := newMemVFS()
	p := anchoredOpen(t, v)
	var roots []node.UnitID
	for gen := 1; gen <= 5; gen++ {
		root, err := commitGen(t, p, gen)
		if err != nil {
			t.Fatal(err)
		}
		p.Snapshot()
		roots = append(roots, root)
		if gen == 2 {
			if err := p.Checkpoint(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if p.Meta().Seq != 5 || p.anchor != 2 {
		t.Fatalf("committed %d anchored %d, want 5/2", p.Meta().Seq, p.anchor)
	}
	// Crash: reboot from durable. Recovery = the checkpoint at gen 2.
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot(), Checksums: true, Anchored: true})
	if err != nil {
		t.Fatal(err)
	}
	if rp.Meta().Seq != 2 || rp.Root() != roots[1] {
		t.Fatalf("crash recovered seq %d root %d, want 2/%d", rp.Meta().Seq, rp.Root(), roots[1])
	}
	for idx := 0; idx < 2; idx++ {
		b := rp.Unit(roots[1] + node.UnitID(idx))
		if b == nil || !bytes.Equal(b[:4096-8], payload(4096, 2, idx)[:4096-8]) {
			t.Fatalf("checkpoint state page %d damaged", idx)
		}
	}
	rp.Close()
	// Graceful close: everything committed survives.
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	rp2, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot(), Checksums: true, Anchored: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rp2.Close()
	if rp2.Meta().Seq != 5 || rp2.Root() != roots[4] {
		t.Fatalf("graceful close recovered seq %d, want 5", rp2.Meta().Seq)
	}
}

// TestAnchoredFloorLagsCommits: pages retired after the anchor are not
// reusable until a checkpoint advances it — the anchored bound in one
// deterministic scene. The mutation partner: replacing the floor's
// anchor term with the committed seq makes TestAnchoredCrashSafety
// fail (reused pages corrupt the recovery state).
func TestAnchoredFloorLagsCommits(t *testing.T) {
	v := newMemVFS()
	p := anchoredOpen(t, v)
	defer p.Close()
	seed := retireCommit(t, p) // seq 1
	if err := p.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	retireCommit(t, p, seed) // seq 2: retires seed, NOT anchored
	// seed's retire seq (2) exceeds the anchor (1): not reusable.
	id, buf := p.AllocRun(1)
	buf[0] = 0x01
	if id == seed {
		t.Fatalf("page retired beyond the anchor was reused")
	}
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()
	if err := p.Checkpoint(); err != nil { // anchor -> 3
		t.Fatal(err)
	}
	// Now eligible.
	got := map[node.UnitID]bool{}
	for i := 0; i < 4; i++ {
		id, buf := p.AllocRun(1)
		buf[0] = 0x01
		got[id] = true
		if err := p.Commit(id); err != nil {
			t.Fatal(err)
		}
		p.Snapshot()
	}
	if !got[seed] {
		t.Fatalf("anchored page %d never reused after checkpoint; got %v", seed, got)
	}
}

// TestAnchoredCrashSafety: unanchored commits retire and churn while
// the anchor stands still; at EVERY crash point, recovery lands on the
// anchor state fully intact. This is the anchored bound's load-bearing
// scene: with the floor's anchor term replaced by the committed seq
// (the un-anchored bound), the churn reuses pages the anchor state
// still references and this test fails with corrupted recovery.
func TestAnchoredCrashSafety(t *testing.T) {
	// Golden run for the op count.
	golden := newMemVFS()
	p := anchoredOpen(t, golden)
	anchorRoot, err := commitGen(t, p, 1)
	if err != nil {
		t.Fatal(err)
	}
	p.Snapshot()
	if err := p.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	prev := anchorRoot
	for gen := 2; gen <= 6; gen++ {
		root, err := commitChurn(t, p, gen, prev)
		if err != nil {
			t.Fatal(err)
		}
		p.Snapshot()
		prev = root
	}
	totalOps := golden.ops
	p.Close()

	for crashAt := 0; crashAt < totalOps; crashAt++ {
		for _, tear := range []int{0, 13, 1 << 20} {
			v := newMemVFS()
			v.crashAt = crashAt
			v.tearAt = tear
			p, err := openOrCreate("", Options{poisonRecycled: true, UnitSize: 4096, MaxSize: 1 << 24, VFS: v, Checksums: true, Anchored: true})
			var aRoot node.UnitID
			checkpointed := false
			if err != nil {
				// Crashed during Open itself; nothing durable yet.
			} else if root, err := commitGen(t, p, 1); err == nil {
				p.Snapshot()
				aRoot = root
				if err := p.Checkpoint(); err == nil {
					checkpointed = true
					prev := aRoot
					for gen := 2; gen <= 6; gen++ {
						root, err := commitChurn(t, p, gen, prev)
						if err != nil {
							break
						}
						p.Snapshot()
						prev = root
					}
				}
			}
			rv := v.reboot()
			rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: rv, Checksums: true, Anchored: true})
			if err != nil {
				if !checkpointed {
					continue // no anchor ever became durable
				}
				t.Fatalf("crashAt %d tear %d: recovery failed after checkpoint: %v", crashAt, tear, err)
			}
			if checkpointed && rp.Meta().Seq == 1 {
				// Recovery landed on the anchor: its whole state must be
				// intact — the un-anchored bound corrupts exactly here.
				for idx := 0; idx < 2; idx++ {
					b := rp.Unit(aRoot + node.UnitID(idx))
					if b == nil || !bytes.Equal(b[:4096-8], payload(4096, 1, idx)[:4096-8]) {
						t.Fatalf("crashAt %d tear %d: anchor state page %d corrupted by post-anchor churn", crashAt, tear, idx)
					}
				}
			}
			if q := rp.Quarantined(); q != 0 {
				t.Fatalf("crashAt %d tear %d: quarantine from crash alone (%d)", crashAt, tear, q)
			}
			rp.Close()
			if p != nil {
				p.Close()
			}
		}
	}
}

// TestEveryCommitAnchorTracksCommits pins the every-commit mode's
// anchor clause: each commit publishes durably, so between commits the
// anchor equals the committed seq — never lagging as anchored mode's
// does until a checkpoint.
func TestEveryCommitAnchorTracksCommits(t *testing.T) {
	p, _ := openMem(t, Options{poisonRecycled: true})
	for i := 0; i < 5; i++ {
		id, buf := p.AllocRun(1)
		buf[0] = 0x01
		if err := p.Commit(id); err != nil {
			t.Fatal(err)
		}
		if a, s := p.anchorSeq(), p.meta.Seq; a != s {
			t.Fatalf("after commit %d: anchor %d, committed seq %d", i+1, a, s)
		}
	}
}
