package trace

import (
	"fmt"
	"testing"
)

// TestBulkGenContract pins the bulk corpus's logical-pair contract:
// two same-seed generators yield identical sequences; logicals are
// strictly ascending in byte order (so per-arm encoded keys ascend
// under both engines' orderings — one version per logical means the
// suffix never decides); timestamps strictly increase; the pooled
// payload carries a distinct stamp per pair.
func TestBulkGenContract(t *testing.T) {
	const n = 4096
	a, b := NewBulk(n, 64, 7), NewBulk(n, 64, 7)
	var prevLogical []byte
	var prevTS uint64
	for i := 0; i < n; i++ {
		al, ats, av, aok := a.Next()
		bl, bts, bv, bok := b.Next()
		if !aok || !bok {
			t.Fatal("generator ended early")
		}
		if string(al) != string(bl) || ats != bts || string(av) != string(bv) {
			t.Fatalf("same-seed generators diverge at pair %d", i)
		}
		if prevLogical != nil && string(al) <= string(prevLogical) {
			t.Fatalf("logicals not strictly ascending at pair %d", i)
		}
		if ats <= prevTS && prevTS != 0 {
			t.Fatalf("timestamps not strictly increasing at pair %d", i)
		}
		prevLogical = append(prevLogical[:0], al...)
		prevTS = ats
		if got := int(uint64FromLE(av[:8])); got != i+1 {
			t.Fatalf("payload stamp %d != pair index %d", got, i+1)
		}
	}
	if _, _, _, ok := a.Next(); ok {
		t.Fatal("generator did not end at N")
	}
}

func uint64FromLE(b []byte) uint64 {
	var v uint64
	for i := 7; i >= 0; i-- {
		v = v<<8 | uint64(b[i])
	}
	return v
}

// TestNewRefusesInvalidTxnKnobs pins the no-silent-defaulting guard:
// a zero or negative ResolveDelay/TxnWrites would run a wrong
// workload under a valid-looking echo (no txn records ever, or
// wrapped due values leaking every envelope).
func TestNewRefusesInvalidTxnKnobs(t *testing.T) {
	for _, mut := range []func(*Config){
		func(c *Config) { c.ResolveDelay = 0 },
		func(c *Config) { c.ResolveDelay = -1 },
		func(c *Config) { c.TxnWrites = 0 },
		func(c *Config) { c.TxnWrites = -1 },
		func(c *Config) { c.TxnFrac = 1.5 },
		func(c *Config) { c.IndexChurn = -0.1 },
		func(c *Config) { c.IndexChurn = 1.1 },
		func(c *Config) { c.IndexVal = 1 },
		func(c *Config) { c.IndexVal = 7 },
	} {
		cfg := Default()
		mut(&cfg)
		func() {
			defer func() {
				if recover() == nil {
					t.Fatalf("New accepted invalid config %+v", cfg)
				}
			}()
			New(cfg)
		}()
	}
}

// TestTxnLifecycleConservation replays the generator's intent/ and
// txn/ ops against a map store and pins the lifecycle's conservation
// properties for all reachable knob shapes: every intent-set is
// eventually resolved-or-pending, no delete ever targets a missing
// key (the liveIntents deferral — an earlier resolve must not
// destroy a newer txn's envelope), txn records are set once per
// completed group and cleaned exactly once, committed versions equal
// initiated writes minus pending resolves, and every versioned op in
// a batch carries the batch's one commit TS. Small key spaces force
// heavy same-key intent overlap; ResolveDelay > 1 forces
// cross-batch overlap.
func TestTxnLifecycleConservation(t *testing.T) {
	cases := []struct {
		frac  float64
		delay int
		txw   int
		keys  int
	}{
		{0, 1, 1, 50000},
		{0.5, 1, 1, 50000},
		{1, 1, 1, 50},
		{0.9, 3, 1, 50},
		{1, 1, 8, 200},
		{0.7, 4, 8, 50},
	}
	for _, tc := range cases {
		name := fmt.Sprintf("frac=%v/delay=%d/txw=%d/keys=%d", tc.frac, tc.delay, tc.txw, tc.keys)
		t.Run(name, func(t *testing.T) {
			cfg := Default()
			cfg.LogicalKeys = tc.keys
			cfg.WithChg = true
			cfg.TxnFrac = tc.frac
			cfg.ResolveDelay = tc.delay
			cfg.TxnWrites = tc.txw
			g := New(cfg)

			intents := map[string]bool{}
			txns := map[string]bool{}
			intentSets, txnSets := 0, 0
			for b := 0; b < 400; b++ {
				batch := g.Next()
				var ts uint64
				for _, op := range batch.Ops {
					if op.KS.Versioned() {
						if op.TS == 0 {
							t.Fatal("versioned op with zero TS")
						}
						if ts == 0 {
							ts = op.TS
						} else if op.TS != ts {
							t.Fatalf("two commit TS in one batch: %d and %d", ts, op.TS)
						}
					} else if op.TS != 0 {
						t.Fatal("plain op carries a TS")
					}
					switch op.KS {
					case KSIntent:
						k := string(op.Logical)
						if op.Delete {
							if !intents[k] {
								t.Fatalf("intent delete of missing key %q", k)
							}
							delete(intents, k)
						} else {
							intentSets++
							intents[k] = true
						}
					case KSTxn:
						k := string(op.Logical)
						if op.Delete {
							if !txns[k] {
								t.Fatal("txn-record delete of missing record")
							}
							delete(txns, k)
						} else {
							if txns[k] {
								t.Fatal("txn record set twice")
							}
							txnSets++
							txns[k] = true
						}
					}
				}
			}

			pend0, pend1 := 0, 0
			liveLogicals := map[string]bool{}
			for _, p := range g.pending {
				if p.stage == 0 {
					pend0++
					liveLogicals[fmt.Sprintf("%08x", p.logical)] = true
				} else {
					pend1++
				}
			}
			if int(g.IntentWrites) != intentSets {
				t.Fatalf("intent writes %d != intent sets %d", g.IntentWrites, intentSets)
			}
			if int(g.Writes) != int(g.DocWrites)-pend0 {
				t.Fatalf("committed %d != initiated %d - pending resolves %d", g.Writes, g.DocWrites, pend0)
			}
			if len(intents) != len(liveLogicals) {
				t.Fatalf("live intent keys %d != distinct pending logicals %d", len(intents), len(liveLogicals))
			}
			for k := range intents {
				if !liveLogicals[k] {
					t.Fatalf("live intent %q has no pending resolve (leaked envelope)", k)
				}
			}
			if int(g.TxnRecords) != txnSets {
				t.Fatalf("txn records %d != txn sets %d", g.TxnRecords, txnSets)
			}
			if len(txns) != pend1 {
				t.Fatalf("live txn records %d != pending cleanups %d", len(txns), pend1)
			}
			if tc.frac == 0 && (intentSets > 0 || txnSets > 0) {
				t.Fatal("direct-tail run emitted intent/txn ops")
			}
		})
	}
}

// TestIndexMaintenanceModel pins the diff-based index model
// (IndexChurn): a doc's first write inserts every slot at generation
// 0 with no tombstone; at churn=0 repeat writes emit NO index ops
// (unchanged entries write nothing); at churn=1 every repeat slot
// emits exactly a tombstone version (1-byte envelope) under the
// previously-live key immediately followed by the next generation's
// insert; LiveIndexKey always names the newest insert's key; and
// same-seed generators stay identical across the new draws.
func TestIndexMaintenanceModel(t *testing.T) {
	// TxnFrac 0.5: the resolve path calls emitDoc too — the model's
	// invariants must hold across both callers.
	mk := func(churn float64) Config {
		cfg := Default()
		cfg.LogicalKeys = 4
		cfg.BatchOps = 4
		cfg.WithChg = false
		cfg.TxnFrac = 0.5
		cfg.IndexChurn = churn
		return cfg
	}
	idxOps := func(b Batch) []Op {
		var out []Op
		for _, op := range b.Ops {
			if op.KS == KSIndex {
				out = append(out, op)
			}
		}
		return out
	}
	isTomb := func(op Op) bool { return IsIndexTombstone(op.Val) }

	// Determinism across the new draw structure.
	a, b := New(mk(0.5)), New(mk(0.5))
	for i := 0; i < 50; i++ {
		ab, bb := a.Next(), b.Next()
		if len(ab.Ops) != len(bb.Ops) {
			t.Fatalf("same-seed generators diverge at batch %d", i)
		}
		for j := range ab.Ops {
			x, y := ab.Ops[j], bb.Ops[j]
			if x.KS != y.KS || x.TS != y.TS || x.Delete != y.Delete || string(x.Logical) != string(y.Logical) || string(x.Val) != string(y.Val) {
				t.Fatalf("same-seed generators diverge at batch %d op %d", i, j)
			}
		}
	}

	for _, churn := range []float64{0, 0.05, 0.5, 0.9, 1} {
		g := New(mk(churn))
		live := map[string]bool{} // currently-live index keys
		tombs, inserts := 0, 0
		for i := 0; i < 200; i++ {
			batch := g.Next()
			ops := idxOps(batch)
			for j := 0; j < len(ops); j++ {
				op := ops[j]
				if isTomb(op) {
					tombs++
					if churn == 0 {
						t.Fatalf("churn=0 emitted a tombstone at batch %d", i)
					}
					// A tombstone must consume a LIVE key and be
					// immediately followed by an insert (the
					// replacement pair).
					if !live[string(op.Logical)] {
						t.Fatalf("tombstone at batch %d targets a key that is not live", i)
					}
					delete(live, string(op.Logical))
					if j+1 >= len(ops) || isTomb(ops[j+1]) {
						t.Fatalf("tombstone at batch %d not followed by its replacement insert", i)
					}
					if string(ops[j+1].Logical) == string(op.Logical) {
						t.Fatalf("batch %d: replacement insert reuses the tombstoned key — the value generation did not advance", i)
					}
					continue
				}
				inserts++
				// An insert must mint a NEW key: re-inserting a live
				// key means a churned slot skipped its tombstone.
				if live[string(op.Logical)] {
					t.Fatalf("batch %d re-inserts a live index key without a tombstone", i)
				}
				live[string(op.Logical)] = true
			}
		}
		// Conservation: with 4 docs x 2 slots, first writes insert
		// exactly 8 untombstoned keys; every later insert consumes
		// one tombstone (churn=1) or never happens (churn=0). The
		// live set always holds exactly 8 keys.
		if inserts-tombs != 8 || len(live) != 8 {
			t.Fatalf("churn=%v: inserts=%d tombs=%d live=%d — the tombstone/insert pairing does not conserve (want inserts-tombs=8, live=8)", churn, inserts, tombs, len(live))
		}
		if churn == 0 && inserts != 8 {
			t.Fatalf("churn=0: %d inserts, want exactly the 8 first-write inserts", inserts)
		}
		if churn == 1 && tombs == 0 {
			t.Fatalf("churn=1 produced no tombstones over 200 batches")
		}
		// LiveIndexKey agreement: the generator's own derivation must
		// name exactly the live keys the op stream produced.
		for logical := uint32(0); logical < 4; logical++ {
			for x := 0; x < 2; x++ {
				if k := string(g.LiveIndexKey(logical, x)); !live[k] {
					t.Fatalf("churn=%v: LiveIndexKey(%d,%d) names a key the op stream did not leave live", churn, logical, x)
				}
			}
		}
	}
}

// TestVisibleEntry pins the read funnels' visibility rule at its one
// home: index tombstones are invisible, every other newest version —
// including a zero-byte non-covering index value and tombstone-shaped
// bytes in OTHER keyspaces — is visible.
func TestVisibleEntry(t *testing.T) {
	if VisibleEntry(KSIndex, IndexTombstoneMarker) {
		t.Fatal("an index tombstone is visible")
	}
	if !VisibleEntry(KSIndex, nil) {
		t.Fatal("a zero-byte non-covering index value is invisible")
	}
	if !VisibleEntry(KSIndex, []byte{0x01}) {
		t.Fatal("a covering-format marker is invisible")
	}
	if !VisibleEntry(KSData, []byte{0x00}) {
		t.Fatal("a tombstone-shaped DATA value is invisible — the skip must be index-scoped")
	}
}
