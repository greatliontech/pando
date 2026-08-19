package trace

import (
	"fmt"
	"testing"
)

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
