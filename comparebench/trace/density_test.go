package trace

import (
	"strconv"
	"testing"
)

// TestDocVersionDensity measures the hot/cold version-split
// direction's gate quantity: the fraction of hot doc-tree leaf
// bytes holding NON-NEWEST versions under emulated retention — the
// mass a history-store split would move out of the hot tree. The
// projected hot-page reduction is DEFINITIONALLY this fraction
// under the equal-fill model (removing the bytes shrinks leaves
// proportionally; branch effects second-order) — it is not an
// independent measurement.
//
// The trace models no version GC, so retention is emulated with the
// MVCC retention rule: at watermark ts_w every version with
// TS > ts_w is retained plus the NEWEST version with TS <= ts_w —
// the version a read at the watermark needs. (protodb's GC-policy
// wording, read literally, would also prune that boundary version;
// the rule here keeps it.) Brackets sweep the retained window in
// batches; the stationary quantity is the bracketed fraction —
// the infinite bracket grows with run length and is reported as
// the no-GC ceiling, not as steady state. The deciding ratio is
// retained-writes over live keys: frac ~= 1 - K/R.
//
// Bytes are pando's stored hot form per version: len(logical) +
// SuffixWidth-byte suffix + len(val) (Pebble's framing differs by a
// constant per version, which cancels in the fraction). The trace
// writes no doc-keyspace deletes — doc tombstone versions are an
// unmodeled axis (results/README.md) that would RAISE the fraction
// (a tiny tombstone newest over full-payload history). The
// conservation tally catches loss or duplication in the per-key
// map against the op-level counters.
func TestDocVersionDensity(t *testing.T) {
	const suffix = 12
	runs := []int{30_000, 120_000}
	if testing.Short() {
		runs = []int{30_000}
	}
	for _, run := range runs {
		cfg := Default()
		cfg.TxnFrac = 0.9 // the r2 reference posture (tf09)
		g := New(cfg)
		type ver struct {
			ts    uint64
			bytes int
		}
		perKey := map[string][]ver{}
		var opCount, opBytes int
		var batchTS []uint64
		var lastTS uint64
		for range run {
			b := g.Next()
			// The batch's commit TS: one HLC per batch (the trace's
			// B2 shape) — every versioned op must carry the same TS,
			// asserted rather than assumed since the watermark walk
			// rests on it. A batch with no doc op (all writes routed
			// through pending intents) carries the previous TS
			// forward: its watermark is the last doc-visible one.
			ts := lastTS
			first := true
			for _, op := range b.Ops {
				if op.KS != KSData {
					continue
				}
				if !first && op.TS != ts {
					t.Fatalf("two commit TS in one batch: %d and %d", ts, op.TS)
				}
				first = false
				ts = op.TS
				sz := len(op.Logical) + suffix + len(op.Val)
				if vs := perKey[string(op.Logical)]; len(vs) > 0 && vs[len(vs)-1].ts > op.TS {
					t.Fatalf("version TS not monotone for a key: %d after %d — the retained-suffix walk below would be wrong", op.TS, vs[len(vs)-1].ts)
				}
				perKey[string(op.Logical)] = append(perKey[string(op.Logical)], ver{ts: op.TS, bytes: sz})
				opCount++
				opBytes += sz
			}
			lastTS = ts
			batchTS = append(batchTS, ts)
		}
		var keyCount, verCount, verBytes int
		for _, vs := range perKey {
			keyCount++
			verCount += len(vs)
			for _, v := range vs {
				verBytes += v.bytes
			}
		}
		if verCount != opCount || verBytes != opBytes {
			t.Fatalf("tallies diverge: %d/%d versions, %d/%d bytes", verCount, opCount, verBytes, opBytes)
		}
		if keyCount == 0 || verCount < keyCount {
			t.Fatalf("degenerate corpus: %d keys, %d versions", keyCount, verCount)
		}
		// Count anchors: the key population is exact at the long
		// run; the version count is the write count minus only the
		// intents still unresolved at the end — a config-relative
		// band, since the in-flight tail depends on the resolve
		// schedule.
		if run == 120_000 && keyCount != cfg.LogicalKeys {
			t.Fatalf("key population %d, want %d", keyCount, cfg.LogicalKeys)
		}
		if slack := run*cfg.BatchOps - verCount; slack < 0 || slack > 10*cfg.BatchOps {
			t.Fatalf("version count %d vs %d writes: in-flight slack %d out of range", verCount, run*cfg.BatchOps, slack)
		}
		// Retention brackets in batches; 0 marks the infinite bracket.
		// ts_w is the TS of the last batch BEFORE the retained window
		// (the last `retain` batches), so retained-per-key = every
		// version with TS > ts_w PLUS the newest with TS <= ts_w.
		// run/60 sits at the gate's crossover (W_in = (2/3)K writes),
		// so the sweep measures the crossing rather than
		// interpolating it.
		for _, retain := range []int{0, run / 4, run / 24, run / 60, 1000} {
			var ts_w uint64
			if retain > 0 && retain < len(batchTS)-1 {
				ts_w = batchTS[len(batchTS)-retain-1]
			}
			var totalBytes, newestBytes int
			for _, vs := range perKey {
				// Versions arrive in TS order (asserted above), so
				// the retained set is the suffix from the newest
				// version at-or-below the watermark — the version a
				// read at the watermark needs, which MVCC GC keeps.
				start := len(vs) - 1
				for start > 0 && vs[start-1].ts > ts_w {
					start--
				}
				if start > 0 && vs[start].ts > ts_w {
					start-- // include the newest <= ts_w
				}
				for i := start; i < len(vs); i++ {
					totalBytes += vs[i].bytes
				}
				newestBytes += vs[len(vs)-1].bytes
			}
			frac := 1 - float64(newestBytes)/float64(totalBytes)
			if frac <= 0 || frac >= 1 {
				t.Fatalf("fraction %.3f outside (0,1)", frac)
			}
			label := "inf"
			if retain > 0 {
				label = strconv.Itoa(retain)
			}
			t.Logf("run=%d retain=%s: keys=%d versions=%d (%.1f/key), hot bytes=%d, non-newest fraction=%.3f (projected hot-page reduction ~%.0f%%)",
				run, label, keyCount, verCount, float64(verCount)/float64(keyCount), totalBytes, frac, frac*100)
			// The gate assertion sits on a STATIONARY realistic-
			// retention bracket (a minute-scale window), not the
			// infinite bracket, which grows with run length.
			if run == 120_000 && retain == 30_000 && frac < 0.40 {
				t.Fatalf("minute-scale-retention fraction %.3f below the ledger gate's 0.40 — the recorded disposition is stale, re-derive it", frac)
			}
			// Rule anchors: pin the retention rule itself — dropping
			// the newest-at-watermark version (the strictly-above-
			// only rule) or shifting the watermark moves these cells
			// far outside their bands while leaving the infinite
			// bracket untouched. The 30k pair keeps the -short mode
			// assertion-bearing.
			if run == 120_000 && retain == 5000 && (frac < 0.55 || frac > 0.70) {
				t.Fatalf("rule anchor moved: retain=5000 fraction %.3f outside [0.55, 0.70]", frac)
			}
			if run == 30_000 && retain == 7500 && (frac < 0.65 || frac > 0.75) {
				t.Fatalf("rule anchor moved: 30k retain=7500 fraction %.3f outside [0.65, 0.75]", frac)
			}
			if run == 30_000 && retain == 1000 && (frac < 0.20 || frac > 0.30) {
				t.Fatalf("rule anchor moved: 30k retain=1000 fraction %.3f outside [0.20, 0.30]", frac)
			}
		}
	}
}
