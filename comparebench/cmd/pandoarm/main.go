// pandoarm runs the pando side of the comparison suite's Measurement 1
// (write amplification under the apply-batch pattern) and Measurement 2
// (space amplification under a long-lived pin) over the synthetic
// protodb trace. Physical bytes come from the engine's own accounting
// (Stats.WrittenBytes — pages incl. map windows, meta slots), per the
// suite's method contract (comparebench/results/README.md §Method);
// the Pebble arm reports its own
// Metrics (WAL + flush + compaction bytes) symmetrically. pando does
// not compress; the trace's payloads are rng-filled so a compressing
// rival is not handed artificially compressible bytes.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"maps"
	"os"
	"runtime/pprof"
	"slices"
	"strings"
	"time"

	pando "github.com/greatliontech/pando"
	"github.com/greatliontech/pando/comparebench/harness"
	"github.com/greatliontech/pando/comparebench/trace"
)

func main() {
	path := flag.String("path", "compare.pando", "db path")
	batches := flag.Int("batches", 20000, "apply batches to run (> 0)")
	epsilon := flag.String("epsilon", "off", "off|mid|high buffering dial")
	epsilonTrees := flag.String("epsilon-trees", "all", "which versioned trees the epsilon dial applies to: all|index|data (per-tree buffering is a load-bearing engine feature; index-only is the attribution-guided experiment). index|data scope the dial to that ONE tree — other versioned trees keep versioned encoding but no dial. Needs -epsilon != off")
	// Flag names and output labels (reused-pages=, tree-pages:) keep
	// their page-era spellings so comparebench/results/* stays
	// grep/diff-comparable across the corpus; help text says units.
	pageSize := flag.Int("pagesize", 4096, "allocation unit size in bytes")
	anchored := flag.Bool("anchored", true, "anchored sync (the raft posture)")
	ckptEvery := flag.Int("checkpoint-every", 64, "anchored mode: checkpoint cadence in batches (advances the reclaim floor; without it no page is ever reused)")
	pin := flag.Duration("pin", 0, "hold a snapshot for this long mid-run (measurement 2)")
	maint := flag.Bool("maintenance", false, "run the engine's background maintenance loop (measurement 2 needs active compaction/release)")
	maintInterval := flag.Duration("maint-interval", 50*time.Millisecond, "maintenance tick interval")
	maintBudget := flag.Int("maint-budget", 512, "maintenance compaction budget (units per step)")
	sampleEvery := flag.Int("sample-every", 0, "sample file size every N batches (0 = batches/200) for the growth series")
	seriesOut := flag.String("series-out", "", "write the (batch,size) series as CSV to this file")
	withChg := flag.Bool("with-chg", false, "trace writes a change-feed entry per doc write (changed-since-T needs it; NOT write-amp-comparable with runs without it)")
	readPhase := flag.Bool("read-phase", false, "after the write run: logical-range scans and (with -with-chg) a changed-since-T scan")
	scanCount := flag.Int("scan-count", 2000, "read phase: number of logical-range scans")
	scanSpan := flag.Int("scan-span", 50, "read phase: logical keys per scan (the LSM merge-overhead axis)")
	chgHorizonFrac := flag.Float64("chg-horizon-frac", 0.10, "read phase: changed-since horizon as a trailing fraction of the run (the catch-up-depth axis)")
	pointCount := flag.Int("point-count", 2000, "read phase: number of point reads per read_ts variant (probes are hash-scattered and may repeat a key)")
	pastFrac := flag.Float64("past-frac", 0.5, "read phase: the past read_ts as a fraction of the HLC span (the version-depth / time-travel axis)")
	txnFrac := flag.Float64("txn-frac", 0, "share of doc writes routed through the replicated intent tail (intent set -> resolve+delete+txn record; NOT write-amp-comparable across different values)")
	txnWrites := flag.Int("txn-writes", 1, "intent writes per transaction record (the txn-record-churn bracket knob)")
	indexChurn := flag.Float64("index-churn", 0.5, "per-slot probability a repeat doc write changed that indexed value (diff-based maintenance: churn = tombstone version + new-key insert, unchanged = nothing; a bracket knob — runs with different values are NOT index-volume-comparable)")
	sidecarDepth := flag.Int("sidecar-depth", 1, "sidecar chain bound under -epsilon high (1 = the single-sidecar shape; k = spill chains of up to k pages — the deep-buffering axis)")
	indexVal := flag.Int("index-val", 24, "index entry value bytes: 0 = the contract's empty non-covering value, >= 8 = a covering blob (default 24 — the covering model); bracket {0, 24} when gating on index volume; runs differing here are NOT index-volume-comparable")
	bulk := flag.Int("bulk", 0, "bulk-build mode: Load this many sorted pairs through the fresh-region builder and exit (the snapshot-install shape; rival: Pebble SST ingest)")
	bulkPayload := flag.Int("bulk-payload", 512, "bulk mode: payload bytes per pair")
	cpuProfile := flag.String("cpuprofile", "", "write a CPU profile of the run to this file (the whole process: batch loop, maintenance ticks, checkpoints)")
	reclaimSeries := flag.String("reclaim-series", "", "write a per-sample reclaim-economy CSV (batch, latency-window p50, chain/pool shape, work-counter deltas) to this file — the sub-block cost-analysis surface; the sampling round-trips ride inside the run's elapsed time, so throughput is NOT comparable to a run without it")
	nodeSize := flag.Int("node-size", 0, "node size in bytes for every tree EXCEPT the index tree (0 = the unit; must be unit x 2^k, at most 64KiB) — per-tree geometry: keeps non-index trees at the baseline node size while the unit drops")
	indexNodeSize := flag.Int("index-node-size", 0, "node size in bytes for the INDEX tree (0 = the unit) — the geometry adoption axis; runs differing here are NOT index-volume-comparable")
	flag.Parse()
	if *cpuProfile != "" {
		f, err := os.Create(*cpuProfile)
		if err != nil {
			panic(err)
		}
		if err := pprof.StartCPUProfile(f); err != nil {
			panic(err)
		}
		defer func() {
			pprof.StopCPUProfile()
			f.Close()
		}()
	}
	// An explicitly set -bulk <= 0 must not silently fall through to a
	// full batch run (a scripted "-bulk 0" reading as "run the batch
	// benchmark" is a footgun, not a mode switch).
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "bulk" && *bulk <= 0 {
			panic("-bulk must be > 0 when set")
		}
	})
	if *bulk > 0 {
		// Bulk mode is one sorted install; the batch-run knobs do not
		// apply, and silently ignoring an EXPLICITLY SET one would
		// accept configs batch mode refuses (defaults are fine —
		// AllowFlags walks only flags the user passed, and refuses
		// any outside the allow list by construction).
		harness.AllowFlags(map[string]bool{
			"path": true, "bulk": true, "bulk-payload": true, "pagesize": true,
		}, "bulk mode takes only -path, -bulk, -bulk-payload, -pagesize")
		if *bulkPayload < 8 {
			panic("bulk-payload must be >= 8 (the per-pair uniqueness stamp is 8 bytes)")
		}
		runBulk(*path, *bulk, *bulkPayload, *pageSize)
		return
	}
	harness.RejectFlags(map[string]bool{
		"bulk-payload": true,
	}, "batch mode does not take bulk-mode flags")
	if *batches <= 0 {
		panic("batches must be > 0")
	}
	if *chgHorizonFrac <= 0 || *chgHorizonFrac > 1 {
		panic("chg-horizon-frac must be in (0, 1]")
	}
	if *pastFrac <= 0 || *pastFrac > 1 {
		panic("past-frac must be in (0, 1]")
	}
	if *pointCount <= 0 {
		panic("point-count must be > 0")
	}
	switch *epsilon {
	case "off", "mid", "high":
	default:
		// Validated before os.Remove: a typo'd dial must not destroy
		// the prior file (the buffered-config switch below re-checks
		// only as belt).
		panic("epsilon: off|mid|high")
	}
	switch *epsilonTrees {
	case "all", "index", "data":
	default:
		panic("epsilon-trees: all|index|data")
	}
	// A scoping knob that cannot act must be refused, not echoed.
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "epsilon-trees" && *epsilon == "off" {
			panic("-epsilon-trees needs -epsilon mid|high (with the dial off it scopes nothing)")
		}
		if f.Name == "sidecar-depth" && *epsilon != "high" {
			panic("-sidecar-depth needs -epsilon high (only the high dial links sidecars)")
		}
		if f.Name == "sidecar-depth" && (*sidecarDepth < 1 || *sidecarDepth > 255) {
			panic("-sidecar-depth must be in [1, 255] (0 would silently run a no-sidecar arm under the high dial)")
		}
	})
	if *epsilonTrees != "all" {
		// The scoping enum hard-codes the versioned pair; a NEW
		// versioned keyspace must force a decision here rather than
		// silently receiving no dial.
		for _, ks := range trace.Keyspaces() {
			if ks.Versioned() && ks != trace.KSData && ks != trace.KSIndex {
				panic("epsilon-trees scoping predates a new versioned keyspace — extend the enum")
			}
		}
	}
	if *pin > 0 && *batches < 2 {
		panic("a pin needs at least 2 batches (one pre-pin)")
	}

	_ = os.Remove(*path)
	opt := pando.Options{Anchored: *anchored, UnitSize: *pageSize}
	if *maint {
		opt.Maintenance = &pando.MaintenanceOptions{Interval: *maintInterval, CompactBudget: *maintBudget}
	}
	db, err := pando.Create(*path, opt, nil)
	must(err)
	buffered := pando.TreeConfig{SuffixWidth: 12}
	switch *epsilon {
	case "off":
	case "mid":
		buffered.Branch = pando.BranchBuffered
		buffered.BufferFence = true
	case "high":
		buffered.Branch = pando.BranchBuffered
		buffered.BufferFence = true
		buffered.SidecarDepth = uint8(*sidecarDepth)
	default:
		panic("epsilon: off|mid|high")
	}
	plain := pando.TreeConfig{SuffixWidth: 12}
	cfgFor := func(ks trace.Keyspace) pando.TreeConfig {
		switch *epsilonTrees {
		case "index":
			if ks != trace.KSIndex {
				return plain
			}
		case "data":
			if ks != trace.KSData {
				return plain
			}
		}
		return buffered
	}
	expFor := func(size int) uint8 {
		if size == 0 {
			return 0
		}
		if size%*pageSize != 0 {
			must(fmt.Errorf("node size %d is not a multiple of the unit %d", size, *pageSize))
		}
		q := size / *pageSize
		exp := uint8(0)
		for q > 1 {
			if q%2 != 0 {
				must(fmt.Errorf("node size %d over unit %d is not a power-of-two multiple", size, *pageSize))
			}
			q /= 2
			exp++
		}
		return exp
	}
	must(db.Update(func(tx *pando.Tx) error {
		// The tree set derives from the trace's own keyspace table —
		// versioned keyspaces get the suffix/epsilon config, the rest
		// are plain. Unused trees (chg without -with-chg) stay empty:
		// a few registry bytes, symmetric to Pebble's prefix layout
		// carrying every class in one keyspace.
		for _, ks := range trace.Keyspaces() {
			tc := pando.TreeConfig{}
			if ks.Versioned() {
				tc = cfgFor(ks)
			}
			// Per-tree node geometry: the index tree declares its own
			// node size; every other tree keeps the baseline size.
			if ks == trace.KSIndex {
				tc.NodeSizeExp = expFor(*indexNodeSize)
			} else {
				tc.NodeSizeExp = expFor(*nodeSize)
			}
			if _, err := tx.CreateTree(trace.PandoTree(ks), tc); err != nil {
				return err
			}
		}
		return nil
	}))

	tcfg := trace.Default()
	tcfg.WithChg = *withChg
	tcfg.TxnFrac = *txnFrac
	tcfg.TxnWrites = *txnWrites
	tcfg.IndexChurn = *indexChurn
	tcfg.IndexVal = *indexVal
	gen := trace.New(tcfg)
	// Measurement 2(c): the latency effect of the pin is a windowed
	// question — one series per phase.
	preLat, pinLat, postLat := &harness.Latencies{}, &harness.Latencies{}, &harness.Latencies{}
	ckptLat := &harness.Latencies{}
	var logicalBytes, contentBytes uint64
	physStart := db.Stats().WrittenBytes
	start := time.Now()
	var snap *pando.Snapshot
	var pinAt, pinReleased time.Time
	var sizeAtPin, sizeAtRelease int64
	var releaseDrain time.Duration
	pinBatch := -1
	if *pin > 0 {
		// At least one pre-pin batch: the headline latency line is the
		// pre-pin window and must never be empty when a pin ran.
		pinBatch = max(*batches/4, 1)
	}
	releaseBatch := -1
	release := func(atBatch int) {
		c0 := time.Now()
		must(snap.Close())
		releaseDrain = time.Since(c0)
		snap = nil
		pinReleased = time.Now()
		releaseBatch = atBatch
		st, _ := os.Stat(*path)
		sizeAtRelease = st.Size()
	}
	se := *sampleEvery
	if se <= 0 {
		se = max(*batches/200, 1)
	}
	var sizes []harness.Sample
	var reclaimCSV []string
	var lastRM pando.ReclaimMetrics
	var winLat harness.Latencies
	if *reclaimSeries != "" {
		reclaimCSV = append(reclaimCSV, "# row 0's deltas are since-open (creation included), not a window; p50 is the window before the sample (row 0 has none)")
		reclaimCSV = append(reclaimCSV, "batch,p50,segments,listed_entries,listed_units,chain_entries,chain_units,markers,pool_runs,pool_units,pulls,blocked_moves,frontier_allocs,pool_serves")
	}
	for i := 0; i < *batches; i++ {
		// The sample at i is PRE-batch (like sizeAtPin/sizeAtRelease),
		// so the sample at pinBatch belongs to the during-pin window.
		// Growth inside the <= 2*se batches straddling the release
		// falls in no window — the fit windows are conservative.
		if i%se == 0 {
			st, _ := os.Stat(*path)
			sizes = append(sizes, harness.Sample{Batch: i, Size: st.Size()})
			if *reclaimSeries != "" {
				m, err := db.ReclaimMetricsNow()
				must(err)
				reclaimCSV = append(reclaimCSV, fmt.Sprintf("%d,%s,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d",
					i, winLat.PercentileStr(0.5),
					m.Segments, m.ListedEntries, m.ListedUnits, m.ChainEntries, m.ChainUnits, m.Markers,
					m.PoolRuns, m.PoolUnits,
					m.Pulls-lastRM.Pulls, m.BlockedMoves-lastRM.BlockedMoves,
					m.FrontierAllocs-lastRM.FrontierAllocs, m.PoolServes-lastRM.PoolServes))
				lastRM = m
				winLat = harness.Latencies{}
			}
		}
		if i == pinBatch {
			s, err := db.Snapshot()
			must(err)
			snap = s
			pinAt = time.Now()
			st, _ := os.Stat(*path)
			sizeAtPin = st.Size()
		}
		if snap != nil && time.Since(pinAt) > *pin {
			release(i)
		}
		b := gen.Next()
		// Encode outside the timed region (key generation sat outside
		// it before the logical-op model too). The arm accumulates its
		// own logical bytes: per-arm encoding, per-arm denominator
		// (comparebench/results/README.md §Encoding fidelity). A
		// delete contributes its key bytes only (Val nil).
		keys := make([][]byte, len(b.Ops))
		for j, op := range b.Ops {
			keys[j] = trace.PandoKey(nil, op)
			logicalBytes += uint64(len(keys[j]) + len(op.Val))
			contentBytes += uint64(len(op.Logical) + len(op.Val))
		}
		t0 := time.Now()
		must(db.Update(func(tx *pando.Tx) error {
			// One tree lookup per keyspace per tx, not per op (the
			// Pebble arm has no per-op routing cost to mirror).
			var trees [trace.KSTxn + 1]*pando.Tree
			lookup := func(ks trace.Keyspace) (*pando.Tree, error) {
				if trees[ks] != nil {
					return trees[ks], nil
				}
				tr, err := tx.Tree(trace.PandoTree(ks))
				if err == nil {
					trees[ks] = tr
				}
				return tr, err
			}
			for j, op := range b.Ops {
				tr, err := lookup(op.KS)
				if err != nil {
					return err
				}
				if op.Delete {
					found, err := tr.Delete(keys[j])
					if err != nil {
						return err
					}
					// The trace only deletes live keys (the intent
					// refcount defers the delete to the last pending
					// resolve), so a miss is a key-encoding or engine
					// delete fault, never workload noise.
					if !found {
						panic("delete of missing key — encoder/engine delete fault")
					}
					continue
				}
				if err := tr.Put(keys[j], op.Val); err != nil {
					return err
				}
			}
			return nil
		}))
		if *anchored && *ckptEvery > 0 && (i+1)%*ckptEvery == 0 {
			// The checkpoint's fsync pair IS the durability cost of the
			// batches since the last anchor: attributed to the batch
			// that triggered it, so the reported distribution carries
			// durable semantics — directly comparable to a rival whose
			// sync cost sits inside its commit call (the method
			// contract's stack-view guard). The checkpoint series is also
			// reported separately.
			c0 := time.Now()
			must(db.Checkpoint())
			ckptLat.Add(time.Since(c0))
		}
		d := time.Since(t0)
		if *reclaimSeries != "" {
			winLat.Add(d)
		}
		switch {
		case pinBatch < 0 || i < pinBatch:
			preLat.Add(d)
		case snap != nil:
			pinLat.Add(d)
		default:
			postLat.Add(d)
		}
	}
	if snap != nil {
		// A pin outliving the run releases here, so the release fields
		// are always set when a pin ran (releaseBatch = the run's end:
		// no post-release window exists in-run, and the report says so).
		release(*batches)
	}
	must(db.Checkpoint())
	elapsed := time.Since(start)
	stats := db.Stats()
	phys := stats.WrittenBytes - physStart

	// The read phase (Measurement 3, the MVCC read funnel —
	// comparebench/results/README.md §The measurements), over
	// the freshly written dataset, before Close.
	var readLines []string
	var sizeBeforeRead int64
	if *readPhase {
		if fst, err := os.Stat(*path); err == nil {
			sizeBeforeRead = fst.Size()
		}
		hz := harness.ReadHorizons(gen, *pastFrac, *chgHorizonFrac)
		// Probe derivations live in the trace package — one home, so
		// the two arms' probe streams cannot drift.
		scanProbe, pointProbe := gen.ScanProbe, gen.PointProbe

		// The MVCC collapse scan at read_ts (mvcc.md §Scan reads):
		// land on a logical key's newest version <= read_ts, then
		// advance to the next logical key's newest version; when the
		// landed version is newer than read_ts, re-seek within that
		// logical at read_ts (the funnel's clamp — a no-op at
		// read_ts=now). WARM posture: the write run just touched
		// this data; resident-read numbers, equally warm both arms.
		scanWalk := func(ks trace.Keyspace, readTs uint64, visit func(k, v []byte)) func(c *pando.Cursor, probe []byte) (int, error) {
			return func(c *pando.Cursor, probe []byte) (int, error) {
				n, live := 0, 0
				ok := c.SeekGE(trace.PandoKey(nil, trace.Op{KS: ks, Logical: probe, TS: readTs}))
				for ok && n < *scanSpan {
					k := c.Key()
					logical, ts := trace.PandoDecodeVersioned(k)
					if ts > readTs {
						// Newer than the read horizon: clamp to this
						// logical's first visible version (strictly
						// forward: invert(ts) < invert(readTs)).
						ok = c.SeekGE(trace.PandoKey(nil, trace.Op{KS: ks, Logical: append([]byte(nil), logical...), TS: readTs}))
						continue
					}
					v, err := c.Value()
					if err != nil {
						return live, err
					}
					if visit != nil {
						// The fingerprint oracle sees the RAW walk,
						// tombstones included (cross-arm identical).
						visit(k, v)
					}
					// A dead logical consumes span but is not a
					// visible entry (trace.VisibleEntry — the one home
					// for the contract's tombstone skip).
					if trace.VisibleEntry(ks, v) {
						live++
					}
					n++
					ok = c.NextLogical()
				}
				return live, c.Err()
			}
		}
		runScan := func(class string, ks trace.Keyspace, probeAt func(int) []byte, label string, readTs uint64) int {
			lat := &harness.Latencies{}
			entries := 0
			walk := scanWalk(ks, readTs, nil)
			tree := trace.PandoTree(ks)
			s0 := time.Now()
			for r := 0; r < *scanCount; r++ {
				probe := probeAt(r)
				t0 := time.Now()
				must(db.View(func(tx *pando.Tx) error {
					tr, err := tx.Tree(tree)
					if err != nil {
						return err
					}
					n, err := walk(tr.Cursor(), probe)
					entries += n
					return err
				}))
				lat.Add(time.Since(t0))
			}
			readLines = append(readLines, harness.ScanLine(class, label, *scanCount, *scanSpan, entries, lat, time.Since(s0)))
			return entries
		}
		pastLabel := fmt.Sprintf("read_ts=past %.0f%%", *pastFrac*100)
		scanEntries := runScan("logical-scan", trace.KSData, scanProbe, "read_ts=now", hz.Now)
		scanPastEntries := runScan("logical-scan", trace.KSData, scanProbe, pastLabel, hz.Past)
		// The index-read class (Measurement 3): collapse scans over the
		// INDEX tree — the read path index buffering taxes. Probes
		// derive term hashes the same way the trace writes them.
		idxProbe := gen.IndexProbe
		idxEntries := runScan("index-scan", trace.KSIndex, idxProbe, "read_ts=now", hz.Now)
		idxPastEntries := runScan("index-scan", trace.KSIndex, idxProbe, pastLabel, hz.Past)

		// Point reads at read_ts (mvcc.md §Snapshot reads): a
		// per-read View + tree lookup + cursor + seek-key build —
		// what a protodb-on-pando Get would pay per call (protodb's
		// Pebble Get likewise opens and closes an iterator per call;
		// neither arm pools). Hit test is EQUALITY on the logical
		// part — sound because the doc keyspace is fixed-width 8-hex
		// (a variable-width logical that prefixes another would need
		// a separator, as protodb's real keyspaces have). Misses are
		// real at past read_ts; their count is a cross-arm oracle.
		pointOnce := func(c *pando.Cursor, logical []byte, readTs uint64) (v []byte, hit bool, err error) {
			ok := c.SeekGE(trace.PandoKey(nil, trace.Op{KS: trace.KSData, Logical: logical, TS: readTs}))
			if !ok {
				return nil, false, c.Err()
			}
			kl, _ := trace.PandoDecodeVersioned(c.Key())
			if !bytes.Equal(kl, logical) {
				return nil, false, c.Err()
			}
			v, err = c.Value()
			return v, true, err
		}
		runPoint := func(label string, readTs uint64) {
			hitLat, missLat := &harness.Latencies{}, &harness.Latencies{}
			hits, misses := 0, 0
			s0 := time.Now()
			for r := 0; r < *pointCount; r++ {
				probe := pointProbe(r)
				t0 := time.Now()
				var hit bool
				must(db.View(func(tx *pando.Tx) error {
					tr, err := tx.Tree("data")
					if err != nil {
						return err
					}
					_, h, err := pointOnce(tr.Cursor(), probe, readTs)
					hit = h
					return err
				}))
				d := time.Since(t0)
				if hit {
					hits++
					hitLat.Add(d)
				} else {
					misses++
					missLat.Add(d)
				}
			}
			readLines = append(readLines, harness.PointLine(label, hits, misses, hitLat, missLat, time.Since(s0)))
		}
		runPoint("read_ts=now", hz.Now)
		runPoint(fmt.Sprintf("read_ts=past %.0f%%", *pastFrac*100), hz.Past)
		readLines = append(readLines, "point-read posture: per-read View+Tree+Cursor with the seek key built inside the timed window — the production per-call Get shape; no cursor or txn reuse across reads")

		chgN := 0
		if *withChg {
			// changed-since-T: one forward scan of the chg tree's
			// trailing fraction — the change-feed catch-up shape. The
			// scan touches every value (a rival feed carries payload).
			t0 := time.Now()
			must(db.View(func(tx *pando.Tx) error {
				tr, err := tx.Tree("chg")
				if err != nil {
					return err
				}
				c := tr.Cursor()
				for ok := c.SeekGE(trace.ChgHorizon(hz.Chg)); ok; ok = c.Next() {
					if _, err := c.Value(); err != nil {
						return err
					}
					chgN++
				}
				return c.Err()
			}))
			d := time.Since(t0)
			rate := "n/a"
			if d > 0 && chgN > 0 {
				rate = fmt.Sprintf("%.0f", float64(chgN)/d.Seconds())
			}
			readLines = append(readLines, fmt.Sprintf(
				"changed-since-T (warm, trailing %.0f%%): %d entries in %s, %s entries/s",
				*chgHorizonFrac*100, chgN, d, rate))
		}

		// Untimed verification pass, same probes, all read classes:
		// the cross-arm fingerprints (hashing inside the timed loops
		// measurably inflates per-key latency). Each class's record
		// count must equal its timed pass's count — the two passes
		// walk the same probes over an unchanged store, so a mismatch
		// is a walk fault, not noise.
		scanFP, scanPastFP := harness.NewFingerprint(), harness.NewFingerprint()
		idxFP, idxPastFP := harness.NewFingerprint(), harness.NewFingerprint()
		pointFP, pointPastFP := harness.NewFingerprint(), harness.NewFingerprint()
		chgFP := harness.NewFingerprint()
		scanN, scanPastN, idxN, idxPastN, pointN, pointPastN, chgVN := 0, 0, 0, 0, 0, 0, 0
		verifyScan := func(ks trace.Keyspace, probeAt func(int) []byte, readTs uint64, fp *harness.Fingerprint, n *int) {
			// The fingerprint records the RAW walk (tombstones
			// included — cross-arm identical); the count mirrors the
			// timed pass's VISIBLE entries via the walk's return.
			walk := scanWalk(ks, readTs, func(k, v []byte) {
				kl, _ := trace.PandoDecodeVersioned(k)
				fp.AddRecord(kl, v)
			})
			tree := trace.PandoTree(ks)
			for r := 0; r < *scanCount; r++ {
				probe := probeAt(r)
				must(db.View(func(tx *pando.Tx) error {
					tr, err := tx.Tree(tree)
					if err != nil {
						return err
					}
					got, err := walk(tr.Cursor(), probe)
					*n += got
					return err
				}))
			}
		}
		verifyScan(trace.KSData, scanProbe, hz.Now, scanFP, &scanN)
		verifyScan(trace.KSData, scanProbe, hz.Past, scanPastFP, &scanPastN)
		verifyScan(trace.KSIndex, idxProbe, hz.Now, idxFP, &idxN)
		verifyScan(trace.KSIndex, idxProbe, hz.Past, idxPastFP, &idxPastN)
		if scanN != scanEntries || scanPastN != scanPastEntries || idxN != idxEntries || idxPastN != idxPastEntries {
			panic(fmt.Sprintf("read verification mismatch: scan %d!=%d scan-past %d!=%d idx %d!=%d idx-past %d!=%d",
				scanN, scanEntries, scanPastN, scanPastEntries, idxN, idxEntries, idxPastN, idxPastEntries))
		}
		// A miss folds as (probe, 1-byte marker): doc values are
		// >= DocMin bytes, so the marker cannot collide with a real
		// value and a spurious empty-value hit on one arm cannot
		// fingerprint like a miss on the other.
		missMark := []byte{0x00}
		verifyPoint := func(readTs uint64, fp *harness.Fingerprint, n *int) {
			for r := 0; r < *pointCount; r++ {
				probe := pointProbe(r)
				must(db.View(func(tx *pando.Tx) error {
					tr, err := tx.Tree("data")
					if err != nil {
						return err
					}
					v, hit, err := pointOnce(tr.Cursor(), probe, readTs)
					if err != nil {
						return err
					}
					if hit {
						fp.AddRecord(probe, v)
					} else {
						fp.AddRecord(probe, missMark)
					}
					*n++
					return nil
				}))
			}
		}
		verifyPoint(hz.Now, pointFP, &pointN)
		verifyPoint(hz.Past, pointPastFP, &pointPastN)
		if *withChg {
			must(db.View(func(tx *pando.Tx) error {
				tr, err := tx.Tree("chg")
				if err != nil {
					return err
				}
				c := tr.Cursor()
				for ok := c.SeekGE(trace.ChgHorizon(hz.Chg)); ok; ok = c.Next() {
					v, err := c.Value()
					if err != nil {
						return err
					}
					chgFP.AddRecord(c.Key(), v)
					chgVN++
				}
				return c.Err()
			}))
			if chgVN != chgN {
				panic(fmt.Sprintf("read verification mismatch: chg %d != %d", chgVN, chgN))
			}
		}
		chgCol := harness.FPCol{Label: "chg", FP: chgFP, Records: chgVN}
		if !*withChg {
			chgCol.FP = nil
		}
		readLines = append(readLines, harness.FingerprintLine(
			harness.FPCol{Label: "scan", FP: scanFP, Records: scanN},
			harness.FPCol{Label: "scan-past", FP: scanPastFP, Records: scanPastN},
			harness.FPCol{Label: "idx-scan", FP: idxFP, Records: idxN},
			harness.FPCol{Label: "idx-scan-past", FP: idxPastFP, Records: idxPastN},
			harness.FPCol{Label: "point", FP: pointFP, Records: pointN},
			harness.FPCol{Label: "point-past", FP: pointPastFP, Records: pointPastN},
			chgCol,
		))
	}
	// End-of-run intent/txn residue, untimed: the delete path's only
	// oracle (the read phase never scans these keyspaces).
	resIntent, resTxn := harness.NewFingerprint(), harness.NewFingerprint()
	intentN, txnN := 0, 0
	must(db.View(func(tx *pando.Tx) error {
		for _, sc := range []struct {
			name string
			fp   *harness.Fingerprint
			n    *int
		}{{"intent", resIntent, &intentN}, {"txn", resTxn, &txnN}} {
			tr, err := tx.Tree(sc.name)
			if err != nil {
				return err
			}
			c := tr.Cursor()
			for ok := c.First(); ok; ok = c.Next() {
				v, err := c.Value()
				if err != nil {
					return err
				}
				sc.fp.AddRecord(c.Key(), v)
				*sc.n++
			}
			if err := c.Err(); err != nil {
				return err
			}
		}
		return nil
	}))
	readLines = append(readLines, harness.ResidueLine(intentN, txnN, resIntent, resTxn))
	must(db.Close())
	st, _ := os.Stat(*path)
	fileSize := st.Size()
	if *readPhase && sizeBeforeRead > 0 {
		// file= reflects the pre-read-phase size: maintenance ticks
		// during reads would otherwise land in file but not in phys.
		fileSize = sizeBeforeRead
	}

	rep := &harness.Report{
		Arm: "pando",
		Config: map[string]any{
			"batches": *batches, "epsilon": *epsilon, "pagesize": *pageSize,
			"anchored": *anchored, "checkpoint-every": *ckptEvery, "pin": pin.String(),
			"maintenance": *maint, "maint-interval": maintInterval.String(),
			"maint-budget": *maintBudget, "sample-every": se,
		},
		Logical: logicalBytes, Physical: phys, FileSize: fileSize,
		Elapsed: elapsed, Batches: *batches, Lat: preLat,
		Extra: append(harness.TraceLines(gen, tcfg, logicalBytes, contentBytes, phys),
			fmt.Sprintf("reused-units=%d released-pages=%d (reclaim active iff > 0)", stats.ReusedUnits, stats.ReleasedUnits),
			fmt.Sprintf("maint: steps=%d skips=%d tail-free=%d relocated=%d (full walks = steps - skips)", stats.MaintSteps, stats.MaintSkips, stats.MaintTailFree, stats.RelocatedUnits),
			treePagesLine(stats, *pageSize),
			fmt.Sprintf("checkpoints=%d checkpoint-p50=%s checkpoint-p99=%s (cost also inside the triggering batch's sample)", ckptLat.N(), ckptLat.PercentileStr(0.50), ckptLat.PercentileStr(0.99)),
			fileNote(*readPhase),
		),
	}
	if *epsilon != "off" {
		rep.Config["epsilon-trees"] = *epsilonTrees
	}
	if *epsilon == "high" {
		rep.Config["sidecar-depth"] = fmt.Sprintf("%d (spill chain bound — the deep-buffering axis; runs differing here are NOT write-amp-comparable)", *sidecarDepth)
	}
	if *nodeSize != 0 || *indexNodeSize != 0 {
		rep.Config["node-size"] = fmt.Sprintf("%d (0 = the unit; non-index trees' node bytes)", *nodeSize)
		rep.Config["index-node-size"] = fmt.Sprintf("%d (0 = the unit; the geometry adoption axis — runs differing here are NOT index-volume-comparable)", *indexNodeSize)
	}
	maps.Copy(rep.Config, harness.TraceConfig(tcfg))
	rep.Config["read-phase"] = *readPhase
	if *readPhase {
		rep.Config["scan-count"] = *scanCount
		rep.Config["scan-span"] = *scanSpan
		rep.Config["chg-horizon-frac"] = *chgHorizonFrac
		rep.Config["point-count"] = *pointCount
		rep.Config["past-frac"] = *pastFrac
	}
	rep.Extra = append(rep.Extra, readLines...)
	if pinBatch >= 0 && !pinAt.IsZero() {
		rep.Extra = append(rep.Extra, fmt.Sprintf(
			"pin: sizeAtPin=%d sizeAtRelease=%d growthDuringPin=%d heldFor=%s release-drain=%s",
			sizeAtPin, sizeAtRelease, sizeAtRelease-sizeAtPin, pinReleased.Sub(pinAt), releaseDrain))
		rep.Extra = append(rep.Extra, fmt.Sprintf(
			"latency-by-window: pre p50=%s p99=%s | during-pin p50=%s p99=%s | post-release p50=%s p99=%s",
			preLat.PercentileStr(0.50), preLat.PercentileStr(0.99),
			pinLat.PercentileStr(0.50), pinLat.PercentileStr(0.99),
			postLat.PercentileStr(0.50), postLat.PercentileStr(0.99)))
		// Measurement 2(b): baseline is the PRE-PIN TREND, not the
		// absolute pinned size — the dataset legitimately grows, so
		// "back to sizeAtPin" is unreachable for any append workload;
		// excess-over-trend is what the pin actually cost.
		preSlope, preOK := harness.FitSlope(sizes, 0, pinBatch-1)
		switch {
		case sizeAtRelease <= sizeAtPin:
			rep.Extra = append(rep.Extra, "reclaim-to-trend: already at or below baseline at release")
		case releaseBatch >= *batches:
			rep.Extra = append(rep.Extra, "reclaim-to-trend: pin outlived the run — no post-release window")
		case !preOK:
			rep.Extra = append(rep.Extra, "reclaim-to-trend: n/a (pre-pin window has too few samples for a trend)")
		default:
			excess := func(sm harness.Sample) float64 {
				return float64(sm.Size) - (float64(sizeAtPin) + preSlope*float64(sm.Batch-pinBatch))
			}
			reclaimed := -1
			sawPost := false
			var residual float64
			for _, sm := range sizes {
				if sm.Batch > releaseBatch {
					sawPost = true
					residual = excess(sm)
					if residual <= 0 {
						reclaimed = sm.Batch
						break
					}
				}
			}
			switch {
			case reclaimed >= 0:
				rep.Extra = append(rep.Extra, fmt.Sprintf("reclaim-to-trend: batch %d (released at batch %d)", reclaimed, releaseBatch))
			case !sawPost:
				rep.Extra = append(rep.Extra, "reclaim-to-trend: n/a (no post-release sample — release fell inside the final sampling gap)")
			default:
				rep.Extra = append(rep.Extra, fmt.Sprintf("reclaim-to-trend: not reached in-run; residual-overhead-at-end=%.0f bytes over trend", residual))
			}
		}
		rep.Extra = append(rep.Extra, fmt.Sprintf(
			"growth-slope bytes/batch (least-squares): pre-pin=%s during-pin=%s post-release=%s",
			harness.SlopeStr(sizes, 0, pinBatch-1), harness.SlopeStr(sizes, pinBatch, min(releaseBatch, *batches-1)), harness.SlopeStr(sizes, releaseBatch+1, *batches-1)))
	} else if s, ok := harness.FitSlope(sizes, 0, *batches-1); ok {
		rep.Extra = append(rep.Extra, fmt.Sprintf("growth-slope bytes/batch (least-squares): overall=%.0f", s))
	}
	if *reclaimSeries != "" {
		must(os.WriteFile(*reclaimSeries, []byte(strings.Join(reclaimCSV, "\n")+"\n"), 0o644))
		rep.Extra = append(rep.Extra, "reclaim-series="+*reclaimSeries)
	}
	if *seriesOut != "" {
		must(harness.WriteSeries(*seriesOut, sizes))
		rep.Extra = append(rep.Extra, "series-out="+*seriesOut)
	}
	fmt.Print(rep.String())
}

// fileNote states what the file= number covers for this run shape.
// treePagesLine renders the engine's per-tree write attribution —
// which tree the physical pages belong to, plus the non-tree columns
// (registry, retired-page-log segments), the residual being meta
// slots and checkpoint republication.
func treePagesLine(st pando.Stats, pageSize int) string {
	names := slices.Sorted(maps.Keys(st.TreeUnits))
	var b strings.Builder
	b.WriteString("tree-pages:")
	var sum uint64
	for _, n := range names {
		p := st.TreeUnits[n]
		sum += p
		fmt.Fprintf(&b, " %s=%d", n, p)
	}
	sum += st.RegistryUnits + st.RPLUnits
	fmt.Fprintf(&b, " registry=%d rpl=%d | attributed=%d bytes of %d whole-open written (residual = meta slots + checkpoint republication; tree counts are alloc-time upper bounds, whole-open — not windowable to the pin phases)",
		st.RegistryUnits, st.RPLUnits, sum*uint64(pageSize), st.WrittenBytes)
	b.WriteString("\ntree-page-kinds:")
	for _, n := range names {
		k := st.TreeUnitKinds[n]
		fmt.Fprintf(&b, " %s=leaf:%d,branch:%d,sidecar:%d,ovf:%d,bulk:%d", n, k.Leaf, k.Branch, k.Sidecar, k.Overflow, k.Bulk)
	}
	rk := st.RegistryUnitKinds
	fmt.Fprintf(&b, " registry=leaf:%d,branch:%d,sidecar:%d,ovf:%d,bulk:%d", rk.Leaf, rk.Branch, rk.Sidecar, rk.Overflow, rk.Bulk)
	b.WriteString(" (kinds sum to each tree's count; a buffered tree's branch column is its buffer churn; page PRODUCTION, not write-path writes — under -maintenance, relocation copies land in the same columns, so bracket against a maintenance-off run to separate them)")
	return b.String()
}

func fileNote(readPhase bool) string {
	if readPhase {
		return "note: phys excludes Close()'s tail writes; file= is the pre-read-phase size; the headline latency line is the PRE-PIN window (whole run when no pin)"
	}
	return "note: phys excludes Close()'s tail writes; file includes them; the headline latency line is the PRE-PIN window (whole run when no pin)"
}

// runBulk is the snapshot-install measurement: one sync-per-commit
// durable commit installing n sorted pairs through Load (the
// bottom-up fresh-region builder), corpus from the shared
// trace.BulkGen so both arms ingest identical bytes.
func runBulk(path string, n, payload, pageSize int) {
	_ = os.Remove(path)
	db, err := pando.Create(path, pando.Options{UnitSize: pageSize}, nil)
	must(err)
	pandoEnc := func(dst, logical []byte, ts uint64) []byte {
		return trace.PandoKey(dst, trace.Op{KS: trace.KSData, Logical: logical, TS: ts})
	}
	gen, genOnly := harness.BulkCorpus(n, payload, pandoEnc)
	var logicalBytes, contentBytes uint64
	var keyBuf []byte
	physStart := db.Stats().WrittenBytes
	t0 := time.Now()
	must(db.Update(func(tx *pando.Tx) error {
		tr, err := tx.CreateTree(trace.PandoTree(trace.KSData), pando.TreeConfig{SuffixWidth: 12})
		if err != nil {
			return err
		}
		return tr.Load(func() ([]byte, []byte, bool, error) {
			logical, ts, v, ok := gen.Next()
			if !ok {
				return nil, nil, false, nil
			}
			// The arm's production encoding, timed but covered by the
			// generator baseline (BulkCorpus pre-walks through the
			// same encoder); the buffer is reused — Load's contract
			// keeps the slices valid only until the next pull.
			keyBuf = pandoEnc(keyBuf[:0], logical, ts)
			logicalBytes += uint64(len(keyBuf) + len(v))
			contentBytes += uint64(len(logical) + len(v))
			return keyBuf, v, true, nil
		})
	}))
	elapsed := time.Since(t0)
	phys := db.Stats().WrittenBytes - physStart
	// Validity check, outside the timed region — symmetric with the
	// Pebble arm's readback: exact key count via a full cursor walk;
	// value equality on a stride of re-generated pairs.
	count, probed := 0, 0
	must(db.View(func(tx *pando.Tx) error {
		tr, err := tx.Tree(trace.PandoTree(trace.KSData))
		if err != nil {
			return err
		}
		c := tr.Cursor()
		for ok := c.First(); ok; ok = c.Next() {
			count++
		}
		if err := c.Err(); err != nil {
			return err
		}
		if count != n {
			panic(fmt.Sprintf("readback: %d keys in tree, want %d", count, n))
		}
		chk := trace.NewBulk(n, payload, harness.BulkSeed)
		stride := max(n/64, 1)
		var kb []byte
		for i := 0; ; i++ {
			logical, ts, v, ok := chk.Next()
			if !ok {
				break
			}
			if i%stride != 0 {
				continue
			}
			kb = pandoEnc(kb[:0], logical, ts)
			if !c.SeekGE(kb) || !bytes.Equal(c.Key(), kb) {
				panic(fmt.Sprintf("readback: pair %d missing", i))
			}
			got, err := c.Value()
			if err != nil {
				return err
			}
			if !bytes.Equal(got, v) {
				panic(fmt.Sprintf("readback: value mismatch at pair %d", i))
			}
			probed++
		}
		return c.Err()
	}))
	must(db.Close())
	st, _ := os.Stat(path)
	rep := &harness.Report{
		Arm: "pando",
		Config: map[string]any{
			"mode": "bulk", "pairs": n, "pagesize": pageSize,
			"payload": payload, "seed": uint64(harness.BulkSeed),
		},
		Logical: logicalBytes, Physical: phys, FileSize: st.Size(),
		Elapsed: elapsed,
		Extra: append(harness.BulkExtras(n, elapsed, genOnly),
			harness.DenominatorsLine(logicalBytes, contentBytes, phys),
			fmt.Sprintf("readback: count=%d exact, %d value probes ok (outside the timed region)", count, probed),
			"posture: one sync-per-commit durable commit; phys excludes Close()'s tail writes, file includes them",
		),
	}
	fmt.Print(rep.String())
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
