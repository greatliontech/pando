// pandoarm runs the pando side of the comparison suite's Measurement 1
// (write amplification under the apply-batch pattern) and Measurement 2
// (space amplification under a long-lived pin) over the synthetic
// protodb trace. Physical bytes come from the engine's own accounting
// (Stats.WrittenBytes — pages incl. map windows, meta slots), the
// method the charter prescribes; the Pebble arm reports its own
// Metrics (WAL + flush + compaction bytes) symmetrically. pando does
// not compress; the trace's payloads are rng-filled so a compressing
// rival is not handed artificially compressible bytes.
package main

import (
	"flag"
	"fmt"
	"maps"
	"os"
	"time"

	pando "github.com/greatliontech/pando"
	"github.com/greatliontech/pando/comparebench/harness"
	"github.com/greatliontech/pando/comparebench/trace"
)

func main() {
	path := flag.String("path", "compare.pando", "db path")
	batches := flag.Int("batches", 20000, "apply batches to run (> 0)")
	epsilon := flag.String("epsilon", "off", "off|mid|high buffering dial")
	pageSize := flag.Int("pagesize", 4096, "page size")
	anchored := flag.Bool("anchored", true, "anchored sync (the raft posture)")
	ckptEvery := flag.Int("checkpoint-every", 64, "anchored mode: checkpoint cadence in batches (advances the reclaim floor; without it no page is ever reused)")
	pin := flag.Duration("pin", 0, "hold a snapshot for this long mid-run (measurement 2)")
	maint := flag.Bool("maintenance", false, "run the engine's background maintenance loop (measurement 2 needs active compaction/release)")
	maintInterval := flag.Duration("maint-interval", 50*time.Millisecond, "maintenance tick interval")
	maintBudget := flag.Int("maint-budget", 512, "maintenance compaction budget (pages per step)")
	sampleEvery := flag.Int("sample-every", 0, "sample file size every N batches (0 = batches/200) for the growth series")
	seriesOut := flag.String("series-out", "", "write the (batch,size) series as CSV to this file")
	withChg := flag.Bool("with-chg", false, "trace writes a change-feed entry per doc write (changed-since-T needs it; NOT write-amp-comparable with runs without it)")
	readPhase := flag.Bool("read-phase", false, "after the write run: logical-range scans and (with -with-chg) a changed-since-T scan")
	scanCount := flag.Int("scan-count", 2000, "read phase: number of logical-range scans")
	scanSpan := flag.Int("scan-span", 50, "read phase: logical keys per scan (the LSM merge-overhead axis)")
	chgHorizonFrac := flag.Float64("chg-horizon-frac", 0.10, "read phase: changed-since horizon as a trailing fraction of the run (the catch-up-depth axis)")
	txnFrac := flag.Float64("txn-frac", 0, "share of doc writes routed through the replicated intent tail (intent set -> resolve+delete+txn record; NOT write-amp-comparable across different values)")
	txnWrites := flag.Int("txn-writes", 1, "intent writes per transaction record (the txn-record-churn bracket knob)")
	bulk := flag.Int("bulk", 0, "bulk-build mode: Load this many sorted pairs through the fresh-region builder and exit (the snapshot-install shape; rival: Pebble SST ingest)")
	bulkPayload := flag.Int("bulk-payload", 512, "bulk mode: payload bytes per pair")
	flag.Parse()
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
		// RejectFlags walks only flags the user passed).
		harness.RejectFlags(map[string]bool{
			"batches": true, "epsilon": true, "anchored": true,
			"checkpoint-every": true, "pin": true, "maintenance": true,
			"maint-interval": true, "maint-budget": true,
			"sample-every": true, "series-out": true,
			"with-chg": true, "read-phase": true, "scan-count": true,
			"scan-span": true, "chg-horizon-frac": true, "txn-frac": true, "txn-writes": true,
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
	if *pin > 0 && *batches < 2 {
		panic("a pin needs at least 2 batches (one pre-pin)")
	}

	_ = os.Remove(*path)
	opt := pando.Options{Anchored: *anchored, PageSize: *pageSize}
	if *maint {
		opt.Maintenance = &pando.MaintenanceOptions{Interval: *maintInterval, CompactBudget: *maintBudget}
	}
	db, err := pando.Open(*path, opt)
	must(err)
	cfg := pando.TreeConfig{SuffixWidth: 12}
	switch *epsilon {
	case "off":
	case "mid":
		cfg.Branch = pando.BranchBuffered
		cfg.BufferFence = true
	case "high":
		cfg.Branch = pando.BranchBuffered
		cfg.BufferFence = true
		cfg.Sidecar = true
	default:
		panic("epsilon: off|mid|high")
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
				tc = cfg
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
	for i := 0; i < *batches; i++ {
		// The sample at i is PRE-batch (like sizeAtPin/sizeAtRelease),
		// so the sample at pinBatch belongs to the during-pin window.
		// Growth inside the <= 2*se batches straddling the release
		// falls in no window — the fit windows are conservative.
		if i%se == 0 {
			st, _ := os.Stat(*path)
			sizes = append(sizes, harness.Sample{Batch: i, Size: st.Size()})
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
		// (charter §Encoding fidelity). A delete contributes its key
		// bytes only (Val nil).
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
			// sync cost sits inside its commit call (the charter's
			// stack-view guard). The checkpoint series is also
			// reported separately.
			c0 := time.Now()
			must(db.Checkpoint())
			ckptLat.Add(time.Since(c0))
		}
		d := time.Since(t0)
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

	// The read phase (the charter's gains-side quantification), over
	// the freshly written dataset, before Close.
	var readLines []string
	var sizeBeforeRead int64
	if *readPhase {
		if fst, err := os.Stat(*path); err == nil {
			sizeBeforeRead = fst.Size()
		}
		// Logical-range scans: the index-walk / FK-probe shape — land
		// on a random logical key's newest version, walk S logical
		// keys forward via NextLogical. WARM posture: the write run
		// just touched this data; these are resident-read numbers,
		// equally warm for both arms.
		scans, span := *scanCount, *scanSpan
		scanLat := &harness.Latencies{}
		scanFP, chgFP := harness.NewFingerprint(), harness.NewFingerprint()
		entries := 0
		probeAt := func(r int) []byte {
			return fmt.Appendf(nil, "%08x", uint32(r)*2654435761%uint32(tcfg.LogicalKeys))
		}
		s0 := time.Now()
		for r := 0; r < scans; r++ {
			probe := probeAt(r)
			t0 := time.Now()
			must(db.View(func(tx *pando.Tx) error {
				tr, err := tx.Tree("data")
				if err != nil {
					return err
				}
				c := tr.Cursor()
				n := 0
				for ok := c.SeekGE(probe); ok && n < span; ok = c.NextLogical() {
					if _, err := c.Value(); err != nil {
						return err
					}
					n++
					entries++
				}
				return c.Err()
			}))
			scanLat.Add(time.Since(t0))
		}
		scanDur := time.Since(s0)
		rate := "n/a"
		if scanDur > 0 && entries > 0 {
			rate = fmt.Sprintf("%.0f", float64(entries)/scanDur.Seconds())
		}
		readLines = append(readLines, fmt.Sprintf(
			"logical-scan (warm): %d scans x %d keys, p50=%s p99=%s, %s logical-keys/s",
			scans, span, scanLat.PercentileStr(0.50), scanLat.PercentileStr(0.99), rate))
		// Untimed verification pass, same probes: the cross-arm
		// fingerprint (hashing inside the timed loop measurably
		// inflates per-key latency — ~1µs per KB-class value — and
		// would fold FNV throughput into the read measurement).
		scanRecords := 0
		for r := 0; r < scans; r++ {
			probe := probeAt(r)
			must(db.View(func(tx *pando.Tx) error {
				tr, err := tx.Tree("data")
				if err != nil {
					return err
				}
				c := tr.Cursor()
				n := 0
				for ok := c.SeekGE(probe); ok && n < span; ok = c.NextLogical() {
					v, err := c.Value()
					if err != nil {
						return err
					}
					k := c.Key()
					scanFP.AddRecord(k[:len(k)-12], v)
					n++
					scanRecords++
				}
				return c.Err()
			}))
		}
		chgRecords := 0
		if *withChg {
			// changed-since-T: one forward scan of the chg tree's
			// trailing fraction — the change-feed catch-up shape. The
			// scan touches every value (a rival feed carries payload).
			span := gen.HLC() - (uint64(1) << 40)
			horizon := gen.HLC() - uint64(float64(span)**chgHorizonFrac)
			t0 := time.Now()
			n := 0
			must(db.View(func(tx *pando.Tx) error {
				tr, err := tx.Tree("chg")
				if err != nil {
					return err
				}
				c := tr.Cursor()
				for ok := c.SeekGE(trace.ChgHorizon(horizon)); ok; ok = c.Next() {
					if _, err := c.Value(); err != nil {
						return err
					}
					n++
				}
				return c.Err()
			}))
			d := time.Since(t0)
			rate := "n/a"
			if d > 0 && n > 0 {
				rate = fmt.Sprintf("%.0f", float64(n)/d.Seconds())
			}
			readLines = append(readLines, fmt.Sprintf(
				"changed-since-T (warm, trailing %.0f%%): %d entries in %s, %s entries/s",
				*chgHorizonFrac*100, n, d, rate))
			// Untimed verification pass over the same horizon.
			must(db.View(func(tx *pando.Tx) error {
				tr, err := tx.Tree("chg")
				if err != nil {
					return err
				}
				c := tr.Cursor()
				for ok := c.SeekGE(trace.ChgHorizon(horizon)); ok; ok = c.Next() {
					v, err := c.Value()
					if err != nil {
						return err
					}
					chgFP.AddRecord(c.Key(), v)
					chgRecords++
				}
				return c.Err()
			}))
		}
		readLines = append(readLines, harness.FingerprintLine(scanFP, chgFP, scanRecords, chgRecords))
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
			fmt.Sprintf("reused-pages=%d released-pages=%d (reclaim active iff > 0)", stats.ReusedPages, stats.ReleasedPages),
			fmt.Sprintf("checkpoints=%d checkpoint-p50=%s checkpoint-p99=%s (cost also inside the triggering batch's sample)", ckptLat.N(), ckptLat.PercentileStr(0.50), ckptLat.PercentileStr(0.99)),
			fileNote(*readPhase),
		),
	}
	maps.Copy(rep.Config, harness.TraceConfig(tcfg))
	rep.Config["read-phase"] = *readPhase
	if *readPhase {
		rep.Config["scan-count"] = *scanCount
		rep.Config["scan-span"] = *scanSpan
		rep.Config["chg-horizon-frac"] = *chgHorizonFrac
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
	if *seriesOut != "" {
		must(harness.WriteSeries(*seriesOut, sizes))
		rep.Extra = append(rep.Extra, "series-out="+*seriesOut)
	}
	fmt.Print(rep.String())
}

// fileNote states what the file= number covers for this run shape.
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
	db, err := pando.Open(path, pando.Options{PageSize: pageSize})
	must(err)
	gen, genOnly := harness.BulkCorpus(n, payload)
	var logicalBytes uint64
	physStart := db.Stats().WrittenBytes
	t0 := time.Now()
	must(db.Update(func(tx *pando.Tx) error {
		tr, err := tx.CreateTree("data", pando.TreeConfig{SuffixWidth: 12})
		if err != nil {
			return err
		}
		return tr.Load(func() ([]byte, []byte, bool, error) {
			k, v, ok := gen.Next()
			if !ok {
				return nil, nil, false, nil
			}
			logicalBytes += uint64(len(k) + len(v))
			return k, v, true, nil
		})
	}))
	elapsed := time.Since(t0)
	phys := db.Stats().WrittenBytes - physStart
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
