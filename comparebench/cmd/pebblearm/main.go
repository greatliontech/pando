// pebblearm runs the Pebble side of the comparison suite over the
// identical logical trace the pando arm consumes, encoded with
// protodb's production Pebble layout (trace.PebbleKey: one merged
// keyspace, class prefixes, framed plain-HLC version suffixes) under
// the replicated production engine configuration (mvcc.go: split
// comparer, prefix bloom, HLC block-property collector). Physical
// bytes come from Pebble's own Metrics (WAL + flush + compaction +
// blob bytes), reported WITH AND WITHOUT the WAL column — under the
// consensus substrate the engine WAL duplicates work tugboat's log
// already did (the charter's stack-view guard). One atomic Pebble
// batch per apply. The corpus is rng-filled (incompressible) by
// design; Pebble keeps its default compression and the config echoes
// every non-default.
// Durability postures (charter §Durability postures): -sync=true
// commits every batch with pebble.Sync (standalone embedded);
// otherwise -wal-mode brackets the consensus-substrate shapes —
// nosync (WAL on, NoSync batches, cadence Sync barrier: today's
// protodb shape) and disabled (DisableWAL, cadence Flush barrier:
// the D1-exploiting shape — tugboat's log replays the un-flushed
// window on crash). Barrier cost is attributed to the triggering
// batch exactly like the pando arm's checkpoint.
// Bulk mode (-bulk N) is the snapshot-install rival: build external
// sstables from the shared sorted corpus and Ingest them — Pebble's
// native bulk path, vs the pando arm's fresh-region Load.
package main

import (
	"context"
	"flag"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/objstorage/objstorageprovider"
	"github.com/cockroachdb/pebble/v2/sstable"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/greatliontech/pando/comparebench/harness"
	"github.com/greatliontech/pando/comparebench/trace"
)

func main() {
	path := flag.String("path", "compare.pebble", "db dir")
	batches := flag.Int("batches", 20000, "apply batches to run (> 0)")
	sync := flag.Bool("sync", false, "WAL fsync per batch (the standalone embedded posture; requires -wal-mode=nosync)")
	walMode := flag.String("wal-mode", "nosync", "consensus-substrate durability bracket (charter §Durability postures): nosync = today's protodb shape (WAL on, NoSync batches, barrier = cadence Sync commit); disabled = the D1-exploiting shape (DisableWAL — crash replays tugboat's log above the durable lastApplied; barrier = cadence Flush)")
	ckptEvery := flag.Int("checkpoint-every", 64, "durable-floor cadence in batches (Sync commit or Flush per -wal-mode; 0 = never in-run — explicit opt-out, the closing floor still runs)")
	pin := flag.Duration("pin", 0, "hold a snapshot for this long mid-run (measurement 2)")
	efos := flag.Bool("efos", false, "use an EventuallyFileOnlySnapshot for the pin (Pebble's best case; default = the plain snapshot protodb takes)")
	sampleEvery := flag.Int("sample-every", 0, "sample disk usage every N batches (0 = batches/200)")
	seriesOut := flag.String("series-out", "", "write the (batch,size) series as CSV to this file")
	withChg := flag.Bool("with-chg", false, "trace writes a change-feed entry per doc write")
	readPhase := flag.Bool("read-phase", false, "after the write run: logical scans and (with -with-chg) changed-since-T")
	scanCount := flag.Int("scan-count", 2000, "read phase: number of logical-range scans")
	scanSpan := flag.Int("scan-span", 50, "read phase: logical keys per scan")
	chgHorizonFrac := flag.Float64("chg-horizon-frac", 0.10, "read phase: changed-since horizon fraction")
	txnFrac := flag.Float64("txn-frac", 0, "share of doc writes routed through the replicated intent tail (intent set -> resolve+delete+txn record; NOT write-amp-comparable across different values)")
	txnWrites := flag.Int("txn-writes", 1, "intent writes per transaction record (the txn-record-churn bracket knob)")
	bulk := flag.Int("bulk", 0, "bulk-build mode: write this many sorted pairs as external sstables and Ingest them, then exit (the snapshot-install shape; rival: pando's fresh-region Load)")
	bulkPayload := flag.Int("bulk-payload", 512, "bulk mode: payload bytes per pair")
	bulkSSTMB := flag.Int("bulk-sst-mb", 64, "bulk mode: target sstable size in MiB (files roll at this estimate)")
	bulkFormat := flag.String("bulk-format", "newest", "bulk mode: store format bracket — newest (v7 columnar tables, production default) or min (v3 row blocks); the build-throughput headline is highly sensitive to this knob")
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
		// AllowFlags walks only flags the user passed, and refuses
		// any outside the allow list by construction).
		harness.AllowFlags(map[string]bool{
			"path": true, "bulk": true, "bulk-payload": true,
			"bulk-sst-mb": true, "bulk-format": true,
		}, "bulk mode takes only -path, -bulk, -bulk-payload, -bulk-sst-mb, -bulk-format")
		if *bulkPayload < 8 {
			panic("bulk-payload must be >= 8 (the per-pair uniqueness stamp is 8 bytes)")
		}
		if *bulkSSTMB <= 0 {
			panic("bulk-sst-mb must be > 0")
		}
		var format pebble.FormatMajorVersion
		switch *bulkFormat {
		case "newest":
			format = pebble.FormatNewest
		case "min":
			format = pebble.FormatMinSupported
		default:
			panic("bulk-format: newest|min")
		}
		runBulk(*path, *bulk, *bulkPayload, *bulkSSTMB, format)
		return
	}
	harness.RejectFlags(map[string]bool{
		"bulk-payload": true, "bulk-sst-mb": true, "bulk-format": true,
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

	if *efos && *pin == 0 {
		panic("-efos needs -pin")
	}
	walDisabled := false
	switch *walMode {
	case "nosync":
	case "disabled":
		walDisabled = true
		if *sync {
			panic("-sync needs the WAL (-wal-mode=nosync): a per-batch durable commit with DisableWAL would be a Flush per batch, which is not a real posture")
		}
	default:
		panic("wal-mode: nosync|disabled")
	}
	must(os.RemoveAll(*path))
	// The production MVCC configuration (mvcc.go): split comparer,
	// prefix bloom, HLC block-property collector, FormatNewest.
	opts := mvccOptions()
	opts.DisableWAL = walDisabled
	db, err := pebble.Open(*path, opts)
	must(err)
	// Baseline metrics: OPTIONS/MANIFEST/initial-WAL bytes from Open
	// must not count against the workload (pandoarm subtracts its
	// physStart the same way).
	ccLo, ccHi := opts.CompactionConcurrencyRange()
	m0 := db.Metrics()
	flushed0, compacted0, ingested0 := lsmColumns(m0)
	wal0 := m0.WAL.BytesWritten

	tcfg := trace.Default()
	tcfg.WithChg = *withChg
	tcfg.TxnFrac = *txnFrac
	tcfg.TxnWrites = *txnWrites
	gen := trace.New(tcfg)
	preLat, pinLat, postLat := &harness.Latencies{}, &harness.Latencies{}, &harness.Latencies{}
	ckptLat := &harness.Latencies{}
	var logicalBytes, contentBytes uint64
	start := time.Now()

	var snap *pebble.Snapshot
	var esnap *pebble.EventuallyFileOnlySnapshot
	var efosTransitioned atomic.Bool
	var efosWait chan struct{}
	var pinAt, pinReleased time.Time
	var sizeAtPin, sizeAtRelease uint64
	var releaseDrain time.Duration
	pinBatch := -1
	if *pin > 0 {
		pinBatch = max(*batches/4, 1)
	}
	releaseBatch := -1
	diskUsage := func() uint64 { return db.Metrics().DiskSpaceUsage() }
	release := func(atBatch int) {
		c0 := time.Now()
		if snap != nil {
			must(snap.Close())
			snap = nil
		}
		if esnap != nil {
			must(esnap.Close())
			esnap = nil
		}
		releaseDrain = time.Since(c0)
		pinReleased = time.Now()
		releaseBatch = atBatch
		sizeAtRelease = diskUsage()
	}
	pinned := func() bool { return snap != nil || esnap != nil }

	se := *sampleEvery
	if se <= 0 {
		se = max(*batches/200, 1)
	}
	var sizes []harness.Sample
	for i := 0; i < *batches; i++ {
		if i%se == 0 {
			sizes = append(sizes, harness.Sample{Batch: i, Size: int64(diskUsage())})
		}
		if i == pinBatch {
			if *efos {
				esnap = db.NewEventuallyFileOnlySnapshot([]pebble.KeyRange{{Start: []byte(""), End: []byte("\xff")}})
				// EFOS converts to file-only only when no memtable
				// overlaps (a natural flush under continuous writes);
				// track whether it ever did — an unconverted EFOS is a
				// plain snapshot and must not report as the best case.
				efosWait = make(chan struct{})
				go func(es *pebble.EventuallyFileOnlySnapshot) {
					defer close(efosWait)
					if es.WaitForFileOnlySnapshot(context.Background(), 10*time.Millisecond) == nil {
						efosTransitioned.Store(true)
					}
				}(esnap)
			} else {
				snap = db.NewSnapshot()
			}
			pinAt = time.Now()
			sizeAtPin = diskUsage()
		}
		if pinned() && time.Since(pinAt) > *pin {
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
			keys[j] = trace.PebbleKey(nil, op)
			logicalBytes += uint64(len(keys[j]) + len(op.Val))
			contentBytes += uint64(len(op.Logical) + len(op.Val))
		}
		t0 := time.Now()
		wb := db.NewBatch()
		for j, op := range b.Ops {
			if op.Delete {
				must(wb.Delete(keys[j], nil))
				continue
			}
			must(wb.Set(keys[j], op.Val, nil))
		}
		// The durable floor: a Sync commit (WAL on) or a synchronous
		// Flush (WAL disabled — Commit(Sync) errors under DisableWAL)
		// on the cadence, cost attributed to the triggering batch.
		barrier := *ckptEvery > 0 && (i+1)%*ckptEvery == 0
		switch {
		case *sync:
			must(wb.Commit(pebble.Sync))
		case barrier && !walDisabled:
			c0 := time.Now()
			must(wb.Commit(pebble.Sync))
			ckptLat.Add(time.Since(c0))
		default:
			must(wb.Commit(pebble.NoSync))
			if barrier {
				c0 := time.Now()
				must(db.Flush())
				ckptLat.Add(time.Since(c0))
			}
		}
		// Commit does not release the batch; Close returns it to the
		// pool — without it every batch is fresh garbage charged to
		// the latency/throughput columns.
		must(wb.Close())
		d := time.Since(t0)
		switch {
		case pinBatch < 0 || i < pinBatch:
			preLat.Add(d)
		case pinned():
			pinLat.Add(d)
		default:
			postLat.Add(d)
		}
	}
	if pinned() {
		release(*batches)
	}
	// The final durable floor, symmetric with the pando arm's closing
	// checkpoint: with the WAL on, a real WAL record + fsync (an
	// EMPTY batch commit is a documented no-op — Batch.Empty
	// short-circuits before the WAL); with the WAL disabled, a
	// synchronous Flush — either way every batch since the last
	// cadence barrier is durable.
	if walDisabled {
		must(db.Flush())
	} else {
		must(db.LogData([]byte("floor"), pebble.Sync))
	}
	elapsed := time.Since(start)

	var readLines []string
	var sizeBeforeRead uint64
	if *readPhase {
		sizeBeforeRead = diskUsage()
		scans, span := *scanCount, *scanSpan
		scanLat := &harness.Latencies{}
		scanFP, chgFP := harness.NewFingerprint(), harness.NewFingerprint()
		entries := 0
		docBound := trace.PebblePrefixEnd(trace.KSData)
		probeAt := func(r int) []byte {
			logical := fmt.Appendf(nil, "%08x", uint32(r)*2654435761%uint32(tcfg.LogicalKeys))
			return trace.PebbleBarePrefix(nil, trace.KSData, logical)
		}
		s0 := time.Now()
		for r := 0; r < scans; r++ {
			probe := probeAt(r)
			t0 := time.Now()
			// The production version-collapse walk under the split
			// comparer (kv-contract K4): seek the bare logical prefix
			// (sorts before every version), land on the newest
			// version, then NextPrefix past the rest of the version
			// run. Bounded to the doc keyspace like pando's per-tree
			// cursor (the bound is a bare class prefix — Split-safe).
			it, err := db.NewIter(&pebble.IterOptions{UpperBound: docBound})
			must(err)
			n := 0
			for ok := it.SeekGE(probe); ok && n < span; ok = it.NextPrefix() {
				n++
				entries++
				_ = it.Value()
			}
			must(it.Close())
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
			it, err := db.NewIter(&pebble.IterOptions{UpperBound: docBound})
			must(err)
			n := 0
			for ok := it.SeekGE(probe); ok && n < span; ok = it.NextPrefix() {
				k := it.Key()
				logical := k[len(trace.PebblePrefix(trace.KSData)) : len(k)-14]
				scanFP.AddRecord(logical, it.Value())
				n++
				scanRecords++
			}
			must(it.Close())
		}
		chgRecords := 0
		if *withChg {
			span := gen.HLC() - (uint64(1) << 40)
			horizon := gen.HLC() - uint64(float64(span)**chgHorizonFrac)
			chgBound := trace.PebblePrefixEnd(trace.KSChg)
			chgSeek := append([]byte(trace.PebblePrefix(trace.KSChg)), trace.ChgHorizon(horizon)...)
			t0 := time.Now()
			n := 0
			it, err := db.NewIter(&pebble.IterOptions{UpperBound: chgBound})
			must(err)
			for ok := it.SeekGE(chgSeek); ok; ok = it.Next() {
				_ = it.Value()
				n++
			}
			must(it.Close())
			d := time.Since(t0)
			rate := "n/a"
			if d > 0 && n > 0 {
				rate = fmt.Sprintf("%.0f", float64(n)/d.Seconds())
			}
			readLines = append(readLines, fmt.Sprintf(
				"changed-since-T (warm, trailing %.0f%%): %d entries in %s, %s entries/s",
				*chgHorizonFrac*100, n, d, rate))
			// Untimed verification pass over the same horizon.
			it, err = db.NewIter(&pebble.IterOptions{UpperBound: chgBound})
			must(err)
			for ok := it.SeekGE(chgSeek); ok; ok = it.Next() {
				body := it.Key()[len(trace.PebblePrefix(trace.KSChg)):]
				chgFP.AddRecord(body, it.Value())
				chgRecords++
			}
			must(it.Close())
		}
		readLines = append(readLines, harness.FingerprintLine(scanFP, chgFP, scanRecords, chgRecords))
	}
	// End-of-run intent/txn residue, untimed: the delete path's only
	// oracle (the read phase never scans these keyspaces).
	resIntent, resTxn := harness.NewFingerprint(), harness.NewFingerprint()
	intentN, txnN := 0, 0
	for _, sc := range []struct {
		ks trace.Keyspace
		fp *harness.Fingerprint
		n  *int
	}{{trace.KSIntent, resIntent, &intentN}, {trace.KSTxn, resTxn, &txnN}} {
		pfx := trace.PebblePrefix(sc.ks)
		it, err := db.NewIter(&pebble.IterOptions{LowerBound: []byte(pfx), UpperBound: trace.PebblePrefixEnd(sc.ks)})
		must(err)
		for ok := it.First(); ok; ok = it.Next() {
			sc.fp.AddRecord(it.Key()[len(pfx):], it.Value())
			*sc.n++
		}
		must(it.Close())
	}
	readLines = append(readLines, harness.ResidueLine(intentN, txnN, resIntent, resTxn))

	// LSM write amp is a steady-state number: work deferred into
	// compaction debt at run end would deflate it. Report the debt so
	// a short run cannot masquerade as steady state (the box protocol
	// runs long and checks this line).
	m := db.Metrics()
	compactDebt := m.Compact.EstimatedDebt
	flushed, compacted, ingested := lsmColumns(m)
	flushed -= flushed0
	compacted -= compacted0
	ingested -= ingested0
	wal := m.WAL.BytesWritten - wal0
	if walDisabled {
		// Metrics.WAL.BytesWritten is DERIVED (db.go: Levels[0].
		// TableBytesIn + WAL.Size), so it reports flush input even
		// when no WAL exists — with DisableWAL the physical WAL
		// bytes are zero by construction, not by measurement. (The
		// derived value is also not monotone in general: WAL.Size
		// drops as logs go obsolete while TableBytesIn rises — the
		// uint64 delta above is safe only because wal0 ~ 0 at Open.)
		wal = 0
	}
	physWithWAL := wal + flushed + compacted + ingested
	physNoWAL := flushed + compacted + ingested
	fileSize := diskUsage()
	if *readPhase && sizeBeforeRead > 0 {
		fileSize = sizeBeforeRead
	}
	if efosWait != nil {
		// Join the EFOS wait goroutine before closing the DB: an
		// interrupted wait returns ErrClosed harmlessly, but it must
		// not wake against post-Close state.
		<-efosWait
	}
	must(db.Close())

	syncMode := "wal-nosync + cadence Sync (today's protodb shape; the WAL duplicates tugboat's log — see the no-wal column)"
	if walDisabled {
		syncMode = "wal-disabled + cadence Flush (the D1-exploiting shape; wal column zeroed by construction — Pebble derives WAL.BytesWritten from L0 bytes-in)"
	}
	if *sync {
		syncMode = "sync-per-batch (standalone embedded)"
	}
	rep := &harness.Report{
		Arm: "pebble",
		Config: map[string]any{
			"batches": *batches, "sync": syncMode, "checkpoint-every": *ckptEvery,
			"pin": pin.String(), "efos": *efos, "sample-every": se,
			"read-phase": *readPhase, "wal-mode": *walMode,
			"pebble-version": "v2.1.6",
			"pebble-options": fmt.Sprintf("mvcc config at format=%s (split comparer, prefix bloom 10 bits/key, HLC block-property collector — mvcc.go): memtable=%d l0-compaction-threshold=%d lbase-max=%d cache=%d compaction-concurrency=%d-%d disable-wal=%v; default compression (corpus is rng-incompressible by design)",
				opts.FormatMajorVersion, opts.MemTableSize, opts.L0CompactionThreshold, opts.LBaseMaxBytes, opts.CacheSize, ccLo, ccHi, opts.DisableWAL),
			"layout-note": "one merged keyspace (prefix-disjoint); pando uses per-class trees — each engine's native idiom",
		},
		Logical: logicalBytes, Physical: physWithWAL, FileSize: int64(fileSize),
		Elapsed: elapsed, Batches: *batches, Lat: preLat,
		Extra: append(harness.TraceLines(gen, tcfg, logicalBytes, contentBytes, physWithWAL),
			fmt.Sprintf("stack-view: phys-with-wal=%d (amp %.2f) | phys-no-wal=%d (amp %.2f) | wal=%d flush=%d compact=%d ingest=%d%s",
				physWithWAL, float64(physWithWAL)/float64(logicalBytes),
				physNoWAL, float64(physNoWAL)/float64(logicalBytes),
				wal, flushed, compacted, ingested, walColumnNote(walDisabled)),
			fmt.Sprintf("durable-floor barriers=%d p50=%s p99=%s (%s; cost also inside the triggering batch's sample)", ckptLat.N(), ckptLat.PercentileStr(0.50), ckptLat.PercentileStr(0.99), barrierSemantics(walDisabled)),
			fmt.Sprintf("compact-debt-at-end=%d bytes (deferred LSM work not yet in the compacted column; under the default single compactor a fast writer holds a NONZERO plateau — steady state means stable across runs, not zero)", compactDebt),
			"note: the headline latency line is the PRE-PIN window (whole run when no pin); Physical/writeamp above use the WITH-WAL column — the stack view line carries both; file= includes Pebble's WAL and unreclaimed obsolete files (pando has neither)",
			"note: Pebble defers flush+compaction to background threads — that work appears in NO latency sample here, while pando pays its page writes inline at commit/checkpoint; weigh the latency columns with the phys columns, not alone",
		),
	}
	maps.Copy(rep.Config, harness.TraceConfig(tcfg))
	if *readPhase {
		rep.Config["scan-count"] = *scanCount
		rep.Config["scan-span"] = *scanSpan
		rep.Config["chg-horizon-frac"] = *chgHorizonFrac
	}
	if pinBatch >= 0 && !pinAt.IsZero() {
		rep.Extra = append(rep.Extra, fmt.Sprintf(
			"pin: sizeAtPin=%d sizeAtRelease=%d growthDuringPin=%d heldFor=%s release-drain=%s released-at-batch=%d",
			sizeAtPin, sizeAtRelease, int64(sizeAtRelease)-int64(sizeAtPin), pinReleased.Sub(pinAt), releaseDrain, releaseBatch))
		if *efos {
			rep.Extra = append(rep.Extra, fmt.Sprintf("efos-transitioned=%v (false = it behaved as a plain snapshot; the best-case bracket did not engage)", efosTransitioned.Load()))
		}
		rep.Extra = append(rep.Extra, fmt.Sprintf(
			"growth-slope bytes/batch (least-squares): pre-pin=%s during-pin=%s post-release=%s",
			harness.SlopeStr(sizes, 0, pinBatch-1), harness.SlopeStr(sizes, pinBatch, min(releaseBatch, *batches-1)), harness.SlopeStr(sizes, releaseBatch+1, *batches-1)))
		rep.Extra = append(rep.Extra, fmt.Sprintf(
			"latency-by-window: pre p50=%s p99=%s | during-pin p50=%s p99=%s | post-release p50=%s p99=%s",
			preLat.PercentileStr(0.50), preLat.PercentileStr(0.99),
			pinLat.PercentileStr(0.50), pinLat.PercentileStr(0.99),
			postLat.PercentileStr(0.50), postLat.PercentileStr(0.99)))
	}
	if pinBatch < 0 {
		if sl, ok := harness.FitSlope(sizes, 0, *batches-1); ok {
			rep.Extra = append(rep.Extra, fmt.Sprintf("growth-slope bytes/batch (least-squares): overall=%.0f", sl))
		}
	}
	if *seriesOut != "" {
		must(harness.WriteSeries(*seriesOut, sizes))
		rep.Extra = append(rep.Extra, "series-out="+*seriesOut)
	}
	rep.Extra = append(rep.Extra, readLines...)
	fmt.Print(rep.String())
}

// runBulk is the snapshot-install measurement: build external
// sstables from the shared sorted corpus (trace.BulkGen — identical
// bytes to the pando arm's Load) and Ingest them. Physical bytes are
// the sstable build writes plus any flush/compact/WAL work the
// ingestion triggers, plus the bytes of any source file the
// (dev,ino) oracle proves was byte-copied into the DB rather than
// hard-linked — those hit the disk twice. The ingest metric column
// is never added to phys: it counts file size link or copy alike
// (no oracle value), so it is reported for transparency only.
func runBulk(path string, n, payload, sstMB int, format pebble.FormatMajorVersion) {
	must(os.RemoveAll(path))
	opts := &pebble.Options{}
	// The caller picks the store format (EnsureDefaults alone would
	// pin the minimum supported): the format is the build's most
	// sensitive knob — v7 columnar writing is materially slower than
	// v3 row blocks on the rng corpus for ~0.2% size delta (magnitude
	// varies run to run; decision numbers come from the quiet box) —
	// so the suite brackets it instead of baking one answer in.
	opts.FormatMajorVersion = format
	opts.EnsureDefaults()
	db, err := pebble.Open(path, opts)
	must(err)
	m0 := db.Metrics()
	flushed0, compacted0, ingested0 := lsmColumns(m0)
	ingested0L6 := m0.Levels[6].TableBytesIngested
	wal0 := m0.WAL.BytesWritten

	gen, genOnly := harness.BulkCorpus(n, payload)

	sstDir := path + "-sst"
	must(os.RemoveAll(sstDir))
	must(os.MkdirAll(sstDir, 0o755))
	defer os.RemoveAll(sstDir)
	// Level 6 writer options: bulk-installed files land in the bottom
	// level (sorted, non-overlapping, empty LSM), so build them with
	// the bottom level's block/compression settings. storeFormat is
	// the one source for every format echo below (the live store's
	// answer, not the requested option).
	storeFormat := db.FormatMajorVersion()
	wOpts := opts.MakeWriterOptions(6, storeFormat.MaxTableFormat())
	target := uint64(sstMB) << 20

	var logicalBytes, sstBytes uint64
	var paths []string
	var sizes []uint64
	var w *sstable.Writer
	newSST := func() {
		fp := filepath.Join(sstDir, fmt.Sprintf("bulk-%06d.sst", len(paths)))
		f, err := vfs.Default.Create(fp, vfs.WriteCategoryUnspecified)
		must(err)
		w = sstable.NewWriter(objstorageprovider.NewFileWritable(f), wOpts)
		paths = append(paths, fp)
	}
	closeSST := func() {
		must(w.Close())
		st, err := os.Stat(paths[len(paths)-1])
		must(err)
		sstBytes += uint64(st.Size())
		sizes = append(sizes, uint64(st.Size()))
	}
	t0 := time.Now()
	newSST()
	for {
		k, v, ok := gen.Next()
		if !ok {
			break
		}
		logicalBytes += uint64(len(k) + len(v))
		if w.Raw().EstimatedSize() >= target {
			closeSST()
			newSST()
		}
		must(w.Set(k, v))
	}
	closeSST()
	// Link-or-copy oracle: vfs.LinkOrCopy falls back to a full byte
	// copy on most link errors (cross-device included) with no visible
	// metric difference — the ingest column counts file SIZE either
	// way. Record the source identities now (device AND inode: inode
	// numbers are unique only within one filesystem, and the copy
	// fallback's canonical trigger is exactly the cross-device case);
	// after ingest, a source absent from the DB dir's tables was
	// copied, and its bytes hit the disk a second time — added to
	// phys below. Sources are stat'd before Ingest because Ingest
	// removes them on success.
	type devIno struct{ dev, ino uint64 }
	srcID := make(map[devIno]uint64, len(paths))
	for i, p := range paths {
		var st syscall.Stat_t
		must(syscall.Stat(p, &st))
		srcID[devIno{uint64(st.Dev), st.Ino}] = sizes[i]
	}
	stats, err := db.IngestWithStats(context.Background(), paths)
	must(err)
	elapsed := time.Since(t0)
	dbID := make(map[devIno]bool)
	ents, err := os.ReadDir(path)
	must(err)
	for _, e := range ents {
		if filepath.Ext(e.Name()) != ".sst" {
			continue
		}
		var st syscall.Stat_t
		must(syscall.Stat(filepath.Join(path, e.Name()), &st))
		dbID[devIno{uint64(st.Dev), st.Ino}] = true
	}
	linked := 0
	var copiedBytes uint64
	for id, sz := range srcID {
		if dbID[id] {
			linked++
		} else {
			copiedBytes += sz
		}
	}

	// Validity check, outside the timed region: the numbers are
	// meaningless if the install silently dropped or corrupted pairs.
	// Exact key count via full scan; value equality on a stride of
	// re-generated pairs (the corpus is deterministic per seed).
	it, err := db.NewIter(nil)
	must(err)
	count := 0
	for ok := it.First(); ok; ok = it.Next() {
		count++
	}
	must(it.Close())
	if count != n {
		panic(fmt.Sprintf("readback: %d keys in LSM, want %d", count, n))
	}
	chk := trace.NewBulk(n, payload, harness.BulkSeed)
	stride := max(n/64, 1)
	probed := 0
	for i := 0; ; i++ {
		k, v, ok := chk.Next()
		if !ok {
			break
		}
		if i%stride != 0 {
			continue
		}
		got, closer, err := db.Get(k)
		must(err)
		if string(got) != string(v) {
			panic(fmt.Sprintf("readback: value mismatch at pair %d", i))
		}
		must(closer.Close())
		probed++
	}

	m := db.Metrics()
	flushed, compacted, ingested := lsmColumns(m)
	flushed -= flushed0
	compacted -= compacted0
	ingested -= ingested0
	ingestedL6 := m.Levels[6].TableBytesIngested - ingested0L6
	wal := m.WAL.BytesWritten - wal0
	// copiedBytes is any sst the link oracle proved was byte-copied
	// into the DB instead of hard-linked — those bytes hit the disk
	// twice and belong in phys.
	phys := sstBytes + copiedBytes + flushed + compacted + wal
	compactDebt := m.Compact.EstimatedDebt
	fileSize := m.DiskSpaceUsage()
	must(db.Close())

	filterName := "none"
	if wOpts.FilterPolicy != nil {
		filterName = wOpts.FilterPolicy.Name()
	}
	walLine := fmt.Sprintf("wal=%d (0 expected: the metric derives from L0 bytes-in + WAL size, and a pure ingest neither flushes nor writes the WAL)", wal)
	if wal != 0 {
		walLine = fmt.Sprintf("wal=%d — UNEXPECTED: this metric is derived from L0 bytes-in, so nonzero means a flush happened (e.g. an ingest falling back to the flushable path); this run is not a pure ingest measurement", wal)
	}
	rep := &harness.Report{
		Arm: "pebble",
		Config: map[string]any{
			"mode": "bulk", "pairs": n, "payload": payload,
			"sst-target-mb": sstMB, "seed": uint64(harness.BulkSeed),
			"pebble-version": "v2.1.6",
			"sst-writer": fmt.Sprintf("format=%s table=%s block=%d index-block=%d restart=%d compression=%s filter=%s (the knobs that shape the built tables; memtable/L0/cache knobs are inert for an empty-LSM L6 ingest)",
				storeFormat, wOpts.TableFormat, wOpts.BlockSize, wOpts.IndexBlockSize, wOpts.BlockRestartInterval, wOpts.Compression.Name, filterName),
		},
		Logical: logicalBytes, Physical: phys, FileSize: int64(fileSize),
		Elapsed: elapsed,
		Extra: append(harness.BulkExtras(n, elapsed, genOnly),
			fmt.Sprintf("stack-view: sst-build=%d (%d files) | link-ingest=%d (metric column, counts file size link or copy — in phys only the %d copied bytes) | flush=%d compact=%d %s",
				sstBytes, len(paths), ingested, copiedBytes, flushed, compacted, walLine),
			fmt.Sprintf("ingest-link-check: %d/%d files hard-linked ((dev,ino) match, the real link-vs-copy oracle; trustworthy alongside compact=0 — a compaction between ingest and this check could evict a table and read as copied); copied-bytes=%d", linked, len(paths), copiedBytes),
			fmt.Sprintf("ingest-by-level: L6=%d of %d total (equal = the clean bottom-level install); memtable-overlap: into-L0=%d bytes, files=%d",
				ingestedL6, ingested, stats.ApproxIngestedIntoL0Bytes, stats.MemtableOverlappingFiles),
			fmt.Sprintf("compact-debt-at-end=%d bytes", compactDebt),
			fmt.Sprintf("readback: count=%d exact, %d value probes ok (outside the timed region)", count, probed),
			"posture: Ingest is durable on return (each sst fsynced at writer Close, MANIFEST synced by the version edit) — the analogue of the pando arm's one sync-per-commit Load",
			"note: default Snappy compression runs over the rng-incompressible corpus — CPU spent for ~0% size return, a Pebble-side ns/pair handicap that is an artifact of the stand-in corpus; writeamp is unaffected",
			"note: the build-throughput headline is highly format-sensitive (v7 columnar writing costs materially more build time than v3 row blocks on this corpus for ~0.2% size delta) — run both -bulk-format arms and compare within one collection; at v7 the store's value-separation feature is NOT exercised here (a standalone sstable writer has no blob writer wired), so this path pays v7's write cost without v7's bulk-path benefit",
			"note: phys excludes Pebble's MANIFEST/OPTIONS catalog writes while the pando arm's phys includes its registry/meta pages — per-engine catalog conventions differ by a few KB; file= includes both engines' catalogs",
		),
	}
	fmt.Print(rep.String())
}

// lsmColumns sums the per-level flush/compact/ingest byte columns of
// a metrics snapshot — one summing rule for every accounting site.
func lsmColumns(m *pebble.Metrics) (flushed, compacted, ingested uint64) {
	for i := range m.Levels {
		flushed += m.Levels[i].TableBytesFlushed + m.Levels[i].BlobBytesFlushed
		compacted += m.Levels[i].TableBytesCompacted + m.Levels[i].BlobBytesCompacted
		ingested += m.Levels[i].TableBytesIngested
	}
	return
}

// barrierSemantics names what ckptLat actually timed per posture —
// the two shapes are NOT directly comparable under one label: the
// nosync barrier is a full Sync commit (batch apply + WAL append +
// fsync in one call), while the disabled barrier times only the
// Flush after a separate NoSync commit (barrier-pure, like the pando
// arm's checkpoint).
func barrierSemantics(walDisabled bool) string {
	if walDisabled {
		return "Flush only, barrier-pure — comparable to pando's checkpoint column"
	}
	return "full Sync commit incl. batch apply — NOT directly comparable to pando's barrier-pure checkpoint column"
}

// walColumnNote marks the wal column's provenance in the stack view.
func walColumnNote(walDisabled bool) string {
	if walDisabled {
		return " | wal-mode=disabled: with/no-wal columns are INTENTIONALLY equal; wal zeroed by construction"
	}
	return " | wal is Pebble's derived estimate (L0 bytes-in + live WAL size), not measured device bytes"
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
