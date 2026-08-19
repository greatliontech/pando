// pebblearm runs the Pebble side of the comparison suite over the
// identical trace the pando arm consumes. Physical bytes come from
// Pebble's own Metrics (WAL + flush + compaction + blob bytes), reported
// WITH AND WITHOUT the WAL column — under raft the WAL duplicates
// work the raft log already does (the charter's stack-view guard).
// Key mapping: the trace's keyspaces are prefix-disjoint (doc/, idx/,
// lastApplied, c/), so batches carry the raw bytes — one atomic
// Pebble batch per apply, exactly protodb's keyspace-prefix usage.
// The corpus is rng-filled (incompressible) by design; Pebble keeps
// its default compression and the config echoes every non-default.
// Durability postures: -sync=true commits every batch with
// pebble.Sync (the fsync-per-commit posture); -sync=false commits
// NoSync with a Sync commit every -checkpoint-every batches — the
// raft posture's durable floor, cost attributed to the triggering
// batch exactly like the pando arm's checkpoint.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/greatliontech/pando/comparebench/harness"
	"github.com/greatliontech/pando/comparebench/trace"
)

// sfxMax is above every real version suffix (the complement of HLC 0).
var sfxMax = []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}

func main() {
	path := flag.String("path", "compare.pebble", "db dir")
	batches := flag.Int("batches", 20000, "apply batches to run (> 0)")
	sync := flag.Bool("sync", false, "WAL fsync per batch (false = raft posture: NoSync + cadence sync)")
	ckptEvery := flag.Int("checkpoint-every", 64, "raft posture: Sync-commit cadence in batches (the durable floor; 0 = never sync in-run — explicit opt-out, the closing floor still syncs)")
	pin := flag.Duration("pin", 0, "hold a snapshot for this long mid-run (measurement 2)")
	efos := flag.Bool("efos", false, "use an EventuallyFileOnlySnapshot for the pin (Pebble's best case; default = the plain snapshot protodb takes)")
	sampleEvery := flag.Int("sample-every", 0, "sample disk usage every N batches (0 = batches/200)")
	seriesOut := flag.String("series-out", "", "write the (batch,size) series as CSV to this file")
	withChg := flag.Bool("with-chg", false, "trace writes a change-feed entry per doc write")
	readPhase := flag.Bool("read-phase", false, "after the write run: logical scans and (with -with-chg) changed-since-T")
	scanCount := flag.Int("scan-count", 2000, "read phase: number of logical-range scans")
	scanSpan := flag.Int("scan-span", 50, "read phase: logical keys per scan")
	chgHorizonFrac := flag.Float64("chg-horizon-frac", 0.10, "read phase: changed-since horizon fraction")
	flag.Parse()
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
	must(os.RemoveAll(*path))
	opts := &pebble.Options{}
	opts.EnsureDefaults()
	db, err := pebble.Open(*path, opts)
	must(err)
	// Baseline metrics: OPTIONS/MANIFEST/initial-WAL bytes from Open
	// must not count against the workload (pandoarm subtracts its
	// physStart the same way).
	ccLo, ccHi := opts.CompactionConcurrencyRange()
	m0 := db.Metrics()
	var flushed0, compacted0, ingested0 uint64
	for i := range m0.Levels {
		flushed0 += m0.Levels[i].TableBytesFlushed + m0.Levels[i].BlobBytesFlushed
		compacted0 += m0.Levels[i].TableBytesCompacted + m0.Levels[i].BlobBytesCompacted
		ingested0 += m0.Levels[i].TableBytesIngested
	}
	wal0 := m0.WAL.BytesWritten

	tcfg := trace.Default()
	tcfg.WithChg = *withChg
	gen := trace.New(tcfg)
	preLat, pinLat, postLat := &harness.Latencies{}, &harness.Latencies{}, &harness.Latencies{}
	ckptLat := &harness.Latencies{}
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
		t0 := time.Now()
		wb := db.NewBatch()
		for _, op := range b.Ops {
			must(wb.Set(op.Key, op.Val, nil))
		}
		doSync := *sync || (*ckptEvery > 0 && (i+1)%*ckptEvery == 0)
		if doSync {
			c0 := time.Now()
			must(wb.Commit(pebble.Sync))
			if !*sync {
				ckptLat.Add(time.Since(c0))
			}
		} else {
			must(wb.Commit(pebble.NoSync))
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
	// checkpoint: a real WAL record + fsync (an EMPTY batch commit is
	// a documented no-op — Batch.Empty short-circuits before the WAL),
	// making every NoSync batch since the last cadence sync durable.
	must(db.LogData([]byte("floor"), pebble.Sync))
	elapsed := time.Since(start)

	var readLines []string
	var sizeBeforeRead uint64
	if *readPhase {
		sizeBeforeRead = diskUsage()
		scans, span := *scanCount, *scanSpan
		scanLat := &harness.Latencies{}
		entries := 0
		s0 := time.Now()
		for r := 0; r < scans; r++ {
			probe := fmt.Appendf(nil, "doc/%08x", uint32(r)*2654435761%uint32(tcfg.LogicalKeys))
			t0 := time.Now()
			// NextLogical's Pebble mirror under the default comparer:
			// after counting a logical key's newest version, seek past
			// its whole version run (logical + 0xff x 12 is above every
			// real suffix — the complement of hlc 0). Step-through
			// (Next over every version) would charge Pebble ~1/repeat
			// -fraction iterator+merge steps per counted key — a
			// harness artifact, not an engine property. Bounded to the
			// doc keyspace like pando's per-tree cursor.
			it, err := db.NewIter(&pebble.IterOptions{UpperBound: []byte("doc0")})
			must(err)
			n := 0
			var skip []byte
			ok := it.SeekGE(probe)
			for ok && n < span {
				k := it.Key()
				if len(k) < 12 {
					break
				}
				logical := k[:len(k)-12]
				n++
				entries++
				_ = it.Value()
				skip = append(append(skip[:0], logical...), sfxMax...)
				ok = it.SeekGE(skip)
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
		if *withChg {
			span := gen.HLC() - (uint64(1) << 40)
			horizon := gen.HLC() - uint64(float64(span)**chgHorizonFrac)
			t0 := time.Now()
			n := 0
			it, err := db.NewIter(&pebble.IterOptions{UpperBound: []byte("c0")})
			must(err)
			for ok := it.SeekGE(trace.ChgKeyAt(horizon)); ok; ok = it.Next() {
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
		}
	}

	// LSM write amp is a steady-state number: work deferred into
	// compaction debt at run end would deflate it. Report the debt so
	// a short run cannot masquerade as steady state (the box protocol
	// runs long and checks this line).
	m := db.Metrics()
	compactDebt := m.Compact.EstimatedDebt
	var flushed, compacted, ingested uint64
	for i := range m.Levels {
		flushed += m.Levels[i].TableBytesFlushed + m.Levels[i].BlobBytesFlushed
		compacted += m.Levels[i].TableBytesCompacted + m.Levels[i].BlobBytesCompacted
		ingested += m.Levels[i].TableBytesIngested
	}
	flushed -= flushed0
	compacted -= compacted0
	ingested -= ingested0
	wal := m.WAL.BytesWritten - wal0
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

	syncMode := "raft (NoSync + cadence)"
	if *sync {
		syncMode = "sync-per-batch"
	}
	rep := &harness.Report{
		Arm: "pebble",
		Config: map[string]any{
			"batches": *batches, "sync": syncMode, "checkpoint-every": *ckptEvery,
			"pin": pin.String(), "efos": *efos, "sample-every": se,
			"with-chg": *withChg, "read-phase": *readPhase,
			"pebble-version": "v2.1.6",
			"pebble-options": fmt.Sprintf("defaults: memtable=%d l0-compaction-threshold=%d lbase-max=%d cache=%d compaction-concurrency=%d-%d; default compression (corpus is rng-incompressible by design)",
				opts.MemTableSize, opts.L0CompactionThreshold, opts.LBaseMaxBytes, opts.CacheSize, ccLo, ccHi),
			"layout-note": "one merged keyspace (prefix-disjoint); pando uses four separate trees — each engine's native idiom",
			"trace-seed":  tcfg.Seed, "logical-keys": tcfg.LogicalKeys,
			"batch-ops": tcfg.BatchOps, "doc-bytes": fmt.Sprintf("%d-%d", tcfg.DocMin, tcfg.DocMax),
			"index-per-doc": tcfg.IndexPerDoc,
		},
		Logical: gen.LogicalBytes, Physical: physWithWAL, FileSize: int64(fileSize),
		Elapsed: elapsed, Batches: *batches, Lat: preLat,
		Extra: []string{
			fmt.Sprintf("stack-view: phys-with-wal=%d (amp %.2f) | phys-no-wal=%d (amp %.2f) | wal=%d flush=%d compact=%d ingest=%d",
				physWithWAL, float64(physWithWAL)/float64(gen.LogicalBytes),
				physNoWAL, float64(physNoWAL)/float64(gen.LogicalBytes),
				wal, flushed, compacted, ingested),
			fmt.Sprintf("repeat-write-fraction=%.3f (version-append share of doc writes)", float64(gen.RepeatWrites)/float64(gen.Writes)),
			fmt.Sprintf("sync-commits=%d sync-p50=%s sync-p99=%s (cost also inside the triggering batch's sample)", ckptLat.N(), ckptLat.PercentileStr(0.50), ckptLat.PercentileStr(0.99)),
			fmt.Sprintf("compact-debt-at-end=%d bytes (deferred LSM work not yet in the compacted column; under the default single compactor a fast writer holds a NONZERO plateau — steady state means stable across runs, not zero)", compactDebt),
			"note: the headline latency line is the PRE-PIN window (whole run when no pin); Physical/writeamp above use the WITH-WAL column — the stack view line carries both; file= includes Pebble's WAL and unreclaimed obsolete files (pando has neither)",
			"note: Pebble defers flush+compaction to background threads — that work appears in NO latency sample here, while pando pays its page writes inline at commit/checkpoint; weigh the latency columns with the phys columns, not alone",
		},
	}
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

func must(err error) {
	if err != nil {
		panic(err)
	}
}
