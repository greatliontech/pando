// pebblearm runs the Pebble side of the comparison suite over the
// identical logical trace the pando arm consumes, encoded with
// protodb's production Pebble layout (trace.PebbleKey: one merged
// keyspace, class prefixes, framed plain-HLC version suffixes) under
// the replicated production engine configuration (mvcc.go: split
// comparer, prefix bloom, HLC block-property collector). Physical
// bytes come from Pebble's own Metrics (WAL + flush + compaction +
// ingest bytes), reported WITH AND WITHOUT the WAL column — under the
// consensus substrate the engine WAL duplicates work tugboat's log
// already did (the stack-view guard of the suite's method contract,
// comparebench/results/README.md §Method). One atomic Pebble
// batch per apply. The corpus is rng-filled (incompressible) by
// design; Pebble keeps its default compression and the config echoes
// every non-default.
// Durability postures (comparebench/results/README.md §Durability
// postures): -sync=true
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
	"bytes"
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
	walMode := flag.String("wal-mode", "nosync", "consensus-substrate durability bracket (comparebench/results/README.md §Durability postures): nosync = today's protodb shape (WAL on, NoSync batches, barrier = cadence Sync commit); disabled = the D1-exploiting shape (DisableWAL — crash replays tugboat's log above the durable lastApplied; barrier = cadence Flush)")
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
	pointCount := flag.Int("point-count", 2000, "read phase: number of point reads per read_ts variant (probes are hash-scattered and may repeat a key)")
	pastFrac := flag.Float64("past-frac", 0.5, "read phase: the past read_ts as a fraction of the HLC span (the version-depth / time-travel axis)")
	txnFrac := flag.Float64("txn-frac", 0, "share of doc writes routed through the replicated intent tail (intent set -> resolve+delete+txn record; NOT write-amp-comparable across different values)")
	txnWrites := flag.Int("txn-writes", 1, "intent writes per transaction record (the txn-record-churn bracket knob)")
	indexChurn := flag.Float64("index-churn", 0.5, "per-slot probability a repeat doc write changed that indexed value (diff-based maintenance: churn = tombstone version + new-key insert, unchanged = nothing; a bracket knob — runs with different values are NOT index-volume-comparable)")
	indexVal := flag.Int("index-val", 24, "index entry value bytes: 0 = the contract's empty non-covering value, >= 8 = a covering blob (default 24 — the covering model); bracket {0, 24} when gating on index volume; runs differing here are NOT index-volume-comparable")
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
	if *pastFrac <= 0 || *pastFrac > 1 {
		panic("past-frac must be in (0, 1]")
	}
	if *pointCount <= 0 {
		panic("point-count must be > 0")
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
	tcfg.IndexChurn = *indexChurn
	tcfg.IndexVal = *indexVal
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
		// (comparebench/results/README.md §Encoding fidelity). A
		// delete contributes its key bytes only (Val nil).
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
		hz := harness.ReadHorizons(gen, *pastFrac, *chgHorizonFrac)
		// Probe derivations live in the trace package — one home, so
		// the two arms' probe streams cannot drift.
		scanProbe, pointProbe := gen.ScanProbe, gen.PointProbe
		// Scan iterator options replicate protodb's version-collapse
		// posture (pebblekv applyRangeKeyMasking): KeyTypes promoted
		// to PointsAndRanges and RangeKeyMasking.Suffix set to the
		// read_ts's 13-byte Split-suffix. The arm's store holds no
		// range keys, so this is fidelity of cost shape, not
		// function.
		scanOpts := func(ks trace.Keyspace, readTs uint64) *pebble.IterOptions {
			return &pebble.IterOptions{
				LowerBound:      []byte(trace.PebblePrefix(ks)),
				UpperBound:      trace.PebblePrefixEnd(ks),
				KeyTypes:        pebble.IterKeyTypePointsAndRanges,
				RangeKeyMasking: pebble.RangeKeyMasking{Suffix: trace.PebbleRangeSuffix(readTs)},
			}
		}

		// The MVCC collapse scan at read_ts (mvcc.md §Scan reads,
		// K4): SeekGE(logical ∥ frame(read_ts)) lands the newest
		// version <= read_ts; NextPrefix advances to the next logical
		// key's newest version; when that version is newer than
		// read_ts, re-seek within its logical at read_ts (the
		// funnel's clamp — a no-op at read_ts=now).
		scanWalk := func(ks trace.Keyspace, readTs uint64, it *pebble.Iterator, probe []byte, visit func(k, v []byte)) int {
			n, live := 0, 0
			ok := it.SeekGE(trace.PebbleVersionedSeek(nil, ks, probe, readTs))
			for ok && n < *scanSpan {
				k := it.Key()
				logical, ts := trace.PebbleDecodeVersioned(ks, k)
				if ts > readTs {
					// Newer than the read horizon: clamp (strictly
					// forward — newer versions sort before older).
					ok = it.SeekGE(trace.PebbleVersionedSeek(nil, ks, append([]byte(nil), logical...), readTs))
					continue
				}
				v := it.Value()
				if visit != nil {
					// The fingerprint oracle sees the RAW walk,
					// tombstones included (cross-arm identical).
					visit(k, v)
				}
				// A dead logical consumes span but is not a visible
				// entry (trace.VisibleEntry — the one home for the
				// contract's tombstone skip).
				if trace.VisibleEntry(ks, v) {
					live++
				}
				n++
				ok = it.NextPrefix()
			}
			return live
		}
		runScan := func(class string, ks trace.Keyspace, probeAt func(int) []byte, label string, readTs uint64) int {
			lat := &harness.Latencies{}
			entries := 0
			s0 := time.Now()
			for r := 0; r < *scanCount; r++ {
				probe := probeAt(r)
				t0 := time.Now()
				it, err := db.NewIter(scanOpts(ks, readTs))
				must(err)
				entries += scanWalk(ks, readTs, it, probe, nil)
				must(it.Close())
				lat.Add(time.Since(t0))
			}
			readLines = append(readLines, harness.ScanLine(class, label, *scanCount, *scanSpan, entries, lat, time.Since(s0)))
			return entries
		}
		pastLabel := fmt.Sprintf("read_ts=past %.0f%%", *pastFrac*100)
		scanEntries := runScan("logical-scan", trace.KSData, scanProbe, "read_ts=now", hz.Now)
		scanPastEntries := runScan("logical-scan", trace.KSData, scanProbe, pastLabel, hz.Past)
		// The index-read class (Measurement 3): collapse scans over the
		// idx/ keyspace — probes derive term hashes the same way the
		// trace writes them.
		idxProbe := gen.IndexProbe
		idxEntries := runScan("index-scan", trace.KSIndex, idxProbe, "read_ts=now", hz.Now)
		idxPastEntries := runScan("index-scan", trace.KSIndex, idxProbe, pastLabel, hz.Past)

		// Point reads at read_ts, protodb's production Get shape
		// (pebblekv mvccReader.Get): PER CALL, open an iterator with
		// prefix bounds, SeekPrefixGE (the prefix bloom's consumer —
		// K5), validate length + prefix, copy the value, close.
		// Nothing is reused across reads (the earlier whole-pass
		// iterator was both cheaper than production and a de facto
		// pin the read path must not hold, P3). Misses are real at
		// past read_ts; their count is a cross-arm oracle.
		pointBounds := func(logical []byte) (lo, hi []byte) {
			lo = trace.PebbleBarePrefix(nil, trace.KSData, logical)
			hi = append(append([]byte(trace.PebblePrefix(trace.KSData)), logical...), 0x01)
			return lo, hi
		}
		pointOnce := func(logical []byte, readTs uint64) (v []byte, hit bool) {
			lo, hi := pointBounds(logical)
			it, err := db.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: hi})
			must(err)
			defer func() { must(it.Close()) }()
			if !it.SeekPrefixGE(trace.PebbleVersionedSeek(nil, trace.KSData, logical, readTs)) {
				return nil, false
			}
			k := it.Key()
			if len(k) != len(lo)+13 || !bytes.Equal(k[:len(lo)], lo) {
				return nil, false
			}
			return append([]byte(nil), it.Value()...), true
		}
		runPoint := func(label string, readTs uint64) {
			hitLat, missLat := &harness.Latencies{}, &harness.Latencies{}
			hits, misses := 0, 0
			s0 := time.Now()
			for r := 0; r < *pointCount; r++ {
				probe := pointProbe(r)
				t0 := time.Now()
				_, hit := pointOnce(probe, readTs)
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
		readLines = append(readLines, "point-read posture: per-read NewIter(prefix bounds)+SeekPrefixGE+value copy+Close with the seek key built inside the timed window — protodb's production per-call Get shape; no iterator reuse across reads")

		chgN := 0
		chgBound := trace.PebblePrefixEnd(trace.KSChg)
		var chgSeek []byte
		if *withChg {
			chgSeek = append([]byte(trace.PebblePrefix(trace.KSChg)), trace.ChgHorizon(hz.Chg)...)
			t0 := time.Now()
			it, err := db.NewIter(&pebble.IterOptions{UpperBound: chgBound})
			must(err)
			for ok := it.SeekGE(chgSeek); ok; ok = it.Next() {
				_ = it.Value()
				chgN++
			}
			must(it.Close())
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
		// count must equal its timed pass's count — same probes,
		// unchanged store; a mismatch is a walk fault, not noise.
		scanFP, scanPastFP := harness.NewFingerprint(), harness.NewFingerprint()
		idxFP, idxPastFP := harness.NewFingerprint(), harness.NewFingerprint()
		pointFP, pointPastFP := harness.NewFingerprint(), harness.NewFingerprint()
		chgFP := harness.NewFingerprint()
		scanN, scanPastN, idxN, idxPastN, pointN, pointPastN, chgVN := 0, 0, 0, 0, 0, 0, 0
		verifyScan := func(ks trace.Keyspace, probeAt func(int) []byte, readTs uint64, fp *harness.Fingerprint, n *int) {
			// The fingerprint records the RAW walk (tombstones
			// included — cross-arm identical); the count mirrors the
			// timed pass's VISIBLE entries via the walk's return.
			for r := 0; r < *scanCount; r++ {
				probe := probeAt(r)
				it, err := db.NewIter(scanOpts(ks, readTs))
				must(err)
				*n += scanWalk(ks, readTs, it, probe, func(k, v []byte) {
					kl, _ := trace.PebbleDecodeVersioned(ks, k)
					fp.AddRecord(kl, v)
				})
				must(it.Close())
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
				if v, hit := pointOnce(probe, readTs); hit {
					fp.AddRecord(probe, v)
				} else {
					fp.AddRecord(probe, missMark)
				}
				*n++
			}
		}
		verifyPoint(hz.Now, pointFP, &pointN)
		verifyPoint(hz.Past, pointPastFP, &pointPastN)
		if *withChg {
			it, err := db.NewIter(&pebble.IterOptions{UpperBound: chgBound})
			must(err)
			for ok := it.SeekGE(chgSeek); ok; ok = it.Next() {
				chgFP.AddRecord(it.Key()[len(trace.PebblePrefix(trace.KSChg)):], it.Value())
				chgVN++
			}
			must(it.Close())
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
		// K5 evidence: the table-filter counters prove the prefix
		// bloom was consulted at run time (mvccAssertInstalled proves
		// only that the policy is installed).
		fm := db.Metrics().Filter
		readLines = append(readLines, fmt.Sprintf(
			"bloom-filter: hits=%d misses=%d (nonzero hits = SeekPrefixGE pruned sstables via the prefix bloom — K5 evidenced at run time)",
			fm.Hits, fm.Misses))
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
		rep.Config["point-count"] = *pointCount
		rep.Config["past-frac"] = *pastFrac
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
	// The production MVCC configuration (mvcc.go: split comparer,
	// prefix bloom, HLC collector), with the store format overridden
	// by the caller — the format is the build's most sensitive knob
	// (v7 columnar writing is materially slower than v3 row blocks
	// on the rng corpus for ~0.2% size delta; magnitude varies run
	// to run — decision numbers come from the quiet box), so the
	// suite brackets it instead of baking one answer in.
	opts := mvccOptions()
	opts.FormatMajorVersion = format
	db, err := pebble.Open(path, opts)
	must(err)
	m0 := db.Metrics()
	flushed0, compacted0, ingested0 := lsmColumns(m0)
	ingested0L6 := m0.Levels[6].TableBytesIngested
	wal0 := m0.WAL.BytesWritten

	pebbleEnc := func(dst, logical []byte, ts uint64) []byte {
		return trace.PebbleKey(dst, trace.Op{KS: trace.KSData, Logical: logical, TS: ts})
	}
	gen, genOnly := harness.BulkCorpus(n, payload, pebbleEnc)
	var keyBuf []byte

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

	var logicalBytes, contentBytes, sstBytes uint64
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
		logical, ts, v, ok := gen.Next()
		if !ok {
			break
		}
		// The arm's production encoding (framed plain-HLC keys under
		// the split comparer the writer options carry), timed but
		// covered by the generator baseline (BulkCorpus pre-walks
		// through the same encoder); the buffer is reused — the
		// sstable writer copies key and value.
		keyBuf = pebbleEnc(keyBuf[:0], logical, ts)
		logicalBytes += uint64(len(keyBuf) + len(v))
		contentBytes += uint64(len(logical) + len(v))
		if w.Raw().EstimatedSize() >= target {
			closeSST()
			newSST()
		}
		must(w.Set(keyBuf, v))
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
		logical, ts, v, ok := chk.Next()
		if !ok {
			break
		}
		if i%stride != 0 {
			continue
		}
		k := pebbleEnc(nil, logical, ts)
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
			harness.DenominatorsLine(logicalBytes, contentBytes, phys),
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
