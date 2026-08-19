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
	flag.Parse()
	if *batches <= 0 {
		panic("batches must be > 0")
	}

	_ = os.Remove(*path)
	db, err := pando.Open(*path, pando.Options{Anchored: *anchored, PageSize: *pageSize})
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
		for _, name := range []string{"data", "index"} {
			if _, err := tx.CreateTree(name, cfg); err != nil {
				return err
			}
		}
		_, err := tx.CreateTree("meta", pando.TreeConfig{})
		return err
	}))

	tcfg := trace.Default()
	gen := trace.New(tcfg)
	lat := &harness.Latencies{}
	ckptLat := &harness.Latencies{}
	physStart := db.Stats().WrittenBytes
	start := time.Now()
	var snap *pando.Snapshot
	var pinAt, pinReleased time.Time
	var sizeAtPin, sizeAtRelease int64
	pinBatch := -1
	if *pin > 0 {
		pinBatch = *batches / 4
	}
	release := func() {
		must(snap.Close())
		snap = nil
		pinReleased = time.Now()
		st, _ := os.Stat(*path)
		sizeAtRelease = st.Size()
	}
	for i := 0; i < *batches; i++ {
		if i == pinBatch {
			s, err := db.Snapshot()
			must(err)
			snap = s
			pinAt = time.Now()
			st, _ := os.Stat(*path)
			sizeAtPin = st.Size()
		}
		if snap != nil && time.Since(pinAt) > *pin {
			release()
		}
		b := gen.Next()
		t0 := time.Now()
		must(db.Update(func(tx *pando.Tx) error {
			for _, op := range b.Ops {
				tr, err := tx.Tree(op.Tree)
				if err != nil {
					return err
				}
				if err := tr.Put(op.Key, op.Val); err != nil {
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
		lat.Add(time.Since(t0))
	}
	if snap != nil {
		// A pin outliving the run releases here, so the release fields
		// are always set when a pin ran.
		release()
	}
	must(db.Checkpoint())
	elapsed := time.Since(start)
	stats := db.Stats()
	phys := stats.WrittenBytes - physStart
	must(db.Close())
	st, _ := os.Stat(*path)

	rep := &harness.Report{
		Arm: "pando",
		Config: map[string]any{
			"batches": *batches, "epsilon": *epsilon, "pagesize": *pageSize,
			"anchored": *anchored, "checkpoint-every": *ckptEvery, "pin": pin.String(),
			"trace-seed": tcfg.Seed, "logical-keys": tcfg.LogicalKeys,
			"batch-ops": tcfg.BatchOps, "doc-bytes": fmt.Sprintf("%d-%d", tcfg.DocMin, tcfg.DocMax),
			"index-per-doc": tcfg.IndexPerDoc,
		},
		Logical: gen.LogicalBytes, Physical: phys, FileSize: st.Size(),
		Elapsed: elapsed, Batches: *batches, Lat: lat,
		Extra: []string{
			fmt.Sprintf("repeat-write-fraction=%.3f (version-append share of doc writes)", float64(gen.RepeatWrites)/float64(gen.Writes)),
			fmt.Sprintf("reused-pages=%d released-pages=%d (reclaim active iff > 0)", stats.ReusedPages, stats.ReleasedPages),
			fmt.Sprintf("checkpoints=%d checkpoint-p50=%s checkpoint-p99=%s (cost also inside the triggering batch's sample)", ckptLat.N(), ckptLat.Percentile(0.50), ckptLat.Percentile(0.99)),
			"note: phys excludes Close()'s tail writes; file includes them",
		},
	}
	if pinBatch >= 0 {
		rep.Extra = append(rep.Extra, fmt.Sprintf(
			"pin: sizeAtPin=%d sizeAtRelease=%d growthDuringPin=%d heldFor=%s",
			sizeAtPin, sizeAtRelease, sizeAtRelease-sizeAtPin, pinReleased.Sub(pinAt)))
	}
	fmt.Print(rep.String())
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
