// Package harness carries the pieces both comparison arms share —
// latency collection, percentiles, and self-describing run reports —
// so the pando and Pebble arms stay symmetric by construction (the
// charter's core requirement: identical traces, identical
// methodology, per-engine physical-byte accounting).
package harness

import (
	"flag"
	"fmt"
	"os"
	"sort"
	"time"

	"github.com/greatliontech/pando/comparebench/trace"
)

// Latencies collects per-batch commit latencies.
type Latencies struct{ v []time.Duration }

// Add records one sample.
func (l *Latencies) Add(d time.Duration) { l.v = append(l.v, d) }

// N is the sample count.
func (l *Latencies) N() int { return len(l.v) }

// Percentile returns the q-quantile (0 <= q <= 1); zero when empty.
func (l *Latencies) Percentile(q float64) time.Duration {
	if len(l.v) == 0 {
		return 0
	}
	sort.Slice(l.v, func(i, j int) bool { return l.v[i] < l.v[j] })
	return l.v[int(q*float64(len(l.v)-1))]
}

// PercentileStr is Percentile for reports: "n/a" for an empty series,
// never a fake zero.
func (l *Latencies) PercentileStr(q float64) string {
	if len(l.v) == 0 {
		return "n/a"
	}
	return l.Percentile(q).String()
}

// Report is one run's self-describing result: every knob echoed, the
// numbers labeled. Print with String.
type Report struct {
	Arm      string
	Config   map[string]any // every knob that shaped the run
	Logical  uint64         // logical bytes the trace handed the engine
	Physical uint64         // engine-accounted physical bytes written
	FileSize int64
	Elapsed  time.Duration
	Batches  int
	Lat      *Latencies
	Extra    []string // measurement-specific lines
}

func (r *Report) String() string {
	s := fmt.Sprintf("arm=%s\n", r.Arm)
	keys := make([]string, 0, len(r.Config))
	for k := range r.Config {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		s += fmt.Sprintf("  %s=%v\n", k, r.Config[k])
	}
	amp := 0.0
	if r.Logical > 0 {
		amp = float64(r.Physical) / float64(r.Logical)
	}
	s += fmt.Sprintf("logical=%d phys=%d writeamp=%.2f file=%d\n", r.Logical, r.Physical, amp, r.FileSize)
	if r.Lat != nil && r.Lat.N() > 0 && r.Elapsed > 0 {
		s += fmt.Sprintf("latency p50=%s p99=%s throughput=%.0f batches/s\n",
			r.Lat.Percentile(0.50), r.Lat.Percentile(0.99), float64(r.Batches)/r.Elapsed.Seconds())
	}
	for _, e := range r.Extra {
		s += e + "\n"
	}
	return s
}

// Sample is one point of a growth series: file/disk size before batch.
type Sample struct {
	Batch int
	Size  int64
}

// FitSlope least-squares-fits bytes/batch over the window's samples
// (inclusive bounds); ok=false with fewer than two samples — callers
// print n/a, never a fake zero.
func FitSlope(sizes []Sample, lo, hi int) (float64, bool) {
	var n, sx, sy, sxx, sxy float64
	for _, sm := range sizes {
		if sm.Batch < lo || sm.Batch > hi {
			continue
		}
		x, y := float64(sm.Batch), float64(sm.Size)
		n++
		sx += x
		sy += y
		sxx += x * x
		sxy += x * y
	}
	if n < 2 {
		return 0, false
	}
	den := n*sxx - sx*sx
	if den == 0 {
		return 0, false
	}
	return (n*sxy - sx*sy) / den, true
}

// SlopeStr renders FitSlope for reports.
func SlopeStr(sizes []Sample, lo, hi int) string {
	if s, ok := FitSlope(sizes, lo, hi); ok {
		return fmt.Sprintf("%.0f", s)
	}
	return "n/a"
}

// BulkSeed is the shared bulk-corpus seed. One constant, one home:
// the two arms' corpus identity must not be able to drift apart on a
// copied literal.
const BulkSeed = 0xB01DFACE

// BulkCorpus returns an arm's bulk corpus source plus the generator's
// own timed cost (a full pre-walk of an identical twin) — the
// baseline a reader subtracts from a build time, since the generator
// runs inside the timed region on both arms.
func BulkCorpus(n, payload int) (*trace.BulkGen, time.Duration) {
	base := trace.NewBulk(n, payload, BulkSeed)
	t0 := time.Now()
	for {
		if _, _, ok := base.Next(); !ok {
			break
		}
	}
	return trace.NewBulk(n, payload, BulkSeed), time.Since(t0)
}

// BulkExtras renders the two report lines every bulk arm shares, so
// the formats cannot drift between arms.
func BulkExtras(n int, elapsed, genOnly time.Duration) []string {
	return []string{
		fmt.Sprintf("ns/pair=%.0f pairs/s=%.0f", float64(elapsed.Nanoseconds())/float64(n), float64(n)/elapsed.Seconds()),
		fmt.Sprintf("generator-baseline=%s (%.0f ns/pair; runs inside the timed region — subtract for the build alone)", genOnly, float64(genOnly.Nanoseconds())/float64(n)),
	}
}

// Fingerprint is an order-sensitive FNV-1a over the value bytes a
// read path visits — the cross-arm read-correctness oracle: both
// arms consume the identical logical trace, so a read phase walking
// the same probes must fingerprint identically on both engines; a
// divergence means one arm's reads are wrong (ordering, version
// choice, or a lost write), not merely slow.
type Fingerprint struct{ h uint64 }

// NewFingerprint returns the FNV-1a offset basis.
func NewFingerprint() *Fingerprint { return &Fingerprint{h: 1469598103934665603} }

// AddRecord folds one (class-local key, value) record in,
// length-delimited so record boundaries are part of the digest. The
// key is the ENGINE-NEUTRAL part (logical key / chg body) — encoded
// keys differ between arms by construction, but the logical identity
// must match, so a walk returning right values under wrong keys
// diverges.
func (f *Fingerprint) AddRecord(k, v []byte) {
	h := f.h
	h = (h ^ uint64(len(k))) * 1099511628211
	for _, c := range k {
		h = (h ^ uint64(c)) * 1099511628211
	}
	h = (h ^ uint64(len(v))) * 1099511628211
	for _, c := range v {
		h = (h ^ uint64(c)) * 1099511628211
	}
	f.h = h
}

// Sum is the current digest.
func (f *Fingerprint) Sum() uint64 { return f.h }

// FingerprintLine renders the cross-arm oracle line — one format,
// one home, so the two arms' lines stay byte-comparable. A read
// phase that visited nothing must say so rather than print the
// bases as a vacuous "match".
func FingerprintLine(scan, chg *Fingerprint, scanRecords, chgRecords int) string {
	s, c := fmt.Sprintf("%016x", scan.Sum()), fmt.Sprintf("%016x", chg.Sum())
	if scanRecords == 0 {
		s = "EMPTY (0 records — not evidence of agreement)"
	}
	if chgRecords == 0 {
		c = "n/a (no chg phase)"
	}
	return fmt.Sprintf("read-fingerprint: scan=%s chg=%s (cross-arm oracle over logical key + value records: both arms must print identical fingerprints on the identical trace — a divergence is a read-correctness fault, not a perf difference; computed in an untimed verification pass)", s, c)
}

// TraceConfig returns the shared trace-shape config entries — one
// home, so the two arms' echoes cannot drift apart and every
// comparability warning appears where a results reader looks.
func TraceConfig(cfg trace.Config) map[string]any {
	return map[string]any{
		"trace-seed":    cfg.Seed,
		"logical-keys":  cfg.LogicalKeys,
		"batch-ops":     cfg.BatchOps,
		"doc-bytes":     fmt.Sprintf("%d-%d", cfg.DocMin, cfg.DocMax),
		"index-per-doc": cfg.IndexPerDoc,
		"with-chg":      fmt.Sprintf("%v (runs differing here are NOT write-amp-comparable)", cfg.WithChg),
		"txn-frac":      fmt.Sprintf("%.2f (txn-writes=%d per record, resolve-delay=%d; runs differing on any of these are NOT write-amp-comparable)", cfg.TxnFrac, cfg.TxnWrites, cfg.ResolveDelay),
	}
}

// TraceLines returns the shared trace-derived report lines — the
// denominators, the version-append fraction, and the intent-tail
// accounting with its modeling disclosure.
func TraceLines(g *trace.Gen, cfg trace.Config, logicalBytes, contentBytes, phys uint64) []string {
	lines := []string{
		fmt.Sprintf("logical-denominators: encoded=%d (per-arm encoding — the writeamp= headline; arms' encodings differ, so cross-arm writeamp= compares different denominators) | content=%d writeamp-content=%.2f (encoding-free cross-arm denominator: class-local key + value)",
			logicalBytes, contentBytes, float64(phys)/float64(contentBytes)),
		fmt.Sprintf("repeat-write-fraction=%.3f (version-append share of doc writes)", float64(g.RepeatWrites)/float64(g.Writes)),
	}
	if cfg.TxnFrac > 0 {
		lines = append(lines,
			fmt.Sprintf("intent-writes=%d of %d initiated doc writes, txn-records=%d (the intent tail: set + resolve-delete per write, record set/delete per txn; committed versions=%d — intents unresolved at run end never commit)",
				g.IntentWrites, g.DocWrites, g.TxnRecords, g.Writes),
			fmt.Sprintf("txn-model: one txn record per %d intent writes (a MODELING choice, not a protodb constant — real transactions span many writes), and resolves stay PER-WRITE, spread over batches — the 1PC all-intents-in-one-commit-entry burst shape is a tracked unbuilt axis; the intent/tombstone churn axis moved the two arms' write-amps in OPPOSITE directions when measured, so bracket -txn-frac/-txn-writes rather than reading one setting as the verdict", cfg.TxnWrites))
	}
	return lines
}

// ResidueLine renders the end-of-run intent/txn residue oracle — the
// delete path's only witness: the read phase never touches intent/
// or txn/, so a silently no-oping delete would otherwise surface
// only as "this engine is worse on the intent tail". The trace is
// deterministic, so the residue (unresolved intents, uncleaned txn
// records) is identical across arms by construction.
func ResidueLine(intentN, txnN int, intentFP, txnFP *Fingerprint) string {
	return fmt.Sprintf("txn-residue: intent=%d fp=%016x txn=%d fp=%016x (cross-arm oracle: deterministic trace ⇒ identical residue on both arms; a divergence is a delete-path fault)",
		intentN, intentFP.Sum(), txnN, txnFP.Sum())
}

// RejectFlags panics if any flag named in reject was explicitly set
// on the command line: a mode that would ignore a knob must refuse
// it, not silently accept a config the other mode rejects.
func RejectFlags(reject map[string]bool, modeMsg string) {
	var bad []string
	flag.Visit(func(f *flag.Flag) {
		if reject[f.Name] {
			bad = append(bad, "-"+f.Name)
		}
	})
	if len(bad) > 0 {
		panic(fmt.Sprintf("%s; flags set: %v", modeMsg, bad))
	}
}

// AllowFlags panics if any explicitly set flag is NOT in allowed —
// the structural form of RejectFlags for modes with a short allow
// list: a newly added mode-foreign flag is refused without anyone
// remembering to extend a deny map (exactly how a new flag once
// slipped past a bulk-mode deny list).
func AllowFlags(allowed map[string]bool, modeMsg string) {
	var bad []string
	flag.Visit(func(f *flag.Flag) {
		if !allowed[f.Name] {
			bad = append(bad, "-"+f.Name)
		}
	})
	if len(bad) > 0 {
		panic(fmt.Sprintf("%s; flags set: %v", modeMsg, bad))
	}
}

// WriteSeries dumps the series as CSV.
func WriteSeries(path string, sizes []Sample) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	fmt.Fprintln(f, "batch,size")
	for _, sm := range sizes {
		fmt.Fprintf(f, "%d,%d\n", sm.Batch, sm.Size)
	}
	return f.Close()
}
