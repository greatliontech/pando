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
