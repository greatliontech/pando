package pager

import (
	"fmt"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// Contiguity-demand hot-path benchmarks: below unit == block every
// allocation is a block-rounded run demand and every serve/judge walk
// is alignment-constrained, so the serving tier is measured per unit
// size on one substrate (memVFS — the walks and the composed writes
// are CPU). Cross-run absolute numbers are not comparable; the
// instrument is the within-run spread across the unit arms, with the
// per-arm servable capacity and pool-run count reported so each
// arm's actual fragmentation is shown, not assumed.
// Scope cap, stated: the targeted CHASE (log peel on a failed take)
// is not micro-benched here — it is I/O-coupled and exercised by the
// churn arms' RPL segment traffic; the judge (maintNeed capacity)
// and placer (poolTake serve, miss walk, take/free cycle) surfaces
// are.

// benchOpen opens a memVFS pager at the unit size. maxSize is the
// bubble: 1<<24 for steady-state arms; the churn arms get 1<<26 so a
// MEASURED divergence (grown-units/op) has room to run — an arm that
// still outruns it fails loudly rather than silently truncating.
func benchOpen(b *testing.B, us int, maxSize int64) *Pager {
	b.Helper()
	p, err := openOrCreate("", Options{UnitSize: us, MaxSize: maxSize, VFS: newMemVFSSized(maxSize)})
	if err != nil {
		b.Fatal(err)
	}
	return p
}

// benchFragmentedPool pools a comb of misaligned fragments over a
// pretend-allocated region — the ONE fixture the judge, placer, and
// defrag arms share: 256 fragments of 7 units at stride 8, each
// starting one unit past an 8-unit boundary, separated by one
// unpooled unit so nothing coalesces. Below unit == block every
// fragment start is misaligned; the walk must align past it and
// floor the width, so servable capacity varies per arm while the
// fragment count does not. The comb's contiguity ceiling is one
// fragment's servable span (1/3/7 blocks at 1K/2K/4K): demands
// above it walk everything and miss — the failure shape the miss
// arms measure.
func benchFragmentedPool(p *Pager) { benchComb(p, 2048, 8, 7) }

// benchComb pools fragments of the given raw width at the given
// stride over a pretend-allocated region, each starting one unit
// past a stride boundary (misaligned below unit == block), separated
// so nothing coalesces. The raw-vs-servable relationship is the
// (width, stride) choice: the shared fixture's (8, 7) leaves every
// fragment servable for one-block demands; the align-miss fixture's
// (10, 8) gives every fragment raw width covering an 8-unit demand
// that no aligned span can serve — the take's per-run raw-width
// skip refuses nothing, so the aligned fit runs everywhere. The top 8 units stay unpooled — a
// pretend-live plug, so the free comb is never a releasable tail
// (frontier release would otherwise drain the fixture at the first
// commit and the arm would measure release oscillation, not
// serving).
func benchComb(p *Pager, region, stride, width node.UnitID) {
	base := p.highWater
	p.highWater += region + 8
	for f := node.UnitID(0); f+stride <= region; f += stride {
		p.poolAdd(base+f+1, int(width))
	}
}

// benchAlignMissPool pools fragments of RAW width 8 at stride 10
// (start one unit past the stride): raw width satisfies the pool's
// O(1) max-run pre-check for an 8-unit demand, but below unit ==
// block the ALIGNED servable span is smaller (1 block at 1 KiB,
// 3 blocks at 2 KiB), so an 8-unit rounded demand walks every
// fragment and misses — the alignment-caused failure walk. At
// unit == block raw equals servable, so this failure shape cannot
// exist there (the arm list states it, not silence).
func benchAlignMissPool(p *Pager) { benchComb(p, 2560, 10, 8) }

// reportPool reports the arm's servable capacity — through the
// production judge walk (maintWindow), not a parallel
// re-implementation — and the pool-run count, the fragmentation the
// arm actually ran against.
func reportPool(b *testing.B, p *Pager) {
	_, total := p.maintWindow(1)
	b.ReportMetric(float64(total), "servable-units")
	runs := 0
	for _, r := range p.poolRuns() {
		if r.n != 0 {
			runs++
		}
	}
	b.ReportMetric(float64(runs), "pool-runs")
}

// BenchmarkUnitChurn drives the full write path: mixed-size run
// demands, retirement each commit, the floor advanced so the pool
// serves. The "contig" shape retires whole generations over a clean
// pool; the "frag" shape seeds the fragmented comb AND staggers
// retirement — half a generation now, half one commit later — so
// every allocation walks a large fragmented pool (at unit == block
// the comb serves everything and is consumed within the first ~120
// iterations, so a realistic b.N runs that arm mostly
// unfragmented — the reported pool-runs show the end state).
// Reported per arm:
// the transient pool-run count (the fragmentation the placer saw)
// and grown-units/op, the CONVERGENCE witness — a steady-state arm
// reports ~0, while sub-block fragment coalescing can starve under
// staggered odd-size churn (block-mates chronically out of pool
// phase) and then growth per op measures the divergence rather than
// hiding it. On a DIVERGING arm the per-op rate itself climbs with
// iteration count, so read a nonzero value as measured-at-b.N — the
// divergence signal — never as a converged rate.
func BenchmarkUnitChurn(b *testing.B) {
	sizes := [...]int{1, 3, 4, 2, 7}
	for _, shape := range []string{"contig", "frag"} {
		for _, us := range []int{1024, 2048, 4096} {
			b.Run(fmt.Sprintf("%s/unit%d", shape, us), func(b *testing.B) {
				p := benchOpen(b, us, 1<<26)
				defer p.Close()
				if shape == "frag" {
					benchFragmentedPool(p)
				}
				retireRun := func(id node.UnitID, n int) {
					for u := 0; u < n; u++ {
						p.Retire(id + node.UnitID(u))
					}
				}
				var gen1, gen2 []node.UnitID // one and two commits old
				// sample, when non-nil, receives the pool-run count
				// right after the alloc phase — the moment the placer
				// actually saw the pool (it drains to the log at
				// commit and refills by pulls, so any other sampling
				// point reads empty).
				iter := func(sample *int) {
					ids := make([]node.UnitID, 0, len(sizes))
					var last node.UnitID
					for _, n := range sizes {
						id, buf := p.AllocRun(n)
						buf[0] = 0x05
						ids = append(ids, id)
						last = id
					}
					if sample != nil {
						for _, r := range p.poolRuns() {
							if r.n != 0 {
								*sample++
							}
						}
					}
					if shape == "contig" {
						for j, id := range gen1 {
							retireRun(id, sizes[j])
						}
					} else {
						for j, id := range gen1 {
							if j%2 == 0 {
								retireRun(id, sizes[j])
							}
						}
						for j, id := range gen2 {
							if j%2 == 1 {
								retireRun(id, sizes[j])
							}
						}
					}
					gen2, gen1 = gen1, ids
					if err := p.Commit(last); err != nil {
						b.Fatal(err)
					}
					p.Snapshot()
				}
				hwStart := p.highWater
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					iter(nil)
				}
				b.StopTimer()
				b.ReportMetric(float64(p.highWater-hwStart)/float64(b.N), "grown-units/op")
				// Untimed sampling pass for the transient
				// fragmentation figure.
				sum, peak := 0, 0
				for i := 0; i < 64; i++ {
					runs := 0
					iter(&runs)
					sum += runs
					if runs > peak {
						peak = runs
					}
				}
				b.ReportMetric(float64(sum)/64, "pool-runs-avg")
				b.ReportMetric(float64(peak), "pool-runs-peak")
			})
		}
	}
}

// BenchmarkUnitPoolCycle measures the take/free CYCLE over the comb —
// one whole-block take immediately re-pooled per op, first-fit and
// best-fit. The re-add un-sorts the pool, so every take runs the
// lazy normalization: this arm deliberately measures the
// alternating-workload cycle INCLUDING poolNorm, not bare placement
// (the miss arm below is the walk without mutation).
func BenchmarkUnitPoolCycle(b *testing.B) {
	for _, fit := range []string{"firstfit", "bestfit", "bestfit-ledger256", "bestfit-ledger-interior"} {
		for _, us := range []int{1024, 2048, 4096} {
			b.Run(fmt.Sprintf("%s/unit%d", fit, us), func(b *testing.B) {
				p := benchOpen(b, us, 1<<24)
				defer p.Close()
				base := p.highWater
				benchFragmentedPool(p)
				if fit != "firstfit" {
					p.SetBestFitPlacement()
				}
				switch fit {
				case "bestfit-ledger256":
					// A packed ledger of 256 windows above the pool's
					// region: every one a bar the servable walk passes
					// over per pool run judged or placed, none holding
					// a cursor — the passes' miss case.
					top := p.highWater + 1024
					for i := node.UnitID(0); i < 256; i++ {
						p.MarkPacked(top+i*16, top+i*16+8)
					}
				case "bestfit-ledger-interior":
					// 256 one-unit packs, one inside each of the comb's
					// fragments (its second pooled unit): the walk
					// caps every such run at the pack, re-enters past it
					// and advances over it — both passes' hit case, the
					// shape pages freed inside a pack leave in the pool
					// while the ledger still covers them.
					for f := node.UnitID(0); f < 256*8; f += 8 {
						p.MarkPacked(base+f+2, base+f+3)
					}
				}
				bu := p.blockUnits()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					id, ok := p.poolTake(bu)
					if !ok {
						b.Fatal("comb stopped serving")
					}
					p.poolAdd(id, bu)
				}
				b.StopTimer()
				reportPool(b, p)
			})
		}
	}
}

// BenchmarkUnitPlacerMiss measures both failure shapes of the
// placer, non-mutating (a missed take changes nothing):
//   - guardmiss: an 8-block demand exceeds every fragment's RAW
//     width — the O(1) conservative max-run pre-check both the judge
//     (poolHas) and the take (poolTake) run answers without walking,
//     the guard that keeps every certain miss cheap. Both surfaces
//     measured — read the two rows together: divergence means one
//     surface lost the guard.
//   - walkmiss: the alignment-caused failure walk over the raw-8
//     comb — every fragment's raw width covers the demand, so the
//     per-run raw-width skip refuses nothing, aligned servable spans
//     cannot fit it, and the take runs the aligned fit on every
//     fragment and misses. This is the contiguity-demand pathology; it exists
//     only below unit == block (at 4096 raw equals servable), so the
//     walkmiss arms are 1024 and 2048 by construction.
func BenchmarkUnitPlacerMiss(b *testing.B) {
	for _, surface := range []string{"judge", "take"} {
		for _, us := range []int{1024, 2048, 4096} {
			b.Run(fmt.Sprintf("guardmiss/%s/unit%d", surface, us), func(b *testing.B) {
				p := benchOpen(b, us, 1<<24)
				defer p.Close()
				benchFragmentedPool(p)
				n := 8 * p.blockUnits()
				b.ResetTimer()
				if surface == "judge" {
					for i := 0; i < b.N; i++ {
						if p.poolHas(n) {
							b.Fatal("miss demand unexpectedly judged servable")
						}
					}
				} else {
					for i := 0; i < b.N; i++ {
						if _, ok := p.poolTake(n); ok {
							b.Fatal("miss demand unexpectedly served")
						}
					}
				}
				b.StopTimer()
				reportPool(b, p)
			})
		}
	}
	for _, us := range []int{1024, 2048} {
		b.Run(fmt.Sprintf("walkmiss/unit%d", us), func(b *testing.B) {
			p := benchOpen(b, us, 1<<24)
			defer p.Close()
			benchAlignMissPool(p)
			n := 8 // units: 2 blocks at 1 KiB, 4 at 2 KiB — both rounded demands
			// The arm's premise, asserted: the demand must pass the
			// max-run guard (raw width covers it) or the loop would
			// silently measure the guard instead of the walk.
			p.poolNorm()
			if n > p.poolMaxRun {
				b.Fatalf("fixture no longer passes the max-run guard (n=%d maxRun=%d); arm would not measure the walk", n, p.poolMaxRun)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, ok := p.poolTake(n); ok {
					b.Fatal("walkmiss demand unexpectedly served")
				}
			}
			b.StopTimer()
			reportPool(b, p)
		})
	}
}

// BenchmarkUnitJudgeWalk measures the maintenance judge (maintNeed
// capacity over the shared servable-subrange walk) across the comb:
// a one-block demand the first fragment answers, and an 8-block
// demand no fragment answers (the judge's failure walk — it must
// still walk everything to total the capacity). The walk visits the
// same 256 fragments at every arm by construction — the per-arm
// variables are the reported servable capacity and the verdict, not
// the walk length.
func BenchmarkUnitJudgeWalk(b *testing.B) {
	for _, blocks := range []int{1, 8} {
		for _, us := range []int{1024, 2048, 4096} {
			b.Run(fmt.Sprintf("blocks%d/unit%d", blocks, us), func(b *testing.B) {
				p := benchOpen(b, us, 1<<24)
				defer p.Close()
				benchFragmentedPool(p)
				n := blocks * p.blockUnits()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					p.MaintCanAllocPooled(n, 0)
				}
				b.StopTimer()
				reportPool(b, p)
			})
		}
	}
}

// BenchmarkUnitDefragTargets measures the defrag window chooser's
// scan over the fragmented comb — the density histogram and window
// choice under per-arm alignment.
func BenchmarkUnitDefragTargets(b *testing.B) {
	for _, us := range []int{1024, 2048, 4096} {
		b.Run(fmt.Sprintf("unit%d", us), func(b *testing.B) {
			p := benchOpen(b, us, 1<<24)
			defer p.Close()
			benchFragmentedPool(p)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				p.DefragTargets(64, 4)
			}
			b.StopTimer()
			reportPool(b, p)
		})
	}
}
