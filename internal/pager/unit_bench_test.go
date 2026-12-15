package pager

import (
	"fmt"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// Contiguity-demand hot-path benchmarks over memVFS at the fixed 4 KiB
// allocation unit: churn, pool take/free cycle, placer miss guard,
// maintenance judge walk, and defrag window target chooser.

func benchOpen(b *testing.B, maxSize int64) *Pager {
	b.Helper()
	p, err := openOrCreate("", Options{MaxSize: maxSize, VFS: newMemVFSSized(maxSize)})
	if err != nil {
		b.Fatal(err)
	}
	return p
}

// benchFragmentedPool pools a comb of 256 fragments of 7 units at
// stride 8, separated by one unpooled unit so nothing coalesces.
func benchFragmentedPool(p *Pager) { benchComb(p, 2048, 8, 7) }

func benchComb(p *Pager, region, stride, width node.UnitID) {
	base := p.highWater
	p.highWater += region + 8
	for f := node.UnitID(0); f+stride <= region; f += stride {
		p.poolAdd(base+f+1, int(width))
	}
}

func reportPool(b *testing.B, p *Pager) {
	p.poolNorm()
	total, runs := 0, 0
	for _, r := range p.poolRuns() {
		if r.n != 0 {
			runs++
			p.servableSubranges(r.first, r.n, func(s, e node.UnitID) bool {
				total += int(e - s)
				return true
			})
		}
	}
	b.ReportMetric(float64(total), "servable-units")
	b.ReportMetric(float64(runs), "pool-runs")
}

//gofresh:pure
func BenchmarkUnitChurn(b *testing.B) {
	sizes := [...]int{1, 3, 4, 2, 7}
	for _, shape := range []string{"contig", "frag"} {
		b.Run(shape, func(b *testing.B) {
			p := benchOpen(b, 1<<26)
			defer p.Close()
			if shape == "frag" {
				benchFragmentedPool(p)
			}
			var gen1, gen2 [len(sizes)]node.UnitID
			var hasGen1, hasGen2 bool
			iter := func(sample *int) {
				var ids [len(sizes)]node.UnitID
				var last node.UnitID
				for j, n := range sizes {
					id, buf := p.AllocRun(n)
					buf[0] = 0x05
					ids[j] = id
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
					if hasGen1 {
						for j, id := range gen1 {
							p.RetireRun(id, sizes[j])
						}
					}
				} else {
					if hasGen1 {
						for j, id := range gen1 {
							if j%2 == 0 {
								p.RetireRun(id, sizes[j])
							}
						}
					}
					if hasGen2 {
						for j, id := range gen2 {
							if j%2 == 1 {
								p.RetireRun(id, sizes[j])
							}
						}
					}
				}
				gen2, hasGen2 = gen1, hasGen1
				gen1, hasGen1 = ids, true
				if err := p.Commit(last); err != nil {
					b.Fatal(err)
				}
				p.Snapshot()
			}
			hwStart := p.highWater
			iters := 0
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				iter(nil)
				iters++
			}
			b.StopTimer()
			b.ReportMetric(float64(p.highWater-hwStart)/float64(max(1, iters)), "grown-units/op")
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

//gofresh:pure
func BenchmarkUnitPoolCycle(b *testing.B) {
	for _, fit := range []string{"firstfit", "bestfit", "bestfit-ledger256", "bestfit-ledger-interior"} {
		b.Run(fit, func(b *testing.B) {
			p := benchOpen(b, 1<<24)
			defer p.Close()
			base := p.highWater
			benchFragmentedPool(p)
			if fit != "firstfit" {
				p.SetBestFitPlacement()
			}
			switch fit {
			case "bestfit-ledger256":
				top := p.highWater + 1024
				for i := node.UnitID(0); i < 256; i++ {
					p.MarkPacked(top+i*16, top+i*16+8)
				}
			case "bestfit-ledger-interior":
				for f := node.UnitID(0); f < 256*8; f += 8 {
					p.MarkPacked(base+f+2, base+f+3)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				id, ok := p.poolTake(1)
				if !ok {
					b.Fatal("comb stopped serving")
				}
				p.poolAdd(id, 1)
			}
			b.StopTimer()
			reportPool(b, p)
		})
	}
}

//gofresh:pure
func BenchmarkUnitPlacerMiss(b *testing.B) {
	for _, surface := range []string{"judge", "take"} {
		b.Run(fmt.Sprintf("guardmiss/%s", surface), func(b *testing.B) {
			p := benchOpen(b, 1<<24)
			defer p.Close()
			benchFragmentedPool(p)
			const n = 8
			b.ReportAllocs()
			b.ResetTimer()
			if surface == "judge" {
				for b.Loop() {
					if p.poolHas(n) {
						b.Fatal("miss demand unexpectedly judged servable")
					}
				}
			} else {
				for b.Loop() {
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

//gofresh:pure
func BenchmarkUnitJudgeWalk(b *testing.B) {
	for _, units := range []int{1, 8} {
		b.Run(fmt.Sprintf("units%d", units), func(b *testing.B) {
			p := benchOpen(b, 1<<24)
			defer p.Close()
			benchFragmentedPool(p)
			want := units <= 7
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if got := p.MaintCanAllocPooled(units, 0, 1); got != want {
					b.Fatalf("MaintCanAllocPooled(%d) = %v, want %v", units, got, want)
				}
			}
			b.StopTimer()
			reportPool(b, p)
		})
	}
}

//gofresh:pure
func BenchmarkUnitDefragTargets(b *testing.B) {
	p := benchOpen(b, 1<<24)
	defer p.Close()
	benchFragmentedPool(p)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if ws := p.DefragTargetsScratch(64, 4); len(ws) != 4 {
			b.Fatalf("DefragTargetsScratch len = %d, want 4", len(ws))
		}
	}
	b.StopTimer()
	reportPool(b, p)
}

//gofresh:pure
func BenchmarkMultiUnitSlabChurn(b *testing.B) {
	for _, units := range []int{1, 4, 16} {
		b.Run(fmt.Sprintf("units%d", units), func(b *testing.B) {
			p := benchOpen(b, 1<<24)
			defer p.Close()
			const batchFrames = 16
			live := make([]node.UnitID, batchFrames)
			for f := range live {
				id, buf := p.AllocFrames(1, units)
				buf[0] = byte(f)
				live[f] = id
			}
			if err := p.Commit(live[0]); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				for f := range live {
					p.RetireRun(live[f], units)
					id, buf := p.AllocFrames(1, units)
					buf[0] = byte(i + f)
					live[f] = id
				}
				if err := p.Commit(live[0]); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

//gofresh:pure
func BenchmarkShardAllocFold(b *testing.B) {
	p := benchOpen(b, 1<<24)
	defer p.Close()
	const shards = 4
	const framesPerShard = 4
	const frameUnits = 4
	var live [shards][framesPerShard]node.UnitID
	for s := 0; s < shards; s++ {
		for f := 0; f < framesPerShard; f++ {
			id, buf := p.AllocFrames(1, frameUnits)
			buf[0] = byte(s + f)
			live[s][f] = id
		}
	}
	if err := p.Commit(live[0][0]); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		var sh [shards]*Shard
		for s := 0; s < shards; s++ {
			sh[s] = p.NewShard()
			for f := 0; f < framesPerShard; f++ {
				sh[s].RetireRun(live[s][f], frameUnits)
				id, buf := sh[s].AllocFrames(1, frameUnits)
				buf[0] = byte(i + s + f)
				live[s][f] = id
			}
		}
		for s := 0; s < shards; s++ {
			p.Fold(sh[s])
		}
		if err := p.Commit(live[0][0]); err != nil {
			b.Fatal(err)
		}
	}
}
