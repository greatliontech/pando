package pager

// MapHints are opt-in platform hints on the shared read mapping. All
// are advisory: a platform (or build) without the capability ignores
// them silently — correctness never depends on a hint landing.
type MapHints struct {
	// Populate pages the mapping in up to the recovered high-water
	// mark at open, ahead of first access — trades open latency for
	// fault-free first reads (the cold-start scan shape): the open
	// pays one sequential read of the file, and first-touch reads
	// then run at warm-cache speed.
	Populate bool
	// Cold advises the mapped pages unlikely-to-be-needed at close,
	// releasing page-cache pressure early on shutdown. Its benefit
	// accrues to co-resident processes and is unmeasured in the
	// engine's own benchmarks; the cost is one madvise at close.
	Cold bool
	// Prefetch advises large extent runs (MADV_WILLNEED, runs of at
	// least four pages) before they are read — one
	// syscall per large-value read, measured a clear win for cold
	// random large-value reads. Small multi-page runs (short overflow
	// values, key tails) and warm sequential scans stay unadvised:
	// unmeasured territory where the syscall could only cost.
	// Populate covers the fully-cold whole-file shape at open
	// instead. (MADV_HUGEPAGE was evaluated for this set and retired
	// on measurement — a cold-scan regression on kernels without
	// file-backed THP; its numbers ride the git log.)
	Prefetch bool
}

// hintVFS is the optional mapping-hint capability. The real vfs
// implements it with madvise; the simulation toolchain does not model
// madvise over its managed mappings, so dst builds compile the hints
// out (vfsHintsEnabled), and test vfs implementations simply lack the
// interface.
type hintVFS interface {
	// Populate pages the region in ahead of first access.
	Populate(region []byte) error
	// Cold advises the region is unlikely to be accessed again soon.
	Cold(region []byte) error
	// Prefetch advises an imminent read of the region.
	Prefetch(region []byte) error
}

// applyOpenHints runs the open-time hints over the mapping's meaningful
// prefix. Hint failure is ignored by design (advisory; e.g.
// POPULATE_READ needs a 5.14+ kernel). Where the capability or the
// build lacks support, nothing is attempted. The hinted region is
// sliced here once — Open has already proven the frontier fits the
// mapping — so an out-of-mapping range is unrepresentable at the vfs.
func (p *Pager) applyOpenHints() {
	if !vfsHintsEnabled {
		return
	}
	h, ok := p.f.(hintVFS)
	if !ok {
		return
	}
	if p.hints.Populate {
		if size := int64(p.highWater) * int64(p.unitSize); size > 0 {
			_ = h.Populate(p.m[:size])
		}
	}
}

// applyCloseHints runs the close-time hints before the unmap.
func (p *Pager) applyCloseHints() {
	if !vfsHintsEnabled || !p.hints.Cold {
		return
	}
	if h, ok := p.f.(hintVFS); ok {
		if size := int64(p.highWater) * int64(p.unitSize); size > 0 {
			_ = h.Cold(p.m[:size])
		}
	}
}

// prefetchMinPages is Prefetch's advising floor: the measured win is
// 16-page-class runs; smaller runs skip the syscall.
const prefetchMinPages = 4

// prefetchFunc returns the run-prefetch hook snapshots carry, nil
// when the hint is off or unsupported — the read path pays a single
// nil check, never an interface probe.
func (p *Pager) prefetchFunc() func([]byte) {
	if !vfsHintsEnabled || !p.hints.Prefetch {
		return nil
	}
	h, ok := p.f.(hintVFS)
	if !ok {
		return nil
	}
	return func(region []byte) { _ = h.Prefetch(region) }
}
