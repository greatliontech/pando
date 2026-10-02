package pager

import (
	"errors"

	"github.com/greatliontech/pando/internal/node"
)

// Fresh-region write windows. A window makes a batch-allocated run's
// bytes writable through the file mapping, so a builder producing
// substantial data — a bulk load, a large overflow extent — writes its
// pages in place instead of through slab buffers and pwrite: one copy
// from the caller's bytes to the page cache instead of two, and no
// batch-lifetime slab allocation of the same size.
//
// Soundness is unreachability, enforced structurally:
//
//   - A window covers only pages allocated by the open batch — fresh
//     pages above the committed frontier, or reused runs whose retire
//     seq is at or below the reclaim floor, hence unreachable from the
//     recovery anchor and from every live snapshot — so no byte any
//     recoverable or pinned state references is ever writable, and a
//     stray write can corrupt only the in-flight build, which fails
//     visibly. The window is refused (slab fallback) unless the run is
//     aligned to the OS page in both offset and length: mprotect
//     rounds a partial OS page outward, and the neighbours of a reused
//     run may be live.
//   - WindowOpen allocates backing storage before returning the buffer
//     (fallocate), so space exhaustion surfaces as an error at open,
//     never as SIGBUS at a write fault — where fallocate IS the
//     allocation. On a filesystem whose allocation is copy-on-write
//     the write fault or its writeback reserves data space (btrfs
//     reserves on every first fault to a page, fallocate's extents
//     notwithstanding; zfs at the page's writeback; bcachefs alike),
//     so a full disk answers with SIGBUS at the fault or a failed
//     barrier later, never the slab path's ErrNoSpace. The window
//     policy refuses windows where the vfs reports such a filesystem
//     (WindowsAuto), where the caller declares one the engine cannot
//     see — thin provisioning — (WindowsOff), and takes them where
//     the caller guarantees the space or accepts the fault
//     (WindowsOn).
//   - closeWindows protects everything back to read-only and stamps the
//     trailing page digests before the barrier that publishes the pages
//     and before any publication, in-memory or durable: nothing
//     publishable is writable, and that barrier covers final bytes. A
//     Checkpoint may run while the NEXT batch's windows are open; its
//     barrier then also flushes unreferenced in-flight bytes, which is
//     harmless — the slot it writes names only committed state, whose
//     windows closed at commit.
//
// Torn pages, mid-build kernel writeback, and crashes during the build
// are all invisible until the meta swap — the pages are unreferenced —
// and the commit's fdatasync flushes map-dirtied pages along with
// pwritten ones (the mapping is MAP_SHARED). The window path is a
// Linux-gated optimization; every fallback (unsupported vfs, dst build,
// misaligned run, open failure) is the slab path with identical
// semantics.

// Three mechanisms express "no map-write window", deliberately
// layered — each answers a different question and none subsumes
// another:
//
//   - vfsWindowsEnabled (per-build const, vfs_gate*.go — the dst
//     rationale lives there): can this BUILD run the path at all?
//     The const lets dead-code elimination drop the branches from
//     dst binaries.
//   - the windowedVFS assertion (AllocWindowFrames): does this VFS
//     carry the capability? A plain vfs falls back to the slab path
//     with identical semantics.
//   - the pager's forceSlab (Options.Windows, resolved at open):
//     should this PAGER refuse windows? WindowsOff by the caller, or
//     WindowsAuto over a vfs reporting copy-on-write allocation — and
//     the measurement and refusal-path override as well, per pager.
//
// The test-side memVFS.noWindows sits one level deeper still: an
// implementing vfs whose WindowOpen refuses, exercising a
// VFS-returned open failure and its pool-return path — the arm none
// of the three above reach.

// windowExtentMin is the extent size at which AllocExtent takes the
// window path: below it the run fits recycled slab buffers and the
// window's two syscalls (fallocate, mprotect) outweigh the saved copy.
// Set by quiet-box measurement of both paths on the same writes
// (recovery: git log -S windowExtentMin -- internal/pager). The
// pager's own copy is the read point so the size-sweep benchmark can
// lower it per pager (Options); nothing else ever changes it.
const windowExtentMin = 64 << 10

// AllocWindowRun allocates n physically consecutive pages whose
// writable buffer is the mapping itself, under an open write window.
// Placement mirrors AllocRun (reuse first, high-water otherwise).
// ok=false — unsupported vfs, disabled build, misaligned run, or open
// failure — means the caller falls back to AllocRun; nothing was
// allocated. The buffer is writable only until the batch's Commit,
// Abort, or a RollbackTo past the allocation returns: the window is
// then protected back and a write through a retained slice faults.
func (p *Pager) AllocWindowRun(n int) (node.UnitID, []byte, bool) {
	return p.AllocWindowFrames(n, 1)
}

// AllocWindowFrames is AllocFrames under a write window: frames
// consecutive node frames of frameUnits units each, digest-stamped per
// frame at window close. AllocWindowRun's fallback contract applies.
func (p *Pager) AllocWindowFrames(frames, frameUnits int) (node.UnitID, []byte, bool) {
	n := frames * frameUnits
	if !vfsWindowsEnabled || p.forceSlab {
		return 0, nil, false
	}
	wv, ok := p.f.(windowedVFS)
	if !ok {
		return 0, nil, false
	}
	if (int64(n)*int64(p.unitSize))%wv.OSPageSize() != 0 {
		return 0, nil, false
	}
	if n%p.blockUnits() != 0 {
		// Explicit, not incidental: window runs are whole blocks. The
		// OS-page check above implies it whenever OSPageSize >=
		// blockSize (every supported platform), but the alignment
		// argument for the frontier and the cohort rule must not hang
		// on that coupling.
		return 0, nil, false
	}
	if id, ok := p.reclaimServe(n); ok {
		buf, err := p.openWindow(id, n)
		if err != nil {
			p.poolReturn(id, n)
			return 0, nil, false
		}
		p.reusedUnits += uint64(n) // the window path's own reuse verdict
		p.register(id, n, frameUnits, true, buf)
		return id, buf, true
	}
	id := p.highWater
	buf, err := p.openWindow(id, n)
	if err != nil {
		return 0, nil, false
	}
	p.highWater += node.UnitID(n)
	p.register(id, n, frameUnits, false, buf)
	return id, buf, true
}

// openWindow opens the write window over the mapping, refusing a run
// whose offset is not OS-page-aligned (the length was checked by the
// caller). File growth is WindowOpen's (fallocate extends the file
// while allocating the backing blocks); p.fileSize deliberately stays
// behind — commit's frontier grow reconciles it, and no mapping read
// consults it for these pages before then (they answer from the dirty
// map).
func (p *Pager) openWindow(id node.UnitID, n int) ([]byte, error) {
	off := int64(id) * int64(p.unitSize)
	end := off + int64(n)*int64(p.unitSize)
	if end > p.maxSize {
		return nil, errWindowBeyondMax
	}
	wv := p.f.(windowedVFS)
	if off%wv.OSPageSize() != 0 {
		return nil, errWindowMisaligned
	}
	if err := wv.WindowOpen(p.m, off, end-off); err != nil {
		return nil, err
	}
	return p.m[off:end], nil
}

var (
	// errWindowBeyondMax refuses a window past MaxSize; the caller falls
	// back to the slab path, whose own frontier check fails the commit
	// with the canonical error.
	errWindowBeyondMax = errors.New("pager: window beyond MaxSize")
	// errWindowMisaligned refuses a window whose range is not
	// OS-page-aligned: mprotect would round it outward over neighbours.
	errWindowMisaligned = errors.New("pager: window not OS-page-aligned")
)

// closeWindows protects every window opened at or after batch
// allocation index from back to read-only. With stamp set (the commit
// path) it first stamps trailing page digests into every non-exempt
// page — that must happen while the window is writable, and once this
// returns nothing publishable is writable. Rollback paths close without
// stamping: the content is discarded garbage. A run whose close FAILS
// stays open in the record, so a retried commit closes it again rather
// than publishing a writable page. Idempotent across successful
// commit retries: closed runs are skipped (their pages stay window
// pages — the pwrite loop keeps skipping them; digests are in place).
func (p *Pager) closeWindows(from int, stamp bool) error {
	wv, _ := p.f.(windowedVFS)
	var firstErr error
	for i := from; i < len(p.batchAllocs); i++ {
		a := &p.batchAllocs[i]
		if !a.window || !a.open {
			continue
		}
		if stamp && p.checksums {
			for j := 0; j < a.n; j += a.frame {
				head := a.first + node.UnitID(j)
				if _, follower := p.exempt[head]; !follower {
					stampFrame(p.dirty[head][:a.frame*p.unitSize])
				}
			}
		}
		off := int64(a.first) * int64(p.unitSize)
		if err := wv.WindowClose(p.m, off, int64(a.n)*int64(p.unitSize)); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		a.open = false
	}
	return firstErr
}
