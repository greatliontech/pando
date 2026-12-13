package pager

import (
	"fmt"
	"io"
	"math"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
)

const (
	// DefaultMemoryMaxSize is the default virtual address reservation for
	// in-memory stores when Options.MaxSize == 0 (64 GiB). Pages remain
	// uncommitted (PROT_NONE / MEM_RESERVE) until written.
	DefaultMemoryMaxSize = 64 << 30

	memMinGranularity = 64 << 10
	memMaxStep        = 2 << 20

	errMemVFSClosed Error = "pager: memory VFS closed"
)

// MemoryVFS backs an ephemeral single-process store with an anonymous virtual
// memory reservation (PROT_NONE MAP_PRIVATE|MAP_ANON on Unix, MEM_RESERVE on
// Windows), committing physical pages lazily on write, releasing shrunk tail
// pages back to the OS, and unmapping the reservation on Close.
type MemoryVFS struct {
	mu        sync.Mutex
	raw       []byte
	maxSize   int64
	gran      int64
	committed int64
	size      atomic.Int64
	closed    atomic.Bool
}

func alignMemUp(n, gran int64) (int64, bool) {
	if n <= 0 {
		return 0, true
	}
	rem := n % gran
	if rem == 0 {
		return n, n <= math.MaxInt
	}
	add := gran - rem
	if n > math.MaxInt64-add {
		return 0, false
	}
	res := n + add
	return res, res <= math.MaxInt
}

// NewMemoryVFS reserves an anonymous virtual-memory backing region of maxSize
// bytes without committing physical pages.
func NewMemoryVFS(maxSize int64) (*MemoryVFS, error) {
	if maxSize <= 0 || maxSize > math.MaxInt {
		return nil, fmt.Errorf("pager: invalid memory VFS MaxSize %d", maxSize)
	}
	gran := max(int64(os.Getpagesize()), memMinGranularity)
	reserveBytes, ok := alignMemUp(maxSize, gran)
	if !ok {
		return nil, fmt.Errorf("pager: invalid memory VFS MaxSize %d", maxSize)
	}
	raw, err := memReserve(reserveBytes)
	if err != nil {
		return nil, fmt.Errorf("%w: reserve %d bytes: %w", ErrNoSpace, reserveBytes, err)
	}
	return &MemoryVFS{
		raw:     raw,
		maxSize: maxSize,
		gran:    gran,
	}, nil
}

func (v *MemoryVFS) ensureCommittedLocked(need int64) error {
	if need <= v.committed {
		return nil
	}
	step := max(v.gran, min(v.committed, memMaxStep))
	want := need
	if grown := v.committed + step; grown > want {
		want = min(grown, int64(len(v.raw)))
	}
	target, ok := alignMemUp(want, v.gran)
	if !ok || target > int64(len(v.raw)) {
		target = int64(len(v.raw))
	}
	if err := memCommit(v.raw[v.committed:target]); err != nil {
		return fmt.Errorf("%w: commit [%d,%d): %w", ErrNoSpace, v.committed, target, err)
	}
	v.committed = target
	return nil
}

// Pread reads up to len(b) bytes starting at off.
func (v *MemoryVFS) Pread(b []byte, off int64) (int, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed.Load() {
		return 0, errMemVFSClosed
	}
	if off < 0 {
		return 0, syscall.EINVAL
	}
	if len(b) == 0 {
		return 0, nil
	}
	sz := v.size.Load()
	if off >= sz {
		return 0, io.EOF
	}
	end := min(off+int64(len(b)), sz)
	n := copy(b, v.raw[off:end])
	if n < len(b) {
		return n, io.EOF
	}
	return n, nil
}

// Pwrite writes b at off, committing backing pages on demand.
func (v *MemoryVFS) Pwrite(b []byte, off int64) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed.Load() {
		return errMemVFSClosed
	}
	if off < 0 {
		return syscall.EINVAL
	}
	if len(b) == 0 {
		return nil
	}
	end := off + int64(len(b))
	if end < off || end > v.maxSize {
		return fmt.Errorf("%w: write [%d,+%d) exceeds MaxSize %d", ErrNoSpace, off, len(b), v.maxSize)
	}
	if err := v.ensureCommittedLocked(end); err != nil {
		return err
	}
	copy(v.raw[off:end], b)
	if end > v.size.Load() {
		v.size.Store(end)
	}
	return nil
}

// Sync is a zero-syscall barrier on an ephemeral in-memory store.
func (v *MemoryVFS) Sync() error {
	if v.closed.Load() {
		return errMemVFSClosed
	}
	return nil
}

// Truncate grows or shrinks the logical store size, decommitting shrunk whole
// granules back to the OS and zeroing any sub-granule tail.
func (v *MemoryVFS) Truncate(size int64) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed.Load() {
		return errMemVFSClosed
	}
	if size < 0 {
		return syscall.EINVAL
	}
	if size > v.maxSize {
		return fmt.Errorf("%w: truncate %d exceeds MaxSize %d", ErrNoSpace, size, v.maxSize)
	}
	cur := v.size.Load()
	if size > cur {
		if err := v.ensureCommittedLocked(size); err != nil {
			return err
		}
		v.size.Store(size)
		return nil
	}
	if size < cur {
		keep, _ := alignMemUp(size, v.gran)
		if keep > v.committed {
			keep = v.committed
		}
		zeroEnd := min(keep, min(cur, v.committed))
		if size < zeroEnd {
			clear(v.raw[size:zeroEnd])
		}
		if keep < v.committed {
			if err := memDecommit(v.raw[keep:v.committed]); err != nil {
				return err
			}
			v.committed = keep
		}
		v.size.Store(size)
	}
	return nil
}

// Map returns the stable virtual-memory slice covering [0, maxSize).
func (v *MemoryVFS) Map(maxSize int64) ([]byte, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed.Load() {
		return nil, errMemVFSClosed
	}
	if maxSize <= 0 || maxSize > v.maxSize {
		return nil, fmt.Errorf("pager: invalid memory map size %d (maxSize=%d)", maxSize, v.maxSize)
	}
	return v.raw[:maxSize], nil
}

// Unmap is a no-op; Close releases the anonymous reservation once all
// snapshots and operations have drained.
func (v *MemoryVFS) Unmap([]byte) error { return nil }

// Size reports the current logical store size in bytes.
func (v *MemoryVFS) Size() (int64, error) {
	if v.closed.Load() {
		return 0, errMemVFSClosed
	}
	sz := v.size.Load()
	if v.closed.Load() {
		return 0, errMemVFSClosed
	}
	return sz, nil
}

// OSPageSize returns UnitSize so window writes operate at 4 KiB unit
// granularity across 4 KiB, 16 KiB, and 64 KiB host page geometries.
func (v *MemoryVFS) OSPageSize() int64 { return UnitSize }

// WindowOpen ensures [off, off+length) is committed and writable in place.
func (v *MemoryVFS) WindowOpen(_ []byte, off, length int64) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed.Load() {
		return errMemVFSClosed
	}
	if off < 0 || length < 0 {
		return syscall.EINVAL
	}
	end := off + length
	if end < off || end > v.maxSize {
		return errWindowBeyondMax
	}
	if err := v.ensureCommittedLocked(end); err != nil {
		return err
	}
	if end > v.size.Load() {
		v.size.Store(end)
	}
	return nil
}

// WindowClose completes an in-place write window without extra syscalls.
func (v *MemoryVFS) WindowClose(_ []byte, _, _ int64) error {
	if v.closed.Load() {
		return errMemVFSClosed
	}
	return nil
}

// Install is a no-op for pathless in-memory stores.
func (v *MemoryVFS) Install() error { return nil }

// Remove is a no-op for pathless in-memory stores.
func (v *MemoryVFS) Remove() error { return nil }

// CommittedBytes reports the currently committed physical-capable region size
// (for tests verifying lazy commitment and shrink decommit).
func (v *MemoryVFS) CommittedBytes() int64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.committed
}

// Close releases the anonymous virtual-memory reservation idempotently.
func (v *MemoryVFS) Close() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed.Load() {
		return nil
	}
	v.closed.Store(true)
	raw := v.raw
	v.raw = nil
	v.committed = 0
	v.size.Store(0)
	if len(raw) > 0 {
		return memRelease(raw)
	}
	return nil
}
