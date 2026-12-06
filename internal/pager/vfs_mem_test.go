package pager

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func TestMemoryVFSLazyCommitShrinkAndBounds(t *testing.T) {
	if _, err := NewMemoryVFS(0); err == nil {
		t.Fatal("NewMemoryVFS(0) succeeded, want error")
	}
	if _, err := NewMemoryVFS(-4096); err == nil {
		t.Fatal("NewMemoryVFS(-4096) succeeded, want error")
	}

	// Non-64KiB-multiple MaxSize (36 KiB = 9 units) exercises reserveBytes alignment
	// while enforcing exact MaxSize on Map/Pwrite/Truncate/WindowOpen.
	const maxSz = 9 * UnitSize
	mv, err := NewMemoryVFS(maxSz)
	if err != nil {
		t.Fatalf("NewMemoryVFS(%d): %v", maxSz, err)
	}
	defer mv.Close()

	if got := mv.CommittedBytes(); got != 0 {
		t.Fatalf("initial CommittedBytes = %d, want 0", got)
	}
	if sz, err := mv.Size(); err != nil || sz != 0 {
		t.Fatalf("initial Size = (%d, %v), want (0, nil)", sz, err)
	}
	if mv.OSPageSize() != UnitSize {
		t.Fatalf("OSPageSize = %d, want %d", mv.OSPageSize(), UnitSize)
	}

	if _, err := mv.Map(0); err == nil {
		t.Fatal("Map(0) succeeded, want error")
	}
	if _, err := mv.Map(maxSz + UnitSize); err == nil {
		t.Fatal("Map(>maxSz) succeeded, want error")
	}
	m, err := mv.Map(maxSz)
	if err != nil || len(m) != maxSz {
		t.Fatalf("Map(%d) = (len=%d, %v)", maxSz, len(m), err)
	}

	// EOF and negative offset on empty store.
	var probe [16]byte
	if n, err := mv.Pread(probe[:], 0); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("Pread empty = (%d, %v), want (0, io.EOF)", n, err)
	}
	if _, err := mv.Pread(probe[:], -1); err == nil {
		t.Fatal("Pread(-1) succeeded")
	}
	if err := mv.Pwrite(probe[:], -1); err == nil {
		t.Fatal("Pwrite(-1) succeeded")
	}
	if err := mv.Pwrite(probe[:], maxSz-4); !errors.Is(err, ErrNoSpace) {
		t.Fatalf("Pwrite past MaxSize = %v, want ErrNoSpace", err)
	}
	if err := mv.Truncate(-1); err == nil {
		t.Fatal("Truncate(-1) succeeded")
	}
	if err := mv.Truncate(maxSz + 1); !errors.Is(err, ErrNoSpace) {
		t.Fatalf("Truncate past MaxSize = %v, want ErrNoSpace", err)
	}
	if err := mv.WindowOpen(m, 0, maxSz+UnitSize); err == nil {
		t.Fatal("WindowOpen past MaxSize succeeded")
	}

	// Write 3 units, verify zero-copy visibility in m and Pread partial EOF.
	payload := bytes.Repeat([]byte{0xAB}, 3*UnitSize)
	if err := mv.Pwrite(payload, 0); err != nil {
		t.Fatalf("Pwrite: %v", err)
	}
	if mv.CommittedBytes() == 0 {
		t.Fatal("CommittedBytes remained 0 after Pwrite")
	}
	if !bytes.Equal(m[:len(payload)], payload) {
		t.Fatal("mapped slice did not reflect Pwrite")
	}
	var tail [32]byte
	if n, err := mv.Pread(tail[:], int64(len(payload))-8); n != 8 || !errors.Is(err, io.EOF) {
		t.Fatalf("partial Pread = (%d, %v), want (8, io.EOF)", n, err)
	}

	// Shrink to 1 unit, then regrow to 3 units: shrunk sub-granule tail must be zeroed.
	if err := mv.Truncate(UnitSize); err != nil {
		t.Fatalf("Truncate shrink: %v", err)
	}
	if err := mv.Truncate(3 * UnitSize); err != nil {
		t.Fatalf("Truncate regrow: %v", err)
	}
	for i := UnitSize; i < 3*UnitSize; i++ {
		if m[i] != 0 {
			t.Fatalf("m[%d] = %#x after shrink+regrow, want 0", i, m[i])
		}
	}

	// Multi-megabyte growth + full shrink decommits physical granules back to 0.
	bigMV, err := NewMemoryVFS(8 << 20)
	if err != nil {
		t.Fatal(err)
	}
	if err := bigMV.Truncate(4 << 20); err != nil {
		t.Fatal(err)
	}
	if bigMV.CommittedBytes() < 4<<20 {
		t.Fatalf("CommittedBytes = %d, want >= 4 MiB", bigMV.CommittedBytes())
	}
	if err := bigMV.Truncate(0); err != nil {
		t.Fatal(err)
	}
	if bigMV.CommittedBytes() != 0 {
		t.Fatalf("CommittedBytes after Truncate(0) = %d, want 0", bigMV.CommittedBytes())
	}

	// Idempotent Close and post-close refusals.
	if err := bigMV.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := bigMV.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := bigMV.Size(); !errors.Is(err, errMemVFSClosed) {
		t.Fatalf("post-close Size = %v, want errMemVFSClosed", err)
	}
	if err := bigMV.Sync(); !errors.Is(err, errMemVFSClosed) {
		t.Fatalf("post-close Sync = %v, want errMemVFSClosed", err)
	}
	if err := bigMV.Pwrite([]byte{1}, 0); !errors.Is(err, errMemVFSClosed) {
		t.Fatalf("post-close Pwrite = %v, want errMemVFSClosed", err)
	}
	if _, err := bigMV.Pread(probe[:], 0); !errors.Is(err, errMemVFSClosed) {
		t.Fatalf("post-close Pread = %v, want errMemVFSClosed", err)
	}
	if _, err := bigMV.Map(UnitSize); !errors.Is(err, errMemVFSClosed) {
		t.Fatalf("post-close Map = %v, want errMemVFSClosed", err)
	}
	if err := bigMV.WindowOpen(nil, 0, UnitSize); !errors.Is(err, errMemVFSClosed) {
		t.Fatalf("post-close WindowOpen = %v, want errMemVFSClosed", err)
	}
	if err := bigMV.WindowClose(nil, 0, UnitSize); !errors.Is(err, errMemVFSClosed) {
		t.Fatalf("post-close WindowClose = %v, want errMemVFSClosed", err)
	}
}
