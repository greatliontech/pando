package pager

import (
	"testing"

	"github.com/zeebo/xxh3"

	"github.com/greatliontech/pando/internal/node"
)

// TestFrameDigestCoversWholeRun pins the frame digest contract
// (REQ-format-node-geometry: the digest applies over the node's whole
// unit run): a two-unit frame committed with checksums carries ONE
// trailing digest at the frame's tail, hashing every byte before it —
// including the first unit's tail bytes, which are frame content, not
// a digest slot.
func TestFrameDigestCoversWholeRun(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("mem", Options{poisonRecycled: true, VFS: v, Checksums: true, MaxSize: 1 << 24})
	if err != nil {
		t.Fatal(err)
	}
	id, buf := p.AllocFrames(1, 2)
	for i := range buf {
		buf[i] = byte(i)
	}
	buf[0] = 0x02 // a recognized-shape type byte position; content otherwise arbitrary
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	// A fresh open: the verify dedup is empty, so this Verify actually
	// hashes the frame — the committed batch's own marks would have
	// short-circuited it.
	p, err = openOrCreate("mem", Options{poisonRecycled: true, VFS: v, Checksums: true, MaxSize: 1 << 24})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, err := p.Frame(id, 2); err != nil {
		t.Fatalf("frame verify: %v", err)
	}
	fb := p.Run(id, 2)
	if fb == nil {
		t.Fatal("committed frame unreadable")
	}
	us := p.UnitSize()
	// The first unit's trailing 8 bytes are content: the stamper must
	// not have overwritten them (a per-unit stamp would have).
	for i := us - 8; i < us; i++ {
		if fb[i] != byte(i) {
			t.Fatalf("interior byte %d overwritten: %#x", i, fb[i])
		}
	}
	// The frame digest sits at the frame tail and hashes everything
	// before it.
	if got, want := le.Uint64(fb[2*us-8:]), xxh3.Hash(fb[:2*us-8]); got != want {
		t.Fatalf("frame tail digest %#x, want %#x", got, want)
	}
}

// TestFrameDigestDetectsInteriorCorruption: a flipped byte in the
// SECOND unit of a two-unit frame fails Verify — the digest covers the
// interior a per-unit scheme would leave to that unit's own (absent)
// digest.
func TestFrameDigestDetectsInteriorCorruption(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("mem", Options{poisonRecycled: true, VFS: v, Checksums: true, MaxSize: 1 << 24})
	if err != nil {
		t.Fatal(err)
	}
	id, buf := p.AllocFrames(1, 2)
	for i := range buf {
		buf[i] = 0x5A
	}
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	// Corrupt one byte inside the second unit, then reopen: the fresh
	// open's verify cache is empty, so Verify re-hashes.
	off := int64(id)*int64(4096) + 4096 + 100
	v.corrupt(off)
	p2, err := openOrCreate("mem", Options{poisonRecycled: true, VFS: v, Checksums: true, MaxSize: 1 << 24})
	if err != nil {
		t.Fatal(err)
	}
	defer p2.Close()
	if _, err := p2.Frame(id, 2); err == nil {
		t.Fatal("Verify passed over a corrupted frame interior")
	}
}

// TestRunFastPathBounds pins the O(1) batch-local Run resolution: a
// read inside one allocated run answers from any in-run offset, and a
// read past the run's end is nil — the dirty slice's clamped capacity
// is the boundary, so a neighbouring allocation's buffer can never be
// crossed into.
func TestRunFastPathBounds(t *testing.T) {
	p, _ := openMem(t, Options{poisonRecycled: true})
	id, buf := p.AllocRun(3)
	for i := range buf {
		buf[i] = 0x11
	}
	id2, buf2 := p.AllocRun(2)
	for i := range buf2 {
		buf2[i] = 0x22
	}
	us := p.UnitSize()
	if b := p.Run(id+1, 2); b == nil || len(b) != 2*us || b[0] != 0x11 {
		t.Fatalf("mid-run read: %v len=%d", b == nil, len(b))
	}
	if b := p.Run(id+1, 3); b != nil {
		t.Fatal("read past the run's end answered instead of nil")
	}
	if b := p.Run(id, 4); b != nil {
		t.Fatal("read across two runs answered instead of nil")
	}
	if b := p.Run(id2, 2); b == nil || b[0] != 0x22 {
		t.Fatal("second run unreadable")
	}
}

// TestWritableFrameBounds: Writable's run form serves the whole frame
// and refuses a length past the allocation.
func TestWritableFrameBounds(t *testing.T) {
	p, _ := openMem(t, Options{poisonRecycled: true})
	id, _ := p.AllocFrames(1, 2)
	us := p.UnitSize()
	if b := p.Writable(id, 2); b == nil || len(b) != 2*us {
		t.Fatal("frame not writable at its own length")
	}
	if b := p.Writable(id, 3); b != nil {
		t.Fatal("Writable served past the allocation")
	}
}

// TestShadowCopiesWholeFrame: the run-form Shadow copies every unit of
// the source frame, not just its head.
func TestShadowCopiesWholeFrame(t *testing.T) {
	p, _ := openMem(t, Options{poisonRecycled: true})
	id, buf := p.AllocFrames(1, 2)
	for i := range buf {
		buf[i] = byte(i % 251)
	}
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	nid, nb, err := p.Shadow(id, 2)
	if err != nil {
		t.Fatal(err)
	}
	if nid == id {
		t.Fatal("shadow returned the source id")
	}
	src := p.Run(id, 2)
	for i := range nb {
		if nb[i] != src[i] {
			t.Fatalf("shadow byte %d differs", i)
		}
	}
	if len(nb) != len(src) {
		t.Fatalf("shadow length %d, source %d", len(nb), len(src))
	}
}

// TestRunWindowCapClamp pins register's three-index cap clamp on
// window buffers: a window run's dirty slices are mapping memory, so
// without the clamp a Run past the window run's end would extend into
// foreign mapping bytes instead of answering nil.
func TestRunWindowCapClamp(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	id, buf, ok := p.AllocWindowRun(2)
	if !ok {
		t.Skip("no window support in this environment")
	}
	for i := range buf {
		buf[i] = 0x33
	}
	if b := p.Run(id, 2); b == nil || b[0] != 0x33 {
		t.Fatal("window run unreadable through Run")
	}
	if b := p.Run(id, 3); b != nil {
		t.Fatal("Run past the window run's end answered instead of nil")
	}
	if b := p.Run(id+1, 2); b != nil {
		t.Fatal("mid-run Run past the end answered instead of nil")
	}
}

// TestMultiFrameRunDigests pins the frame STRIDE: an allocation of
// several frames (the bulk loader's shape) stamps one digest per
// frame, each verifiable independently after a reopen — a stamper
// covering only the first frame, or none, fails here.
func TestMultiFrameRunDigests(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("mem", Options{poisonRecycled: true, VFS: v, Checksums: true, MaxSize: 1 << 24})
	if err != nil {
		t.Fatal(err)
	}
	id, buf := p.AllocFrames(3, 2)
	for i := range buf {
		buf[i] = byte(i % 97)
	}
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p2, err := openOrCreate("mem", Options{poisonRecycled: true, VFS: v, Checksums: true, MaxSize: 1 << 24})
	if err != nil {
		t.Fatal(err)
	}
	defer p2.Close()
	for f := 0; f < 3; f++ {
		if _, err := p2.Frame(id+node.UnitID(f*2), 2); err != nil {
			t.Fatalf("frame %d verify: %v", f, err)
		}
	}
}

// TestMultiFrameWindowDigests is TestMultiFrameRunDigests through the
// window path: closeWindows stamps per frame while the mapping is
// writable.
func TestMultiFrameWindowDigests(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("mem", Options{poisonRecycled: true, VFS: v, Checksums: true, MaxSize: 1 << 24})
	if err != nil {
		t.Fatal(err)
	}
	id, buf, ok := p.AllocWindowFrames(3, 2)
	if !ok {
		t.Skip("no window support in this environment")
	}
	for i := range buf {
		buf[i] = byte(i % 89)
	}
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p2, err := openOrCreate("mem", Options{poisonRecycled: true, VFS: v, Checksums: true, MaxSize: 1 << 24})
	if err != nil {
		t.Fatal(err)
	}
	defer p2.Close()
	for f := 0; f < 3; f++ {
		if _, err := p2.Frame(id+node.UnitID(f*2), 2); err != nil {
			t.Fatalf("window frame %d verify: %v", f, err)
		}
	}
}
