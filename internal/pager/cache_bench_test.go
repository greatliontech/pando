package pager

import (
	"bytes"
	"encoding/binary"
	"sync/atomic"
	"testing"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

//gofresh:pure
func BenchmarkVerifiedSet(b *testing.B) {
	var vs verifiedSet
	vs.presize(65536)
	vs.set(42)
	vs.set(4096)

	b.Run("has-hit", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if !vs.has(42) {
				b.Fatal("expected hit")
			}
		}
	})

	b.Run("has-miss", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if vs.has(43) {
				b.Fatal("expected miss")
			}
		}
	})

	b.Run("set-already-set", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			vs.set(42)
		}
	})

	b.Run("parallel-has-hit", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if !vs.has(42) {
					b.Fatal("expected hit")
				}
			}
		})
	})
}

//gofresh:pure
func BenchmarkPlainCache(b *testing.B) {
	pc := newPlainCache()
	for i := 0; i < 256; i++ {
		buf := bytes.Repeat([]byte{byte(i)}, UnitSize)
		pc.put(nil, 0, node.UnitID(2+i), 1, false, buf)
	}

	b.Run("get-hit-4K", func(b *testing.B) {
		b.SetBytes(UnitSize)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			got := pc.get(node.UnitID(2+(i&255)), 1, false)
			if len(got) != UnitSize {
				b.Fatalf("len(got) = %d, want %d", len(got), UnitSize)
			}
		}
	})

	b.Run("get-miss", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			if got := pc.get(node.UnitID(10_000+(i&255)), 1, false); got != nil {
				b.Fatalf("unexpected hit: len=%d", len(got))
			}
		}
	})

	b.Run("put-evict-ring", func(b *testing.B) {
		evPC := newPlainCache()
		ids := findShardUnits(0, 2048)
		payload := bytes.Repeat([]byte{0x5c}, UnitSize)
		for i := 0; i < 1024; i++ {
			evPC.put(nil, 0, ids[i], 1, false, payload)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			got := evPC.put(nil, 0, ids[1024+(i&1023)], 1, false, payload)
			if len(got) != UnitSize {
				b.Fatalf("len(got) = %d, want %d", len(got), UnitSize)
			}
			// Also cycle lower half so entries continuously evict and re-insert.
			if i&1023 == 1023 {
				ids[0], ids[1024] = ids[1024], ids[0]
			}
		}
	})

	b.Run("parallel-get-hit", func(b *testing.B) {
		var seq atomic.Uint64
		b.SetBytes(UnitSize)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				idx := int(seq.Add(1) & 255)
				got := pc.get(node.UnitID(2+idx), 1, false)
				if len(got) != UnitSize {
					b.Fatalf("len(got) = %d, want %d", len(got), UnitSize)
				}
			}
		})
	})
}

//gofresh:pure
func BenchmarkSnapFrameAndExtentBody(b *testing.B) {
	encKey := bytes.Repeat([]byte{0x77}, file.KeySize)

	b.Run("plain-verified-4K", func(b *testing.B) {
		p, err := openOrCreate("", Options{
			MaxSize:   1 << 24,
			Checksums: true,
			VFS:       newMemVFSSized(1 << 24),
		})
		if err != nil {
			b.Fatal(err)
		}
		defer p.Close()

		id, buf := p.AllocFrames(1, 1)
		buf[0] = node.PageLeafInterleaved
		if err := p.Commit(id); err != nil {
			b.Fatal(err)
		}
		sn := p.Snapshot()
		if _, err := sn.Frame(id, 1); err != nil {
			b.Fatal(err)
		}

		b.SetBytes(UnitSize)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			fb, err := sn.Frame(id, 1)
			if err != nil || len(fb) != UnitSize {
				b.Fatalf("Frame: len=%d err=%v", len(fb), err)
			}
		}
	})

	b.Run("encrypted-hit-4K", func(b *testing.B) {
		p, err := openOrCreate("", Options{
			MaxSize:       1 << 24,
			EncryptionKey: encKey,
			VFS:           newMemVFSSized(1 << 24),
		})
		if err != nil {
			b.Fatal(err)
		}
		defer p.Close()

		id, buf := p.AllocFrames(1, 1)
		buf[0] = node.PageLeafInterleaved
		if err := p.Commit(id); err != nil {
			b.Fatal(err)
		}
		sn := p.Snapshot()
		if _, err := sn.Frame(id, 1); err != nil {
			b.Fatal(err)
		}

		b.SetBytes(UnitSize)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			fb, err := sn.Frame(id, 1)
			if err != nil || len(fb) != UnitSize {
				b.Fatalf("Frame: len=%d err=%v", len(fb), err)
			}
		}
	})

	b.Run("encrypted-hit-64K", func(b *testing.B) {
		p, err := openOrCreate("", Options{
			MaxSize:       1 << 24,
			EncryptionKey: encKey,
			VFS:           newMemVFSSized(1 << 24),
		})
		if err != nil {
			b.Fatal(err)
		}
		defer p.Close()

		id, buf := p.AllocFrames(1, 16)
		buf[0] = node.PageLeafSegregated
		if err := p.Commit(id); err != nil {
			b.Fatal(err)
		}
		sn := p.Snapshot()
		if _, err := sn.Frame(id, 16); err != nil {
			b.Fatal(err)
		}

		b.SetBytes(16 * UnitSize)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			fb, err := sn.Frame(id, 16)
			if err != nil || len(fb) != 16*UnitSize {
				b.Fatalf("Frame: len=%d err=%v", len(fb), err)
			}
		}
	})

	b.Run("extent-encrypted-hit", func(b *testing.B) {
		p, err := openOrCreate("", Options{
			MaxSize:       1 << 24,
			EncryptionKey: encKey,
			VFS:           newMemVFSSized(1 << 24),
		})
		if err != nil {
			b.Fatal(err)
		}
		defer p.Close()

		const extLen = 16 << 10
		head, hb, body := p.AllocExtent(extLen)
		initTestOverflowHead(hb, extLen)
		for i := range body[:extLen] {
			body[i] = byte(i)
		}
		if err := p.Commit(head); err != nil {
			b.Fatal(err)
		}
		sn := p.Snapshot()
		headFrame, err := sn.Frame(head, 1)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := sn.ExtentBody(head, headFrame, extLen); err != nil {
			b.Fatal(err)
		}

		b.SetBytes(extLen)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			eb, err := sn.ExtentBody(head, headFrame, extLen)
			if err != nil || len(eb) != extLen {
				b.Fatalf("ExtentBody: len=%d err=%v", len(eb), err)
			}
		}
	})
}

type fastMemVFS struct {
	buf     []byte
	size    int64
	pwrites uint64
}

func newFastMemVFS(maxSize int64) *fastMemVFS {
	return &fastMemVFS{buf: make([]byte, maxSize)}
}

func (v *fastMemVFS) Pread(b []byte, off int64) (int, error) {
	if off >= v.size {
		return 0, nil
	}
	end := min(off+int64(len(b)), v.size)
	return copy(b, v.buf[off:end]), nil
}

func (v *fastMemVFS) Pwrite(b []byte, off int64) error {
	end := off + int64(len(b))
	if end > v.size {
		v.size = end
	}
	copy(v.buf[off:end], b)
	v.pwrites++
	return nil
}

func (v *fastMemVFS) Sync() error                       { return nil }
func (v *fastMemVFS) Truncate(size int64) error         { v.size = size; return nil }
func (v *fastMemVFS) Map(maxSize int64) ([]byte, error) { return v.buf[:maxSize], nil }
func (v *fastMemVFS) Unmap([]byte) error                { return nil }
func (v *fastMemVFS) Size() (int64, error)              { return v.size, nil }
func (v *fastMemVFS) Close() error                      { return nil }
func (v *fastMemVFS) Install() error                    { return nil }
func (v *fastMemVFS) Remove() error                     { return nil }

//gofresh:pure
func BenchmarkCommitWritebackCoalescing(b *testing.B) {
	const totalUnits = 64

	b.Run("plain-runs", func(b *testing.B) {
		v := newFastMemVFS(1 << 24)
		p, err := openOrCreate("", Options{
			MaxSize:   1 << 24,
			Checksums: true,
			Windows:   WindowsOff,
			VFS:       v,
		})
		if err != nil {
			b.Fatal(err)
		}
		defer p.Close()

		const runs, perRun = 4, 16
		var live [runs]node.UnitID
		for r := range live {
			id, buf := p.AllocFrames(perRun, 1)
			buf[0] = byte(r + 1)
			live[r] = id
		}
		if err := p.Commit(live[0]); err != nil {
			b.Fatal(err)
		}

		v.pwrites = 0
		iters := 0
		b.SetBytes(totalUnits * UnitSize)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			for r := range live {
				p.RetireRun(live[r], perRun)
				id, buf := p.AllocFrames(perRun, 1)
				binary.LittleEndian.PutUint64(buf, uint64(i+r))
				live[r] = id
			}
			if err := p.Commit(live[0]); err != nil {
				b.Fatal(err)
			}
			iters++
		}
		b.StopTimer()
		b.ReportMetric(float64(v.pwrites)/float64(max(1, iters)), "pwrites/op")
	})

	b.Run("plain-scattered", func(b *testing.B) {
		v := newFastMemVFS(1 << 24)
		p, err := openOrCreate("", Options{
			MaxSize:   1 << 24,
			Checksums: true,
			Windows:   WindowsOff,
			VFS:       v,
		})
		if err != nil {
			b.Fatal(err)
		}
		defer p.Close()

		// Interleave kept spacers between retired 1-unit slots so every
		// allocation lands on a non-adjacent unit ID (stride 2).
		var live [totalUnits]node.UnitID
		for i := 0; i < totalUnits; i++ {
			id, buf := p.AllocFrames(1, 1)
			buf[0] = byte(i)
			live[i] = id
			_, spacer := p.AllocFrames(1, 1)
			spacer[0] = 0xff
		}
		if err := p.Commit(live[0]); err != nil {
			b.Fatal(err)
		}

		v.pwrites = 0
		iters := 0
		b.SetBytes(totalUnits * UnitSize)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			for u := range live {
				p.RetireRun(live[u], 1)
				id, buf := p.AllocFrames(1, 1)
				binary.LittleEndian.PutUint64(buf, uint64(i+u))
				live[u] = id
			}
			if err := p.Commit(live[0]); err != nil {
				b.Fatal(err)
			}
			iters++
		}
		b.StopTimer()
		b.ReportMetric(float64(v.pwrites)/float64(max(1, iters)), "pwrites/op")
	})

	b.Run("encrypted-runs", func(b *testing.B) {
		v := newFastMemVFS(1 << 24)
		p, err := openOrCreate("", Options{
			MaxSize:       1 << 24,
			EncryptionKey: bytes.Repeat([]byte{0x79}, file.KeySize),
			VFS:           v,
		})
		if err != nil {
			b.Fatal(err)
		}
		defer p.Close()

		const runs, perRun = 4, 16
		var live [runs]node.UnitID
		for r := range live {
			id, buf := p.AllocFrames(perRun, 1)
			buf[0] = byte(r + 1)
			live[r] = id
		}
		if err := p.Commit(live[0]); err != nil {
			b.Fatal(err)
		}

		v.pwrites = 0
		iters := 0
		b.SetBytes(totalUnits * UnitSize)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			for r := range live {
				p.RetireRun(live[r], perRun)
				id, buf := p.AllocFrames(perRun, 1)
				binary.LittleEndian.PutUint64(buf, uint64(i+r))
				live[r] = id
			}
			if err := p.Commit(live[0]); err != nil {
				b.Fatal(err)
			}
			iters++
		}
		b.StopTimer()
		b.ReportMetric(float64(v.pwrites)/float64(max(1, iters)), "pwrites/op")
	})
}
