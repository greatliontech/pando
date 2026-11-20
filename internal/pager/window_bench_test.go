package pager

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// benchRealDir allocates a benchmark directory on the working directory's
// real filesystem rather than TMPDIR (which may be tmpfs, falsifying both
// fsync latency and filesystem CoW window detection).
func benchRealDir(b *testing.B) string {
	b.Helper()
	dir, err := os.MkdirTemp(".", "pagerwin-*")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

// benchRunCommit measures one commit of `runs` 32-page runs written in
// full through the given allocation path — the bulk-load I/O shape —
// on the real vfs. Reports ns/op and MB/s of payload.
func benchRunCommit(b *testing.B, slab bool) {
	const runs, runPages = 16, 32
	p, err := openOrCreate(filepath.Join(benchRealDir(b), "w.db"), Options{MaxSize: 1 << 30, Windows: slabPolicy(slab)})
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	payload := make([]byte, runPages*p.UnitSize())
	for i := range payload {
		payload[i] = byte(i)
	}
	b.SetBytes(int64(runs * len(payload)))
	// Steady state: each iteration retires the previous iteration's
	// runs, so allocation reuses them through the log (the reclaim
	// floor passes at every commit) and the file stays bounded.
	var prev []node.UnitID
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		for _, id := range prev {
			for j := 0; j < runPages; j++ {
				p.Retire(id + node.UnitID(j))
			}
		}
		prev = prev[:0]
		var root node.UnitID
		for r := 0; r < runs; r++ {
			id, buf, ok := p.AllocWindowRun(runPages)
			if !ok {
				id, buf = p.AllocRun(runPages)
			}
			copy(buf, payload)
			root = id
			prev = append(prev, id)
		}
		if err := p.Commit(root); err != nil {
			b.Fatal(err)
		}
	}
}

//gofresh:pure
func BenchmarkRunCommit(b *testing.B) {
	b.Run("window", func(b *testing.B) { benchRunCommit(b, false) })
	b.Run("slab", func(b *testing.B) { benchRunCommit(b, true) })
}

// benchExtentCommit measures committing one extent of size bytes —
// the overflow-run customer — through both paths; the size sweep
// locates windowExtentMin. The window threshold is bypassed here so
// every size can take either path.
func benchExtentCommit(b *testing.B, slab bool, size int) {
	p, err := openOrCreate(filepath.Join(benchRealDir(b), "e.db"), Options{MaxSize: 1 << 30, Windows: slabPolicy(slab), windowExtentMin: 1})
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	content := make([]byte, size)
	for i := range content {
		content[i] = byte(i * 3)
	}
	b.SetBytes(int64(len(content)))
	pages := 1 + (len(content)+p.UnitSize()-1)/p.UnitSize()
	var prev node.UnitID
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if prev != 0 {
			for j := 0; j < pages; j++ {
				p.Retire(prev + node.UnitID(j))
			}
		}
		head, hb, buf := p.AllocExtent(uint64(len(content)))
		clear(hb)
		copy(buf, content)
		if err := p.Commit(head); err != nil {
			b.Fatal(err)
		}
		prev = head
	}
}

//gofresh:pure
func BenchmarkExtentCommit(b *testing.B) {
	for _, size := range []int{4 << 10, 16 << 10, 64 << 10, 256 << 10, 1 << 20} {
		b.Run(fmt.Sprintf("%dK/window", size>>10), func(b *testing.B) { benchExtentCommit(b, false, size) })
		b.Run(fmt.Sprintf("%dK/slab", size>>10), func(b *testing.B) { benchExtentCommit(b, true, size) })
	}
}
