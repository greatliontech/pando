package pager

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// benchRunCommit measures one commit of `runs` 32-page runs written in
// full through the given allocation path — the bulk-load I/O shape —
// on the real vfs. Reports ns/op and MB/s of payload.
func benchRunCommit(b *testing.B, slab bool) {
	forceSlab = slab
	defer func() { forceSlab = false }()
	const runs, runPages = 16, 32
	p, err := Open(filepath.Join(b.TempDir(), "w.db"), Options{MaxSize: 1 << 30})
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	payload := make([]byte, runPages*p.PageSize())
	for i := range payload {
		payload[i] = byte(i)
	}
	b.SetBytes(int64(runs * len(payload)))
	// Steady state: each iteration retires the previous iteration's
	// runs, so allocation reuses them through the log (the reclaim
	// floor passes at every commit) and the file stays bounded.
	var prev []node.PageID
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, id := range prev {
			for j := 0; j < runPages; j++ {
				p.Retire(id + node.PageID(j))
			}
		}
		prev = prev[:0]
		var root node.PageID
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

func BenchmarkRunCommit(b *testing.B) {
	b.Run("window", func(b *testing.B) { benchRunCommit(b, false) })
	b.Run("slab", func(b *testing.B) { benchRunCommit(b, true) })
}

// benchExtentCommit measures committing one extent of size bytes —
// the overflow-run customer — through both paths; the size sweep
// locates windowExtentMin. The window threshold is bypassed here so
// every size can take either path.
func benchExtentCommit(b *testing.B, slab bool, size int) {
	forceSlab = slab
	defer func() { forceSlab = false }()
	saved := windowExtentMinVar
	windowExtentMinVar = 0
	defer func() { windowExtentMinVar = saved }()
	p, err := Open(filepath.Join(b.TempDir(), "e.db"), Options{MaxSize: 1 << 30})
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	content := make([]byte, size)
	for i := range content {
		content[i] = byte(i * 3)
	}
	b.SetBytes(int64(len(content)))
	pages := 1 + (len(content)+p.PageSize()-1)/p.PageSize()
	var prev node.PageID
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if prev != 0 {
			for j := 0; j < pages; j++ {
				p.Retire(prev + node.PageID(j))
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

func BenchmarkExtentCommit(b *testing.B) {
	for _, size := range []int{4 << 10, 16 << 10, 64 << 10, 256 << 10, 1 << 20} {
		b.Run(fmt.Sprintf("%dK/window", size>>10), func(b *testing.B) { benchExtentCommit(b, false, size) })
		b.Run(fmt.Sprintf("%dK/slab", size>>10), func(b *testing.B) { benchExtentCommit(b, true, size) })
	}
}
