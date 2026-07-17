package pager

import (
	"fmt"

	"github.com/zeebo/xxh3"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

// Snap is an immutable read view of one committed state: the mapping,
// the commit's meta, and nothing shared with the write path — readers
// never observe the open batch and never touch mutable pager state, so
// snapshots are safe against a concurrently running writer. Until
// free-page reuse arrives with reclamation, a snapshot stays valid for
// the pager's whole lifetime: committed pages are never overwritten.
type Snap struct {
	m         []byte
	pageSize  int
	fileSize  int64
	highWater node.PageID
	meta      file.Meta
	checksums bool

	// The verified sets are the pager's, shared: the once-per-version
	// cadence spans every view of this open, and their internals are
	// safe for concurrent readers.
	pv, rv *verifiedSet
}

// Snapshot captures the current committed state as an immutable read
// view. Must be called from the write path's goroutine (it reads pager
// state); the returned Snap itself is safe for any goroutine.
func (p *Pager) Snapshot() *Snap {
	return &Snap{
		m:         p.m,
		pageSize:  p.pageSize,
		fileSize:  int64(p.meta.HighWater) * int64(p.pageSize),
		highWater: node.PageID(p.meta.HighWater),
		meta:      p.meta,
		checksums: p.checksums,
		pv:        &p.pageVerified,
		rv:        &p.runVerified,
	}
}

// Root is the committed root this snapshot pins (0 = empty database).
func (s *Snap) Root() node.PageID { return node.PageID(s.meta.Root) }

// Meta returns the pinned commit's meta.
func (s *Snap) Meta() file.Meta { return s.meta }

// Page returns page id's bytes from the pinned committed state.
func (s *Snap) Page(id node.PageID) []byte {
	if id < metaPages || id >= s.highWater {
		return nil
	}
	off := int64(id) * int64(s.pageSize)
	if off+int64(s.pageSize) > s.fileSize {
		return nil
	}
	return s.m[off : off+int64(s.pageSize)]
}

// Run returns n consecutive committed pages as one contiguous slice.
func (s *Snap) Run(first node.PageID, n int) []byte {
	if first < metaPages || first+node.PageID(n) > s.highWater {
		return nil
	}
	off := int64(first) * int64(s.pageSize)
	end := off + int64(n)*int64(s.pageSize)
	if end > s.fileSize {
		return nil
	}
	return s.m[off:end]
}

// VerifyPage checks a committed page's trailing digest, once per
// committed page version per open (the dedup is shared with the pager
// and every other snapshot).
func (s *Snap) VerifyPage(id node.PageID) error {
	if !s.checksums || s.pv.has(id) {
		return nil
	}
	b := s.Page(id)
	if b == nil {
		return fmt.Errorf("pager: verify of unreadable page %d", id)
	}
	if xxh3.Hash(b[:s.pageSize-8]) != le.Uint64(b[s.pageSize-8:]) {
		return fmt.Errorf("%w: page %d", ErrPageDigest, id)
	}
	s.pv.set(id)
	return nil
}

// RunVerified reports whether head's extent run digest was already
// checked this open.
func (s *Snap) RunVerified(head node.PageID) bool { return s.rv.has(head) }

// MarkRunVerified records a successful extent-run digest check.
func (s *Snap) MarkRunVerified(head node.PageID) { s.rv.set(head) }
