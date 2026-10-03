package pager

import (
	"errors"
	"fmt"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

// imageChunk bounds one write of a reached run: a run can span most
// of the file, and one syscall over it would pin that much of the
// source's mapping in a single copy.
const imageChunk = 16 << 20

// WriteImage writes a store file at path holding exactly the state s
// pins: the pinned meta as the image's one slot and every unit the
// caller's reached walk yields, byte-identical at the same unit id,
// read through the pinned view (REQ-core-clone). The image is sparse
// where nothing is reached — the file is sized to the pinned
// frontier, the unreached units are holes — and its meta names no
// retired-page log and carries the leak mark, so the image's first
// sweep returns every hole to its pool.
//
// The file follows the creation discipline (REQ-core-create): created
// exclusively under a temporary name beside path, locked, written,
// the data barrier, the slot, the slot barrier, then installed at
// path by an exclusive rename made durable by a directory barrier.
// A failure at any step removes the temporary and returns the
// failure classed as the creation's are; a path that exists is
// refused before anything is written.
//
// reached yields the state's reachable runs in ascending order; a run
// the pinned view cannot serve is a structural refusal.
func (p *Pager) WriteImage(path string, s *Snap, reached func(yield func(first node.UnitID, n int) error) error) (err error) {
	v, err := CreateOSVFS(path)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			// The undo: the temporary unlinked durably, the lock
			// released with the descriptor; a failing undo is joined
			// onto the cause, as the creation's is.
			if rerr := v.Remove(); rerr != nil {
				err = errors.Join(err, fmt.Errorf("pager: removing the refused image: %w", rerr))
			}
		}
		_ = v.Close()
	}()
	unit := int64(s.unitSize)
	if err = v.Truncate(int64(s.highWater) * unit); err != nil {
		return classSpace(fmt.Errorf("pager: clone: size the image: %w", err))
	}
	err = reached(func(first node.UnitID, n int) error {
		b := s.Run(first, n)
		if b == nil {
			return fmt.Errorf("%w: clone: run %d+%d outside the pinned state", node.ErrStructure, first, n)
		}
		off := int64(first) * unit
		for len(b) > 0 {
			w := min(len(b), imageChunk)
			if err := pwriteTo(v, b[:w], off); err != nil {
				return fmt.Errorf("pager: clone: write run %d+%d: %w", first, n, err)
			}
			b, off = b[w:], off+int64(w)
		}
		return nil
	})
	if err != nil {
		return err
	}
	// The data barrier before the slot names the data.
	if err = syncOf(v); err != nil {
		return fmt.Errorf("pager: clone: data barrier: %w", err)
	}
	m := s.meta
	m.RPLHead, m.RPLTail, m.RPLHeadSkip = 0, 0, 0
	m.Flags |= file.FlagLeakPending
	slot := make([]byte, file.SlotSize)
	file.EncodeMeta(slot, m)
	if err = pwriteTo(v, slot, 0); err != nil {
		return fmt.Errorf("pager: clone: write the slot: %w", err)
	}
	if err = syncOf(v); err != nil {
		return fmt.Errorf("pager: clone: slot barrier: %w", err)
	}
	if err = v.Install(); err != nil {
		return err
	}
	return nil
}
