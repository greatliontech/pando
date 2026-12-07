package pager

import (
	"context"
	"errors"
	"fmt"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

// imageChunk bounds one write of a reached run: a run can span most
// of the file, and one syscall over it would pin that much of the
// source's mapping in a single copy.
const imageChunk = 16 << 20

// undoCreate unlinks v under its temporary name while still holding its
// advisory lock and closes via closeFn, joining any cleanup failures onto
// *errp so neither panic nor error paths leak temporaries or drop undo
// failures (REQ-core-create).
func undoCreate(v VFS, closeFn func() error, errp *error) {
	if rerr := v.Remove(); rerr != nil {
		*errp = errors.Join(*errp, fmt.Errorf("pager: removing the refused creation: %w", rerr))
	}
	if cerr := closeFn(); cerr != nil {
		*errp = errors.Join(*errp, cerr)
	}
}

// createAndInstallVFS acquires vfs (or openOSVFSOpts(path) when vfs is nil),
// runs build to make the initial store state durable while locked under its
// temporary name, and publishes it at path via installFn (or exclusive
// v.Install when installFn is nil). setClose upgrades the close hook once
// higher-tier owners (Pager, DB) wrap v; when !keepOpen, closeFn also runs
// after a successful Install.
func createAndInstallVFS(path string, vfs VFS, openOpts osOpenOptions, keepOpen bool, build func(v VFS, setClose func(func() error), setInstall func(func() error)) error) (err error) {
	v := vfs
	owned := v == nil
	if v == nil {
		openOpts.create = true
		osv, oerr := openOSVFSOpts(path, openOpts, osHooks{})
		if oerr != nil {
			return oerr
		}
		v = osv
	}
	closeFn := v.Close
	installFn := func() error { return classSpace(v.Install()) }
	done := false
	defer func() {
		if !done {
			if owned {
				undoCreate(v, closeFn, &err)
			}
			return
		}
		if !keepOpen {
			if cerr := closeFn(); cerr != nil {
				err = errors.Join(err, cerr)
			}
		}
	}()
	if err = build(v, func(fn func() error) {
		owned = true
		closeFn = fn
	}, func(fn func() error) {
		installFn = fn
	}); err != nil {
		return err
	}
	if err = installFn(); err != nil {
		return err
	}
	done = true
	return nil
}

// CreateInstalled creates a fresh pager at path, runs build to populate and
// make durable its initial state, and installs the store at path — undoing
// and unlinking the temporary on any error or panic before Install completes
// (REQ-core-create).
func CreateInstalled(path string, opt Options, build func(p *Pager, setClose func(func() error)) error) error {
	if err := ValidateOptions(path, opt, true); err != nil {
		return err
	}
	openOpts := osOpenOptions{
		create:      true,
		shared:      false,
		noFullFsync: opt.NoFullFsync,
	}
	ownedMem := false
	if opt.VFS == nil && opt.Memory {
		if opt.MaxSize == 0 {
			opt.MaxSize = DefaultMemoryMaxSize
		}
		mv, err := NewMemoryVFS(opt.MaxSize)
		if err != nil {
			return err
		}
		opt.VFS = mv
		ownedMem = true
	}
	err := createAndInstallVFS(path, opt.VFS, openOpts, true, func(v VFS, setClose func(func() error), setInstall func(func() error)) error {
		if ownedMem {
			setClose(v.Close)
		}
		opt.VFS = v
		p, err := open(path, opt, true)
		if err != nil {
			return err
		}
		setClose(p.Close)
		if opt.CrossProcess != nil {
			if osv, ok := v.(*osVFS); ok {
				copts := *opt.CrossProcess
				setInstall(func() error {
					return p.installCrossProcess(path, osv, copts)
				})
			}
		}
		return build(p, setClose)
	})
	return err
}

// WriteImage writes a store file at path holding exactly the state s
// pins: the pinned meta as the image's one slot and every unit the
// caller's reached walk yields, byte-identical at the same unit id,
// read through the pinned view (REQ-core-clone). The image is sparse
// where nothing is reached — the file is sized to the pinned
// frontier, the unreached units are holes — and its meta names no
// retired-page log and carries the leak mark, so the image's first
// sweep returns every hole to its pool.
//
// The file follows the creation discipline (REQ-core-create) via
// createAndInstallVFS. reached yields the state's reachable runs in
// ascending order; a run the pinned view cannot serve is a structural
// refusal.
func WriteImage(ctx context.Context, path string, s *Snap, reached func(yield func(first node.UnitID, n int) error) error) error {
	if ctx != nil && ctx.Done() == nil {
		ctx = nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return createAndInstallVFS(path, nil, osOpenOptions{create: true}, false, func(v VFS, _ func(func() error), setInstall func(func() error)) error {
		if ctx != nil {
			setInstall(func() error {
				if err := ctx.Err(); err != nil {
					return err
				}
				return classSpace(v.Install())
			})
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if sv, ok := v.(sparseVFS); ok {
			if err := sv.SetSparse(); err != nil {
				return classSpace(fmt.Errorf("pager: clone: mark sparse: %w", err))
			}
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if err := v.Truncate(int64(s.highWater) * UnitSize); err != nil {
			return classSpace(fmt.Errorf("pager: clone: size the image: %w", err))
		}
		err := reached(func(first node.UnitID, n int) error {
			b := s.rawRun(first, n)
			if b == nil {
				return fmt.Errorf("%w: clone: run %d+%d outside the pinned state", node.ErrStructure, first, n)
			}
			off := int64(first) * UnitSize
			for len(b) > 0 {
				if ctx != nil {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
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
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		// The data barrier before the slot names the data.
		if err := syncOf(v); err != nil {
			return fmt.Errorf("pager: clone: data barrier: %w", err)
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		m := s.meta
		m.RPLHead, m.RPLTail, m.RPLHeadSkip = 0, 0, 0
		m.Flags |= file.FlagLeakPending
		var slotBuf [file.EncryptedSlotSize]byte
		slot := slotBuf[:file.SlotEncodedSize(s.cipher)]
		if err := file.EncodeMetaSlot(slot, 0, m, s.cipher); err != nil {
			return fmt.Errorf("pager: clone: encode the slot: %w", err)
		}
		if err := pwriteTo(v, slot, 0); err != nil {
			return fmt.Errorf("pager: clone: write the slot: %w", err)
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if err := syncOf(v); err != nil {
			return fmt.Errorf("pager: clone: slot barrier: %w", err)
		}
		return nil
	})
}
