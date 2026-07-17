package pager

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// vfs is the pager's seam to the operating system: every externally
// effectful operation — page writes, sync barriers, growth, the mapping —
// goes through it, so a test implementation can drive crash schedules and
// inject faults (torn writes, a crash at every schedule point) without a
// bespoke simulator. The real implementation is a thin syscall shim.
type vfs interface {
	// Pwrite writes b at off. A torn write on crash may persist any
	// prefix of it.
	Pwrite(b []byte, off int64) error
	// Sync is the durability barrier (fdatasync): after it returns, all
	// prior writes survive a crash, INCLUDING the size metadata needed
	// to retrieve them — the commit ordering's recovery argument leans
	// on that (a durable meta naming a grown HighWater implies the
	// growth itself is durable). An implementation whose barrier did not
	// cover size would silently break recovery.
	Sync() error
	// Truncate grows (or shrinks) the file to size.
	Truncate(size int64) error
	// Map establishes the single read-only shared mapping of the file's
	// first maxSize bytes. Mapping beyond EOF is legal; pages past EOF
	// fault only if touched.
	Map(maxSize int64) ([]byte, error)
	// Unmap releases the mapping.
	Unmap(m []byte) error
	// Size reports the current file size.
	Size() (int64, error)
	Close() error
}

// osVFS is the production implementation over one *os.File.
type osVFS struct {
	f *os.File
}

func openOSVFS(path string) (*osVFS, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	return &osVFS{f: f}, nil
}

func (v *osVFS) Pwrite(b []byte, off int64) error {
	_, err := v.f.WriteAt(b, off)
	return err
}

func (v *osVFS) Sync() error {
	return unix.Fdatasync(int(v.f.Fd()))
}

func (v *osVFS) Truncate(size int64) error { return v.f.Truncate(size) }

func (v *osVFS) Map(maxSize int64) ([]byte, error) {
	m, err := unix.Mmap(int(v.f.Fd()), 0, int(maxSize), unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("pager: mmap %d bytes: %w", maxSize, err)
	}
	return m, nil
}

func (v *osVFS) Unmap(m []byte) error { return unix.Munmap(m) }

func (v *osVFS) Size() (int64, error) {
	st, err := v.f.Stat()
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

func (v *osVFS) Close() error { return v.f.Close() }
