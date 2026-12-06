package pando

import (
	"errors"
	"io/fs"
	"os"

	"github.com/greatliontech/pando/internal/pager"
)

// openOrCreate is the fixtures' store: a fresh file — an empty
// injected vfs, or a missing path — is created with no initializer,
// anything else opened. The tests' convenience over the two verbs,
// whose own contracts (Open never creates, Create refuses what
// exists) their own tests pin.
func openOrCreate(path string, opt Options) (*DB, error) {
	return openOrCreateWithVFS(path, opt, nil)
}

func openOrCreateWithVFS(path string, opt Options, vfs pager.VFS) (*DB, error) {
	if vfs != nil {
		size, err := vfs.Size()
		if err != nil {
			return nil, err
		}
		if size == 0 {
			return createWithVFS(path, opt, vfs, nil)
		}
		return openWithVFS(path, opt, vfs)
	}
	if opt.Memory {
		return Create(path, opt, nil)
	}
	if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
		return Create(path, opt, nil)
	}
	return Open(path, opt)
}
