package pando

import (
	"errors"
	"io/fs"
	"os"
)

// openOrCreate is the fixtures' store: a fresh file — an empty
// injected vfs, or a missing path — is created with no initializer,
// anything else opened. The tests' convenience over the two verbs,
// whose own contracts (Open never creates, Create refuses what
// exists) their own tests pin.
func openOrCreate(path string, opt Options) (*DB, error) {
	if opt.vfs != nil {
		size, err := opt.vfs.Size()
		if err != nil {
			return nil, err
		}
		if size == 0 {
			return Create(path, opt, nil)
		}
		return Open(path, opt)
	}
	if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
		return Create(path, opt, nil)
	}
	return Open(path, opt)
}
