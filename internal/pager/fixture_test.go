package pager

import (
	"errors"
	"io/fs"
	"os"
)

// openOrCreate is the fixtures' store: a fresh file — an empty
// injected vfs, or a missing path — is created, anything else opened.
// The tests' convenience over the two verbs, whose own contracts
// (Open never creates, Create refuses what exists) their own tests
// pin.
func openOrCreate(path string, opt Options) (*Pager, error) {
	if opt.VFS != nil {
		size, err := opt.VFS.Size()
		if err != nil {
			return nil, err
		}
		if size == 0 {
			return Create(path, opt)
		}
		return Open(path, opt)
	}
	if opt.Memory {
		return Create(path, opt)
	}
	if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
		// Installed at once — before any commit — so the fixtures'
		// file sits at its path from the start; the verb's own tests
		// pin the install's place after the first commit.
		p, err := Create(path, opt)
		if err != nil {
			return nil, err
		}
		if err := p.Install(); err != nil {
			p.Remove()
			p.Close()
			return nil, err
		}
		return p, nil
	}
	return Open(path, opt)
}
