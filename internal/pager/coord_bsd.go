//go:build darwin || freebsd

package pager

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync"

	"golang.org/x/sys/unix"
)

type coordPlatform struct {
	readersDir string
	aliveFile  *os.File
	slotMu     sync.Mutex
	slotFiles  []*os.File
}

func coordReadersDirPath(storePath string, nonce uint64) string {
	dir, base := filepath.Split(storePath)
	if len(base) > 180 {
		base = base[:180]
	}
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], nonce)
	return filepath.Join(dir, "."+base+".readers-"+hex.EncodeToString(b[:]))
}

func tryLockCoordWriter(f *os.File) error {
	return unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
}

func trySharedLockCoordWriter(f *os.File) error {
	return unix.Flock(int(f.Fd()), unix.LOCK_SH|unix.LOCK_NB)
}

func unlockCoordWriter(f *os.File) error {
	return unix.Flock(int(f.Fd()), unix.LOCK_UN)
}

const coordProbeNeedsHeader = true

func isCoordLockContended(err error) bool {
	return errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN)
}

func syncCoordFile(f *os.File, noFullFsync bool) error {
	return platformSync(f, noFullFsync)
}

func prepareCoordPlatformSidecar(storePath string, nonce uint64) error {
	dir := coordReadersDirPath(storePath, nonce)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for _, name := range []string{".alive", ".probe"} {
		f, err := os.OpenFile(filepath.Join(dir, name), os.O_RDWR|os.O_CREATE, 0o644)
		if err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
	}
	return nil
}

// cleanupOldPlatformSidecar removes an obsolete .readers-<oldNonce> directory
// only if no live peer coordinator holds a shared flock on its .alive sentinel.
func cleanupOldPlatformSidecar(storePath string, oldNonce uint64) {
	oldDir := coordReadersDirPath(storePath, oldNonce)
	if _, err := os.Stat(oldDir); err != nil {
		return
	}
	alivePath := filepath.Join(oldDir, ".alive")
	af, err := os.OpenFile(alivePath, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return
	}
	defer af.Close()
	if err := unix.Flock(int(af.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		// Active peer handles still hold LOCK_SH on oldNonce; preserve their directory.
		return
	}
	defer func() { _ = unix.Flock(int(af.Fd()), unix.LOCK_UN) }()
	if same, serr := sameCoordPathFile(af, alivePath); serr != nil || !same {
		return
	}
	_ = os.Remove(filepath.Join(oldDir, ".probe"))
	_ = os.Remove(alivePath)
	_ = os.RemoveAll(oldDir)
}

func (c *Coordinator) initPlatform(nonce uint64, ensureDir bool) error {
	dir := coordReadersDirPath(c.storePath, nonce)
	if ensureDir {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	} else {
		st, err := os.Stat(dir)
		if err != nil {
			return err
		}
		if !st.IsDir() {
			return Error("pager: coordinator readers path is not a directory")
		}
	}
	alivePath := filepath.Join(dir, ".alive")
	openFlags := os.O_RDWR
	if ensureDir {
		openFlags |= os.O_CREATE
	}
	af, err := os.OpenFile(alivePath, openFlags, 0o644)
	if err != nil {
		return err
	}
	if err := unix.Flock(int(af.Fd()), unix.LOCK_SH|unix.LOCK_NB); err != nil {
		_ = af.Close()
		return err
	}
	if same, serr := sameCoordPathFile(af, alivePath); serr != nil || !same {
		_ = unix.Flock(int(af.Fd()), unix.LOCK_UN)
		_ = af.Close()
		if serr != nil {
			return serr
		}
		return Error("pager: coordinator readers sentinel unlinked")
	}
	if ensureDir {
		pf, perr := os.OpenFile(filepath.Join(dir, ".probe"), os.O_RDWR|os.O_CREATE, 0o644)
		if perr != nil {
			_ = unix.Flock(int(af.Fd()), unix.LOCK_UN)
			_ = af.Close()
			return perr
		}
		_ = pf.Close()
	}
	c.plat.readersDir = dir
	c.plat.aliveFile = af
	c.plat.slotFiles = nil
	return nil
}

func (c *Coordinator) closePlatform() {
	c.plat.slotMu.Lock()
	for i, f := range c.plat.slotFiles {
		if f != nil {
			_ = unix.Flock(int(f.Fd()), unix.LOCK_UN)
			_ = f.Close()
			c.plat.slotFiles[i] = nil
		}
	}
	af := c.plat.aliveFile
	c.plat.aliveFile = nil
	c.plat.slotMu.Unlock()
	if af != nil {
		_ = unix.Flock(int(af.Fd()), unix.LOCK_UN)
		_ = af.Close()
	}
}

func probeCoordPeerLiveness(storePath string, _ *os.File, hdr coordHeader) (bool, error) {
	dir := coordReadersDirPath(storePath, hdr.ReadersDirNonce)
	// Serialize concurrent ReadOnly liveness probes across processes via a
	// blocking exclusive flock on .probe (never locked by Coordinators) so two
	// ReadOnly openers never contend on .alive's non-blocking LOCK_EX check.
	if pf, perr := openStoreFileReadOnly(filepath.Join(dir, ".probe")); perr == nil {
		if lerr := unix.Flock(int(pf.Fd()), unix.LOCK_EX); lerr != nil {
			_ = pf.Close()
			return false, lerr
		}
		defer func() {
			_ = unix.Flock(int(pf.Fd()), unix.LOCK_UN)
			_ = pf.Close()
		}()
	} else if !errors.Is(perr, os.ErrNotExist) {
		return false, perr
	}

	alivePath := filepath.Join(dir, ".alive")
	af, err := openStoreFileReadOnly(alivePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	defer af.Close()

	if fErr := unix.Flock(int(af.Fd()), unix.LOCK_EX|unix.LOCK_NB); fErr != nil {
		if isCoordLockContended(fErr) {
			return true, nil
		}
		return false, fErr
	}
	_ = unix.Flock(int(af.Fd()), unix.LOCK_UN)
	return false, nil
}

func (c *Coordinator) slotFilePath(idx int) string {
	return filepath.Join(c.plat.readersDir, strconv.Itoa(idx))
}

func (c *Coordinator) openSlotFile(idx int) (*os.File, string, error) {
	p := c.slotFilePath(idx)
	f, err := os.OpenFile(p, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil && errors.Is(err, os.ErrNotExist) {
		if merr := os.MkdirAll(c.plat.readersDir, 0o755); merr != nil {
			return nil, "", merr
		}
		f, err = os.OpenFile(p, os.O_RDWR|os.O_CREATE, 0o644)
	}
	return f, p, err
}

func (c *Coordinator) tryLockOSSlot(idx int) (contended bool, err error) {
	f, p, err := c.openSlotFile(idx)
	if err != nil {
		return false, err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		if isCoordLockContended(err) {
			return true, nil
		}
		return false, err
	}
	if same, serr := sameCoordPathFile(f, p); serr != nil || !same {
		_ = unix.Flock(int(f.Fd()), unix.LOCK_UN)
		_ = f.Close()
		if serr != nil {
			return false, serr
		}
		return true, nil
	}
	c.plat.slotMu.Lock()
	if idx >= len(c.plat.slotFiles) {
		need := min(c.maxReaders, max(8, max(idx+1, len(c.plat.slotFiles)*2)))
		grown := make([]*os.File, need)
		copy(grown, c.plat.slotFiles)
		c.plat.slotFiles = grown
	}
	c.plat.slotFiles[idx] = f
	c.plat.slotMu.Unlock()
	return false, nil
}

func (c *Coordinator) unlockOSSlot(idx int) {
	var f *os.File
	c.plat.slotMu.Lock()
	if idx < len(c.plat.slotFiles) {
		f = c.plat.slotFiles[idx]
		c.plat.slotFiles[idx] = nil
	}
	c.plat.slotMu.Unlock()
	if f != nil {
		_ = unix.Flock(int(f.Fd()), unix.LOCK_UN)
		_ = f.Close()
	}
}

func (c *Coordinator) tryReapOSSlot(idx int, clearFn func()) bool {
	f, p, err := c.openSlotFile(idx)
	if err != nil {
		return false
	}
	defer f.Close()
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return false
	}
	defer func() { _ = unix.Flock(int(f.Fd()), unix.LOCK_UN) }()
	if same, serr := sameCoordPathFile(f, p); serr != nil || !same {
		return false
	}
	clearFn()
	return true
}
