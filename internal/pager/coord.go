package pager

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"os"
	"path/filepath"
	"runtime"
	"structs"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

// ErrReadersFull reports that all MaxReaders cross-process reader slots
// in <path>.lock are currently occupied (REQ-core-cross-process).
const ErrReadersFull Error = "pando: cross-process reader table full"

// ErrCoordinatorClosed reports an operation on a closed Coordinator.
const ErrCoordinatorClosed Error = "pager: coordinator closed"

const (
	coordMagicStr        = "pnd\x00lock"
	coordVersion         = 1
	coordHeaderSize      = 64
	coordSlotSize        = 32
	DefaultMaxReaders    = 4096
	MaxAllowedReaders    = 1 << 20
	DefaultRetryInterval = 50 * time.Millisecond
	coordInitialRetry    = 250 * time.Microsecond

	coordClosedBit int64 = 1 << 62

	// Exported <path>.lock wire-layout offsets verified at compile time below.
	CoordHeaderSize         = coordHeaderSize
	CoordSlotSize           = coordSlotSize
	CoordVersionOffset      = 8
	CoordMaxReadersOffset   = 12
	CoordShrinkSeqOffset    = 40
	CoordCommittedSeqOffset = 48
)

// CoordSlotOffset returns the byte offset of reader slot idx in <path>.lock.
func CoordSlotOffset(idx int) int64 {
	return int64(coordHeaderSize) + int64(idx)*int64(coordSlotSize)
}

// coordHeader is the 64-byte host-endian header at byte 0 of <path>.lock.
// All cross-process participants run on the same local host.
type coordHeader struct {
	_               structs.HostLayout
	Magic           [8]byte  // [0:8]   "pnd\x00lock"
	Version         uint32   // [8:12]  coordVersion (1)
	MaxReaders      uint32   // [12:16] slot count (>= 1)
	ReadersDirNonce uint64   // [16:24] non-zero CSPRNG nonce for BSD/macOS reader-slot directory
	StoreID         [16]byte // [24:40] matches file.Meta.StoreID
	ShrinkSeq       uint32   // [40:44] odd while writer truncates <path>, even otherwise (atomic)
	HighSlot        uint32   // [44:48] exclusive upper bound on ever-acquired reader slots (atomic, <= MaxReaders)
	CommittedSeq    uint64   // [48:56] latest durable Meta.Seq published for WaitCommit (atomic)
	Waiters         uint32   // [56:60] active WaitCommit waiter count (atomic)
	FutexSeq        uint32   // [60:64] 32-bit wake generation for Linux SYS_FUTEX (atomic)
}

// coordSlot is one 32-byte seqlocked reader entry at 64 + i*32 in <path>.lock.
type coordSlot struct {
	_    structs.HostLayout
	Gen  uint64 // [0:8]   odd while mutating, even when idle or published (atomic)
	Seq  uint64 // [8:16]  0 when free, pinned Meta.Seq (>= 1) when active (atomic)
	Root uint64 // [16:24] pinned Meta.Root when active (atomic)
	PID  uint64 // [24:32] holder PID for diagnostics (atomic)
}

const (
	_ uint = coordHeaderSize - uint(unsafe.Sizeof(coordHeader{}))
	_ uint = uint(unsafe.Sizeof(coordHeader{})) - coordHeaderSize
	_ uint = coordSlotSize - uint(unsafe.Sizeof(coordSlot{}))
	_ uint = uint(unsafe.Sizeof(coordSlot{})) - coordSlotSize
	_ uint = CoordVersionOffset - uint(unsafe.Offsetof(coordHeader{}.Version))
	_ uint = uint(unsafe.Offsetof(coordHeader{}.Version)) - CoordVersionOffset
	_ uint = CoordMaxReadersOffset - uint(unsafe.Offsetof(coordHeader{}.MaxReaders))
	_ uint = uint(unsafe.Offsetof(coordHeader{}.MaxReaders)) - CoordMaxReadersOffset
	_ uint = CoordShrinkSeqOffset - uint(unsafe.Offsetof(coordHeader{}.ShrinkSeq))
	_ uint = uint(unsafe.Offsetof(coordHeader{}.ShrinkSeq)) - CoordShrinkSeqOffset
	_ uint = CoordCommittedSeqOffset - uint(unsafe.Offsetof(coordHeader{}.CommittedSeq))
	_ uint = uint(unsafe.Offsetof(coordHeader{}.CommittedSeq)) - CoordCommittedSeqOffset
)

// CoordinatorOptions configures OpenCoordinator.
type CoordinatorOptions struct {
	MaxReaders    int
	RetryInterval time.Duration
	NoFullFsync   bool
}

// ReaderPin is one active cross-process reader's stabilized snapshot state.
type ReaderPin struct {
	Seq       uint64
	Root      node.UnitID
	PID       uint64
	Local     bool // true when held by this Coordinator handle
	Unsettled bool // true when an OS-locked slot's Gen seqlock did not settle within budget
}

type verifiedSlotCache struct {
	raw  [2][file.EncryptedSlotSize]byte
	meta file.Meta
	slot int
}

// Coordinator manages the <path>.lock sidecar for opt-in cross-process mode.
type Coordinator struct {
	storePath     string
	lockPath      string
	storeID       [file.StoreIDSize]byte
	maxReaders    int
	retryInterval time.Duration
	noFullFsync   bool
	pid           uint64

	// lockFile holds the shared mapping and serves writer-lock and
	// stale-reader reaper probes. readerFile is an independent open file
	// description so in-process reaper probes on lockFile conflict with
	// live reader-slot range locks held via readerFile.
	lockFile   *os.File
	readerFile *os.File
	m          []byte

	writerSem chan struct{}

	localMu      sync.Mutex
	localHeld    []uint64
	freeSlotHint atomic.Uint32

	// readSyncMu serializes this handle's local observedSeq, cache invalidation,
	// and liveFileSize refresh across concurrent cross-process readers without
	// inflating struct Pager in single-process mode. observedSeqAtomic and
	// observedShrinkSeq mirror the latest synchronized state for the steady-state
	// lock-free AcquireSharedSnap fast path.
	readSyncMu        sync.Mutex
	observedSeq       uint64
	observedSeqAtomic atomic.Uint64
	observedShrinkSeq atomic.Uint32
	verifiedSlots     atomic.Pointer[verifiedSlotCache]

	// Writer-confined cross-process state stored on Coordinator so single-process
	// Pager retains zero extra bytes.
	adoptedRaw  [2][file.EncryptedSlotSize]byte
	adoptedSlot int
	rplLoadEnts []rplEntry
	rplSeen     map[node.UnitID]bool

	// opState packs coordClosedBit with the in-flight operation count so
	// enterOp/exitOp/Close synchronize lock-free without WaitGroup races.
	opState   atomic.Int64
	closing   chan struct{}
	drained   chan struct{}
	drainOnce sync.Once
	closeOnce sync.Once

	plat coordPlatform
}

func coordFileSize(maxReaders int) int64 {
	return coordHeaderSize + int64(maxReaders)*coordSlotSize
}

func coordLockPath(storePath string) string {
	return storePath + ".lock"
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

func parseCoordHeader(raw []byte, fileSize int64) (coordHeader, bool) {
	if len(raw) < coordHeaderSize || fileSize < coordHeaderSize+coordSlotSize {
		return coordHeader{}, false
	}
	var hdr coordHeader
	copy(unsafe.Slice((*byte)(unsafe.Pointer(&hdr)), coordHeaderSize), raw[:coordHeaderSize])
	if string(hdr.Magic[:]) != coordMagicStr || hdr.Version != coordVersion {
		return coordHeader{}, false
	}
	if hdr.MaxReaders == 0 || hdr.MaxReaders > MaxAllowedReaders || hdr.ReadersDirNonce == 0 {
		return coordHeader{}, false
	}
	if fileSize != coordFileSize(int(hdr.MaxReaders)) {
		return coordHeader{}, false
	}
	return hdr, true
}

// validateCrossProcessCoordinatorOptions validates shared cross-process
// coordinator configuration across DB and Pager entry points.
func validateCrossProcessCoordinatorOptions(path string, anchored, hasCustomVFS bool, opts CoordinatorOptions) error {
	if anchored {
		return fmt.Errorf("pando: CrossProcess mode requires every-commit sync (Anchored must be false)")
	}
	if hasCustomVFS || path == "" {
		return fmt.Errorf("pando: CrossProcess mode requires an OS filesystem path")
	}
	if opts.MaxReaders < 0 || opts.MaxReaders > MaxAllowedReaders {
		return fmt.Errorf("pando: invalid MaxReaders %d", opts.MaxReaders)
	}
	if opts.RetryInterval < 0 {
		return fmt.Errorf("pando: invalid RetryInterval %v", opts.RetryInterval)
	}
	return nil
}

const errNoLiveCoordinatorPeer Error = "pager: no live coordinator peer"

func hasLiveCoordinator(storePath string) (bool, error) {
	lockPath := coordLockPath(storePath)
	for attempt := 0; attempt < 8; attempt++ {
		lf, err := openStoreFileReadOnly(lockPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return false, nil
			}
			if isPlatformTransientCoordOpenErr(err) {
				continue
			}
			return false, err
		}
		if err := trySharedLockCoordWriter(lf); err != nil {
			_ = lf.Close()
			if isCoordLockContended(err) {
				return true, nil
			}
			return false, err
		}
		same, serr := sameCoordPathFile(lf, lockPath)
		if serr != nil {
			_ = unlockCoordWriter(lf)
			_ = lf.Close()
			return false, serr
		}
		if !same {
			_ = unlockCoordWriter(lf)
			_ = lf.Close()
			continue
		}
		var hdr coordHeader
		if coordProbeNeedsHeader {
			st, serr := lf.Stat()
			if serr != nil {
				_ = unlockCoordWriter(lf)
				_ = lf.Close()
				return false, serr
			}
			var rawHdr [coordHeaderSize]byte
			if st.Size() >= coordHeaderSize {
				if _, rerr := lf.ReadAt(rawHdr[:], 0); rerr != nil && !errors.Is(rerr, io.EOF) {
					_ = unlockCoordWriter(lf)
					_ = lf.Close()
					return false, rerr
				}
			}
			var valid bool
			hdr, valid = parseCoordHeader(rawHdr[:], st.Size())
			if !valid {
				_ = unlockCoordWriter(lf)
				_ = lf.Close()
				return false, nil
			}
		}
		active, perr := probeCoordPeerLiveness(storePath, lf, hdr)
		_ = unlockCoordWriter(lf)
		_ = lf.Close()
		return active, perr
	}
	return true, nil
}

// OpenCoordinator attaches to an existing valid <storePath>.lock sidecar or
// initializes / atomically replaces a missing, corrupt, or stale sidecar under
// the exclusive writer lock (REQ-core-cross-process). currentStoreSeq re-reads
// the store's durable Meta.Seq when reconciling or validating CommittedSeq.
func OpenCoordinator(
	storePath string,
	storeID [file.StoreIDSize]byte,
	opts CoordinatorOptions,
	currentStoreSeq func() (uint64, error),
) (*Coordinator, error) {
	return openCoordinator(storePath, storeID, opts, currentStoreSeq, false)
}

func normalizeCoordinatorOptions(storePath string, storeID [file.StoreIDSize]byte, opts *CoordinatorOptions) error {
	if err := validateCrossProcessCoordinatorOptions(storePath, false, false, *opts); err != nil {
		return err
	}
	if opts.MaxReaders == 0 {
		opts.MaxReaders = DefaultMaxReaders
	}
	if opts.RetryInterval == 0 {
		opts.RetryInterval = DefaultRetryInterval
	}
	if storeID == ([file.StoreIDSize]byte{}) {
		return fmt.Errorf("pager: coordinator requires non-zero StoreID")
	}
	return nil
}

func openCoordinator(
	storePath string,
	storeID [file.StoreIDSize]byte,
	opts CoordinatorOptions,
	currentStoreSeq func() (uint64, error),
	requirePeer bool,
) (*Coordinator, error) {
	if err := normalizeCoordinatorOptions(storePath, storeID, &opts); err != nil {
		return nil, err
	}

	lockPath := coordLockPath(storePath)
	var lastErr error

	for attempt := 0; attempt < 32; attempt++ {
		if !requirePeer {
			// 1. Fast lock-free attach when a valid sidecar already matches StoreID
			// and its CommittedSeq equals durable Meta.Seq.
			if c, ok, err := tryFastAttachCoordinator(storePath, lockPath, storeID, opts, currentStoreSeq); err != nil {
				return nil, err
			} else if ok {
				return c, nil
			}
		}

		// 2. Slow path: open (or seed when !requirePeer) lockPath, acquire its
		// exclusive writer lock, verify descriptor-to-path inode identity, and
		// either attach to a live peer / valid sidecar or replace a stale one.
		var (
			lf  *os.File
			err error
		)
		if requirePeer {
			lf, err = openStoreFile(lockPath, false)
			if errors.Is(err, os.ErrNotExist) {
				return nil, errNoLiveCoordinatorPeer
			}
		} else {
			lf, _, err = openOrSeedLockFile(lockPath)
		}
		if err != nil {
			if isPlatformTransientCoordOpenErr(err) {
				lastErr = err
				time.Sleep(time.Millisecond)
				continue
			}
			return nil, err
		}
		lastErr = nil
		if err := lockCoordWriterBlocking(lf, opts.RetryInterval); err != nil {
			_ = lf.Close()
			return nil, err
		}
		same, serr := sameCoordPathFile(lf, lockPath)
		if serr != nil {
			_ = unlockCoordWriter(lf)
			_ = lf.Close()
			return nil, serr
		}
		if !same {
			// Another opener replaced lockPath while we waited; retry against the new inode.
			_ = unlockCoordWriter(lf)
			_ = lf.Close()
			continue
		}

		st, err := lf.Stat()
		if err != nil {
			_ = unlockCoordWriter(lf)
			_ = lf.Close()
			return nil, err
		}
		var rawHdr [coordHeaderSize]byte
		if st.Size() >= coordHeaderSize {
			if _, rerr := lf.ReadAt(rawHdr[:], 0); rerr != nil && !errors.Is(rerr, io.EOF) {
				_ = unlockCoordWriter(lf)
				_ = lf.Close()
				return nil, rerr
			}
		}
		hdr, valid := parseCoordHeader(rawHdr[:], st.Size())
		if requirePeer {
			if !valid || hdr.StoreID != storeID {
				_ = unlockCoordWriter(lf)
				_ = lf.Close()
				return nil, errNoLiveCoordinatorPeer
			}
			peerAlive, perr := probeCoordPeerLiveness(storePath, lf, hdr)
			if perr != nil {
				_ = unlockCoordWriter(lf)
				_ = lf.Close()
				return nil, perr
			}
			if !peerAlive {
				_ = unlockCoordWriter(lf)
				_ = lf.Close()
				return nil, errNoLiveCoordinatorPeer
			}
		}
		if valid && hdr.StoreID == storeID {
			m, merr := mmapCoordRW(lf.Fd(), st.Size())
			if merr != nil {
				_ = unlockCoordWriter(lf)
				_ = lf.Close()
				return nil, merr
			}
			liveHdr := (*coordHeader)(unsafe.Pointer(&m[0]))
			// Atomic load of CommittedSeq BEFORE reading durable Meta.Seq so a
			// concurrent PublishCommit can never cause torn or inverted reads.
			cseq := atomic.LoadUint64(&liveHdr.CommittedSeq)
			dseq, derr := currentStoreSeq()
			if derr != nil {
				_ = munmapCoord(m)
				_ = unlockCoordWriter(lf)
				_ = lf.Close()
				return nil, derr
			}
			if cseq <= dseq {
				c, aerr := finishAttachLocked(storePath, lockPath, storeID, opts, lf, m, int(hdr.MaxReaders), hdr.ReadersDirNonce, dseq)
				_ = unlockCoordWriter(lf)
				if aerr != nil {
					_ = lf.Close()
					return nil, aerr
				}
				return c, nil
			}
			_ = munmapCoord(m)
			if requirePeer {
				_ = unlockCoordWriter(lf)
				_ = lf.Close()
				return nil, errNoLiveCoordinatorPeer
			}
		}

		dseq, err := currentStoreSeq()
		if err != nil {
			_ = unlockCoordWriter(lf)
			_ = lf.Close()
			return nil, err
		}

		if st.Size() == 0 {
			c, ierr := initEmptyLockFileLocked(storePath, lockPath, lf, storeID, opts, dseq)
			_ = unlockCoordWriter(lf)
			if ierr != nil {
				_ = lf.Close()
				return nil, ierr
			}
			return c, nil
		}

		// Stale, corrupt, StoreID mismatch, or CommittedSeq > dseq with no active
		// writer (we hold the exclusive writer lock): build and install a fresh sidecar.
		var oldNonce uint64
		if st.Size() >= coordHeaderSize && string(rawHdr[0:8]) == coordMagicStr {
			oldNonce = binary.NativeEndian.Uint64(rawHdr[16:24])
		}
		if err := buildAndReplaceSidecar(storePath, lockPath, storeID, opts, dseq, oldNonce); err != nil {
			_ = unlockCoordWriter(lf)
			_ = lf.Close()
			return nil, err
		}
		_ = unlockCoordWriter(lf)
		_ = lf.Close()
	}
	if lastErr != nil {
		return nil, fmt.Errorf("pager: coordinator open %s exceeded contention retries: %w", lockPath, lastErr)
	}
	return nil, fmt.Errorf("pager: coordinator open %s exceeded contention retries", lockPath)
}

func tryFastAttachCoordinator(
	storePath, lockPath string,
	storeID [file.StoreIDSize]byte,
	opts CoordinatorOptions,
	currentStoreSeq func() (uint64, error),
) (*Coordinator, bool, error) {
	lf, err := openStoreFile(lockPath, false)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || isPlatformTransientCoordOpenErr(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	st, err := lf.Stat()
	if err != nil {
		_ = lf.Close()
		return nil, false, nil
	}
	var rawHdr [coordHeaderSize]byte
	if _, err := lf.ReadAt(rawHdr[:], 0); err != nil {
		_ = lf.Close()
		return nil, false, nil
	}
	hdr, valid := parseCoordHeader(rawHdr[:], st.Size())
	if !valid || hdr.StoreID != storeID {
		_ = lf.Close()
		return nil, false, nil
	}
	m, err := mmapCoordRW(lf.Fd(), st.Size())
	if err != nil {
		_ = lf.Close()
		return nil, false, err
	}
	liveHdr := (*coordHeader)(unsafe.Pointer(&m[0]))
	cseq := atomic.LoadUint64(&liveHdr.CommittedSeq)
	dseq, err := currentStoreSeq()
	if err != nil {
		_ = munmapCoord(m)
		_ = lf.Close()
		return nil, false, err
	}
	if cseq != dseq {
		_ = munmapCoord(m)
		_ = lf.Close()
		return nil, false, nil
	}
	same, err := sameCoordPathFile(lf, lockPath)
	if err != nil || !same {
		_ = munmapCoord(m)
		_ = lf.Close()
		return nil, false, nil
	}
	rf, err := openStoreFile(lockPath, false)
	if err != nil {
		_ = munmapCoord(m)
		_ = lf.Close()
		return nil, false, nil
	}
	if sameRF, rerr := sameCoordFiles(lf, rf); rerr != nil || !sameRF {
		_ = rf.Close()
		_ = munmapCoord(m)
		_ = lf.Close()
		return nil, false, nil
	}
	c := newCoordinatorStruct(storePath, lockPath, storeID, opts, lf, rf, m, int(hdr.MaxReaders))
	if err := c.initPlatform(hdr.ReadersDirNonce, false); err != nil {
		_ = rf.Close()
		_ = munmapCoord(m)
		_ = lf.Close()
		return nil, false, nil
	}
	c.reapOnAttach()
	return c, true, nil
}

func finishAttachLocked(
	storePath, lockPath string,
	storeID [file.StoreIDSize]byte,
	opts CoordinatorOptions,
	lf *os.File,
	m []byte,
	maxReaders int,
	nonce uint64,
	dseq uint64,
) (*Coordinator, error) {
	rf, err := openStoreFile(lockPath, false)
	if err != nil {
		_ = munmapCoord(m)
		return nil, err
	}
	if sameRF, rerr := sameCoordFiles(lf, rf); rerr != nil || !sameRF {
		_ = rf.Close()
		_ = munmapCoord(m)
		if rerr != nil {
			return nil, rerr
		}
		return nil, fmt.Errorf("pager: coordinator lockfile replaced under lock")
	}
	c := newCoordinatorStruct(storePath, lockPath, storeID, opts, lf, rf, m, maxReaders)
	if err := c.initPlatform(nonce, true); err != nil {
		_ = rf.Close()
		_ = munmapCoord(m)
		return nil, err
	}
	c.healShrinkSeqLocked()
	c.reapOnAttach()
	c.PublishCommit(dseq)
	return c, nil
}

func newCoordinatorStruct(
	storePath, lockPath string,
	storeID [file.StoreIDSize]byte,
	opts CoordinatorOptions,
	lf, rf *os.File,
	m []byte,
	maxReaders int,
) *Coordinator {
	sem := make(chan struct{}, 1)
	sem <- struct{}{}
	return &Coordinator{
		storePath:     storePath,
		lockPath:      lockPath,
		storeID:       storeID,
		maxReaders:    maxReaders,
		retryInterval: opts.RetryInterval,
		noFullFsync:   opts.NoFullFsync,
		pid:           uint64(os.Getpid()),
		lockFile:      lf,
		readerFile:    rf,
		m:             m,
		writerSem:     sem,
		localHeld:     make([]uint64, (maxReaders+63)/64),
		closing:       make(chan struct{}),
		drained:       make(chan struct{}),
	}
}

func openOrSeedLockFile(lockPath string) (*os.File, bool, error) {
	for attempt := 0; attempt < 8; attempt++ {
		f, err := openStoreFile(lockPath, false)
		if err == nil {
			return f, false, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return nil, false, classSpace(err)
		}
		sf, cerr := openStoreFile(lockPath, true)
		if cerr == nil {
			return sf, true, nil
		}
		if !isAlreadyExists(cerr) && !isPlatformTransientCoordOpenErr(cerr) {
			return nil, false, classSpace(cerr)
		}
	}
	f, err := openStoreFile(lockPath, false)
	return f, false, err
}

func newCoordNonce() (uint64, error) {
	var nonceBytes [8]byte
	if _, err := rand.Read(nonceBytes[:]); err != nil {
		return 0, fmt.Errorf("pager: coordinator nonce: %w", err)
	}
	nonce := binary.LittleEndian.Uint64(nonceBytes[:])
	if nonce == 0 {
		nonce = 1
	}
	return nonce, nil
}

func initEmptyLockFileLocked(
	storePath, lockPath string,
	lf *os.File,
	storeID [file.StoreIDSize]byte,
	opts CoordinatorOptions,
	dseq uint64,
) (*Coordinator, error) {
	nonce, err := newCoordNonce()
	if err != nil {
		return nil, err
	}
	sz := coordFileSize(opts.MaxReaders)
	if err := classSpace(lf.Truncate(sz)); err != nil {
		return nil, err
	}
	if err := prepareCoordPlatformSidecar(storePath, nonce); err != nil {
		return nil, classSpace(err)
	}
	var hdr coordHeader
	copy(hdr.Magic[:], coordMagicStr)
	hdr.Version = coordVersion
	hdr.MaxReaders = uint32(opts.MaxReaders)
	hdr.ReadersDirNonce = nonce
	hdr.StoreID = storeID
	hdr.CommittedSeq = dseq

	hdrBytes := unsafe.Slice((*byte)(unsafe.Pointer(&hdr)), coordHeaderSize)
	// Write header body before Magic so concurrent lock-free probes never
	// observe Magic alongside uninitialized header fields.
	if _, err := lf.WriteAt(hdrBytes[8:], 8); err != nil {
		return nil, classSpace(err)
	}
	if err := classSpace(syncCoordFile(lf, opts.NoFullFsync)); err != nil {
		return nil, err
	}
	if _, err := lf.WriteAt(hdrBytes[:8], 0); err != nil {
		return nil, classSpace(err)
	}
	if err := classSpace(syncCoordFile(lf, opts.NoFullFsync)); err != nil {
		return nil, err
	}
	m, err := mmapCoordRW(lf.Fd(), sz)
	if err != nil {
		return nil, err
	}
	return finishAttachLocked(storePath, lockPath, storeID, opts, lf, m, opts.MaxReaders, nonce, dseq)
}

func buildAndReplaceSidecar(
	storePath, lockPath string,
	storeID [file.StoreIDSize]byte,
	opts CoordinatorOptions,
	dseq uint64,
	oldNonce uint64,
) error {
	nonce, err := newCoordNonce()
	if err != nil {
		return err
	}

	tmpPath, err := tempName(lockPath)
	if err != nil {
		return err
	}
	tf, err := openStoreFile(tmpPath, true)
	if err != nil {
		return classSpace(err)
	}
	cleanupTmp := true
	defer func() {
		if tf != nil {
			_ = tf.Close()
		}
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	sz := coordFileSize(opts.MaxReaders)
	if err := classSpace(tf.Truncate(sz)); err != nil {
		return err
	}
	var hdr coordHeader
	copy(hdr.Magic[:], coordMagicStr)
	hdr.Version = coordVersion
	hdr.MaxReaders = uint32(opts.MaxReaders)
	hdr.ReadersDirNonce = nonce
	hdr.StoreID = storeID
	hdr.CommittedSeq = dseq

	hdrBytes := unsafe.Slice((*byte)(unsafe.Pointer(&hdr)), coordHeaderSize)
	if _, err := tf.WriteAt(hdrBytes, 0); err != nil {
		return classSpace(err)
	}
	if err := prepareCoordPlatformSidecar(storePath, nonce); err != nil {
		return classSpace(err)
	}
	if err := classSpace(syncCoordFile(tf, opts.NoFullFsync)); err != nil {
		return err
	}
	if err := tf.Close(); err != nil {
		tf = nil
		return err
	}
	tf = nil

	if err := replaceCoordFile(tmpPath, lockPath, opts.NoFullFsync); err != nil {
		return classSpace(err)
	}
	cleanupTmp = false
	if oldNonce != 0 && oldNonce != nonce {
		cleanupOldPlatformSidecar(storePath, oldNonce)
	}
	return nil
}

func coordNextBackoff(cur, ceiling time.Duration) time.Duration {
	if ceiling <= 0 {
		ceiling = DefaultRetryInterval
	}
	if cur <= 0 {
		return min(coordInitialRetry, ceiling)
	}
	return min(cur*2, ceiling)
}

func lockCoordWriterBlocking(f *os.File, retry time.Duration) error {
	if err := tryLockCoordWriter(f); err == nil {
		return nil
	} else if !isCoordLockContended(err) {
		return fmt.Errorf("pager: lock coordinator %s: %w", f.Name(), err)
	}
	delay := coordNextBackoff(0, retry)
	t := time.NewTimer(delay)
	defer t.Stop()
	for range t.C {
		if err := tryLockCoordWriter(f); err == nil {
			return nil
		} else if !isCoordLockContended(err) {
			return fmt.Errorf("pager: lock coordinator %s: %w", f.Name(), err)
		}
		delay = coordNextBackoff(delay, retry)
		t.Reset(delay)
	}
	return ErrCoordinatorClosed
}

func (c *Coordinator) header() *coordHeader {
	return (*coordHeader)(unsafe.Pointer(&c.m[0]))
}

func (c *Coordinator) slot(idx int) *coordSlot {
	off := coordHeaderSize + idx*coordSlotSize
	return (*coordSlot)(unsafe.Pointer(&c.m[off]))
}

func (c *Coordinator) enterOp() bool {
	for {
		s := c.opState.Load()
		if s&coordClosedBit != 0 {
			return false
		}
		if c.opState.CompareAndSwap(s, s+1) {
			return true
		}
	}
}

func (c *Coordinator) exitOp() {
	if c.opState.Add(-1) == coordClosedBit {
		close(c.drained)
	}
}

func (c *Coordinator) isClosed() bool {
	return c.opState.Load()&coordClosedBit != 0
}

func (c *Coordinator) healShrinkSeqLocked() {
	hdr := c.header()
	if cur := atomic.LoadUint32(&hdr.ShrinkSeq); cur&1 != 0 {
		atomic.StoreUint32(&hdr.ShrinkSeq, cur+1)
	}
}

func (c *Coordinator) slotScanLimit() int {
	h := atomic.LoadUint32(&c.header().HighSlot)
	if h > uint32(c.maxReaders) {
		return c.maxReaders
	}
	return int(h)
}

func (c *Coordinator) raiseHighSlot(need uint32) {
	hdr := c.header()
	maxR := uint32(c.maxReaders)
	if need > maxR {
		need = maxR
	}
	for {
		cur := atomic.LoadUint32(&hdr.HighSlot)
		if cur >= need && cur <= maxR {
			return
		}
		target := need
		if cur <= maxR && cur > target {
			target = cur
		}
		if atomic.CompareAndSwapUint32(&hdr.HighSlot, cur, target) {
			return
		}
	}
}

// reapOnAttach normalizes an existing sidecar's HighSlot bound and scans all
// MaxReaders slots in memory once on attach so any dirty or locked slots above
// an untrusted on-disk HighSlot are either reaped or covered by HighSlot.
func (c *Coordinator) reapOnAttach() {
	hdr := c.header()
	maxR := uint32(c.maxReaders)
	for {
		cur := atomic.LoadUint32(&hdr.HighSlot)
		if cur <= maxR || atomic.CompareAndSwapUint32(&hdr.HighSlot, cur, maxR) {
			break
		}
	}
	for idx := 0; idx < c.maxReaders; idx++ {
		sl := c.slot(idx)
		if atomic.LoadUint64(&sl.Seq) == 0 && atomic.LoadUint64(&sl.Gen)&1 == 0 {
			continue
		}
		if !c.tryReapSingleSlot(idx) {
			c.raiseHighSlot(uint32(idx + 1))
		}
	}
}

// Drain wakes any parked WaitCommit callers, waits for active coordinator
// operations and held writer grants to drain, clears any locally held reader
// slots, and unmaps <path>.lock while keeping the coordinator's liveness lock
// held until Close releases the underlying file descriptors.
func (c *Coordinator) Drain() error {
	var retErr error
	c.drainOnce.Do(func() {
		close(c.closing)
		for {
			s := c.opState.Load()
			if c.opState.CompareAndSwap(s, s|coordClosedBit) {
				if s == 0 {
					close(c.drained)
				}
				break
			}
		}
		// c.m remains mapped until <-c.drained completes; bump FutexSeq and
		// wake parked futex waiters so all in-flight WaitCommit calls exit.
		hdr := c.header()
		atomic.AddUint32(&hdr.FutexSeq, 1)
		c.wakeFutex(&hdr.FutexSeq)
		<-c.drained

		c.localMu.Lock()
		var leaked []int
		for w, bitsWord := range c.localHeld {
			if bitsWord == 0 {
				continue
			}
			c.localHeld[w] = 0
			for ; bitsWord != 0; bitsWord &= bitsWord - 1 {
				if idx := (w << 6) + bits.TrailingZeros64(bitsWord); idx < c.maxReaders {
					leaked = append(leaked, idx)
				}
			}
		}
		c.localMu.Unlock()
		for _, idx := range leaked {
			c.writeSlot(idx, 0, 0, 0)
			c.unlockOSSlot(idx)
		}

		if err := munmapCoord(c.m); err != nil {
			retErr = errors.Join(retErr, err)
		}
		c.m = nil
	})
	return retErr
}

// Close drains active coordinator operations (if not already drained),
// releases platform liveness locks, and closes <path>.lock's descriptors.
func (c *Coordinator) Close() error {
	var retErr error
	if err := c.Drain(); err != nil {
		retErr = errors.Join(retErr, err)
	}
	c.closeOnce.Do(func() {
		c.closePlatform()
		if c.readerFile != nil {
			if err := c.readerFile.Close(); err != nil {
				retErr = errors.Join(retErr, err)
			}
		}
		if c.lockFile != nil {
			if err := c.lockFile.Close(); err != nil {
				retErr = errors.Join(retErr, err)
			}
		}
	})
	return retErr
}

// AcquireWriter acquires both the in-process writer semaphore and the
// cross-process exclusive writer lock on <path>.lock, polling every
// RetryInterval when contended and honoring ctx and closeCh cancellation.
// The returned release closure holds an active operation reference until
// invoked so Close waits for the writer grant to finish before unmapping.
func (c *Coordinator) AcquireWriter(ctx context.Context, closeCh <-chan struct{}) (func(), error) {
	if err := c.AcquireWriterDirect(ctx, closeCh); err != nil {
		return nil, err
	}
	return c.makeWriterRelease(), nil
}

// AcquireWriterDirect acquires both the in-process writer semaphore and the
// cross-process exclusive writer lock on <path>.lock without allocating a
// release closure. Callers must pair a nil-error return with a single call to
// ReleaseWriter.
func (c *Coordinator) AcquireWriterDirect(ctx context.Context, closeCh <-chan struct{}) error {
	if !c.enterOp() {
		return ErrCoordinatorClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}

	select {
	case <-c.writerSem:
	default:
		select {
		case <-c.writerSem:
		case <-ctx.Done():
			c.exitOp()
			return ctx.Err()
		case <-closeCh:
			c.exitOp()
			return ErrCoordinatorClosed
		case <-c.closing:
			c.exitOp()
			return ErrCoordinatorClosed
		}
	}

	if err := tryLockCoordWriter(c.lockFile); err == nil {
		c.healShrinkSeqLocked()
		return nil
	} else if !isCoordLockContended(err) {
		c.writerSem <- struct{}{}
		c.exitOp()
		return fmt.Errorf("pager: acquire writer lock: %w", err)
	}

	delay := coordNextBackoff(0, c.retryInterval)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			if err := tryLockCoordWriter(c.lockFile); err == nil {
				c.healShrinkSeqLocked()
				return nil
			} else if !isCoordLockContended(err) {
				c.writerSem <- struct{}{}
				c.exitOp()
				return fmt.Errorf("pager: acquire writer lock: %w", err)
			}
			delay = coordNextBackoff(delay, c.retryInterval)
			timer.Reset(delay)
		case <-ctx.Done():
			c.writerSem <- struct{}{}
			c.exitOp()
			return ctx.Err()
		case <-closeCh:
			c.writerSem <- struct{}{}
			c.exitOp()
			return ErrCoordinatorClosed
		case <-c.closing:
			c.writerSem <- struct{}{}
			c.exitOp()
			return ErrCoordinatorClosed
		}
	}
}

// ReleaseWriter releases the writer grant acquired by AcquireWriterDirect.
func (c *Coordinator) ReleaseWriter() {
	c.healShrinkSeqLocked()
	_ = unlockCoordWriter(c.lockFile)
	c.writerSem <- struct{}{}
	c.exitOp()
}

func (c *Coordinator) makeWriterRelease() func() {
	var once sync.Once
	return func() {
		once.Do(c.ReleaseWriter)
	}
}

func (c *Coordinator) claimLocalSlotInRange(from, limit int) int {
	if from >= limit {
		return -1
	}
	c.localMu.Lock()
	defer c.localMu.Unlock()
	w := from >> 6
	avail := ^c.localHeld[w] & (^uint64(0) << uint(from&63))
	for {
		if avail != 0 {
			idx := (w << 6) + bits.TrailingZeros64(avail)
			if idx >= limit {
				return -1
			}
			c.localHeld[w] |= uint64(1) << uint(idx&63)
			return idx
		}
		w++
		if (w << 6) >= limit {
			return -1
		}
		avail = ^c.localHeld[w]
	}
}

func (c *Coordinator) lowerFreeSlotHint(cand uint32) {
	for {
		cur := c.freeSlotHint.Load()
		if cur <= cand || c.freeSlotHint.CompareAndSwap(cur, cand) {
			return
		}
	}
}

func (c *Coordinator) releaseLocalSlot(idx int) {
	w, mask := idx>>6, uint64(1)<<(idx&63)
	c.localMu.Lock()
	c.localHeld[w] &^= mask
	c.localMu.Unlock()
}

func (c *Coordinator) isLocalSlotHeld(idx int) bool {
	w, mask := idx>>6, uint64(1)<<(idx&63)
	c.localMu.Lock()
	held := c.localHeld[w]&mask != 0
	c.localMu.Unlock()
	return held
}

func (c *Coordinator) writeSlot(idx int, seq, root, pid uint64) {
	sl := c.slot(idx)
	g := atomic.LoadUint64(&sl.Gen)
	odd := (g &^ 1) + 1
	atomic.StoreUint64(&sl.Gen, odd)
	atomic.StoreUint64(&sl.Root, root)
	atomic.StoreUint64(&sl.PID, pid)
	atomic.StoreUint64(&sl.Seq, seq)
	atomic.StoreUint64(&sl.Gen, odd+1)
}

// AcquireReaderSlot claims the lowest available OS-locked reader slot,
// returning ErrReadersFull when all MaxReaders slots are held by active readers.
func (c *Coordinator) AcquireReaderSlot() (int, error) {
	if !c.enterOp() {
		return -1, ErrCoordinatorClosed
	}
	defer c.exitOp()

	hint := int(c.freeSlotHint.Load())
	if hint >= c.maxReaders {
		hint = 0
	}
	ranges := [2][2]int{{hint, c.maxReaders}, {0, hint}}
	for pass, r := range ranges {
		for cur := r[0]; cur < r[1]; {
			idx := c.claimLocalSlotInRange(cur, r[1])
			if idx < 0 {
				break
			}
			contended, err := c.tryLockOSSlot(idx)
			if err != nil {
				c.releaseLocalSlot(idx)
				return -1, fmt.Errorf("pager: lock reader slot %d: %w", idx, err)
			}
			if contended {
				c.releaseLocalSlot(idx)
				cur = idx + 1
				continue
			}
			nextHint := uint32(idx + 1)
			if pass == 0 {
				for {
					prev := c.freeSlotHint.Load()
					if prev < uint32(hint) || prev >= nextHint || c.freeSlotHint.CompareAndSwap(prev, nextHint) {
						break
					}
				}
			} else {
				c.freeSlotHint.Store(nextHint)
			}
			c.raiseHighSlot(uint32(idx + 1))
			if sl := c.slot(idx); !(atomic.LoadUint64(&sl.Gen)&1 == 0 &&
				atomic.LoadUint64(&sl.Seq) == 0 &&
				atomic.LoadUint64(&sl.Root) == 0 &&
				atomic.LoadUint64(&sl.PID) == 0) {
				c.writeSlot(idx, 0, 0, 0)
			}
			return idx, nil
		}
	}
	return -1, ErrReadersFull
}

// PublishReaderSlot records the reader's stabilized (Seq, Root, PID) in its
// already-acquired slot.
func (c *Coordinator) PublishReaderSlot(slotIdx int, seq uint64, root node.UnitID) {
	if !c.enterOp() {
		return
	}
	defer c.exitOp()
	c.writeSlot(slotIdx, seq, uint64(root), c.pid)
}

// ReleaseReaderSlot clears the reader slot and releases its OS and local locks.
func (c *Coordinator) ReleaseReaderSlot(slotIdx int) {
	if !c.enterOp() {
		return
	}
	defer c.exitOp()
	c.writeSlot(slotIdx, 0, 0, 0)
	c.unlockOSSlot(slotIdx)
	c.releaseLocalSlot(slotIdx)
	c.lowerFreeSlotHint(uint32(slotIdx))
}

// tryReapSingleSlot probes a non-locally-held slot via c.lockFile (a distinct
// open file description from c.readerFile); if the exclusive OS lock succeeds,
// the prior holder process has exited and the slot is zeroed.
func (c *Coordinator) tryReapSingleSlot(idx int) bool {
	if c.isLocalSlotHeld(idx) {
		return false
	}
	return c.tryReapOSSlot(idx, func() {
		c.writeSlot(idx, 0, 0, 0)
	})
}

// ReapStaleReaders scans non-zero or mid-transition reader slots up to HighSlot
// and clears any whose OS lock was released by kernel process teardown.
func (c *Coordinator) ReapStaleReaders() int {
	if !c.enterOp() {
		return 0
	}
	defer c.exitOp()
	reaped := 0
	limit := c.slotScanLimit()
	for idx := 0; idx < limit; idx++ {
		sl := c.slot(idx)
		if atomic.LoadUint64(&sl.Seq) == 0 && atomic.LoadUint64(&sl.Gen)&1 == 0 {
			continue
		}
		if c.tryReapSingleSlot(idx) {
			reaped++
		}
	}
	return reaped
}

// ActiveReaders appends every active reader's stabilized (Seq, Root, PID) to
// dst, reaping any reader that crashed mid-update or left a dead non-zero slot
// behind before blocking reclamation.
func (c *Coordinator) ActiveReaders(dst []ReaderPin, reapLaggingBefore uint64) []ReaderPin {
	if !c.enterOp() {
		return dst
	}
	defer c.exitOp()

	limit := c.slotScanLimit()
	for idx := 0; idx < limit; idx++ {
		sl := c.slot(idx)
		settled := false
		for spin := 0; spin < 24; spin++ {
			g1 := atomic.LoadUint64(&sl.Gen)
			if g1&1 != 0 {
				if spin >= 4 && c.tryReapSingleSlot(idx) {
					settled = true
					break
				}
				if c.isClosed() {
					return dst
				}
				if spin >= 16 {
					time.Sleep(50 * time.Microsecond)
				} else {
					runtime.Gosched()
				}
				continue
			}
			seq := atomic.LoadUint64(&sl.Seq)
			if seq == 0 {
				if atomic.LoadUint64(&sl.Gen) == g1 {
					settled = true
					break
				}
				if spin >= 16 {
					time.Sleep(50 * time.Microsecond)
				}
				continue
			}
			root := atomic.LoadUint64(&sl.Root)
			pid := atomic.LoadUint64(&sl.PID)
			if atomic.LoadUint64(&sl.Gen) != g1 {
				if spin >= 16 {
					time.Sleep(50 * time.Microsecond)
				}
				continue
			}
			local := c.isLocalSlotHeld(idx)
			if !local && reapLaggingBefore > 0 && seq != reapLaggingBefore && c.tryReapSingleSlot(idx) {
				settled = true
				break
			}
			dst = append(dst, ReaderPin{
				Seq:   seq,
				Root:  node.UnitID(root),
				PID:   pid,
				Local: local,
			})
			settled = true
			break
		}
		if !settled && !c.tryReapSingleSlot(idx) {
			dst = append(dst, ReaderPin{
				Seq:       1,
				Root:      0,
				PID:       atomic.LoadUint64(&sl.PID),
				Local:     c.isLocalSlotHeld(idx),
				Unsettled: true,
			})
		}
	}
	return dst
}

// BeginShrink marks the ShrinkSeq seqlock odd while the writer truncates the
// store file (caller holds the exclusive writer lock).
func (c *Coordinator) BeginShrink() {
	if !c.enterOp() {
		return
	}
	defer c.exitOp()
	hdr := c.header()
	s := atomic.LoadUint32(&hdr.ShrinkSeq)
	atomic.StoreUint32(&hdr.ShrinkSeq, (s&^1)+1)
}

// EndShrink marks the ShrinkSeq seqlock even after truncation completes.
func (c *Coordinator) EndShrink() {
	if !c.enterOp() {
		return
	}
	defer c.exitOp()
	c.healShrinkSeqLocked()
}

// ShrinkSeq loads the current ShrinkSeq seqlock generation from <path>.lock,
// returning an odd value (1) when the Coordinator is closed so lock-free
// callers never treat a closed Coordinator as shrink-stable.
func (c *Coordinator) ShrinkSeq() uint32 {
	if !c.enterOp() {
		return 1
	}
	defer c.exitOp()
	return atomic.LoadUint32(&c.header().ShrinkSeq)
}

// ReadStabilizedSize brackets statSize with the ShrinkSeq seqlock, healing an
// odd ShrinkSeq left behind if a previous writer process crashed mid-shrink.
func (c *Coordinator) ReadStabilizedSize(statSize func() (int64, error)) (int64, error) {
	sz, _, err := c.readStabilizedSizeWithSeq(statSize)
	return sz, err
}

func (c *Coordinator) readStabilizedSizeWithSeq(statSize func() (int64, error)) (int64, uint32, error) {
	if !c.enterOp() {
		return 0, 0, ErrCoordinatorClosed
	}
	defer c.exitOp()

	hdr := c.header()
	for spin := 0; ; spin++ {
		if c.isClosed() {
			return 0, 0, ErrCoordinatorClosed
		}
		s1 := atomic.LoadUint32(&hdr.ShrinkSeq)
		if s1&1 == 0 {
			sz, err := statSize()
			if err != nil {
				return 0, 0, err
			}
			if atomic.LoadUint32(&hdr.ShrinkSeq) == s1 {
				return sz, s1, nil
			}
		}
		if spin >= 8 {
			select {
			case <-c.writerSem:
				if err := tryLockCoordWriter(c.lockFile); err == nil {
					c.healShrinkSeqLocked()
					s1 := atomic.LoadUint32(&hdr.ShrinkSeq)
					sz, serr := statSize()
					_ = unlockCoordWriter(c.lockFile)
					c.writerSem <- struct{}{}
					return sz, s1, serr
				}
				c.writerSem <- struct{}{}
			default:
			}
			time.Sleep(100 * time.Microsecond)
			continue
		}
		runtime.Gosched()
	}
}

// CommittedSeq loads the latest published commit sequence from <path>.lock.
func (c *Coordinator) CommittedSeq() uint64 {
	if !c.enterOp() {
		return 0
	}
	defer c.exitOp()
	return atomic.LoadUint64(&c.header().CommittedSeq)
}

// Waiters reports the active WaitCommit waiter count recorded in <path>.lock.
func (c *Coordinator) Waiters() uint32 {
	if !c.enterOp() {
		return 0
	}
	defer c.exitOp()
	return atomic.LoadUint32(&c.header().Waiters)
}

// WakeWaiters wakes any parked WaitCommit callers without advancing
// CommittedSeq (used when a local handle latches ErrFaulted).
func (c *Coordinator) WakeWaiters() {
	if !c.enterOp() {
		return
	}
	defer c.exitOp()
	hdr := c.header()
	atomic.AddUint32(&hdr.FutexSeq, 1)
	if atomic.LoadUint32(&hdr.Waiters) > 0 {
		c.wakeFutex(&hdr.FutexSeq)
	}
}

// PublishCommit monotonically advances CommittedSeq to at least seq and wakes
// any WaitCommit waiters via Dekker-ordered Waiters inspection.
func (c *Coordinator) PublishCommit(seq uint64) {
	if !c.enterOp() {
		return
	}
	defer c.exitOp()
	hdr := c.header()
	advanced := false
	for {
		cur := atomic.LoadUint64(&hdr.CommittedSeq)
		if seq <= cur {
			break
		}
		if atomic.CompareAndSwapUint64(&hdr.CommittedSeq, cur, seq) {
			advanced = true
			break
		}
	}
	if !advanced {
		return
	}
	// Full atomic RMW barrier between storing CommittedSeq and loading Waiters.
	atomic.AddUint32(&hdr.FutexSeq, 1)
	if atomic.LoadUint32(&hdr.Waiters) > 0 {
		c.wakeFutex(&hdr.FutexSeq)
	}
}

func decWaitersChecked(addr *uint32) {
	for {
		w := atomic.LoadUint32(addr)
		if w == 0 || atomic.CompareAndSwapUint32(addr, w, w-1) {
			return
		}
	}
}

// WaitCommit returns immediately when CommittedSeq > afterSeq (or checkDiskSeq
// observes a newer durable Meta.Seq), or parks until a commit advances past
// afterSeq, checkAbort returns a non-nil error (e.g. ErrFaulted), ctx cancels,
// or closeCh / Coordinator.Close fires.
func (c *Coordinator) WaitCommit(
	ctx context.Context,
	closeCh <-chan struct{},
	afterSeq uint64,
	checkAbort func() error,
	checkDiskSeq func() (uint64, error),
) (uint64, error) {
	if !c.enterOp() {
		return 0, ErrCoordinatorClosed
	}
	defer c.exitOp()
	if ctx == nil {
		ctx = context.Background()
	}

	if checkAbort != nil {
		if err := checkAbort(); err != nil {
			return 0, err
		}
	}
	hdr := c.header()
	if cur := atomic.LoadUint64(&hdr.CommittedSeq); cur > afterSeq {
		return cur, nil
	}
	if checkDiskSeq != nil {
		if dseq, err := checkDiskSeq(); err != nil {
			return 0, err
		} else if dseq > afterSeq {
			c.PublishCommit(dseq)
			return dseq, nil
		}
	}

	select {
	case <-closeCh:
		return 0, ErrCoordinatorClosed
	case <-c.closing:
		return 0, ErrCoordinatorClosed
	case <-ctx.Done():
		if checkAbort != nil {
			if err := checkAbort(); err != nil {
				return 0, err
			}
		}
		return 0, ctx.Err()
	default:
	}

	// Register in Waiters BEFORE re-checking CommittedSeq and checkAbort
	// (Dekker order paired with PublishCommit / WakeWaiters bumping FutexSeq).
	atomic.AddUint32(&hdr.Waiters, 1)
	defer decWaitersChecked(&hdr.Waiters)

	if cur := atomic.LoadUint64(&hdr.CommittedSeq); cur > afterSeq {
		return cur, nil
	}
	if checkAbort != nil {
		if err := checkAbort(); err != nil {
			return 0, err
		}
	}

	return c.waitCommitLoop(ctx, closeCh, afterSeq, checkAbort, checkDiskSeq)
}

func (c *Coordinator) waitCommitPoll(
	ctx context.Context,
	closeCh <-chan struct{},
	afterSeq uint64,
	checkAbort func() error,
	checkDiskSeq func() (uint64, error),
) (uint64, error) {
	hdr := c.header()
	delay := 250 * time.Microsecond
	const maxDelay = 5 * time.Millisecond
	timer := time.NewTimer(delay)
	defer timer.Stop()

	ticks := 0
	for {
		fseq := atomic.LoadUint32(&hdr.FutexSeq)
		if cur := atomic.LoadUint64(&hdr.CommittedSeq); cur > afterSeq {
			return cur, nil
		}
		if checkAbort != nil {
			if err := checkAbort(); err != nil {
				return 0, err
			}
		}
		select {
		case <-closeCh:
			return 0, ErrCoordinatorClosed
		case <-c.closing:
			return 0, ErrCoordinatorClosed
		case <-ctx.Done():
			if checkAbort != nil {
				if err := checkAbort(); err != nil {
					return 0, err
				}
			}
			return 0, ctx.Err()
		case <-timer.C:
		}
		if cur := atomic.LoadUint64(&hdr.CommittedSeq); cur > afterSeq {
			return cur, nil
		}
		if checkAbort != nil {
			if err := checkAbort(); err != nil {
				return 0, err
			}
		}
		ticks++
		if checkDiskSeq != nil && (ticks%8 == 0 || atomic.LoadUint32(&hdr.FutexSeq) != fseq) {
			if dseq, err := checkDiskSeq(); err != nil {
				return 0, err
			} else if dseq > afterSeq {
				c.PublishCommit(dseq)
				return dseq, nil
			}
		}
		if delay < maxDelay {
			delay = min(delay*2, maxDelay)
		}
		timer.Reset(delay)
	}
}
