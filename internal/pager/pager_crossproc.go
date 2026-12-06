package pager

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

func validateCrossProcessOptions(path string, opt Options) error {
	_, isOS := opt.VFS.(*osVFS)
	return validateCrossProcessCoordinatorOptions(path, opt.Anchored, opt.VFS != nil && !isOS, *opt.CrossProcess)
}

func minPhysicalStoreBytes(frontierBytes int64) int64 {
	if WindowsShrinkGate {
		const winGran = 64 << 10
		return (frontierBytes + winGran - 1) &^ (winGran - 1)
	}
	return frontierBytes
}

func classifyMetaErr(a, b []byte, err error) error {
	if errors.Is(err, file.ErrInvalidKey) {
		return err
	}
	if errors.Is(err, file.ErrTamperedMeta) {
		return fmt.Errorf("%w: %w", node.ErrDigest, err)
	}
	if errors.Is(err, file.ErrMetaStructure) {
		return fmt.Errorf("%w: %w", node.ErrStructure, err)
	}
	// No slot verifies under the current version. If a slot classifies as
	// another version (magic + version fields alone), refuse by name rather
	// than misdiagnosing the file as torn (REQ-format-version-gate).
	magic := false
	for _, slot := range [][]byte{a, b} {
		if ver := file.ClassifyMeta(slot); ver != 0 && ver != file.FormatVersion {
			return fmt.Errorf("pager: unrecognized format version %d", ver)
		}
		if file.HasMagic(slot) {
			magic = true
		}
	}
	kind := node.ErrStructure
	if magic {
		kind = node.ErrDigest
	}
	return fmt.Errorf("%w: %w", kind, err)
}

func validateRecoveredMeta(m file.Meta) error {
	if m.UnitSize != UnitSize {
		return fmt.Errorf("%w: file's unit size %d, want %d", node.ErrStructure, m.UnitSize, UnitSize)
	}
	if m.Seq == 0 {
		return fmt.Errorf("%w: meta slot carries zero commit sequence", node.ErrStructure)
	}
	if m.HighWater < uint64(metaUnits) {
		return fmt.Errorf("%w: meta slot highWater %d below meta region %d", node.ErrStructure, m.HighWater, metaUnits)
	}
	return nil
}

func (p *Pager) writeBackAdoptedSlot(a, b []byte, slot int) error {
	slotLen := file.SlotEncodedSize(p.cipher)
	adopted, off := a[:slotLen], int64(0)
	if slot == 1 {
		adopted, off = b[:slotLen], file.SlotBOffset
	}
	if err := p.pwrite(adopted, off); err != nil {
		return fmt.Errorf("pager: adopted slot write-back: %w", err)
	}
	if err := p.sync(); err != nil {
		return fmt.Errorf("pager: adopted slot barrier: %w", err)
	}
	return nil
}

func (p *Pager) ensureAdoptedSynced() error {
	if p.adoptedSynced || p.coord == nil {
		return nil
	}
	if err := p.writeBackAdoptedSlot(p.coord.adoptedRaw[0][:], p.coord.adoptedRaw[1][:], p.coord.adoptedSlot); err != nil {
		return p.setFault(err)
	}
	p.adoptedSynced = true
	return nil
}

func loadMappedSlotAtomic(dst *[file.EncryptedSlotSize]byte, src []byte) {
	const words = file.EncryptedSlotSize / 8
	for i := 0; i < words; i++ {
		w := atomic.LoadUint64((*uint64)(unsafe.Pointer(&src[i*8])))
		binary.NativeEndian.PutUint64(dst[i*8:], w)
	}
}

func (p *Pager) readSlotsFast(a, b *[file.EncryptedSlotSize]byte) error {
	const minMappedBytes = file.SlotBOffset + file.EncryptedSlotSize
	// On Windows (WindowsShrinkGate == true), (*osVFS).Truncate temporarily
	// unmaps all views [0, prev) back to PAGE_NOACCESS placeholders under
	// p.shrinkMu, so reading p.m without ShrinkRLock (e.g. from WaitCommit or
	// pre-ShrinkRLock stabilizeReaderMeta) could fault; fall back to Pread.
	if _, isOS := p.f.(*osVFS); !WindowsShrinkGate && isOS && len(p.m) >= minMappedBytes && p.liveFileSize.Load() >= metaBytes {
		base := uintptr(unsafe.Pointer(&p.m[0]))
		if base&7 == 0 {
			loadMappedSlotAtomic(a, p.m[:file.EncryptedSlotSize])
			loadMappedSlotAtomic(b, p.m[file.SlotBOffset:file.SlotBOffset+file.EncryptedSlotSize])
			return nil
		}
	}
	return p.preadSlotsRaw(a, b)
}

func (p *Pager) preadSlotsRaw(a, b *[file.EncryptedSlotSize]byte) error {
	if osv, ok := p.f.(*osVFS); ok {
		nA, err := osv.Pread(a[:], 0)
		clear(a[nA:])
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		nB, err := osv.Pread(b[:], file.SlotBOffset)
		clear(b[nB:])
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		return nil
	}
	return p.preadSlotsFallback(a, b)
}

func (p *Pager) preadSlotsFallback(a, b *[file.EncryptedSlotSize]byte) error {
	var tmpA, tmpB [file.EncryptedSlotSize]byte
	pr, ok := p.f.(preadVFS)
	if !ok {
		if err := p.readAt(tmpA[:], 0); err != nil {
			return err
		}
		if err := p.readAt(tmpB[:], file.SlotBOffset); err != nil {
			return err
		}
		*a, *b = tmpA, tmpB
		return nil
	}
	nA, err := pr.Pread(tmpA[:], 0)
	clear(tmpA[nA:])
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	nB, err := pr.Pread(tmpB[:], file.SlotBOffset)
	clear(tmpB[nB:])
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	*a, *b = tmpA, tmpB
	return nil
}

type slotReadScratch struct {
	a, b, a2, b2 [file.EncryptedSlotSize]byte
}

func plainSlotClean(slot []byte) bool {
	return len(slot) >= file.SlotSize &&
		le.Uint32(slot[60:64]) == 0 &&
		le.Uint64(slot[64:72])&^(file.FlagChecksums|file.FlagLeakPending) == 0
}

func (p *Pager) decodeDiskSlots(slotA, slotB, key []byte, useKey bool) (file.Meta, int, *file.Cipher, error) {
	if !useKey && p.cipher == nil {
		envA := file.SlotEnvelopeValid(slotA)
		envB := file.SlotEnvelopeValid(slotB)
		okA := envA && plainSlotClean(slotA)
		okB := envB && plainSlotClean(slotB)
		if (okA || okB) && okA == envA && okB == envB &&
			!(okA && okB && [file.StoreIDSize]byte(slotA[72:88]) != [file.StoreIDSize]byte(slotB[72:88])) {
			m, s, err := file.Recover(slotA, slotB)
			if err == nil {
				return m, s, nil, nil
			}
		}
	}
	return p.decodeDiskSlotsSlow(slotA, slotB, key, useKey)
}

func (p *Pager) decodeDiskSlotsSlow(slotA, slotB, key []byte, useKey bool) (file.Meta, int, *file.Cipher, error) {
	var cpA, cpB [file.EncryptedSlotSize]byte
	copy(cpA[:], slotA)
	copy(cpB[:], slotB)
	if useKey {
		return file.RecoverStore(cpA[:], cpB[:], key)
	}
	m, s, err := file.RecoverWithCipher(cpA[:], cpB[:], p.cipher)
	return m, s, p.cipher, err
}

// readSlotsStable reads Slot A and Slot B from <path> and decodes them,
// retrying on transient cross-read tears (both when neither slot verifies and
// when only one slot verifies while the sibling is non-zero, so a concurrent
// writer tearing the newer slot across two Pread calls can never cause recovery
// to return the older superseded slot). When rawOut is non-nil, the stabilized
// raw Slot A and Slot B envelopes are copied into rawOut[0] and rawOut[1].
func (p *Pager) readSlotsStable(
	key []byte,
	useKey bool,
	rawOut *[2][file.EncryptedSlotSize]byte,
) (file.Meta, int, *file.Cipher, error) {
	var sc slotReadScratch
	if err := p.preadSlotsRaw(&sc.a, &sc.b); err != nil {
		return file.Meta{}, 0, nil, err
	}
	for attempt := 0; attempt < 32; attempt++ {
		m, slot, c, err := p.decodeDiskSlots(sc.a[:], sc.b[:], key, useKey)
		if err == nil {
			if verr := validateRecoveredMeta(m); verr != nil {
				return file.Meta{}, 0, nil, verr
			}
			bothValid := file.SlotEnvelopeValid(sc.a[:]) && file.SlotEnvelopeValid(sc.b[:])
			untouchedSlotB := slot == 0 && m.Seq == 1 && sc.b == ([file.EncryptedSlotSize]byte{})
			if !bothValid && !untouchedSlotB {
				if rerr := p.preadSlotsRaw(&sc.a2, &sc.b2); rerr != nil {
					return file.Meta{}, 0, nil, rerr
				}
				if sc.a != sc.a2 || sc.b != sc.b2 {
					sc.a, sc.b = sc.a2, sc.b2
					continue
				}
			}
			if rawOut != nil {
				rawOut[0], rawOut[1] = sc.a, sc.b
			}
			return m, slot, c, nil
		}
		if rerr := p.preadSlotsRaw(&sc.a2, &sc.b2); rerr != nil {
			return file.Meta{}, 0, nil, rerr
		}
		if sc.a == sc.a2 && sc.b == sc.b2 {
			return file.Meta{}, 0, nil, classifyMetaErr(sc.a[:], sc.b[:], err)
		}
		sc.a, sc.b = sc.a2, sc.b2
	}
	_, _, _, err := p.decodeDiskSlots(sc.a[:], sc.b[:], key, useKey)
	return file.Meta{}, 0, nil, classifyMetaErr(sc.a[:], sc.b[:], err)
}

func (p *Pager) readSlotsInitialShared(key []byte) (file.Meta, int, *file.Cipher, error) {
	return p.readSlotsStable(key, true, nil)
}

func (p *Pager) readDiskSlotsWithCipher(rawOut *[2][file.EncryptedSlotSize]byte) (file.Meta, int, error) {
	m, slot, _, err := p.readSlotsStable(nil, false, rawOut)
	if err != nil {
		return file.Meta{}, 0, err
	}
	if p.storeID != ([file.StoreIDSize]byte{}) && m.StoreID != p.storeID {
		return file.Meta{}, 0, fmt.Errorf("%w: store identity changed underneath open handle", node.ErrStructure)
	}
	return m, slot, nil
}

// ReadDurableSeq re-reads the store's durable Meta.Seq directly from <path>,
// failing immediately with ErrFaulted if this handle latched a barrier fault.
func (p *Pager) ReadDurableSeq() (uint64, error) {
	if err := p.Faulted(); err != nil {
		return 0, err
	}
	if p.coord != nil {
		var raw [2][file.EncryptedSlotSize]byte
		if err := p.readSlotsFast(&raw[0], &raw[1]); err == nil {
			if vc := p.coord.verifiedSlots.Load(); vc != nil && vc.raw == raw {
				return vc.meta.Seq, nil
			}
		}
	}
	var raw [2][file.EncryptedSlotSize]byte
	m, slot, err := p.readDiskSlotsWithCipher(&raw)
	if err != nil {
		return 0, err
	}
	if p.coord != nil {
		p.coord.storeVerifiedSlots(&raw, m, slot)
	}
	return m.Seq, nil
}

func (c *Coordinator) storeVerifiedSlots(raw *[2][file.EncryptedSlotSize]byte, m file.Meta, slot int) {
	if cur := c.verifiedSlots.Load(); cur != nil && cur.raw == *raw {
		return
	}
	c.verifiedSlots.Store(&verifiedSlotCache{
		raw:  *raw,
		meta: m,
		slot: slot,
	})
}

func (p *Pager) readReaderSlotsWithCipher(coord *Coordinator, rawOut *[2][file.EncryptedSlotSize]byte) (file.Meta, int, error) {
	if err := p.readSlotsFast(&rawOut[0], &rawOut[1]); err == nil {
		if vc := coord.verifiedSlots.Load(); vc != nil && vc.raw == *rawOut {
			return vc.meta, vc.slot, nil
		}
	}
	m, slot, err := p.readDiskSlotsWithCipher(rawOut)
	if err != nil {
		return file.Meta{}, 0, err
	}
	coord.storeVerifiedSlots(rawOut, m, slot)
	return m, slot, nil
}

func (p *Pager) stabilizeReaderMeta(coord *Coordinator, slotIdx int, rawOut *[2][file.EncryptedSlotSize]byte) (file.Meta, int, error) {
	// Publish conservative floor sentinel (Seq=1, Root=0) BEFORE reading m1 so
	// no concurrent writer can reclaim m1's pages or shrink below m1's frontier
	// before m1 is published, while MaintStates/SweepLeaked treats Root=0 as an
	// empty registry without walking any unverified page ID.
	coord.PublishReaderSlot(slotIdx, 1, 0)
	var raw1, raw2 [2][file.EncryptedSlotSize]byte
	m1, slot1, err := p.readReaderSlotsWithCipher(coord, &raw1)
	if err != nil {
		return file.Meta{}, 0, err
	}
	for {
		coord.PublishReaderSlot(slotIdx, m1.Seq, node.UnitID(m1.Root))
		if err := p.readSlotsFast(&raw2[0], &raw2[1]); err == nil && raw2 == raw1 {
			if rawOut != nil {
				*rawOut = raw1
			}
			return m1, slot1, nil
		}
		m2, slot2, err := p.readReaderSlotsWithCipher(coord, &raw2)
		if err != nil {
			return file.Meta{}, 0, err
		}
		if m2 == m1 {
			if rawOut != nil {
				*rawOut = raw2
			}
			return m1, slot1, nil
		}
		raw1 = raw2
		m1, slot1 = m2, slot2
	}
}

func (p *Pager) refreshMappedSize(coord *Coordinator, minBytes int64) (int64, uint32, error) {
	sz, sseq, err := coord.readStabilizedSizeWithSeq(func() (int64, error) {
		cur, serr := p.f.Size()
		if serr != nil {
			return 0, serr
		}
		if mv, ok := p.f.(mappedGrowthVFS); ok && cur > 0 {
			if merr := mv.EnsureMapped(min(cur, p.maxSize)); merr != nil {
				return 0, merr
			}
		}
		return cur, nil
	})
	if err != nil {
		return 0, 0, err
	}
	if sz < minBytes {
		return 0, 0, fmt.Errorf("%w: store file truncated (%d B) below committed frontier (%d B)", node.ErrStructure, sz, minBytes)
	}
	return sz, sseq, nil
}

func (p *Pager) syncWriterFileSize(m file.Meta, adopted bool) error {
	sz, err := p.f.Size()
	if err != nil {
		return err
	}
	frontierBytes := int64(m.HighWater) * UnitSize
	if sz < frontierBytes {
		return fmt.Errorf("%w: store file truncated (%d B) below committed frontier (%d B)", node.ErrStructure, sz, frontierBytes)
	}
	if mv, ok := p.f.(mappedGrowthVFS); ok && sz > 0 {
		if merr := mv.EnsureMapped(min(sz, p.maxSize)); merr != nil {
			return merr
		}
	}
	p.fileSize = sz
	p.liveFileSize.Store(sz)
	if p.coord != nil {
		if sz > minPhysicalStoreBytes(frontierBytes) {
			p.pendingShrink = frontierBytes
			if adopted || p.pendingShrinkSeq == 0 {
				p.pendingShrinkSeq = m.Seq
			}
		} else {
			p.pendingShrink, p.pendingShrinkSeq = 0, 0
		}
		if adopted {
			p.pendingReleased = 0
		}
	}
	return nil
}

func openCrossProcessOS(path string, opt Options) (*Pager, error) {
	const (
		uncoordinatedLockGrace = 25 * time.Millisecond
		coordinatedLockGrace   = 5 * time.Second
	)
	var uncoordDeadline, coordDeadline time.Time
	uncoordWait := 50 * time.Microsecond
	coordWait := 200 * time.Microsecond

	for {
		live, err := hasLiveCoordinator(path)
		if err != nil {
			return nil, fmt.Errorf("pager: probe coordinator lock: %w", err)
		}
		if !live {
			// No live Coordinator holds <path>.lock: acquire an exclusive
			// store lock first so any open single-process writer or ReadOnly
			// reader is excluded before creating or touching <path>.lock.
			osv, oerr := openOSVFSOpts(path, osOpenOptions{
				shared:      false,
				noFullFsync: opt.NoFullFsync,
			}, osHooks{})
			if errors.Is(oerr, ErrLocked) {
				if live2, cerr := hasLiveCoordinator(path); cerr != nil {
					return nil, fmt.Errorf("pager: probe coordinator lock: %w", cerr)
				} else if live2 {
					uncoordDeadline = time.Time{}
					uncoordWait = 50 * time.Microsecond
					continue
				}
				now := time.Now()
				if uncoordDeadline.IsZero() {
					uncoordDeadline = now.Add(uncoordinatedLockGrace)
				} else if !now.Before(uncoordDeadline) {
					return nil, ErrLocked
				}
				time.Sleep(uncoordWait)
				uncoordWait = min(uncoordWait*5, 18*time.Millisecond)
				continue
			}
			if oerr != nil {
				return nil, oerr
			}
			size, serr := osv.Size()
			if serr != nil {
				_ = osv.Close()
				return nil, serr
			}
			p := newBasePager(osv, size, opt)
			if err := p.openCrossProcess(path, *opt.CrossProcess, opt.EncryptionKey, false, osv.downgradeToSharedLock); err != nil {
				if p.m != nil {
					_ = osv.Unmap(p.m)
					p.m = nil
				}
				_ = osv.Close()
				if p.coord != nil {
					_ = p.coord.Close()
					p.coord = nil
				}
				return nil, err
			}
			return p, nil
		}

		uncoordDeadline = time.Time{}
		uncoordWait = 50 * time.Microsecond

		// At least one live Coordinator peer holds <path>.lock: acquire a
		// shared store lock and attach under requirePeer=true so we succeed
		// only if a live peer still holds <path>.lock across our attach.
		osv, oerr := openOSVFSOpts(path, osOpenOptions{
			shared:      true,
			noFullFsync: opt.NoFullFsync,
		}, osHooks{})
		if errors.Is(oerr, ErrLocked) {
			// A first CrossProcess opener or creator still holds LOCK_EX
			// between establishing Coordinator liveness and downgrading
			// <path> to LOCK_SH; retry while a Coordinator remains live.
			now := time.Now()
			if coordDeadline.IsZero() {
				coordDeadline = now.Add(coordinatedLockGrace)
			} else if !now.Before(coordDeadline) {
				return nil, ErrLocked
			}
			time.Sleep(coordWait)
			coordWait = min(coordWait*2, 5*time.Millisecond)
			continue
		}
		if oerr != nil {
			return nil, oerr
		}
		size, serr := osv.Size()
		if serr != nil {
			_ = osv.Close()
			return nil, serr
		}
		p := newBasePager(osv, size, opt)
		err = p.openCrossProcess(path, *opt.CrossProcess, opt.EncryptionKey, true, nil)
		if errors.Is(err, errNoLiveCoordinatorPeer) {
			_ = osv.Close()
			now := time.Now()
			if coordDeadline.IsZero() {
				coordDeadline = now.Add(coordinatedLockGrace)
			} else if !now.Before(coordDeadline) {
				return nil, ErrLocked
			}
			continue
		}
		if err != nil {
			if p.m != nil {
				_ = osv.Unmap(p.m)
				p.m = nil
			}
			_ = osv.Close()
			if p.coord != nil {
				_ = p.coord.Close()
				p.coord = nil
			}
			return nil, err
		}
		return p, nil
	}
}

func (p *Pager) installCrossProcess(path string, osv *osVFS, copts CoordinatorOptions) error {
	// osv holds an exclusive lock on the temporary file across renameToPath so
	// neither SingleProcess, ReadOnly, nor CrossProcess openers can acquire
	// <path> before AttachCoordinator establishes Coordinator liveness on
	// <path>.lock; downgradeToSharedLock then atomically admits CrossProcess
	// peers once the parent directory entry is durable.
	if err := osv.renameToPath(); err != nil {
		return err
	}
	if err := p.AttachCoordinator(path, copts); err != nil {
		return err
	}
	if err := osv.syncInstalledDir(); err != nil {
		return err
	}
	return osv.downgradeToSharedLock()
}

func (p *Pager) openCrossProcess(path string, copts CoordinatorOptions, key []byte, requirePeer bool, onCoordLive func() error) error {
	m0, _, c, err := p.readSlotsInitialShared(key)
	if err != nil {
		return err
	}
	p.cipher = c
	if c != nil {
		p.plainCache = newPlainCache()
		p.checksums = false
		p.forceSlab = true
	} else {
		p.checksums = m0.Flags&file.FlagChecksums != 0
	}
	p.meta = m0
	p.storeID = m0.StoreID

	coord, err := openCoordinator(path, m0.StoreID, copts, p.ReadDurableSeq, requirePeer)
	if err != nil {
		return err
	}
	p.coord = coord
	if onCoordLive != nil {
		if err := onCoordLive(); err != nil {
			return err
		}
	}

	// Hold either a reader slot or, when all MaxReaders slots are occupied by
	// live readers, the exclusive writer lock while stabilizing Meta, mapping
	// <path>, and loading the RPL chain so no concurrent writer can reclaim
	// RPL segments mid-open.
	var (
		raw  [2][file.EncryptedSlotSize]byte
		m    file.Meta
		slot int
	)
	slotIdx, serr := coord.AcquireReaderSlot()
	if serr == nil {
		defer coord.ReleaseReaderSlot(slotIdx)
		m, slot, err = p.stabilizeReaderMeta(coord, slotIdx, &raw)
		if err != nil {
			return err
		}
	} else if errors.Is(serr, ErrReadersFull) {
		if werr := coord.AcquireWriterDirect(context.Background(), nil); werr != nil {
			return werr
		}
		defer coord.ReleaseWriter()
		m, slot, err = p.readDiskSlotsWithCipher(&raw)
		if err != nil {
			return err
		}
		coord.storeVerifiedSlots(&raw, m, slot)
	} else {
		return serr
	}

	if m.HighWater > uint64(p.maxSize/UnitSize) {
		return fmt.Errorf("%w: the recovered frontier of %d pages exceeds MaxSize %d", ErrMaxSize, m.HighWater, p.maxSize)
	}
	if p.m, err = p.f.Map(p.maxSize); err != nil {
		return err
	}
	sz, sseq, err := p.refreshMappedSize(coord, int64(m.HighWater)*UnitSize)
	if err != nil {
		return err
	}

	p.fileSize = sz
	p.liveFileSize.Store(sz)
	p.meta = m
	p.lastSlot = slot
	p.highWater = node.UnitID(m.HighWater)
	p.presizeVerified(p.highWater)
	p.frozen = p.highWater
	p.anchor = m.Seq
	p.anchorMeta = m
	p.adoptedSynced = false
	coord.adoptedRaw = raw
	coord.adoptedSlot = slot
	if frontierBytes := int64(m.HighWater) * UnitSize; sz > minPhysicalStoreBytes(frontierBytes) {
		p.pendingShrink = frontierBytes
		p.pendingShrinkSeq = m.Seq
	}

	p.applyOpenHints()
	p.loadRPL()
	p.listedUnits.Store(p.sumListed())

	coord.observedSeq = m.Seq
	coord.observedSeqAtomic.Store(m.Seq)
	coord.observedShrinkSeq.Store(sseq)
	return nil
}

// AttachCoordinator opens and binds <path>.lock to a freshly created and
// installed Pager (REQ-core-create, REQ-core-cross-process).
func (p *Pager) AttachCoordinator(path string, copts CoordinatorOptions) error {
	coord, err := OpenCoordinator(path, p.storeID, copts, p.ReadDurableSeq)
	if err != nil {
		return err
	}
	coord.observedSeq = p.meta.Seq
	coord.observedSeqAtomic.Store(p.meta.Seq)
	coord.observedShrinkSeq.Store(coord.ShrinkSeq())
	p.coord = coord
	return nil
}

// Coordinator returns the Pager's cross-process Coordinator, or nil in
// single-process mode.
func (p *Pager) Coordinator() *Coordinator { return p.coord }

// AcquireSharedSnap stabilizes the store's committed Meta into already-held
// reader slot slotIdx, refreshes liveFileSize (and Windows placeholder views)
// under the ShrinkSeq seqlock, clears verification and plaintext caches when
// Meta.Seq advances past this handle's prior observedSeq, and returns a pinned
// *Snap over the persistent mapping without remapping.
func (p *Pager) AcquireSharedSnap(slotIdx, hint int, committed *atomic.Pointer[Snap]) (*Snap, int, error) {
	m, _, err := p.stabilizeReaderMeta(p.coord, slotIdx, nil)
	if err != nil {
		return nil, 0, err
	}
	if m.HighWater > uint64(p.maxSize/UnitSize) {
		return nil, 0, fmt.Errorf("%w: committed frontier (%d pages) exceeds MaxSize %d", ErrMaxSize, m.HighWater, p.maxSize)
	}

	frontierBytes := int64(m.HighWater) * UnitSize
	if committed != nil && m.Seq == p.coord.observedSeqAtomic.Load() {
		if sseq := p.coord.ShrinkSeq(); sseq&1 == 0 && sseq == p.coord.observedShrinkSeq.Load() &&
			frontierBytes <= p.liveFileSize.Load() {
			if sn := committed.Load(); sn != nil && sn.meta.Seq == m.Seq {
				stripe := sn.AcquireHint(hint)
				if committed.Load() == sn && m.Seq == p.coord.observedSeqAtomic.Load() {
					return sn, stripe, nil
				}
				sn.Release(stripe)
			}
		}
	}

	p.coord.readSyncMu.Lock()
	defer p.coord.readSyncMu.Unlock()

	sz, sseq, err := p.refreshMappedSize(p.coord, frontierBytes)
	if err != nil {
		return nil, 0, err
	}
	p.liveFileSize.Store(sz)
	p.coord.observedShrinkSeq.Store(sseq)

	if m.Seq > p.coord.observedSeq {
		p.pageVerified.clearAll()
		p.runVerified.clearAll()
		p.presizeVerified(node.UnitID(m.HighWater))
		p.ClearPlainCache()
		p.coord.observedSeq = m.Seq
	}

	p.lockSnaps()
	defer p.snapsMu.Unlock()

	for _, sn := range p.snaps {
		if sn.meta.Seq == m.Seq {
			stripe := sn.AcquireHint(hint)
			if m.Seq == p.coord.observedSeq {
				if committed != nil {
					committed.Store(sn)
				}
				p.coord.observedSeqAtomic.Store(p.coord.observedSeq)
			}
			return sn, stripe, nil
		}
	}

	s := p.newSnapForMeta(m)
	stripe := s.AcquireHint(hint)
	if m.Seq >= p.coord.observedSeq {
		p.snaps = append(p.snaps, s)
		if committed != nil {
			committed.Store(s)
		}
		p.coord.observedSeqAtomic.Store(p.coord.observedSeq)
		return s, stripe, nil
	}

	idx, _ := slices.BinarySearchFunc(p.snaps, m.Seq, func(sn *Snap, target uint64) int {
		return cmp.Compare(sn.meta.Seq, target)
	})
	p.snaps = slices.Insert(p.snaps, idx, s)
	return s, stripe, nil
}

// SyncFromDiskForWrite synchronizes Pager write state with <path> while the
// caller holds <path>.lock's exclusive writer lock (REQ-core-cross-process):
// adopting any newer peer commit, recording any un-synced adopted meta slot for
// pre-commit write-back and barrier in Commit/Checkpoint (REQ-format-adopted-meta),
// reloading the RPL, resetting local allocSeqs/caches/packed state, and
// refreshing fileSize.
func (p *Pager) SyncFromDiskForWrite(committed *atomic.Pointer[Snap]) (adopted bool, err error) {
	var raw [2][file.EncryptedSlotSize]byte
	m, slot, err := p.readDiskSlotsWithCipher(&raw)
	if err != nil {
		return false, err
	}
	if m.Seq < p.meta.Seq {
		return false, fmt.Errorf("%w: store commit sequence regressed (%d -> %d)", node.ErrStructure, p.meta.Seq, m.Seq)
	}
	if m.HighWater > uint64(p.maxSize/UnitSize) {
		return false, fmt.Errorf("%w: adopted frontier (%d pages) exceeds MaxSize %d", ErrMaxSize, m.HighWater, p.maxSize)
	}

	if m.Seq == p.meta.Seq {
		p.coord.storeVerifiedSlots(&raw, m, slot)
		if !p.adoptedSynced {
			p.coord.adoptedRaw = raw
			p.coord.adoptedSlot = slot
		}
		if err := p.syncWriterFileSize(m, false); err != nil {
			return false, err
		}
		p.evalAllocTracking()
		return false, nil
	}

	// Record the peer's newest slot for pre-commit write-back and barrier in
	// ensureAdoptedSynced so read-only or aborted batches pay zero barriers
	// while any committing batch barriers the fallback slot before touching
	// the file (REQ-format-adopted-meta).
	p.coord.storeVerifiedSlots(&raw, m, slot)
	p.adoptedSynced = false
	p.coord.adoptedRaw = raw
	p.coord.adoptedSlot = slot

	if err := p.syncWriterFileSize(m, true); err != nil {
		return false, err
	}
	p.meta = m
	p.lastSlot = slot
	p.anchor = m.Seq
	p.anchorMeta = m
	p.highWater = node.UnitID(m.HighWater)
	p.frozen = p.highWater

	p.resetTransientPoolState()
	clear(p.allocSeqs)
	p.trackAllocs = false
	p.packed = p.packed[:0]
	p.packedStable = p.packedStable[:0]
	p.circuitExcl = nil
	p.step = stepPlacement{}
	p.releaseArmed = false
	p.gateValid = false
	p.hasPendingRPL = false
	p.pendingRPL = rplUpdate{}

	p.coord.readSyncMu.Lock()
	if m.Seq > p.coord.observedSeq {
		p.pageVerified.clearAll()
		p.runVerified.clearAll()
		p.presizeVerified(p.highWater)
		p.ClearPlainCache()
		p.coord.observedSeq = m.Seq
	}
	p.coord.readSyncMu.Unlock()

	p.loadRPL()
	p.listedUnits.Store(p.sumListed())
	p.evalAllocTracking()
	p.SnapshotPublish(committed)
	return true, nil
}
