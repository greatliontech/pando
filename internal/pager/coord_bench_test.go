package pager

import (
	"bytes"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

//gofresh:pure
func BenchmarkCoordinatorReaderSlotCycle(b *testing.B) {
	storeID := [file.StoreIDSize]byte{0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80}
	readSeq := func() (uint64, error) { return 1, nil }

	b.Run("serial", func(b *testing.B) {
		storePath := filepath.Join(benchRealDir(b), "coord.db")
		c, err := OpenCoordinator(storePath, storeID, CoordinatorOptions{MaxReaders: 128}, readSeq)
		if err != nil {
			b.Fatal(err)
		}
		defer c.Close()

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			slot, err := c.AcquireReaderSlot()
			if err != nil {
				b.Fatal(err)
			}
			c.PublishReaderSlot(slot, uint64(i+1), 2)
			c.ReleaseReaderSlot(slot)
		}
	})

	b.Run("parallel-4", func(b *testing.B) {
		storePath := filepath.Join(benchRealDir(b), "coord-par.db")
		var peers [4]*Coordinator
		for i := range peers {
			c, err := OpenCoordinator(storePath, storeID, CoordinatorOptions{MaxReaders: 1024}, readSeq)
			if err != nil {
				b.Fatal(err)
			}
			peers[i] = c
		}
		defer func() {
			for _, c := range peers {
				_ = c.Close()
			}
		}()

		var workerID atomic.Uint64
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			c := peers[int(workerID.Add(1)-1)&3]
			var seq uint64 = 1
			for pb.Next() {
				slot, err := c.AcquireReaderSlot()
				if err != nil {
					b.Fatal(err)
				}
				c.PublishReaderSlot(slot, seq, 2)
				c.ReleaseReaderSlot(slot)
				seq++
			}
		})
	})
}

//gofresh:pure
func BenchmarkCoordinatorActiveReaders(b *testing.B) {
	storeID := [file.StoreIDSize]byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88}
	readSeq := func() (uint64, error) { return 5, nil }

	b.Run("active=0", func(b *testing.B) {
		storePath := filepath.Join(benchRealDir(b), "ar0.db")
		c, err := OpenCoordinator(storePath, storeID, CoordinatorOptions{MaxReaders: 128}, readSeq)
		if err != nil {
			b.Fatal(err)
		}
		defer c.Close()

		var pins []ReaderPin
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			pins = c.ActiveReaders(pins[:0], 5)
			if len(pins) != 0 {
				b.Fatalf("len(pins) = %d, want 0", len(pins))
			}
		}
	})

	b.Run("active=4", func(b *testing.B) {
		storePath := filepath.Join(benchRealDir(b), "ar4.db")
		cScan, err := OpenCoordinator(storePath, storeID, CoordinatorOptions{MaxReaders: 128}, readSeq)
		if err != nil {
			b.Fatal(err)
		}
		defer cScan.Close()
		cHold, err := OpenCoordinator(storePath, storeID, CoordinatorOptions{MaxReaders: 128}, readSeq)
		if err != nil {
			b.Fatal(err)
		}
		defer cHold.Close()

		var held [4]int
		for i := range held {
			s, err := cHold.AcquireReaderSlot()
			if err != nil {
				b.Fatal(err)
			}
			cHold.PublishReaderSlot(s, 5, node.UnitID(10+i))
			held[i] = s
		}
		defer func() {
			for _, s := range held {
				cHold.ReleaseReaderSlot(s)
			}
		}()

		pins := make([]ReaderPin, 0, 8)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			pins = cScan.ActiveReaders(pins[:0], 5)
			if len(pins) != 4 {
				b.Fatalf("len(pins) = %d, want 4", len(pins))
			}
		}
	})

	b.Run("active=1/high=32", func(b *testing.B) {
		storePath := filepath.Join(benchRealDir(b), "ar32.db")
		cScan, err := OpenCoordinator(storePath, storeID, CoordinatorOptions{MaxReaders: 128}, readSeq)
		if err != nil {
			b.Fatal(err)
		}
		defer cScan.Close()
		cHold, err := OpenCoordinator(storePath, storeID, CoordinatorOptions{MaxReaders: 128}, readSeq)
		if err != nil {
			b.Fatal(err)
		}
		defer cHold.Close()

		var slots [32]int
		for i := range slots {
			s, err := cHold.AcquireReaderSlot()
			if err != nil {
				b.Fatal(err)
			}
			slots[i] = s
		}
		for i := 0; i < 31; i++ {
			cHold.ReleaseReaderSlot(slots[i])
		}
		cHold.PublishReaderSlot(slots[31], 5, 42)
		defer cHold.ReleaseReaderSlot(slots[31])

		pins := make([]ReaderPin, 0, 4)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			pins = cScan.ActiveReaders(pins[:0], 5)
			if len(pins) != 1 {
				b.Fatalf("len(pins) = %d, want 1", len(pins))
			}
		}
	})
}

//gofresh:pure
func BenchmarkAcquireSharedSnap(b *testing.B) {
	encKey := bytes.Repeat([]byte{0x73}, file.KeySize)
	setupPair := func(b *testing.B, key []byte) (pWriter, pReader *Pager) {
		b.Helper()
		path := filepath.Join(benchRealDir(b), "shared.pando")
		opt := Options{
			MaxSize:       1 << 26,
			Checksums:     len(key) == 0,
			EncryptionKey: key,
			CrossProcess:  &CoordinatorOptions{MaxReaders: 64},
		}
		err := CreateInstalled(path, opt, func(p *Pager, _ func(func() error)) error {
			pWriter = p
			id, buf := p.AllocFrames(1, 1)
			buf[0] = 0x01
			return p.Commit(id)
		})
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = pWriter.Close() })

		pReader, err = Open(path, opt)
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = pReader.Close() })
		return pWriter, pReader
	}

	b.Run("plain-same-seq", func(b *testing.B) {
		_, pReader := setupPair(b, nil)
		var committed atomic.Pointer[Snap]
		pReader.SnapshotPublish(&committed)

		slotIdx, err := pReader.Coordinator().AcquireReaderSlot()
		if err != nil {
			b.Fatal(err)
		}
		defer pReader.Coordinator().ReleaseReaderSlot(slotIdx)

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			sn, stripe, err := pReader.AcquireSharedSnap(slotIdx, i, &committed)
			if err != nil {
				b.Fatalf("AcquireSharedSnap: %v", err)
			}
			if sn.Seq() != 1 {
				b.Fatalf("AcquireSharedSnap: seq=%d, want 1", sn.Seq())
			}
			sn.Release(stripe)
		}
	})

	b.Run("encrypted-same-seq", func(b *testing.B) {
		_, pReader := setupPair(b, encKey)
		var committed atomic.Pointer[Snap]
		pReader.SnapshotPublish(&committed)

		slotIdx, err := pReader.Coordinator().AcquireReaderSlot()
		if err != nil {
			b.Fatal(err)
		}
		defer pReader.Coordinator().ReleaseReaderSlot(slotIdx)

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			sn, stripe, err := pReader.AcquireSharedSnap(slotIdx, i, &committed)
			if err != nil {
				b.Fatalf("AcquireSharedSnap: %v", err)
			}
			if sn.Seq() != 1 {
				b.Fatalf("AcquireSharedSnap: seq=%d, want 1", sn.Seq())
			}
			sn.Release(stripe)
		}
	})

	b.Run("encrypted-advanced-seq", func(b *testing.B) {
		pWriter, pReader := setupPair(b, encKey)
		var committed atomic.Pointer[Snap]
		baseSnap := pReader.SnapshotPublish(&committed)

		if werr := pWriter.Coordinator().AcquireWriterDirect(nil, nil); werr != nil {
			b.Fatal(werr)
		}
		if _, serr := pWriter.SyncFromDiskForWrite(nil); serr != nil {
			pWriter.Coordinator().ReleaseWriter()
			b.Fatal(serr)
		}
		id2, buf2 := pWriter.AllocFrames(1, 1)
		buf2[0] = 0x02
		if cerr := pWriter.Commit(id2); cerr != nil {
			pWriter.Coordinator().ReleaseWriter()
			b.Fatal(cerr)
		}
		pWriter.Coordinator().PublishCommit(pWriter.Meta().Seq)
		pWriter.Coordinator().ReleaseWriter()

		slotIdx, err := pReader.Coordinator().AcquireReaderSlot()
		if err != nil {
			b.Fatal(err)
		}
		defer pReader.Coordinator().ReleaseReaderSlot(slotIdx)

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			pReader.coord.observedSeq = 1
			pReader.coord.observedSeqAtomic.Store(1)
			pReader.snaps = pReader.snaps[:1]
			pReader.snaps[0] = baseSnap
			committed.Store(baseSnap)

			sn, stripe, err := pReader.AcquireSharedSnap(slotIdx, i, &committed)
			if err != nil {
				b.Fatalf("AcquireSharedSnap advanced: %v", err)
			}
			if sn.Seq() != 2 {
				b.Fatalf("AcquireSharedSnap advanced: seq=%d, want 2", sn.Seq())
			}
			sn.Release(stripe)
		}
	})
}
