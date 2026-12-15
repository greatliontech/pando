//go:build dst

package pando_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/simulation"
	"time"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/pager"
)

// TestDSTCoordinatorMultiProcessCrashReapAndFutex exercises the production
// Linux Coordinator across simulated processes using godst's F_OFD_SETLK
// byte-range locks, MAP_SHARED memory, SYS_FUTEX wakeup, and CrashProcess
// lock teardown with zero !dst shims.
func TestDSTCoordinatorMultiProcessCrashReapAndFutex(t *testing.T) {
	for _, seed := range dstSeeds()[:4] {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			simulation.Test(t, seed, func(t *testing.T) {
				var storeID [file.StoreIDSize]byte
				storeID[0] = 0x11
				storeID[15] = 0xEE

				readerReady := make(chan error, 1)
				simulation.Host("db", func() {
					go simulation.Process("victim", func() {
						c, err := pager.OpenCoordinator(
							dstPath,
							storeID,
							pager.CoordinatorOptions{MaxReaders: 2, RetryInterval: 5 * time.Millisecond},
							func() (uint64, error) { return 5, nil },
						)
						if err != nil {
							readerReady <- err
							return
						}
						slot, err := c.AcquireReaderSlot()
						if err != nil {
							readerReady <- err
							return
						}
						c.PublishReaderSlot(slot, 5, 19)
						readerReady <- nil
						select {} // hold OFD lock until CrashProcess
					})
				})
				if err := <-readerReady; err != nil {
					t.Fatalf("victim setup: %v", err)
				}

				contendedCheck := make(chan error, 1)
				killReady := make(chan struct{})
				waiterParked := make(chan struct{})
				writerDone := make(chan error, 1)

				simulation.Host("db", func() {
					go simulation.Process("writer", func() {
						c, err := pager.OpenCoordinator(
							dstPath,
							storeID,
							pager.CoordinatorOptions{MaxReaders: 2, RetryInterval: 5 * time.Millisecond},
							func() (uint64, error) { return 5, nil },
						)
						if err != nil {
							contendedCheck <- err
							return
						}
						defer c.Close()

						// Victim holds 1 of 2 slots via F_OFD_SETLK: 1st succeeds, 2nd hits ErrReadersFull.
						mySlot, err := c.AcquireReaderSlot()
						if err != nil {
							contendedCheck <- err
							return
						}
						if _, err := c.AcquireReaderSlot(); !errors.Is(err, pager.ErrReadersFull) {
							c.ReleaseReaderSlot(mySlot)
							contendedCheck <- fmt.Errorf("2nd slot while victim alive = %v, want ErrReadersFull", err)
							return
						}
						c.ReleaseReaderSlot(mySlot)
						contendedCheck <- nil

						<-killReady
						if pins := c.ActiveReaders(nil, 10); len(pins) != 0 {
							writerDone <- fmt.Errorf("ActiveReaders after victim crash = %+v, want 0 (reaped)", pins)
							return
						}
						sA, err := c.AcquireReaderSlot()
						if err != nil {
							writerDone <- fmt.Errorf("post-reap slot A: %v", err)
							return
						}
						sB, err := c.AcquireReaderSlot()
						if err != nil {
							c.ReleaseReaderSlot(sA)
							writerDone <- fmt.Errorf("post-reap slot B: %v", err)
							return
						}
						c.ReleaseReaderSlot(sA)
						c.ReleaseReaderSlot(sB)

						<-waiterParked
						time.Sleep(2 * time.Millisecond)
						if err := c.AcquireWriterDirect(context.Background(), nil); err != nil {
							writerDone <- fmt.Errorf("AcquireWriterDirect: %v", err)
							return
						}
						c.PublishCommit(12)
						c.ReleaseWriter()
						writerDone <- nil
					})
				})
				if err := <-contendedCheck; err != nil {
					t.Fatal(err)
				}

				simulation.CrashProcess("db", "victim")
				close(killReady)

				waiterRes := make(chan uint64, 1)
				waiterErr := make(chan error, 1)
				simulation.Host("db", func() {
					go simulation.Process("waiter", func() {
						c, err := pager.OpenCoordinator(
							dstPath,
							storeID,
							pager.CoordinatorOptions{MaxReaders: 2, RetryInterval: 5 * time.Millisecond},
							func() (uint64, error) { return 5, nil },
						)
						if err != nil {
							waiterErr <- err
							return
						}
						defer c.Close()
						close(waiterParked)
						seq, err := c.WaitCommit(context.Background(), nil, 5, nil, nil)
						if err != nil {
							waiterErr <- err
							return
						}
						waiterRes <- seq
					})
				})

				if err := <-writerDone; err != nil {
					t.Fatal(err)
				}
				select {
				case err := <-waiterErr:
					t.Fatalf("waiter failed: %v", err)
				case got := <-waiterRes:
					if got != 12 {
						t.Fatalf("cross-process SYS_FUTEX WaitCommit = %d, want 12", got)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("waiter timed out waiting for SYS_FUTEX wake")
				}
			})
		})
	}
}
