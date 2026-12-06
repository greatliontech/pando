//go:build !linux

package pager

import "context"

func (c *Coordinator) wakeFutex(*uint32) {}

func (c *Coordinator) waitCommitLoop(
	ctx context.Context,
	closeCh <-chan struct{},
	afterSeq uint64,
	checkAbort func() error,
	checkDiskSeq func() (uint64, error),
) (uint64, error) {
	return c.waitCommitPoll(ctx, closeCh, afterSeq, checkAbort, checkDiskSeq)
}
