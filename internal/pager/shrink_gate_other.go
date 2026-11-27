//go:build !windows

package pager

const WindowsShrinkGate = false

type shrinkLock struct{}

func (*shrinkLock) lock()    {}
func (*shrinkLock) unlock()  {}
func (*shrinkLock) rlock()   {}
func (*shrinkLock) runlock() {}
