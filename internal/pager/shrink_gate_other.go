//go:build !windows

package pager

const windowsShrinkGate = false

type shrinkLock struct{}

func (*shrinkLock) lock()    {}
func (*shrinkLock) unlock()  {}
func (*shrinkLock) rlock()   {}
func (*shrinkLock) runlock() {}
