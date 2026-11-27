//go:build windows

package pager

import "sync"

const WindowsShrinkGate = true

type shrinkLock struct {
	mu sync.RWMutex
}

func (s *shrinkLock) lock()    { s.mu.Lock() }
func (s *shrinkLock) unlock()  { s.mu.Unlock() }
func (s *shrinkLock) rlock()   { s.mu.RLock() }
func (s *shrinkLock) runlock() { s.mu.RUnlock() }
