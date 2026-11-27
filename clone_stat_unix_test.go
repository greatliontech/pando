//go:build unix

package pando

import (
	"syscall"
	"testing"
)

func statCloneSizeAndAllocated(t *testing.T, path string) (size, allocated int64, hasBlocks bool) {
	t.Helper()
	var st syscall.Stat_t
	if err := syscall.Stat(path, &st); err != nil {
		t.Fatal(err)
	}
	return st.Size, st.Blocks * 512, true
}
