package pando

// SetWriteQueueCapForTest overrides Options.writeQueueCap for external test
// packages (such as -tags dst DPOR schedule exploration) so full-queue
// admission, cancellation, and Close transitions are reachable with small
// goroutine counts.
func SetWriteQueueCapForTest(opt *Options, qcap int) {
	opt.writeQueueCap = qcap
}
