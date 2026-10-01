//go:build !race

package pando

// freshHandles selects the production handle lifecycle: transactions
// and tree handles are pooled, so a closure allocates no handle object
// and a retained handle's refusal lasts until its pooled object is
// reissued (REQ-batch-handle-lifetime). The race build sets it the
// other way.
const freshHandles = false
