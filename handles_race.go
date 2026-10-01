//go:build race

package pando

// freshHandles under the race build — the build every consumer's
// race-enabled test run selects — allocates a fresh transaction per
// closure and per batch and a fresh tree handle per open, reusing
// none: a handle retained past its closure refuses every later use
// instead of reviving when its pooled object is reissued
// (REQ-batch-handle-lifetime), at no production cost.
const freshHandles = true
