# Unpinned, `gofresh`-valid `pew` baselines

Lands: after `protodb` rederivation close-out.

Replace the pinned (`--pin`, `GOMAXPROCS=2`) benchmark recordings in `benchmarks/` with an unpinned (`pew run --all --profile=cpu,alloc ./...`) baseline set whose `pew status ./...` verdict is `valid` across all 71 benchmarks:

1. Convert non-`errors.New` writable package-level variables (`internal/node.{ErrCorrupt,ErrDigest,ErrStructure,ErrExtentRunDigest}`, `internal/pager.{ErrPageDigest,ErrInvalidKey}`, `internal/tree.{ErrCorrupt,ErrCursorInvalidated,ErrRootRejected,emptyKey,errCorruptMsgOrder,errCorruptDepth,errCorruptSeekOrder,errMaintSpace}`, and `pando.{ErrCorrupt,ErrDigest,ErrStructure,ErrFaulted,ErrLocked,ErrNoSpace,ErrMaxSize,ErrInvalidKey,ErrUnsorted}`) so `gofresh` does not reject them as mutable package-level state, while preserving `errors.Is` semantics.
2. Inject deterministic entropy in `internal/file` AEAD benchmarks (or add `//gofresh:pure` on deterministic `Benchmark*` declarations whose RTA closure reaches `crypto/rand.Read`), then run `pew run --all --profile=cpu,alloc ./...` unpinned under `mlock quiet` and prune superseded `.profiles/sha256/` CAS blobs.
