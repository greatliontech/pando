# Read-path overheads: the first composed-engine profile

Lands: 8.

The end-to-end read (View + registry lookup + tree open + point get)
measured 2.0-2.3µs on the quiet box against 536ns for the bare tree
get at the same depth — the gap is the per-View machinery, profiled at
the engine-surface landing:

- **Digest re-verification per View (~17% CPU).** The
  first-access-per-transaction cadence re-hashes the same hot pages on
  every View: a View-per-query consumer (one DNS query = one View)
  pays XXH3 over root, branch, leaf, and registry pages every time.
  Candidate: a per-(page, commit) verified cache — committed pages are
  immutable, so verification could be once per page version instead of
  once per transaction. That is a cadence relaxation of the
  verification requirements' "first access per transaction" wording —
  a spec-amend candidate for the user's call, not an implementation
  freedom.
- **18 allocations per View (~30% CPU in the allocator).** Tx struct,
  open-handle map, registry reader, tree handle, seen sets. Candidates:
  pooled transactions, handle reuse across Views at the same committed
  root, lazy seen-set allocation keyed off checksums.
- **Batch-local Run lookup is linear in the batch's run count** (noted
  in the pager); an interval index if extent-heavy batches surface it.

The DNS whole-query budget is ~1-3.5µs; descent-hints (Lands: 5)
attacks the per-get share, this issue the per-View share. Both are
profile-guided: re-measure before building any of it.
