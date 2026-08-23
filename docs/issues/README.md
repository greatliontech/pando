# Issues

Deferred follow-ups. Each carries a `Lands:` trigger saying when it should
be pulled in; a bare number names a chunk of the active plan
(docs/plans/storage-strategies.md).

- **Storage-strategy research program** (user direction, 2026-08-21:
  per-tree strategies under one commit/snapshot/reclamation plane,
  under the first-principles charter — pando maximally optimal per
  declared tree shape, consumers declare shapes and comply; the swap
  decision is DECIDED, pando is protodb's sole engine; every
  direction runs the spike-first method with pre-stated kill
  criteria):
  - **[per-tree-page-geometry](per-tree-page-geometry.md)** —
    per-tree node geometry against COW granularity; KILL CRITERION
    CLEARED at 2K, mechanism DECIDED (unit-denominated allocation,
    specced; buddy retired by subsumption); remaining: the
    implementation chunks and the adoption measurement. *Lands: 9
    (the adoption measurement).*
  - **[index-leaf-encodings](index-leaf-encodings.md)** — trie and
    posting-run leaf layouts for space and scan locality (not
    COW-count). *Lands: user decision.*
  - **[log-structured-index-tree](log-structured-index-tree.md)** —
    the LSM shape adopted per-tree for the keyspace class it wins;
    the largest lift, the decisive-number bar. *Lands: user
    decision.*
  - **[page-transforms](page-transforms.md)** — per-tree compression
    and encrypt-at-rest at one transform seam; the opt-in axis that
    trades zero-copy for owned-bytes reads. *Lands: user decision.*
  - **[history-store-split](history-store-split.md)** — cold version
    migration out of hot trees; the density measurement RAN: the
    gate passes at realistic retention (the deciding parameter; the
    reduction clause is entailed by the equal-fill model) — not
    retired, the paper design against the seam contract is next.
    *Lands: user decision.*
- **[linkage-enumeration-home](linkage-enumeration-home.md)** — four
  requirements across two specs each re-enumerate the page-linkage
  kinds the structural walks cover; collapse to one defined term the
  four cite. *Lands: when a change set adds a new page-linkage kind
  (checkable at triage).*
- **[wedge-starvation-fixture](wedge-starvation-fixture.md)** — the
  defrag wedge path's rotation recording (+1 past the stuck tree)
  has no enforcing fixture; needs a deterministic
  placement-starvation harness. *Lands: with the first such harness
  (checkable at triage).*
- **[pool-find-collapse](pool-find-collapse.md)** — poolHas and
  poolTake duplicate the norm preamble, the max-run guard, and the
  servable-fit scan; collapse into one `poolFind(n, mutate)` with the
  two normalization triggers as an explicit parameter. *Lands: when a
  change set next modifies poolHas or poolTake's serve/judge logic
  (checkable at triage).*
- **[subblock-coalescing-starvation](subblock-coalescing-starvation.md)**
  — below-block units: a retired sub-block fragment is servable only
  when its block-mates coalesce, and staggered odd-size churn can
  keep the mates chronically out of pool phase — width-1 runs
  accumulate linearly, the file grows with conservation intact
  (measured at UnitSize 2048). Input to the node-geometry design.
  *Lands: 8.*
- **[gomutant-findings](gomutant-findings.md)** — every tool finding
  the mutation-triage sessions surfaced, gathered for batched
  upstream shipping (gomutant and gofresh routes marked per item):
  the test-addition invalidation observed-then-resolved by upstream
  killer-drift (confirm), promotion re-execution, stale advisory
  lock content, no attestation amendment, absent mutant text, a
  case-guard bucketing oddity, verifiability-clause guidance, and
  three timeout/scoping ergonomics. *Lands: user decision.*
- **[consolidation-collapses](consolidation-collapses.md)** — the
  structural collapse opportunities the mutation-triage reviews
  surfaced (binarySearch twins, reset-body dedup, splice helper,
  Tree.writable(), DecodeAll-over-SepAt, ClassifyMeta-ok, no-window
  layering, test-side dedups), each an independent change set.
  *Lands: user decision.*
- **[deferred-close-out-campaigns](deferred-close-out-campaigns.md)**
  — the unit re-denomination closed with its full-tree campaign
  deferred by user decision; runBatch's 42 deliberately-open
  survivors, the maintenance loop, and the pager package await
  resumption (with the xxh3 vouch). *Lands: user decision.*
- **[reused-units-single-counter](reused-units-single-counter.md)** —
  `reusedUnits` is incremented on two disjoint paths (shard
  `allocSpan`, serial `register`) with the which-path rule only in
  comments; collapse to one counting point where the reuse verdict
  is known. *Lands: when a change set next modifies the pager's
  reuse accounting (checkable at triage).*
- **[unit-naming-tree-seam](unit-naming-tree-seam.md)** — the unit
  re-denomination stopped at the tree seam: `tree.PageCounters`/
  `PageKindCounts` (root alias `UnitKinds`), `node.PageID`,
  `node.Config.PageSize`, and the pager's node-page serving methods
  keep node-page names until node geometry re-derives their
  semantics; collapse the naming then. *Lands: when per-tree node
  geometry (registry NodeSizeExp) is plumbed.*
