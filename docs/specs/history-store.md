# History-store split

Scope: the contract for splitting a version-suffixed tree into a hot
tree and a cold history companion — the composition, the version
placement-and-routing rule, the read-equivalence contract, the
migration mechanism's obligations, and the watermark input. This is
the paper-design tier of the direction storage-strategies.md's
composition rules name ("a history-store split is not an axis: it
is two trees under one logical configuration, each with its own
strategy"); mechanisms adopt into the file-format and reclamation
specs when built.

The object (storage-strategies.md §"Space, all shapes"): hot-tree
density — the fraction of hot leaf bytes holding non-newest
versions. The workload premise: that fraction follows retained
writes over keys carrying retained versions (≈ 1 − K/R), so the
split's win is the retained-history mass the consumer's retention
floor leaves behind. Retention is the design's sizing input, not a
policy this spec owns: the consumer's version-GC floor decides what
exists; this split decides only where the survivors live.

## Terminology

**logical tree** (term): the consumer-visible tree of a split — one
name, one handle, one read/write surface, backed by two physical
trees.

**hot tree** (term): the physical tree holding, for every logical
key, that key's newest surviving versions — every hot version of a
key strictly newer than every history version of the same key.

**history tree** (term): the physical cold companion holding only
versions strictly older than every hot version of their logical
key. Key-ordered batch arrivals; the natural transform target
(compression composes per side, storage-strategies.md composition
rules).

**migration watermark** (term): a version-suffix value the consumer
declares per logical tree; versions at-or-below it are migration-
eligible. Tracks the consumer's GC retention floor — by intent the
same quantity, but this spec requires only that it be a suffix
value; nothing here interprets it.

**version run** (term): the contiguous entries of one logical key in
suffix order — the unit a suffix-aware seek resolves over
(file-format.md's suffix conventions; byte order over the whole key
is version order, newest first under the consumer's inverted-clock
convention).

## Requirements

**REQ-hist-composition** (invariant): A split MUST be exactly two
ordinary trees — hot and history — each with its own registry
record, its own strategy, and full standing under every root-
contract clause (copy-on-write, single root swap, snapshot
isolation, recovery, retirement, structural-walk completeness,
registry-persisted configuration). The history tree's registry name
is the logical name followed by the reserved byte suffix
`0x00 "history"`; tree creation refuses consumer names containing
the `0x00` byte, open enumerates the registry and fails with an
error — never opening partially — when a non-paired record carries
the reserved form or a pair's version-semantics axes (the suffix
width) disagree, and direct consumer access to a history name is
refused. Dropping a logical tree drops
both records in one commit.

> Both trees commit under the one root swap like any two trees — a
> split introduces no second publication boundary, no side state at
> open, and no new linkage kind: the structural walks enumerate each
> tree exactly as today. The reserved-suffix derivation is the whole
> pairing mechanism — no record widening, no link field, no
> manifest. Reserving `0x00` in consumer names is a public-surface
> break (no byte is refused today): pre-v1 clean-break territory
> with no installed base, flagged, and the open-time validation is
> what protects any database that predates the rule. The
> suffix-width equality is a runtime check by necessity — the fact
> lives in two records because each tree must be readable under its
> own record alone (REQ-strat-registry-config).

**REQ-hist-placement** (invariant): For every logical key, every hot
version MUST be strictly newer than every history version of that
key, and every mutation of the logical tree routes to the side this
ordering demands: an insert at-or-below the newest history version
of its key goes to the history tree and every other insert goes to
the hot tree (a total, deterministic partition — the at-or-below
arm also routes an overwrite of a history-resident full key to its
holder), a point delete goes to the tree holding the targeted
version, and a range delete covers both trees within one commit,
order-preserved with respect to the caller's operation sequence.

> The ordering half is the state invariant every read rests on; the
> routing half is what keeps in-contract consumer writes from
> violating it — the consumer's restore/bulk-ingest path writes
> versions at their original timestamps, which can land below a
> key's hot minimum, and the consumer's version GC deletes versions
> wherever they live. Order-preserved routing is load-bearing for
> the consumer's delete discipline (shadowed versions first,
> tombstone last — a router that batches per tree and commits the
> hot half first would let a mid-pass abort resurrect a deleted
> document); one commit for a logical range delete keeps the pair's
> intermediate state unobservable. A declared write scope naming
> the logical tree covers both physical trees — the pair is
> scope-disjoint from every other logical tree, so the
> parallel-apply partitioning grain is unchanged.

**REQ-hist-read** (behavior): Every read of the logical tree — a
seek to a full key, a version-run walk, a range or reverse scan —
MUST return exactly what the same read over the union of the two
trees returns, with a seek whose hot-tree landing falls inside the
sought logical key's prefix answering without a history probe, and
scans merging the two trees as a pure order-merge over full keys in
both directions.

> The hot short-circuit is exact under the placement ordering: if
> the hot tree holds any entry of the sought key at-or-past the
> sought suffix position, no history entry of that key can order
> between the sought position and it. The short-circuit answers the
> SEEK; a cursor advancing past its landing positions the history
> side (lazily is fine) — treating the elided probe as "history
> holds nothing here" would break the union equivalence a
> version-run walk sits under. The merge needs no authority
> rule — the sides are version-disjoint per key, so an order-merge
> is the whole contract. Sound history-probe elisions, all
> optional: a history tree with root 0 (the unset-split and
> empty-history fast path), and a seek whose sought position orders
> past the history tree's OLDEST suffix bound (the root page's
> maintained suffix bounds, REQ-format-suffix-bounds, give both
> bounds in one page touch). The newest-bound test is unsound even
> with exact bounds — it elides exactly the probes that hold the
> answer; conservative widening is a second, independent reason it
> stays out. Any cached bound is per pinned root, never shared
> across snapshots. A seek finding nothing in hot for
> a key live in history reaches the history tree — recency of the
> sought position does not license skipping it (union equivalence
> entails this), and a pure miss pays both descents.

**REQ-hist-migrate** (behavior): Migration MUST move, per logical
key, the oldest contiguous versions at-or-below the migration
watermark — never the key's newest version — from the hot tree to
the history tree: each step selected and applied against the same
serialized write state, committed atomically under one root swap
(insert-history and delete-hot together), incremental under the
maintenance loop's budget with resumption keyed by logical key, and
idempotent. A version visible before a migration commit is visible
after it at the same read positions; no read observes a version in
both trees or in neither.

> Migration is engine maintenance riding the serialized write path —
> the same discipline mutating maintenance already follows — so a
> consumer delete between selection and application is
> unrepresentable, not raced. It walks hot leaves in key order, so
> history arrivals are key-ordered batches. Keys shorter than the
> declared suffix width carry no version suffix and never migrate;
> a suffix resident in a key extent participates through the same
> tail-compare path as every suffix comparison.

**REQ-hist-watermark** (behavior): The migration watermark MUST be
operational, in-memory state — declared per logical tree through
the maintenance surface, re-fed by the consumer after open, never
persisted, and consulted by migration alone. An unset watermark
means no migration; reads never consult it.

> Correctness never depends on the watermark: placement is governed
> by REQ-hist-placement wherever versions physically are, and the
> read contract is watermark-blind. The watermark only schedules —
> which is why it needs no durability and tracks the consumer's GC
> floor without a coupling protocol. A watermark ahead of the
> consumer's floor migrates versions the consumer would soon delete
> (wasted moves, never wrong answers); one behind leaves density
> unharvested.

## The consumer surface

The contract stubs a builder needs, at this tier's precision:

- **Creation**: the split is declared in the logical tree's creation
  configuration (a strategy axis of the logical name); the engine
  creates both records in that commit — the reserved history name is
  never a consumer-creatable or consumer-visible tree.
- **Handle**: the transaction surface serves ONE handle for the
  logical name, reading and writing through the routing contract;
  the physical pair is not separately addressable by consumers.
- **Cursors**: logical cursors are merged cursors; invalidation and
  borrowed-slice lifetimes follow the same rules as the existing
  merge machinery — valid until the cursor advances or the closure
  ends, per the underlying tree's return contract.
- **Bulk build**: the sorted bulk loader targets the hot tree; a
  split tree's history side starts empty and fills only by
  migration.
- **Observability**: per-physical-tree attribution stands (each tree
  keeps its own unit counters and stats rows); the logical rollup
  is the pair's sum, and the adoption measurement reads hot-side
  density directly from the hot tree's rows.

## Composition with the strategy algebra

Each side declares its own strategy against the shape vocabulary:

- The hot side keeps the logical tree's declared shape
  (point-versioned today) and its configuration axes unchanged — a
  split changes the hot tree's density, not its strategy.
- The history side's expected declaration: segregated leaves for
  density, no write amortizer (arrivals are already key-ordered
  batches), and — when the transform axis lands — compression.
- Geometry composes per side like any tree (per-tree node size).
- **Transform carve-out, gated at adoption**: a compressed history
  side makes the logical tree serve borrowed bytes on hot answers
  and owned bytes on history answers — which
  REQ-strat-read-return's "from configuration alone" clause does
  not currently admit for one consumer-visible tree. Adopting a
  transform-bearing history side requires amending that clause with
  an explicit split rule (the pair's configuration states both
  contracts and the answer's provenance is observable); until then
  a split composes only with transform-free sides. Relayed as a
  spec-amend candidate to the owning spec, not amended here.

## Sizing model

With `K` the count of logical keys carrying any retained version
(tombstone-newest keys included — the unmodeled-deletes caveat
lands exactly here), `R` retained version writes inside the
retention window, and `s` mean entry bytes: the hot tree's steady
state converges toward ≈ `K·s` live bytes — the newest versions,
plus the not-yet-migrated band bounded by migration cadence × write
rate — and the history tree carries ≈ `(R − K)·s`. Hot DENSITY
(bytes per page) additionally depends on hot-side leaf rebuild
after migration empties entries: migration alone buys bytes, and
the existing compaction/rebuild band converts them to pages. The
split's targets are stated as measured densities against this model
(storage-strategies.md's space axis), not derived bounds.

Costs the model prices: each migrated version is written once more
into the history tree — per migration pass, on the order of one COW
per history leaf overlapping the migrated key range (migrated
versions interleave into existing history content across the
keyspace's width; arrivals are key-ordered, not right-edge) — and
deleted once from hot. History reads pay one extra descent, plus
the transform trade if adopted; the workloads that move wholesale
to the cold side are long-lived and restore-era snapshot scans and
the consumer's own GC pass, which reads every eligible key once per
pass. Recent reads of live keys pay nothing beyond the hot descent;
pure misses pay both descents unless the empty-history fast path
applies.

## Design decisions

| Decision | Choice | Alternatives scored out |
|---|---|---|
| Migration ownership | engine maintenance walk, watermark-scheduled | consumer-driven moves (couples the consumer to engine layout, pays public-API transaction overhead per move, forfeits sorted-batch arrivals); write-time displacement (every version write pays an immediate cold write and recent-past reads go cold — wrong for the point-versioned premise) |
| Pairing | reserved-suffix registry name derivation, open-validated | record link field (a record widening for a derivable fact); a split-manifest tree (side state at open — against the recovery clause's entailment) |
| Placement + routing | one requirement carrying the ordering invariant and all four routing arms | separate contiguity and delete-routing statements (leaves the insert arm unstated — the reachable restore-path write below a hot minimum then breaks the read short-circuit); refusing below-minimum inserts (breaks the consumer's restore/bulk-ingest contract) |
| Read routing | hot short-circuit under the placement ordering, pure order-merge scans, empty-history and oldest-bound elisions only | newest-bound elision (inverted — elides exactly the probes that hold the answer); boundary-timestamp-gated routing (a persisted boundary is a second source of truth the placement already encodes) |
| Watermark durability | in-memory, re-fed, migration-only | persisted watermark (durability for a scheduling hint; a stale persisted value after consumer retention changes would demand an invalidation protocol) |
| History arrivals | key-ordered batch puts from the migration walk | per-key moves at GC time (scattered COWs); whole-tree rebuild per epoch (unbounded maintenance work per step) |

## Adoption gates

Built mechanisms adopt against this contract with, at minimum: the
placement ordering enforced as a property test over interleaved
appends (restore-path old-version inserts included), migrations,
deletes, and reads at all positions; read-equivalence differential
tests against an unsplit control tree, both scan directions;
migration atomicity under the crash schedules (the DST tier); the
consumer's confirmation that no tree name requires the reserved
`0x00` byte; the REQ-strat-read-return amendment decided before any
transform-bearing history side; and the density measurement re-run split versus
unsplit on the r2 trace profile — the adoption criterion is the
measured hot-density and read-tax trade at production shape, stated
before the run.
