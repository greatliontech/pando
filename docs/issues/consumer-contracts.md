# Consumer contract digests: what the engine API must satisfy

Lands: when the engine API / transactions / MVCC-support specs are
authored.

Condensed from full walks of both consumers (sources: protodb
docs/specs/engine-interface.md, mvcc.md, pitr.md, watch.md and its
internal/storage/kv/pebblekv wrapper; mindns docs/storage-design.md,
internal/zone + internal/rrstore, docs/perf/query-path-benchmarks.md).
The layering axiom throughout: the engine owns structure, consumers own
semantics; the engine's one semantic concession is the per-tree
fixed-width version suffix, already in the overview.

## protodb (the MVCC layer above the engine)

Versions are key-suffix HLC timestamps, framed 0x00 + 12 bytes + 0x0d,
stored bit-inverted so newest-first ordering IS byte order — this is what
dissolved the custom-comparator requirement. What the engine must supply:

- ordered KV with atomic multi-tree commit (data + index + intent + meta
  + chg + range-fragment trees under one root swap) — grove-shaped,
  inherited
- snapshots where concurrent deletes are invisible by construction (COW
  pinned roots give this free; Pebble needed snapshot-stripes)
- fast SeekGE + next-logical-key skipping (the suffix declaration plus
  delta-header arithmetic: same logical key iff equal lengths and shared
  >= len minus suffix width — see next-logical-skip)
- exact-timestamp visitation and snapshot-at-T (layer logic over seeks)
- MVCC range-tombstone support: a fragments tree in the same root swap,
  read-time masking as a merged cursor, ranges-only iteration,
  suffix-bounded unset vs blind delete, replay-at-HLC (deepest new build)
- durable monotone GC thresholds (meta-tree writes, fsync-before-delete
  falls out of commit ordering), readhorizon leases and protected
  timestamps as layer logic over snapshot epochs
- change feed: chg tree keyed (commit-HLC, seq), monotone under the
  serialized commit order; head-floor truncation
- per-page suffix wall-clock bounds for changed-since-T pruning (in the
  file-format spec; cold-subtree skipper, not a time-travel accelerator)
- bulk ingest at caller-supplied HLC (backfill, replication snapshot
  recovery, PITR rebuild — all bottom-up bulk loads; replaces SST ingest)
- drain-gate close; open-snapshot accounting in the stats surface

Dropped as Pebble-incidental: LSM health signals (write stalls,
compaction pressure), merge operators (excluded by protodb; made
unrepresentable here), comparer-name manifests (format versioning covers
it). Write shape: short apply-batches through group commit — protodb
does its own transaction concurrency above.

Architecture guidance from the feature census: protodb's columnar cold
tier is a mini-LSM regardless of substrate (immutable multi-megabyte row
groups, its own compactor, delete bitmaps, retention by range-delete) —
it stays a separate append-only sidecar store beside the hot engine, not
an engine requirement; its row-group values flow through overflow runs
(or its already-specced external-file escape hatch), ideally via
map-write windows.

## mindns (the DNS layer above the engine)

Every hot-path shape reduces to generic ordered KV + snapshots — nothing
DNS-specific enters the engine. Required operations: point get; prefix
scan (name -> all types); strict-predecessor and successor seeks (NSEC
chains — the one genuinely ordered requirement); first/last in prefix;
one pinned snapshot per query with borrowed mmap values valid until tx
end (values are stored wire-format RDATA; the engine's zero-copy directly
eliminates the ValueCopy+re-encode that dominates the current Badger
implementation's allocations); atomic multi-tree commit (records +
changelog + metadata per zone update); prefix range-delete (zone purge,
changelog pruning); bulk load (zone-transfer receive); a per-entry flags
byte carried in the value header (consumer-side). NSEC3's hashed order
gets its own tree. Key codec (reversed labels, canonical DNS order) is
consumer-side and already order-preserving.

Latency targets to hold the engine's share of (whole-query budgets from
the current implementation's best commit, single query, ns/B/allocs):
DirectA 1062/992/20; CNAMEChase 2932/2496/54; DelegationGlue
3579/3408/71; Wildcard 2213/2072/43; NXDOMAIN 2553/2544/49. Zero-copy
should push B and allocs sharply down; the descent-hint issue targets the
ns share.
