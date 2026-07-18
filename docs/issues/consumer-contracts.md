# Consumer contract digests: what the engine API must satisfy

Lands: 9 — the digest informs the comparison and integration work;
the engine-side operation sets landed (commit/write shape with the
engine surface; the read-path set with the cursor tier), and the
remaining engine items carry their own triggers (bulk load with
map-write-windows, drop-a-tree with reclamation, the health signal
with the optimization pass).

Condensed from full walks of both consumers (sources: protodb
docs/specs/engine-interface.md, mvcc.md, pitr.md, watch.md and its
internal/storage/kv/pebblekv wrapper; mindns docs/storage-design.md,
internal/zone + internal/rrstore, docs/perf/query-path-benchmarks.md).
The layering axiom throughout: the engine owns structure, consumers own
semantics; the engine's one semantic concession is the per-tree
fixed-width version suffix, already in the overview.

## protodb (the MVCC layer above the engine)

Versions are key-suffix HLC timestamps, stored as a bare 12-byte
bit-inverted HLC (complemented wall then complemented logical) so
ascending byte order IS newest-first — this is what dissolved the
custom-comparator requirement. protodb's own substrate audit
(@ 10b0ea09, 2026-07-17) confirms the mapping from its side: the current
0x00-sentinel + 0x0d-length framing exists solely so Pebble's Split can
recover the suffix boundary from key bytes — under a per-tree declared
width it is dead structure and drops (a protodb-side directory-format
break its comparer-name lock already classifies as such); the retired
complemented-HLC draft's NextPrefix objection was specific to Pebble's
self-describing Split model and is void under a declared width; and
empty-suffix-sorts-first comes free, a bare prefix being
byte-lex-smaller than any suffixed key. What the engine must supply:

- ordered KV with atomic multi-tree commit (data + index + intent + meta
  + chg + range-fragment trees under one root swap) — grove-shaped,
  inherited
- snapshots where concurrent deletes are invisible by construction (COW
  pinned roots give this free; Pebble needed snapshot-stripes)
- fast SeekGE + next-logical-key skipping (the suffix declaration plus
  delta-header arithmetic: same logical key iff equal lengths and shared
  >= len minus suffix width — landed: the cursor's NextLogical
  header-walks version runs without decoding them)
- exact-timestamp visitation and snapshot-at-T (layer logic over seeks)
- MVCC range-tombstone support: a fragments tree in the same root swap,
  read-time masking as a merged cursor, ranges-only iteration,
  suffix-bounded unset vs blind delete, replay-at-HLC (deepest new build)
- durable monotone GC thresholds (meta-tree writes, fsync-before-delete
  falls out of commit ordering), readhorizon leases and protected
  timestamps as layer logic over snapshot epochs
- change feed: chg tree keyed (commit-HLC, seq), monotone under the
  serialized commit order; head-floor truncation
- per-page suffix bounds for changed-since-T pruning (in the
  file-format spec; cold-subtree skipper, not a time-travel
  accelerator); the bounds are byte-lexicographic min/max over the
  suffix's leading region, so under inverted storage the consumer maps
  its plain [lo, hi] window to inverted byte bounds (min byte = newest)
  — the conservative over-cover semantics survive unchanged
- chg tree carries over with NO change: keyed marker byte + plain
  big-endian 12-byte HLC core + big-endian seq, already byte-order =
  time-order in the key body, comparator-free — it maps as a plain
  no-suffix tree
- keyspace-to-tree boundary: as of the audit, every MVCC keyspace holds
  only versioned stored keys (no-version forms appear only as bounds or
  synthesized keys), so each maps cleanly to one tree with the declared
  fixed-width suffix; the plain keyspaces (meta, txn, intent, chg)
  declare no suffix. Mixed-suffix content inside one tree does not
  arise today — keeping it that way is a per-keyspace discipline
  protodb owns, not something the engine checks
- tree-mapping guidance (now actionable — DropTree landed with
  reclamation): collections and comparable groupings (zones, indexes,
  keyspaces) map to trees rather than key prefixes wherever the
  consumer drops them wholesale — DropTree turns a structural drop into
  a retire walk proportional to pages plus entry headers, no tombstone
  masking or read-time filtering. The registry is itself a tree
  (per-touched-tree O(log n)), so tens of thousands of trees is the
  sizing target, not a pathology — the predecessor's linear registry
  scan does not recur
- range-delete subtree retirement (interior ranges within one tree,
  O(boundary + depth^2) with extent retirement) is NOT built — only
  wholesale DropTree is. Whether an engine-tier range delete exists at
  all is decided here, against the consumers' real shapes (mindns
  changelog pruning names a prefix range-delete; protodb's ranged
  tombstones live above the engine)
- background maintenance loop (leak-reclaim sweep for quarantined
  retired-page-log residue, checksum scrub, incremental compaction) is
  NOT built — reclamation's primitives make steady-state churn
  self-balancing, so the loop is pure policy; whether any of it is
  wanted, and driven by which consumer signal, is decided here
- bulk ingest at caller-supplied HLC (backfill, replication snapshot
  recovery, PITR rebuild — all bottom-up bulk loads; replaces SST ingest)
- drain-gate close; open-snapshot accounting in the stats surface
- an engine-native write-pressure/health signal: protodb's admission
  control keys on substrate telemetry behind a contract-frozen
  observability surface, and protodb must restate that contract against
  whatever the engine exposes; the audit fixes only that the LSM forms
  drop — candidate engine-side classes (dirty-page backlog, reclaim
  debt) are this digest's sketch, not protodb's requirement

Dropped as Pebble-incidental: LSM health signals in their Pebble form
(write stalls, compaction pressure — the pressure need itself survives
engine-native, see the bullet above), merge operators (the audit
confirms no custom Merger is composed anywhere; made unrepresentable
here), comparer-name manifests (format versioning covers it), EFOS
(wired nowhere in protodb, parked there as a pure optimization — its
pin-cost concern retargets to pinned-root reclamation economics,
measured by the pin-cost comparison in pebble-comparison). Write
shape: short
apply-batches through group commit — protodb does its own transaction
concurrency above.

One protodb-side item gates the swap, recorded here so the dependency
is visible: protodb's encoding spec declares engine-portability an
explicit non-goal and prices the B+tree contingency against missing
analogues, parts of which this design now supplies (suffix bounds,
next-logical skipping, the tombstone-set reconciliation); that clause
routes through protodb's spec-amend channel before any swap work
starts.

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
should push B and allocs sharply down. Engine-side numbers after the
cursor tier's perf pass (quiet box): point get 519ns, correlated
cluster gets 258ns and absent (NXDOMAIN-shaped) clusters 508ns under
the descent hints, ascending puts 1366ns under the append fast path,
cursor SeekGE
804-832ns, scans 25.5ns/entry, version collapse 606ns per 50-version
row — every consumer read shape inside budget.
