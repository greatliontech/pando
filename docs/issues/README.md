# Issues

Deferred follow-ups. Each carries a `Lands:` trigger saying when it
should be pulled in: a checkable condition a triage gate can test, or
`user decision`. (While a plan is active, a bare number may name one
of its chunks; the active plan is docs/plans/consumer-asks.md.)

- **protodb consumption asks** (the engine-side work-queue entries
  protodb's consumption contract filed, each re-derived from the
  layering axiom before slotting; docs/plans/consumer-asks.md):
  - **[consumer-health-signal-contract](consumer-health-signal-contract.md)**
    — the health signals frozen as contract; what remains is the
    fold-failure arm of a partitioned batch, reachable once the
    decoders' bounds checks land, and protodb's own restatement.
    *Lands: 8.*
  - **[consumer-crash-fault-seam](consumer-crash-fault-seam.md)** —
    the host-level simulation is the seam, no engine hooks; the
    contract statement rides the disk-fault DST axes that pin what
    it states. *Lands: 9.*
  - **[consumer-create-exclusive](consumer-create-exclusive.md)** —
    a Create verb: the fresh store created exclusively, locked,
    initialized by a first committed Update and installed by the
    engine, so a consumer's identity stamp needs no temp name, no
    residue class and no hard-link requirement. *Lands: 10.*
  - **[consumer-admission-level-signals](consumer-admission-level-signals.md)**
    — capacity denominators beside WriteBacklog and MaxSize, and a
    lock-free write-pressure read, so a consumer can derive a
    pre-saturation level; the fork is engine-owned surface against
    a consumer-side derivation. *Lands: user decision.*
  - **[consumer-corruption-sentinel](consumer-corruption-sentinel.md)**
    — a digest or structure fault reaches a consumer as opaque text;
    no public sentinel, no spec clause for the failure mode.
    *Lands: 8.*
  - **[witness-pass](witness-pass.md)** — 61 gapped requirements,
    45 with a placeholder reason, unbound or example-grade: bind the
    built suite, settle property-versus-example per requirement,
    retract the gaps. *Lands: 12.*
  - **[durable-named-snapshots](durable-named-snapshots.md)** —
    persistent pins inside the store file, the copy-on-write-native
    backup form beyond the clone verb (plan chunk 6); a durable term
    in the reclamation floor. *Lands: when protodb's kv-contract EV2
    row records its backup/PITR decision (checkable at triage).*

- **Storage-strategy research program** (user direction, 2026-08-21:
  per-tree strategies under one commit/snapshot/reclamation plane,
  under the first-principles charter — pando maximally optimal per
  declared tree shape, consumers declare shapes and comply; the swap
  decision is DECIDED, pando is protodb's sole engine; every
  direction runs the spike-first method with pre-stated kill
  criteria):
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
    retired; the paper design is in docs/specs/history-store.md and
    the build against it is what awaits scheduling. *Lands: user
    decision.*
- **[lenient-drop-of-a-damaged-tree](lenient-drop-of-a-damaged-tree.md)**
  — a retirement refuses a run whose reference and head disagree, so
  a tree with one rotten extent head cannot be dropped in place;
  refuse (as now) or a lenient drop that skips the run and reports.
  *Lands: user decision.*
- **[window-path-cow-filesystems](window-path-cow-filesystems.md)** —
  on a copy-on-write filesystem a reused window's write fault, not
  its fallocate, meets a full disk, and answers with SIGBUS instead
  of ErrNoSpace. *Lands: 9.*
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
- **[subblock-production-tax](subblock-production-tax.md)** — chunk
  9's measurement of record for sub-block serving cost: at unit 2048
  the backlog plateaus (~44k entries) with physical-byte parity but a
  ~1.8x throughput tax, and the index byte win measures -10.9%
  (below the direction's criterion); pairing alternatives measured
  and rejected. *Lands: user decision.*
- **[gomutant-findings](gomutant-findings.md)** — every tool finding
  the mutation-triage sessions surfaced, gathered for batched
  upstream shipping (gomutant and gofresh routes marked per item):
  the test-addition invalidation observed-then-resolved by upstream
  killer-drift (confirm), promotion re-execution, stale advisory
  lock content, no attestation amendment, absent mutant text, a
  case-guard bucketing oddity, verifiability-clause guidance, and
  three timeout/scoping ergonomics. *Lands: user decision.*
- **[consolidation-candidates](consolidation-candidates.md)** — the
  collapse opportunities the consolidation pass's reviews surfaced
  and did not land, plus the pass's relayed spec-tier candidates;
  each independent; the code collapses and the spec-tier bullets
  closed, three measured candidates and one enumeration candidate
  open on their own triggers. *Lands: when a change set touches the
  interleaved leaf header, adds a page layout, profiles the read
  closure, or attributes the write path's rebuild decode (each
  bullet's own; checkable at triage).*
- **[deferred-close-out-campaigns](deferred-close-out-campaigns.md)**
  — the full-tree campaign over the pager and root packages, run in
  two triaged increments, the remaining targets measured after the
  plan's last test lands (with the xxh3 vouch). *Lands: 13 (the plan
  close-out's campaign).*
