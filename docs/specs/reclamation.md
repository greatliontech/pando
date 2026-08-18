# Snapshots and page reclamation

This spec pins the reclamation contract: when the engine may reuse pages
that older committed states referenced, the durable retired-page log
that carries free pages across restarts, the sync modes that define the
durable anchor, and whole-tree retirement. Node-page and overflow
encodings live in `file-format.md`; the meta slot fields this contract
relies on (`RPLHead`, `RPLTail`, `RPLHeadSkip`) are pinned there
(REQ-format-file-head). The segment page type byte `0x08` is drawn from
the file-format type namespace (REQ-format-page-type).

## Terminology

**retired page** (term): a page referenced by a commit's predecessor
state and unreferenced by the state that commit publishes; the commit
retires it, and its **retire seq** is that commit's `Seq`.

**anchor** (term): the seq of the most recent meta slot whose referenced
data pages and whose slot bytes are both confirmed durable — every write
barrier covering them has returned. Recovery after a crash lands on the
anchor state.

**live snapshot** (term): a read view pinned to one committed seq, from
the completion of its acquisition until its release.

**reclaim floor** (term): `min(anchor, min over live snapshots' seqs)`;
the empty-snapshot minimum is `+∞`, so with no live snapshots the floor
is the anchor.

**retired-page log (RPL)** (term): the durable record of retired page
runs, ordered by retire seq — a chain of segment pages between the meta
slot's `RPLHead` and `RPLTail`.

**segment** (term): one RPL page: a fixed-width entry array plus a link
to the segment before it (toward the head).

**open tail** (term): the newest segment, the one a commit's retirements
extend; every other segment is **sealed** and never rewritten.

**quarantine** (term): the containment response to an unreadable or
malformed RPL segment — the chain is truncated, the unreachable pages
are counted as leaked, and the database stays open.

## Requirements

**REQ-reclaim-floor** (invariant): A retired page MUST NOT be
reallocated — its slot bytes rewritten — until its retire seq is at or
below the reclaim floor.

> This is the operational collapse of REQ-core-reclaim-safety
> (overview): a snapshot at seq `s` references no page with retire seq
> ≤ `s`, and the anchor term keeps every page the recovery state
> references off-limits even when no snapshot pins it.

**REQ-reclaim-pin** (invariant): A snapshot acquisition MUST be ordered
— within a single total order over the pin, publication, and floor-scan
operations — before every floor computation that could otherwise enable
reuse of pages its state references; an acquisition that cannot
establish this against the newest published state fails and reacquires
against that state before any page access. A snapshot counts toward the
floor from acquisition completion to release.

> The intended acquisition shape is pin-then-revalidate: record the pin,
> re-read the newest published state, and retry on the newer state if it
> advanced. Sequentially consistent atomics carry the total order; pure
> release/acquire happens-before would not close the store-load race
> between a pin and a scan that misses it.

**REQ-reclaim-anchor** (invariant): The anchor MUST advance only when
both barriers of a commit's publication have returned — the data barrier
covering every page the meta slot's state references, then the barrier
covering the slot write itself. The reclaim floor's durable term is the
anchor, never the in-memory committed seq.

**REQ-reclaim-sync-modes** (behavior): The engine MUST offer two sync
modes, fixed per open. In **every-commit** mode (default), each commit
publishes durably: both barriers run inside the commit, and the anchor
equals the committed seq between commits. In **anchored** mode, a commit
writes its pages and publishes in memory without barriers or a meta
slot write; an explicit checkpoint — and close — runs the data barrier,
writes the meta slot for the newest committed state, and runs the slot
barrier, advancing the anchor. A crash in anchored mode recovers to the
anchor state: bounded loss of un-checkpointed commits, never an
inconsistent state.

> Meta slots are written only at anchor points in either mode, so every
> slot recovery can select names a complete, durable state
> (REQ-core-recovery), and a persisted anchor field would be identically
> `Seq` — which is why the slot carries none.

**REQ-reclaim-log** (wire): A commit that retires pages MUST record
them in the RPL before its meta slot is composed, as runs under its own
seq. A segment page (type `0x08`, little-endian):

| offset | field | meaning |
|---|---|---|
| 0 | `Type` | `0x08` |
| 1:2 | reserved | zero |
| 2:4 | `Count` u16 | entries in this segment |
| 4:8 | reserved | zero |
| 8:16 | `Prev` u64 | next segment toward the head; 0 = oldest |
| 16:16+20·`Count` | entries | fixed 20-byte records, append-ordered |

Entry: `RetireSeq` u64, `First` u64, `Count` u32 — one run of `Count`
consecutive pages retired at `RetireSeq`. Entries are non-decreasing in
`RetireSeq` along the chain from head to tail. Segments carry the
trailing page digest when checksums are enabled. The meta slot is the
sole authority on the chain's extent: `RPLHead` and `RPLTail` bound the
walk (tail to head via `Prev`), and no terminator or byte-scan is ever
consulted. Sealed segments are immutable; the open tail is extended by
copy-on-write replacement — the commit builds a new tail holding the
old tail's unconsumed entries plus its own, retires the old tail page
within the new tail's entries, and publishes the new tail id — or, when
the old tail is full, seals it in place and links a fresh tail to it.

> Tail replacement over in-place append: a torn tail write can then
> damage only the segment the failed commit introduced, never the chain
> the fallback slot references, and page immutability stays
> unconditional. The anchored floor protects the fallback chain
> end-to-end: a replaced tail's page cannot be reused until the meta
> that stopped referencing it is itself the anchor.

**REQ-reclaim-consume** (invariant): Reuse MUST consume RPL entries in
log order from the cursor (`RPLHead`, `RPLHeadSkip` — entries of the
head segment already consumed), never an entry whose `RetireSeq`
exceeds the reclaim floor, and with every consumed entry fully
accounted at the consuming commit: pages not reallocated by that commit
are re-retired under its seq. A fully consumed head segment's page is
retired and `RPLHead` advances. A fully consumed chain resets both
fields to 0 only when the consuming commit reallocates the final
segment's page itself; otherwise re-retiring that page opens a new
tail, and the fields name it.

> Full accounting is what keeps the cursor 12 bytes: at every durable
> state, a consumed entry's pages are each reachable or re-listed, so
> recovery needs no consumed-set — everything at or after the cursor is
> free once the floor passes it, everything before it is accounted.

**REQ-reclaim-conservation** (invariant): At every durable state, every
page ever retired MUST be exactly one of: listed in the RPL at or after
the cursor, reallocated (reachable from the state's root or re-listed
after a later retirement), quarantined, or released (the allocation
frontier lowered past it at a commit point — REQ-maint-release). Never
lost, never listed twice.

**REQ-reclaim-quarantine** (behavior): RPL corruption MUST NOT fail an
open or halt the engine. The recovery walk validates each segment (type
byte, digest when enabled, entry-order sanity); at the first invalid
segment the chain is truncated: that segment and everything older is
quarantined, the leaked segment count is surfaced through the engine's
stats, and the next commit publishes the truncated chain. Quarantined
pages stay unreferenced until a leak-reclaim sweep (REQ-maint-sweep)
re-enters them.

**REQ-reclaim-close-drain** (behavior): Closing the engine MUST NOT
invalidate a live snapshot's borrowed slices: close completes only
after every pin releases — new acquisitions refuse once closing
begins, and the file is unmapped only after the last release. A
close that would otherwise hang on a leaked pin is the caller's
defect surfaced, never a torn read.

**REQ-reclaim-drop-tree** (behavior): Dropping a tree MUST, in one
commit, remove its registry entry and retire every page reachable from
its root — interior pages, leaf pages, key extents, value extents, and
sidecar pages of buffered branches — by structural walk, in time
proportional to the page count plus entry headers, never by per-key
deletion.

**REQ-reclaim-range-delete** (behavior): Deleting a key range MUST
remove every stored key in the half-open range and retire everything
the removal unreferences — whole subtrees strictly inside the range as
in drop-tree, plus the displaced entries, separators, and their
extents on the two boundary paths — with work proportional to the
retired pages plus the boundary paths' entries, never per-key
deletion of interior content; buffered writes addressed into the
range are discarded with it, and the surviving tree satisfies every
structural and bounds invariant.

> Extent references ride per-entry header flags, so finding them means
> walking each leaf's headers once — a decode pass, not a per-key
> descent-and-splice. A per-page extent marker could tighten this to
> pure page count at the cost of a wire change; the measured decode
> cost does not justify one.

## Maintenance

The three maintenance operations. Mutating maintenance (sweep,
compaction) rides the serialized write path and publishes through
ordinary commits — every reclamation invariant above applies to a
maintenance commit exactly as to any other. The scrub is read-only
over a pinned snapshot and rides nothing.

**REQ-maint-sweep** (behavior): A leak-reclaim sweep MUST re-enter
into reclamation exactly the allocated pages that are unreachable
from every acquirable state — not reachable from the current
committed roots, the anchor state's roots, or any pinned snapshot's
roots; not an RPL chain page; not listed in the RPL at or after the
cursor; not a meta page — and no others. The surfaced quarantine
count resets when a sweep completes — and never a page reachable
from any state a reader could still acquire.

> Copy-on-write makes the sweep sound: a state, once unreachable,
> never becomes reachable again — pins are acquired only against the
> newest published state, and recovery lands only on the anchor, so
> the union above is exactly the acquirable universe. The sweep runs
> on the write path, serialized against commits; pins taken while it
> walks land on the current state, whose reachable set it includes.

**REQ-maint-scrub** (behavior): A scrub MUST re-verify the stored
digest of every page and extent run reachable from the state it
pins — verification caches notwithstanding — mutate nothing, and
surface every mismatch without halting the engine.

**REQ-maint-compact** (behavior): A compaction step MUST relocate
live content off the file's tail — bounded by a caller budget — by
rewriting node pages through the ordinary copy-on-write path and
copying extent runs whole, updating every referent, retiring every
vacated page, preserving every structural, bounds, and reclamation
invariant, publishing as a normal commit, and never placing relocated
content at or above the step's target boundary — reclaimed entries
drawn there re-enter the log unconsumed, exactly the FIFO remainder
rule of REQ-reclaim-consume, while the step's commit machinery
(retired-page-log segments, the registry flush) allocates normally.

**REQ-maint-release** (behavior): When every page at and above a
boundary is free — reclaimed and held unallocated — a commit MAY
lower the allocation frontier to that boundary and shrink the file to
it. A released page leaves the reclamation ledger (its terminal
disposition under REQ-reclaim-conservation) and is thereafter beyond
the allocation frontier; readers never dereference at or above the
frontier, so the shrink invalidates nothing. The physical truncation
applies once a meta slot naming the lowered frontier is durable — the
commit's own slot in every-commit sync, the next checkpoint's in
anchored sync.

## Design decisions

| Decision | Choice | Rationale |
|---|---|---|
| Epoch identity | the commit `Seq` is the epoch; no separate counter | one total order already exists (REQ-core-commit-order); a second counter would be a redundant copy of it |
| Chain direction | backward links (`Prev`), meta-held head and tail | the walk is bounded by meta authority at both ends; a forward chain would need a terminator scan, fragile once reclaimed segment pages are reused |
| Tail growth | copy-on-write replacement of the open tail | in-place append could tear the durable chain's newest entries; replacement confines a torn write to the failed commit's own segment |
| Consumption | strict FIFO with re-retirement of unallocated remainders | the durable cursor stays two meta fields; no consumed-bitmap, no fixed point between the free structure and its own mutation |
| Entry width | fixed 20 bytes | `RPLHeadSkip` indexes by multiplication; runs already compress retirement clusters, so varint density is not worth losing random access |
| Anchor persistence | none — no meta field | meta slots are written only at anchor points, so a stored anchor would equal `Seq` in every slot |
| Allocation bitmap | none | high-water allocation plus the RPL covers the allocation state; a durable bitmap was the pre-spike sketch and is fully superseded |
| Maintenance scheduling | explicit per-operation calls; an optional engine-owned background loop composes them | the engine cannot rank consumer latency budgets; the loop is a thin scheduler over the same operations, and consumer-signal wiring is a composition concern |
| Pin counters | striped sequentially consistent counters, stripe chosen per acquisition, summed by every floor scan | one pin per read (the DNS shape) makes a single counter a shared cache line at high QPS; striping preserves REQ-reclaim-pin's total order verbatim — every stripe op is in it, and a scan reads every stripe |
| Release mechanism | frontier lowering over pool-held tail pages at commit points | releasing only pages already pulled from the log reuses the FIFO remainder rule — no chain surgery, and conservation stays a per-commit local argument |
