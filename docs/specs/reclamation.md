# Snapshots and storage reclamation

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
is the anchor. The floor is the interval rule's degenerate form (an
entry carrying the conservative unknown — defined below — is
reusable iff `RetireSeq ≤` floor) and the fast path when nothing is
pinned.

**conservative unknown** (term): `AllocSeq` 0 — the run is treated as
allocated before every seq, the widest interval REQ-reclaim-interval
can hold against a pin; degradation to it is always sound, never
precise. REQ-reclaim-alloc-tracking pins when a retirement records
it.

**established-safe empty interval** (term): `AllocSeq == RetireSeq` —
a run of same-batch retirees that no published state ever
referenced, so no pin can sit inside its interval and it is
reuse-eligible under any pin.

**live interval** (term): a retired page's `[alloc seq, retire seq)` —
the exact set of seqs whose states reference it under copy-on-write.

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

**REQ-reclaim-interval** (invariant): A retired page MUST NOT be
reallocated — its slot bytes rewritten — while its live interval
`[alloc seq, retire seq)` contains the anchor or any live snapshot's
seq. A page whose alloc seq is unknown carries the conservative
unknown: the interval then contains every seq at or below its retire
seq, which is exactly the conservative floor rule
(`retire seq ≤ reclaim floor`).

> This is the exact operational collapse of REQ-core-reclaim-safety
> (overview): under copy-on-write, a state at seq `s` references a
> retired page iff the page was alive at `s` — allocated at or before
> and retired after — so interval disjointness from the anchor and
> every pinned seq IS unreachability from every acquirable state. The
> floor rule is the degenerate case at alloc seq 0; pages born AFTER a
> pin (the churn while it lives) are invisible to that pin and
> reusable, which bounds a pin's retention cost by the pinned state's
> size rather than by churn x duration.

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

**REQ-reclaim-pin-release** (behavior): A live snapshot acquired for
the extent of one read closure MUST be released on every exit of that
closure — return, panic, and goroutine exit alike — so no pin outlives
the closure that acquired it.

> Such a pin is drained by its closure's exit, not counted by close:
> one that outlived its closure would surface nowhere — close would
> neither hang nor wait on it — while the reclaim floor held behind
> it forever.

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
seq — runs of consecutive allocation UNITS (file-format.md
§"Allocation units and node geometry"): a retired node retires its
whole unit run as one entry, and every count and id in this spec's
accounting is unit-denominated. A segment occupies one 4 KiB run of
units regardless of the database's unit size — segment capacity is
a durability-plane constant, not a per-tree property — and every
segment-count quantity around the log (the release hold-back
reserve, peel targets, tail-free probes) is denominated in
SEGMENTS, each costing a whole run of units: a finer unit must
never silently shrink a reserve sized in segments. Reporting
surfaces that count log storage report UNITS (one segment = one
whole run), the same denomination as every other storage stat. A
segment page (type `0x08`, little-endian):

| offset | field | meaning |
|---|---|---|
| 0 | `Type` | `0x08` |
| 1:2 | reserved | zero |
| 2:4 | `Count` u16 | entries in this segment |
| 4:8 | reserved | zero |
| 8:16 | `Prev` u64 | next segment toward the head; 0 = oldest |
| 16:16+28·`Count` | entries | fixed 28-byte records, append-ordered |

Entry: `RetireSeq` u64 at 0, `First` u64 at 8, `Count` u32 at 16,
`AllocSeq` u64 at 20 — one
run of `Count` consecutive pages retired at `RetireSeq`, every page of
the run allocated at `AllocSeq` (0 = the conservative unknown; a run
whose pages were born at different seqs records the OLDEST, which
only widens the interval). `Count` bit 31 is the
CONSUMED-marker discriminator (REQ-reclaim-targeted): set, the entry
is a marker — its low 31 bits carry the target's count and its
`AllocSeq` field carries the target's retire seq; clear in every
ordinary entry. A count of 0 — the masked count, for markers — is
malformed, as is a marker whose target retire seq is not strictly
below its own `RetireSeq` (a real take's target is durably listed
by an earlier commit; for ordinary entries `AllocSeq == RetireSeq`
stays meaningful as the established-safe empty interval). Entries
are non-decreasing in
`RetireSeq` along the chain from head to tail — markers carry the
consuming commit's seq, so they order like any entry. Segments carry the
trailing page digest when checksums are enabled. The meta slot is the
sole authority on the chain's extent: `RPLHead` and `RPLTail` bound the
walk (tail to head via `Prev`), and no terminator or byte-scan is ever
consulted. Sealed segments are immutable; the open tail is extended by
copy-on-write replacement — the commit builds a new tail holding the
old tail's unconsumed entries plus its own, retires the old tail page
within the new tail's entries, and publishes the new tail id — or, when
the old tail is full, seals it WITHOUT writing it — a full segment
is self-describing by its `Count`, and the fresh tail's `Prev` does
the linking, so sealing issues no write into committed bytes
(REQ-format-block-cohort's exemption stays unique to the meta
slot) — and links a fresh tail to it.

> Tail replacement over in-place append: a torn tail write can then
> damage only the segment the failed commit introduced, never the chain
> the fallback slot references, and page immutability stays
> unconditional. The anchored floor protects the fallback chain
> end-to-end: a replaced tail's page cannot be reused until the meta
> that stopped referencing it is itself the anchor.

**REQ-reclaim-targeted** (invariant): Demand for a contiguous run
that FIFO consumption cannot serve — the chase from the cursor
ended without contiguity at the blocked-entry budget, the ONE early
stop that leaves reachable listed entries unexamined (chain order
makes the anchor stop's remainder uniformly ineligible, and
eligibility exhaustion leaves none); the chase itself is UNBOUNDED
in entries, because at no-pin steady state the drain serving a miss
is also the free-space coalescer (pulled singles re-list sorted,
and adjacency merges) and the backlog's governor — MAY be served by
TARGETED consumption: taking one LISTED entry
(REQ-reclaim-conservation's marker-aware sense) of at least the
demanded size from the region the chase could not reach. Selection
is at most one pass over that region per miss — the cost class of
the failed chase itself; a memoized outcome may stand in for the
pass — choosing the lowest-first sufficient VALID
candidate: listed at or after the consuming commit's cursor
position, unsuppressed, count at least the demand, the demand
placeable in some servable SUBRANGE of the candidate under the
allocation bars binding THIS allocation — a bar interior to a run
splits it into servable subranges, and the block-cohort serving
rule (file-format.md §"Allocation units and node geometry") is one
such bar; validity requires only that
some subrange fits the demand
— judged by the same rule that will place the pages, so a
placement exempt from a circuit's bar (REQ-maint-defrag's
compaction exemption) is judged exempt here too; a candidate whose
raw count suffices but none of whose servable subranges fits the
demand would consume an entry and absorb nothing — and eligible
under REQ-reclaim-interval exactly as any reuse. Lowest-first is
the pool's own demand order, a heuristic rather than an invariant
(any listed eligible entry is a lawful target) and deliberately
NOT a size preference: an order deferring packs behind other
sufficient candidates would starve their absorption exactly as
REQ-maint-defrag forbids, and partial consumption leaves the
remainder contiguous and still a pack. A demand no candidate
satisfies falls through to the allocation frontier. A targeted take consumes its entry WHOLE through the
ordinary consumption machinery: its pages enter the free pool and
are placed by the ordinary placement path — targeted consumption
changes WHICH entry is consumed, never how consumed pages are
placed or accounted, so every allocation bar and pack-ledger rule
applies — and the unallocated remainder is re-listed under the
consuming commit's seq as an established-safe free run, exactly
REQ-reclaim-consume's full accounting. The take is recorded
durably by a CONSUMED MARKER: an entry appended among the consuming
commit's own entries in its tail segment — a sealed segment is
NEVER rewritten — carrying the consuming commit's seq as
`RetireSeq` (chain order is preserved), the target's `First`, the
target's count with the CONSUMED bit set (`Count` bit 31,
REQ-reclaim-log), and the target's retire seq in the `AllocSeq`
field: the marker names its target by the full triple (retire seq,
first, count), so a rebirth of the same run at a later seq cannot
collide. A marker LISTS NO PAGES: it is invisible to every
listed-page walk — backlog accounting, tail-reclaimability probes,
the sweep's universe — and the cursor reaching a marker advances
past it consuming nothing and charging no budget. The marker test
precedes the interval test: a marker-named entry is never
reallocated, never blocked-cycled, never re-listed. A take's
suppression is effective IMMEDIATELY for the consuming batch: a
pending marker joins the marker set every walk the durable marker
binds and every revalidation consults — the durable marker is that same fact
persisted at compose — so neither the batch's own cursor walks
(demand, a maintenance drain, the segment-storage peel) nor a
second targeted take can consume a taken target. The pending set
is batch-local consumption state at savepoint granularity exactly
as the pool and the cursor: a savepoint captures it, a rollback
restores the captured set — un-suppressing the target together
with the un-pulling of the pages the take pooled — and a batch
abort discards it whole; suppression holds from the take until the
take is published (its marker durable) or rolled back with the
pull it recorded. A marker persists until the cursor consumes past it
(the no-op advance above); the open-tail rebuild is free to omit a
carried marker whose target the durable cursor has passed — sealed segments
are never rewritten, so a sealed marker's slot is reclaimed only
with its segment — and the live marker population is therefore
bounded by the targeted takes of one cursor lap, each occupying one
entry slot.

> Marker soundness leans on REQ-reclaim-quarantine's direction: a
> marker is strictly newer than its target, and quarantine truncates
> the invalid segment AND EVERYTHING OLDER, so no reachable recovery
> keeps a target while losing its marker (the double-allocation
> direction); a dangling marker — target quarantined away — is
> inert, a leak at worst. A quarantine refinement that skipped an
> invalid segment in place would silently break this. Dropping a
> marker at cursor arrival is sound by the same chain-order
> structure: the marker's consuming seq exceeds its target's retire
> seq and entries are non-decreasing, so the target sits
> positionally before the marker and the cursor has always passed
> (skipped) the target first — a dropped marker can never resurrect
> one. Ordering markers by target seq, or carrying one ahead of its
> target, would break both arguments silently.
>
> Bounding the chase was tried and measured out: the bound's
> replacement machinery dominated the no-pin per-batch profile (the
> measurement rides the landing commit) while the unbounded drain it
> displaced was already the free-space coalescer and the backlog's
> governor — and the bound bought nothing, because aging is
> irrelevant to targeting, which serves a pack the commit after it
> lists regardless of queue position. What FIFO genuinely
> cannot reach is the blocked-budget stop's remainder — a pin era's
> blocked backlog shadowing everything listed beyond it — and that
> region is targeting's whole domain; the other early stops leave
> nothing valid (non-decreasing chain order puts every entry beyond
> an anchor stop above the anchor too), which is why they do not
> trigger. An in-memory size INDEX over that
> region is a legal pure accelerator of the selection pass — never
> trusted without validation against the chain — and the degenerate
> accelerator is the direct scan itself: index loss or staleness
> changes performance, never soundness. The zero-wire-change
> alternative — splitting a target inside the open tail at compose —
> was rejected on coverage: under churn the tail seals within a few
> commits, putting most of the backlog out of reach.

**REQ-reclaim-consume** (invariant): Reuse MUST consume RPL entries in
log order from the cursor (`RPLHead`, `RPLHeadSkip` — entries of the
head segment already consumed) — marker-recorded targeted takes
(REQ-reclaim-targeted) alone excepted — never REUSING an entry whose interval
`[AllocSeq, RetireSeq)` contains the anchor or a live snapshot's seq
(REQ-reclaim-interval), and with every consumed entry fully accounted
at the consuming commit: pages not reallocated by that commit are
re-retired under its seq. A BLOCKED entry — one the interval rule
refuses — is consumed by re-listing alone: its pages are re-retired
under the consuming commit's seq WITH THEIR ORIGINAL `AllocSeq`
preserved, so the interval survives the cycle and the entry becomes
reusable when the covering pin releases — save that an
established-safe entry (`AllocSeq` at or past its retire seq, the
empty interval) re-lists EMPTY under the consuming seq: carrying an
old alloc under a newer seq would fabricate a widening interval on
pages some committed state already established as free, and later
pins would wrongly block them. Consumption remains FIFO
save the targeted exception; blocked entries cycle to the tail rather
than being skipped in place, so the only consumed-state outside the
cursor rides the chain itself as markers and the cursor stays two meta
fields. A fixed per-commit budget on relocated blocked entries is
in-contract: exhausting it stops that commit's consumption early,
leaving the remainder listed at the cursor, so FIFO and conservation
are unaffected and the re-listed bytes a commit adds to its fresh
segment are bounded by budget x entry size. The contiguity chase
itself is unbounded in entries — its drain doubles as the
free-space coalescer and the backlog's governor
(REQ-reclaim-targeted records the measurement) — so only the
blocked budget and the anchor stop end consumption early. A fully consumed head
segment's page is
retired and `RPLHead` advances. A fully consumed chain resets both
fields to 0 only when the consuming commit reallocates the final
segment's page itself; otherwise re-retiring that page opens a new
tail, and the fields name it.

> Full accounting is what keeps the cursor 12 bytes: at every durable
> state, a consumed entry's pages are each reachable or re-listed, so
> recovery needs no consumed-set beyond the markers riding the chain —
> everything at or after the cursor that no marker names is free once
> the floor passes it, everything before it is accounted.

**REQ-reclaim-backlog** (behavior): The engine MUST report
`ReclaimBacklogUnits`, the retired-page log's listed units awaiting
reuse or release at the last published state, pin-blocked entries
included, as an instantaneous count in units — and beside it the
allocation frontier in units at that same state (`FrontierUnits`)
and the mapping bound in units (`MaxSizeUnits`, the configured
bound over the unit size, rounded down), the ceiling the frontier
obeys, so a space level is a quotient of engine-served numbers; the
engine's response to a growing backlog is the maintenance loop's
objectives, and the consumer's levers are its pin cadence, its churn
pacing and the loop's sizing.

> The engine owns the truth of its frontier. The file's size is not
> the frontier — it lags a release and holds a grow no state has
> published — and a consumer deriving a level from it couples the
> level to an engine internal that drifts, so a space level is a
> quotient of the served numbers alone.

**REQ-reclaim-space-edges** (behavior): The backlog's hard edges —
the allocation frontier's growth refused by the disk or by the
mapping bound (MaxSize) — MUST each be refused as that edge's own
public error, never a corruption verdict: the disk's refusal
(`ErrNoSpace`) surfaces where the filesystem allocates — at the
batch's commit, every update of the batch failing with it, whether
the slab write or the data barrier answers (a window whose
allocation is refused has fallen back to slab buffers; on a
filesystem whose allocation is copy-on-write the write fault or its
writeback reserves the space and meets the full disk, outside any
error the slab path returns, so the engine takes the slab path
where it detects such a filesystem by type and where the consumer
declares one it cannot see — `Windows` off — and the window path
only where a consumer guarantees the space or accepts the fault,
any other policy value refused at open); at creation
the create failing with it, the path left absent
(REQ-core-create), and at recovery the open failing with it — and
the mapping bound's (`ErrMaxSize`; the bound in units reported as
`MaxSizeUnits` beside the frontier, REQ-reclaim-backlog) at the
batch's commit likewise, and at a creation or
an open whose frontier — the fresh file's meta region, or the
recovered one — exceeds its bound as a configuration refusal, the
creation's path left absent;
neither latches, except a refusal met by the slot write or its
barrier, which is the fault latch's — `ErrFaulted` wrapping the
edge's error — as the failed-barrier clause states.

**REQ-reclaim-reuse-count** (behavior): `ReusedUnits` MUST count the
units served to allocations from the retired-page log this open —
served, not acquired: a listed run pulled whole whose tail is
flushed back contributes the served units alone.

**REQ-reclaim-alloc-tracking** (behavior): The engine MUST record the
alloc seq of pages allocated while any LAGGING pin is live — a pin
whose seq is below the reclaim anchor, the only kind the interval
rule can unblock — including rebirth through reuse — and write it
into their retirement entries — per UNIT; an entry carries its
units' OLDEST recorded seq (REQ-reclaim-log), so one unrecorded unit
makes the whole entry conservative. The unused remainder of a
block-rounded acquisition (REQ-format-block-cohort) that the batch
flushes as a retire records its true seq like any allocation: such a
remainder never outlives its acquiring batch, so its interval is
empty and no pin ever blocks its reuse. A unit's retirement entry
records the conservative unknown for it exactly when, at the
retirement that first lists it, the live tracking window holds no
record for it: allocation while tracking was off or in a window
since closed, and allocations a rollback discards before
publication — retired by their own batch, never referenced by any
state, their records deleted with the rollback. A BLOCKED entry
re-listed under REQ-reclaim-consume keeps the `AllocSeq` it was
listed with — a window closing after the listing never degrades
it. Tracking state is in-memory only: after a crash every recovered
entry keeps whatever `AllocSeq` it persisted, and units the live
window did not record at their retirement degrade to the
conservative floor rule, never to unsoundness.

> Gating on lagging pins rather than pin existence keeps pure read
> load (hot Views pin the newest published state, whose seq no
> consumable entry's interval contains) from paying for a map it can
> never use; the map's memory is O(live units the current window
> recorded) — entries leave it at retirement, a rollback or abort
> deletes what it discards, and the window's close clears it whole,
> so a record exists only while a live window has recorded its unit
> and the unit is unretired. With no lagging pins the interval rule
> degenerates to the floor rule and needs no alloc data.
> A same-batch retiree can never be referenced by a pinned state
> (pins pin published states only), which is why the flushed
> remainder's empty interval is sound and the rollback-discard's 0
> is merely conservative, never necessary for safety.

**REQ-reclaim-conservation** (invariant): At every durable state, every
page ever retired MUST be exactly one of: LISTED in the RPL — named by
an entry at or after the cursor that no marker in the chain
(REQ-reclaim-targeted) names — reallocated (reachable from the state's
root or re-listed
after a later retirement), quarantined, or released (the allocation
frontier lowered past it at a commit point — REQ-maint-release). Never
lost, never listed twice. Every "listed at or after the cursor" in
this spec means this marker-aware sense.

**REQ-reclaim-quarantine** (behavior): RPL corruption MUST NOT fail an
open or halt the engine. The recovery walk validates each segment (type
byte, digest when enabled, entry-order sanity); at the first invalid
segment the chain is truncated: that segment and everything older is
quarantined, the truncation is surfaced through the engine's stats as
a count of truncations — the chain past the cut is untrustworthy, so
the segments it leaked are never counted as segments; the sweep
re-enters their units among every other leaked unit — and the next
commit publishes the truncated chain. Quarantined
pages stay unreferenced until a leak-reclaim sweep (REQ-maint-sweep)
re-enters them.

**REQ-reclaim-close-drain** (behavior): Closing the engine MUST NOT
invalidate a live snapshot's borrowed slices: close completes only
after every pin releases — new acquisitions refuse, without waiting
on the close, once closing begins (a close still waiting on live
closures included), and the file is unmapped only after the last
release. A
close that would otherwise hang on a leaked pin is the caller's
defect surfaced, never a torn read.

**REQ-reclaim-drop-tree** (behavior): Dropping a tree MUST, in one
commit, remove its registry entry and retire every page reachable from
its root — interior pages, leaf pages, key extents, value extents, and
sidecar pages of buffered branches — by structural walk, in time
proportional to the page count plus entry headers, never by per-key
deletion. The walk re-verifies every frame it reads page names from —
verification caches notwithstanding, since the pages it retires are
named by those frames' content — and a mismatch refuses the drop with
the fault, nothing retired: a frame rotted after its verification
names no page of another tree to a retirement.

**REQ-reclaim-drop-lenient** (behavior): A lenient drop MUST, in one
commit, remove the tree's registry entry and retire exactly what the
drop's judged walk vouches for, each frame once, skipping — never
retiring — whatever it cannot: a node or sidecar frame the judge
rejects or the walk cannot read, with everything beneath it; an
extent run a retirement refuses; a frame reached twice through a
rotted pointer, neither retired again nor descended; the whole tree,
when its root is refused; the walk's remainder, when the depth bound
ends it, what it retired before the bound staying retired; a page
the walk accepted but could not
parse is retired itself, what the failed parse named left unreached;
where every skipped page or run is reported with its verdict and the
units it names that went unretired (a signal, not a measure: the
pages beneath a skipped frame are not counted, a rotted reference
counts as it reads), a drop with any fault is recorded against its
commit as a leak signal — its units surfaced through the engine's
stats — that arms the background loop's sweep as the quarantine
count does and outlives the open (the drop's commit marks the meta
— a clone image carries the mark from its making, its holes being
exactly such units, REQ-core-clone — a settling sweep's commit
clears the mark, and an open with the mark standing arms the sweep,
its units unknown), and the record clears
only when a sweep completes over acquirable states none of which
precedes the drop's commit: the
skipped units are then the sweep's complement, while a sweep over an
older state that still reaches the tree settles nothing of it,
marking those units reachable or refusing with the fault where a
frame rotted, and the signal stands for the loop's next sweep.

> The strict drop's refusal leaves a damaged tree undroppable in
> place; a restore is the only exit. The lenient drop loses nothing
> the refusal keeps — the fault still surfaces, as a report instead
> of an error — retires nothing the walk could not vouch for, and
> hands the rest to the one mechanism that reclaims without naming
> pages: the sweep's complement over the allocated units. The signal
> is what makes the sweep happen: the loop sweeps on surfaced leaks
> alone, and a skip left unsurfaced would leak until an explicit
> sweep. The signal is settled by the states a sweep marked, not by
> the sweep's completion alone: a state older than the drop still
> reaches the tree, and a sweep over it marks the skipped units as
> live (a refused run's frames are sound) or refuses where a frame
> rotted — either way reclaiming nothing of them, so a signal
> cleared by that sweep would leak them once the state drains. A
> frame reached twice is a pointer rotted to a frame already walked
> — on a store without checksums the judge cannot see it — and a
> walk that retired or descended it again would retire frames
> many times over.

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
cursor (REQ-reclaim-conservation's marker-aware sense); not in the
meta region — and no others. Reachability marking covers EVERY unit of
every reached run — a node marks its whole unit run, an extent run
and an RPL segment likewise — and the leak complement is taken over
units: a head-only marking would classify a live run's tail units
as leaked and reclaim them under committed data. The marking
re-verifies every node frame it reads — verification caches
notwithstanding, since its marks derive from those frames'
content — and a mismatch ends the sweep with the fault and nothing
re-entered. The surfaced quarantine count resets when a sweep
completes, and a lenient drop's signal when the sweep marked no
state older than the drop's commit (REQ-reclaim-drop-lenient) — and
never a page reachable from any state a reader could still acquire.

> Copy-on-write makes the sweep sound: a state, once unreachable,
> never becomes reachable again — pins are acquired only against the
> newest published state, and recovery lands only on the anchor, so
> the union above is exactly the acquirable universe. The sweep runs
> on the write path, serialized against commits; pins taken while it
> walks land on the current state, whose reachable set it includes.

**REQ-maint-scrub** (behavior): A scrub MUST re-verify the stored
digest of every node and extent run reachable from the state it
pins — whole runs, per the reach-marking granularity above, a
multi-unit node's verification charging its WHOLE unit run to the
scrub counters exactly as relocation charges its budget —
verification caches notwithstanding — mutate nothing, and
surface every mismatch without halting the engine. A registry page
the scrub's own verdict rejects reports the records it carries as
unverified — none is served, no tree under it is reached through
it — and the scrub continues over the registry's other pages; the
registry's root rejected is the one exception, the pass returning
its error with nothing reachable.

**REQ-maint-compact** (behavior): A compaction step MUST relocate
live content off the file's tail — bounded by a caller budget
denominated in UNITS — a relocated node charges its WHOLE unit
run against the budget and the relocation counters, so the bound
stays byte-proportional at every node size (walk counts that
count nodes say so where they appear) — save
that the budget alone never keeps a step from relocating an item
larger than the whole budget: AT MOST ONE such item per step is
admitted whole, exactly where the strict budget would otherwise
refuse it (refusing it at every step forever would pin the frontier
above it; the step's cost bound is then the budget plus that one
item, and every other case keeps the budget strict) — by
rewriting node pages through the ordinary copy-on-write path and
copying extent runs whole, updating every referent, retiring every
vacated page — every copy it takes re-verified at the copy,
verification caches notwithstanding, so no page named by a frame
rotted after its verification is relocated or retired by a commit, a
mismatch ending the step with the fault — preserving every
structural, bounds, and reclamation invariant, publishing as a
normal commit, and never placing relocated
content at or above the step's target boundary — reclaimed entries
drawn there re-enter the log unconsumed, exactly the FIFO remainder
rule of REQ-reclaim-consume, while the step's commit machinery
(retired-page-log segments, the registry flush) allocates normally.

> The escalation binds every consumer of the relocation machinery —
> the defrag circuit's slices included (a window straddled by an
> oversized run otherwise wedges its circuit) — and an item the
> free space cannot host is still refused by space, never by the
> budget alone. The escalated item's placement check consults
> ALREADY-POOLED space only — it never pulls the log (a per-step
> log-draining probe for a permanently unplaceable item would
> re-list the whole backlog every step forever; the ordinary drain
> cadence is what surfaces the log into the pool, and the
> escalation gets its shot each bootstrap window). An item larger
> than every contiguous free region below the step's bound is
> refused by space at every step: the file's compaction floor under
> a given bound is its largest run unplaceable below that bound —
> an allocator-inherent limit, unlocked only when churn frees a
> larger gap.

**REQ-maint-defrag** (behavior): Defragmentation MUST convert
stranded fragmented free space into contiguous reusable runs, as an
incremental CIRCUIT: a circuit chooses a bounded set of target
windows of the page-id space, bars allocation into them for the
circuit's duration, and advances over the tree set in slices — each
slice bounded by the caller budget in relocated pages and in visited
nodes, publishing as a normal commit — relocating every chosen
window's live content out through exactly REQ-maint-compact's
machinery (ordinary copy-on-write rewrites, extent runs copied
whole, referents updated, vacated pages retired). At circuit
completion, each window verified wholly reclaimable is re-entered
into the log under the completing commit's seq unified — its pages
in one entry class, so adjacency coalesces into single entries
(merged entries carry the OLDEST member's alloc seq — the
conservative widening REQ-reclaim-log already mandates; an
established-safe free page re-entered this way trades immediate
eligibility for contiguity, never soundness) — and a window not
wholly reclaimable at completion is released unmarked and
re-qualifies. The circuit's allocation bar binds ordinary demand,
the walk's own placement, and the slices' commit machinery (a
segment page landing in a window would hole its pack);
REQ-maint-compact's placement alone is exempt — a window compaction
allocates into fails verification and re-qualifies, where barring
compaction would starve its releases self-lockingly. A slice
interrupted anywhere (crash, abort, concurrent mutation staling its
resume position) degrades only the circuit's coverage, never any
reclamation invariant: the walk relocates and never lists, and the
completion check is what admits a window to the packed state. A
circuit may be ABANDONED whole — a pin's arrival, the maintenance
loop stopping, a wedge or duration bound — dropping the bar with
the same guarantee. At circuit completion a verified window's
pages are listed as contiguous runs — servable to multi-page demand
once eligible under REQ-reclaim-interval. A step's own placement preserves earlier
packs: relocation destinations fill the smallest fitting servable
subranges (an allocation bar interior to a free run splits it into
several; the preservation binds those subranges exactly as it binds
whole runs), never breaking a larger one while a smaller serves, so
contiguity once created survives later steps and repeated steps over
a quiescent database terminate at no-pack-worthy-window — completed
packs are progress the cadence can trust. The preservation binds the
defrag step ALONE: to every other consumer — demand allocation and
REQ-maint-compact's below-bound placement alike — a pack is ordinary
reclaimable space, served exactly like any run; its ABSORPTION is
its consumption, and any preference deferring packs behind other
free sources starves that absorption (transient churn always
supplies a competitor). Partial consumption re-opens only the
consumed range — the remainder run is still contiguous and still a
pack. An absolute bar would starve compaction, whose placement pool
is exactly the packed low space. The step's commit
machinery (retired-page-log segments, the registry flush) allocates
normally, as in REQ-maint-compact. Bounded by the caller budget;
publishes as a normal commit; every reclamation invariant applies.

> Fragmentation is the one thing FIFO re-listing cannot heal:
> batch-side coalescing merges only ids adjacent in page-id space,
> and stranded singles (pin-era churn's residue) have no adjacency
> to merge. Relocation is what CREATES adjacency; the unified
> re-entry is what keeps the vacated and already-free pages in one
> entry class so the created adjacency survives into the log. This
> is also what restores a reachable objective to maintenance
> scheduling: with contiguous runs re-entering service, multi-page
> demand stops falling through to the allocation frontier, and a
> quiescent tail becomes releasable again.

**REQ-maint-loop** (behavior): The engine-owned background loop MUST
schedule each maintenance objective by that objective's own
attainability and progress — a frontier RELEASE (progressed by
released pages; probed by tail reclaimability, a conservative probe
whose false negatives cost cadence, never correctness) and a PACK
(probed by pack-worthy-window existence; progressed by marked
windows; deferred while a live pin would block the pack's
re-entry) — running the RELEASE at full cadence while it progresses
or its probe holds and declining it to a bootstrap cadence
otherwise; gating the pack's circuit STARTS at bootstrap cadence
always, acceleration alone excepted (a start per tick whenever a
fragmented window exists is the measured per-tick-packing collapse;
an in-flight circuit's slices advance every tick regardless, since
stretching them multiplies its allocation bar's tenure) — and
ACCELERATING the pack and release
duties alone: whole ordinary steps batched within a tick, each its
own commit, never a tick-rate change and at most the
bootstrap-window factor above the configured cadence, with every
other duty's schedule untouched. Acceleration arms on the release
of a LAGGING pin — one whose life actually blocked entries, the
same distinction alloc tracking gates on — or at open (a prior
lifetime's residue), is sustained only by progress (a completed
circuit that marked nothing, or a chooser with no target, stands it
down), and expires after a bounded quantity of accelerated work per
arming regardless — re-armed only by a new edge. Idle is always
measured against the objective, never against motion; explicit
per-operation calls stay unconditional, amortizing their own drain
cadence over their own counters, un-shiftable by loop ticks.

> The bounds this pins were each measured: motion-as-progress
> re-arms a relocation treadmill under steady churn, and per-tick
> packing of transient fragmentation collapsed throughput at scale
> — which is why acceleration is EDGE-ARMED on lagging-pin release
> and PROGRESS-SUSTAINED with a per-arming expiry. Pin-per-read
> consumers release NON-lagging pins at read rate, so an any-pin
> edge would arm continuously and churn fragmentation packs well
> enough that progress alone would never stand it down; the lagging
> distinction — a pin that actually blocked entries is the only
> kind that strands a residue — makes the trigger unfireable under
> pure read-plus-churn load, and the expiry bounds the costly mode
> per arming even against a wrong edge. Acceleration is never
> ARMED from chooser output — chooser persistence INVERTS under
> successful packing (marked windows leave the candidate set, so
> success empties the intersection and failure sustains it);
> chooser emptiness serves only the conservative stand-down. The
> fixed bootstrap cadence drains a pin episode's residue at
> CompactBudget / (bootstrap-window x Interval) — days per episode
> at the engine defaults; accelerated batching multiplies the rate
> by the bootstrap window, landing the measured residue under an
> hour at those defaults. Consumers with tighter episode cadences
> size Interval and CompactBudget to their gap.

**REQ-maint-loop-failure** (behavior): An operation the background
loop runs that fails MUST count in `MaintErrors`, and a sweep, or a
compaction or defragmentation step, refused on a corruption verdict
is re-run by the loop at its bootstrap cadence rather than every
tick — a sweep's verdict can change only when the acquirable states
do (a publish, a pin's release, an anchor's advance), a step's only
when the rotten frame is rewritten or its tree dropped, and the
cadence bounds what a standing fault costs in marking or walking.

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
| Consumption | FIFO with re-retirement of unallocated remainders; marker-recorded targeted takes as the exception | the durable cursor stays two meta fields; no consumed-bitmap, no fixed point between the free structure and its own mutation |
| Entry width | fixed 28 bytes | `RPLHeadSkip` indexes by multiplication; runs already compress retirement clusters, so varint density is not worth losing random access |
| Targeted consumption | append-only consumed markers in the consuming tail; selection by direct scan of the blocked-stop remainder, an in-memory index as optional accelerator | sealed immutability plus backward links make any interior rewrite cascade tailward; a durable consumed-set or index would unbound the 12-byte cursor; a marker dies as the cursor passes it — one cursor lap at most |
| Anchor persistence | none — no meta field | meta slots are written only at anchor points, so a stored anchor would equal `Seq` in every slot |
| Allocation bitmap | none | high-water allocation plus the RPL covers the allocation state; a durable bitmap was the pre-spike sketch and is fully superseded |
| Maintenance scheduling | explicit per-operation calls; an optional engine-owned background loop composes them | the engine cannot rank consumer latency budgets; the loop is a thin scheduler over the same operations, and consumer-signal wiring is a composition concern |
| Pin counters | striped sequentially consistent counters, stripe chosen per acquisition, summed by every floor scan | one pin per read (the DNS shape) makes a single counter a shared cache line at high QPS; striping preserves REQ-reclaim-pin's total order verbatim — every stripe op is in it, a scan reads every stripe, and a release lands on its acquire's stripe, so no stripe a scan reads is ever below zero: the sum never falls below the pins acquired before the scan began and still held (a pin acquired after the scan passed its stripe is ordered by pin-then-revalidate, not by the sum) |
| Pin-aware reuse | interval rule over per-entry `AllocSeq`, blocked entries re-listed FIFO | the exact collapse of reachability under COW; re-listing reuses the full-accounting primitive, so no consumed-set and the cursor stays 12 bytes; the blocked set is bounded by the pinned state's size plus retirements carrying the conservative unknown, not churn x duration |
| Alloc-seq provenance | in-memory map, recorded only while a lagging pin lives; absence lists the conservative unknown | always-on tracking would cost frontier-sized memory for a benefit that exists only under pins; the conservative unknown degrades to the floor rule, never to unsoundness |
| Release mechanism | frontier lowering over pool-held tail pages at commit points | releasing only pages already pulled from the log reuses the FIFO remainder rule — no chain surgery, and conservation stays a per-commit local argument |
