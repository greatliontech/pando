# Absorption needs a size-aware path to large reclaimed runs

Lands: user decision.

The defrag step (REQ-maint-defrag) creates contiguous runs out of a
pin episode's stranded residual, and demand may consume them like
any run — yet the box measurements show zero absorption: the
post-release growth slope sits at trend and the ~377MB residual
persists unchanged with defrag on or off (16b and 16c pin=1m runs,
`comparebench/results/`), even as pin=0 throughput reached parity.

The mechanism, traced to the allocator's consumption model:

- Multi-page demand that the pool cannot serve calls `pullFree`,
  which pulls eligible log entries one at a time chasing a
  contiguous run — on a miss it drains the ENTIRE eligible backlog
  into the pool, and the unused remainder re-lists at the tail under
  the current seq. Every contiguity miss therefore resets the FIFO
  queue's order and re-stamps its eligibility.
- Single-page demand consumes the queue at exactly its refill rate
  (steady state: retirements in equals consumption out; the net
  frontier growth is the demand contiguity misses send around the
  queue entirely).
- A packed run re-listed at the tail must age queue-length batches
  to reach the cursor — and the recurring whole-queue resets (the
  workload's own misses, plus any maintenance drain) erase that
  aging continuously. The residual is stuck mid-queue structurally,
  regardless of how well it is packed.

Absorption therefore requires demand to FIND large reclaimed runs
without draining the queue: a size-aware index over reclaimable
space (size-classed free lists over the RPL, or an ordered run
index consulted before the frontier), replacing pull-until-fit as
the contiguity path. That is an allocator/reclamation design with
its own spec work — consumption order, conservation accounting, and
the FIFO cursor's meaning all move — and it subsumes the "queue
reset" cost of `pullFree`'s chase, which taxes every large
allocation today.

What stands meanwhile: pin-aware reclamation bounds a pin's cost
(during-pin slope ~1.6x trend, was 13x), the defrag duty is
throughput-free at the bootstrap cadence (pin=0 parity), and the
residual is bounded per episode — it accumulates across episodes
until this design lands.
