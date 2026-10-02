# A tree with one unretirable extent is undroppable

Every retirement retires a run by a length its reference vouches
for — the frame it was read from re-verified at the copy or the
read (REQ-core-corruption-verdict's write clause) — and refuses a
run it cannot read whole; on a store without checksums, where no
digest vouches for the frame, the run's typed head must agree with
the reference as well. A run past the readable extent, or (without
checksums) a head that disagrees with its reference, is a verdict
the operation surfaces — so `Drop` and `DeleteRange` refuse the
whole tree, exactly as a node frame rotted after its verification
refuses them on a checksummed store. What the consumer loses is the
one operation for discarding a damaged tree in place.

The two defensible answers, and the tradeoff the consumer sees:

- **Refuse, as now.** Corruption always surfaces as the sentinel; the
  tree stays until the medium is restored (the consumer contract's
  restore-or-report decision). A damaged tree cannot be discarded
  without a restore.
- **A lenient drop.** On a refused run the drop skips it — not
  retiring is always safe, the leak sweep reclaims unreferenced
  units — and reports the skipped run as a scrub-style fault instead
  of refusing. The drop succeeds; the fault reaches a report, not an
  error; a new verb or an option on Drop, specced as such.

Lands: user decision.
