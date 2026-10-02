# A tree with one rotten extent is undroppable

Every retirement retires a run by a length its reference and its
typed head agree on (REQ-core-corruption-verdict's writer clause: a
walk whose outcome retires pages acts on page names and trusts no
single rotted field). A head that fails its digest, or disagrees
with its reference, is a verdict the operation surfaces — so `Drop`
and `DeleteRange` refuse the whole tree, exactly as a rotted leaf
already refuses them. What the consumer loses is the one operation
for discarding a damaged tree in place.

The two defensible answers, and the tradeoff the consumer sees:

- **Refuse, as now.** Corruption always surfaces as the sentinel; the
  tree stays until the medium is restored (the consumer contract's
  restore-or-report decision). A damaged tree cannot be discarded
  without a restore.
- **A lenient drop.** On a head's disagreement the drop skips that
  run — not retiring is always safe, the leak sweep reclaims
  unreferenced units — and reports the skipped run as a scrub-style
  fault instead of refusing. The drop succeeds; the fault reaches a
  report, not an error; a new verb or an option on Drop, specced as
  such.

Lands: user decision.
