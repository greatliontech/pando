# The witness pass — bind the built suite, settle property-versus-example per requirement

Surfaced by the check-green chunk's review: 61 requirements sit
behind coverage gaps, 45 of them carrying a placeholder reason, their
witnesses unbound or example-grade (the other 16 keep true reasons:
the paper-design history-store and strategy-seam gaps, and the
"example pins bound" gaps). Two classes:

- **Built behavior with no bound witness.** Requirements whose gap
  once said "not yet built" while the mechanism landed long ago —
  the reclaim tier (drop-tree, sync modes, quarantine, conservation,
  anchor, consume, pin), the zero-copy borrow, the file head and page
  header encodings, the overflow head, the block cohort — and whose
  check row reads "needs an executed witness". The suite already
  exercises them; nothing is bound.
- **Example-grade witnesses under a property-class kind.** Invariant
  and structural requirements whose bound witnesses the checker
  classifies example-grade (no property driver or analyzer call in
  the bound body): the batch contract, copy-on-write, commit order and
  atomicity, snapshot isolation, reclaim safety, key neutrality, the
  no-merge surface, write completeness (its bound test is a
  hand-driven randomized oracle over the split's pivot choice), and
  the wire-tier invariants.

The pass walks every gapped requirement once: bind the existing
tests that witness it (bodies read, per clause); for a property-class
kind, either land a property driver (rapid) or an analyzer proof
where the for-all claim is checkable, or attest the downgrade with
the reason example anchors suffice (the encoding ladder governs:
never weaker when stronger is available); then retract the gap. A
requirement the pass cannot cover keeps its gap with a true reason
and a checkable trigger.

Until the pass lands, the affected gap records carry the one true
reason ("built; the witness pass binds the suite and settles the
witness class") in place of the stale text.

Lands: 12 (docs/plans/consumer-asks.md — its own chunk before the
plan's close-out; the check gate is the acceptance).
