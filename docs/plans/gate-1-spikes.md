# Gate-1 spike plan

Derived from docs/issues/gate-1-spikes.md.

- [ ] 1. Pre-registration and triage: chunk-start gate over the issues
      ledger; `spike/gate1/RESULTS.md` skeleton with pre-registered
      questions, verdict criteria and fixed budgets, and the run
      protocol; trace schema defined and shared with protodb's
      recorder.
- [ ] 2. Synthetic trace generator matched to the brief's
      distributions: deterministic seeds, property tests over the
      generated streams.
- [ ] 3. Prototype pager and plain COW B+tree over the spike layouts:
      allocation, COW path copies, meta swap, fsync commit; map oracle,
      property tests, deterministic synthetic fixtures.
- [ ] 4. Epsilon buffering with the plain tree as differential oracle;
      dial at off, mid, high.
- [ ] 5. Instrumentation and rivals: physical-byte accounting
      (root-path copies, buffer flushes, meta swaps), commit-latency
      capture, trace player; Pebble rival harness with WAL, flush, and
      compaction accounting plus the stack view.
- [ ] 6. Spike 1 runs under the Hetzner protocol; verdict recorded.
- [ ] 7. Epoch reclamation and snapshot pinning in the prototype:
      free-page reuse, pins block reclaim, post-release reclaim.
- [ ] 8. Pin-schedule harness and the two Pebble arms (seqnum pass
      bar, EFOS bracket); growth-slope, reclaim-to-baseline, and
      write-latency capture.
- [ ] 9. Spike 2 runs; verdict recorded.
- [ ] 10. Close-out gate: disposition every open item, retarget
      `Lands:` lines (the real-trace re-run becomes a
      condition-triggered issue), delete this plan.
