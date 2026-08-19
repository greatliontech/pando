# Comparison-suite results: the pando arm

Raw pandoarm outputs, one file per run; every knob that shaped a run
is echoed inside its file (self-describing per the harness contract).
Collected on the quiet box (Hetzner AMD Ryzen 5 3600, /root/pando-git
at the engine commit named in each collection's commit message). The
Pebble-arm results land beside these when that arm exists; the swap
decision is reasoned from the joint table per
docs/issues/pebble-comparison.md.

- m1-*: Measurement 1 (write amplification, durable-semantics commit
  latency, throughput) across the epsilon dial and the sync posture.
- m2-*: Measurement 2 (space amplification under a long-lived pin)
  at the charter's 1/5/15-minute schedule, maintenance active.

Headline (pando, 4K pages, anchored/64 unless named):
write amp 16.0-19.4 across the epsilon dial at 90% version-append;
fsync-per-commit costs 8.8x throughput vs anchored; a pin costs the
full write rate in growth (~400KB/batch vs ~45KB trend) and slows the
write path 3-7x while held; post-release the engine returns to trend
with sub-GB residual still being trimmed.
