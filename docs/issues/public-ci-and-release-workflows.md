# Public CI and release workflows

Lands: user decision.

Add GitHub Actions gate, next-Go, and `semrel` release workflows (`.github/workflows/`) when `pando` transitions from private development to public publication so private pushes do not consume hosted CI minutes. Benchmark and profile runs (`pew run`, `pew ab`) remain strictly local to dedicated benchmark hardware unless a self-hosted GitHub runner pinned to that machine is provisioned.
