#!/usr/bin/env bash
# The deterministic-simulation tier: the real engine in godst bubbles
# (crash schedules over the simulated host filesystem, seed-swept
# goroutine scheduling). Runs under the godst fork toolchain with cgo
# off and the dst build tag; the fork's GOROOT rides the binary.
#
#   scripts/test-dst.sh [extra go-test args]
set -euo pipefail

resolve_godst() {
  if [[ -n "${GODST:-}" ]]; then
    local candidate="$GODST"
    if [[ "$candidate" != */* ]]; then
      candidate="$(command -v "$candidate" 2>/dev/null || true)"
    fi
    if [[ -n "$candidate" && -f "$candidate" && -x "$candidate" ]]; then
      printf '%s/%s\n' "$(cd "$(dirname "$candidate")" && pwd)" "$(basename "$candidate")"
      return 0
    fi
    echo "godst toolchain not found at $GODST (set GODST to an executable go binary)" >&2
    return 1
  fi
  if [[ -f "$HOME/.local/godst/current/go/bin/go" && -x "$HOME/.local/godst/current/go/bin/go" ]]; then
    printf '%s\n' "$HOME/.local/godst/current/go/bin/go"
    return 0
  fi
  if command -v go >/dev/null 2>&1 && env -u GOROOT GOTOOLCHAIN=local go version 2>/dev/null | grep -q -- '-dst\.'; then
    command -v go
    return 0
  fi
  echo "godst toolchain not found (install greatliontech/godst or set GODST)" >&2
  return 1
}

GODST_BIN="$(resolve_godst)"
cd "$(dirname "$0")/.."
# GOTOOLCHAIN=local and unset GOROOT: the fork binary IS the wanted
# toolchain — an environment- or user-level toolchain pin would
# otherwise switch it to a standard release GOROOT lacking testing/simulation.
exec env -u GOROOT CGO_ENABLED=0 GOTOOLCHAIN=local "$GODST_BIN" test -tags dst -count=1 -timeout 600s -run 'TestDST' "$@" .
