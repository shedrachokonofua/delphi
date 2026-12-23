#!/usr/bin/env bash
# Formal checks at the MR bound (docs: extensions/pg_delphi/docs/invariants.md).
#   verify.sh go      exhaustive Go model, rapid, fuzz seeds
#   verify.sh model   Quint simulation of the protocol spec and its two mutations
set -euo pipefail

quint_run() {
  npx -y @informalsystems/quint@0.35.0 run extensions/pg_delphi/spec/pg_delphi.qnt \
    --invariant=safety --max-steps=40 --max-samples=20000 "$@"
}

# A mutation counts as caught only on an actual invariant violation, not on any failure.
must_violate() {
  local out
  out=$(quint_run --main="$1" 2>&1) || true
  if ! grep -q "Invariant violated" <<<"$out"; then
    printf '%s\nmutation %s NOT caught\n' "$out" "$1" >&2
    return 1
  fi
  echo "mutation $1 caught"
}

case "${1:-}" in
  go)
    go test ./internal/ingest -run 'Verification|Property|Fuzz' -count=1 -rapid.checks=2000 -v
    ;;
  model)
    quint_run --main=pg_delphi --witnesses=reconciledQuiescent reconcileRepairedSomething
    must_violate pg_delphi_nowait
    must_violate pg_delphi_early_version
    ;;
  *)
    echo "usage: $0 go|model" >&2
    exit 2
    ;;
esac
