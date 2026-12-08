#!/usr/bin/env bash
# Serialize writers to the operator's shared kubeconfig. Deployment-private files
# bypass this wrapper. Never steal an active writer's lock based only on its age.
set -euo pipefail
LOCKDIR="${TMPDIR:-/tmp}/osdc-kubeconfig.lock"
TIMEOUT=90
WAITED=0
while ! mkdir "$LOCKDIR" 2>/dev/null; do
  if ((WAITED >= TIMEOUT)); then
    echo "ERROR: Timed out waiting for kubeconfig lock after ${TIMEOUT}s; verify its owner before removing an orphan lock." >&2
    exit 1
  fi
  sleep 1
  WAITED=$((WAITED + 1))
done
trap 'rmdir "$LOCKDIR" 2>/dev/null || true' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
aws eks update-kubeconfig "$@"
