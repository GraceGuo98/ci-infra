#!/usr/bin/env bash
# Wrapper around `aws eks update-kubeconfig` that serializes concurrent calls
# using a directory-based mutex (mkdir is atomic on local POSIX filesystems).
# Usage: kubeconfig-lock.sh [aws eks update-kubeconfig args...]
set -euo pipefail

LOCKDIR="/tmp/osdc-kubeconfig.lock"
# Independent deployment trees own independent files and must not contend on a
# global context lock. Nested updates of the same file still serialize.
if [[ -n "${OSDC_DEPLOY_KUBECONFIG_CLUSTER:-}" && -n "${KUBECONFIG:-}" ]]; then
  LOCKDIR="${KUBECONFIG}.lock"
fi
TIMEOUT=90
STALE=45
WAITED=0

# Acquire lock
while ! mkdir "$LOCKDIR" 2>/dev/null; do
  # Stale lock detection: if lock is older than STALE seconds, break it
  if [[ -d "$LOCKDIR" ]]; then
    # Do not concatenate stdout from failed GNU/BSD probes: GNU `stat -f`
    # can emit filesystem text before failing, which is not an arithmetic value.
    if ! lock_mtime=$(stat -c %Y "$LOCKDIR" 2>/dev/null); then
      lock_mtime=$(stat -f %m "$LOCKDIR" 2>/dev/null) || lock_mtime=""
    fi
    if [[ "$lock_mtime" =~ ^[0-9]+$ ]]; then
      lock_age=$(($(date +%s) - lock_mtime))
      if ((lock_age > STALE)); then
        echo "Breaking stale kubeconfig lock (${lock_age}s old)" >&2
        rmdir "$LOCKDIR" 2>/dev/null || true
        continue
      fi
    fi
  fi
  if ((WAITED >= TIMEOUT)); then
    echo "ERROR: Timed out waiting for kubeconfig lock after ${TIMEOUT}s" >&2
    exit 1
  fi
  sleep 1
  WAITED=$((WAITED + 1))
done

# Release lock on exit (normal, error, or signal)
trap 'rmdir "$LOCKDIR" 2>/dev/null || true' EXIT

# Run the actual command
aws eks update-kubeconfig "$@"
