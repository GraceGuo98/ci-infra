#!/usr/bin/env bash
# The Python wrapper keeps a real file lock through command exit, including signals.
set -euo pipefail
exec python3 "$(dirname "$0")/python/kubeconfig_lock.py" "$@"
