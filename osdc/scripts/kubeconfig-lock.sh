#!/usr/bin/env bash
# Lock the canonical file AWS will update, independent of TMPDIR and aliases.
set -euo pipefail
CONFIG_PATH="${KUBECONFIG:-}"
CONFIG_PATH="${CONFIG_PATH%%:*}"
CONFIG_PATH="${CONFIG_PATH:-$HOME/.kube/config}"
ARGS=("$@")
for ((i = 0; i < ${#ARGS[@]}; i++)); do
  if [[ "${ARGS[$i]}" == "--kubeconfig" ]]; then CONFIG_PATH="${ARGS[$((i + 1))]}"; fi
  if [[ "${ARGS[$i]}" == --kubeconfig=* ]]; then CONFIG_PATH="${ARGS[$i]#*=}"; fi
done
CONFIG_PATH=$(python3 -c 'import os,sys; print(os.path.realpath(os.path.expanduser(sys.argv[1])))' "$CONFIG_PATH")
mkdir -p "$(dirname "$CONFIG_PATH")"
LOCKDIR="${CONFIG_PATH}.osdc-lock"
WAITED=0
while ! mkdir "$LOCKDIR" 2>/dev/null; do
  if ((WAITED >= 90)); then
    echo "ERROR: kubeconfig lock timeout; verify owner before orphan recovery." >&2
    exit 1
  fi
  sleep 1
  WAITED=$((WAITED + 1))
done
trap 'rmdir "$LOCKDIR" 2>/dev/null || true' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
aws eks update-kubeconfig "${ARGS[@]}" --kubeconfig "$CONFIG_PATH"
