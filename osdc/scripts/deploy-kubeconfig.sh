#!/usr/bin/env bash
# Sourced once per deployment tree, after CLUSTER is set. Nested recipes inherit
# the private file but never its cleanup trap. Do not copy a shared current-context.
if [[ "${OSDC_DEPLOY_KUBECONFIG_CLUSTER:-}" != "${CLUSTER:?deployment cluster is required}" || ! -f "${KUBECONFIG:-}" ]]; then
  KUBECONFIG=$(mktemp)
  export KUBECONFIG OSDC_DEPLOY_KUBECONFIG_CLUSTER="${CLUSTER:?deployment cluster is required}"
  trap 'rm -f "$KUBECONFIG"' EXIT
fi
