#!/usr/bin/env bash
# Sourced by supported deployment entrypoints. Only the outer caller owns cleanup.
_OSDC_OWN_SESSION=""
: "${CLUSTER:?target cluster required}"
if [[ -z "${OSDC_DEPLOY_SESSION:-}" ]]; then
  OSDC_DEPLOY_SESSION=$(mktemp -d)
  _OSDC_OWN_SESSION="$OSDC_DEPLOY_SESSION"
  export OSDC_DEPLOY_SESSION
fi
trap '[[ -z "${_OSDC_OWN_SESSION:-}" ]] || rm -rf -- "$_OSDC_OWN_SESSION"' EXIT
: "${OSDC_UPSTREAM:?upstream required}" "${OSDC_ROOT:?root required}"
# shellcheck source=/dev/null
source "$OSDC_UPSTREAM/scripts/state-config.sh"
uv run --project "$OSDC_UPSTREAM" "$OSDC_UPSTREAM/scripts/python/deployment_session.py" \
  "$OSDC_DEPLOY_SESSION" "$CLUSTER" "$CLUSTERS_YAML" "$OSDC_ROOT" "$OSDC_UPSTREAM"
export CLUSTERS_YAML="$OSDC_DEPLOY_SESSION/clusters.yaml"
# shellcheck source=/dev/null
source "$OSDC_UPSTREAM/scripts/deploy-kubeconfig.sh"
