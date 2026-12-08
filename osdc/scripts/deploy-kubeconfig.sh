#!/usr/bin/env bash
# One private context per deployment tree; nested same-target recipes inherit it.
# Never fall back to the operator's shared current-context, even on first install.
_OSDC_OWN_KUBECONFIG=""
if [[ "${OSDC_DEPLOY_KUBECONFIG_CLUSTER:-}" != "${CLUSTER:?target cluster required}" || ! -f "${KUBECONFIG:-}" ]]; then
  KUBECONFIG=$(mktemp)
  _OSDC_OWN_KUBECONFIG="$KUBECONFIG"
  export KUBECONFIG OSDC_DEPLOY_KUBECONFIG_CLUSTER="${CLUSTER:?target cluster required}"
fi
deploy_kubeconfig_cleanup() {
  [[ -z "$_OSDC_OWN_KUBECONFIG" ]] || rm -f -- "$_OSDC_OWN_KUBECONFIG"
}
trap deploy_kubeconfig_cleanup EXIT
