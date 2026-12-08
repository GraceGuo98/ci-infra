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
  if [[ -n "${_OSDC_OWN_SESSION:-}" ]]; then
    if [[ -f "$_OSDC_OWN_SESSION/lock-path" ]]; then
      local lock
      lock=$(cat "$_OSDC_OWN_SESSION/lock-path")
      if [[ -f "$lock/owner" && "$(cat "$lock/owner")" == "$_OSDC_OWN_SESSION" ]]; then
        rm -f "$lock/owner"
        rmdir "$lock"
      fi
    fi
    rm -rf -- "$_OSDC_OWN_SESSION"
  fi
}
trap deploy_kubeconfig_cleanup EXIT
