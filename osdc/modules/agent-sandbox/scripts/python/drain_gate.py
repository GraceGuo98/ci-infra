"""Operator-controlled drain for standalone dispatcher upgrades (no shared ledger).

Submitters must already be paused outside dispatcher. No capacity API, projected
budget, Pod UID environment or dispatcher inventory RBAC is needed by PR A.
"""

import argparse
import base64
import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(os.environ.get("OSDC_UPSTREAM", Path(__file__).resolve().parents[4])) / "scripts/python"))

from deploy_target import target
from sandbox_token import normalize_token
from validate_upgrade import legacy_pods

ROOT = "/api/v1/namespaces/ai-sandbox"
CLAIMS = "/apis/extensions.agents.x-k8s.io/v1beta1/namespaces/ai-sandbox/sandboxclaims"
REPLICASETS = "/apis/apps/v1/namespaces/ai-sandbox/replicasets"
POOLS = "/apis/extensions.agents.x-k8s.io/v1beta1/namespaces/ai-sandbox/sandboxwarmpools"
SANDBOXES = "/apis/agents.x-k8s.io/v1beta1/namespaces/ai-sandbox/sandboxes"


class Kubectl:
    deadline = None
    clock = staticmethod(time.monotonic)

    def timeout(self):
        remaining = 60 if self.deadline is None else self.deadline - self.clock()
        if remaining <= 0:
            raise TimeoutError("drain deadline exceeded; keep submitters paused")
        return min(60, remaining)

    def __call__(self, path):
        answer = subprocess.run(
            ["kubectl", "get", "--raw", path], capture_output=True, text=True, check=True, timeout=self.timeout()
        )
        value = json.loads(answer.stdout)
        if value.get("metadata", {}).get("continue"):
            raise ValueError("partial inventory cannot prove drain completion")
        return value["items"]

    def optional(self, kind, name):
        answer = subprocess.run(
            ["kubectl", "get", kind, name, "-n", "ai-sandbox", "--ignore-not-found", "-o", "json"],
            capture_output=True,
            text=True,
            check=True,
            timeout=self.timeout(),
        )
        return json.loads(answer.stdout) if answer.stdout.strip() else None


def inventory(api):
    pods = api(ROOT + "/pods")
    claims = api(CLAIMS) if api.optional("crd", "sandboxclaims.extensions.agents.x-k8s.io") else []
    sandboxes = api(SANDBOXES) if api.optional("crd", "sandboxes.agents.x-k8s.io") else []
    return pods, claims, sandboxes


def installed(api):
    """Candidate module removal does not uninstall a live sandbox namespace.

    Inventory even an empty namespace: unreadable/partial resources cannot prove
    a safe absence. This is conservative for residual, empty installations.
    """
    if api.optional("namespace", "ai-sandbox") is None:
        return False
    inventory(api)
    return True


def dispatchers(pods):
    return [
        p
        for p in pods
        if p["metadata"].get("labels", {}).get("app") == "sandbox-dispatcher"
        and p.get("status", {}).get("phase") not in {"Succeeded", "Failed"}
    ]


def verify_token(api):
    if not api.optional("crd", "sandboxtemplates.extensions.agents.x-k8s.io"):
        return
    template = api.optional("sandboxtemplate", "sandbox-task")
    if not template:
        return
    secret = api.optional("secret", "sandboxd-token")
    token = normalize_token(base64.b64decode((secret or {}).get("data", {}).get("token", ""), validate=True))
    if not token:
        raise ValueError("restore the original sandboxd-token before upgrading an existing installation")
    expected = "--auth-token-sha256=" + hashlib.sha256(token).hexdigest()
    if not any(expected in c.get("args", []) for c in template["spec"]["podTemplate"]["spec"]["containers"]):
        raise ValueError("token/template mismatch requires coordinated credential maintenance")


def owned(object_, uid):
    return any(o.get("uid") == uid and o.get("controller") for o in object_["metadata"].get("ownerReferences", []))


def template(object_):
    import copy

    value = copy.deepcopy(object_["spec"]["template"])
    value.get("metadata", {}).get("labels", {}).pop("pod-template-hash", None)
    return value


def controller_empty(object_):
    # A successful scale request is not controller observation. Both desired and
    # observed state must be zero, including all controlled ReplicaSets.
    return (
        object_["spec"].get("replicas", 1) == 0
        and object_.get("status", {}).get("observedGeneration", -1) >= object_["metadata"]["generation"]
        and all(object_.get("status", {}).get(k, 0) == 0 for k in ("replicas", "readyReplicas", "availableReplicas"))
    )


def dispatcher_sets(api, deployment):
    return [
        r
        for r in api(REPLICASETS)
        if r["metadata"].get("labels", {}).get("app") == "sandbox-dispatcher"
        or (deployment and owned(r, deployment["metadata"]["uid"]))
    ]


def check(
    api, *, paused, rehearse=False, preflight=False, verify=False, deadline=2700, clock=time.monotonic, sleep=time.sleep
):
    end = clock() + deadline
    api.deadline, api.clock = end, clock

    def remaining():
        value = end - clock()
        if value <= 0:
            raise TimeoutError(
                "old task/response/controller drain incomplete: keep submitters paused and dependencies intact"
            )
        return min(60, value)

    remaining()
    if api.optional("namespace", "ai-sandbox") is None:
        if rehearse:
            raise ValueError("no dispatcher to rehearse")
        remaining()
        return
    live = inventory(api)
    old = dispatchers(live[0])
    if legacy_pods({"items": old}):
        raise ValueError(
            "active legacy Pods remain, including terminating Pods: pause submitters, finish and collect all requests/responses before removing them"
        )
    verify_token(api)
    if api.optional("crd", "sandboxwarmpools.extensions.agents.x-k8s.io") and any(
        p["spec"].get("replicas") != 0 for p in api(POOLS)
    ):
        raise ValueError(
            "nonzero warm pool is unsupported by this maintenance procedure; drain/retire its members separately before stopping dispatcher"
        )
    deployment = api.optional("deployment", "sandbox-dispatcher")
    sets = dispatcher_sets(api, deployment)
    if not any(live) and not deployment and not sets and not rehearse:
        remaining()
        return
    if not paused:
        raise ValueError(
            "pause ALL submitters externally, collect async results, then set OSDC_SANDBOX_SUBMITTERS_PAUSED=yes"
        )
    if preflight:
        remaining()
        return
    old_uids = {p["metadata"]["uid"] for p in old}
    old_sets = {r["metadata"]["uid"] for r in sets}
    initial_template = template(deployment) if deployment else None
    if rehearse:
        if not old or not deployment:
            raise ValueError("no supported dispatcher Pods to rehearse")
        subprocess.run(
            ["kubectl", "rollout", "restart", "deployment/sandbox-dispatcher", "-n", "ai-sandbox"],
            check=True,
            timeout=remaining(),
        )
    elif deployment and not verify:
        subprocess.run(
            ["kubectl", "scale", "deployment/sandbox-dispatcher", "-n", "ai-sandbox", "--replicas=0"],
            check=True,
            timeout=remaining(),
        )
    while True:
        remaining()
        current = api.optional("deployment", "sandbox-dispatcher")
        if deployment and current and current["metadata"]["uid"] != deployment["metadata"]["uid"]:
            raise ValueError("dispatcher Deployment identity changed during maintenance")
        sets = dispatcher_sets(api, current or deployment)
        allowed_new = set()
        if rehearse and current and template(current) != initial_template:
            allowed_new = {
                r["metadata"]["uid"]
                for r in sets
                if r["metadata"]["uid"] not in old_sets and template(r) == template(current)
            }
        previous = [r for r in sets if r["metadata"]["uid"] not in allowed_new]
        controllers_done = all(controller_empty(r) for r in previous)
        if rehearse:
            controllers_done = (
                controllers_done
                and bool(allowed_new)
                and current["status"].get("observedGeneration", -1) >= current["metadata"]["generation"]
            )
        elif current:
            controllers_done = controllers_done and controller_empty(current)
        # Query physical resources LAST, after controller observation. A newly
        # created old-generation Pod is still old even if absent from the snapshot.
        pods, claims, sandboxes = inventory(api)
        active = [p for p in pods if p.get("status", {}).get("phase") not in {"Succeeded", "Failed"}]
        dispatcher_pending = any(
            p["metadata"]["uid"] in old_uids or not any(owned(p, uid) for uid in allowed_new) for p in dispatchers(pods)
        )
        pending = dispatcher_pending or any(
            p["metadata"].get("labels", {}).get("app") == "sandbox-task" for p in active
        )
        remaining()  # an expired empty response must never become success
        if controllers_done and not pending and not claims and not sandboxes:
            break
        if verify:
            raise ValueError("maintenance no longer quiescent; refusing dependency changes")
        sleep(min(1, remaining()))
    if rehearse:
        subprocess.run(
            [
                "kubectl",
                "rollout",
                "status",
                "deployment/sandbox-dispatcher",
                "-n",
                "ai-sandbox",
                f"--timeout={int(end - clock())}s",
            ],
            check=True,
            timeout=max(0.001, end - clock()),
        )
        remaining()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["check", "rehearse", "preflight", "inspect", "verify"])
    parser.add_argument("--cluster-id", required=True)
    parser.add_argument("--cluster-name", required=True)
    parser.add_argument("--region", required=True)
    parser.add_argument("--allow-missing-cluster", action="store_true")
    args = parser.parse_args()
    try:
        present = target(
            args.cluster_id,
            args.cluster_name,
            args.region,
            allow_missing=args.allow_missing_cluster and args.command != "rehearse",
        )
        if not present:
            if args.command == "inspect":
                print("no")
            return 0  # proven new EKS, no kubectl read/write against another context
        if args.command == "inspect":
            print("yes" if installed(Kubectl()) else "no")
            return 0
        check(
            Kubectl(),
            paused=os.environ.get("OSDC_SANDBOX_SUBMITTERS_PAUSED") == "yes",
            rehearse=args.command == "rehearse",
            preflight=args.command == "preflight",
            verify=args.command == "verify",
        )
    except (ValueError, OSError, KeyError, subprocess.SubprocessError) as exc:
        print(f"ERROR: standalone drain gate failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
