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
from validate_upgrade import legacy_pods

ROOT = "/api/v1/namespaces/ai-sandbox"
CLAIMS = "/apis/extensions.agents.x-k8s.io/v1beta1/namespaces/ai-sandbox/sandboxclaims"
SANDBOXES = "/apis/agents.x-k8s.io/v1beta1/namespaces/ai-sandbox/sandboxes"


class Kubectl:
    def __call__(self, path):
        answer = subprocess.run(
            ["kubectl", "get", "--raw", path], capture_output=True, text=True, check=True, timeout=60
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
            timeout=60,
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
    token = b"".join(base64.b64decode((secret or {}).get("data", {}).get("token", ""), validate=True).split())
    if not token:
        raise ValueError("restore the original sandboxd-token before upgrading an existing installation")
    expected = "--auth-token-sha256=" + hashlib.sha256(token).hexdigest()
    if not any(expected in c.get("args", []) for c in template["spec"]["podTemplate"]["spec"]["containers"]):
        raise ValueError("token/template mismatch requires coordinated credential maintenance")


def check(api, *, paused, rehearse=False, preflight=False, deadline=2700, clock=time.monotonic, sleep=time.sleep):
    if api.optional("namespace", "ai-sandbox") is None:
        if rehearse:
            raise ValueError("no dispatcher to rehearse")
        return
    live = inventory(api)
    old = dispatchers(live[0])
    if legacy_pods({"items": old}):
        raise ValueError(
            "active legacy Pods remain, including terminating Pods: pause submitters, finish and collect all requests/responses before removing them"
        )
    verify_token(api)
    deployment = api.optional("deployment", "sandbox-dispatcher")
    if not old and not live[1] and not live[2] and not deployment and not live[0] and not rehearse:
        return  # empty first installation has nothing to drain
    if not paused:
        raise ValueError(
            "pause ALL submitters externally, collect async results, then set OSDC_SANDBOX_SUBMITTERS_PAUSED=yes"
        )
    if preflight:
        return  # admission/legacy/token/inventory checks only; no scale or restart
    old_uids = {p["metadata"]["uid"] for p in old}
    end = clock() + deadline
    if rehearse:
        if not old:
            raise ValueError("no supported dispatcher Pods to rehearse")
        subprocess.run(
            ["kubectl", "rollout", "restart", "deployment/sandbox-dispatcher", "-n", "ai-sandbox"],
            check=True,
            timeout=60,
        )
    elif deployment:
        subprocess.run(
            ["kubectl", "scale", "deployment/sandbox-dispatcher", "-n", "ai-sandbox", "--replicas=0"],
            check=True,
            timeout=60,
        )
    while True:
        pods, claims, sandboxes = inventory(api)
        # Every actual old UID must disappear. For maintenance, no active
        # dispatcher may remain, even if its Deployment was already deleted.
        active = [p for p in pods if p.get("status", {}).get("phase") not in {"Succeeded", "Failed"}]
        old_present = old_uids.intersection(p["metadata"]["uid"] for p in pods)
        pending = any(p["metadata"].get("labels", {}).get("app") == "sandbox-task" for p in active)
        if not rehearse:
            pending = pending or bool(dispatchers(pods))
        if not old_present and not pending and not claims and not sandboxes:
            break
        if clock() >= end:
            raise TimeoutError("old task/response/Pod drain incomplete: keep submitters paused and dependencies intact")
        sleep(0.5)
    if rehearse:
        # Availability is checked separately from the old-UID barrier. Client
        # result/file receipt still needs the independent pinned workflow evidence.
        subprocess.run(
            ["kubectl", "rollout", "status", "deployment/sandbox-dispatcher", "-n", "ai-sandbox", "--timeout=85m"],
            check=True,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["check", "rehearse", "preflight", "inspect"])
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
        )
    except (ValueError, OSError, KeyError, subprocess.SubprocessError) as exc:
        print(f"ERROR: standalone drain gate failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
