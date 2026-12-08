"""Checked namespace release: strict rolling budget or explicit bounded maintenance.

This program is called before base/dependency mutations and again at module entry.
It never treats a failed query as absence. Mutable capacity state is not part of
kubectl apply: only resourceVersion writes may change it. Failures leave admission
paused for operator recovery, rather than reopening an unfinished deployment.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "dispatcher"))

import yaml
from capacity import ROOT, Manager, quota_resources, read_state, reconcile, reservation_usage, snapshot
from release_render import render
from sandbox_budget import DIMENSIONS, Resources, difference, pod_resources
from validate_quota import analyze
from validate_upgrade import legacy_pods

BASELINE = ROOT + "/configmaps/dispatcher-release"


class Kubectl:
    def __call__(self, method, path, body=None):
        args = (
            ["kubectl", "get", "--raw", path] if method == "GET" else ["kubectl", "replace", "--raw", path, "-f", "-"]
        )
        result = subprocess.run(
            args, input=json.dumps(body) if body is not None else None, text=True, capture_output=True, timeout=60
        )
        if result.returncode:
            from kube import Conflict

            if "Conflict" in result.stderr:
                raise Conflict("operator capacity update conflict")
            raise RuntimeError("Kubernetes query or update failed: " + result.stderr[:500])
        return json.loads(result.stdout)

    def optional(self, kind, name):
        result = subprocess.run(
            ["kubectl", "get", kind, name, "-n", "ai-sandbox", "--ignore-not-found", "-o", "json"],
            capture_output=True,
            text=True,
            check=True,
            timeout=60,
        )
        return json.loads(result.stdout) if result.stdout.strip() else None

    def apply_config(self, name, data):
        existing = self.optional("configmap", name)
        obj = {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": name, "namespace": "ai-sandbox", "labels": {"osdc.io/module": "agent-sandbox"}},
            "data": data,
        }
        if existing:
            obj["metadata"]["resourceVersion"] = existing["metadata"]["resourceVersion"]
            self("PUT", ROOT + "/configmaps/" + name, obj)
        else:
            subprocess.run(["kubectl", "create", "-f", "-"], input=json.dumps(obj), text=True, check=True, timeout=60)


def candidate(path):
    return render([d for d in yaml.safe_load_all(Path(path).read_text()) if d])


def budget_of(documents):
    return json.loads(
        next(d for d in documents if d["kind"] == "ConfigMap" and d["metadata"]["name"] == "dispatcher-budget")["data"][
            "budget.json"
        ]
    )


def subset(expected, actual):
    if isinstance(expected, dict):
        return isinstance(actual, dict) and all(k in actual and subset(v, actual[k]) for k, v in expected.items())
    if isinstance(expected, list):
        return (
            isinstance(actual, list)
            and len(expected) == len(actual)
            and all(subset(a, b) for a, b in zip(expected, actual, strict=True))
        )
    return expected == actual


def strict_transition(current, baseline, live):
    # Baseline is the actual API inventory saved after the previous successful
    # release. Re-read and reject drift before trusting it as a capacity baseline.
    old = {(d["kind"], d["metadata"]["name"]): d for d in baseline}
    now = {(d["kind"], d["metadata"]["name"]): d for d in live}
    for key, doc in old.items():
        if key not in now or not subset(
            doc.get("spec", doc.get("data", {})), now[key].get("spec", now[key].get("data", {}))
        ):
            raise ValueError("deployed baseline changed; coordinated maintenance is required")
    report = analyze(current, previous_documents=baseline)
    demand = report.scenarios["release-overlap"].budget()
    if any(any(v > hard.budget()[k] for k, v in demand.items()) for hard in report.quotas.values()):
        raise ValueError("combined release-overlap exceeds quota; use coordinated maintenance")


def checked_inventory(api, inventory=None):
    inventory = snapshot(api) if inventory is None else inventory
    if not inventory[3]:
        raise ValueError("runtime ResourceQuota missing")
    for quota in inventory[3]:
        if (
            quota["spec"].get("scopes")
            or quota["spec"].get("scopeSelector")
            or set(quota["spec"]["hard"]) != set(DIMENSIONS)
            or set(quota["status"]["used"]) != set(DIMENSIONS)
        ):
            raise ValueError("unsupported or incomplete runtime ResourceQuota")
        quota_resources(quota["spec"]["hard"])
        quota_resources(quota["status"]["used"])
    return inventory


def actual_objects(previous):
    result = subprocess.run(
        ["kubectl", "get", "-f", "-", "-o", "json"],
        input=json.dumps({"apiVersion": "v1", "kind": "List", "items": previous}),
        text=True,
        capture_output=True,
        check=True,
        timeout=60,
    )
    return json.loads(result.stdout)["items"]


def verify_token(api):
    if not api.optional("crd", "sandboxtemplates.extensions.agents.x-k8s.io"):
        return
    template = api.optional("sandboxtemplate", "sandbox-task")
    if not template:
        return
    secret = api.optional("secret", "sandboxd-token")
    encoded = (secret or {}).get("data", {}).get("token", "")
    token = b"".join(base64.b64decode(encoded, validate=True).split())
    if not token:
        raise ValueError("existing installation lost sandboxd-token; restore the original Secret before deployment")
    expected = "--auth-token-sha256=" + hashlib.sha256(token).hexdigest()
    if not any(expected in c.get("args", []) for c in template["spec"]["podTemplate"]["spec"]["containers"]):
        raise ValueError("sandboxd token/template mismatch; coordinated credential maintenance required")


def check(
    api,
    documents,
    mode,
    *,
    full=False,
    held=False,
    restart_only=False,
    deadline=2700,
    sleep=time.sleep,
    clock=time.monotonic,
):
    # Namespace existence is independent of Deployment existence; no legacy Pod
    # can escape inventory merely because its Deployment was already deleted.
    if api.optional("namespace", "ai-sandbox") is None:
        return
    pods = api("GET", ROOT + "/pods")["items"]
    dispatchers = [
        p
        for p in pods
        if p["metadata"].get("labels", {}).get("app") == "sandbox-dispatcher"
        and p.get("status", {}).get("phase") not in {"Succeeded", "Failed"}
    ]
    if legacy_pods({"items": dispatchers}):
        raise ValueError(
            "active legacy Pods remain: pause submitters, finish/collect requests and remove those Pods during maintenance before retrying"
        )
    verify_token(api)
    ledger = api.optional("configmap", "dispatcher-capacity")
    if (
        not pods
        and not ledger
        and not api.optional("configmap", "dispatcher-release")
        and not api.optional("crd", "sandboxclaims.extensions.agents.x-k8s.io")
        and not api.optional("crd", "sandboxes.agents.x-k8s.io")
    ):
        return  # proven first install: no Pods and the task API does not exist
    inventory = snapshot(api)
    if not pods and not ledger and not inventory[1] and not inventory[2]:
        return  # proven empty namespace; a partial first install may lack quota
    checked_inventory(api, inventory)
    if held:
        if not ledger or read_state(ledger)["open"] or read_state(ledger)["entries"]:
            raise ValueError("full release lost its closed, empty admission barrier")
        if (
            any(
                p["metadata"].get("labels", {}).get("app") in {"sandbox-task", "sandbox-dispatcher"}
                and p.get("status", {}).get("phase") not in {"Succeeded", "Failed"}
                for p in pods
            )
            or inventory[1]
            or inventory[2]
        ):
            raise ValueError("full release barrier no longer empty")
        return
    if mode in {"rolling", "drain-rolling"}:
        for pod in dispatchers:
            container = next(c for c in pod["spec"]["containers"] if c["name"] == "dispatcher")
            if not any(e["name"] == "CAPACITY_BUDGET_FILE" for e in container.get("env", [])):
                raise ValueError("old Pods lack shared capacity admission; maintenance required")
        baseline = api.optional("configmap", "dispatcher-release")
        if not baseline:
            raise ValueError("trusted deployed baseline missing; use coordinated maintenance")
        previous = json.loads(baseline["data"]["final.json"])
        # Query the precise saved object identities; a missing object is an error.
        live = actual_objects(previous)
        if mode == "rolling":
            strict_transition(documents, previous, live)
        else:
            # Verify the exact same baseline even though a closed-admission budget
            # replaces the hypothetical full new generation's task demand.
            for old, current in zip(previous, live, strict=True):
                if (old["kind"], old["metadata"]["name"]) != (
                    current["kind"],
                    current["metadata"]["name"],
                ) or not subset(old.get("spec", old.get("data", {})), current.get("spec", current.get("data", {}))):
                    raise ValueError("deployed baseline changed; maintenance required")
        # Module entry runs Tofu and resolves live substitutions after this check.
        # A raw-template comparison cannot prove those operations are harmless to
        # admitted work. Only the dedicated restart path mutates no dependencies.
        if not restart_only:
            raise ValueError(
                "module/Tofu mutations require coordinated maintenance; use the dispatcher-only rehearsal for rolling"
            )
        old_source = json.loads(baseline["data"]["source.json"])

        def dependencies(items):
            return [
                d for d in items if not (d["kind"] == "Deployment" and d["metadata"]["name"] == "sandbox-dispatcher")
            ]

        if full or dependencies(documents) != dependencies(old_source):
            raise ValueError("base or dependency changes require coordinated maintenance")
        if ledger is None:
            raise ValueError("drain-rolling requires the shared capacity protocol")
        manager = Manager(api, read_state(ledger)["budget"], "operator")
        old_uids = [p["metadata"]["uid"] for p in dispatchers]

        def pause(value):
            value["open"] = False
            value["release_old_uids"] = sorted(set(value.get("release_old_uids", []) + old_uids))

        manager.change(pause)
        if mode == "rolling":
            return
        report = analyze(documents, previous_documents=previous)
        old_report = analyze(previous)
        unit = report.task.maximum(old_report.task)
        infrastructure = difference(report.scenarios["release-overlap"], unit * (report.slots + old_report.slots))
        end = clock() + deadline
        while clock() < end:
            live_inventory = checked_inventory(api)
            latest = read_state(api("GET", ROOT + "/configmaps/dispatcher-capacity"))
            if latest["open"]:
                raise ValueError("closed release admission barrier was lost")
            other, promised, actual = reservation_usage(latest, *live_inventory[:3])
            demand = infrastructure.maximum(other) + promised
            if all(
                all(
                    v <= quota_resources(q["spec"]["hard"]).budget()[k]
                    for k, v in (demand + difference(quota_resources(q["status"]["used"]), actual)).budget().items()
                )
                for q in live_inventory[3]
            ):
                return
            sleep(0.5)
        raise TimeoutError("closed-admission rollout does not fit; admission remains paused")
    # Every replica consults this exact shared switch before promising admission.
    existing = api.optional("configmap", "dispatcher-capacity")
    budget = budget_of(documents)

    def pause(state):
        state["open"] = False
        state["release_old_uids"] = sorted(
            set(state.get("release_old_uids", []) + [p["metadata"]["uid"] for p in dispatchers])
        )

    if existing:
        state = read_state(existing)
        Manager(api, state["budget"], "operator").change(pause)
    else:
        state = {"budget": budget, "entries": {}, "open": False}
        pause(state)
        api.apply_config("dispatcher-capacity", {"state.json": json.dumps(state)})
    if api.optional("deployment", "sandbox-dispatcher"):
        subprocess.run(
            ["kubectl", "scale", "deployment/sandbox-dispatcher", "-n", "ai-sandbox", "--replicas=0"],
            check=True,
            timeout=60,
        )
    end = clock() + deadline
    manager = Manager(api, state["budget"], "operator")
    while clock() < end:
        inventory = checked_inventory(api)

        def collect(value, inventory=inventory):
            value["open"] = False
            reconcile(value, inventory)
            return bool(value["entries"])

        pending = manager.change(collect)
        active = [p for p in inventory[0] if p.get("status", {}).get("phase") not in {"Succeeded", "Failed"}]
        dependent = [
            p for p in active if p["metadata"].get("labels", {}).get("app") in {"sandbox-dispatcher", "sandbox-task"}
        ]
        if not pending and not dependent and not inventory[1] and not inventory[2]:
            actual = sum((pod_resources(p["spec"]) for p in active), Resources()).budget()
            # Quota-controller lag is not evidence of released capacity.
            if all(
                all(v <= actual[k] for k, v in quota_resources(q["status"]["used"]).budget().items())
                for q in inventory[3]
            ):
                return
        sleep(0.5)
    raise TimeoutError("maintenance drain or quota release incomplete; namespace admission remains paused")


def initialize(api, documents):
    budget = budget_of(documents)
    obj = api.optional("configmap", "dispatcher-capacity")
    if obj:
        state = read_state(obj)
        if state["budget"] == budget:
            return

        def replace(current):
            if current["open"] or current["entries"]:
                raise ValueError("cannot change a live reservation budget")
            current["budget"] = budget

        Manager(api, state["budget"], "operator").change(replace)
        return
    api.apply_config(
        "dispatcher-capacity", {"state.json": json.dumps({"budget": budget, "entries": {}, "open": False})}
    )


def stage(api, documents, final):
    result = subprocess.run(
        ["kubectl", "get", "-f", final, "-o", "json"], capture_output=True, text=True, check=True, timeout=60
    )
    api.apply_config(
        "dispatcher-pending-release",
        {"source.json": json.dumps(documents), "final.json": json.dumps(json.loads(result.stdout)["items"])},
    )


def complete(api):
    pending = api.optional("configmap", "dispatcher-pending-release")
    if not pending:
        raise ValueError("no fully staged dispatcher release")
    documents = json.loads(pending["data"]["source.json"])
    initialize(api, documents)
    subprocess.run(
        ["kubectl", "rollout", "status", "deployment/sandbox-dispatcher", "-n", "ai-sandbox", "--timeout=85m"],
        check=True,
    )
    manager = Manager(api, budget_of(documents), "operator")
    end = time.monotonic() + 2700
    while True:
        live = checked_inventory(api)

        def collect(state, live=live):
            if state["open"]:
                raise ValueError("closed release admission barrier was lost")
            reconcile(state, live)
            return bool(state["entries"]), set(state.get("release_old_uids", []))

        pending_entries, old_uids = manager.change(collect)
        # Never infer response completion from an identical template or Ready
        # status. Every UID captured before the transition must actually be gone.
        active = [p for p in live[0] if p.get("status", {}).get("phase") not in {"Succeeded", "Failed"}]
        actual = sum((pod_resources(p["spec"]) for p in active), Resources()).budget()
        released = all(
            all(v <= actual[k] for k, v in quota_resources(q["status"]["used"]).budget().items()) for q in live[3]
        )
        if (
            not pending_entries
            and not old_uids.intersection(p["metadata"]["uid"] for p in live[0])
            and not live[1]
            and not live[2]
            and released
            and not any(p["metadata"].get("labels", {}).get("app") == "sandbox-task" for p in active)
        ):
            break
        if time.monotonic() >= end:
            raise TimeoutError("old task, response or resource barrier incomplete; admission remains paused")
        time.sleep(0.5)
    # Save the proven current baseline before reopening the shared admission gate.
    actual = actual_objects(json.loads(pending["data"]["final.json"]))
    if budget_of(actual) != budget_of(documents):
        raise ValueError("applied capacity budget drifted; admission remains paused")
    # Re-validate the final API graph after every module has finished, not the
    # snapshot taken before a later module could have changed dependencies.
    if budget_of(render(actual)) != budget_of(documents):
        raise ValueError("applied resource graph drifted; admission remains paused")
    api.apply_config("dispatcher-release", {**pending["data"], "final.json": json.dumps(actual)})
    Manager(api, budget_of(documents), "operator").change(lambda state: state.update(open=True))


def rehearse(api):
    """Restart only dispatcher under the same closed-admission resource barrier.

    The caller must run the pinned synchronous client separately and verify its
    final envelope and output digests; this operation alone is not acceptance.
    """
    baseline = api.optional("configmap", "dispatcher-release")
    if not baseline:
        raise ValueError("successful candidate deployment required before rehearsal")
    documents = json.loads(baseline["data"]["source.json"])
    check(api, documents, "drain-rolling", restart_only=True)
    subprocess.run(
        ["kubectl", "rollout", "restart", "deployment/sandbox-dispatcher", "-n", "ai-sandbox"],
        check=True,
        timeout=60,
    )
    final = actual_objects(json.loads(baseline["data"]["final.json"]))
    api.apply_config(
        "dispatcher-pending-release", {"source.json": json.dumps(documents), "final.json": json.dumps(final)}
    )
    complete(api)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["check", "initialize", "stage", "complete", "rehearse"])
    parser.add_argument("render", nargs="?")
    parser.add_argument("--final")
    parser.add_argument(
        "--mode",
        choices=["rolling", "maintenance", "drain-rolling"],
        default=os.environ.get("OSDC_SANDBOX_DEPLOY_MODE", "rolling"),
    )
    parser.add_argument("--full", action="store_true")
    parser.add_argument("--held", action="store_true")
    parser.add_argument("--cluster-name")
    parser.add_argument("--region")
    args = parser.parse_args()
    try:
        if args.command not in {"complete", "rehearse"} and not args.render:
            raise ValueError("rendered manifest path required")
        api = Kubectl()
        documents = candidate(args.render) if args.command not in {"complete", "rehearse"} else None
        if args.command == "check":
            if args.full and args.cluster_name:
                probe = subprocess.run(
                    [
                        "aws",
                        "eks",
                        "describe-cluster",
                        "--name",
                        args.cluster_name,
                        "--region",
                        args.region,
                        "--output",
                        "json",
                    ],
                    capture_output=True,
                    text=True,
                    timeout=60,
                )
                if probe.returncode:
                    if "(ResourceNotFoundException)" in probe.stderr:
                        return 0  # a nonexistent cluster has no previous workload
                    raise RuntimeError("cannot verify target cluster existence")
            check(api, documents, args.mode, full=args.full, held=args.held)
        elif args.command == "initialize":
            initialize(api, documents)
        elif args.command == "stage":
            if not args.final:
                raise ValueError("--final actual applied manifest required")
            stage(api, documents, args.final)
        elif args.command == "rehearse":
            rehearse(api)
        else:
            complete(api)
    except (ValueError, RuntimeError, OSError, KeyError, yaml.YAMLError, subprocess.SubprocessError) as exc:
        print(f"ERROR: release gate failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
