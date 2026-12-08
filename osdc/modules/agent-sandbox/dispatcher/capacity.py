"""Namespace-wide optimistic reservations, persisted through dispatcher restarts.

The immutable budget reserves infrastructure plus one bounded refresher. Every
future task is charged before /run acknowledges it. Reservations are not leases:
no wall-clock expiry ever frees a potentially live task. Foreground Claim deletion,
Sandbox/Pod disappearance AND quota-controller accounting gate reuse. Unknown
CREATE outcomes stay reserved until observed; availability is sacrificed to safety.
"""

from __future__ import annotations

import copy
import http.client
import json
import os
import uuid
from pathlib import Path

import diagnostics
import kube
from sandbox_budget import DIMENSIONS, Resources, difference, from_budget, parse_bytes, parse_cpu, pod_resources

ROOT = f"/api/v1/namespaces/{kube.NAMESPACE}"
LEDGER = ROOT + "/configmaps/dispatcher-capacity"
SANDBOXES = f"/apis/agents.x-k8s.io/v1beta1/namespaces/{kube.NAMESPACE}/sandboxes"
BUDGET_FILE = os.environ.get("CAPACITY_BUDGET_FILE") or (
    "/var/run/capacity/budget.json" if os.environ.get("KUBERNETES_SERVICE_HOST") else ""
)
OWNER_UID = os.environ.get("POD_UID", "")


class Unavailable(RuntimeError):
    """Capacity could not be proved; answer 503, never pretend it was reserved."""


class Paused(Unavailable):
    """The operator froze namespace admission for a controlled transition."""


def budget_from_file():
    if not BUDGET_FILE:
        return None  # standalone local harness; cluster startup always selects a file
    budget = json.loads(Path(BUDGET_FILE).read_text())
    if type(budget["slots"]) is not int or budget["slots"] < 1 or from_budget(budget["task"]).pods != 1:
        raise ValueError("invalid task capacity budget")
    from_budget(budget["infrastructure"])
    return budget


def read_state(obj):
    state = json.loads(obj["data"]["state.json"])
    from_budget(state["budget"]["task"])
    from_budget(state["budget"]["infrastructure"])
    if not isinstance(state["open"], bool) or not isinstance(state["entries"], dict):
        raise ValueError("invalid capacity state")
    if type(state["budget"]["slots"]) is not int or state["budget"]["slots"] < 1:
        raise ValueError("invalid capacity limit")
    for entry in state["entries"].values():
        if (
            not isinstance(entry, dict)
            or entry.get("state") not in {"reserved", "creating"}
            or not isinstance(entry.get("observed"), bool)
            or any(not isinstance(entry.get(k), str) or not entry[k] for k in ("owner", "token"))
        ):
            raise ValueError("invalid capacity reservation")
    return state


def snapshot(api):
    # API lists must be complete. Reject paginated partial inventory, never undercount.
    result = []
    for path in (ROOT + "/pods", kube.CLAIMS_PATH, SANDBOXES, ROOT + "/resourcequotas"):
        obj = api("GET", path)
        if obj.get("metadata", {}).get("continue"):
            raise Unavailable("partial namespace inventory")
        result.append(obj["items"])
    return result


def reconcile(state, inventory):
    pods, claims, sandboxes, _quotas = inventory
    owners = {p["metadata"]["uid"] for p in pods}
    claim_names = {c["metadata"]["name"] for c in claims}
    sandbox_names = {s["metadata"]["name"] for s in sandboxes}
    pod_names = {p["metadata"]["name"] for p in pods}
    for key, entry in list(state["entries"].items()):
        name = "sandbox-task-" + key
        present = name in claim_names or name in sandbox_names or name in pod_names
        if name in claim_names:
            entry["observed"] = True
        if not present and (entry.get("observed") or (entry["state"] == "reserved" and entry["owner"] not in owners)):
            # A reserved producer must CAS to 'creating' before POST. If this CAS
            # removes it first, that producer cannot create a task afterwards.
            del state["entries"][key]


def quota_resources(values):
    return from_budget(
        {
            k: int(v) if k == "pods" else (parse_cpu(v) if k.endswith(".cpu") else parse_bytes(v))
            for k, v in values.items()
        }
    )


def reservation_usage(state, pods, claims=(), sandboxes=()):
    task = from_budget(state["budget"]["task"])
    actual, other, orphan = Resources(), Resources(), Resources()
    materialized = {}
    orphan_names = set()
    for pod in pods:
        if pod.get("status", {}).get("phase") in {"Succeeded", "Failed"}:
            continue
        cost = pod_resources(pod["spec"])
        actual += cost
        name = pod["metadata"]["name"]
        if pod["metadata"].get("labels", {}).get("app") == "sandbox-task":
            key = name.removeprefix("sandbox-task-")
            if key in state["entries"]:
                materialized[key] = materialized.get(key, Resources()) + cost
            else:
                orphan += cost
                orphan_names.add(name)
        else:
            other += cost
    # An untracked Claim/Sandbox is a future Pod promise even before its Pod
    # exists. Coalesce the controller chain by name and do not count a listed
    # orphan Pod twice. Maintenance also waits for these objects to disappear.
    pending = {item["metadata"]["name"] for item in (*claims, *sandboxes)}
    pending -= {"sandbox-task-" + key for key in state["entries"]}
    orphan += task * len(pending - orphan_names)
    demand = orphan
    for key in state["entries"]:
        demand += task.maximum(materialized.get(key, Resources()))
    return other, demand, actual


def fits(state, inventory) -> bool:
    pods, claims, sandboxes, quotas = inventory
    other, promised, actual = reservation_usage(state, pods, claims, sandboxes)
    demand = (
        from_budget(state["budget"]["infrastructure"]).maximum(other) + promised + from_budget(state["budget"]["task"])
    )
    if not quotas:
        raise Unavailable("namespace ResourceQuota missing")
    for quota in quotas:
        if quota["spec"].get("scopes") or quota["spec"].get("scopeSelector"):
            raise Unavailable("scoped runtime quotas are unsupported")
        hard, used = quota["spec"]["hard"], quota["status"]["used"]
        if set(hard) != set(DIMENSIONS) or set(used) != set(DIMENSIONS):
            raise Unavailable("runtime quota accounting is incomplete")

        # Quota status may still charge a Pod already absent from LIST. Reserve
        # that excess too; don't reuse capacity before accounting catches up.
        required = demand + difference(quota_resources(used), actual)
        if any(v > quota_resources(hard).budget()[k] for k, v in required.budget().items()):
            return False
    return len(state["entries"]) < state["budget"]["slots"]


def compatible() -> bool:
    """Readiness checks policy compatibility, independently of a planned pause."""
    try:
        budget = budget_from_file()
        return budget is None or read_state(kube.api_request("GET", LEDGER))["budget"] == budget
    except (kube.ApiError, OSError, ValueError, KeyError, http.client.HTTPException):
        return False


class Manager:
    def __init__(self, api, budget, owner):
        self.api, self.budget, self.owner = api, budget, owner

    def change(self, mutate):
        for _ in range(8):
            obj = self.api("GET", LEDGER)
            state = read_state(obj)
            result = mutate(state)
            # Kubernetes may keep resourceVersion on a no-op PUT. A unique write
            # nonce makes cancellation a real fence for any delayed earlier write.
            state["write_nonce"] = uuid.uuid4().hex
            updated = copy.deepcopy(obj)
            updated["data"]["state.json"] = json.dumps(state, separators=(",", ":"))
            try:
                answer = self.api("PUT", LEDGER, body=updated)
                if (
                    not answer.get("metadata", {}).get("resourceVersion")
                    or answer["metadata"]["resourceVersion"] == obj["metadata"]["resourceVersion"]
                ):
                    raise Unavailable("capacity update acknowledgement invalid")
                return result
            except kube.Conflict:
                continue
        raise Unavailable("capacity reservation contention")

    def acquire(self, task_id):
        token = uuid.uuid4().hex

        def reserve(state):
            if state["budget"] != self.budget:
                raise Unavailable("capacity budget generation mismatch")
            if not state["open"]:
                raise Paused("namespace admission paused")
            inventory = snapshot(self.api)
            reconcile(state, inventory)
            if task_id in state["entries"] or any(
                item["metadata"]["name"] == "sandbox-task-" + task_id for items in inventory[:3] for item in items
            ):
                raise Unavailable("namespace task id collision")
            if not fits(state, inventory):
                return None
            state["entries"][task_id] = {"token": token, "owner": self.owner, "state": "reserved", "observed": False}
            return token

        try:
            return self.change(reserve)
        except (kube.ApiError, OSError, http.client.HTTPException, Unavailable):
            # Advance resourceVersion even if the entry is absent. This fences a
            # delayed PUT whose reply was lost, without erasing another producer.
            try:

                def cancel(state):
                    entry = state["entries"].get(task_id)
                    if entry and entry["token"] == token and entry["state"] == "reserved":
                        del state["entries"][task_id]

                self.change(cancel)
            except Exception:
                diagnostics.emit("[sandbox-dispatcher] capacity cancellation uncertain; reservation retained")
            raise

    def transition(self, task_id, token, state_name):
        def update(state):
            entry = state["entries"].get(task_id)
            if not entry or entry["token"] != token:
                raise Unavailable("capacity ownership lost")
            if state_name in {"cancel", "unstarted"}:
                if entry["state"] == "reserved" or (state_name == "unstarted" and not entry.get("observed")):
                    del state["entries"][task_id]
            elif state_name == "observed":
                entry["observed"] = True
            else:
                entry["state"] = state_name

        self.change(update)


def acquire(task_id):
    try:
        budget = budget_from_file()
    except (OSError, ValueError, KeyError) as exc:
        raise Unavailable("capacity budget unavailable") from exc
    if budget is None:
        return None
    if not OWNER_UID:
        raise Unavailable("dispatcher Pod UID missing")
    manager = Manager(kube.api_request, budget, OWNER_UID)
    try:
        token = manager.acquire(task_id)
        return (manager, token) if token else False
    except (kube.ApiError, OSError, http.client.HTTPException, ValueError, KeyError) as exc:
        raise Unavailable("namespace capacity could not be verified") from exc
