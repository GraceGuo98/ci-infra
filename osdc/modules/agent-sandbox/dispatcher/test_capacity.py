"""Real reservation decisions against a versioned fake Kubernetes storage boundary."""

import copy
import json
import threading
from concurrent.futures import ThreadPoolExecutor

import capacity
import kube
import pytest
from sandbox_budget import Resources


def pod(name, uid=None, task=False, cost=1):
    return {
        "metadata": {
            "name": name,
            "uid": uid or name,
            "labels": {"app": "sandbox-task" if task else "sandbox-dispatcher"},
        },
        "spec": {
            "containers": [
                {
                    "name": "x",
                    "resources": {
                        "requests": {"cpu": f"{cost}m", "memory": "1", "ephemeral-storage": "1"},
                        "limits": {"cpu": f"{cost}m", "memory": "1", "ephemeral-storage": "1"},
                    },
                }
            ]
        },
        "status": {"phase": "Running"},
    }


def quantities(resources):
    return {k: str(v) + ("m" if k.endswith(".cpu") else "") for k, v in resources.budget().items()}


class API:
    def __init__(self, slots=2):
        self.lock = threading.Lock()
        self.budget = {
            "slots": slots,
            "task": Resources(1, 1, 1, 1, 1, 1, 1).budget(),
            "infrastructure": Resources(1, 1, 1, 1, 1, 1, 1).budget(),
        }
        self.state = {"budget": self.budget, "open": True, "entries": {}}
        self.version = 1
        self.pods = [pod("replica")]
        self.claims, self.sandboxes = [], []
        self.quotas = [
            {
                "spec": {"hard": quantities(Resources(*(100 for _ in range(7))))},
                "status": {"used": quantities(Resources(1, 1, 1, 1, 1, 1, 1))},
            }
        ]
        self.conflicts = 0
        self.partial = False

    def __call__(self, method, path, body=None):
        with self.lock:
            if path == capacity.LEDGER:
                if method == "PUT":
                    if self.conflicts:
                        self.conflicts -= 1
                        raise kube.Conflict("race")
                    if body["metadata"]["resourceVersion"] != str(self.version):
                        raise kube.Conflict("race")
                    self.version += 1
                    self.state = json.loads(body["data"]["state.json"])
                return {
                    "metadata": {"resourceVersion": str(self.version)},
                    "data": {"state.json": json.dumps(self.state)},
                }
            items = {
                capacity.ROOT + "/pods": self.pods,
                kube.CLAIMS_PATH: self.claims,
                capacity.SANDBOXES: self.sandboxes,
                capacity.ROOT + "/resourcequotas": self.quotas,
            }[path]
            return {"metadata": {"continue": "more" if self.partial else ""}, "items": copy.deepcopy(items)}


def test_two_replica_managers_share_one_atomic_capacity_limit():
    api = API(slots=3)
    barrier = threading.Barrier(8)

    def attempt(i):
        barrier.wait()
        return capacity.Manager(api, api.budget, "replica").acquire(str(i))

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(attempt, range(8)))
    assert sum(r is not None for r in results) == 3
    assert len(api.state["entries"]) == 3


def test_pending_active_and_unreclaimed_resources_are_not_double_booked():
    api = API(slots=2)
    manager = capacity.Manager(api, api.budget, "replica")
    token = manager.acquire("a")
    manager.transition("a", token, "creating")
    # No TTL can reclaim an uncertain CREATE, even after its process disappears.
    api.pods = [pod("replica")]
    api.state["entries"]["a"]["owner"] = "dead-replica"
    assert manager.acquire("b")
    assert manager.acquire("c") is None
    # Seeing the actual Claim proves the POST persisted; retaining its Pod keeps
    # the slot after background Claim disappearance (including terminating Pods).
    api.claims = [{"metadata": {"name": "sandbox-task-a"}}]
    api.pods = [pod("replica"), pod("sandbox-task-a", task=True)]
    assert manager.acquire("d") is None
    api.claims = []
    api.pods[1]["metadata"]["deletionTimestamp"] = "now"
    assert manager.acquire("e") is None
    api.pods = [pod("replica")]
    # Quota-controller lag still prevents reuse even once API Pod inventory is empty.
    api.quotas[0]["spec"]["hard"] = quantities(Resources(*(3 for _ in range(7))))
    api.quotas[0]["status"]["used"] = quantities(Resources(*(3 for _ in range(7))))
    assert manager.acquire("f") is None
    api.quotas[0]["status"]["used"] = quantities(Resources(*(1 for _ in range(7))))
    assert manager.acquire("g")


def test_safe_cancellation_and_ownership_fence():
    api = API()
    manager = capacity.Manager(api, api.budget, "replica")
    token = manager.acquire("id")
    with pytest.raises(capacity.Unavailable, match="ownership"):
        manager.transition("id", "wrong", "cancel")
    manager.transition("id", token, "cancel")
    assert not api.state["entries"]
    with pytest.raises(capacity.Unavailable, match="ownership"):
        manager.transition("id", token, "creating")
    token = manager.acquire("id")
    manager.transition("id", token, "creating")
    manager.transition("id", token, "observed")
    manager.transition("id", token, "cancel")
    assert api.state["entries"]["id"]["observed"]


@pytest.mark.parametrize("problem", ["paused", "budget", "partial", "contention", "collision"])
def test_fail_closed_state_and_conflicts(problem):
    api = API()
    manager = capacity.Manager(api, api.budget, "replica")
    if problem == "paused":
        api.state["open"] = False
    elif problem == "budget":
        manager.budget = {**api.budget, "slots": 99}
    elif problem == "partial":
        api.partial = True
    elif problem == "contention":
        api.conflicts = 8
    elif problem == "collision":
        assert manager.acquire("id")
    with pytest.raises(capacity.Unavailable):
        manager.acquire("id")


@pytest.mark.parametrize("problem", ["no-quota", "scoped", "incomplete", "extra-pod", "terminal", "oversized-task"])
def test_live_accounting_handles_orphans_and_infrastructure(problem):
    api = API()
    api.quotas[0]["spec"]["hard"] = quantities(Resources(*(3 for _ in range(7))))
    expected = True
    if problem == "no-quota":
        api.quotas = []
    elif problem == "scoped":
        api.quotas[0]["spec"]["scopes"] = ["NotTerminating"]
    elif problem == "incomplete":
        api.quotas[0]["status"]["used"] = {}
    elif problem == "extra-pod":
        api.pods += [pod("orphan", task=True, cost=3)]
        expected = False
    elif problem == "terminal":
        api.pods += [pod("finished", task=True)]
        api.pods[-1]["status"]["phase"] = "Succeeded"
    else:
        api.state["entries"]["id"] = {"owner": "replica", "state": "creating", "token": "t", "observed": True}
        api.pods += [pod("sandbox-task-id", task=True, cost=9)]
        expected = False
    if problem in {"no-quota", "scoped", "incomplete"}:
        with pytest.raises(capacity.Unavailable):
            capacity.fits(api.state, capacity.snapshot(api))
    else:
        assert capacity.fits(api.state, capacity.snapshot(api)) == expected


def test_reserved_dead_owner_can_be_reclaimed_but_late_begin_is_fenced():
    api = API(slots=1)
    manager = capacity.Manager(api, api.budget, "replica")
    token = manager.acquire("dead")
    api.pods = [pod("other")]
    assert capacity.Manager(api, api.budget, "other").acquire("new")
    with pytest.raises(capacity.Unavailable):
        manager.transition("dead", token, "creating")


@pytest.mark.parametrize("broken", ["open", "entries", "slots"])
def test_bad_state_is_not_accepted(broken):
    api = API()
    if broken == "slots":
        api.state["budget"]["slots"] = 0
    else:
        api.state[broken] = None
    with pytest.raises(ValueError, match="invalid capacity"):
        capacity.read_state(api("GET", capacity.LEDGER))


def test_real_file_wrapper_and_transport_failures(tmp_path, monkeypatch):
    path = tmp_path / "budget.json"
    api = API(slots=1)
    path.write_text(json.dumps(api.budget))
    monkeypatch.setattr(capacity, "BUDGET_FILE", str(path))
    monkeypatch.setattr(capacity, "OWNER_UID", "replica")
    monkeypatch.setattr(kube, "api_request", api)
    manager, token = capacity.acquire("a")
    assert token
    assert capacity.acquire("b") is False
    manager.transition("a", token, "cancel")
    api.conflicts = 1
    assert capacity.acquire("c")
    monkeypatch.setattr(capacity, "OWNER_UID", "")
    with pytest.raises(capacity.Unavailable, match="UID"):
        capacity.acquire("x")
    monkeypatch.setattr(capacity, "OWNER_UID", "replica")

    def fail(*args, **kwargs):
        raise OSError("transport")

    monkeypatch.setattr(kube, "api_request", fail)
    with pytest.raises(capacity.Unavailable, match="verified"):
        capacity.acquire("x")
    monkeypatch.setattr(capacity, "BUDGET_FILE", "")
    assert capacity.acquire("local") is None


@pytest.mark.parametrize("persist", [True, False])
def test_lost_reservation_ack_is_compensated_and_late_put_is_fenced(persist):
    api = API()
    pending = []

    def transport(method, path, body=None):
        if method == "PUT" and not pending:
            pending.append(copy.deepcopy(body))
            if persist:
                api(method, path, body)
            raise OSError("response lost")
        return api(method, path, body)

    with pytest.raises(OSError, match="lost"):
        capacity.Manager(transport, api.budget, "replica").acquire("unknown")
    assert not api.state["entries"]
    with pytest.raises(kube.Conflict):
        api("PUT", capacity.LEDGER, pending[0])


@pytest.mark.parametrize("bad", ["absent", "invalid", "slots"])
def test_invalid_budget_never_reports_ready_or_accepts(tmp_path, monkeypatch, bad):
    path = tmp_path / "budget"
    if bad == "invalid":
        path.write_text("{")
    elif bad == "slots":
        api = API()
        api.budget["slots"] = 0
        path.write_text(json.dumps(api.budget))
    monkeypatch.setattr(capacity, "BUDGET_FILE", str(path))
    assert capacity.compatible() is False
    with pytest.raises(capacity.Unavailable, match="budget unavailable"):
        capacity.acquire("id")


def test_readiness_checks_policy_even_when_admission_is_paused(tmp_path, monkeypatch):
    api = API()
    api.state["open"] = False
    path = tmp_path / "budget"
    path.write_text(json.dumps(api.budget))
    monkeypatch.setattr(capacity, "BUDGET_FILE", str(path))
    monkeypatch.setattr(kube, "api_request", api)
    assert capacity.compatible()
    api.state["budget"]["slots"] = 9
    assert not capacity.compatible()
    monkeypatch.setattr(capacity, "BUDGET_FILE", "")
    assert capacity.compatible()


@pytest.mark.parametrize(
    "entry",
    [
        {},
        {"state": "creating", "observed": True, "owner": "", "token": "t"},
        {"state": "unknown", "observed": False, "owner": "pod", "token": "t"},
    ],
)
def test_malformed_reservation_blocks_all_admission(entry):
    api = API()
    api.state["entries"]["x"] = entry
    with pytest.raises(ValueError, match="invalid capacity reservation"):
        capacity.read_state(api("GET", capacity.LEDGER))


def test_bad_update_ack_and_failed_compensation_retain_uncertain_reservation(monkeypatch):
    api = API()
    calls = []

    def transport(method, path, body=None):
        if method == "PUT":
            if calls:
                raise OSError("offline")
            calls.append(True)
            api(method, path, body)
            return {"metadata": {}}
        return api(method, path, body)

    messages = []
    monkeypatch.setattr(capacity.diagnostics, "emit", messages.append)
    with pytest.raises(capacity.Unavailable, match="acknowledgement"):
        capacity.Manager(transport, api.budget, "replica").acquire("uncertain")
    assert "uncertain" in api.state["entries"]
    assert "retained" in messages[0]


def test_unstarted_definite_rejection_releases_creating_reservation():
    api = API()
    manager = capacity.Manager(api, api.budget, "replica")
    token = manager.acquire("id")
    manager.transition("id", token, "creating")
    manager.transition("id", token, "unstarted")
    assert not api.state["entries"]


def test_orphan_claims_and_sandboxes_reserve_future_pods_without_double_counting():
    api = API()
    api.quotas[0]["spec"]["hard"] = quantities(Resources(*(3 for _ in range(7))))
    api.claims = [{"metadata": {"name": "sandbox-task-orphan"}}]
    api.sandboxes = copy.deepcopy(api.claims)
    assert capacity.fits(api.state, capacity.snapshot(api))
    # Both objects denote one future Pod, not two. A second controller promise
    # reaches the limit before its Pod exists, so it must block admission now.
    api.claims.append({"metadata": {"name": "sandbox-task-second"}})
    assert not capacity.fits(api.state, capacity.snapshot(api))
    api.claims.pop()
    api.pods.append(pod("sandbox-task-orphan", task=True))
    assert capacity.fits(api.state, capacity.snapshot(api))
