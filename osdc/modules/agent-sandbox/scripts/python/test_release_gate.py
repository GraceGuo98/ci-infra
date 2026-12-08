"""Release barriers run before dependent mutations, using actual Pod and quota state."""

import copy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
import release_gate as gate
import yaml
from release_render import render
from sandbox_budget import Resources
from test_capacity import API, pod, quantities


@pytest.fixture
def documents():
    base = Path(__file__).resolve().parents[2] / "kubernetes/base"
    names = yaml.safe_load((base / "kustomization.yaml").read_text())["resources"]
    return [d for name in names for d in yaml.safe_load_all((base / name).read_text()) if d]


class Cluster(API):
    def __init__(self):
        super().__init__()
        self.exists = True
        self.configs = {}
        self.changes = []
        self.deployment = False

    def optional(self, kind, name):
        if kind == "namespace":
            return {} if self.exists else None
        if kind == "deployment":
            return {"kind": "Deployment"} if self.deployment else None
        if name == "dispatcher-capacity":
            return self("GET", gate.ROOT + "/configmaps/dispatcher-capacity")
        return self.configs.get(name)

    def apply_config(self, name, data):
        self.changes.append(name)
        if name == "dispatcher-capacity":
            self.state = json.loads(data["state.json"])
            self.version += 1
        else:
            self.configs[name] = {"data": copy.deepcopy(data)}


def test_identical_previous_render_still_fails_combined_full_load_gate(documents):
    current = render(documents)
    with pytest.raises(ValueError, match="combined release-overlap"):
        gate.strict_transition(current, current, current)
    changed = copy.deepcopy(current)
    next(d for d in changed if d["kind"] == "Deployment")["spec"]["replicas"] += 1
    with pytest.raises(ValueError, match="baseline changed"):
        gate.strict_transition(current, current, changed)


@pytest.mark.parametrize("deployment_exists", [False, True])
def test_legacy_running_or_terminating_pod_blocks_before_any_mutation(documents, deployment_exists):
    api = Cluster()
    api.deployment = deployment_exists
    old = pod("legacy")
    old["metadata"]["deletionTimestamp"] = "now"
    api.pods = [old]
    with pytest.raises(ValueError, match="active legacy Pods"):
        gate.check(api, render(documents), "maintenance")
    assert api.changes == []


def test_terminal_legacy_record_does_not_block_empty_maintenance(documents):
    api = Cluster()
    api.pods = [pod("finished")]
    api.pods[0]["status"]["phase"] = "Failed"
    api.quotas[0]["status"]["used"] = quantities(Resources())
    gate.check(api, render(documents), "maintenance", deadline=1)
    assert api.state["open"] is False
    assert api.state["release_old_uids"] == []


def test_maintenance_timeout_retains_pause_and_uncertain_reservation(documents):
    api = Cluster()
    api.pods = []
    api.state["entries"]["unknown"] = {"owner": "gone", "state": "creating", "observed": False, "token": "x"}
    now = [0]

    def advance(_):
        now[0] += 1

    with pytest.raises(TimeoutError, match="remains paused"):
        gate.check(api, render(documents), "maintenance", deadline=1, clock=lambda: now[0], sleep=advance)
    assert not api.state["open"]
    assert "unknown" in api.state["entries"]


def test_budget_generation_change_requires_closed_empty_ledger(documents):
    api = Cluster()
    with pytest.raises(ValueError, match="live reservation"):
        gate.initialize(api, render(documents))
    api.state["open"] = False
    api.state["release_old_uids"] = ["old"]
    gate.initialize(api, render(documents))
    assert api.state["budget"] == gate.budget_of(render(documents))
    assert api.state["release_old_uids"] == ["old"]
    gate.initialize(api, render(documents))
    assert not api.state["open"]


@pytest.mark.parametrize("lost", ["open", "entries"])
def test_child_module_must_verify_full_release_barrier(documents, lost):
    api = Cluster()
    api.state["open"] = False
    if lost == "open":
        api.state["open"] = True
    else:
        api.state["entries"]["pending"] = {"owner": "replica", "state": "creating", "observed": False, "token": "x"}
    # This Pod is infrastructure, not a dispatcher, so legacy spec isn't relevant.
    api.pods[0]["metadata"]["labels"]["app"] = "proxy"
    with pytest.raises(ValueError, match="barrier"):
        gate.check(api, render(documents), "maintenance", held=True)


def test_new_namespace_has_no_previous_workload_to_drain(documents):
    api = Cluster()
    api.exists = False
    gate.check(api, render(documents), "rolling")
    assert api.changes == []


def test_render_budget_is_derived_from_exact_checked_graph(documents):
    result = render(documents)
    budget = gate.budget_of(result)
    assert budget["slots"] == 12
    assert budget["task"]["pods"] == 1
    assert budget["infrastructure"]["pods"] == 7
    docs = copy.deepcopy(documents)
    next(d for d in docs if d["kind"] == "SandboxWarmPool")["spec"]["replicas"] = 1
    with pytest.raises(ValueError, match="zero-warm"):
        render(docs)


def test_complete_waits_for_actual_old_uid_before_opening(documents, monkeypatch):
    api = Cluster()
    current = render(documents)
    api.state = {"budget": gate.budget_of(current), "open": False, "entries": {}, "release_old_uids": ["old-uid"]}
    old = pod("old-response", "old-uid")
    old["metadata"]["labels"]["app"] = "proxy"
    api.pods = [old]
    api.quotas[0]["status"]["used"] = quantities(Resources(1, 1, 1, 1, 1, 1, 1))
    api.configs["dispatcher-pending-release"] = {
        "data": {"source.json": json.dumps(current), "final.json": json.dumps(current)}
    }
    monkeypatch.setattr(
        gate.subprocess, "run", lambda *a, **k: SimpleNamespace(stdout=json.dumps({"items": current}), returncode=0)
    )
    observed = []

    def drain(_):
        observed.append(api.state["open"])
        api.pods = []
        api.quotas[0]["status"]["used"] = quantities(Resources())

    monkeypatch.setattr(gate.time, "sleep", drain)
    gate.complete(api)
    assert observed == [False]
    assert api.state["open"]
    assert "dispatcher-release" in api.configs


def supported_pod(documents):
    deployment = next(
        d for d in documents if d["kind"] == "Deployment" and d["metadata"]["name"] == "sandbox-dispatcher"
    )
    return {
        "metadata": {"name": "current", "uid": "current", **copy.deepcopy(deployment["spec"]["template"]["metadata"])},
        "spec": copy.deepcopy(deployment["spec"]["template"]["spec"]),
        "status": {"phase": "Running"},
    }


@pytest.mark.parametrize("problem", ["absent", "scoped", "hard", "used"])
def test_live_quota_must_be_complete_and_unscoped(problem):
    api = Cluster()
    if problem == "absent":
        api.quotas = []
    elif problem == "scoped":
        api.quotas[0]["spec"]["scopes"] = ["NotTerminating"]
    else:
        api.quotas[0]["spec" if problem == "hard" else "status"][problem] = {}
    with pytest.raises(ValueError, match="ResourceQuota"):
        gate.checked_inventory(api)


def test_subset_preserves_list_order_and_requires_every_saved_field():
    assert gate.subset({"a": [1, {"b": 2}]}, {"a": [1, {"b": 2, "defaulted": True}], "extra": 1})
    assert not gate.subset([1], [1, 2])
    assert not gate.subset([1, 2], [2, 1])
    assert not gate.subset({"a": 1}, {})


@pytest.mark.parametrize("mode", ["rolling", "drain-rolling"])
@pytest.mark.parametrize("problem", ["protocol", "baseline", "drift", "dependencies", "full", "ledger", "none"])
def test_online_release_checks_real_baseline_before_freezing(documents, monkeypatch, mode, problem):
    current = render(documents)
    # Strict rolling fits a deliberately generous quota; stock limits remain untouched.
    next(d for d in current if d["kind"] == "ResourceQuota")["spec"]["hard"] = {
        "pods": "100",
        "requests.cpu": "1000",
        "limits.cpu": "1000",
        "requests.memory": "1Ti",
        "limits.memory": "1Ti",
        "requests.ephemeral-storage": "1Ti",
        "limits.ephemeral-storage": "1Ti",
    }
    api = Cluster()
    api.state["budget"] = gate.budget_of(current)
    api.quotas[0]["spec"]["hard"] = next(d for d in current if d["kind"] == "ResourceQuota")["spec"]["hard"]
    api.pods = [supported_pod(current)]
    api.configs["dispatcher-release"] = {
        "data": {"source.json": json.dumps(current), "final.json": json.dumps(current)}
    }
    live = copy.deepcopy(current)
    if problem == "protocol":
        api.pods[0]["spec"]["containers"][0]["env"] = [
            e for e in api.pods[0]["spec"]["containers"][0]["env"] if e["name"] != "CAPACITY_BUDGET_FILE"
        ]
    elif problem == "baseline":
        del api.configs["dispatcher-release"]
    elif problem == "drift":
        next(d for d in live if d["kind"] == "Deployment")["spec"]["replicas"] += 1
    elif problem == "dependencies":
        next(d for d in current if d["kind"] == "Service")["metadata"]["labels"]["changed"] = "true"
    elif problem == "ledger":
        original = api.optional
        monkeypatch.setattr(
            api, "optional", lambda kind, name: None if name == "dispatcher-capacity" else original(kind, name)
        )
    monkeypatch.setattr(gate, "actual_objects", lambda previous: live)
    if problem == "none":
        gate.check(api, current, mode, restart_only=True)
        assert not api.state["open"]
        assert api.state["release_old_uids"] == ["current"]
    else:
        with pytest.raises(ValueError, match=r"protocol|capacity|baseline|maintenance|changes"):
            gate.check(api, current, mode, restart_only=True, full=problem == "full")
        assert api.state["open"]


@pytest.mark.parametrize("failure", ["timeout", "lost"])
def test_closed_rollout_waits_on_actual_resource_budget(documents, monkeypatch, failure):
    current = render(documents)
    api = Cluster()
    api.pods = [supported_pod(current)]
    api.state["budget"] = gate.budget_of(current)
    api.configs["dispatcher-release"] = {
        "data": {"source.json": json.dumps(current), "final.json": json.dumps(current)}
    }
    monkeypatch.setattr(gate, "actual_objects", lambda previous: current)
    # Quota-controller lag prevents a previously fitting candidate from proceeding.
    api.quotas[0]["status"]["used"] = quantities(Resources(*(10**15 for _ in range(7))))
    now = [0]

    def tick(_):
        now[0] += 1
        if failure == "lost":
            api.state["open"] = True

    with pytest.raises((TimeoutError, ValueError), match=r"paused|lost"):
        gate.check(api, current, "drain-rolling", restart_only=True, deadline=2, clock=lambda: now[0], sleep=tick)


def test_held_barrier_cannot_ignore_orphan_work(documents):
    api = Cluster()
    api.state["open"] = False
    api.pods = [pod("sandbox-task-orphan", task=True)]
    with pytest.raises(ValueError, match="no longer empty"):
        gate.check(api, render(documents), "maintenance", held=True)
    api.pods = []
    gate.check(api, render(documents), "maintenance", held=True)


def test_empty_first_install_does_not_need_a_task_api_or_ledger(documents, monkeypatch):
    api = Cluster()
    api.pods = []
    original = api.optional
    monkeypatch.setattr(
        api, "optional", lambda kind, name: None if name == "dispatcher-capacity" else original(kind, name)
    )
    gate.check(api, render(documents), "rolling")
    api.configs["sandboxclaims.extensions.agents.x-k8s.io"] = {"kind": "CRD"}
    api.configs["sandboxes.agents.x-k8s.io"] = {"kind": "CRD"}
    api.quotas = []  # interrupted first install: no workload and no ledger to preserve
    gate.check(api, render(documents), "rolling")


def test_maintenance_scales_only_dispatcher_and_retains_dependents_until_gc(documents, monkeypatch):
    api = Cluster()
    api.deployment = True
    api.pods = [supported_pod(render(documents)), pod("sandbox-task-a", task=True)]
    api.claims = [{"metadata": {"name": "sandbox-task-a"}}]
    api.sandboxes = copy.deepcopy(api.claims)
    calls = []
    monkeypatch.setattr(gate.subprocess, "run", lambda args, **kw: calls.append(args))

    def finish(_):
        assert not api.state["open"]
        api.pods, api.claims, api.sandboxes = [], [], []
        api.quotas[0]["status"]["used"] = quantities(Resources())

    gate.check(api, render(documents), "maintenance", sleep=finish)
    assert calls == [["kubectl", "scale", "deployment/sandbox-dispatcher", "-n", "ai-sandbox", "--replicas=0"]]


def test_stage_records_actual_api_defaults_and_complete_refuses_budget_drift(documents, monkeypatch):
    current = render(documents)
    api = Cluster()
    api.pods = []
    api.state = {"budget": gate.budget_of(current), "open": False, "entries": {}}
    api.quotas[0]["status"]["used"] = quantities(Resources())
    actual = copy.deepcopy(current)
    actual[0]["metadata"]["uid"] = "api-default"
    monkeypatch.setattr(gate.subprocess, "run", lambda *a, **k: SimpleNamespace(stdout=json.dumps({"items": actual})))
    gate.stage(api, current, "applied.yaml")
    assert "api-default" in api.configs["dispatcher-pending-release"]["data"]["final.json"]
    altered = copy.deepcopy(actual)
    budget = gate.budget_of(altered)
    budget["slots"] += 1
    next(d for d in altered if d["kind"] == "ConfigMap" and d["metadata"]["name"] == "dispatcher-budget")["data"][
        "budget.json"
    ] = json.dumps(budget)
    monkeypatch.setattr(gate, "actual_objects", lambda previous: altered)
    with pytest.raises(ValueError, match="budget drifted"):
        gate.complete(api)
    assert not api.state["open"]
    assert "dispatcher-release" not in api.configs


def test_complete_timeout_and_missing_stage_never_reopen(documents, monkeypatch):
    api = Cluster()
    with pytest.raises(ValueError, match="staged"):
        gate.complete(api)
    current = render(documents)
    api.configs["dispatcher-pending-release"] = {
        "data": {"source.json": json.dumps(current), "final.json": json.dumps(current)}
    }
    api.state = {
        "budget": gate.budget_of(current),
        "open": False,
        "entries": {"a": {"owner": "replica", "token": "t", "state": "creating", "observed": False}},
    }
    monkeypatch.setattr(gate.subprocess, "run", lambda *a, **k: None)
    times = iter([0, 2701])
    monkeypatch.setattr(gate.time, "monotonic", lambda: next(times))
    with pytest.raises(TimeoutError, match="barrier incomplete"):
        gate.complete(api)
    assert not api.state["open"]


def test_kubectl_transport_cas_and_absence_are_distinct(monkeypatch):
    responses = []
    calls = []

    def run(args, **kwargs):
        calls.append((args, kwargs))
        return responses.pop(0)

    monkeypatch.setattr(gate.subprocess, "run", run)
    api = gate.Kubectl()
    responses.append(SimpleNamespace(returncode=0, stdout='{"ok": true}'))
    assert api("GET", "/x")["ok"]
    responses.append(SimpleNamespace(returncode=1, stderr="Conflict"))
    from kube import Conflict

    with pytest.raises(Conflict):
        api("PUT", "/x", {})
    responses.append(SimpleNamespace(returncode=1, stderr="Forbidden"))
    with pytest.raises(RuntimeError, match="Forbidden"):
        api("GET", "/x")
    responses.extend([SimpleNamespace(stdout=""), SimpleNamespace(stdout=""), SimpleNamespace(stdout="")])
    assert api.optional("configmap", "absent") is None
    api.apply_config("new", {"x": "y"})
    assert calls[-1][0] == ["kubectl", "create", "-f", "-"]
    responses.extend(
        [SimpleNamespace(stdout='{"metadata":{"resourceVersion":"7"}}'), SimpleNamespace(returncode=0, stdout="{}")]
    )
    api.apply_config("existing", {})
    assert json.loads(calls[-1][1]["input"])["metadata"]["resourceVersion"] == "7"
    responses.append(SimpleNamespace(returncode=0, stdout='{"items":[{"kind":"Pod"}]}'))
    assert gate.actual_objects([]) == [{"kind": "Pod"}]


@pytest.mark.parametrize("command", ["check", "initialize", "stage", "complete"])
def test_cli_dispatches_checked_candidate(tmp_path, documents, monkeypatch, command):
    file = tmp_path / "render.yaml"
    file.write_text(yaml.safe_dump_all(documents))
    monkeypatch.setattr(gate.sys, "argv", ["release_gate", command, str(file), "--final", "final.yaml"])
    seen = []
    monkeypatch.setattr(gate, command, lambda *a, **kw: seen.append(a))
    assert gate.main() == 0
    assert seen


@pytest.mark.parametrize("problem", ["path", "final", "query", "new-cluster"])
def test_cli_fail_closed_and_verified_new_cluster(tmp_path, documents, monkeypatch, capsys, problem):
    file = tmp_path / "render.yaml"
    file.write_text(yaml.safe_dump_all(documents))
    argv = ["gate", "check", str(file), "--full", "--cluster-name", "staging", "--region", "us-east-1"]
    if problem == "path":
        argv = ["gate", "initialize"]
    elif problem == "final":
        argv = ["gate", "stage", str(file)]
    monkeypatch.setattr(gate.sys, "argv", argv)
    monkeypatch.setattr(
        gate.subprocess,
        "run",
        lambda *a, **kw: SimpleNamespace(
            returncode=1, stderr="(ResourceNotFoundException)" if problem == "new-cluster" else "Forbidden"
        ),
    )
    assert gate.main() == (0 if problem == "new-cluster" else 1)
    assert bool(capsys.readouterr().err) == (problem != "new-cluster")


@pytest.mark.parametrize("invalid", [True, False])
def test_render_cli_validates_and_outputs_budget(documents, monkeypatch, capsys, invalid):
    import io

    import release_render

    monkeypatch.setattr(release_render.sys, "argv", ["release_render"])
    monkeypatch.setattr(
        release_render.sys, "stdin", io.StringIO("kind: unknown" if invalid else yaml.safe_dump_all(documents))
    )
    assert release_render.main() == (2 if invalid else 0)
    output = capsys.readouterr()
    if not invalid:
        assert gate.budget_of(list(yaml.safe_load_all(output.out)))["slots"] == 12


@pytest.mark.parametrize("problem", ["missing", "mismatch", "valid", "no-template"])
def test_installed_credential_is_verified_before_any_mutation(documents, problem):
    import base64
    import hashlib

    api = Cluster()
    api.configs["sandboxtemplates.extensions.agents.x-k8s.io"] = {"kind": "CustomResourceDefinition"}
    template = copy.deepcopy(next(d for d in documents if d["kind"] == "SandboxTemplate"))
    if problem != "no-template":
        api.configs["sandbox-task"] = template
    if problem != "missing":
        api.configs["sandboxd-token"] = {"data": {"token": base64.b64encode(b"test-credential").decode()}}
    if problem == "valid":
        template["spec"]["podTemplate"]["spec"]["containers"][0]["args"] = [
            "--auth-token-sha256=" + hashlib.sha256(b"test-credential").hexdigest()
        ]
    if problem in {"missing", "mismatch"}:
        with pytest.raises(ValueError, match=r"token|credential"):
            gate.verify_token(api)
    else:
        gate.verify_token(api)
    assert not api.changes


def test_rehearsal_preserves_dependencies_and_uses_closed_rollout_barrier(documents, monkeypatch):
    api = Cluster()
    with pytest.raises(ValueError, match="candidate deployment"):
        gate.rehearse(api)
    current = render(documents)
    api.configs["dispatcher-release"] = {
        "data": {"source.json": json.dumps(current), "final.json": json.dumps(current)}
    }
    calls = []
    monkeypatch.setattr(gate, "check", lambda a, d, mode, **kw: calls.append(mode))
    monkeypatch.setattr(gate.subprocess, "run", lambda args, **kw: calls.append(args))
    monkeypatch.setattr(gate, "actual_objects", lambda d: d)
    monkeypatch.setattr(gate, "complete", lambda a: calls.append("complete"))
    gate.rehearse(api)
    assert calls == [
        "drain-rolling",
        ["kubectl", "rollout", "restart", "deployment/sandbox-dispatcher", "-n", "ai-sandbox"],
        "complete",
    ]
    monkeypatch.setattr(gate, "Kubectl", lambda: api)
    monkeypatch.setattr(gate.sys, "argv", ["gate", "rehearse"])
    assert gate.main() == 0


def test_module_mutations_cannot_be_declared_safe_from_unresolved_templates(documents, monkeypatch):
    api = Cluster()
    current = render(documents)
    api.pods = [supported_pod(current)]
    api.configs["dispatcher-release"] = {
        "data": {"source.json": json.dumps(current), "final.json": json.dumps(current)}
    }
    monkeypatch.setattr(gate, "actual_objects", lambda previous: current)
    with pytest.raises(ValueError, match="Tofu mutations require coordinated maintenance"):
        gate.check(api, current, "drain-rolling")
    assert api.state["open"]


def test_initialize_creates_only_a_closed_ledger_for_first_install(documents, monkeypatch):
    api = Cluster()
    monkeypatch.setattr(api, "optional", lambda *a: None)
    gate.initialize(api, render(documents))
    assert api.state["budget"] == gate.budget_of(render(documents))
    assert api.state["entries"] == {}
    assert api.state["open"] is False


@pytest.mark.parametrize("problem", ["graph", "open"])
def test_complete_checks_final_graph_and_closed_barrier_before_reopening(documents, monkeypatch, problem):
    api = Cluster()
    current = render(documents)
    api.state = {"budget": gate.budget_of(current), "open": problem == "open", "entries": {}}
    api.pods = []
    api.quotas[0]["status"]["used"] = quantities(Resources())
    api.configs["dispatcher-pending-release"] = {
        "data": {"source.json": json.dumps(current), "final.json": json.dumps(current)}
    }
    monkeypatch.setattr(gate.subprocess, "run", lambda *a, **kw: None)
    changed = copy.deepcopy(current)
    next(d for d in changed if d["kind"] == "SandboxTemplate")["spec"]["podTemplate"]["spec"]["containers"][0][
        "resources"
    ]["requests"]["cpu"] = "1m"
    monkeypatch.setattr(gate, "actual_objects", lambda previous: changed)
    with pytest.raises(ValueError, match=r"graph drifted|barrier was lost"):
        gate.complete(api)
    assert "dispatcher-release" not in api.configs


@pytest.mark.parametrize("operation", ["maintenance", "initialize"])
def test_operator_cas_never_erases_a_reservation_added_after_initial_read(documents, monkeypatch, operation):
    api = Cluster()
    api.pods = [supported_pod(render(documents))]
    original = api.optional
    injected = []

    def optional(kind, name):
        obj = original(kind, name)
        if name == "dispatcher-capacity" and not injected:
            injected.append(True)
            # A replica commits its reservation after the operator read its old
            # snapshot, before the operator attempts to close/change the ledger.
            api.state["entries"]["racing"] = {
                "owner": "current",
                "token": "nonce",
                "state": "creating",
                "observed": False,
            }
            api.version += 1
        return obj

    monkeypatch.setattr(api, "optional", optional)
    if operation == "initialize":
        with pytest.raises(ValueError, match="live reservation"):
            gate.initialize(api, render(documents))
    else:
        with pytest.raises(TimeoutError, match="remains paused"):
            gate.check(api, render(documents), "maintenance", deadline=0)
        assert not api.state["open"]
    assert "racing" in api.state["entries"]
