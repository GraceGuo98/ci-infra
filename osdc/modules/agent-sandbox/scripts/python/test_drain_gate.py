"""A's real operator barrier, independent of all PR B code and objects."""

import base64
import copy
import hashlib
from pathlib import Path
from types import SimpleNamespace

import drain_gate as gate
import pytest
import yaml


@pytest.fixture
def pod():
    file = Path(__file__).resolve().parents[2] / "kubernetes/base/dispatcher.yaml"
    spec = next(d for d in yaml.safe_load_all(file.read_text()) if d and d["kind"] == "Deployment")["spec"]["template"][
        "spec"
    ]
    return {
        "metadata": {"uid": "old", "name": "old", "labels": {"app": "sandbox-dispatcher"}},
        "spec": copy.deepcopy(spec),
        "status": {"phase": "Running"},
    }


class API:
    def __init__(self, pod=None):
        self.pods = [pod] if pod else []
        self.claims, self.sandboxes, self.sets, self.pools = [], [], [], []
        self.objects = {
            ("namespace", "ai-sandbox"): {"kind": "Namespace"},
            ("crd", "sandboxclaims.extensions.agents.x-k8s.io"): {},
            ("crd", "sandboxes.agents.x-k8s.io"): {},
        }
        for key in list(self.objects):
            if key[0] == "crd":
                self.objects[key] = {"kind": "CRD"}

    def optional(self, kind, name):
        return self.objects.get((kind, name))

    def __call__(self, path):
        return {
            gate.ROOT + "/pods": self.pods,
            gate.CLAIMS: self.claims,
            gate.SANDBOXES: self.sandboxes,
            gate.REPLICASETS: self.sets,
            gate.POOLS: self.pools,
        }[path]


def test_empty_first_install_does_not_need_pause_or_b():
    api = API()
    gate.check(api, paused=False)
    api.objects = {}
    gate.check(api, paused=False)
    with pytest.raises(ValueError, match="no dispatcher"):
        gate.check(api, paused=True, rehearse=True)


@pytest.mark.parametrize("terminating", [False, True])
def test_actual_legacy_pod_blocks_even_without_deployment(pod, terminating):
    pod["spec"]["containers"][0]["readinessProbe"]["httpGet"]["path"] = "/healthz"
    if terminating:
        pod["metadata"]["deletionTimestamp"] = "now"
    api = API(pod)
    with pytest.raises(ValueError, match="active legacy Pods"):
        gate.check(api, paused=True)
    pod["status"]["phase"] = "Failed"
    gate.check(api, paused=True)


def test_live_a_needs_external_submitter_pause_before_any_mutation(pod, monkeypatch):
    monkeypatch.setattr(gate.subprocess, "run", lambda *a, **kw: pytest.fail("must not mutate"))
    with pytest.raises(ValueError, match="pause ALL"):
        gate.check(API(pod), paused=False)


@pytest.mark.parametrize("rehearse", [True, False])
def test_waits_for_old_uid_response_and_task_resource_chain(pod, monkeypatch, rehearse):
    api = API(pod)
    api.objects[("deployment", "sandbox-dispatcher")] = {
        "metadata": {"uid": "dep", "generation": 1},
        "spec": {"replicas": 1, "template": {"metadata": {"annotations": {}}, "spec": {}}},
        "status": {"observedGeneration": 1, "replicas": 1},
    }
    api.claims = [{"metadata": {"name": "claim"}}]
    api.sandboxes = copy.deepcopy(api.claims)
    calls, waiting = [], []
    monkeypatch.setattr(gate.subprocess, "run", lambda args, **kw: calls.append(args))

    def finish(_):
        waiting.append(True)
        # These objects, not just Deployment Ready, define the resource barrier.
        api.pods = [dict(pod, metadata={**pod["metadata"], "uid": "new"})] if rehearse else []
        api.claims, api.sandboxes = [], []
        dep = api.objects[("deployment", "sandbox-dispatcher")]
        dep["metadata"]["generation"] = 2
        dep["status"] = {"observedGeneration": 2, "replicas": 0}
        dep["spec"]["replicas"] = 0
        if rehearse:
            dep["spec"]["template"]["metadata"]["annotations"]["kubectl.kubernetes.io/restartedAt"] = "new"
            api.sets = [
                {
                    "metadata": {
                        "uid": "new-rs",
                        "generation": 1,
                        "labels": {"app": "sandbox-dispatcher"},
                        "ownerReferences": [{"uid": "dep", "controller": True}],
                    },
                    "spec": {"replicas": 1, "template": dep["spec"]["template"]},
                    "status": {"observedGeneration": 1, "replicas": 1},
                }
            ]
            api.pods[0]["metadata"]["ownerReferences"] = [{"uid": "new-rs", "controller": True}]

    gate.check(api, paused=True, rehearse=rehearse, sleep=finish)
    assert waiting == [True]
    assert calls[0][1:3] == (["rollout", "restart"] if rehearse else ["scale", "deployment/sandbox-dispatcher"])
    assert (len(calls) == 2) is rehearse


def test_timeout_does_not_touch_proxy_or_base_dependencies(pod, monkeypatch):
    api = API(pod)
    monkeypatch.setattr(gate.subprocess, "run", lambda *a, **kw: pytest.fail("orphan: no Deployment to scale"))
    with pytest.raises(TimeoutError, match="keep submitters paused"):
        gate.check(api, paused=True, deadline=0)
    with pytest.raises(ValueError, match="no supported"):
        gate.check(API(), paused=True, rehearse=True)


@pytest.mark.parametrize("problem", ["missing", "mismatch", "valid", "no-template"])
def test_existing_credential_cannot_silently_rotate(problem):
    api = API()
    api.objects[("crd", "sandboxtemplates.extensions.agents.x-k8s.io")] = {"kind": "CRD"}
    template = {"spec": {"podTemplate": {"spec": {"containers": [{"args": []}]}}}}
    if problem != "no-template":
        api.objects[("sandboxtemplate", "sandbox-task")] = template
    if problem != "missing":
        api.objects[("secret", "sandboxd-token")] = {"data": {"token": base64.b64encode(b"fixture").decode()}}
    if problem == "valid":
        template["spec"]["podTemplate"]["spec"]["containers"][0]["args"] = [
            "--auth-token-sha256=" + hashlib.sha256(b"fixture").hexdigest()
        ]
    if problem in {"missing", "mismatch"}:
        with pytest.raises(ValueError, match=r"token|maintenance"):
            gate.verify_token(api)
    else:
        gate.verify_token(api)


def test_kubectl_queries_fail_closed_and_reject_partial_inventory(monkeypatch):
    answers = iter(
        [
            SimpleNamespace(stdout='{"items":[]}'),
            SimpleNamespace(stdout=""),
            SimpleNamespace(stdout='{"kind":"Pod"}'),
            SimpleNamespace(stdout='{"items":[],"metadata":{"continue":"more"}}'),
        ]
    )
    monkeypatch.setattr(gate.subprocess, "run", lambda *a, **kw: next(answers))
    api = gate.Kubectl()
    assert api("/pods") == []
    assert api.optional("namespace", "missing") is None
    assert api.optional("pod", "present")["kind"] == "Pod"
    with pytest.raises(ValueError, match="partial inventory"):
        api("/pods")


@pytest.mark.parametrize("command", ["check", "rehearse"])
def test_cli_dispatches_to_real_standalone_gate(monkeypatch, command):
    monkeypatch.setattr(
        gate.sys,
        "argv",
        ["gate", command, "--cluster-id", "fixture", "--cluster-name", "fixture", "--region", "us-east-1"],
    )
    monkeypatch.setattr(gate, "target", lambda *a, **kw: True)
    monkeypatch.setattr(gate, "Kubectl", API)
    assert gate.main() == (1 if command == "rehearse" else 0)


@pytest.mark.parametrize("exists", [True, False])
def test_full_deploy_new_cluster_probe_requires_verified_absence(monkeypatch, exists):
    monkeypatch.setattr(
        gate.sys,
        "argv",
        [
            "gate",
            "check",
            "--cluster-id",
            "fixture",
            "--cluster-name",
            "fixture",
            "--region",
            "us-east-1",
            "--allow-missing-cluster",
        ],
    )

    def target(*args, **kw):
        assert kw["allow_missing"]
        if exists:
            raise ValueError("target selection failed")
        return False

    monkeypatch.setattr(gate, "target", target)
    monkeypatch.setattr(gate, "Kubectl", lambda: pytest.fail("no inventory before identity check"))
    assert gate.main() == (1 if exists else 0)


@pytest.mark.parametrize("resource", ["empty-namespace", "pod", "claim", "absent"])
def test_live_presence_does_not_depend_on_candidate_modules(pod, resource):
    api = API(pod if resource == "pod" else None)
    if resource == "claim":
        api.claims = [{"metadata": {"name": "pending"}}]
    if resource == "absent":
        api.objects = {}
    assert gate.installed(api) == (resource != "absent")


def test_preflight_validates_but_never_scales(pod, monkeypatch):
    api = API(pod)
    api.objects[("deployment", "sandbox-dispatcher")] = {
        "metadata": {"uid": "dep", "generation": 1},
        "spec": {"replicas": 1, "template": {"metadata": {"annotations": {}}, "spec": {}}},
        "status": {"observedGeneration": 1, "replicas": 1},
    }
    monkeypatch.setattr(gate.subprocess, "run", lambda *a, **kw: pytest.fail("preflight must not mutate"))
    gate.check(api, paused=True, preflight=True)
    with pytest.raises(ValueError, match="pause ALL"):
        gate.check(api, paused=False, preflight=True)


@pytest.mark.parametrize("present", [False, True])
def test_cli_inspection_is_read_only(monkeypatch, capsys, present):
    monkeypatch.setattr(
        gate.sys,
        "argv",
        [
            "gate",
            "inspect",
            "--cluster-id",
            "fixture",
            "--cluster-name",
            "fixture",
            "--region",
            "region",
            "--allow-missing-cluster",
        ],
    )
    monkeypatch.setattr(gate, "target", lambda *a, **kw: present)
    monkeypatch.setattr(gate, "Kubectl", API)
    assert gate.main() == 0
    assert capsys.readouterr().out.strip() == ("yes" if present else "no")


def test_scale_ack_is_not_controller_convergence(pod, monkeypatch):
    api = API(pod)
    dep = {
        "metadata": {"uid": "d", "generation": 1},
        "spec": {"replicas": 1, "template": {}},
        "status": {"observedGeneration": 1, "replicas": 1},
    }
    rs = {
        "metadata": {
            "uid": "r",
            "generation": 1,
            "labels": {"app": "sandbox-dispatcher"},
            "ownerReferences": [{"uid": "d", "controller": True}],
        },
        "spec": {"replicas": 1},
        "status": {"observedGeneration": 1, "replicas": 1},
    }
    api.objects[("deployment", "sandbox-dispatcher")] = dep
    api.sets = [rs]

    def scale(*a, **kw):
        dep["metadata"]["generation"] = 2
        dep["spec"]["replicas"] = 0
        api.pods = []  # the dangerous transient empty list

    monkeypatch.setattr(gate.subprocess, "run", scale)
    ticks = []

    def progress(_):
        ticks.append(1)
        if len(ticks) == 1:
            dep["status"] = {"observedGeneration": 2, "replicas": 0}
            api.pods = [{**pod, "metadata": {**pod["metadata"], "uid": "late-old-pod"}}]
        elif len(ticks) == 2:
            rs["spec"]["replicas"] = 0
            rs["metadata"]["generation"] = 2
            rs["status"] = {"observedGeneration": 2, "replicas": 0}
        else:
            api.pods = []

    gate.check(api, paused=True, sleep=progress)
    assert len(ticks) == 3


def test_expired_empty_inventory_is_not_success(monkeypatch):
    now = [0]
    api = API()
    original = api.optional

    def optional(kind, name):
        result = original(kind, name)
        if kind == "deployment":
            now[0] = 11
        return result

    api.optional = optional
    with pytest.raises(TimeoutError):
        gate.check(api, paused=True, deadline=10, clock=lambda: now[0])


def test_query_budget_is_shared_and_warm_pool_rejected(pod, monkeypatch):
    api = gate.Kubectl()
    api.deadline = 10
    api.clock = lambda: 8
    calls = []
    monkeypatch.setattr(
        gate.subprocess, "run", lambda *a, **kw: calls.append(kw["timeout"]) or SimpleNamespace(stdout='{"items":[]}')
    )
    assert api("/pods") == []
    assert calls == [2]
    api.clock = lambda: 11
    with pytest.raises(TimeoutError):
        api("/pods")
    fake = API(pod)
    fake.objects[("crd", "sandboxwarmpools.extensions.agents.x-k8s.io")] = {"kind": "CRD"}
    fake.pools = [{"spec": {"replicas": 1}}]
    with pytest.raises(ValueError, match="warm pool"):
        gate.check(fake, paused=True)


def test_read_only_verify_refuses_reopened_controller(pod, monkeypatch):
    api = API(pod)
    monkeypatch.setattr(gate.subprocess, "run", lambda *a, **kw: pytest.fail("verify must not scale"))
    with pytest.raises(ValueError, match="no longer quiescent"):
        gate.check(api, paused=True, verify=True)


def test_rehearsal_tracks_late_old_generation_pods(pod, monkeypatch):
    import copy

    api = API(pod)
    old_template = {"metadata": {"annotations": {"kubectl.kubernetes.io/restartedAt": "old"}}, "spec": {}}
    dep = {
        "metadata": {"uid": "d", "generation": 1},
        "spec": {"replicas": 1, "template": copy.deepcopy(old_template)},
        "status": {"observedGeneration": 1, "replicas": 1},
    }
    api.objects[("deployment", "sandbox-dispatcher")] = dep

    def rs(uid, tpl, replicas=1):
        return {
            "metadata": {"uid": uid, "generation": 1, "ownerReferences": [{"uid": "d", "controller": True}]},
            "spec": {"replicas": replicas, "template": tpl},
            "status": {"observedGeneration": 1, "replicas": replicas},
        }

    api.sets = [rs("initial", old_template)]
    calls = []

    def restart(args, **kw):
        calls.append(args)
        if args[1] == "rollout" and args[2] == "restart":
            dep["metadata"]["generation"] = 2
            dep["spec"]["template"] = {
                "metadata": {"annotations": {"kubectl.kubernetes.io/restartedAt": "new"}},
                "spec": {},
            }
            api.pods = []
            api.sets = []

    monkeypatch.setattr(gate.subprocess, "run", restart)
    ticks = []

    def progress(_):
        ticks.append(1)
        if len(ticks) == 1:
            dep["status"]["observedGeneration"] = 2
            api.sets = [rs("new", dep["spec"]["template"]), rs("late-old", old_template)]
            api.pods = [
                {
                    **pod,
                    "metadata": {
                        **pod["metadata"],
                        "uid": "late-pod",
                        "ownerReferences": [{"uid": "late-old", "controller": True}],
                    },
                }
            ]
        elif len(ticks) == 2:
            api.sets[1]["spec"]["replicas"] = 0
            api.sets[1]["status"]["replicas"] = 0
        else:
            api.pods = []

    gate.check(api, paused=True, rehearse=True, sleep=progress)
    assert len(ticks) == 3
    assert calls[-1][1:3] == ["rollout", "status"]
