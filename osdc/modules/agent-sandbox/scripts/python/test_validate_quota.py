"""Offline quota accounting: quantities, rendered configuration and exit policy."""

import copy
import io
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml
from validate_quota import Resources, analyze, main, parse_bytes, parse_cpu, pod_resources, surge_count

MODULE = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="session")
def baseline_documents():
    # Unit fixtures follow the checked-in resources, without requiring kubectl/network.
    # The CLI/deploy path consumes one final Kustomize render, never these source files.
    base = MODULE / "kubernetes/base"
    resources = yaml.safe_load((base / "kustomization.yaml").read_text())["resources"]
    return [doc for name in resources for doc in yaml.safe_load_all((base / name).read_text()) if doc]


@pytest.fixture
def documents(baseline_documents):
    return copy.deepcopy(baseline_documents)


def resource(documents, kind, name):
    return next(doc for doc in documents if doc["kind"] == kind and doc["metadata"]["name"] == name)


@pytest.mark.parametrize(
    ("value", "expected"),
    [("500m", 500), ("200m", 200), ("50m", 50), ("2", 2000), (2, 2000), ("0.5", 500), ("0", 0), ("0.001", 1)],
)
def test_cpu(value, expected):
    assert parse_cpu(value) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("4Gi", 4294967296),
        ("20Gi", 21474836480),
        ("256Mi", 268435456),
        ("1024Mi", 1073741824),
        ("1Gi", 1073741824),
        ("1Ki", 1024),
        (0, 0),
        ("1.5Gi", 1610612736),
        ("1G", 1000000000),
    ],
)
def test_bytes(value, expected):
    assert parse_bytes(value) == expected


@pytest.mark.parametrize(
    ("parser", "value"),
    [
        (parse_cpu, "0.0001"),
        (parse_cpu, "0.1m"),
        (parse_cpu, "1Gi"),
        (parse_bytes, "1.1"),
        (parse_bytes, "400m"),
        (parse_bytes, "1e9"),
        (parse_cpu, "-1"),
        (parse_bytes, "-1Gi"),
        (parse_cpu, True),
        (parse_bytes, None),
        (parse_cpu, 0.5),
        (parse_cpu, "NaN"),
        (parse_bytes, ""),
        (parse_bytes, "1 Gi"),
        (parse_cpu, "9223372036854775808"),
    ],
)
def test_invalid_quantity(parser, value):
    with pytest.raises(ValueError, match="quantity"):
        parser(value)


def test_current_steady_budget(documents):
    report = analyze(documents)
    assert report.slots == 12
    steady = report.scenarios["steady"]
    assert steady.pods == 18
    assert steady.cpu_requests == 24700
    assert steady.cpu_limits == 27000
    assert steady.memory_requests == 48 * 1024**3 + 896 * 1024**2
    assert steady.memory_limits == 50 * 1024**3
    assert steady.storage_requests == 242 * 1024**3 + 512 * 1024**2
    assert steady.storage_limits == 244 * 1024**3
    assert report.scenarios["dispatcher-refresh"].cpu_limits == 27700
    assert report.scenarios["refresh-overlap"].cpu_limits == 27900
    assert report.scenarios["steady-refresh"].cpu_limits == 27200
    assert report.scenarios["dispatcher-termination"].cpu_limits == 28200
    assert report.scenarios["all-rollouts"].cpu_limits == 30400
    assert report.scenarios["rollout-task-capacity"].cpu_limits == 52200
    assert report.scenarios["rollout-task-capacity"].pods == 33
    assert report.scenarios["unreclaimed-sandbox"].cpu_limits == 29000


def test_scale_and_warm_pool_follow_rendered_input(documents):
    resource(documents, "Deployment", "sandbox-dispatcher")["spec"]["replicas"] = 3
    resource(documents, "SandboxWarmPool", "sandbox-task")["spec"]["replicas"] = 2
    report = analyze(documents)
    assert report.slots == 18
    assert report.scenarios["steady"].cpu_limits == 43500
    assert report.scenarios["steady"].pods == 27


def test_warm_pool_requires_explicit_replicas(documents, capsys):
    pool = resource(documents, "SandboxWarmPool", "sandbox-task")["spec"]
    del pool["replicas"]
    code, output = run_cli(documents, capsys)
    assert code == 2
    assert "CRD defaults to 1" in output.err
    pool["replicas"] = 0
    assert analyze(documents).warm_pods == 0
    pool["replicas"] = 1
    assert analyze(documents).warm_pods == 1
    assert run_cli(documents, capsys)[0] == 1


def test_routine_refresh_is_a_required_budget(documents, capsys):
    resource(documents, "ResourceQuota", "ai-sandbox")["spec"]["hard"]["limits.cpu"] = "27"
    code, output = run_cli(documents, capsys)
    assert code == 1
    assert "PASS steady " in output.out
    assert "FAIL steady-refresh " in output.out
    assert "deficit=200m" in output.out


@pytest.mark.parametrize(
    "dimension",
    [
        "pods",
        "requests.cpu",
        "limits.cpu",
        "requests.memory",
        "limits.memory",
        "requests.ephemeral-storage",
        "limits.ephemeral-storage",
    ],
)
def test_each_required_dimension_has_independent_limit(documents, capsys, dimension):
    demand = analyze(documents).scenarios["steady-refresh"].budget()
    hard = resource(documents, "ResourceQuota", "ai-sandbox")["spec"]["hard"]
    for name, amount in demand.items():
        hard[name] = f"{amount + 100}m" if name.endswith(".cpu") else str(amount + 100)
    hard[dimension] = f"{demand[dimension] - 1}m" if dimension.endswith(".cpu") else str(demand[dimension] - 1)
    code, output = run_cli(documents, capsys)
    assert code == 1
    lines = output.out.split("FAIL steady-refresh ")[1].splitlines()[1:8]
    assert [line.strip().split(":")[0] for line in lines if "deficit=" in line] == [dimension]


def test_recreate_removes_only_dispatcher_pod_overlap(documents):
    dispatcher = resource(documents, "Deployment", "sandbox-dispatcher")["spec"]
    dispatcher["strategy"] = {"type": "Recreate"}
    report = analyze(documents)
    assert report.scenarios["dispatcher-termination"] == report.scenarios["steady-refresh"]
    assert report.scenarios["rollout-task-capacity"].pods == 31
    assert report.scenarios["rollout-task-capacity"].cpu_limits == 51200


def test_unregistered_required_scenario_fails_closed(documents, monkeypatch, capsys):
    import validate_quota

    monkeypatch.setattr(validate_quota, "SCENARIOS", {**validate_quota.SCENARIOS, "missing": True})
    code, output = run_cli(documents, capsys)
    assert code == 2
    assert "registry" in output.err


def run_cli(documents, capsys, *args):
    code = main(list(args), stdin=io.StringIO(yaml.safe_dump_all(documents)))
    return code, capsys.readouterr()


def test_diagnostics_do_not_silently_become_required(documents, capsys, tmp_path):
    code, out = run_cli(documents, capsys)
    assert code == 0
    assert "WARN all-rollouts" in out.out
    assert "limits.cpu" in out.out
    assert "deficit=2400m" in out.out
    assert "PASS steady" in out.out
    previous = tmp_path / "previous.yaml"
    previous.write_text(yaml.safe_dump_all(documents))
    code, out = run_cli(documents, capsys, "--require-scenario", "all-rollouts", "--previous-manifest", str(previous))
    assert code == 1
    assert "FAIL all-rollouts" in out.out


@pytest.mark.parametrize("scenario", ["dispatcher-termination", "all-rollouts", "rollout-task-capacity"])
def test_generation_gate_requires_an_explicit_previous_render(documents, capsys, scenario):
    code, out = run_cli(documents, capsys, "--require-scenario", scenario)
    assert code == 2
    assert "--previous-manifest is required" in out.err
    assert "PASS" not in out.out


def test_reduced_cap_cannot_replace_the_old_generation_budget(documents, capsys, tmp_path):
    previous = copy.deepcopy(documents)
    baseline = tmp_path / "previous.yaml"
    baseline.write_text(yaml.safe_dump_all(previous))
    container = resource(documents, "Deployment", "sandbox-dispatcher")["spec"]["template"]["spec"]["containers"][0]
    next(e for e in container["env"] if e["name"] == "MAX_CONCURRENT_TASKS")["value"] = "2"
    assert analyze(documents).scenarios["rollout-task-capacity"].cpu_limits == 20200  # same-spec estimate only
    before = copy.deepcopy(previous)
    overlap = analyze(documents, previous_documents=previous).scenarios["rollout-task-capacity"]
    assert overlap.pods == 25
    assert overlap.cpu_limits == 36200
    assert previous == before
    code, out = run_cli(
        documents, capsys, "--require-scenario", "rollout-task-capacity", "--previous-manifest", str(baseline)
    )
    assert code == 1
    assert "FAIL rollout-task-capacity" in out.out
    assert "declared-previous-and-new" in out.out


def test_previous_resources_and_replicas_are_independent_of_new_specs(documents):
    previous = copy.deepcopy(documents)
    deployment = resource(previous, "Deployment", "sandbox-dispatcher")["spec"]
    deployment["replicas"] = 3
    deployment["strategy"] = {"type": "Recreate"}  # new RollingUpdate governs the transition
    deployment["template"]["spec"]["containers"][0]["resources"]["limits"]["cpu"] = "1"
    template = resource(previous, "SandboxTemplate", "sandbox-task")["spec"]["podTemplate"]["spec"]
    template["containers"][0]["resources"]["limits"]["cpu"] = "4"
    resource(previous, "SandboxWarmPool", "sandbox-task")["spec"]["replicas"] = 1
    overlap = analyze(documents, previous_documents=previous).scenarios["rollout-task-capacity"]
    assert overlap.pods == 41  # new 18 + old 3 dispatchers + 18 tasks + 1 warm + refresh
    assert overlap.cpu_limits == 130200  # new and old slots can both receive the shared 4-core template
    resource(documents, "Deployment", "sandbox-dispatcher")["spec"]["strategy"] = {"type": "Recreate"}
    recreated = analyze(documents, previous_documents=previous)
    assert recreated.scenarios["rollout-task-capacity"].cpu_limits == 127200  # only old dispatcher Pods disappear


@pytest.mark.parametrize(
    ("text", "reason"), [("[]", "expected rendered Kubernetes objects"), ("", "missing ResourceQuota")]
)
def test_invalid_previous_render_fails_closed(documents, capsys, tmp_path, text, reason):
    previous = tmp_path / "previous.yaml"
    previous.write_text(text)
    code, out = run_cli(documents, capsys, "--previous-manifest", str(previous))
    assert code == 2
    assert reason in out.err


def test_all_deficits_are_reported_without_mutating_input(documents, capsys):
    resource(documents, "Deployment", "sandbox-dispatcher")["spec"]["replicas"] = 3
    before = copy.deepcopy(documents)
    code, out = run_cli(documents, capsys)
    assert code == 1
    for dimension in (
        "pods",
        "requests.cpu",
        "requests.memory",
        "requests.ephemeral-storage",
        "limits.cpu",
        "limits.memory",
        "limits.ephemeral-storage",
    ):
        assert dimension in out.out
    assert "deficit=11500m" in out.out
    assert documents == before


@pytest.mark.parametrize(
    ("spec", "expected"),
    [
        ({}, 1),
        ({"replicas": 5}, 2),
        ({"replicas": 0}, 0),
        ({"strategy": {"type": "Recreate"}}, 0),
        ({"strategy": {"rollingUpdate": {"maxSurge": 2}}}, 2),
        ({"strategy": {"rollingUpdate": {"maxSurge": 0}}}, 0),
        ({"replicas": 0, "strategy": {"rollingUpdate": {"maxSurge": 2}}}, 0),
        ({"replicas": 0, "strategy": {"rollingUpdate": {"maxSurge": "25%"}}}, 0),
        ({"replicas": 3, "strategy": {"rollingUpdate": {"maxSurge": "34%"}}}, 2),
    ],
)
def test_surge_rounding(spec, expected):
    assert surge_count(spec) == expected


@pytest.mark.parametrize(
    "spec",
    [
        {"replicas": -1},
        {"replicas": True},
        {"strategy": {"type": "Unknown"}},
        {"strategy": {"rollingUpdate": {"maxSurge": "bad"}}},
    ],
)
def test_invalid_surge(spec):
    with pytest.raises(ValueError, match=r"replicas|strategy|maxSurge"):
        surge_count(spec)


@pytest.mark.parametrize("replicas", [0, 2])
@pytest.mark.parametrize("surge", [-1, True, False, 0.5, None, "bad", "1", "-1%", "1.5%", {}])
def test_surge_validation_independent_of_replicas(replicas, surge):
    spec = {"replicas": replicas, "strategy": {"rollingUpdate": {"maxSurge": surge}}}
    with pytest.raises(ValueError, match="maxSurge"):
        surge_count(spec)


def test_cli_rejects_invalid_surge_when_scaled_to_zero(documents, capsys):
    dispatcher = resource(documents, "Deployment", "sandbox-dispatcher")["spec"]
    dispatcher["replicas"] = 0
    dispatcher["strategy"]["rollingUpdate"]["maxSurge"] = -1
    code, out = run_cli(documents, capsys)
    assert code == 2
    assert "maxSurge" in out.err
    assert "PASS" not in out.out


def test_multiple_containers_and_request_defaults():
    container = {"name": "a", "resources": {"limits": {"cpu": "500m", "memory": "1Gi"}}}
    assert pod_resources({"containers": [container, container]}) == Resources(1, 1000, 1000, 2**31, 2**31)


@pytest.mark.parametrize(
    ("spec", "match"),
    [
        ({}, "containers"),
        ({"initContainers": [{}]}, "initContainers"),
        ({"overhead": {"cpu": "1m"}}, "overhead"),
        ({"resources": {"requests": {"cpu": "2"}}}, "resources"),
        ({"containers": [{"name": "missing"}]}, "explicit cpu limit"),
        (
            {
                "containers": [
                    {"resources": {"limits": {"cpu": "1", "memory": "1Gi"}, "requests": {"ephemeral-storage": "1Gi"}}}
                ]
            },
            "storage limit",
        ),
        ({"containers": [{"resources": {"limits": {"cpu": "1"}, "requests": {"cpu": "2"}}}]}, "request exceeds"),
    ],
)
def test_unsupported_pod_accounting(spec, match):
    with pytest.raises(ValueError, match=match):
        pod_resources(spec)


@pytest.mark.parametrize(
    ("kind", "name", "field", "value", "match"),
    [
        ("ResourceQuota", "ai-sandbox", "scopes", ["BestEffort"], "scoped"),
        ("ResourceQuota", "ai-sandbox", "hard", {"pods": "24"}, "missing dimensions"),
        ("ResourceQuota", "ai-sandbox", "hard.pods", "1.5", "pods must"),
        ("ResourceQuota", "ai-sandbox", "hard.pods", True, "pods must"),
        ("Deployment", "sandbox-dispatcher", "replicas", -1, "non-negative"),
        ("SandboxWarmPool", "sandbox-task", "replicas", -1, "non-negative"),
        ("SandboxWarmPool", "sandbox-task", "sandboxTemplateRef.name", "missing", "missing SandboxTemplate"),
        ("CronJob", "jwks-refresher", "concurrencyPolicy", "Allow", "Forbid"),
    ],
)
def test_invalid_configuration(documents, kind, name, field, value, match):
    spec = resource(documents, kind, name)["spec"]
    *parents, leaf = field.split(".")
    for parent in parents:
        spec = spec[parent]
    spec[leaf] = value
    with pytest.raises(ValueError, match=match):
        analyze(documents)


@pytest.mark.parametrize(
    ("kind", "name", "match"),
    [
        ("ResourceQuota", "ai-sandbox", "missing ResourceQuota"),
        ("Deployment", "sandbox-dispatcher", "missing Deployment"),
        ("SandboxWarmPool", "sandbox-task", "missing SandboxWarmPool"),
        ("CronJob", "jwks-refresher", "missing CronJob"),
        ("RuntimeClass", "gvisor", "RuntimeClass"),
    ],
)
def test_missing_contract_resource(documents, kind, name, match):
    documents.remove(resource(documents, kind, name))
    with pytest.raises(ValueError, match=match):
        analyze(documents)


def test_unknown_namespace_workload_fails_but_other_namespace_is_excluded(documents):
    extra = {"kind": "Job", "metadata": {"name": "extra", "namespace": "agent-sandbox-system"}}
    documents.append(extra)
    assert analyze(documents).slots == 12
    extra["metadata"]["namespace"] = "ai-sandbox"
    with pytest.raises(ValueError, match="unsupported namespace resource: Job/extra"):
        analyze(documents)


def test_duplicate_objects_and_missing_namespace_fail(documents):
    # Select a namespaced object irrespective of Kustomization resource order.
    deployment = resource(documents, "Deployment", "sandbox-dispatcher")
    documents.append(copy.deepcopy(deployment))
    with pytest.raises(ValueError, match="duplicate object"):
        analyze(documents)
    documents.pop()
    del deployment["metadata"]["namespace"]
    with pytest.raises(ValueError, match="explicit namespace"):
        analyze(documents)


def test_extra_dispatcher_cannot_silently_add_unbudgeted_task_slots(documents):
    extra = copy.deepcopy(resource(documents, "Deployment", "sandbox-dispatcher"))
    extra["metadata"]["name"] = "another-dispatcher"
    documents.append(extra)
    with pytest.raises(ValueError, match="additional dispatcher"):
        analyze(documents)


def test_missing_dispatcher_container_has_actionable_error(documents):
    resource(documents, "Deployment", "sandbox-dispatcher")["spec"]["template"]["spec"]["containers"][0]["name"] = (
        "wrong"
    )
    with pytest.raises(ValueError, match="missing dispatcher container"):
        analyze(documents)


@pytest.mark.parametrize("cap", [None, "0", "6.5", 6])
def test_cap_must_be_an_explicit_positive_value(documents, cap):
    env = resource(documents, "Deployment", "sandbox-dispatcher")["spec"]["template"]["spec"]["containers"][0]["env"]
    entry = next(e for e in env if e["name"] == "MAX_CONCURRENT_TASKS")
    if cap is None:
        env.remove(entry)
    else:
        entry["value"] = cap
    with pytest.raises(ValueError, match="MAX_CONCURRENT_TASKS"):
        analyze(documents)


def test_runtime_overhead_is_explicitly_unsupported(documents):
    resource(documents, "RuntimeClass", "gvisor")["overhead"] = {"podFixed": {"memory": "50Mi"}}
    with pytest.raises(ValueError, match="RuntimeClass/gvisor"):
        analyze(documents)


def test_every_quota_is_checked(documents, capsys):
    extra = copy.deepcopy(resource(documents, "ResourceQuota", "ai-sandbox"))
    extra["metadata"]["name"] = "smaller"
    extra["spec"]["hard"]["limits.cpu"] = "26"
    documents.append(extra)
    code, out = run_cli(documents, capsys)
    assert code == 1
    assert "FAIL steady quota=smaller" in out.out
    assert "PASS steady quota=ai-sandbox" in out.out


@pytest.mark.parametrize("text", ["[bad", "[]", "kind: Deployment", "null", "---\n- x\n"])
def test_cli_invalid_yaml(text, capsys):
    assert main([], stdin=io.StringIO(text)) == 2
    assert "ERROR invalid quota input" in capsys.readouterr().err


def test_cli_file_and_stdin(documents, tmp_path, monkeypatch, capsys):
    path = tmp_path / "rendered.yaml"
    path.write_text(yaml.safe_dump_all(documents))
    assert main([str(path), "--extra-sandboxes", "0"]) == 0
    assert "PASS unreclaimed-sandbox" in capsys.readouterr().out
    monkeypatch.setattr(sys, "stdin", io.StringIO(path.read_text()))
    assert main([]) == 0
    assert main([str(tmp_path / "absent")]) == 2
    assert main([str(path), "--extra-sandboxes", "-1"]) == 2


@pytest.mark.parametrize("replicas", [2, 3])
@pytest.mark.parametrize("real_uv", [False, True])
def test_real_deploy_preflight_stops_before_side_effects(documents, tmp_path, replicas, real_uv):
    resource(documents, "Deployment", "sandbox-dispatcher")["spec"]["replicas"] = replicas
    manifest = tmp_path / "rendered.yaml"
    manifest.write_text(yaml.safe_dump_all(documents))
    kubectl = tmp_path / "kubectl"
    kubectl.write_text('#!/bin/sh\n[ "$1" = kustomize ] || exit 99\ncat "$RENDERED"\n')
    kubectl.chmod(0o755)
    if real_uv:
        assert shutil.which("uv") is not None
    else:
        uv = tmp_path / "uv"
        uv.write_text(f'#!/bin/sh\nshift\n[ "$1" != --project ] || shift 2\nexec "{sys.executable}" "$@"\n')
        uv.chmod(0o755)
    consumer = tmp_path / "empty consumer"
    consumer.mkdir()
    (consumer / "pyproject.toml").write_text(
        '[project]\nname="deploy-consumer"\nversion="0.0.0"\nrequires-python=">=3.12"\ndependencies=[]\n'
    )
    deploy = (MODULE / "deploy.sh").read_text()
    start, end = deploy.index("# --- Quota preflight:"), deploy.index("# --- Cluster configuration ---")
    result = subprocess.run(
        ["bash", "-euo", "pipefail", "-c", deploy[start:end] + "\necho CONTINUED"],
        cwd=consumer,
        env={
            **os.environ,
            "PATH": f"{tmp_path}:{os.environ['PATH']}",
            "MODULE_DIR": str(MODULE),
            "UPSTREAM_ROOT": str(MODULE.parents[1]),
            "RENDERED": str(manifest),
            "UV_OFFLINE": "true",
            "UV_PYTHON": sys.executable,
        },
        capture_output=True,
        text=True,
    )
    assert result.returncode == (0 if replicas == 2 else 1)
    assert ("CONTINUED" in result.stdout) is (replicas == 2)
    assert deploy.index("# --- Quota preflight:") < deploy.index("kubectl port-forward")
    assert deploy.count('kubectl kustomize "$MODULE_DIR/kubernetes/base/"') == 1
    assert "printf '%s\\n' \"$BASE_MANIFESTS\" \\\n" in deploy


def test_shared_pool_update_budgets_new_template_for_old_and_new_slots(documents, capsys, tmp_path):
    previous = copy.deepcopy(documents)
    baseline = tmp_path / "previous.yaml"
    baseline.write_text(yaml.safe_dump_all(previous))
    container = resource(documents, "Deployment", "sandbox-dispatcher")["spec"]["template"]["spec"]["containers"][0]
    next(e for e in container["env"] if e["name"] == "MAX_CONCURRENT_TASKS")["value"] = "4"
    resource(documents, "SandboxTemplate", "sandbox-task")["spec"]["podTemplate"]["spec"]["containers"][0]["resources"][
        "limits"
    ]["cpu"] = "3"
    hard = resource(documents, "ResourceQuota", "ai-sandbox")["spec"]["hard"]
    for key in hard:
        hard[key] = "1000" if key == "pods" or key.endswith(".cpu") else "1000Ti"
    hard["limits.cpu"] = "54"  # isolate the review counterexample; production quota stays unchanged
    overlap = analyze(documents, previous_documents=previous).scenarios["rollout-task-capacity"]
    assert overlap.cpu_limits == 64200
    code, out = run_cli(
        documents, capsys, "--previous-manifest", str(baseline), "--require-scenario", "rollout-task-capacity"
    )
    assert code == 1
    assert "FAIL rollout-task-capacity" in out.out


def test_recreate_keeps_independent_old_task_pods_until_reclamation_is_proven(documents, capsys, tmp_path):
    baseline = tmp_path / "previous.yaml"
    baseline.write_text(yaml.safe_dump_all(documents))
    resource(documents, "Deployment", "sandbox-dispatcher")["spec"]["strategy"] = {"type": "Recreate"}
    overlap = analyze(documents).scenarios["rollout-task-capacity"]
    assert overlap.pods == 31
    assert overlap.cpu_limits == 51200
    code, out = run_cli(
        documents, capsys, "--previous-manifest", str(baseline), "--require-scenario", "rollout-task-capacity"
    )
    assert code == 1
    assert "FAIL rollout-task-capacity" in out.out


def test_shared_pool_bounds_each_resource_and_both_warm_generations(documents):
    previous = copy.deepcopy(documents)
    old_spec = resource(previous, "SandboxTemplate", "sandbox-task")["spec"]["podTemplate"]["spec"]["containers"][0]
    new_spec = resource(documents, "SandboxTemplate", "sandbox-task")["spec"]["podTemplate"]["spec"]["containers"][0]
    old_spec["resources"]["limits"]["cpu"] = "4"
    new_spec["resources"]["limits"]["memory"] = "8Gi"
    resource(previous, "SandboxWarmPool", "sandbox-task")["spec"]["replicas"] = 2
    resource(documents, "SandboxWarmPool", "sandbox-task")["spec"]["replicas"] = 1
    overlap = analyze(documents, previous_documents=previous).scenarios["rollout-task-capacity"]
    assert overlap.pods == 36
    assert overlap.cpu_limits == 112200  # 24 shared slots + 3 warm reservations at 4 cores, plus infrastructure
    assert overlap.memory_limits >= 216 * 1024**3  # all 27 shared slots/warm reservations can receive 8Gi


@pytest.mark.parametrize("change", ["pool-added", "template-reference-changed"])
def test_unmodeled_pool_identity_migrations_fail_closed(documents, tmp_path, capsys, change):
    previous = tmp_path / "previous.yaml"
    previous.write_text(yaml.safe_dump_all(documents))
    if change == "pool-added":
        pool = copy.deepcopy(resource(documents, "SandboxWarmPool", "sandbox-task"))
        pool["metadata"]["name"] = "spare"
        documents.append(pool)
    else:
        template = copy.deepcopy(resource(documents, "SandboxTemplate", "sandbox-task"))
        template["metadata"]["name"] = "replacement"
        documents.append(template)
        resource(documents, "SandboxWarmPool", "sandbox-task")["spec"]["sandboxTemplateRef"]["name"] = "replacement"
    code, out = run_cli(
        documents, capsys, "--previous-manifest", str(previous), "--require-scenario", "rollout-task-capacity"
    )
    assert code == 2
    assert "dedicated pool migration model" in out.err
    assert "PASS" not in out.out


def test_unlabelled_second_dispatcher_service_account_is_not_infrastructure(documents):
    import copy

    other = copy.deepcopy(
        next(d for d in documents if d["kind"] == "Deployment" and d["metadata"]["name"] == "sandbox-dispatcher")
    )
    other["metadata"]["name"] = "other-dispatcher"
    other["spec"]["template"]["metadata"]["labels"]["app"] = "different"
    with pytest.raises(ValueError, match="additional dispatcher"):
        analyze([*documents, other])


def test_quantity_input_size_is_bounded():
    with pytest.raises(ValueError, match="unsupported"):
        parse_bytes("0" * 101)


@pytest.mark.parametrize("kind", ["Role", "RoleBinding"])
def test_additional_task_producing_identity_fails_closed(documents, kind):
    import copy

    other = copy.deepcopy(
        next(d for d in documents if d["kind"] == kind and d["metadata"]["name"] == "sandbox-dispatcher")
    )
    other["metadata"]["name"] = "second-producer"
    if kind == "RoleBinding":
        other["subjects"][0]["name"] = "different-account"
    with pytest.raises(ValueError, match=r"task.produc"):
        analyze([*documents, other])


def test_cronjob_cannot_hide_an_additional_dispatcher_identity(documents):
    cron = next(d for d in documents if d["kind"] == "CronJob")
    cron["spec"]["jobTemplate"]["spec"]["template"]["spec"]["serviceAccountName"] = "sandbox-dispatcher"
    with pytest.raises(ValueError, match="additional dispatcher workload"):
        analyze(documents)


@pytest.mark.parametrize("kind", ["ClusterRole", "ClusterRoleBinding", "RoleBinding"])
def test_cluster_claim_producers_cannot_escape_declared_graph(documents, kind):
    obj = {"apiVersion": "rbac.authorization.k8s.io/v1", "kind": kind, "metadata": {"name": "extra"}}
    if kind == "ClusterRole":
        obj["rules"] = [
            {"verbs": ["create"], "resources": ["sandboxclaims"], "apiGroups": ["extensions.agents.x-k8s.io"]}
        ]
    else:
        obj["roleRef"] = {"kind": "ClusterRole", "name": "missing"}
    documents.append(obj)
    with pytest.raises(ValueError, match="ClusterRole"):
        analyze(documents)


def test_read_only_cluster_role_can_be_classified(documents):
    documents.extend(
        [
            {
                "kind": "ClusterRole",
                "metadata": {"name": "inventory"},
                "rules": [{"verbs": ["get"], "resources": ["pods"], "apiGroups": [""]}],
            },
            {
                "kind": "ClusterRoleBinding",
                "metadata": {"name": "inventory"},
                "roleRef": {"kind": "ClusterRole", "name": "inventory"},
            },
        ]
    )
    assert analyze(documents).slots == 12


def test_jwks_replacement_must_wait_for_failed_pod_termination(documents):
    del resource(documents, "CronJob", "jwks-refresher")["spec"]["jobTemplate"]["spec"]["podReplacementPolicy"]
    with pytest.raises(ValueError, match="podReplacementPolicy"):
        analyze(documents)
