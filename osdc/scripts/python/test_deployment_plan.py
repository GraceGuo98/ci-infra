"""Prepared plans bind their files, data directories and target across maintenance."""

import json
import subprocess
from pathlib import Path

import deployment_plan as plan
import deployment_session as session
import pytest
import yaml


@pytest.fixture
def context(tmp_path, monkeypatch):
    monkeypatch.setenv("STATE_REGION", "us-west-2")
    for name in ("eks", "sample", "agent-sandbox"):
        (tmp_path / "modules" / name / "terraform").mkdir(parents=True)
        (tmp_path / "modules" / name / "terraform/main.tf").touch()
    config = tmp_path / "cfg"
    config.write_text(
        yaml.safe_dump(
            {
                "clusters": {
                    "one": {
                        "cluster_name": "physical-one",
                        "region": "us-east-1",
                        "state_bucket": "bucket",
                        "agent_sandbox": {"default_model_id": "model"},
                    }
                }
            }
        )
    )
    directory = tmp_path / "session"
    directory.mkdir()
    session.freeze(directory, "one", config, tmp_path, tmp_path)
    (directory / "target.json").write_text('{"arn":"one"}')
    for key, value in {
        "OSDC_DEPLOY_SESSION": str(directory),
        "OSDC_ROOT": str(tmp_path),
        "OSDC_UPSTREAM": str(tmp_path),
    }.items():
        monkeypatch.setenv(key, value)
    calls = []

    def run(args, **kw):
        calls.append((args, kw))
        if args[1] == "plan":
            Path(next(a[5:] for a in args if a.startswith("-out="))).write_text("confirmed " + kw["env"]["TF_DATA_DIR"])
            return subprocess.CompletedProcess(args, 2)
        return subprocess.CompletedProcess(args, 0, stdout="{}")

    monkeypatch.setattr(plan.subprocess, "run", run)
    monkeypatch.setattr(plan.subprocess, "check_output", lambda *a, **kw: '-var="cluster_name=physical-one"')
    return directory, calls


@pytest.mark.parametrize("name", ["base", "sample"])
def test_plan_uses_absolute_private_paths_and_reuses_confirmed_bytes(context, name):
    directory, calls = context
    plan.prepare("one", name)
    path = directory / "plans" / name / "plan"
    assert path.exists()
    assert calls[0][1]["env"]["TF_DATA_DIR"] == str(directory / "plans" / name / "data")
    assert "-out=" + str(path) in calls[1][0]
    before = len(calls)
    plan.prepare("one", name)
    assert len(calls) == before
    plan.apply("one", name)
    assert calls[-1][0] == ["tofu", "apply", "-lock-timeout=15m", str(path)]


@pytest.mark.parametrize(
    "problem", ["tamper", "retarget", "failed-plan", "replace-EKS", "no-change", "no-module", "invalid-name"]
)
def test_invalid_or_modified_plans_never_apply(context, monkeypatch, problem):
    directory, calls = context
    if problem == "no-module":
        (directory.parent / "modules/sample/terraform/main.tf").unlink()
        plan.prepare("one", "sample")
        plan.apply("one", "sample")
        assert calls == []
        return
    if problem == "invalid-name":
        with pytest.raises(ValueError, match="invalid module"):
            plan.paths("one", "../other")
        with pytest.raises(ValueError, match="directory missing"):
            plan.module_directory("not-installed")
        return
    original = plan.subprocess.run

    def run(args, **kw):
        result = original(args, **kw)
        if args[1] == "plan" and problem == "failed-plan":
            result.returncode = 1
        if args[1] == "plan" and problem == "no-change":
            result.returncode = 0
        if args[1] == "show" and problem == "replace-EKS":
            result.stdout = json.dumps(
                {"resource_changes": [{"type": "aws_eks_cluster", "change": {"actions": ["delete", "create"]}}]}
            )
        return result

    monkeypatch.setattr(plan.subprocess, "run", run)
    if problem in ("failed-plan", "replace-EKS"):
        with pytest.raises(ValueError, match=r"planning failed|replace/destroy"):
            plan.prepare("one", "base")
    else:
        plan.prepare("one", "base")
        if problem == "tamper":
            (directory / "plans/base/plan").write_text("other plan")
            with pytest.raises(ValueError, match="saved plan changed"):
                plan.prepare("one", "base")
        if problem == "retarget":
            (directory / "target.json").write_text('{"arn":"different"}')
        if problem in ("tamper", "retarget"):
            with pytest.raises(ValueError, match=r"overwritten|different physical target"):
                plan.apply("one", "base")
        else:
            plan.apply("one", "base")
    assert not any(args[1] == "apply" for args, _ in calls)


@pytest.mark.parametrize("problem", ["model", "warm", "missing-protocol", "valid"])
def test_module_readonly_preflight(context, monkeypatch, problem):
    directory, _ = context
    config = directory / "clusters.yaml"
    if problem == "model":
        # New session configuration intentionally missing the model.
        document = yaml.safe_load(config.read_text())
        document["clusters"]["one"].pop("agent_sandbox")
        config.chmod(0o600)
        config.write_text(yaml.safe_dump(document))
        meta = directory / "session.json"
        value = json.loads(meta.read_text())
        value["config_hash"] = session.digest(config.read_bytes())
        meta.write_text(json.dumps(value))
    spec = {
        "terminationGracePeriodSeconds": 100,
        "containers": [
            {
                "name": "dispatcher",
                "env": [
                    {"name": "DRAIN_TIMEOUT_SECONDS", "value": "80"},
                    {"name": "DRAIN_SETTLE_SECONDS", "value": "1"},
                ],
                "readinessProbe": {"httpGet": {"path": "/readyz"}},
                "lifecycle": {"preStop": {"exec": {"command": ["/bin/sh", "-c", "kill -TERM 1; sleep 1"]}}},
            }
        ],
    }
    if problem == "missing-protocol":
        spec["containers"][0]["readinessProbe"]["httpGet"]["path"] = "/healthz"
    monkeypatch.setattr(
        plan.subprocess,
        "check_output",
        lambda *a, **kw: yaml.safe_dump_all(
            [
                {"kind": "SandboxWarmPool", "spec": {"replicas": 1 if problem == "warm" else 0}},
                {
                    "kind": "Deployment",
                    "metadata": {"name": "sandbox-dispatcher"},
                    "spec": {"template": {"spec": spec}},
                },
            ]
        ),
    )
    if problem == "valid":
        plan.preflight_sandbox("one")
    else:
        with pytest.raises(ValueError, match=r"default_model_id|warm pool|drain protocol"):
            plan.preflight_sandbox("one")


@pytest.mark.parametrize("command", ["prepare", "apply", "preflight-sandbox"])
def test_cli_dispatches(context, monkeypatch, command):
    calls = []
    for name in ("prepare", "apply", "preflight_sandbox"):
        monkeypatch.setattr(plan, name, lambda *a: calls.append(a))
    monkeypatch.setattr(plan.os.sys, "argv", ["plan", command, "one", "sample"])
    plan.main()
    assert len(calls) == 1


def test_two_targets_share_checkout_but_not_data_or_confirmed_plan(tmp_path, monkeypatch):
    monkeypatch.setenv("STATE_REGION", "us-west-2")
    import os
    import sys

    checkout = tmp_path / "checkout"
    (checkout / "modules/eks/terraform").mkdir(parents=True)
    (checkout / "modules/eks/terraform/main.tf").touch()
    cfg = tmp_path / "config.yaml"
    cfg.write_text(
        yaml.safe_dump(
            {
                "clusters": {
                    n: {"cluster_name": n, "region": "us-east-1", "state_bucket": "bucket"} for n in ("one", "two")
                }
            }
        )
    )
    tools = tmp_path / "bin"
    tools.mkdir()
    tofu = tools / "tofu"
    tofu.write_text(f"""#!{sys.executable}
import json,os,sys,time
from pathlib import Path
root=Path(os.environ['TEST_ROOT']);name=os.environ['TEST_NAME'];data=Path(os.environ['TF_DATA_DIR']);data.mkdir(parents=True,exist_ok=True)
if sys.argv[1]=='init': (data/'backend').write_text(next(a for a in sys.argv if a.startswith('-backend-config=key=')))
if sys.argv[1]=='plan':
    (root/(name+'.started')).touch()
    while not all((root/(n+'.started')).exists() for n in ('one','two')): time.sleep(0.02)
    Path(next(a[5:] for a in sys.argv if a.startswith('-out='))).write_text(name+' '+(data/'backend').read_text());sys.exit(2)
if sys.argv[1]=='show': print('{{}}')
if sys.argv[1]=='apply': (root/(name+'.applied')).write_text(json.dumps({{'data':str(data),'plan':sys.argv[-1],'bytes':Path(sys.argv[-1]).read_text()}}))
""")
    tofu.chmod(0o755)
    uv = tools / "uv"
    uv.write_text(f"#!{sys.executable}\nimport sys\nprint('-var=cluster_name='+sys.argv[-2])\n")
    uv.chmod(0o755)
    processes = []
    environments = {}
    try:
        for name in ("one", "two"):
            directory = tmp_path / name
            directory.mkdir()
            session.freeze(directory, name, cfg, checkout, checkout)
            (directory / "target.json").write_text(json.dumps({"arn": name}))
            env = {
                **os.environ,
                "PATH": f"{tools}:{os.environ['PATH']}",
                "TEST_ROOT": str(tmp_path),
                "TEST_NAME": name,
                "STATE_REGION": "us-west-2",
                "OSDC_DEPLOY_SESSION": str(directory),
                "OSDC_ROOT": str(checkout),
                "OSDC_UPSTREAM": str(checkout),
            }
            environments[name] = env
            processes.append(
                subprocess.Popen(
                    [sys.executable, plan.__file__, "prepare", name, "base"],
                    cwd=checkout,
                    env=env,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
            )
        for process in processes:
            stdout, stderr = process.communicate(timeout=10)
            assert process.returncode == 0, stdout + stderr
        records = []
        for name in ("one", "two"):
            subprocess.run(
                [sys.executable, plan.__file__, "apply", name, "base"],
                cwd=checkout,
                env=environments[name],
                check=True,
                capture_output=True,
            )
            records.append(json.loads((tmp_path / (name + ".applied")).read_text()))
        assert records[0]["data"] != records[1]["data"]
        assert records[0]["plan"] != records[1]["plan"]
        assert records[0]["bytes"].startswith("one ")
        assert records[1]["bytes"].startswith("two ")
        assert not (checkout / "modules/eks/terraform/tfplan").exists()
    finally:
        for name in ("one", "two"):
            (tmp_path / (name + ".started")).touch()
        for process in processes:
            if process.poll() is None:
                process.kill()
                process.wait()


def test_apply_once_is_idempotent_after_private_output_reads(context):
    _, calls = context
    plan.prepare("one", "base")
    plan.apply("one", "base")
    count = len(calls)
    plan.apply("one", "base")
    assert len(calls) == count


def test_full_rejects_downstream_plans_with_changing_base_outputs(context, monkeypatch):
    directory, calls = context
    (directory / "kubernetes-verified").touch()
    monkeypatch.setenv("OSDC_FULL_DEPLOY", "1")
    original = plan.subprocess.run

    def run(args, **kw):
        result = original(args, **kw)
        if args[1] == "show":
            result.stdout = json.dumps({"output_changes": {"oidc_provider_arn": {"actions": ["update"]}}})
        return result

    monkeypatch.setattr(plan.subprocess, "run", run)
    with pytest.raises(ValueError, match="base outputs change"):
        plan.prepare("one", "base")
    assert not any(args[1] == "apply" for args, _ in calls)
