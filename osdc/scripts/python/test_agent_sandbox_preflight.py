"""Run real just entrypoints; external commands are local, recording stubs."""

import importlib.util
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def deployment(tmp_path):
    just = shutil.which("just")
    assert just is not None, "just is part of the repository toolchain"
    consumer = tmp_path / "consumer"
    consumer.mkdir()
    base = ROOT / "modules/agent-sandbox/kubernetes/base"
    names = yaml.safe_load((base / "kustomization.yaml").read_text())["resources"]
    docs = [doc for name in names for doc in yaml.safe_load_all((base / name).read_text()) if doc]
    tools = tmp_path / "bin"
    tools.mkdir()
    mutations, renders, queries = (tmp_path / name for name in ("mutations", "renders", "queries"))
    manifest = tmp_path / "rendered.yaml"
    module = consumer / "modules/agent-sandbox"

    def stub(name, code):
        path = tools / name
        path.write_text(f"#!{sys.executable}\n" + code)
        path.chmod(0o755)

    common = f"from pathlib import Path\nimport os,sys\nmarker=Path({str(mutations)!r})\n"
    stub(
        "uv",
        common
        + f"""
args=sys.argv[1:]
if len(args)>3 and args[1].endswith('cluster-config.py') and args[3]=='modules':
    with Path({str(queries)!r}).open('a') as out: out.write('modules\\n')
    if os.environ.get('DISCOVERY_FAIL'): sys.exit(42)
os.execv(sys.executable,[sys.executable,*args[1:]])
""",
    )
    stub("mise", common + "if sys.argv[1]=='exec': os.execvp(sys.argv[3],sys.argv[3:])\n")
    options = [
        just,
        "--no-dotenv",
        "--justfile",
        str(ROOT / "justfile"),
        "--set",
        "ROOT",
        str(consumer),
        "--set",
        "UPSTREAM",
        str(ROOT),
    ]
    stub(
        "just",
        common
        + f"""
if sys.argv[1] in ('preflight-modules','validate-agent-sandbox-quota'):
    os.execv({just!r},{options!r}+sys.argv[1:])
marker.write_text(' '.join(sys.argv[1:]))
sys.exit(97)
""",
    )
    stub(
        "kubectl",
        common
        + f"""
if sys.argv[1]=='kustomize':
    Path({str(renders)!r}).write_text(sys.argv[2])
    print(Path({str(manifest)!r}).read_text())
else:
    marker.write_text('kubectl '+' '.join(sys.argv[1:])); sys.exit(97)
""",
    )
    for name in ("aws", "tofu", "helm", "docker"):
        stub(name, common + f"marker.write_text({name!r});sys.exit(97)\n")

    def declare_validator():
        validator = module / "scripts/python/validate_quota.py"
        validator.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ROOT / "modules/agent-sandbox/scripts/python/validate_quota.py", validator)

    def run(entry="preflight-modules", modules=("agent-sandbox",), cluster="test-cluster", **env):
        manifest.write_text(yaml.safe_dump_all(docs))
        (consumer / "clusters.yaml").write_text(
            yaml.safe_dump(
                {"clusters": {cluster: {"cluster_name": cluster, "region": "us-east-1", "modules": list(modules)}}}
            )
        )
        args = [entry, cluster] + (["agent-sandbox"] if entry == "deploy-module" else [])
        return subprocess.run(
            options + args,
            cwd=ROOT,
            env={**os.environ, "PATH": f"{tools}:{os.environ['PATH']}", "OSDC_CONFIRM": "yes", **env},
            capture_output=True,
            text=True,
            timeout=20,
        )

    return {
        "run": run,
        "docs": docs,
        "consumer": consumer,
        "module": module,
        "mutations": mutations,
        "renders": renders,
        "queries": queries,
        "declare_validator": declare_validator,
    }


@pytest.mark.parametrize("entry", ["deploy", "deploy-module", "preflight-modules"])
@pytest.mark.parametrize("override", [False, True])
def test_invalid_budget_blocks_real_deploy_entry_before_mutation(deployment, entry, override):
    h = deployment
    dispatcher = next(
        d for d in h["docs"] if d["kind"] == "Deployment" and d["metadata"]["name"] == "sandbox-dispatcher"
    )
    dispatcher["spec"]["replicas"] = 3
    if override:
        h["declare_validator"]()
    done = h["run"](entry)
    assert done.returncode != 0
    assert "FAIL steady" in done.stdout + done.stderr
    assert not h["mutations"].exists()
    module_root = h["consumer"] if override else ROOT
    assert Path(h["renders"].read_text()) == module_root / "modules/agent-sandbox/kubernetes/base"


@pytest.mark.parametrize("entry", ["deploy", "preflight-modules"])
def test_module_discovery_failure_is_not_an_empty_success(deployment, entry):
    done = deployment["run"](entry, DISCOVERY_FAIL="1")
    assert done.returncode != 0
    assert "42" in done.stderr
    assert not deployment["mutations"].exists()
    assert not deployment["renders"].exists()


@pytest.mark.parametrize("cluster", ["consumer-only", "meta-staging-aws-ue1"])
@pytest.mark.parametrize("modules", [(), ("agent-sandbox",)])
def test_actual_consumer_config_selects_modules_even_for_same_named_cluster(deployment, cluster, modules):
    done = deployment["run"](modules=modules, cluster=cluster)
    assert done.returncode == 0, done.stderr
    assert done.stdout.split() == list(modules)
    assert deployment["renders"].exists() == bool(modules)
    assert not deployment["mutations"].exists()


def test_full_deploy_discovers_validated_list_once_before_confirmation(deployment):
    done = deployment["run"]("deploy", OSDC_CONFIRM="no")
    assert done.returncode != 0
    assert "Cancelled" in done.stdout
    assert deployment["queries"].read_text().splitlines() == ["modules"]
    assert not deployment["mutations"].exists()


def test_script_only_override_keeps_contract_without_claiming_quota_validation(deployment):
    h = deployment
    h["module"].mkdir(parents=True)
    (h["module"] / "deploy.sh").write_text("#!/bin/sh\nexit 0\n")
    (h["module"] / "deploy.sh").chmod(0o755)
    done = h["run"]("deploy-module")
    assert done.returncode == 97  # reached our kubeconfig barrier, not a real cluster
    assert h["mutations"].read_text() == "kubeconfig test-cluster"
    assert "budget was NOT validated" in done.stderr
    assert not h["renders"].exists()  # never substitute upstream manifests


@pytest.mark.parametrize("code", [0, 42])
def test_consumer_preflight_hook_runs_with_actual_config_and_propagates_failure(deployment, code):
    h = deployment
    h["module"].mkdir(parents=True)
    hook = h["module"] / "preflight.sh"
    marker = h["consumer"] / "hook-config"
    hook.write_text(f'#!/bin/sh\nprintf "%s" "$CLUSTERS_YAML" > "{marker}"\nexit {code}\n')
    hook.chmod(0o755)
    done = h["run"]()
    assert (done.returncode == 0) is (code == 0)
    assert marker.read_text() == str(h["consumer"] / "clusters.yaml")
    assert not h["renders"].exists()
    assert not h["mutations"].exists()


def test_consumer_top_level_apply_graph_is_the_one_validated(deployment):
    h = deployment
    h["declare_validator"]()
    overlay = h["module"] / "kubernetes"
    overlay.mkdir()
    (overlay / "kustomization.yaml").write_text("resources: []\n")
    dispatcher = next(
        d for d in h["docs"] if d["kind"] == "Deployment" and d["metadata"]["name"] == "sandbox-dispatcher"
    )
    dispatcher["spec"]["replicas"] = 3
    done = h["run"]("deploy-module")
    assert done.returncode != 0
    assert "FAIL steady" in done.stdout + done.stderr
    assert Path(h["renders"].read_text()) == overlay
    assert not h["mutations"].exists()


def test_reusable_deploy_workflow_has_unconditional_offline_gate():
    workflow = yaml.safe_load((ROOT.parent / ".github/workflows/_osdc-deploy.yml").read_text())
    steps = workflow["jobs"]["deploy"]["steps"]
    gate = next(s for s in steps if "preflight-modules" in s.get("run", ""))
    credentials = next(s for s in steps if s.get("name") == "Configure AWS credentials")
    assert "if" not in gate  # skip_lint_test must not skip capacity preflight
    assert steps.index(gate) < steps.index(credentials)


@pytest.mark.parametrize("mutation", [None, "readiness", "capabilities"])
def test_live_spec_smoke_assertions_against_local_manifest(monkeypatch, mutation):
    monkeypatch.syspath_prepend(str(ROOT / "tests/smoke"))
    spec = importlib.util.spec_from_file_location(
        "agent_sandbox_live_spec", ROOT / "modules/agent-sandbox/tests/smoke/test_agent_sandbox.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    deployment = next(yaml.safe_load_all((ROOT / "modules/agent-sandbox/kubernetes/base/dispatcher.yaml").read_text()))
    container = deployment["spec"]["template"]["spec"]["containers"][0]
    if mutation == "readiness":
        container["readinessProbe"]["httpGet"]["path"] = "/healthz"
    if mutation == "capabilities":
        container["securityContext"]["capabilities"]["drop"] = []
    check = module.TestSandboxDispatcher().test_dispatcher_shutdown_and_security_spec
    if mutation:
        with pytest.raises(AssertionError):
            check({"items": [deployment]})
    else:
        check({"items": [deployment]})
