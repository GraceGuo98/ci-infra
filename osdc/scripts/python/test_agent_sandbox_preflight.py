"""Run real just entrypoints; external commands are local, recording stubs."""

import importlib.util
import json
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
    consumer = tmp_path / "consumer checkout"
    consumer.mkdir()
    base = ROOT / "modules/agent-sandbox/kubernetes/base"
    names = yaml.safe_load((base / "kustomization.yaml").read_text())["resources"]
    docs = [doc for name in names for doc in yaml.safe_load_all((base / name).read_text()) if doc]
    tools = tmp_path / "bin"
    tools.mkdir()
    mutations, renders, queries, calls = (tmp_path / name for name in ("mutations", "renders", "queries", "calls"))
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
if os.environ.get('REAL_UV'):
    os.execv(os.environ['REAL_UV'], [os.environ['REAL_UV'], *args])
if args[1:2] == ['--project']: del args[1:3]
if len(args)>3 and args[1].endswith('cluster-config.py') and args[3]=='modules':
    if os.environ.get('DISCOVERY_FAIL_AGAIN') and Path({str(queries)!r}).exists(): sys.exit(42)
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
with Path({str(calls)!r}).open('a') as out: out.write(' '.join(sys.argv[1:])+'\\n')
if sys.argv[1] in ('deploy-base','kubeconfig','recycle-nodes','taint-nodes','smoke'):
    marker.write_text(' '.join(sys.argv[1:]))
    sys.exit(0 if os.environ.get('ALLOW_DEPLOY_STUBS') else 97)
# Delegate unchanged. Never repair ROOT, UPSTREAM, config or arguments for production.
os.execv({just!r}, [{just!r}, *sys.argv[1:]])
""",
    )
    stub(
        "kubectl",
        common
        + f"""
if os.environ.get('LIVE_SANDBOX_DEPLOYMENT') and sys.argv[1:3]==['get','namespace']:
    print('namespace/ai-sandbox'); sys.exit(0)
if sys.argv[1]=='kustomize':
    Path({str(renders)!r}).write_text(sys.argv[2])
    print(Path({str(manifest)!r}).read_text())
else:
    if os.environ.get('ALLOW_DEPLOY_STUBS'):
        if sys.argv[1]=='create': print('apiVersion: v1\\nkind: ConfigMap\\nmetadata: {{name: test}}')
        if sys.argv[1]=='apply': sys.stdin.read()
        sys.exit(0)
    marker.write_text('kubectl '+' '.join(sys.argv[1:])); sys.exit(97)
""",
    )
    for name in ("aws", "tofu", "helm", "docker"):
        stub(name, common + f"marker.write_text({name!r});sys.exit(97)\n")

    def declare_validator():
        validator = module / "scripts/python/validate_quota.py"
        validator.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ROOT / "modules/agent-sandbox/scripts/python/validate_quota.py", validator)

    def run(
        entry="preflight-modules",
        modules=("agent-sandbox",),
        cluster="test-cluster",
        args=(),
        clusters=None,
        config_name="clusters.yaml",
        working_directory=None,
        input_text=None,
        **env,
    ):
        manifest.write_text(yaml.safe_dump_all(docs))
        config = consumer / config_name
        config.write_text(
            yaml.safe_dump(
                {
                    "clusters": clusters
                    or {cluster: {"cluster_name": cluster, "region": "us-east-1", "modules": modules}}
                }
            )
        )
        command = [entry] + ([] if entry == "validate-agent-sandbox-quota" else [cluster])
        command += (["agent-sandbox"] if entry == "deploy-module" else []) + list(args)
        return subprocess.run(
            options
            + ["--set", "CLUSTERS_YAML", str(config)]
            + (["--working-directory", str(working_directory)] if working_directory else [])
            + command,
            cwd=ROOT,
            env={
                **os.environ,
                "PATH": f"{tools}:{os.environ['PATH']}",
                "OSDC_CONFIRM": "yes",
                "OSDC_SMOKE": "no",
                "OSDC_TAINT_NODES": "no",
                **env,
            },
            input=input_text,
            stdin=subprocess.DEVNULL if input_text is None else None,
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
        "calls": calls,
        "options": options,
        "tools": tools,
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


def test_cancelled_deploy_does_not_run_custom_preflight(deployment):
    h = deployment
    h["module"].mkdir(parents=True)
    hook = h["module"] / "preflight.sh"
    hook.write_text("#!/bin/sh\nexit 42\n")
    hook.chmod(0o755)
    done = deployment["run"]("deploy", OSDC_CONFIRM="no")
    assert done.returncode != 0
    assert "Cancelled" in done.stdout
    assert deployment["queries"].read_text().splitlines() == ["modules"]
    assert not deployment["mutations"].exists()
    assert not deployment["renders"].exists()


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
    hook.write_text(f'#!/bin/sh\nprintf "%s|%s" "$CLUSTERS_YAML" "$1" > "{marker}"\nexit {code}\n')
    hook.chmod(0o755)
    done = h["run"]()
    assert (done.returncode == 0) is (code == 0)
    assert marker.read_text() == str(h["consumer"] / "clusters.yaml") + "|test-cluster"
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


@pytest.mark.parametrize("entry", ["preflight-modules", "deploy-module"])
@pytest.mark.parametrize("cluster", ["small", "large"])
def test_cluster_specific_hook_gets_exact_target_from_shared_config(deployment, entry, cluster):
    h = deployment
    h["module"].mkdir(parents=True)
    hook = h["module"] / "preflight.sh"
    hook.write_text('#!/bin/sh\n[ "$1" = small ] && exit 0\nexit 42\n')
    hook.chmod(0o755)
    clusters = {
        name: {"cluster_name": name, "region": "us-east-1", "modules": ["agent-sandbox"]} for name in ("small", "large")
    }
    done = h["run"](entry, cluster=cluster, clusters=clusters, config_name="selected clusters.yaml")
    if cluster == "large":
        assert done.returncode != 0
        assert "42" in done.stderr
        assert not h["mutations"].exists()
    elif entry == "preflight-modules":
        assert done.returncode == 0, done.stderr
    else:
        assert done.returncode == 97  # passed the hook, stopped at the external kubeconfig barrier


def test_explicit_quota_options_cannot_succeed_without_a_validator(deployment):
    h = deployment
    h["module"].mkdir(parents=True)
    done = h["run"]("validate-agent-sandbox-quota", args=("--require-scenario", "rollout-task-capacity"))
    assert done.returncode != 0
    assert "PASS" not in done.stdout


def test_hook_preserves_space_containing_arguments_and_requires_target(deployment):
    h = deployment
    h["module"].mkdir(parents=True)
    hook = h["module"] / "preflight.sh"
    marker = h["consumer"] / "argv.json"
    hook.write_text(
        f"#!{sys.executable}\nimport json,sys\nfrom pathlib import Path\nPath({str(marker)!r}).write_text(json.dumps(sys.argv[1:]))\n"
    )
    hook.chmod(0o755)
    args = (
        "--previous-manifest",
        str(h["consumer"] / "old render.yaml"),
        "--require-scenario",
        "rollout-task-capacity",
    )
    done = h["run"]("validate-agent-sandbox-quota", args=args, OSDC_CLUSTER="test-cluster")
    assert done.returncode == 0, done.stderr
    assert json.loads(marker.read_text()) == ["test-cluster", *args]
    marker.unlink()
    done = h["run"]("validate-agent-sandbox-quota", OSDC_CLUSTER="")
    assert done.returncode != 0
    assert not marker.exists()


@pytest.mark.parametrize("entry", ["preflight-modules", "deploy", "deploy-module"])
@pytest.mark.parametrize(
    "modules",
    [
        "agent-sandbox",
        None,
        {"agent-sandbox": True},
        [True],
        ["../escape"],
        ["agent sandbox"],
        ["agent-sandbox", "agent-sandbox"],
    ],
)
def test_malformed_modules_fail_before_any_render_or_mutation(deployment, entry, modules):
    h = deployment
    done = h["run"](entry, modules=modules)
    assert done.returncode != 0
    assert "modules" in done.stderr
    assert not h["renders"].exists()
    assert not h["mutations"].exists()


def test_full_deploy_really_iterates_saved_list_without_rediscovery(deployment):
    h = deployment
    h["module"].mkdir(parents=True)
    marker = h["consumer"] / "deployed"
    deploy = h["module"] / "deploy.sh"
    deploy.write_text(f'#!/bin/sh\nprintf "%s" "$1" > "{marker}"\n')
    deploy.chmod(0o755)
    done = h["run"]("deploy", ALLOW_DEPLOY_STUBS="1")
    assert done.returncode == 0, done.stdout + done.stderr
    assert "DEPLOYMENT COMPLETE" in done.stdout
    assert marker.read_text() == "test-cluster"
    assert h["queries"].read_text().splitlines() == ["modules", "modules"]
    assert "deploy-module test-cluster agent-sandbox" in h["calls"].read_text()


def test_stock_validator_uses_real_upstream_uv_project_from_empty_consumer(deployment):
    h = deployment
    (h["consumer"] / "pyproject.toml").write_text(
        '[project]\nname="preflight-consumer"\nversion="0.0.0"\nrequires-python=">=3.12"\ndependencies=[]\n'
    )
    done = h["run"](
        "validate-agent-sandbox-quota",
        working_directory=h["consumer"],
        REAL_UV=shutil.which("uv"),
        UV_OFFLINE="true",
        UV_PYTHON=sys.executable,
    )
    assert done.returncode == 0, done.stderr
    assert "PASS steady-refresh" in done.stdout


def test_full_deploy_skips_configured_recycling_with_sandbox(deployment):
    h = deployment
    h["module"].mkdir(parents=True)
    deploy = h["module"] / "deploy.sh"
    deploy.write_text("#!/bin/sh\nexit 0\n")
    deploy.chmod(0o755)
    done = h["run"](
        "deploy",
        ALLOW_DEPLOY_STUBS="1",
        clusters={
            "test-cluster": {
                "cluster_name": "test-cluster",
                "region": "us-east-1",
                "modules": ["agent-sandbox"],
                "recycle_karpenter_nodes": True,
            }
        },
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert "Skipping automatic node recycling" in done.stdout
    assert "recycle-nodes" not in h["calls"].read_text()


def test_explicit_all_node_recycle_refuses_installed_sandbox(deployment):
    done = deployment["run"]("recycle-nodes", ALLOW_DEPLOY_STUBS="1", LIVE_SANDBOX_DEPLOYMENT="1")
    assert done.returncode != 0
    assert "Refusing all-node recycling" in done.stderr


def test_a_module_reading_stdin_cannot_consume_the_next_module_name(deployment):
    h = deployment
    h["module"].mkdir(parents=True)
    first = h["module"] / "deploy.sh"
    first.write_text("#!/bin/sh\nread answer || :\nexit 0\n")
    first.chmod(0o755)
    second = h["consumer"] / "modules/second"
    second.mkdir(parents=True)
    marker = h["consumer"] / "second-ran"
    (second / "deploy.sh").write_text(f'#!/bin/sh\ntouch "{marker}"\n')
    (second / "deploy.sh").chmod(0o755)
    done = h["run"]("deploy", modules=["agent-sandbox", "second"], ALLOW_DEPLOY_STUBS="1", input_text="yes\n")
    assert done.returncode == 0, done.stdout + done.stderr
    assert marker.exists()


def test_full_deploy_module_query_failure_is_not_a_successful_skip(deployment):
    h = deployment
    h["module"].mkdir(parents=True)
    script = h["module"] / "deploy.sh"
    script.write_text("#!/bin/sh\nexit 0\n")
    script.chmod(0o755)
    done = h["run"]("deploy", ALLOW_DEPLOY_STUBS="1", DISCOVERY_FAIL_AGAIN="1")
    assert done.returncode != 0
    assert "DEPLOYMENT COMPLETE" not in done.stdout
    assert "Skipping" not in done.stdout


def test_direct_base_deploy_has_online_barrier_before_base_mutations():
    text = (ROOT / "justfile").read_text()
    block = text[text.index("deploy-base cluster:") : text.index("deploy-module cluster")]
    assert block.index('just _agent-sandbox-release-check "$CLUSTER" full') < block.index("DEPLOY_LOG_START=")
    assert block.index('just _agent-sandbox-release-check "$CLUSTER" full') < block.index("tofu init")
