"""Run real just entrypoints; external commands are local, recording stubs."""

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
    assert block.index('just _agent-sandbox-drain-check "$CLUSTER" full') < block.index("DEPLOY_LOG_START=")
    assert block.index('just _agent-sandbox-drain-check "$CLUSTER" full') < block.index("tofu init")
