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
if sys.argv[1]=='kubeconfig':
    if os.environ.get('FAIL_TARGET_KUBECONFIG'): sys.exit(42)
    import json
    Path(os.environ.get('KUBECONFIG', {str(consumer / "operator-context")!r})).write_text(json.dumps({{'clusters':[{{'cluster':{{'server':'https://'+os.environ['TARGET_NAME']+'.invalid','certificate-authority-data':'fixture-ca'}}}}]}}))
    sys.exit(0)
if sys.argv[1] in ('deploy-base','recycle-nodes','taint-nodes','smoke'):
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
import json
args=sys.argv[1:]
if args[:2]==['config','view']:
    print(Path(os.environ['KUBECONFIG']).read_text()); sys.exit(0)
if os.environ.get('INSTALLED_A'):
    with Path({str(calls)!r}).open('a') as out: out.write('kubectl '+' '.join(args)+'\\n')
    if args[0]=='scale':
        Path({str(consumer / "scaled")!r}).touch(); sys.exit(0)
    if args[:2]==['get','--raw']:
        pods=[] if Path({str(consumer / "scaled")!r}).exists() else json.loads(Path({str(consumer / "old-pod.json")!r}).read_text())
        print(json.dumps({{'items':pods if args[-1].endswith('/pods') else []}})); sys.exit(0)
    if args[0]=='get' and args[1] in ('namespace','deployment','crd','sandboxtemplate'):
        if args[1] in ('namespace','deployment'): print(json.dumps({{'kind':args[1]}}))
        sys.exit(0)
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
    stub(
        "aws",
        common
        + """
import json
if sys.argv[1:3]==['s3api','head-bucket']: sys.exit(0)
if sys.argv[1:3]==['eks','describe-cluster']:
    name=sys.argv[sys.argv.index('--name')+1]
    print(json.dumps({'cluster':{'name':name,'endpoint':'https://'+name+'.invalid','certificateAuthority':{'data':'fixture-ca'}}})); sys.exit(0)
marker.write_text('aws'); sys.exit(97)
""",
    )
    for name in ("tofu", "helm", "docker"):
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
        spec = next(
            doc for doc in docs if doc["kind"] == "Deployment" and doc["metadata"]["name"] == "sandbox-dispatcher"
        )["spec"]["template"]["spec"]
        import json

        (consumer / "old-pod.json").write_text(
            json.dumps(
                [
                    {
                        "metadata": {"uid": "old", "name": "old", "labels": {"app": "sandbox-dispatcher"}},
                        "spec": spec,
                        "status": {"phase": "Running"},
                    }
                ]
            )
        )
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
                "TARGET_NAME": (clusters or {}).get(cluster, {}).get("cluster_name", cluster),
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


@pytest.mark.parametrize("entry", ["deploy", "deploy-base"])
def test_failed_target_selection_aborts_before_any_cluster_write(deployment, tmp_path, entry):
    h = deployment
    shared = tmp_path / "old-kubeconfig"
    shared.write_text("old context remains usable")
    done = h["run"](entry, FAIL_TARGET_KUBECONFIG="1", KUBECONFIG=str(shared), OSDC_SANDBOX_SUBMITTERS_PAUSED="yes")
    assert done.returncode != 0, done.stdout + done.stderr
    assert "target context verification failed" in done.stderr
    assert not h["mutations"].exists()
    assert "deploy-base" not in h["calls"].read_text()
    assert shared.read_text() == "old context remains usable"


@pytest.mark.parametrize("approved", [False, True])
def test_workflow_review_then_real_full_deploy_of_installed_a(deployment, tmp_path, approved):
    """Execute the reusable workflow's real authorization and just/gate chain.

    Only external GitHub/AWS/Kubernetes and base infrastructure are command stubs;
    no approval, target verification, module selection or drain code is mocked.
    """
    h = deployment
    cluster = "meta-staging-aws-ue1"
    sha = "a" * 40
    workflows = ROOT.parent / ".github/workflows"
    parent = yaml.safe_load((workflows / "osdc-pre-merge.yml").read_text())["jobs"]
    deploy = yaml.safe_load((workflows / "_osdc-deploy.yml").read_text())["jobs"]["deploy"]
    assert parent["sandbox-maintenance"]["environment"] == "osdc-sandbox-maintenance"
    assert "sandbox-maintenance" in parent["deploy-fast"]["needs"]
    assert "sandbox-maintenance" in parent["pre-merge-ok"]["needs"]
    assert parent["deploy-fast"]["with"]["sandbox_maintenance_environment"] == "osdc-sandbox-maintenance"
    steps = deploy["steps"]
    index = next(i for i, s in enumerate(steps) if s.get("id") == "sandbox-maintenance")
    assert index < next(i for i, s in enumerate(steps) if s.get("name") == "Configure AWS credentials")
    deployment_step = next(s for s in steps if s.get("run", "").startswith("just deploy"))
    assert deployment_step["env"]["OSDC_SANDBOX_SUBMITTERS_PAUSED"] == "${{ steps.sandbox-maintenance.outputs.paused }}"
    assert '"$CLUSTER"' in steps[index]["run"]
    output = tmp_path / "github-output"
    run = {"head_sha": sha, "run_attempt": 2, "repository": {"full_name": "owner/repo"}}
    review = {
        "state": "approved",
        "user": {"type": "User", "login": "maintainer"},
        "environments": [{"name": "osdc-sandbox-maintenance"}],
        "comment": f"sandbox-paused-and-collected cluster={cluster} sha={sha} run=123 attempt=2",
    }
    gh = h["tools"] / "gh"
    gh.write_text(
        f"#!{sys.executable}\nimport json,sys\nprint(json.dumps({[[review]] if approved else [[]]!r} if sys.argv[2].endswith('/approvals') else {run!r}))\n"
    )
    gh.chmod(0o755)
    verification = subprocess.run(
        ["bash", "-e", "-o", "pipefail", "-c", steps[index]["run"]],
        cwd=ROOT,
        env={
            **os.environ,
            "PATH": f"{h['tools']}:{os.environ['PATH']}",
            "CLUSTER": cluster,
            "APPROVAL_ENVIRONMENT": "osdc-sandbox-maintenance",
            "GITHUB_OUTPUT": str(output),
            "GITHUB_REPOSITORY": "owner/repo",
            "GITHUB_SHA": sha,
            "GITHUB_RUN_ID": "123",
            "GITHUB_RUN_ATTEMPT": "2",
        },
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert verification.returncode == int(not approved), verification.stdout + verification.stderr
    if not approved:
        assert not output.exists()
        assert not h["mutations"].exists()
        assert not h["calls"].exists()
        return
    assert output.read_text() == "paused=yes\n"
    scripts = h["module"] / "scripts/python"
    scripts.mkdir(parents=True)
    for name in ("drain_gate.py", "validate_upgrade.py"):
        shutil.copy2(ROOT / "modules/agent-sandbox/scripts/python" / name, scripts / name)
    module = h["module"] / "deploy.sh"
    module.write_text("#!/bin/sh\nexit 0\n")
    module.chmod(0o755)
    done = h["run"](
        "deploy",
        cluster=cluster,
        INSTALLED_A="1",
        ALLOW_DEPLOY_STUBS="1",
        OSDC_SANDBOX_SUBMITTERS_PAUSED=output.read_text().strip().split("=", 1)[1],
    )
    assert done.returncode == 0, done.stdout + done.stderr
    calls = h["calls"].read_text()
    assert calls.index("kubectl scale deployment/sandbox-dispatcher") < calls.index("deploy-base")
    assert "DEPLOYMENT COMPLETE" in done.stdout
    assert (h["consumer"] / "scaled").exists()
