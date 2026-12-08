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
    upstream = tmp_path / "upstream"
    (upstream / "modules/eks/terraform").mkdir(parents=True)
    (upstream / "modules/eks/terraform/main.tf").touch()
    (upstream / "scripts").symlink_to(ROOT / "scripts", target_is_directory=True)
    (upstream / "justfile").symlink_to(ROOT / "justfile")
    (upstream / "integration-tests").symlink_to(ROOT / "integration-tests", target_is_directory=True)
    (upstream / "modules/agent-sandbox").symlink_to(ROOT / "modules/agent-sandbox", target_is_directory=True)
    for relative in (
        "modules/eks/scripts/mirror-images.sh",
        "base/kubernetes/node-taint-remover/deploy.sh",
        "base/kubernetes/eniconfigs/deploy.sh",
        "base/node-compactor/deploy.sh",
        "base/kubernetes/image-cache-janitor/deploy.sh",
        "base/kubernetes/nodelocaldns/deploy.sh",
    ):
        script = upstream / relative
        script.parent.mkdir(parents=True, exist_ok=True)
        script.write_text(f'#!/bin/sh\nprintf "%s\\n" "base-effect {relative}" >> "{calls}"\n')
        script.chmod(0o755)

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
        str(upstream),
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
if sys.argv[1] in ('_deploy-harbor','recycle-nodes','taint-nodes','smoke'):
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
if os.environ.get('EMPTY_CLUSTER') and args[:2]==['get','namespace']: sys.exit(0)
if args[:2]==['config','view']:
    print(Path(os.environ['KUBECONFIG']).read_text()); sys.exit(0)
if os.environ.get('RECYCLE_OBJECTS'):
    context=json.loads(Path(os.environ['KUBECONFIG']).read_text())
    with Path({str(calls)!r}).open('a') as out: out.write('context '+args[0]+' '+context['clusters'][0]['cluster']['server']+'\\n')
    if args[:2]==['get','namespace']:
        Path(os.environ['SHARED_CONFIG']).write_text('other terminal changed shared context');sys.exit(0)
    if args[:2]==['get','nodeclaims']: print('claim Ready');sys.exit(0)
    if args[:2]==['delete','nodeclaims']: marker.write_text('recycled verified target');sys.exit(0)
if os.environ.get('INSTALLED_A') or os.environ.get('RESIDUAL_CLAIM'):
    with Path({str(calls)!r}).open('a') as out: out.write('kubectl '+' '.join(args)+'\\n')
    if args[0]=='scale':
        Path({str(consumer / "scaled")!r}).touch(); sys.exit(0)
    if args[:2]==['get','--raw']:
        if os.environ.get('INVENTORY_FAIL'): sys.exit(42)
        pods=[] if Path({str(consumer / "scaled")!r}).exists() else json.loads(Path({str(consumer / "old-pod.json")!r}).read_text())
        items=pods if args[-1].endswith('/pods') and os.environ.get('INSTALLED_A') else []
        if args[-1].endswith('/sandboxclaims') and os.environ.get('RESIDUAL_CLAIM'): items=[{{'metadata':{{'name':'pending'}}}}]
        print(json.dumps({{'items':items}})); sys.exit(0)
    if args[0]=='get' and args[1] in ('namespace','deployment','crd','sandboxtemplate'):
        if args[1]=='deployment' and os.environ.get('INSTALLED_A'):
            scaled=Path({str(consumer / "scaled")!r}).exists()
            print(json.dumps({{'metadata':{{'uid':'deployment','generation':2 if scaled else 1}},'spec':{{'replicas':0 if scaled else 1,'template':{{}}}},'status':{{'observedGeneration':2 if scaled else 1,'replicas':0 if scaled else 1}}}}))
        elif args[1]=='namespace' or (args[1]=='crd' and os.environ.get('RESIDUAL_CLAIM')): print(json.dumps({{'kind':args[1]}}))
        sys.exit(0)
if os.environ.get('LIVE_SANDBOX_DEPLOYMENT') and sys.argv[1:3]==['get','namespace']:

    print('namespace/ai-sandbox'); sys.exit(0)
if sys.argv[1]=='rollout' and os.environ.get('INSTALLED_A'):
    if not Path({str(consumer / "restored")!r}).exists(): sys.exit(1)
    Path({str(consumer / "ready")!r}).touch();sys.exit(0)
if sys.argv[1]=='kustomize':
    Path({str(renders)!r}).write_text(sys.argv[2])
    print(Path({str(manifest)!r}).read_text())
else:
    if os.environ.get('ALLOW_DEPLOY_STUBS'):
        if sys.argv[1]=='create': print('apiVersion: v1\\nkind: ConfigMap\\nmetadata: {{name: test}}')
        if sys.argv[1]=='apply':
            data=sys.stdin.read()
            if os.environ.get('INSTALLED_A') and '-f' in sys.argv and 'kind: Deployment' in data and 'sandbox-dispatcher' in data: Path({str(consumer / "restored")!r}).touch()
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
if sys.argv[1:3]==['sts','get-caller-identity']:
    print(json.dumps({'Account':'123456789012'})); sys.exit(0)
if sys.argv[1:3]==['s3api','get-object']:
    name=os.environ['TARGET_NAME']
    Path(sys.argv[-1]).write_text(json.dumps({'resources':[{'type':'aws_eks_cluster','instances':[{'attributes':{'arn':'arn:aws:eks:us-east-1:123456789012:cluster/'+name,'endpoint':'https://'+name+'.invalid'}}]}]}));sys.exit(0)
if sys.argv[1:3]==['eks','update-kubeconfig']:
    if os.environ.get('FAIL_TARGET_KUBECONFIG'): sys.exit(42)
    name=sys.argv[sys.argv.index('--name')+1]
    Path(sys.argv[sys.argv.index('--kubeconfig')+1]).write_text(json.dumps({'clusters':[{'cluster':{'server':'https://'+name+'.invalid','certificate-authority-data':'fixture-ca'}}]}))
    sys.exit(0)
if sys.argv[1:3]==['eks','describe-cluster']:
    name=sys.argv[sys.argv.index('--name')+1]
    print(json.dumps({'cluster':{'name':name,'arn':'arn:aws:eks:us-east-1:123456789012:cluster/'+name,'createdAt':'fixture-creation','endpoint':'https://'+name+'.invalid','certificateAuthority':{'data':'fixture-ca'}}})); sys.exit(0)
marker.write_text('aws'); sys.exit(97)
""",
    )
    stub(
        "tofu",
        common
        + f"""
with Path({str(calls)!r}).open('a') as out: out.write('tofu '+' '.join(sys.argv[1:])+'\\n')
if sys.argv[1] in ('init','plan','show'):
    if sys.argv[1]=='plan':
        Path(next(a[5:] for a in sys.argv if a.startswith('-out='))).write_text('confirmed '+os.environ['TF_DATA_DIR'])
        sys.exit(int(os.environ.get('PLAN_EXIT','2')))
    if sys.argv[1]=='show': print('{{}}')
    sys.exit(0)
marker.write_text('tofu'); sys.exit(0 if os.environ.get('ALLOW_DEPLOY_STUBS') else 97)
""",
    )
    for name in ("helm", "docker"):
        stub(name, common + f"marker.write_text({name!r});sys.exit(97)\n")

    def declare_gate():
        scripts = module / "scripts/python"
        scripts.mkdir(parents=True, exist_ok=True)
        for name in ("drain_gate.py", "validate_upgrade.py"):
            shutil.copy2(ROOT / "modules/agent-sandbox/scripts/python" / name, scripts / name)

    def run(
        entry="preflight-modules",
        modules=("agent-sandbox",),
        cluster="test-cluster",
        args=(),
        clusters=None,
        config_name="clusters.yaml",
        working_directory=None,
        input_text=None,
        upstream_override=None,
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
                    or {
                        cluster: {
                            "cluster_name": cluster,
                            "region": "us-east-1",
                            "state_bucket": "fixture-bucket",
                            "agent_sandbox": {"default_model_id": "model"},
                            "modules": modules,
                        }
                    }
                }
            )
        )
        command = [entry] + ([] if entry == "validate-agent-sandbox-quota" else [cluster])
        command += (["agent-sandbox"] if entry == "deploy-module" else []) + list(args)
        selected_options = options.copy()
        selected_options[selected_options.index("UPSTREAM") + 1] = str(upstream_override or upstream)
        return subprocess.run(
            selected_options
            + ["--set", "CLUSTERS_YAML", str(config)]
            + (["--working-directory", str(working_directory)] if working_directory else [])
            + command,
            cwd=ROOT,
            env={
                **os.environ,
                "PATH": f"{tools}:{os.environ['PATH']}",
                "OSDC_MAINTENANCE_LOCK_ROOT": str(tmp_path / "maintenance-locks"),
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
            timeout=90,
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
        "declare_gate": declare_gate,
    }


def test_full_deploy_skips_configured_recycling_with_sandbox(deployment):
    h = deployment
    h["declare_gate"]()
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
                "state_bucket": "fixture-bucket",
                "agent_sandbox": {"default_model_id": "model"},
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
    first_dir = h["consumer"] / "modules/first"
    first_dir.mkdir(parents=True)
    first = first_dir / "deploy.sh"
    first.write_text("#!/bin/sh\nread answer || :\nexit 0\n")
    first.chmod(0o755)
    second = h["consumer"] / "modules/second"
    second.mkdir(parents=True)
    marker = h["consumer"] / "second-ran"
    (second / "deploy.sh").write_text(f'#!/bin/sh\ntouch "{marker}"\n')
    (second / "deploy.sh").chmod(0o755)
    done = h["run"]("deploy", modules=["first", "second"], ALLOW_DEPLOY_STUBS="1", input_text="yes\n")
    assert done.returncode == 0, done.stdout + done.stderr
    assert marker.exists()


def test_full_deploy_module_query_failure_is_not_a_successful_skip(deployment):
    h = deployment
    h["declare_gate"]()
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
    assert block.index("full preflight") < block.index("just _deployment-plan prepare")
    assert block.index("Apply this plan and perform base maintenance?") < block.index("full\n")
    assert block.index("full verify") < block.index("just _deployment-plan apply")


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
    review_index = next(i for i, s in enumerate(steps) if s.get("id") == "maintenance-review")
    assert review_index < next(i for i, s in enumerate(steps) if s.get("name") == "Configure AWS credentials") < index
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
        ["bash", "-e", "-o", "pipefail", "-c", steps[review_index]["run"]],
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
    module.write_text(
        "#!/bin/sh\nprintf 'apiVersion: apps/v1\\nkind: Deployment\\nmetadata: {name: sandbox-dispatcher}\\n' | kubectl apply -f -\nkubectl rollout status deployment/sandbox-dispatcher -n ai-sandbox --timeout=10m\n"
    )
    module.chmod(0o755)
    config_result = h["run"]("show", cluster=cluster)
    assert config_result.returncode == 0
    live_output = tmp_path / "live-output"
    live_env = {
        **os.environ,
        "PATH": f"{h['tools']}:{os.environ['PATH']}",
        "CLUSTER": cluster,
        "TARGET_NAME": cluster,
        "OSDC_ROOT": str(h["consumer"]),
        "OSDC_UPSTREAM": str(ROOT),
        "OSDC_MAINTENANCE_LOCK_ROOT": str(h["consumer"].parent / "maintenance-locks"),
        "CLUSTERS_YAML": str(h["consumer"] / "clusters.yaml"),
        "APPROVAL_ENVIRONMENT": "osdc-sandbox-maintenance",
        "GITHUB_OUTPUT": str(live_output),
        "GITHUB_REPOSITORY": "owner/repo",
        "GITHUB_SHA": sha,
        "GITHUB_RUN_ID": "123",
        "GITHUB_RUN_ATTEMPT": "2",
        "INSTALLED_A": "1",
    }
    live_check = subprocess.run(
        ["bash", "-e", "-o", "pipefail", "-c", steps[index]["run"]],
        cwd=ROOT,
        env=live_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert live_check.returncode == 0, live_check.stdout + live_check.stderr
    assert live_output.read_text() == "paused=yes\n"
    assert not h["mutations"].exists()
    done = h["run"](
        "deploy",
        cluster=cluster,
        INSTALLED_A="1",
        ALLOW_DEPLOY_STUBS="1",
        OSDC_SANDBOX_SUBMITTERS_PAUSED=live_output.read_text().strip().split("=", 1)[1],
    )
    assert done.returncode == 0, done.stdout + done.stderr
    calls = h["calls"].read_text()
    assert calls.index("kubectl scale deployment/sandbox-dispatcher") < calls.index("tofu apply")
    assert "DEPLOYMENT COMPLETE" in done.stdout
    assert (h["consumer"] / "scaled").exists()
    assert (h["consumer"] / "restored").exists()
    assert (h["consumer"] / "ready").exists()


@pytest.mark.parametrize("entry", ["deploy", "deploy-base"])
@pytest.mark.parametrize("objects", ["pod", "claim", "unreadable"])
def test_removed_module_still_blocks_dependency_changes(deployment, entry, objects):
    h = deployment
    done = h["run"](
        entry,
        modules=[],
        INSTALLED_A="1" if objects != "claim" else "",
        RESIDUAL_CLAIM="1" if objects == "claim" else "",
        INVENTORY_FAIL="1" if objects == "unreadable" else "",
    )
    assert done.returncode != 0, done.stdout + done.stderr
    assert not h["mutations"].exists()
    assert "tofu " not in h["calls"].read_text()
    assert "deploy-base" not in h["calls"].read_text()
    assert "pause ALL" in done.stderr or "returned non-zero" in done.stderr or "not retirement" in done.stderr


@pytest.mark.parametrize("entry", ["deploy", "deploy-base"])
def test_missing_consumer_gate_fails_closed(deployment, entry):
    h = deployment
    h["module"].mkdir(parents=True)
    (h["module"] / "deploy.sh").write_text("#!/bin/sh\nexit 0\n")
    done = h["run"](entry, OSDC_SANDBOX_SUBMITTERS_PAUSED="yes", INSTALLED_A="1")
    assert done.returncode != 0
    assert "selected module has no drain gate" in done.stderr
    assert not h["mutations"].exists()
    assert "tofu " not in h["calls"].read_text()


@pytest.mark.parametrize(("plan_exit", "confirmation"), [("2", "n\n"), ("0", "n\n"), ("2", None), ("1", None)])
def test_direct_base_cancel_or_plan_failure_never_scales_or_applies(deployment, tmp_path, plan_exit, confirmation):
    h = deployment
    # Real recipe, with its plan working directory isolated from the user's files.
    upstream = tmp_path / "base-upstream"
    (upstream / "modules/eks/terraform").mkdir(parents=True)
    (upstream / "modules/eks/terraform/main.tf").touch()
    (upstream / "scripts").symlink_to(ROOT / "scripts", target_is_directory=True)
    (upstream / "modules/agent-sandbox").symlink_to(ROOT / "modules/agent-sandbox", target_is_directory=True)
    done = h["run"](
        "deploy-base",
        modules=[],
        upstream_override=upstream,
        INSTALLED_A="1",
        READ_ONLY_PLAN="1",
        PLAN_EXIT=plan_exit,
        OSDC_SANDBOX_SUBMITTERS_PAUSED="yes",
        OSDC_CONFIRM="ask",
        input_text=confirmation,
    )
    assert done.returncode != 0, done.stdout + done.stderr
    calls = h["calls"].read_text()
    assert "tofu init" in calls
    assert "tofu plan" in calls
    assert "kubectl scale" not in calls
    assert "tofu apply" not in calls
    assert not h["mutations"].exists()
    assert not (h["consumer"] / "scaled").exists()
    if plan_exit != "1":
        assert "Cancelled before base maintenance" in done.stdout


@pytest.mark.parametrize("objects", ["pod", "claim", "unreadable", "missing-gate"])
def test_reusable_workflow_checks_live_state_after_config_removal(deployment, tmp_path, objects):
    h = deployment
    cluster = "meta-staging-aws-ue1"
    if objects != "missing-gate":
        h["declare_gate"]()
    else:
        h["module"].mkdir(parents=True)
    assert h["run"]("show", modules=[], cluster=cluster).returncode == 0
    workflow = yaml.safe_load((ROOT.parent / ".github/workflows/_osdc-deploy.yml").read_text())
    step = next(s for s in workflow["jobs"]["deploy"]["steps"] if s.get("id") == "sandbox-maintenance")
    output = tmp_path / "output"
    env = {
        **os.environ,
        "PATH": f"{h['tools']}:{os.environ['PATH']}",
        "CLUSTER": cluster,
        "OSDC_ROOT": str(h["consumer"]),
        "OSDC_UPSTREAM": str(ROOT),
        "OSDC_MAINTENANCE_LOCK_ROOT": str(h["consumer"].parent / "maintenance-locks"),
        "CLUSTERS_YAML": str(h["consumer"] / "clusters.yaml"),
        "APPROVAL_ENVIRONMENT": "",
        "GITHUB_OUTPUT": str(output),
        "GITHUB_REPOSITORY": "owner/repo",
        "GITHUB_SHA": "a" * 40,
        "GITHUB_RUN_ID": "123",
        "GITHUB_RUN_ATTEMPT": "1",
        "INSTALLED_A": "1" if objects != "claim" else "",
        "RESIDUAL_CLAIM": "1" if objects == "claim" else "",
        "INVENTORY_FAIL": "1" if objects == "unreadable" else "",
    }
    done = subprocess.run(
        ["bash", "-e", "-o", "pipefail", "-c", step["run"]],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert done.returncode != 0, done.stdout + done.stderr
    assert not output.exists()
    assert not h["mutations"].exists()
    assert "tofu " not in h["calls"].read_text()
    assert "kubectl scale" not in h["calls"].read_text()


def test_recycle_keeps_one_target_when_shared_context_changes(deployment, tmp_path):
    shared = tmp_path / "shared-config"
    shared.write_text("old shared context")
    done = deployment["run"]("recycle-nodes", modules=[], RECYCLE_OBJECTS="1", SHARED_CONFIG=str(shared))
    assert done.returncode == 0, done.stdout + done.stderr
    calls = deployment["calls"].read_text()
    assert "context get https://test-cluster.invalid" in calls
    assert "context delete https://test-cluster.invalid" in calls
    assert shared.read_text() == "other terminal changed shared context"


def test_bad_pin_fails_in_just_before_aws_or_context_selection(deployment):
    done = deployment["run"](
        "integration-test", args=("--sandbox-action-ref", "x/y/osdc/modules/agent-sandbox/action@branch")
    )
    assert done.returncode != 0
    assert "immutable" in done.stderr
    assert not deployment["calls"].exists()
    assert not deployment["mutations"].exists()


def test_unrelated_old_override_does_not_block_proven_empty_target(deployment):
    deployment["module"].mkdir(parents=True)
    done = deployment["run"]("deploy-base", modules=[], EMPTY_CLUSTER="1", OSDC_CONFIRM="no")
    assert done.returncode != 0
    assert "Cancelled before base maintenance" in done.stdout
    assert "selected module has no drain gate" not in done.stderr
    assert not deployment["mutations"].exists()
