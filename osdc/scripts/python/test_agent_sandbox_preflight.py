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


@pytest.mark.parametrize("entry", ["deploy", "deploy-module", "preflight-modules"])
@pytest.mark.parametrize("override", [False, True])
def test_invalid_budget_blocks_real_deploy_entry_before_mutation(tmp_path, entry, override):
    just = shutil.which("just")
    assert just is not None, "just is part of the repository toolchain"
    consumer = tmp_path / "consumer"
    consumer.mkdir()
    base = ROOT / "modules/agent-sandbox/kubernetes/base"
    names = yaml.safe_load((base / "kustomization.yaml").read_text())["resources"]
    docs = [doc for name in names for doc in yaml.safe_load_all((base / name).read_text()) if doc]
    dispatcher = next(d for d in docs if d["kind"] == "Deployment" and d["metadata"]["name"] == "sandbox-dispatcher")
    dispatcher["spec"]["replicas"] = 3  # declared budget cannot hold 18 task slots
    manifest = tmp_path / "invalid.yaml"
    manifest.write_text(yaml.safe_dump_all(docs))
    if override:
        validator = consumer / "modules/agent-sandbox/scripts/python/validate_quota.py"
        validator.parent.mkdir(parents=True)
        shutil.copy2(ROOT / "modules/agent-sandbox/scripts/python/validate_quota.py", validator)
    tools = tmp_path / "bin"
    tools.mkdir()
    mutations = tmp_path / "mutations"
    renders = tmp_path / "renders"

    def stub(name, code):
        path = tools / name
        path.write_text(f"#!{sys.executable}\n" + code)
        path.chmod(0o755)

    common = f"from pathlib import Path\nimport os,sys\nmarker=Path({str(mutations)!r})\n"
    stub(
        "uv",
        common
        + """
args=sys.argv[1:]
if len(args)>3 and args[1].endswith('cluster-config.py'):
    key=args[3]
    if key=='modules': print('agent-sandbox')
    elif key=='has-module': pass
    elif key=='region': print('us-east-1')
    else: print('test-cluster')
else:
    os.execv(sys.executable,[sys.executable,*args[1:]])
""",
    )
    stub(
        "mise",
        common
        + """
if sys.argv[1]=='exec': os.execvp(sys.argv[3],sys.argv[3:])
""",
    )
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
    args = [entry, "test-cluster"]
    if entry == "deploy-module":
        args.append("agent-sandbox")
    # Even without an override, deploy-module resolves the upstream module.
    done = subprocess.run(
        options + args,
        cwd=ROOT,
        env={**os.environ, "PATH": f"{tools}:{os.environ['PATH']}", "OSDC_CONFIRM": "yes"},
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert done.returncode != 0
    assert "FAIL steady" in done.stdout, done.stdout + done.stderr
    assert not mutations.exists(), mutations.read_text() if mutations.exists() else ""
    module_root = consumer if override else ROOT
    assert Path(renders.read_text()) == module_root / "modules/agent-sandbox/kubernetes/base"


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
