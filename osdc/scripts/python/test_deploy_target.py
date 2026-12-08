"""A failed target selection can never fall through to an old valid context."""

import json
import subprocess
from pathlib import Path
from types import SimpleNamespace

import deploy_target as target
import pytest

CLUSTER = {"name": "new", "endpoint": "https://new.invalid", "certificateAuthority": {"data": "new-ca"}}
CONFIG = {"clusters": [{"cluster": {"server": CLUSTER["endpoint"], "certificate-authority-data": "new-ca"}}]}


@pytest.fixture
def context(tmp_path, monkeypatch):
    monkeypatch.setattr(target, "bind_target", lambda *a: None)
    monkeypatch.setenv("OSDC_DEPLOY_SESSION", str(tmp_path))
    path = tmp_path / "private"
    path.touch()
    monkeypatch.setenv("KUBECONFIG", str(path))
    monkeypatch.setenv("OSDC_DEPLOY_KUBECONFIG_CLUSTER", "id")
    return path


@pytest.mark.parametrize("problem", ["marker", "absent", "multiple"])
def test_private_file_is_required(context, monkeypatch, problem):
    if problem == "marker":
        monkeypatch.setenv("OSDC_DEPLOY_KUBECONFIG_CLUSTER", "other")
    elif problem == "absent":
        context.unlink()
    else:
        monkeypatch.setenv("KUBECONFIG", f"{context}:{context}")
    with pytest.raises(ValueError, match="private target"):
        target.private_context("id")


@pytest.mark.parametrize("problem", ["endpoint", "ca", "insecure", "multiple", "valid"])
def test_endpoint_and_ca_match_real_eks_identity(monkeypatch, problem):
    config = json.loads(json.dumps(CONFIG))
    c = config["clusters"][0]["cluster"]
    if problem == "endpoint":
        c["server"] = "https://old-still-usable.invalid"
    elif problem == "ca":
        c["certificate-authority-data"] = "old-ca"
    elif problem == "insecure":
        c["insecure-skip-tls-verify"] = True
    elif problem == "multiple":
        config["clusters"] *= 2
    monkeypatch.setattr(target.subprocess, "run", lambda *a, **kw: SimpleNamespace(stdout=json.dumps(config)))
    if problem == "valid":
        target.verify(CLUSTER)
    else:
        with pytest.raises(ValueError, match=r"endpoint|exactly one"):
            target.verify(CLUSTER)


@pytest.mark.parametrize("problem", ["absent", "denied", "wrong-name", "http", "ca", "valid"])
def test_only_explicit_eks_absence_is_a_bootstrap_exemption(monkeypatch, problem):
    cluster = json.loads(json.dumps(CLUSTER))
    if problem == "wrong-name":
        cluster["name"] = "old"
    elif problem == "http":
        cluster["endpoint"] = "http://new.invalid"
    elif problem == "ca":
        cluster["certificateAuthority"]["data"] = ""
    answer = SimpleNamespace(
        returncode=int(problem in {"absent", "denied"}),
        stderr="(ResourceNotFoundException)" if problem == "absent" else "Forbidden",
        stdout=json.dumps({"cluster": cluster}),
    )
    monkeypatch.setattr(target.subprocess, "run", lambda *a, **kw: answer)
    if problem == "absent":
        assert target.describe("new", "region") is None
    elif problem == "valid":
        assert target.describe("new", "region") == CLUSTER
    else:
        with pytest.raises(ValueError, match=r"identity|verify"):
            target.describe("new", "region")


def test_failed_selection_does_not_read_or_write_old_context(context, monkeypatch):
    calls = []

    def run(args, **kw):
        calls.append(args)
        if args[1:3] == ["eks", "describe-cluster"]:
            return SimpleNamespace(returncode=0, stdout=json.dumps({"cluster": CLUSTER}))
        if args[1:3] == ["eks", "update-kubeconfig"]:
            raise subprocess.CalledProcessError(42, args)
        pytest.fail("must not read old config or operate on Kubernetes after selection failure")

    monkeypatch.setattr(target.subprocess, "run", run)
    with pytest.raises(subprocess.CalledProcessError):
        target.target("id", "new", "region", prepare=True)
    assert [a[0] for a in calls] == ["aws", "aws"]
    assert not (context.parent / "kubernetes-verified").exists()


def test_prepare_and_verify_or_verified_absent_bootstrap(context, monkeypatch):
    calls = []

    def run(args, **kw):
        calls.append(args)
        return SimpleNamespace(
            returncode=0,
            stdout=json.dumps({"cluster": CLUSTER}) if args[1:3] == ["eks", "describe-cluster"] else json.dumps(CONFIG),
        )

    monkeypatch.setattr(target.subprocess, "run", run)
    assert target.target("id", "new", "region", prepare=True)
    assert (context.parent / "kubernetes-verified").exists()
    assert [a[0] for a in calls] == ["aws", "aws", "kubectl"]
    assert calls[1][-2:] == ["--kubeconfig", str(context)]
    monkeypatch.setattr(target, "describe", lambda *a: None)
    assert target.target("id", "new", "region", allow_missing=True) is False
    assert not (context.parent / "kubernetes-verified").exists()
    with pytest.raises(ValueError, match="does not exist"):
        target.target("id", "new", "region")


@pytest.mark.parametrize("failure", [False, True])
def test_cli_context_failures_are_sanitized(monkeypatch, capsys, failure):
    monkeypatch.setattr(
        target.sys, "argv", ["target", "prepare", "--cluster-id", "id", "--cluster-name", "new", "--region", "region"]
    )

    def apply(*a, **kw):
        if failure:
            raise ValueError("credential-secret-never-print")

    monkeypatch.setattr(target, "target", apply)
    assert target.main() == int(failure)
    assert "credential-secret-never-print" not in capsys.readouterr().err


def test_private_context_is_inherited_only_by_same_target_and_cleaned(tmp_path):
    from pathlib import Path

    script = Path(__file__).resolve().parents[1] / "deploy-kubeconfig.sh"
    shared = tmp_path / "shared"
    shared.write_text("operator context")
    result = subprocess.run(
        [
            "bash",
            "-euc",
            f'''export CLUSTER=target
source "{script}"
printf '%s\\n' "$KUBECONFIG"
bash -euc 'source "$1"; printf "%s\\n" "$KUBECONFIG"' _ "{script}"
CLUSTER=other bash -euc 'source "$1"; printf "%s\\n" "$KUBECONFIG"' _ "{script}"
''',
        ],
        env={**target.os.environ, "KUBECONFIG": str(shared)},
        capture_output=True,
        text=True,
        check=True,
    )
    parent, child, other = result.stdout.splitlines()
    assert parent == child
    assert parent != other
    assert all(not Path(path).exists() for path in (parent, other))
    assert shared.read_text() == "operator context"


def test_two_private_targets_ignore_shared_lock_and_initialize_concurrently(tmp_path):
    import os
    import sys

    (tmp_path / "osdc-kubeconfig.lock").mkdir()
    aws = tmp_path / "aws"
    aws.write_text(f"""#!{sys.executable}
import json,os,sys,time
from pathlib import Path
name=sys.argv[sys.argv.index('--name')+1]
identity={{'name':name,'endpoint':'https://'+name+'.invalid','certificateAuthority':{{'data':'ca'}}}}
if sys.argv[2]=='describe-cluster': print(json.dumps({{'cluster':identity}}))
else:
    root=Path(os.environ['TEST_ROOT'])
    (root/(name+'-started')).touch()
    while not all((root/(n+'-started')).exists() for n in ('one','two')): time.sleep(0.02)
    Path(sys.argv[sys.argv.index('--kubeconfig')+1]).write_text(json.dumps({{'clusters':[{{'cluster':{{'server':identity['endpoint'],'certificate-authority-data':'ca'}}}}]}}))
""")
    aws.chmod(0o755)
    kubectl = tmp_path / "kubectl"
    kubectl.write_text(
        f"#!{sys.executable}\nimport os\nfrom pathlib import Path\nprint(Path(os.environ['KUBECONFIG']).read_text())\n"
    )
    kubectl.chmod(0o755)
    processes = []
    try:
        for name in ("one", "two"):
            config = tmp_path / name
            config.touch()
            processes.append(
                subprocess.Popen(
                    [
                        sys.executable,
                        "-c",
                        "import sys;sys.path.insert(0,sys.argv.pop(1));import deploy_target as t;t.bind_target=lambda *a:None;sys.exit(t.main())",
                        str(Path(target.__file__).parent),
                        "prepare",
                        "--cluster-id",
                        name,
                        "--cluster-name",
                        name,
                        "--region",
                        "fixture",
                    ],
                    env={
                        **os.environ,
                        "PATH": f"{tmp_path}:{os.environ['PATH']}",
                        "KUBECONFIG": str(config),
                        "OSDC_DEPLOY_KUBECONFIG_CLUSTER": name,
                        "TEST_ROOT": str(tmp_path),
                        "TMPDIR": str(tmp_path),
                    },
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
            )
        for process in processes:
            stdout, stderr = process.communicate(timeout=10)
            assert process.returncode == 0, stdout + stderr
        assert (tmp_path / "osdc-kubeconfig.lock").is_dir()
    finally:
        for name in ("one", "two"):
            (tmp_path / (name + "-started")).touch()
        for process in processes:
            if process.poll() is None:
                process.kill()
                process.wait()
