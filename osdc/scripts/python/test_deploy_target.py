"""A failed target selection can never fall through to an old valid context."""

import json
import subprocess
from types import SimpleNamespace

import deploy_target as target
import pytest

CLUSTER = {"name": "new", "endpoint": "https://new.invalid", "certificateAuthority": {"data": "new-ca"}}
CONFIG = {"clusters": [{"cluster": {"server": CLUSTER["endpoint"], "certificate-authority-data": "new-ca"}}]}


@pytest.fixture
def context(tmp_path, monkeypatch):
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
        if args[0] == "aws":
            return SimpleNamespace(returncode=0, stdout=json.dumps({"cluster": CLUSTER}))
        if args[:2] == ["just", "kubeconfig"]:
            raise subprocess.CalledProcessError(42, args)
        pytest.fail("must not read old config or operate on Kubernetes after selection failure")

    monkeypatch.setattr(target.subprocess, "run", run)
    with pytest.raises(subprocess.CalledProcessError):
        target.target("id", "new", "region", prepare=True)
    assert [a[0] for a in calls] == ["aws", "just"]


def test_prepare_and_verify_or_verified_absent_bootstrap(context, monkeypatch):
    calls = []

    def run(args, **kw):
        calls.append(args)
        return SimpleNamespace(
            returncode=0, stdout=json.dumps({"cluster": CLUSTER}) if args[0] == "aws" else json.dumps(CONFIG)
        )

    monkeypatch.setattr(target.subprocess, "run", run)
    assert target.target("id", "new", "region", prepare=True)
    assert [a[0] for a in calls] == ["aws", "just", "kubectl"]
    monkeypatch.setattr(target, "describe", lambda *a: None)
    assert target.target("id", "new", "region", allow_missing=True) is False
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
