"""Identity and snapshot tests with only STS/S3 storage replaced."""

import copy
import json
import subprocess
from pathlib import Path

import deployment_session as session
import pytest
import yaml

ARN = "arn:aws:eks:us-east-1:123456789012:cluster/target"
LIVE = {
    "name": "target",
    "arn": ARN,
    "endpoint": "https://target.invalid",
    "createdAt": "one",
    "certificateAuthority": {"data": "ca"},
}


@pytest.fixture
def transaction(tmp_path, monkeypatch):
    monkeypatch.setenv("STATE_REGION", "us-west-2")
    directory = tmp_path / "transaction"
    directory.mkdir()
    config = tmp_path / "config.yaml"
    config.write_text(
        yaml.safe_dump(
            {
                "clusters": {
                    "logical": {
                        "cluster_name": "target",
                        "region": "us-east-1",
                        "state_bucket": "bucket",
                        "modules": [],
                    }
                }
            }
        )
    )
    session.freeze(directory, "logical", config, tmp_path, tmp_path)
    monkeypatch.setenv("OSDC_DEPLOY_SESSION", str(directory))
    monkeypatch.setenv("OSDC_MAINTENANCE_LOCK_ROOT", str(tmp_path / "locks"))

    def result(args):
        if args[1] == "sts":
            return subprocess.CompletedProcess(args, 0, json.dumps({"Account": "123456789012"}), "")
        Path(args[-1]).write_text(
            json.dumps(
                {
                    "resources": [
                        {
                            "type": "aws_eks_cluster",
                            "instances": [{"attributes": {"arn": ARN, "endpoint": LIVE["endpoint"]}}],
                        }
                    ]
                }
            )
        )
        return subprocess.CompletedProcess(args, 0, "{}", "")

    monkeypatch.setattr(session, "run", result)
    return directory, config


def test_freeze_pins_config_and_rejects_retargeting(transaction, tmp_path):
    directory, config = transaction
    config.write_text("changed after initial read")
    session.freeze(directory, "logical", directory / "clusters.yaml", tmp_path, tmp_path)
    assert session.configuration("logical")[1]["cluster_name"] == "target"
    with pytest.raises(ValueError, match="changed"):
        session.freeze(directory, "other", directory / "clusters.yaml", tmp_path, tmp_path)
    with pytest.raises(ValueError, match="configuration identity"):
        session.configuration("other")
    (directory / "clusters.yaml").chmod(0o600)
    (directory / "clusters.yaml").write_text("tampered")
    with pytest.raises(ValueError, match="changed"):
        session.configuration("logical")


@pytest.mark.parametrize(
    "problem", ["valid", "name", "region", "account", "arn", "endpoint", "gone", "incarnation", "second-maintainer"]
)
def test_original_state_and_incarnation_are_binding(transaction, tmp_path, monkeypatch, problem):
    directory, _ = transaction
    live = copy.deepcopy(LIVE)
    name = "target"
    region = "us-east-1"
    if problem == "name":
        name = "renamed"
    if problem == "region":
        region = "us-west-2"
    if problem == "account":
        monkeypatch.setenv("OSDC_EXPECTED_AWS_ACCOUNT", "999999999999")
    if problem == "arn":
        live["arn"] = ARN + "-other"
    if problem == "endpoint":
        live["endpoint"] = "https://other.invalid"
    if problem == "gone":
        live = None
    if problem in ("incarnation", "second-maintainer"):
        session.bind_target("logical", name, region, LIVE)
        if problem == "incarnation":
            live["createdAt"] = "recreated"
        else:
            other = tmp_path / "other"
            other.mkdir()
            session.freeze(other, "logical", directory / "clusters.yaml", tmp_path, tmp_path)
            monkeypatch.setenv("OSDC_DEPLOY_SESSION", str(other))
    if problem == "valid":
        session.bind_target("logical", name, region, live)
        assert (directory / "target.json").exists()
        assert not (directory / "kubernetes-verified").exists()
    else:
        with pytest.raises(ValueError, match=r"physical target|account|EKS|maintainer|base state"):
            session.bind_target("logical", name, region, live)
    assert not (directory / "state-inspection.json").exists()


@pytest.mark.parametrize("problem", ["denied", "malformed-state", "missing-expected", "new", "adopt", "wrong-expected"])
def test_only_verified_bootstrap_is_allowed(transaction, monkeypatch, problem):
    directory, _ = transaction

    def aws(args):
        if args[1] == "sts":
            return subprocess.CompletedProcess(args, 0, json.dumps({"Account": "123456789012"}), "")
        if problem == "malformed-state":
            Path(args[-1]).write_text('{"resources":[]}')
            return subprocess.CompletedProcess(args, 0, "{}", "")
        return subprocess.CompletedProcess(args, 1, "", "(AccessDenied)" if problem == "denied" else "(NoSuchKey)")

    monkeypatch.setattr(session, "run", aws)
    if problem in ("new", "wrong-expected"):
        monkeypatch.setenv("OSDC_EXPECTED_EKS_ARN", ARN if problem == "new" else ARN + "-wrong")
    if problem == "new":
        session.bind_target("logical", "target", "us-east-1", None)
        assert not (directory / "kubernetes-verified").exists()
    else:
        with pytest.raises(ValueError, match=r"physical target|account|EKS|maintainer|base state"):
            session.bind_target("logical", "target", "us-east-1", LIVE if problem == "adopt" else None)


def test_optional_modules_and_cli(tmp_path, monkeypatch):
    path = tmp_path / "cfg"
    path.write_text("clusters: {logical: {}}")
    directory = tmp_path / "session"
    directory.mkdir()
    monkeypatch.setattr(
        session.os.sys, "argv", ["session", str(directory), "logical", str(path), str(tmp_path), str(tmp_path)]
    )
    session.main()
    path.write_text("clusters: {logical: {modules: wrong}}")
    with pytest.raises(ValueError, match="invalid module"):
        session.freeze(directory, "logical", path, tmp_path, tmp_path)


def test_default_nested_values_remain_compatible(tmp_path, monkeypatch):
    config = tmp_path / "config"
    config.write_text(
        yaml.safe_dump(
            {
                "defaults": {"agent_sandbox": {"default_model_id": "model"}, "region": "us-east-1"},
                "clusters": {"logical": {"region": None, "agent_sandbox": {"other": True}}},
            }
        )
    )
    directory = tmp_path / "session"
    directory.mkdir()
    session.freeze(directory, "logical", config, tmp_path, tmp_path)
    monkeypatch.setenv("OSDC_DEPLOY_SESSION", str(directory))
    value = session.configuration("logical")[1]
    assert value["region"] == "us-east-1"
    assert value["agent_sandbox"] == {"default_model_id": "model", "other": True}


def test_config_and_account_failures_are_explicit(transaction, tmp_path, monkeypatch):
    directory, _config = transaction
    with pytest.raises(ValueError, match="configuration"):
        session.freeze(directory, "logical", directory / "clusters.yaml", tmp_path / "changed-root", tmp_path)
    invalid = tmp_path / "invalid"
    invalid.write_text(yaml.safe_dump({"clusters": {"bad/id": {}}}))
    with pytest.raises(ValueError, match="cluster ID"):
        session.freeze(directory, "bad/id", invalid, tmp_path, tmp_path)
    original = session.run
    monkeypatch.setattr(session, "run", lambda args: subprocess.CompletedProcess(args, 0, '{"Account":"bad"}', ""))
    with pytest.raises(ValueError, match="account identity"):
        session.bind_target("logical", "target", "us-east-1", LIVE)
    monkeypatch.setattr(session, "run", original)
    monkeypatch.setattr(
        session,
        "base_identity",
        lambda *a: {"arn": ARN.replace("123456789012", "999999999999"), "endpoint": LIVE["endpoint"]},
    )
    with pytest.raises(ValueError, match="migrate"):
        session.bind_target("logical", "target", "us-east-1", LIVE)
    monkeypatch.setattr(session, "base_identity", lambda *a: {"arn": ARN, "endpoint": LIVE["endpoint"]})
    monkeypatch.setenv("OSDC_EXPECTED_EKS_ARN", ARN + "-wrong")
    with pytest.raises(ValueError, match="independently"):
        session.bind_target("logical", "target", "us-east-1", LIVE)


def test_external_reader_captures_output_without_logging():
    import sys

    assert session.run([sys.executable, "-c", 'print("fixture")']).stdout == "fixture\n"


def test_bootstrap_transition_requires_prepared_base_and_cannot_mask_recreation(transaction):
    directory, _ = transaction
    (directory / "target.json").write_text(json.dumps({"arn": ARN, "endpoint": None, "ca": None, "created": None}))
    with pytest.raises(ValueError, match="incarnation"):
        session.bind_target("logical", "target", "us-east-1", LIVE)
    prepared = directory / "plans/base"
    prepared.mkdir(parents=True)
    (prepared / "metadata.json").write_text("{}")
    session.bind_target("logical", "target", "us-east-1", LIVE)
    changed = copy.deepcopy(LIVE)
    changed["createdAt"] = "later"
    with pytest.raises(ValueError, match="incarnation"):
        session.bind_target("logical", "target", "us-east-1", changed)


def test_shared_state_region_is_frozen(transaction, monkeypatch):
    monkeypatch.setenv("STATE_REGION", "other")
    with pytest.raises(ValueError, match="configuration identity"):
        session.configuration("logical")
