"""Actual Pod specs, including terminating legacy Pods, gate the first upgrade."""

import copy
import io
import json
import sys
from pathlib import Path

import pytest
import validate_upgrade
import yaml


@pytest.fixture
def pod():
    deployment = next(
        d
        for d in yaml.safe_load_all(
            (Path(__file__).resolve().parents[2] / "kubernetes/base/dispatcher.yaml").read_text()
        )
        if d and d["kind"] == "Deployment"
    )
    return {"metadata": {"name": "old-pod"}, "spec": copy.deepcopy(deployment["spec"]["template"]["spec"])}


@pytest.mark.parametrize(
    "change", ["none", "legacy-probe", "no-timeout", "invalid-timeout", "short-grace", "no-hook", "other-container"]
)
def test_upgrade_guard_uses_actual_pod_protocol(pod, change):
    container = pod["spec"]["containers"][0]
    if change == "legacy-probe":
        container["readinessProbe"]["httpGet"]["path"] = "/healthz"
    elif change == "no-timeout":
        container["env"] = []
    elif change == "invalid-timeout":
        next(e for e in container["env"] if e["name"] == "DRAIN_TIMEOUT_SECONDS")["value"] = "bad"
    elif change == "short-grace":
        pod["spec"]["terminationGracePeriodSeconds"] = 30
    elif change == "no-hook":
        del container["lifecycle"]
    elif change == "other-container":
        container["name"] = "other"
    pod["metadata"]["deletionTimestamp"] = "2026-12-08T00:00:00Z"
    assert validate_upgrade.legacy_pods({"items": [pod]}) == ([] if change == "none" else ["old-pod"])


@pytest.mark.parametrize(
    ("document", "status"),
    [({"items": []}, 0), ({}, 2), ({"items": [{"metadata": {"name": "legacy"}, "spec": {"containers": []}}]}, 1)],
)
def test_cli_guard(monkeypatch, capsys, document, status):
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(document)))
    assert validate_upgrade.main() == status
    assert bool(capsys.readouterr().err) == bool(status)


@pytest.mark.parametrize("phase", ["Succeeded", "Failed"])
def test_terminal_legacy_pods_do_not_block_upgrade(pod, phase):
    pod["spec"]["containers"] = []
    pod["status"] = {"phase": phase}
    assert validate_upgrade.legacy_pods({"items": [pod]}) == []
