"""Deployment configs are private across roots and shared only inside one tree."""

import os
import subprocess
from pathlib import Path

import pytest

HELPER = Path(__file__).resolve().parents[1] / "deploy-kubeconfig.sh"


def test_nested_deployment_reuses_private_file_and_only_root_cleans(tmp_path):
    shared = tmp_path / "shared"
    shared.write_text("original")
    command = """set -eu
CLUSTER=one
source "$HELPER"
first=$KUBECONFIG
[[ -f "$first" && "$first" != "$SHARED" ]]
bash -c 'CLUSTER=one; source "$HELPER"; printf "%s" "$KUBECONFIG"' > "$OUT"
[[ "$(cat "$OUT")" == "$first" && -f "$first" ]]
printf '%s' "$first"
"""
    out = subprocess.run(
        ["bash", "-c", command],
        env={
            **os.environ,
            "HELPER": str(HELPER),
            "KUBECONFIG": str(shared),
            "SHARED": str(shared),
            "OUT": str(tmp_path / "child"),
        },
        text=True,
        capture_output=True,
        check=True,
    )
    assert not Path(out.stdout).exists()
    assert shared.read_text() == "original"


def test_distinct_cluster_never_reuses_inherited_context(tmp_path):
    old = tmp_path / "old"
    old.touch()
    command = 'set -eu; CLUSTER=two; source "$HELPER"; printf "%s" "$KUBECONFIG"'
    out = subprocess.run(
        ["bash", "-c", command],
        env={**os.environ, "HELPER": str(HELPER), "KUBECONFIG": str(old), "OSDC_DEPLOY_KUBECONFIG_CLUSTER": "one"},
        text=True,
        capture_output=True,
        check=True,
    )
    assert Path(out.stdout) != old
    assert not Path(out.stdout).exists()
    assert old.exists()


@pytest.mark.parametrize("stat_mode", ["native", "bsd", "unreadable"])
def test_private_kubeconfig_lock_survives_one_contention_iteration(tmp_path, stat_mode):
    tools = tmp_path / "bin"
    tools.mkdir()
    config = tmp_path / "private"
    config.touch()
    lock = tmp_path / "private.lock"
    lock.mkdir()
    sleep = tools / "sleep"
    sleep.write_text('#!/bin/sh\nrmdir "$TEST_LOCK"\n')
    sleep.chmod(0o755)
    aws = tools / "aws"
    aws.write_text('#!/bin/sh\nprintf "%s" "$*"\n')
    aws.chmod(0o755)
    if stat_mode != "native":
        stat = tools / "stat"
        stat.write_text(
            "#!/bin/sh\n"
            + ('if [ "$1" = "-f" ]; then date +%s; exit 0; fi\n' if stat_mode == "bsd" else "")
            + 'echo "File: diagnostic from failed probe"; exit 1\n'
        )
        stat.chmod(0o755)
    result = subprocess.run(
        ["bash", str(HELPER.with_name("kubeconfig-lock.sh")), "--name", "one"],
        env={
            **os.environ,
            "PATH": f"{tools}:{os.environ['PATH']}",
            "TEST_LOCK": str(lock),
            "KUBECONFIG": str(config),
            "OSDC_DEPLOY_KUBECONFIG_CLUSTER": "one",
        },
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == "eks update-kubeconfig --name one"
    assert not lock.exists()
