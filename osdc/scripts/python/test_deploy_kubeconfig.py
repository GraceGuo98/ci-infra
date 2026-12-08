"""Deployment configs are private across roots and shared only inside one tree."""

import os
import subprocess
from pathlib import Path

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
