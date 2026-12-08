"""Actual Bash lock contention, with only AWS replaced by a barrier executable."""

import os
import subprocess
import sys
import time
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "kubeconfig-lock.sh"


def wait_for(predicate, process, timeout=8):
    end = time.monotonic() + timeout
    while not predicate():
        assert process.poll() is None, process.communicate()
        assert time.monotonic() < end, "barrier timed out"
        time.sleep(0.02)


def test_shared_writer_waits_and_does_not_steal_or_remove_another_lock(tmp_path):
    aws = tmp_path / "aws"
    aws.write_text(f"""#!{sys.executable}
import os,time
from pathlib import Path
root=Path(os.environ['TEST_LOCK_ROOT'])
name=os.environ['WRITER']
(root/name).touch()
if name=='first':
    while not (root/'release').exists(): time.sleep(0.02)
""")
    aws.chmod(0o755)
    env = {
        **os.environ,
        "PATH": f"{tmp_path}:{os.environ['PATH']}",
        "TMPDIR": str(tmp_path),
        "KUBECONFIG": str(tmp_path / "config"),
        "TEST_LOCK_ROOT": str(tmp_path),
    }
    first = subprocess.Popen(
        ["bash", str(SCRIPT), "--name", "first"],
        env={**env, "WRITER": "first"},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    second = None
    try:
        wait_for(lambda: (tmp_path / "first").exists(), first)
        second = subprocess.Popen(
            ["bash", str(SCRIPT), "--name", "second"],
            env={**env, "WRITER": "second", "TMPDIR": str(tmp_path / "another-tmp")},
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        time.sleep(0.15)
        assert second.poll() is None, second.communicate()
        assert not (tmp_path / "second").exists()
        assert (tmp_path / "config.osdc-lock").is_dir()
        (tmp_path / "release").touch()
        assert first.wait(timeout=8) == 0, first.communicate()
        assert second.wait(timeout=8) == 0, second.communicate()
        assert (tmp_path / "second").exists()
        assert not (tmp_path / "config.osdc-lock").exists()
    finally:
        (tmp_path / "release").touch()
        for process in (first, second):
            if process is not None and process.poll() is None:
                process.kill()
                process.wait()


def test_bootstrap_audit_does_not_touch_default_kubernetes_endpoint(tmp_path):
    kubectl = tmp_path / "kubectl"
    record = tmp_path / "unexpected-call"
    kubectl.write_text(f'#!/bin/sh\ntouch "{record}"\nexit 97\n')
    kubectl.chmod(0o755)
    source = SCRIPT.parent / "deploy-log.sh"
    result = subprocess.run(
        [
            "bash",
            "-euc",
            f'source "{source}"; start=$(deploy_log_start cmd bootstrap deploy); deploy_log_finish cmd bootstrap deploy "$start" failed; echo "$start"',
        ],
        env={**os.environ, "PATH": f"{tmp_path}:{os.environ['PATH']}", "OSDC_DEPLOY_SESSION": str(tmp_path)},
        capture_output=True,
        text=True,
        check=True,
    )
    assert result.stdout.strip().isdigit()
    assert not record.exists()
