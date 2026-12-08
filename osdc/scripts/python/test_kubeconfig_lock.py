"""Real lock ownership survives old mtimes and wrapper death, not an age heuristic."""

import fcntl
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import kubeconfig_lock as lock
import pytest


def test_contention_timeout_never_steals_or_unlinks_a_live_file(tmp_path, monkeypatch):
    path = tmp_path / "config"
    monkeypatch.setenv("KUBECONFIG", str(path))
    monkeypatch.setenv("OSDC_DEPLOY_KUBECONFIG_CLUSTER", "one")
    with Path(str(path) + ".lock").open("a") as owner:
        fcntl.flock(owner, fcntl.LOCK_EX)
        os.utime(owner.name, (0, 0))
        with pytest.raises(TimeoutError, match="timed out"):
            lock.run([], timeout=0, clock=lambda: 0)
        assert Path(owner.name).exists()


def test_real_second_writer_waits_until_aws_child_exits_even_if_wrapper_dies(tmp_path):
    tools = tmp_path / "bin"
    tools.mkdir()
    aws = tools / "aws"
    aws.write_text(
        f"#!{sys.executable}\n"
        + """import os,sys,time
from pathlib import Path
root=Path(os.environ['ROOT']); name=sys.argv[-1]
(root/(name+'.pid')).write_text(str(os.getpid()))
while not (root/(name+'.release')).exists(): time.sleep(.01)
(root/(name+'.done')).touch()
"""
    )
    aws.chmod(0o755)
    bootstrap = """import sys,time
from pathlib import Path
sys.path.insert(0,sys.argv[1])
import kubeconfig_lock
root=Path(sys.argv[2]); name=sys.argv[3]
def waiting(_):
    (root/(name+'.blocked')).touch()
    time.sleep(.01)
sys.exit(kubeconfig_lock.run(['--name',name],sleep=waiting))
"""
    env = {
        **os.environ,
        "PATH": f"{tools}:{os.environ['PATH']}",
        "ROOT": str(tmp_path),
        "KUBECONFIG": str(tmp_path / "config"),
        "OSDC_DEPLOY_KUBECONFIG_CLUSTER": "one",
    }
    a = subprocess.Popen(
        [sys.executable, "-c", bootstrap, str(Path(lock.__file__).parent), str(tmp_path), "a"], env=env
    )
    b = None

    def wait(path):
        end = time.monotonic() + 5
        while not path.exists():
            assert time.monotonic() < end
            time.sleep(0.01)

    try:
        wait(tmp_path / "a.pid")
        os.utime(str(tmp_path / "config") + ".lock", (0, 0))
        b = subprocess.Popen(
            [sys.executable, "-c", bootstrap, str(Path(lock.__file__).parent), str(tmp_path), "b"], env=env
        )
        wait(tmp_path / "b.blocked")
        a.kill()
        a.wait(timeout=3)
        assert not (tmp_path / "b.pid").exists()
        (tmp_path / "a.release").touch()
        wait(tmp_path / "b.pid")
        assert (tmp_path / "a.done").exists()
        (tmp_path / "b.release").touch()
        assert b.wait(timeout=3) == 0
        assert Path(str(tmp_path / "config") + ".lock").exists()
    finally:
        for name in ("a", "b"):
            (tmp_path / (name + ".release")).touch()
        for process in (a, b):
            if process is not None and process.poll() is None:
                process.kill()
                process.wait(timeout=3)


def test_signal_forwarding_and_descriptor_inheritance(tmp_path, monkeypatch):
    monkeypatch.setenv("KUBECONFIG", str(tmp_path / "c"))
    monkeypatch.setenv("OSDC_DEPLOY_KUBECONFIG_CLUSTER", "one")
    handlers, signals, calls = {}, [], []

    def set_handler(sig, fn):
        previous = handlers.get(sig)
        handlers[sig] = fn
        return previous

    def start(args, **kwargs):
        calls.append((args, kwargs))

        def wait():
            handlers[signal.SIGTERM](signal.SIGTERM, None)
            return 42

        return SimpleNamespace(wait=wait, send_signal=signals.append)

    monkeypatch.setattr(lock.signal, "signal", set_handler)
    monkeypatch.setattr(lock.subprocess, "Popen", start)
    assert lock.run(["--name", "cluster"]) == 42
    assert signals == [signal.SIGTERM]
    assert calls[0][0] == ["aws", "eks", "update-kubeconfig", "--name", "cluster"]
    assert len(calls[0][1]["pass_fds"]) == 1
    assert all(v is None for v in handlers.values())


def test_main_propagates_exit_code_and_sanitizes_errors(monkeypatch, capsys):
    monkeypatch.setattr(lock, "run", lambda args: 7)
    assert lock.main() == 7

    def fail(args):
        raise OSError("private value")

    monkeypatch.setattr(lock, "run", fail)
    assert lock.main() == 1
    assert "private value" not in capsys.readouterr().err
