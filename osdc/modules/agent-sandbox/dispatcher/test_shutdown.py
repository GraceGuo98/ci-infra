"""Bounded drain, with real task admission, HTTP responses and subprocess SIGTERM.

Only Kubernetes and sandboxd are substituted in the process tests. A file gate stands
in for a slow RPC/response: assertions observe its entry before sending any signal.
"""

from __future__ import annotations

import http.client
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import http_api
import pytest
import tasks
import test_dispatcher
import yaml

entrypoint = test_dispatcher._load_entrypoint()
MODULE = Path(__file__).resolve().parent.parent


@pytest.fixture(autouse=True)
def clean_tasks(monkeypatch):
    monkeypatch.setattr(tasks, "_TASKS", {})
    monkeypatch.setattr(tasks, "_DRAINING", False)


def fail(*_args, **_kwargs):
    raise RuntimeError("sensitive request data")


def test_drain_is_idempotent_and_beats_capacity(monkeypatch):
    monkeypatch.setattr(tasks, "MAX_CONCURRENT_TASKS", 1)
    tid = tasks.start_task("owner")
    assert tasks.start_task("owner") is None
    assert tasks.begin_draining() is True
    assert tasks.begin_draining() is False
    assert tasks.is_draining()
    with pytest.raises(tasks.DrainingError):
        tasks.start_task("owner")
    assert tasks.slots_in_use() == 1
    tasks.abandon(tid)
    assert tasks.slots_in_use() == 0


def test_id_exhaustion_is_not_capacity(monkeypatch):
    monkeypatch.setattr(tasks.uuid, "uuid4", lambda: SimpleNamespace(hex="same-id"))
    assert tasks.start_task("owner") == "same-id"
    with pytest.raises(tasks.TaskIdUnavailable):
        tasks.start_task("owner")


@pytest.mark.parametrize("admit_first", [True, False])
def test_admission_and_drain_share_one_atomic_lock(monkeypatch, admit_first):
    entered, proceed, draining = threading.Event(), threading.Event(), threading.Event()
    attempted = threading.Event()
    result = []
    lock = threading.Lock()

    class ObservedLock:
        def __enter__(self):
            if threading.current_thread().name == ("drainer" if admit_first else "admitter"):
                attempted.set()
            lock.acquire()
            if not admit_first and threading.current_thread().name == "drainer":
                entered.set()
                assert proceed.wait(2)

        def __exit__(self, *_):
            lock.release()

    monkeypatch.setattr(tasks, "_TASKS_LOCK", ObservedLock())
    if admit_first:
        original = tasks.uuid.uuid4

        def mint():
            entered.set()  # allocation is already inside _TASKS_LOCK
            assert proceed.wait(2)
            return original()

        monkeypatch.setattr(tasks.uuid, "uuid4", mint)

    def admit():
        try:
            result.append(tasks.start_task("owner"))
        except tasks.DrainingError:
            result.append("draining")

    def drain():
        tasks.begin_draining()
        draining.set()

    a = threading.Thread(target=admit, name="admitter")
    b = threading.Thread(target=drain, name="drainer")
    first, second = (a, b) if admit_first else (b, a)
    first.start()
    assert entered.wait(2)
    second.start()
    assert attempted.wait(2)  # the loser has actually attempted to acquire the lock
    if admit_first:
        assert not draining.is_set()  # allocator still holds the lock
    proceed.set()
    a.join(2)
    b.join(2)
    assert not a.is_alive()
    assert not b.is_alive()
    assert result[0] != "draining" if admit_first else result == ["draining"]
    with pytest.raises(tasks.DrainingError):
        tasks.start_task("owner")


def test_pruning_keeps_held_response(monkeypatch):
    tid = tasks.start_task("owner")
    tasks._finish(tid, {}, hold=True)
    monkeypatch.setattr(tasks, "RESULT_RETENTION_S", -1)
    tasks.start_task("other")  # triggers pruning
    assert tasks.status(tid, "owner")["state"] == "done"
    assert tasks.slots_in_use() == 2
    tasks.release(tid)
    tasks.start_task("other")
    assert tasks.status(tid, "owner") is None


@pytest.mark.parametrize("site", ["execute", "cleanup", "screen"])
@pytest.mark.parametrize("hold", [True, False])
def test_unexpected_failures_finish_the_slot(monkeypatch, site, hold):
    monkeypatch.setattr(tasks.kube, "create_claim", lambda *_: None)
    monkeypatch.setattr(tasks.kube, "claim_state", lambda *_: ("ready", "::1"))
    deleted = []
    monkeypatch.setattr(tasks.kube, "delete_claim", lambda tid: deleted.append(tid))
    monkeypatch.setattr(tasks.sandboxd_files, "write_file", lambda *_: None)
    monkeypatch.setattr(tasks.sandboxd, "execute", fail)
    if site == "cleanup":
        monkeypatch.setattr(tasks.kube, "delete_claim", fail)
    elif site == "screen":
        monkeypatch.setattr(tasks, "_run_to_completion", lambda *_: ({}, {}, []))
        monkeypatch.setattr(tasks.effects, "screen", fail)
    tid = tasks.start_task("owner")
    inputs = (tasks.InputFile("example.txt", b"x", "digest"),)
    envelope, files = tasks.run_and_record(tid, test_dispatcher.a_grant(), inputs, hold=hold)
    assert envelope["state"] == "done"
    assert envelope["errors"] == {"dispatch": "unexpected task failure (RuntimeError)"}
    assert "sensitive" not in json.dumps(envelope)
    assert files == []
    assert envelope["inputs"] == [{"name": "example.txt", "bytes": 1, "sha256": "digest"}]
    assert envelope["outputs"] == []
    assert tasks.slots_in_use() == int(hold)
    tasks.release(tid)
    assert tasks.slots_in_use() == 0
    if site == "execute":
        assert deleted == [tid]


@pytest.mark.parametrize("constructor", [False, True])
def test_background_start_failure_abandons_reservation(monkeypatch, constructor):
    class BrokenThread:
        def __init__(self, **_kwargs):
            if constructor:
                fail()

        def start(self):
            fail()

    monkeypatch.setattr(tasks.threading, "Thread", BrokenThread)
    tid = tasks.start_task("owner")
    box = [()]
    with pytest.raises(RuntimeError):
        tasks.run_in_background(tid, test_dispatcher.a_grant(), box)
    assert box == []
    assert tasks.slots_in_use() == 0
    assert tasks.status(tid, "owner") is None


@pytest.fixture
def http_server(monkeypatch):
    monkeypatch.setattr(http_api.Handler, "_grant_for", lambda *_: test_dispatcher.a_grant())
    server = http_api.HTTPServerV6(("::1", 0), http_api.Handler)
    worker = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
    worker.start()
    yield server
    server.shutdown()
    server.server_close()
    worker.join(2)


def request(port, path, payload=None, headers=None):
    conn = http.client.HTTPConnection("::1", port, timeout=3)
    conn.request("GET" if payload is None else "POST", path, payload, headers or {})
    response = conn.getresponse()
    answer = response.status, response.read(), dict(response.getheaders())
    conn.close()
    return answer


def test_http_ready_health_capacity_and_drain(http_server, monkeypatch):
    port = http_server.server_port
    assert request(port, "/readyz")[0] == 200
    monkeypatch.setattr(tasks, "MAX_CONCURRENT_TASKS", 1)
    tasks.start_task("owner")
    assert request(port, "/run", b"{}")[0] == 429
    tasks.begin_draining()
    assert request(port, "/readyz")[0] == 503
    assert request(port, "/healthz")[0] == 200
    assert request(port, "/run", b"{}")[0] == 503


def test_http_atomic_check_after_parsing(http_server, monkeypatch):
    def grant(*_):
        tasks.begin_draining()
        return test_dispatcher.a_grant()

    monkeypatch.setattr(http_api.Handler, "_grant_for", grant)
    status, body, headers = request(http_server.server_port, "/run", b"{}")
    assert status == 503
    assert b"draining" in body
    assert headers["Connection"] == "close"
    assert tasks.slots_in_use() == 0


def test_http_id_failure_and_worker_failure(http_server, monkeypatch):
    monkeypatch.setattr(tasks.uuid, "uuid4", lambda: SimpleNamespace(hex="same-id"))
    tid = tasks.start_task("owner")
    assert request(http_server.server_port, "/run", b"{}")[0] == 503
    tasks.abandon(tid)
    # Replace only Thread.start, after the HTTP worker has entered the handler.
    original = http_api.Handler._grant_for

    def grant(*args):
        monkeypatch.setattr(tasks.threading.Thread, "start", fail)
        return original(*args)

    monkeypatch.setattr(http_api.Handler, "_grant_for", grant)
    assert request(http_server.server_port, "/run", b'{"wait": false}')[0] == 503
    assert tasks.slots_in_use() == 0


def test_drain_refuses_without_reading_declared_body(http_server):
    tasks.begin_draining()
    with socket.create_connection(("::1", http_server.server_port), timeout=2) as conn:
        conn.sendall(b"POST /run HTTP/1.1\r\nHost: localhost\r\nContent-Length: 9999999\r\n\r\n")
        response = conn.recv(4096)
    assert b"503" in response
    assert b"Connection: close" in response


def test_unexpected_upload_failure_abandons_slot(http_server, monkeypatch):
    monkeypatch.setattr(http_api.Handler, "_read_inputs", fail)
    body = b'--x\r\nContent-Disposition: form-data; name="request"\r\n\r\n{}\r\n--x--\r\n'
    assert request(http_server.server_port, "/run", body, {"Content-Type": "multipart/form-data; boundary=x"})[0] == 503
    assert tasks.slots_in_use() == 0


@pytest.mark.parametrize("held", [False, True])
def test_coordinator_waits_for_running_and_held_slots(monkeypatch, held):
    server = http_api.HTTPServerV6(("::1", 0), http_api.Handler)
    tid = tasks.start_task("owner")
    if held:
        tasks._finish(tid, {}, hold=True)
    observed, complete = threading.Event(), threading.Event()
    original = tasks.slots_in_use

    def count():
        value = original()
        observed.set()
        return value

    monkeypatch.setattr(tasks, "slots_in_use", count)

    def coordinate():
        entrypoint._serve(server, lambda: True, 3, 0)
        complete.set()

    thread = threading.Thread(target=coordinate, daemon=True)
    thread.start()
    assert observed.wait(2)
    assert not complete.is_set()
    if held:
        tasks.release(tid)
    else:
        tasks.abandon(tid)
    assert complete.wait(2)
    thread.join(2)


@pytest.mark.parametrize(("timeout", "settle"), [("0", "0"), ("nan", "0"), ("3", "inf"), ("3", "-1"), ("3", "3")])
def test_invalid_drain_configuration(monkeypatch, timeout, settle):
    monkeypatch.setenv("DRAIN_TIMEOUT_SECONDS", timeout)
    monkeypatch.setenv("DRAIN_SETTLE_SECONDS", settle)
    with pytest.raises(ValueError, match="require finite"):
        entrypoint._timeouts()


def test_main_signal_handler_only_notifies(monkeypatch):
    handlers = {}
    monkeypatch.setattr(entrypoint.signal, "signal", lambda sig, fn: handlers.update({sig: fn}))
    monkeypatch.setattr(http_api, "manifests", dict)
    monkeypatch.setattr(http_api, "HTTPServerV6", lambda *_: SimpleNamespace(server_port=1234))

    def serve(_server, requested, *_):
        assert not requested()
        with tasks._TASKS_LOCK:  # calling the handler while holding the business lock cannot deadlock
            handlers[signal.SIGTERM](signal.SIGTERM, None)
            handlers[signal.SIGTERM](signal.SIGTERM, None)
        assert requested()
        assert not tasks.is_draining()  # business transition belongs to coordinator

    monkeypatch.setattr(entrypoint, "_serve", serve)
    entrypoint.main()


def test_force_exit_is_nonblocking_and_does_not_take_task_lock(monkeypatch):
    writes = []
    monkeypatch.setattr(entrypoint.os, "set_blocking", lambda *args: writes.append(args))
    monkeypatch.setattr(entrypoint.os, "write", lambda *args: writes.append(args))

    def exit_process(code):
        raise SystemExit(code)

    monkeypatch.setattr(entrypoint.os, "_exit", exit_process)
    with tasks._TASKS_LOCK, pytest.raises(SystemExit, match="1"):
        entrypoint._force_exit(2)
    assert writes[0] == (2, False)
    assert b"slots=2" in writes[1][1]
    monkeypatch.setattr(entrypoint.os, "set_blocking", lambda *_: (_ for _ in ()).throw(OSError()))
    with pytest.raises(SystemExit):
        entrypoint._force_exit(None)


@pytest.mark.parametrize("outcome", ["success", "dead-server", "busy-timeout", "close-timeout", "watchdog-timeout"])
def test_coordinator_deadline_includes_close_and_watchdog(monkeypatch, outcome):
    """Deterministic clock exercises hard-exit branches without exiting pytest.

    Separate process tests below exercise the same exit implementation unmodified.
    """
    now = [0.0]
    closed = []

    class Thread:
        def __init__(self, target, **_):
            self.target = target

        def start(self):
            if self.target.__name__ == "watchdog":
                self.target()

        def is_alive(self):
            return outcome != "dead-server"

        def join(self, _timeout):
            pass

    class Event:
        def wait(self, timeout):
            assert timeout == 1
            return outcome != "watchdog-timeout"

        def set(self):
            closed.append("finished")

    def close():
        closed.append("closed")
        if outcome == "close-timeout":
            now[0] = 2

    def count():
        if outcome == "busy-timeout":
            now[0] = 2
            return 1
        return 0

    def hard_exit(_remaining):
        raise SystemExit(1)

    monkeypatch.setattr(entrypoint, "threading", SimpleNamespace(Thread=Thread, Event=Event))
    monkeypatch.setattr(entrypoint, "time", SimpleNamespace(monotonic=lambda: now[0], sleep=lambda _: None))
    monkeypatch.setattr(entrypoint, "_force_exit", hard_exit)
    monkeypatch.setattr(tasks, "slots_in_use", count)
    requested = iter([False, True])
    server = SimpleNamespace(serve_forever=lambda: None, shutdown=lambda: None, server_close=close)
    if outcome == "success":
        entrypoint._serve(server, lambda: next(requested), 1, 0)
        assert closed == ["closed", "finished"]
    elif outcome == "dead-server":
        with pytest.raises(RuntimeError, match="stopped unexpectedly"):
            entrypoint._serve(server, lambda: False, 1, 0)
        assert closed == ["closed"]
    else:
        with pytest.raises(SystemExit, match="1"):
            entrypoint._serve(server, lambda: True, 1, 0)
        assert "finished" not in closed


# Executed in an independent Python process: no mock of admission, execution lifecycle,
# HTTP serving, signal delivery, the drain loop, shutdown() or os._exit().
BOOTSTRAP = r"""
import os, runpy, sys, time
from pathlib import Path
sys.path.insert(0, sys.argv[1])
import http_api, kube, sandboxd, sandboxd_files, tasks
root = Path(sys.argv[2])
def gate(name):
    (root / (name + ".entered")).touch()
    while not (root / (name + ".release")).exists():
        time.sleep(.01)
def execute(*args, **kwargs):
    if os.environ.get("BLOCK_TASK_LOCK"):
        tasks._TASKS_LOCK.acquire()
    gate("rpc")
    return sandboxd.Execution(0, b'{"report":"ok"}', b"", False, False, False)
kube.create_claim = lambda *args: None
kube.claim_state = lambda *args: ("ready", "::1")
kube.delete_claim = lambda *args: (root / "claim.deleted").touch()
sandboxd.execute = execute
sandboxd_files.list_files = lambda *args: [sandboxd_files.Entry("result.txt", 5, False)]
sandboxd_files.read_file = lambda *args: b"hello"
http_api.REQUIRE_AUTH = False
http_api.manifests = lambda: {}
original_server = http_api.HTTPServerV6
def server(*args):
    httpd = original_server(*args)
    if os.environ.get("BLOCK_CLOSE"):
        httpd.server_close = lambda: gate("close")
    (root / "port").write_text(str(httpd.server_port))
    return httpd
http_api.HTTPServerV6 = server
if os.environ.get("HOLD_RESPONSE"):
    original_respond = http_api.Handler._respond
    def respond(self, *args):
        gate("response")
        original_respond(self, *args)
    http_api.Handler._respond = respond
runpy.run_path(str(Path(sys.argv[1]) / "__main__.py"), run_name="__main__")
"""


def wait_until(predicate, process, seconds=5):
    deadline = time.monotonic() + seconds
    while not predicate():
        assert process.poll() is None, f"dispatcher exited {process.returncode}"
        assert time.monotonic() < deadline, "timed out waiting for subprocess observation"
        time.sleep(0.01)


@pytest.fixture
def process_factory(tmp_path):
    processes = []

    def start(timeout=3, hold_response=False, block=""):
        root = tmp_path / str(len(processes))
        root.mkdir()
        log = (root / "process.log").open("w+")
        env = {**os.environ, "PORT": "0", "DRAIN_TIMEOUT_SECONDS": str(timeout), "DRAIN_SETTLE_SECONDS": ".1"}
        if hold_response:
            env["HOLD_RESPONSE"] = "1"
        else:
            env.pop("HOLD_RESPONSE", None)
        for name in ("BLOCK_TASK_LOCK", "BLOCK_CLOSE"):
            env.pop(name, None)
        if block:
            env[block] = "1"
        proc = subprocess.Popen(
            [sys.executable, "-u", "-c", BOOTSTRAP, str(MODULE / "dispatcher"), str(root)],
            env=env,
            stdout=log,
            stderr=log,
        )
        processes.append((proc, log))
        wait_until(lambda: (root / "port").exists(), proc)
        port = int((root / "port").read_text())
        wait_until(lambda: request(port, "/readyz")[0] == 200, proc)
        return proc, root, port

    yield start
    for proc, log in processes:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=3)
        log.close()


def test_real_sigterm_preserves_sync_task_and_output_response(process_factory):
    proc, root, port = process_factory(hold_response=True)
    result = []
    worker = threading.Thread(
        target=lambda: result.append(request(port, "/run", b"{}", {"Accept": "multipart/form-data"}))
    )
    worker.start()
    wait_until(lambda: (root / "rpc.entered").exists(), proc)
    proc.send_signal(signal.SIGTERM)
    wait_until(lambda: request(port, "/readyz")[0] == 503, proc)
    assert request(port, "/healthz")[0] == 200
    assert request(port, "/run", b"{}")[0] == 503
    assert proc.poll() is None  # running
    (root / "rpc.release").touch()
    wait_until(lambda: (root / "response.entered").exists(), proc)
    health = json.loads(request(port, "/healthz")[1])
    assert health["in_flight"] == 1  # done + held, claim already deleted
    assert (root / "claim.deleted").exists()
    assert proc.poll() is None
    (root / "response.release").touch()
    worker.join(3)
    assert not worker.is_alive()
    assert result[0][0] == 200
    assert b'filename="result.txt"' in result[0][1]
    assert b"hello" in result[0][1]
    assert proc.wait(timeout=3) == 0


def test_real_sigterm_async_completion(process_factory):
    proc, root, port = process_factory()
    assert request(port, "/run", b'{"wait":false}')[0] == 202
    wait_until(lambda: (root / "rpc.entered").exists(), proc)
    proc.send_signal(signal.SIGTERM)
    wait_until(lambda: request(port, "/readyz")[0] == 503, proc)
    assert proc.poll() is None
    (root / "rpc.release").touch()
    assert proc.wait(timeout=3) == 0
    assert (root / "claim.deleted").exists()


def test_real_sigterm_deadline_is_not_reset(process_factory):
    proc, root, port = process_factory(timeout=2)
    assert request(port, "/run", b'{"wait":false}')[0] == 202
    wait_until(lambda: (root / "rpc.entered").exists(), proc)
    started = time.monotonic()
    proc.send_signal(signal.SIGTERM)
    wait_until(lambda: request(port, "/readyz")[0] == 503, proc)
    for _ in range(3):
        time.sleep(0.4)
        proc.send_signal(signal.SIGTERM)
    assert proc.wait(timeout=2) == 1
    assert time.monotonic() - started < 2.8
    assert not (root / "claim.deleted").exists()  # no finally guarantee after _exit
    assert "slots=1" in (root / "process.log").read_text()


def test_idle_request_thread_does_not_block_close(process_factory):
    proc, _root, port = process_factory()
    with socket.create_connection(("::1", port), timeout=2) as idle:
        idle.sendall(b"POST /run HTTP/1.1\r\n")  # incomplete headers: no slot allocated
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=2) == 0


@pytest.mark.parametrize("block", ["BLOCK_TASK_LOCK", "BLOCK_CLOSE"])
def test_real_watchdog_bounds_stuck_lock_and_server_close(process_factory, block):
    proc, root, port = process_factory(timeout=1, block=block)
    if block == "BLOCK_TASK_LOCK":
        assert request(port, "/run", b'{"wait":false}')[0] == 202
        wait_until(lambda: (root / "rpc.entered").exists(), proc)
    proc.send_signal(signal.SIGTERM)
    if block == "BLOCK_CLOSE":
        wait_until(lambda: (root / "close.entered").exists(), proc)
    assert proc.wait(timeout=2) == 1
    assert "drain deadline exceeded" in (root / "process.log").read_text()


@pytest.mark.parametrize("rendered", [False, True], ids=["source", "kustomize"])
def test_production_shutdown_budgets_and_probes(rendered, monkeypatch):
    # Uses the repository's kubectl tool, entirely offline: never applies resources
    # or reads a kubeconfig. CI installs it through mise before running just test.
    source = (MODULE / "kubernetes/base/dispatcher.yaml").read_text()
    if rendered:
        source = subprocess.run(
            ["kubectl", "kustomize", str(MODULE / "kubernetes/base")],
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        ).stdout
    deployment = next(
        d["spec"]
        for d in yaml.safe_load_all(source)
        if d and d["kind"] == "Deployment" and d["metadata"]["name"] == "sandbox-dispatcher"
    )
    pod = deployment["template"]["spec"]
    container = pod["containers"][0]
    env = {v["name"]: v.get("value") for v in container["env"]}
    drain = int(env["DRAIN_TIMEOUT_SECONDS"])
    settle = int(env["DRAIN_SETTLE_SECONDS"])
    monkeypatch.delenv("DRAIN_TIMEOUT_SECONDS", raising=False)
    monkeypatch.delenv("DRAIN_SETTLE_SECONDS", raising=False)
    assert entrypoint._timeouts() == (drain, settle)
    assert container["readinessProbe"]["httpGet"]["path"] == "/readyz"
    assert "livenessProbe" not in container  # preserve existing liveness configuration
    assert container["lifecycle"]["preStop"]["exec"]["command"] == ["/bin/sh", "-c", f"kill -TERM 1; sleep {settle}"]
    assert drain >= tasks.kube.TASK_DEADLINE_S + 180
    assert pod["terminationGracePeriodSeconds"] >= drain + settle + 30
    assert deployment["progressDeadlineSeconds"] >= 2 * pod["terminationGracePeriodSeconds"] + 300
    assert "--timeout=85m" in (MODULE / "deploy.sh").read_text()
