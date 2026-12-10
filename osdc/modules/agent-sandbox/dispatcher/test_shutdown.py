"""Bounded drain, with real task admission, HTTP responses and subprocess SIGTERM.

Only Kubernetes, sandboxd and external hostname resolution are substituted in the process tests. A file gate stands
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


@pytest.mark.parametrize("site", ["execute", "screen"])
@pytest.mark.parametrize("hold", [True, False])
def test_unexpected_failures_finish_the_slot(monkeypatch, site, hold):
    monkeypatch.setattr(tasks.kube, "create_claim", lambda *_: None)
    monkeypatch.setattr(tasks.kube, "claim_state", lambda *_: ("ready", "::1"))
    deleted = []
    monkeypatch.setattr(tasks.kube, "delete_claim", lambda tid: deleted.append(tid))
    monkeypatch.setattr(tasks.sandboxd_files, "write_file", lambda *_: None)
    monkeypatch.setattr(tasks.sandboxd, "execute", fail)
    if site == "screen":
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

    monkeypatch.setattr(tasks, "threading", SimpleNamespace(Thread=BrokenThread))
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
    server.response_released = threading.Event()
    original = tasks.release_response

    def release(tid):
        original(tid)
        server.response_released.set()

    monkeypatch.setattr(tasks, "release_response", release)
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
    assert json.loads(body)["code"] == "dispatcher_draining"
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
        monkeypatch.setattr(tasks, "threading", SimpleNamespace(Thread=lambda **_: SimpleNamespace(start=fail)))
        return original(*args)

    monkeypatch.setattr(http_api.Handler, "_grant_for", grant)
    assert request(http_server.server_port, "/run", b'{"wait": false}')[0] == 503
    assert http_server.response_released.wait(2)
    assert tasks.slots_in_use() == 0


def test_drain_refuses_without_reading_declared_body(http_server):
    tasks.begin_draining()
    with socket.create_connection(("::1", http_server.server_port), timeout=2) as conn:
        conn.sendall(b"POST /run HTTP/1.1\r\nHost: localhost\r\nContent-Length: 9999999\r\n\r\n")
        response = http.client.HTTPResponse(conn)
        response.begin()
        assert response.status == 503
        assert response.getheader("Connection") == "close"
        assert json.loads(response.read())["code"] == "dispatcher_draining"


def test_unexpected_upload_failure_abandons_slot(http_server, monkeypatch):
    released = threading.Event()
    original = tasks.release_response

    def release(tid):
        original(tid)
        released.set()

    monkeypatch.setattr(tasks, "release_response", release)
    monkeypatch.setattr(http_api.Handler, "_read_inputs", fail)
    body = b'--x\r\nContent-Disposition: form-data; name="request"\r\n\r\n{}\r\n--x--\r\n'
    assert request(http_server.server_port, "/run", body, {"Content-Type": "multipart/form-data; boundary=x"})[0] == 503
    assert released.wait(2)
    assert tasks.slots_in_use() == 0


@pytest.mark.parametrize("held", [False, True])
def test_coordinator_waits_for_running_and_held_slots(monkeypatch, held):
    server = http_api.HTTPServerV6(("::1", 0), http_api.Handler)
    tid = tasks.start_task("owner")
    if held:
        tasks._finish(tid, {}, hold=True)
    observed, complete = threading.Event(), threading.Event()
    expired = threading.Event()
    monkeypatch.setattr(entrypoint, "_force_exit", lambda *_: expired.set())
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
    try:
        assert observed.wait(2)
        assert not complete.is_set()
    finally:
        tasks.release(tid)
        tasks.abandon(tid)
    assert complete.wait(2)
    thread.join(2)
    assert not expired.is_set()


@pytest.mark.parametrize(
    ("timeout", "settle"), [("0", "0"), ("nan", "0"), ("3", "inf"), ("3", "-1"), ("3", "3"), ("1e300", "0")]
)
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


@pytest.mark.parametrize("outcome", ["success", "dead-server", "busy-timeout", "close-timeout"])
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
            pass

        def is_alive(self):
            return outcome != "dead-server"

        def join(self, _timeout):
            pass

    class Watchdog:
        deadline = None
        remaining = None

        def arm(self, deadline):
            self.deadline = deadline

        def close(self):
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

    monkeypatch.setattr(entrypoint, "threading", SimpleNamespace(Thread=Thread))
    monkeypatch.setattr(entrypoint, "_Watchdog", Watchdog)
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
        assert closed == ["closed", "finished"]
    else:
        with pytest.raises(SystemExit, match="1"):
            entrypoint._serve(server, iter([False, True]).__next__, 1, 0)
        assert closed == ["closed", "finished"]


# Executed in an independent Python process: no mock of admission, execution lifecycle,
# HTTP serving, signal delivery, the drain loop, shutdown() or os._exit().
BOOTSTRAP = r"""
import os, runpy, socket, sys, time
from pathlib import Path
sys.path.insert(0, sys.argv[1])
import http_api, kube, sandboxd, sandboxd_files, tasks
root = Path(sys.argv[2])
# HTTPServer's server_bind performs reverse hostname DNS before listening. Keep that
# external dependency local; sockets, IPv6, HTTP serving and signal delivery stay real.
socket.getfqdn = lambda *_: "localhost"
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
    (root / "port.tmp").write_text(str(httpd.server_port))
    (root / "port.tmp").replace(root / "port")
    return httpd
http_api.HTTPServerV6 = server
if os.environ.get("OBSERVE_DRAIN"):
    original_count = tasks.slots_in_use
    def count():
        value = original_count()
        if tasks.is_draining() and value:
            (root / "drain.observed").touch()
        return value
    tasks.slots_in_use = count
if os.environ.get("HOLD_RESPONSE"):
    original_respond = http_api.Handler._respond
    def respond(self, *args):
        gate("response")
        original_respond(self, *args)
    http_api.Handler._respond = respond
if os.environ.get("HOLD_ACK"):
    original_release = tasks.release
    def release(task_id):
        original_release(task_id)
        (root / "worker.released").touch()
    tasks.release = release
    original_send = http_api.Handler._send
    def send(self, code, payload):
        if code == 202:
            gate("ack")
        original_send(self, code, payload)
    http_api.Handler._send = send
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

    def start(timeout=3, hold_response=False, block="", hold_ack=False):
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
        env.pop("HOLD_ACK", None)
        if hold_ack:
            env["HOLD_ACK"] = "1"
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
    # Preserve the new upstream size/capacity contract alongside the drain overlay.
    assert deployment["replicas"] == 3
    assert env["MAX_CONCURRENT_TASKS"] == "20"
    assert container["resources"]["limits"]["memory"] == "1Gi"
    assert {m["name"]: m["mountPath"] for m in container["volumeMounts"]}["sandbox-sizes"] == "/etc/agent-sandbox/sizes"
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
    # No-progress deadline is reset by progress; it is not the total rollout time.
    assert deployment["progressDeadlineSeconds"] >= drain + 120


@pytest.mark.parametrize("response_first", [False, True])
def test_response_and_worker_have_independent_ownership(response_first, monkeypatch):
    tid = tasks.start_task("owner", response_pending=True)
    tasks._finish(tid, {}, hold=True)
    monkeypatch.setattr(tasks, "RESULT_RETENTION_S", -1)
    if response_first:
        tasks.release_response(tid)
    else:
        tasks.release(tid)
    tasks.start_task("other")  # neither kind of ownership may be pruned
    assert tasks.status(tid, "owner")["state"] == "done"
    assert tasks.slots_in_use() == 2
    if response_first:
        tasks.release(tid)
    else:
        tasks.release_response(tid)
    assert tasks.slots_in_use() == 1
    tasks.release_response("absent")


def test_abandon_preserves_pending_refusal_response():
    tid = tasks.start_task("owner", response_pending=True)
    tasks.abandon(tid)
    assert tasks.status(tid, "owner") is None
    assert tasks.slots_in_use() == 1
    tasks.release_response(tid)
    assert tasks.slots_in_use() == 0


@pytest.mark.parametrize("wait", [True, False])
def test_audit_log_failure_abandons_pre_worker_slot(http_server, monkeypatch, wait):
    monkeypatch.setattr(http_api.diagnostics, "audit", lambda *_, **__: False)
    assert request(http_server.server_port, "/run", json.dumps({"wait": wait}).encode())[0] == 503
    assert http_server.response_released.wait(2)
    assert tasks.slots_in_use() == 0


@pytest.mark.parametrize("during_drain", [False, True])
@pytest.mark.parametrize("wait", [False, True])
def test_late_audit_is_authorization_only_and_never_starts_refused_work(http_server, monkeypatch, during_drain, wait):
    entered, unblock, cancelled = threading.Event(), threading.Event(), threading.Event()
    lines, calls, responses = [], [], []

    def write(data):
        entered.set()
        assert unblock.wait(3)
        lines.append(data.decode())
        return len(data)

    audit = http_api.diagnostics.Audit(write)

    def observe_cancellation():
        if tasks.is_draining():
            cancelled.set()
            return True
        return False

    def record(message, **_):
        return audit.record(message, timeout=2 if during_drain else 0.1, cancelled=observe_cancellation)

    monkeypatch.setattr(http_api.diagnostics, "audit", record)
    monkeypatch.setattr(tasks, "run_and_record", lambda *_a, **_kw: calls.append("sync"))
    monkeypatch.setattr(tasks, "run_in_background", lambda *_a, **_kw: calls.append("async"))
    worker = threading.Thread(
        target=lambda: responses.append(request(http_server.server_port, "/run", json.dumps({"wait": wait}).encode()))
    )
    worker.start()
    try:
        assert entered.wait(2)
        assert tasks.slots_in_use() == 1
        if during_drain:
            tasks.begin_draining()
            assert cancelled.wait(2)
        worker.join(2)
        assert not worker.is_alive()
        assert responses[0][0] == 503
        assert http_server.response_released.wait(2)
        assert tasks.slots_in_use() == 0
        assert calls == []
        assert lines == []  # The sink is still blocked after refusal.
    finally:
        unblock.set()
        worker.join(2)
        audit.pending.join()
    assert len(lines) == 1
    assert "authorization checked for" in lines[0]
    assert "; execution pending" in lines[0]
    assert "granted to" not in lines[0]
    assert calls == []
    assert tasks.slots_in_use() == 0


def test_watchdog_start_failure_precedes_serving(monkeypatch):
    closed = []

    class Thread:
        def __init__(self, **_):
            pass

        def start(self):
            fail()

    monkeypatch.setattr(
        entrypoint, "threading", SimpleNamespace(Thread=Thread, Event=threading.Event, Lock=threading.Lock)
    )
    server = SimpleNamespace(server_close=lambda: closed.append(True))
    with pytest.raises(RuntimeError, match="sensitive"):
        entrypoint._serve(server, lambda: False, 3, 0)
    assert closed == [True]
    assert not tasks.is_draining()


def test_standby_watchdog_can_close_without_arming():
    watchdog = entrypoint._Watchdog()
    watchdog.close()
    watchdog._thread.join(2)
    assert not watchdog._thread.is_alive()


@pytest.mark.parametrize(("now", "expected"), [(0.5, 1.5), (3, 0)])
def test_watchdog_uses_existing_absolute_deadline(monkeypatch, now, expected):
    watchdog = object.__new__(entrypoint._Watchdog)
    watchdog.deadline = 2
    watchdog.remaining = 7
    watchdog._armed = threading.Event()
    watchdog._armed.set()
    waited = []
    watchdog._finished = SimpleNamespace(wait=lambda timeout: (waited.append(timeout), False)[1])
    observed = []
    monkeypatch.setattr(entrypoint, "_force_exit", observed.append)
    monkeypatch.setattr(entrypoint, "time", SimpleNamespace(monotonic=lambda: now))
    watchdog._watch()
    assert observed == [7]
    assert waited == [expected]


@pytest.mark.parametrize("failure", [False, True])
def test_main_restores_previous_signal_handler(monkeypatch, failure):
    original = signal.getsignal(signal.SIGTERM)
    monkeypatch.setattr(http_api, "manifests", fail if failure else dict)
    monkeypatch.setattr(http_api, "HTTPServerV6", lambda *_: SimpleNamespace(server_port=1234))
    monkeypatch.setattr(entrypoint, "_serve", lambda *_: None)
    if failure:
        with pytest.raises(RuntimeError, match="sensitive"):
            entrypoint.main()
    else:
        entrypoint.main()
    assert signal.getsignal(signal.SIGTERM) is original


@pytest.mark.parametrize("disconnect", [False, True])
def test_real_sigterm_waits_for_async_ack_after_worker_done(process_factory, disconnect):
    proc, root, port = process_factory(hold_ack=True)
    conn = http.client.HTTPConnection("::1", port, timeout=3)
    conn.request("POST", "/run", b'{"wait":false}')
    wait_until(lambda: (root / "ack.entered").exists() and (root / "rpc.entered").exists(), proc)
    proc.send_signal(signal.SIGTERM)
    wait_until(lambda: request(port, "/readyz")[0] == 503, proc)
    (root / "rpc.release").touch()
    wait_until(lambda: (root / "worker.released").exists(), proc)
    # Cross the settle interval while HTTP still owns the slot: the old implementation
    # exited 0 here without ever delivering the 202/task id.
    time.sleep(0.2)
    assert proc.poll() is None
    assert json.loads(request(port, "/healthz")[1])["in_flight"] == 1
    if disconnect:
        conn.close()
    (root / "ack.release").touch()
    if not disconnect:
        response = conn.getresponse()
        assert response.status == 202
        assert json.loads(response.read())["task_id"]
        conn.close()
    assert proc.wait(timeout=3) == 0


@pytest.mark.parametrize("error", [http.client.IncompleteRead(b"partial"), RuntimeError("cleanup")])
@pytest.mark.parametrize("broken_log", [False, True])
def test_successful_result_survives_claim_cleanup_failure(monkeypatch, error, broken_log):
    deleted = []
    monkeypatch.setattr(tasks.kube, "create_claim", lambda *_: None)
    monkeypatch.setattr(tasks.kube, "claim_state", lambda *_: ("ready", "::1"))
    monkeypatch.setattr(
        tasks.sandboxd,
        "execute",
        lambda *_, **__: tasks.sandboxd.Execution(0, b'{"report":"ok"}', b"", False, False, False),
    )
    file = tasks.outputs.OutputFile("result.txt", b"hello", "digest")
    monkeypatch.setattr(tasks.outputs, "collect", lambda *_: ([file], ""))

    def delete(*args, **kwargs):
        deleted.append(args)
        raise error

    monkeypatch.setattr(tasks.kube, "api_request", delete)
    if broken_log:

        def log(*_):
            raise OSError("log sink failed")

        monkeypatch.setattr(tasks.kube, "print", log, raising=False)
    tid = tasks.start_task("owner")
    envelope, files = tasks.run_and_record(tid, test_dispatcher.a_grant(), hold=True)
    assert deleted
    assert envelope["result"]["report"] == "ok"
    assert envelope["errors"] == {}
    assert files == [file]
    assert tasks.slots_in_use() == 1
    tasks.release(tid)
    assert tasks.slots_in_use() == 0


@pytest.mark.parametrize("finish_task", [True, False])
@pytest.mark.parametrize("accept", [None, "application/json", "multipart/form-data"])
def test_real_sigterm_with_closed_stdout_still_drains_or_times_out(tmp_path, finish_task, accept):
    reader_fd, writer_fd = os.pipe()
    env = {
        **os.environ,
        "PORT": "0",
        "DRAIN_TIMEOUT_SECONDS": "1.5",
        "DRAIN_SETTLE_SECONDS": ".1",
        "OBSERVE_DRAIN": "1",
    }
    for name in ("HOLD_ACK", "HOLD_RESPONSE", "BLOCK_TASK_LOCK", "BLOCK_CLOSE"):
        env.pop(name, None)
    with (
        os.fdopen(reader_fd, "rb") as reader,
        os.fdopen(writer_fd, "wb") as writer,
        (tmp_path / "stderr").open("w+") as log,
    ):
        proc = subprocess.Popen(
            [sys.executable, "-u", "-c", BOOTSTRAP, str(MODULE / "dispatcher"), str(tmp_path)],
            env=env,
            stdout=writer,
            stderr=log,
        )
        writer.close()
        replies = []
        client = None
        try:
            wait_until(lambda: (tmp_path / "port").exists(), proc)
            port = int((tmp_path / "port").read_text())
            if accept is None:
                assert request(port, "/run", b'{"wait":false}')[0] == 202
            else:

                def call():
                    try:
                        replies.append(request(port, "/run", b"{}", {"Accept": accept}))
                    except (http.client.HTTPException, OSError) as exc:
                        replies.append(exc)

                client = threading.Thread(target=call)
                client.start()
            wait_until(lambda: (tmp_path / "rpc.entered").exists(), proc)
            reader.close()  # real EPIPE on the next stdout write; stderr stays readable
            started = time.monotonic()
            proc.send_signal(signal.SIGTERM)
            # Written only after the coordinator has passed its diagnostic and counted
            # the real active slot. The unfixed implementation exits before this event.
            wait_until(lambda: (tmp_path / "drain.observed").exists(), proc)
            assert proc.poll() is None
            if finish_task:
                (tmp_path / "rpc.release").touch()
            assert proc.wait(timeout=4) == (0 if finish_task else 1)
            if client is not None:
                client.join(4)
                assert not client.is_alive()
                if finish_task:
                    assert isinstance(replies[0], tuple), replies
                    assert replies[0][0] == 200
                    assert (
                        b"hello" in replies[0][1]
                        if accept == "multipart/form-data"
                        else json.loads(replies[0][1])["result"]["report"] == "ok"
                    )
                else:
                    assert isinstance(replies[0], (http.client.HTTPException, OSError))
            if finish_task:
                assert (tmp_path / "claim.deleted").exists()
            else:
                assert time.monotonic() - started >= 1.4
                assert "drain deadline exceeded" in (tmp_path / "stderr").read_text()
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=3)
            if client is not None:
                client.join(4)


@pytest.mark.parametrize("sync", [False, True])
def test_full_open_stdout_cannot_force_an_idle_or_completed_task_to_hard_exit(tmp_path, sync):
    read_fd, write_fd = os.pipe()
    env = {**os.environ, "PORT": "0", "DRAIN_TIMEOUT_SECONDS": "2", "DRAIN_SETTLE_SECONDS": ".1"}
    with os.fdopen(read_fd, "rb") as reader, os.fdopen(write_fd, "wb") as writer, (tmp_path / "err").open("w+") as log:
        proc = subprocess.Popen(
            [sys.executable, "-u", "-c", BOOTSTRAP, str(MODULE / "dispatcher"), str(tmp_path)],
            env=env,
            stdout=writer,
            stderr=log,
        )
        worker = None
        replies = []
        try:
            wait_until(lambda: (tmp_path / "port").exists(), proc)
            port = int((tmp_path / "port").read_text())
            if sync:
                worker = threading.Thread(target=lambda: replies.append(request(port, "/run", b"{}")))
                worker.start()
                wait_until(lambda: (tmp_path / "rpc.entered").exists(), proc)
            else:
                wait_until(lambda: request(port, "/readyz")[0] == 200, proc)
            os.set_blocking(writer.fileno(), False)
            try:
                while True:
                    os.write(writer.fileno(), b"x" * 4096)
            except BlockingIOError:
                pass
            finally:
                os.set_blocking(writer.fileno(), True)
            proc.send_signal(signal.SIGTERM)
            if sync:
                (tmp_path / "rpc.release").touch()
                worker.join(3)
                assert not worker.is_alive()
                assert replies[0][0] == 200
            assert proc.wait(timeout=3) == 0
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=3)
            reader.close()  # release any blocked diagnostic writer in failure cleanup
            if worker:
                worker.join(3)


def test_real_startup_sigterm_never_starts_serving(tmp_path):
    bootstrap = BOOTSTRAP.replace(
        "http_api.manifests = lambda: {}",
        'def manifests():\n    gate("startup")\n    return {}\nhttp_api.manifests = manifests',
    ).replace(
        "return httpd\nhttp_api.HTTPServerV6",
        'original_serve = httpd.serve_forever\n    def serve(**kwargs):\n        (root / "served").touch()\n        original_serve(**kwargs)\n    httpd.serve_forever = serve\n    return httpd\nhttp_api.HTTPServerV6',
    )
    with (tmp_path / "log").open("w+") as log:
        proc = subprocess.Popen(
            [sys.executable, "-u", "-c", bootstrap, str(MODULE / "dispatcher"), str(tmp_path)],
            env={**os.environ, "PORT": "0", "DRAIN_TIMEOUT_SECONDS": "1", "DRAIN_SETTLE_SECONDS": ".1"},
            stdout=log,
            stderr=log,
        )
        try:
            wait_until(lambda: (tmp_path / "startup.entered").exists(), proc)
            proc.send_signal(signal.SIGTERM)
            (tmp_path / "startup.release").touch()
            assert proc.wait(timeout=3) == 0
            assert not (tmp_path / "served").exists()
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=3)


def test_expired_result_is_pruned_on_status_without_another_admission(monkeypatch):
    tid = tasks.start_task("owner")
    tasks._finish(tid, {"result": {}}, hold=True)
    monkeypatch.setattr(tasks, "RESULT_RETENTION_S", -1)
    assert tasks.status(tid, "owner") is not None  # still owned by its response
    tasks.release(tid)
    assert tasks.status(tid, "owner") is None
    assert tid not in tasks._TASKS


@pytest.mark.parametrize("stage", ["manifest", "bind"])
def test_startup_sigterm_deadline_covers_a_never_released_startup_gate(tmp_path, stage):
    if stage == "manifest":
        bootstrap = BOOTSTRAP.replace(
            "http_api.manifests = lambda: {}",
            'def manifests():\n    gate("blocked-startup")\n    return {}\nhttp_api.manifests = manifests',
        )
    else:
        bootstrap = BOOTSTRAP.replace("def server(*args):", 'def server(*args):\n    gate("blocked-startup")')
    with (tmp_path / "log").open("w+") as log:
        proc = subprocess.Popen(
            [sys.executable, "-u", "-c", bootstrap, str(MODULE / "dispatcher"), str(tmp_path)],
            env={**os.environ, "PORT": "0", "DRAIN_TIMEOUT_SECONDS": ".5", "DRAIN_SETTLE_SECONDS": ".1"},
            stdout=log,
            stderr=log,
        )
        try:
            wait_until(lambda: (tmp_path / "blocked-startup.entered").exists(), proc)
            proc.send_signal(signal.SIGTERM)
            assert proc.wait(timeout=3) == 1
            assert "drain deadline exceeded" in (tmp_path / "log").read_text()
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=3)


@pytest.mark.parametrize("during_drain", [False, True])
def test_full_audit_pipe_refuses_before_worker_and_releases_all_slots(tmp_path, during_drain):
    read_fd, write_fd = os.pipe()
    with os.fdopen(read_fd, "rb") as reader, os.fdopen(write_fd, "wb") as writer, (tmp_path / "log").open("w+") as log:
        bootstrap = BOOTSTRAP
        if during_drain:
            bootstrap = bootstrap.replace(
                "root = Path(sys.argv[2])",
                "\n".join(
                    [
                        "root = Path(sys.argv[2])",
                        "original_audit_write = http_api.diagnostics._audit.write",
                        "def observed_audit_write(data):",
                        '    (root / "audit.entered").touch()',
                        "    return original_audit_write(data)",
                        "http_api.diagnostics._audit.write = observed_audit_write",
                        "http_api.diagnostics.audit = lambda message, **kw: http_api.diagnostics._audit.record(message, timeout=30, **kw)",
                    ]
                ),
            )
        proc = subprocess.Popen(
            [sys.executable, "-u", "-c", bootstrap, str(MODULE / "dispatcher"), str(tmp_path)],
            env={**os.environ, "PORT": "0", "DRAIN_TIMEOUT_SECONDS": "3", "DRAIN_SETTLE_SECONDS": ".1"},
            stdout=writer,
            stderr=log,
        )
        try:
            wait_until(lambda: (tmp_path / "port").exists(), proc)
            port = int((tmp_path / "port").read_text())
            wait_until(lambda: request(port, "/readyz")[0] == 200, proc)
            os.set_blocking(writer.fileno(), False)
            try:
                while True:
                    os.write(writer.fileno(), b"x" * 4096)
            except BlockingIOError:
                pass
            finally:
                os.set_blocking(writer.fileno(), True)
            if during_drain:
                responses = []
                requester = threading.Thread(
                    target=lambda: responses.append(request(port, "/run", b'{"wait":false}')), daemon=True
                )
                requester.start()
                wait_until(lambda: (tmp_path / "audit.entered").exists(), proc)
                proc.send_signal(signal.SIGTERM)
                requester.join(3)
                assert not requester.is_alive()
                assert responses[0][0] == 503
                assert json.loads(responses[0][1])["code"] == "dispatcher_draining"
            else:
                assert request(port, "/run", b'{"wait":false}')[0] == 503
            assert not (tmp_path / "rpc.entered").exists()
            if not during_drain:
                wait_until(lambda: json.loads(request(port, "/healthz")[1])["in_flight"] == 0, proc)
                proc.send_signal(signal.SIGTERM)
            assert proc.wait(timeout=3) == 0
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=3)
            reader.close()


def test_a_starts_and_becomes_ready_without_any_capacity_configuration(process_factory, monkeypatch):
    # Production-style environment deliberately contains an unusable B path.
    # The real A entrypoint/readiness must neither import capacity nor read it.
    monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "127.0.0.1")
    monkeypatch.setenv("CAPACITY_BUDGET_FILE", "/nonexistent/pr-b-budget.json")
    monkeypatch.delenv("POD_UID", raising=False)
    proc, _, port = process_factory()
    assert request(port, "/readyz")[0] == 200
    assert request(port, "/healthz")[0] == 200
    proc.send_signal(signal.SIGTERM)
    assert proc.wait(timeout=3) == 0


def test_a_render_docker_and_startup_have_no_b_dependency():
    deployment = next(
        d
        for d in yaml.safe_load_all((MODULE / "kubernetes/base/dispatcher.yaml").read_text())
        if d and d["kind"] == "Deployment"
    )
    spec = deployment["spec"]["template"]["spec"]
    names = {e["name"] for e in spec["containers"][0]["env"]}
    volumes = {v["name"] for v in spec["volumes"]}
    assert all(m["name"] in volumes for m in spec["containers"][0]["volumeMounts"])
    assert all(m["mountPath"] != "/var/run/capacity" for m in spec["containers"][0]["volumeMounts"])
    assert not names.intersection({"POD_UID", "CAPACITY_BUDGET_FILE"})
    assert all(v.get("configMap", {}).get("name") != "dispatcher-budget" for v in spec["volumes"])
    for filename in ("__main__.py", "http_api.py", "tasks.py", "Dockerfile"):
        text = (MODULE / "dispatcher" / filename).read_text()
        assert "import capacity" not in text
        assert "capacity.py" not in text
    assert not (MODULE / "dispatcher/capacity.py").exists()
