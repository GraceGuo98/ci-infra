#!/usr/bin/env python3
"""Sandbox dispatcher: one sandbox pod per request, so tasks run in parallel.

This is the trusted side of the sandbox and the only thing callers address
(`sandbox-agent.ai-sandbox.svc:8080`, reachable from arc-runners like buildkitd). It
never clones, never prompts a model and holds no AWS identity — it turns a request into
an agent-sandbox SandboxClaim (a pod running the task image under gVisor), runs the task
in that pod through its sandboxd, and returns what the task printed.

Why a pod per request rather than a pool of shared workers: parallelism comes from
Karpenter (a pending task pod adds an ai-sandbox node) instead of from replica count
plus a connection-aware load balancer, and each task gets a fresh pod, which is the
isolation reset a shared worker cannot give. The bound on all of it is
local task/response ownership plus the shared namespace reservation budget. /run
authenticates capability grants before reserving quota; unavailable accounting fails closed.

The process is split by boundary, one file each, imports running strictly downward:

    __main__  -> http_api -> tasks -> kube, sandboxd

    kube      the Kubernetes API: the SandboxClaim per task
    sandboxd  the one call into a task pod's sandboxd that runs the task
    tasks     the task table and the claim -> run -> delete loop
    http_api  parse, bound, dispatch, answer
    __main__  process signals, the HTTP serving thread and bounded drain
"""

from __future__ import annotations

import math
import os
import signal
import threading
import time

import capacity
import diagnostics
import http_api
import kube
import tasks

PORT = int(os.environ.get("PORT", "8080"))
POLL_S = 0.05


def _timeouts() -> tuple[float, float]:
    """The settle interval is inside, rather than added to, the overall drain budget."""
    timeout = float(os.environ.get("DRAIN_TIMEOUT_SECONDS", "2280"))
    settle = float(os.environ.get("DRAIN_SETTLE_SECONDS", "30"))
    if not math.isfinite(timeout) or not math.isfinite(settle) or not 0 <= settle < timeout <= threading.TIMEOUT_MAX:
        raise ValueError("require finite 0 <= DRAIN_SETTLE_SECONDS < DRAIN_TIMEOUT_SECONDS <= threading.TIMEOUT_MAX")
    return timeout, settle


def _force_exit(remaining: int | None) -> None:
    """Last resort: even a stuck business lock or server shutdown must be bounded.

    Do not take _TASKS_LOCK here. No interpreter cleanup, claim deletion or thread join
    can be guaranteed at this point. stderr is made nonblocking so logging cannot turn
    the watchdog into another unbounded wait. The count is the last observed snapshot.
    """
    try:
        os.set_blocking(2, False)
        os.write(
            2, f"[sandbox-dispatcher] drain deadline exceeded; last observed slots={remaining}; exiting\n".encode()
        )
    except OSError:
        pass
    os._exit(1)


def _diagnostic(message: str) -> None:
    """Diagnostic backpressure must not stall drain or HTTP result delivery."""
    diagnostics.emit(message)


class _Watchdog:
    """Start before serving, arm once outside the signal handler, cancel on close."""

    def __init__(self):
        self.deadline = None
        self.remaining = None
        self._arm_lock = threading.Lock()
        self.requested = None
        self.timeout = None
        self._armed = threading.Event()
        self._finished = threading.Event()
        self._thread = threading.Thread(target=self._watch, daemon=True)
        self._thread.start()

    def arm(self, deadline: float) -> None:
        with self._arm_lock:
            if self.deadline is None:
                self.deadline = deadline
                self._armed.set()

    def _watch(self) -> None:
        while not self._armed.wait(POLL_S):
            if self.requested is not None and self.requested():
                self.arm(time.monotonic() + self.timeout)
        if self.deadline is not None and not self._finished.wait(max(0, self.deadline - time.monotonic())):
            _force_exit(self.remaining)

    def close(self) -> None:
        self._finished.set()
        self._armed.set()  # startup failed before arm(): wake the standby thread too


def _serve(server, requested, timeout: float, settle: float, watchdog=None) -> None:
    """Serve until notified, then drain running AND held slots under one deadline.

    shutdown() must run outside serve_forever's thread. Request and task threads are
    daemons; only the task table decides whether admitted work has actually drained.
    A separate watchdog stays armed through shutdown/server_close, including waits on
    locks. Repeated notifications never create another deadline.
    """
    try:
        watchdog = watchdog or _Watchdog()
    except Exception:
        server.server_close()
        raise  # fail before serving or admitting any task
    completed = False
    try:
        _coordinate(server, requested, timeout, settle, watchdog)
        completed = True
    finally:
        try:
            server.server_close()
            if watchdog.deadline is not None and time.monotonic() >= watchdog.deadline:
                _force_exit(watchdog.remaining)
            if completed:
                _diagnostic("[sandbox-dispatcher] drain complete")
        finally:
            watchdog.close()


def _coordinate(server, requested, timeout: float, settle: float, watchdog: _Watchdog) -> None:
    serving = None
    # A stop already recorded during startup must close admission without opening
    # the serving loop. Still drain any ownership established before this entry.
    if not requested():
        serving = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": POLL_S}, daemon=True)
        serving.start()
        while not requested():
            if not serving.is_alive():
                raise RuntimeError("HTTP serving thread stopped unexpectedly")
            time.sleep(POLL_S)

    watchdog.arm(time.monotonic() + timeout)
    deadline = watchdog.deadline
    started = deadline - timeout
    tasks.begin_draining()
    _diagnostic(f"[sandbox-dispatcher] draining; deadline in {timeout:g}s")
    while True:
        # Admission is now closed atomically. Once zero is observed it cannot
        # rise again; retained results need not be rescanned during settle.
        if watchdog.remaining != 0:
            watchdog.remaining = tasks.slots_in_use()
        now = time.monotonic()
        if now >= deadline:
            _force_exit(watchdog.remaining)
        if watchdog.remaining == 0 and now - started >= settle:
            break
        time.sleep(min(POLL_S, deadline - now))
    if serving is not None:
        server.shutdown()
        serving.join(max(0, deadline - time.monotonic()))
    # The watchdog still covers the close/join path, including a late deadline race.
    if time.monotonic() >= deadline:
        _force_exit(watchdog.remaining)


def main() -> None:
    timeout, settle = _timeouts()
    stopping = False

    def request_stop(_signum, _frame) -> None:
        # Python executes signal handlers on the main thread. Assignment alone avoids
        # taking an Event's internal lock (or any business lock) from a signal handler.
        nonlocal stopping
        stopping = True

    watchdog = _Watchdog()
    watchdog.requested = lambda: stopping
    watchdog.timeout = timeout
    previous = signal.signal(signal.SIGTERM, request_stop)
    try:
        budget = capacity.budget_from_file()
        if budget is not None and not capacity.OWNER_UID:
            raise ValueError("shared capacity requires a dispatcher Pod UID")
        loaded = http_api.manifests()
        server = http_api.HTTPServerV6(("::", PORT), http_api.Handler)
        _diagnostic(
            f"[sandbox-dispatcher] listening on [::]:{server.server_port}, namespace={kube.NAMESPACE}, manifests={sorted(loaded)}"
        )
        _serve(server, lambda: stopping, timeout, settle, watchdog)
    finally:
        watchdog.close()
        signal.signal(signal.SIGTERM, previous)


if __name__ == "__main__":
    main()
