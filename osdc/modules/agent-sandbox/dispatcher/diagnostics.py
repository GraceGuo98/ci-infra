"""Bounded best-effort diagnostics, separate from bounded admission auditing.

A stalled log collector can block one daemon writer, never HTTP or the coordinator.
Raw writes avoid holding Python's buffered stdout lock during interpreter shutdown.
The queue and each line have fixed bounds; saturation drops diagnostics. Do not use
this channel for the pre-execution audit, which requires its own bounded acknowledgement.
"""

from __future__ import annotations

import os
import queue
import threading
import time
from contextlib import suppress

MAX_LINE_BYTES = 4096


class Publisher:
    def __init__(self, write=None, capacity=64):
        self.pending = queue.Queue(maxsize=capacity)
        self.write = write or (lambda data: os.write(2, data))
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def emit(self, message: str) -> None:
        data = message.encode(errors="replace")[: MAX_LINE_BYTES - 1] + b"\n"
        with suppress(queue.Full):
            self.pending.put_nowait(data)

    def _run(self) -> None:
        while True:
            data = self.pending.get()
            try:
                while data:
                    written = self.write(data)
                    if written <= 0:
                        break
                    data = data[written:]
            except OSError:
                pass
            finally:
                self.pending.task_done()


# Fail before admitting any work if the logging thread cannot be started.
_publisher = Publisher()
emit = _publisher.emit


class Audit:
    """Serialize complete audit records on stdout; callers wait for a bounded ack.

    A failed/timed-out ack prevents task execution. One blocked daemon can retain
    one record; the fixed queue bounds memory and rejects further submissions.
    Diagnostics use stderr and cannot interleave with these records.

    A write already in progress can finish after a timeout or cancellation. Records
    must describe authorization checks, not execution or admission commitments:
    even a successful acknowledgement only permits the caller to attempt execution.
    """

    def __init__(self, write=None):
        self.pending = queue.Queue(maxsize=16)
        self.write = write or (lambda data: os.write(1, data))
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def record(self, message: str, timeout=2.0, cancelled=None) -> bool:
        data = message.encode(errors="replace") + b"\n"
        if len(data) > 256 * 1024:
            return False
        ack, outcome = threading.Event(), []
        try:
            self.pending.put_nowait((data, ack, outcome))
        except queue.Full:
            return False
        deadline = time.monotonic() + timeout
        while not ack.wait(min(0.05, max(0, deadline - time.monotonic()))):
            if (cancelled is not None and cancelled()) or time.monotonic() >= deadline:
                return False
        return bool(outcome and outcome[0])

    def _run(self):
        while True:
            data, ack, outcome = self.pending.get()
            try:
                while data:
                    n = self.write(data)
                    if n <= 0:
                        raise OSError("audit write made no progress")
                    data = data[n:]
                outcome.append(True)
            except OSError:
                outcome.append(False)
            finally:
                ack.set()
                self.pending.task_done()


_audit = Audit()
audit = _audit.record
