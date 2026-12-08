"""Bounded best-effort diagnostics, separate from synchronous admission auditing.

A stalled log collector can block one daemon writer, never HTTP or the coordinator.
Raw writes avoid holding Python's buffered stdout lock during interpreter shutdown.
The queue and each line have fixed bounds; saturation drops diagnostics. Do not use
this channel for the pre-execution audit, which intentionally remains synchronous.
"""

from __future__ import annotations

import os
import queue
import threading
from contextlib import suppress

MAX_LINE_BYTES = 4096


class Publisher:
    def __init__(self, write=None, capacity=64):
        self.pending = queue.Queue(maxsize=capacity)
        self.write = write or (lambda data: os.write(1, data))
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
