"""Logging backpressure has fixed memory and cannot hold business threads."""

import threading

import diagnostics


def test_bounded_queue_and_line_under_a_blocked_sink():
    entered, release = threading.Event(), threading.Event()
    lines = []

    def write(data):
        entered.set()
        assert release.wait(3)
        lines.append(data)
        return len(data)

    publisher = diagnostics.Publisher(write, capacity=2)
    publisher.emit("first")
    assert entered.wait(2)
    for _ in range(100):
        publisher.emit("x" * 10000)
    assert publisher.pending.qsize() == 2
    release.set()
    publisher.pending.join()
    assert len(lines) == 3
    assert all(len(line) <= diagnostics.MAX_LINE_BYTES and line.endswith(b"\n") for line in lines)


def test_raw_partial_writes_and_sink_failures_do_not_kill_writer():
    writes = []

    def write(data):
        writes.append(data)
        if len(writes) == 1:
            raise OSError("closed")
        if len(writes) == 2:
            return 1
        return 0

    publisher = diagnostics.Publisher(write)
    publisher.emit("a")
    publisher.emit("abc")
    publisher.pending.join()
    assert writes == [b"a\n", b"abc\n", b"bc\n"]
    assert publisher.thread.is_alive()


def test_audit_timeout_cancel_failure_and_record_serialization():
    entered, release = threading.Event(), threading.Event()
    writes = []

    def write(data):
        entered.set()
        assert release.wait(3)
        writes.append(data)
        return min(2, len(data))

    audit = diagnostics.Audit(write)
    assert audit.record("blocked", timeout=0.01) is False
    assert entered.is_set()
    assert audit.record("cancelled", cancelled=lambda: True) is False
    assert audit.record("x" * (256 * 1024)) is False
    for _ in range(18):
        audit.record("queued", timeout=0)
    assert audit.pending.qsize() == 16
    release.set()
    audit.pending.join()
    assert writes
    assert audit.record("ok", timeout=1)


def test_audit_failed_or_zero_progress_write_rejects_execution():
    def fail(_):
        raise OSError("closed")

    for write in (fail, lambda _: 0):
        assert diagnostics.Audit(write).record("required") is False
