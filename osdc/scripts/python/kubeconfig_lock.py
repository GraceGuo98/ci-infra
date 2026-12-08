"""Hold an inode lock through the entire AWS command; never steal or unlink it."""

import fcntl
import os
import signal
import subprocess
import sys
import time
from pathlib import Path


def run(args, *, timeout=90, clock=time.monotonic, sleep=time.sleep):
    target = os.environ.get("KUBECONFIG") if os.environ.get("OSDC_DEPLOY_KUBECONFIG_CLUSTER") else None
    path = Path(target + ".lock" if target else "/tmp/osdc-kubeconfig.lockfile")
    with path.open("a") as lock:
        end = clock() + timeout
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if clock() >= end:
                    raise TimeoutError("kubeconfig writer lock timed out") from None
                sleep(0.1)
        # The child inherits the locked descriptor too: killing this wrapper must
        # not free the lock while an AWS process is still writing the same file.
        child = subprocess.Popen(["aws", "eks", "update-kubeconfig", *args], pass_fds=(lock.fileno(),))
        previous = {}

        def forward(signum, _frame):
            child.send_signal(signum)

        try:
            for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
                previous[sig] = signal.signal(sig, forward)
            return child.wait()
        finally:
            for sig, handler in previous.items():
                signal.signal(sig, handler)


def main():
    try:
        return run(sys.argv[1:])
    except (OSError, TimeoutError) as exc:
        print(f"ERROR: kubeconfig update failed ({type(exc).__name__})", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
