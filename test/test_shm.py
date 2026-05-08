#!/usr/bin/env python3
"""SHM transport end-to-end test.

Exercises both SHM directions through the broker:
  1. SHM publisher -> broker -> TCP subscriber  (PUB ring path)
  2. TCP publisher -> broker -> SHM subscriber  (SUB ring path + cross-transport fan-out)

Exit 0 = pass, non-zero = fail.
"""

import os
import signal
import socket
import subprocess
import sys
import time

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(REPO, "clients", "python"))

from broker_client import (  # noqa: E402
    BrokerPublisher, BrokerShmPublisher, BrokerShmSubscriber, BrokerSubscriber,
)

BROKER   = os.path.join(REPO, "src", "broker")
PUB_PORT = 11001
SUB_PORT = 11002


def fail(msg, proc=None):
    print(f"FAIL: {msg}", file=sys.stderr)
    if proc is not None:
        try:
            proc.send_signal(signal.SIGINT)
            proc.wait(timeout=1)
        except Exception:
            try: proc.kill()
            except Exception: pass
        sys.stderr.write("=== broker stderr ===\n")
        sys.stderr.write(proc.stderr.read().decode(errors="replace"))
    sys.exit(1)


def wait_for_listen(port, timeout=2.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=0.1)
            s.close()
            return True
        except OSError:
            time.sleep(0.02)
    return False


def wait_for_unix(path, timeout=2.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if os.path.exists(path):
            return True
        time.sleep(0.02)
    return False


def main():
    if not os.path.exists(BROKER):
        fail(f"broker binary not found at {BROKER}; run `make` first")

    proc = subprocess.Popen([BROKER],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        if not wait_for_listen(PUB_PORT):
            fail("broker tcp never came up", proc)
        if not wait_for_unix("/tmp/broker.sock"):
            fail("broker shm socket never appeared", proc)

        # ---- Test 1: SHM publisher -> TCP subscriber ----
        with BrokerSubscriber("127.0.0.1", SUB_PORT, ["input.knobs"]) as sub_tcp:
            time.sleep(0.05)
            with BrokerShmPublisher("input.knobs") as pub_shm:
                pub_shm.publish(b'{"shm":1}')
                pub_shm.publish(b'{"shm":2}')
                pub_shm.publish(b'{"shm":3}')
            time.sleep(0.1)

            seen = []
            sub_tcp._sock.settimeout(2.0)  # type: ignore[attr-defined]
            try:
                it = sub_tcp.frames()
                for _ in range(3):
                    seen.append(next(it))
            except (StopIteration, socket.timeout):
                pass

        if seen != [(b"input.knobs", b'{"shm":1}'),
                    (b"input.knobs", b'{"shm":2}'),
                    (b"input.knobs", b'{"shm":3}')]:
            fail(f"SHM->TCP got {seen}", proc)
        print("PASS: SHM publish -> TCP subscribe")

        # ---- Test 2: TCP publisher -> SHM subscriber ----
        with BrokerShmSubscriber(["input.spacemouse"]) as sub_shm:
            time.sleep(0.05)
            with BrokerPublisher("127.0.0.1", PUB_PORT, "input.spacemouse") as pub_tcp:
                pub_tcp.publish(b'{"tcp":1}')
                pub_tcp.publish(b'{"tcp":2}')
                pub_tcp.publish(b'{"tcp":3}')
            time.sleep(0.2)

            seen = []
            try:
                for f in sub_shm.frames(timeout=2.0):
                    seen.append(f)
                    if len(seen) >= 3:
                        break
            except StopIteration:
                pass

        if seen != [(b"input.spacemouse", b'{"tcp":1}'),
                    (b"input.spacemouse", b'{"tcp":2}'),
                    (b"input.spacemouse", b'{"tcp":3}')]:
            fail(f"TCP->SHM got {seen}", proc)
        print("PASS: TCP publish -> SHM subscribe (cross-transport fan-out)")

        # ---- Test 3: SHM publisher -> SHM subscriber (different topic) ----
        # Both endpoints on SHM, broker mediates.
        with BrokerShmSubscriber(["input.knobs"]) as sub_shm:
            time.sleep(0.05)
            with BrokerShmPublisher("input.knobs") as pub_shm:
                pub_shm.publish(b'{"shm2shm":1}')
                pub_shm.publish(b'{"shm2shm":2}')
            time.sleep(0.2)

            seen = []
            try:
                for f in sub_shm.frames(timeout=2.0):
                    seen.append(f)
                    if len(seen) >= 2:
                        break
            except StopIteration:
                pass

        if seen != [(b"input.knobs", b'{"shm2shm":1}'),
                    (b"input.knobs", b'{"shm2shm":2}')]:
            fail(f"SHM->SHM got {seen}", proc)
        print("PASS: SHM publish -> SHM subscribe")

    finally:
        proc.send_signal(signal.SIGINT)
        try: proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            proc.kill(); proc.wait()


if __name__ == "__main__":
    main()
