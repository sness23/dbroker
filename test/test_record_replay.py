#!/usr/bin/env python3
"""End-to-end test for broker-record + broker-replay.

  1. Start broker.
  2. Spawn broker-record in a subprocess subscribing to two topics, writing
     to a temp file. Give it a duration so it self-terminates.
  3. Publish a fixed series of frames via BrokerPublisher.
  4. Wait for record to finish.
  5. Sanity-check the file: parse the header + each entry, assert payload
     bytes match what we sent.
  6. Spawn broker-replay against a different broker run, with a fresh
     BrokerSubscriber listening; assert the subscriber receives the same
     payloads in the same order.

Exit 0 = pass, non-zero = fail.
"""

import os
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(REPO, "clients", "python"))

from broker_client import BrokerPublisher, BrokerSubscriber  # noqa: E402

BROKER          = os.path.join(REPO, "src", "broker")
BROKER_RECORD   = os.path.join(REPO, "tools", "broker-record")
BROKER_REPLAY   = os.path.join(REPO, "tools", "broker-replay")
PUB_PORT        = 11001
SUB_PORT        = 11002

MAGIC           = 0xCAFEFEED
HEADER_FMT      = "<IIQ"
HEADER_LEN      = struct.calcsize(HEADER_FMT)
ENTRY_FMT       = "<QI"
ENTRY_HDR_LEN   = struct.calcsize(ENTRY_FMT)


def fail(msg, *procs):
    print(f"FAIL: {msg}", file=sys.stderr)
    for p in procs:
        if p is None: continue
        try:
            p.send_signal(signal.SIGINT); p.wait(timeout=1)
        except Exception:
            try: p.kill()
            except Exception: pass
        if hasattr(p, "stderr") and p.stderr is not None:
            try:
                err = p.stderr.read().decode(errors="replace")
            except Exception:
                err = ""
            if err:
                sys.stderr.write(f"=== {p.args[0] if isinstance(p.args, list) else p.args} stderr ===\n")
                sys.stderr.write(err)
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


def parse_recording(path):
    """Parse a .brec file. Returns (header_dict, [(ts, frame_bytes), ...])."""
    with open(path, "rb") as f:
        hdr = f.read(HEADER_LEN)
        if len(hdr) != HEADER_LEN:
            raise RuntimeError("header too short")
        magic, ver, created = struct.unpack(HEADER_FMT, hdr)
        entries = []
        while True:
            ehdr = f.read(ENTRY_HDR_LEN)
            if not ehdr: break
            ts, flen = struct.unpack(ENTRY_FMT, ehdr)
            frame = f.read(flen)
            entries.append((ts, frame))
    return {"magic": magic, "version": ver, "created": created}, entries


def parse_v1_frame(frame):
    """Returns (topic_bytes, payload_bytes) from a v1 wire frame."""
    (total_len,) = struct.unpack_from("<I", frame, 0)
    body = frame[4:4 + total_len]
    version, topic_len = struct.unpack_from("<BH", body, 0)
    return body[3:3 + topic_len], body[3 + topic_len:]


def main():
    for f in (BROKER, BROKER_RECORD, BROKER_REPLAY):
        if not os.path.exists(f):
            fail(f"missing executable: {f}")

    tmpdir = tempfile.mkdtemp(prefix="broker-test-")
    rec_path = os.path.join(tmpdir, "session.brec")

    # ---------- Phase 1: record ----------

    broker1 = subprocess.Popen([BROKER],
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if not wait_for_listen(PUB_PORT):
        fail("broker (record phase) never came up", broker1)

    rec = subprocess.Popen(
        [BROKER_RECORD, rec_path,
         "--topic", "input.knobs", "--topic", "input.spacemouse",
         "--duration", "2", "--quiet"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    # Give the recorder time to subscribe.
    time.sleep(0.4)

    expected = [
        ("input.knobs",      b'{"type":"motion","x":1}'),
        ("input.spacemouse", b'{"type":"motion","rx":7}'),
        ("input.knobs",      b'{"type":"clipfog","param":"exposure","value":64}'),
        ("input.knobs",      b'{"type":"motion","x":42}'),
        ("input.spacemouse", b'{"type":"button","bnum":0,"press":true}'),
    ]

    # Publish them with small gaps so the recorder gets distinct timestamps.
    pub_k = BrokerPublisher("127.0.0.1", PUB_PORT, "input.knobs"); pub_k.connect()
    pub_m = BrokerPublisher("127.0.0.1", PUB_PORT, "input.spacemouse"); pub_m.connect()
    for topic, payload in expected:
        if topic == "input.knobs":      pub_k.publish(payload)
        else:                           pub_m.publish(payload)
        time.sleep(0.02)
    pub_k.close(); pub_m.close()

    # Wait for the recorder to hit its --duration deadline.
    rec.wait(timeout=4)
    if rec.returncode != 0:
        fail(f"broker-record exit code {rec.returncode}", broker1, rec)

    broker1.send_signal(signal.SIGINT); broker1.wait(timeout=2)

    # ---------- Phase 2: validate the file ----------

    header, entries = parse_recording(rec_path)
    if header["magic"] != MAGIC:
        fail(f"bad magic 0x{header['magic']:08x}")
    if len(entries) != len(expected):
        fail(f"expected {len(expected)} entries in file, got {len(entries)}")

    file_pairs = [parse_v1_frame(f) for (_ts, f) in entries]
    expected_pairs = [(t.encode(), p) for (t, p) in expected]
    if file_pairs != expected_pairs:
        fail(f"file payloads mismatch.\n  got      {file_pairs}\n  expected {expected_pairs}")
    # Timestamps should be monotonically non-decreasing
    for i in range(1, len(entries)):
        if entries[i][0] < entries[i-1][0]:
            fail(f"timestamps not monotonic at index {i}: "
                 f"{entries[i-1][0]} -> {entries[i][0]}")
    print(f"PASS: recorded {len(entries)} frames; payloads + timestamps OK")

    # ---------- Phase 3: replay against a fresh broker ----------

    broker2 = subprocess.Popen([BROKER],
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if not wait_for_listen(PUB_PORT):
        fail("broker (replay phase) never came up", broker2)

    sub = BrokerSubscriber("127.0.0.1", SUB_PORT,
                           ["input.knobs", "input.spacemouse"])
    sub.connect()
    time.sleep(0.05)

    # Use --once-fast so the test isn't waiting on real timestamp deltas.
    rep = subprocess.Popen([BROKER_REPLAY, rec_path, "--once-fast", "--quiet"],
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    rep.wait(timeout=4)
    if rep.returncode != 0:
        fail(f"broker-replay exit code {rep.returncode}", broker2, rep)

    received = []
    sub._sock.settimeout(2.0)  # type: ignore[attr-defined]
    try:
        it = sub.frames()
        for _ in range(len(expected)):
            received.append(next(it))
    except (StopIteration, socket.timeout, TimeoutError):
        pass
    sub.close()

    if received != expected_pairs:
        fail(f"replay subscriber got\n  {received}\n  expected\n  {expected_pairs}",
             broker2)

    broker2.send_signal(signal.SIGINT); broker2.wait(timeout=2)

    print(f"PASS: replayed {len(expected)} frames; subscriber received them in order")
    # Cleanup the temp dir
    try: os.unlink(rec_path)
    except OSError: pass
    try: os.rmdir(tmpdir)
    except OSError: pass


if __name__ == "__main__":
    main()
