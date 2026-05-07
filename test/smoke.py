#!/usr/bin/env python3
"""Integration smoke test for the broker.

Spawns the broker, opens three subscribers (two single-topic, one multi-topic),
publishes a sequence of frames, asserts each subscriber received the expected
frames in the expected order. Exit 0 = pass, non-zero = fail.
"""

import os
import signal
import socket
import struct
import subprocess
import sys
import time

REPO     = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BROKER   = os.path.join(REPO, "src", "broker")
PUB_PORT = 11001
SUB_PORT = 11002


def encode(topic: bytes, payload: bytes, version: int = 1) -> bytes:
    if len(topic) > 65535:
        raise ValueError("topic too long")
    total_len = 1 + 2 + len(topic) + len(payload)
    return struct.pack("<IBH", total_len, version, len(topic)) + topic + payload


def parse_one(buf: bytes):
    """Parse one frame from the head of buf. Returns (frame, remaining) or (None, buf)."""
    if len(buf) < 4:
        return None, buf
    (total_len,) = struct.unpack("<I", buf[:4])
    if len(buf) < 4 + total_len:
        return None, buf
    body = buf[4:4 + total_len]
    version, topic_len = struct.unpack("<BH", body[:3])
    topic   = body[3:3 + topic_len]
    payload = body[3 + topic_len:]
    return (version, topic, payload), buf[4 + total_len:]


def subscribe(topics):
    s = socket.create_connection(("127.0.0.1", SUB_PORT))
    line = ("SUB " + " ".join(topics) + "\n").encode()
    s.sendall(line)
    s.settimeout(2.0)
    buf = b""
    while b"\n" not in buf:
        chunk = s.recv(64)
        if not chunk:
            raise RuntimeError("broker closed during handshake")
        buf += chunk
    nl = buf.index(b"\n")
    line = buf[:nl]
    if not line.startswith(b"OK"):
        raise RuntimeError(f"broker handshake error: {line!r}")
    leftover = buf[nl + 1:]
    s.settimeout(None)
    return s, leftover


def collect(sock, leftover, timeout=1.0, want=1):
    sock.settimeout(timeout)
    buf = leftover
    out = []
    deadline = time.monotonic() + timeout
    while len(out) < want:
        # parse anything already in buf
        while True:
            frame, buf = parse_one(buf)
            if frame is None:
                break
            out.append(frame)
            if len(out) >= want:
                break
        if len(out) >= want:
            break
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        sock.settimeout(remaining)
        try:
            chunk = sock.recv(8192)
        except socket.timeout:
            break
        if not chunk:
            break
        buf += chunk
    return out


def fail(msg, broker_proc=None):
    print(f"FAIL: {msg}", file=sys.stderr)
    if broker_proc is not None:
        try:
            broker_proc.send_signal(signal.SIGINT)
            broker_proc.wait(timeout=1)
        except Exception:
            broker_proc.kill()
        sys.stderr.write("=== broker stderr ===\n")
        sys.stderr.write(broker_proc.stderr.read().decode(errors="replace"))
    sys.exit(1)


def wait_for_listen(port, timeout=2.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=0.1)
            s.close()
            return True
        except (ConnectionRefusedError, socket.timeout, OSError):
            time.sleep(0.02)
    return False


def main():
    if not os.path.exists(BROKER):
        print(f"FAIL: broker binary not found at {BROKER}; run `make broker` first",
              file=sys.stderr)
        sys.exit(1)

    proc = subprocess.Popen([BROKER],
                            stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE)
    try:
        if not wait_for_listen(PUB_PORT) or not wait_for_listen(SUB_PORT):
            fail("broker never started listening", proc)

        # Three subscribers
        s_knobs, lo_k = subscribe(["input.knobs"])
        s_mouse, lo_m = subscribe(["input.spacemouse"])
        s_both,  lo_b = subscribe(["input.knobs", "input.spacemouse"])
        # Tiny pause so SUB lines are processed before we publish
        time.sleep(0.05)

        # Publish 3 frames on PUB
        p = socket.create_connection(("127.0.0.1", PUB_PORT))
        p.sendall(encode(b"input.knobs",       b'{"x":1}'))
        p.sendall(encode(b"input.spacemouse",  b'{"y":2}'))
        p.sendall(encode(b"input.knobs",       b'{"x":3}'))
        # Give the broker a moment to deliver before we close.
        time.sleep(0.1)
        p.close()

        knobs = collect(s_knobs, lo_k, want=2)
        mouse = collect(s_mouse, lo_m, want=1)
        both  = collect(s_both,  lo_b, want=3)

        # ---- assertions ----

        if len(knobs) != 2:
            fail(f"knobs subscriber expected 2 frames, got {len(knobs)}: {knobs}", proc)
        if [f[1] for f in knobs] != [b"input.knobs", b"input.knobs"]:
            fail(f"knobs subscriber got wrong topics: {[f[1] for f in knobs]}", proc)
        if [f[2] for f in knobs] != [b'{"x":1}', b'{"x":3}']:
            fail(f"knobs payloads wrong order/content: {[f[2] for f in knobs]}", proc)

        if len(mouse) != 1:
            fail(f"spacemouse subscriber expected 1 frame, got {len(mouse)}", proc)
        if mouse[0][1] != b"input.spacemouse" or mouse[0][2] != b'{"y":2}':
            fail(f"spacemouse subscriber got wrong frame: {mouse[0]}", proc)

        if len(both) != 3:
            fail(f"both subscriber expected 3 frames, got {len(both)}", proc)
        if [f[1] for f in both] != [b"input.knobs", b"input.spacemouse", b"input.knobs"]:
            fail(f"both subscriber wrong order: {[f[1] for f in both]}", proc)
        if [f[2] for f in both] != [b'{"x":1}', b'{"y":2}', b'{"x":3}']:
            fail(f"both subscriber payload mismatch: {[f[2] for f in both]}", proc)

        # All versions should be 1
        for tag, frames in (("knobs", knobs), ("mouse", mouse), ("both", both)):
            for f in frames:
                if f[0] != 1:
                    fail(f"{tag} got unexpected version {f[0]}", proc)

        print("PASS: 3 subscribers / 2 topics / 3 frames, ordering and routing correct")

        s_knobs.close(); s_mouse.close(); s_both.close()
    finally:
        proc.send_signal(signal.SIGINT)
        try:
            proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


if __name__ == "__main__":
    main()
