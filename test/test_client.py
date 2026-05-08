#!/usr/bin/env python3
"""Verify clients/python/broker_client.py round-trips correctly through the broker."""

import os
import signal
import socket
import struct
import subprocess
import sys
import time

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(REPO, "clients", "python"))

from broker_client import (  # noqa: E402
    BrokerPublisher, BrokerShmTarget, BrokerSubscriber, BrokerTarget,
    BrokerUdpPublisher, DEFAULT_SHM_PATH, WsTarget, encode_frame, parse_target,
)

BROKER   = os.path.join(REPO, "src", "broker")
PUB_PORT = 11001
SUB_PORT = 11002
UDP_PORT = 11003


def parse_one(buf):
    if len(buf) < 4: return None, buf
    (total_len,) = struct.unpack("<I", buf[:4])
    if len(buf) < 4 + total_len: return None, buf
    body = buf[4:4 + total_len]
    version, topic_len = struct.unpack("<BH", body[:3])
    topic   = body[3:3 + topic_len]
    payload = body[3 + topic_len:]
    return (version, topic, payload), buf[4 + total_len:]


def collect(sock, want, timeout=1.0):
    sock.settimeout(timeout)
    deadline = time.monotonic() + timeout
    buf = b""; out = []
    while len(out) < want and time.monotonic() < deadline:
        try:
            chunk = sock.recv(4096)
        except socket.timeout:
            break
        if not chunk: break
        buf += chunk
        while True:
            f, buf = parse_one(buf)
            if f is None: break
            out.append(f)
    return out


def fail(msg):
    print(f"FAIL: {msg}", file=sys.stderr)
    sys.exit(1)


def test_parse_target():
    assert parse_target("ws://127.0.0.1:8889") == WsTarget("127.0.0.1", 8889)
    assert parse_target("ws://localhost") == WsTarget("localhost", 8889)
    assert parse_target("broker://127.0.0.1:11001/input.knobs") == \
        BrokerTarget("127.0.0.1", 11001, "input.knobs")
    assert parse_target("broker://host/foo.bar") == BrokerTarget("host", 11001, "foo.bar")

    # SHM target
    assert parse_target("broker-shm:///input.knobs") == \
        BrokerShmTarget(DEFAULT_SHM_PATH, "input.knobs")
    assert parse_target("broker-shm:///some.deep.topic") == \
        BrokerShmTarget(DEFAULT_SHM_PATH, "some.deep.topic")

    for bad in ("http://x", "broker://x", "broker:///topic", "x",
                "broker-shm://", "broker-shm:///",
                "broker-shm://host/topic"):
        try:
            parse_target(bad)
        except ValueError:
            continue
        fail(f"parse_target accepted bad URL: {bad!r}")
    print("PASS: parse_target")


def test_encode_frame():
    f = encode_frame(b"input.knobs", b"hi")
    # total_len = 1 + 2 + 11 + 2 = 16
    assert f == struct.pack("<IBH", 16, 1, 11) + b"input.knobs" + b"hi", f.hex()
    print("PASS: encode_frame")


def test_publisher_roundtrip():
    if not os.path.exists(BROKER):
        fail(f"broker binary not found at {BROKER}; run `make` first")

    proc = subprocess.Popen([BROKER], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        # wait for listen
        for _ in range(50):
            try:
                socket.create_connection(("127.0.0.1", PUB_PORT), timeout=0.1).close()
                break
            except OSError:
                time.sleep(0.02)
        else:
            fail("broker never came up")

        # subscriber
        sub = socket.create_connection(("127.0.0.1", SUB_PORT))
        sub.sendall(b"SUB input.knobs\n")
        # read OK\n
        ok = b""
        while b"\n" not in ok:
            ok += sub.recv(64)
        assert ok.startswith(b"OK\n"), ok
        time.sleep(0.05)

        # publisher via the client lib
        with BrokerPublisher("127.0.0.1", 11001, "input.knobs") as pub:
            pub.publish(b'{"x":1}')
            pub.publish('{"x":2}')                 # str payload should also work
            pub.publish(bytearray(b'{"x":3}'))     # bytearray too
            time.sleep(0.1)

        frames = collect(sub, want=3, timeout=1.5)
        sub.close()

        if len(frames) != 3:
            fail(f"expected 3 frames, got {len(frames)}: {frames}")
        for f in frames:
            v, t, _ = f
            assert v == 1
            assert t == b"input.knobs"
        payloads = [f[2] for f in frames]
        if payloads != [b'{"x":1}', b'{"x":2}', b'{"x":3}']:
            fail(f"payload mismatch: {payloads}")
        print("PASS: BrokerPublisher round-trip")
    finally:
        proc.send_signal(signal.SIGINT)
        try: proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            proc.kill(); proc.wait()


def test_subscriber_roundtrip():
    """Use BrokerPublisher and BrokerSubscriber together against a real broker."""
    if not os.path.exists(BROKER):
        fail(f"broker binary not found at {BROKER}; run `make` first")

    proc = subprocess.Popen([BROKER], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        for _ in range(50):
            try:
                socket.create_connection(("127.0.0.1", PUB_PORT), timeout=0.1).close()
                break
            except OSError:
                time.sleep(0.02)
        else:
            fail("broker never came up")

        # bad-input checks
        try:
            BrokerSubscriber("127.0.0.1", SUB_PORT, [])
            fail("empty topic list should be rejected")
        except ValueError:
            pass
        try:
            BrokerSubscriber("127.0.0.1", SUB_PORT, ["bad topic with space"])
            fail("topic with space should be rejected")
        except ValueError:
            pass

        # subscribe to two topics, publish three frames, iterate, verify
        with BrokerSubscriber("127.0.0.1", SUB_PORT,
                              ["input.knobs", "input.spacemouse"]) as sub:
            time.sleep(0.05)
            with BrokerPublisher("127.0.0.1", PUB_PORT, "input.knobs") as pub_k:
                pub_k.publish(b'{"x":1}')
                pub_k.publish(b'{"x":2}')
            with BrokerPublisher("127.0.0.1", PUB_PORT, "input.spacemouse") as pub_m:
                pub_m.publish(b'{"y":3}')
            time.sleep(0.1)

            seen = []
            it = sub.frames()
            try:
                # Read three frames with a timeout so we don't hang on regression.
                for _ in range(3):
                    sub._sock.settimeout(2.0)  # type: ignore[attr-defined]
                    seen.append(next(it))
            except StopIteration:
                pass

        if len(seen) != 3:
            fail(f"expected 3 frames, got {len(seen)}: {seen}")
        if seen != [(b"input.knobs", b'{"x":1}'),
                    (b"input.knobs", b'{"x":2}'),
                    (b"input.spacemouse", b'{"y":3}')]:
            fail(f"frame contents/order wrong: {seen}")

        print("PASS: BrokerSubscriber round-trip")
    finally:
        proc.send_signal(signal.SIGINT)
        try: proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            proc.kill(); proc.wait()


def test_udp_to_tcp_fanout():
    """A UDP-published frame should be delivered to a TCP subscriber.

    This validates the cross-transport fan-out promise from PROTOCOL.md:
    a frame on any transport reaches subscribers on any other transport.
    """
    if not os.path.exists(BROKER):
        fail(f"broker binary not found at {BROKER}; run `make` first")

    proc = subprocess.Popen([BROKER], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        for _ in range(50):
            try:
                socket.create_connection(("127.0.0.1", PUB_PORT), timeout=0.1).close()
                break
            except OSError:
                time.sleep(0.02)
        else:
            fail("broker never came up")

        with BrokerSubscriber("127.0.0.1", SUB_PORT, ["input.knobs"]) as sub:
            time.sleep(0.05)
            with BrokerUdpPublisher("127.0.0.1", UDP_PORT, "input.knobs") as pub:
                pub.publish(b'{"udp":1}')
                pub.publish(b'{"udp":2}')
                pub.publish(b'{"udp":3}')
            time.sleep(0.1)

            seen = []
            sub._sock.settimeout(2.0)  # type: ignore[attr-defined]
            try:
                it = sub.frames()
                for _ in range(3):
                    seen.append(next(it))
            except (StopIteration, socket.timeout):
                pass

        if len(seen) != 3:
            fail(f"UDP→TCP expected 3 frames, got {len(seen)}: {seen}")
        if seen != [(b"input.knobs", b'{"udp":1}'),
                    (b"input.knobs", b'{"udp":2}'),
                    (b"input.knobs", b'{"udp":3}')]:
            fail(f"UDP→TCP fan-out wrong: {seen}")
        print("PASS: UDP publish → TCP subscribe (cross-transport fan-out)")
    finally:
        proc.send_signal(signal.SIGINT)
        try: proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            proc.kill(); proc.wait()


def main():
    test_parse_target()
    test_encode_frame()
    test_publisher_roundtrip()
    test_subscriber_roundtrip()
    test_udp_to_tcp_fanout()
    print("All client tests passed.")


if __name__ == "__main__":
    main()
