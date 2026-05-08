#!/usr/bin/env python3
"""End-to-end test of the relay.

Pipeline under test:
    BrokerPublisher  ->  broker  ->  broker-relay  ->  fake WS server (records msgs)

Spins everything up in this test process / its threads and subprocesses,
verifies that text payloads round-trip from a publisher all the way through
the relay into the WS server.

Exit 0 = pass, non-zero = fail.
"""

import asyncio
import os
import signal
import socket
import subprocess
import sys
import threading
import time

REPO  = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(REPO, "clients", "python"))

from broker_client import BrokerPublisher  # noqa: E402

import websockets  # async WebSocket server; same lib zknobs already uses

BROKER     = os.path.join(REPO, "src", "broker")
RELAY      = os.path.join(REPO, "tools", "broker-relay")
PUB_PORT   = 11001
WS_PORT    = 18889  # not 8889 — avoid clashing with a real smol6 if it's running


def fail(msg, *procs):
    print(f"FAIL: {msg}", file=sys.stderr)
    for p in procs:
        if p is None:
            continue
        try:
            p.send_signal(signal.SIGINT)
            p.wait(timeout=1)
        except Exception:
            try: p.kill()
            except Exception: pass
        if p.stderr is not None:
            sys.stderr.write(f"=== {p.args[0]} stderr ===\n")
            sys.stderr.write(p.stderr.read().decode(errors="replace"))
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


# ---------- fake WS server (records every message) ----------

received: list[str] = []
received_lock = threading.Lock()


async def _ws_handler(websocket):
    try:
        async for msg in websocket:
            with received_lock:
                received.append(msg if isinstance(msg, str) else msg.decode(errors="replace"))
    except websockets.ConnectionClosed:
        # Relay dropped without a close frame on shutdown — that's expected.
        pass


_server_ready = threading.Event()
_server_loop: asyncio.AbstractEventLoop | None = None
_server_obj = None


def _run_ws_server():
    global _server_loop, _server_obj
    loop = asyncio.new_event_loop()
    _server_loop = loop
    asyncio.set_event_loop(loop)

    async def _start():
        global _server_obj
        _server_obj = await websockets.serve(_ws_handler, "127.0.0.1", WS_PORT)
        _server_ready.set()
        # serve forever
        await asyncio.Future()

    try:
        loop.run_until_complete(_start())
    except asyncio.CancelledError:
        pass
    finally:
        loop.close()


def stop_ws_server():
    if _server_loop is None:
        return
    def _shut():
        for task in asyncio.all_tasks(_server_loop):
            task.cancel()
    _server_loop.call_soon_threadsafe(_shut)


# ---------- the actual test ----------

def main():
    if not os.path.exists(BROKER):
        fail(f"broker binary not found at {BROKER}; run `make` first")
    if not os.access(RELAY, os.X_OK):
        fail(f"relay not executable at {RELAY}")

    # Start WS server in a daemon thread. The websockets server logs a noisy
    # error if we open a raw TCP probe against it, so we rely on the readiness
    # event alone.
    import logging
    logging.getLogger("websockets").setLevel(logging.CRITICAL)
    threading.Thread(target=_run_ws_server, daemon=True).start()
    if not _server_ready.wait(timeout=2.0):
        fail("WS server never became ready")

    # Start broker.
    broker = subprocess.Popen([BROKER],
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if not wait_for_listen(PUB_PORT):
        fail("broker never came up", broker)

    # Start relay (point it at our test WS port).
    relay = subprocess.Popen(
        [RELAY, "--ws-url", f"ws://127.0.0.1:{WS_PORT}",
         "--topic", "input.knobs", "--topic", "input.spacemouse",
         "--verbose"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    # Give the relay a moment to subscribe + connect to the WS server.
    time.sleep(0.4)
    # Sanity: relay is still alive.
    if relay.poll() is not None:
        fail(f"relay exited early with code {relay.returncode}", broker, relay)

    # Publish.
    try:
        with BrokerPublisher("127.0.0.1", PUB_PORT, "input.knobs") as pub_k:
            pub_k.publish('{"type":"motion","x":1}')
            pub_k.publish('{"type":"clipfog","param":"exposure","value":64}')
        with BrokerPublisher("127.0.0.1", PUB_PORT, "input.spacemouse") as pub_m:
            pub_m.publish('{"type":"motion","rx":7}')
        # Drain time.
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            with received_lock:
                if len(received) >= 3:
                    break
            time.sleep(0.05)

        with received_lock:
            got = list(received)
    except Exception as e:
        fail(f"publish/recv exception: {e}", broker, relay)

    expected = [
        '{"type":"motion","x":1}',
        '{"type":"clipfog","param":"exposure","value":64}',
        '{"type":"motion","rx":7}',
    ]
    if got != expected:
        fail(f"WS server received {got!r}, expected {expected!r}", broker, relay)

    # Tear down cleanly.
    relay.send_signal(signal.SIGINT)
    try: relay.wait(timeout=2)
    except subprocess.TimeoutExpired:
        relay.kill(); relay.wait()
    broker.send_signal(signal.SIGINT)
    try: broker.wait(timeout=2)
    except subprocess.TimeoutExpired:
        broker.kill(); broker.wait()
    stop_ws_server()

    print(f"PASS: 3 frames round-tripped through broker -> relay -> WS server")


if __name__ == "__main__":
    main()
