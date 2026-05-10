"""ChimeraX subscriber for the local broker (zknobs + spacemouse → ChimeraX).

Run from the ChimeraX command line:

    runscript "/home/sness/data/dev/broker/clients/chimerax/chimerax_broker.py"
    runscript "/home/sness/data/dev/broker/clients/chimerax/chimerax_broker.py stop"
    runscript "/home/sness/data/dev/broker/clients/chimerax/chimerax_broker.py --host 127.0.0.1 --port 11002"

Subscribes to `input.spacemouse` and `input.knobs` on tcp/11002, accumulates
6-DOF motion deltas, and applies them to the ChimeraX view on the GUI thread
using the same math as the built-in spacenavigator bundle.

Topic semantics differ:
  - input.spacemouse — each event is a *current rate* sample (replace prior).
  - input.knobs      — each motion event is a *delta impulse* (sum until consumed).
"""

import argparse
import json
import os
import socket
import sys
import threading
import time
from math import sqrt

BROKER_CLIENT_DIR = os.path.expanduser("~/data/dev/broker/clients/python")
if BROKER_CLIENT_DIR not in sys.path:
    sys.path.insert(0, BROKER_CLIENT_DIR)
from broker_client import BrokerSubscriber  # noqa: E402

DEFAULT_HOST   = "127.0.0.1"
DEFAULT_PORT   = 11002
DEFAULT_TOPICS = "input.spacemouse,input.knobs"

# Tunables. 512 matches the ±512 range that ChimeraX's spacenavigator was
# calibrated against; zknobs deltas (±500 / ±5000 per click) land in roughly
# the same ballpark, so one set of constants works for both.
# Adjust TRANS_F / ROT_F for overall sensitivity; INVERT_* to flip an axis
# whose direction feels wrong. After editing, re-runscript to apply.
TRANS_F   = 0.5     # translation speed multiplier (was 1.0)
ROT_F     = 10.0    # rotation degrees at full deflection (was 30)
TRANS_REF = 512.0
ROT_REF   = 512.0
RATE_STALE_SEC = 0.15  # if no spacemouse event for this long, zero the rate

# Per-axis sign flips. Set to -1 to invert that axis.
SIGN_X  =  1
SIGN_Y  =  1
SIGN_Z  = -1   # spacemouse "push forward" should move the model AWAY from viewer
SIGN_RX =  1
SIGN_RY =  1
SIGN_RZ =  1


class _State:
    def __init__(self, session, host, port, topics):
        self.session = session
        self.host    = host
        self.port    = port
        self.topics  = list(topics)

        self.lock = threading.Lock()
        # Sum of zknobs impulses since last apply. Drained each frame.
        self.imp = [0.0] * 6
        # Latest spacemouse rate sample. Persists until next sample or staleness.
        self.rate = [0.0] * 6
        self.rate_t = 0.0

        self.thread     = None
        self.stop_event = threading.Event()
        self.handler    = None
        self.sub        = None  # current BrokerSubscriber (so stop() can close socket)

    def add_motion(self, topic_bytes, payload):
        vals = [
            SIGN_X  * float(payload.get("x",  0)),
            SIGN_Y  * float(payload.get("y",  0)),
            SIGN_Z  * float(payload.get("z",  0)),
            SIGN_RX * float(payload.get("rx", 0)),
            SIGN_RY * float(payload.get("ry", 0)),
            SIGN_RZ * float(payload.get("rz", 0)),
        ]
        with self.lock:
            if topic_bytes == b"input.spacemouse":
                self.rate   = vals
                self.rate_t = time.monotonic()
            else:
                for i in range(6):
                    self.imp[i] += vals[i]

    def consume(self):
        with self.lock:
            if self.rate_t and (time.monotonic() - self.rate_t) > RATE_STALE_SEC:
                self.rate = [0.0] * 6
            total = [self.imp[i] + self.rate[i] for i in range(6)]
            self.imp = [0.0] * 6
        return total


def _subscriber_loop(state):
    while not state.stop_event.is_set():
        sub = BrokerSubscriber(state.host, state.port, state.topics)
        try:
            sub.connect(timeout=2.0)
        except (ConnectionRefusedError, OSError, socket.timeout) as e:
            _post_status(state, f"broker: waiting for {state.host}:{state.port} ({e})")
            if state.stop_event.wait(2.0):
                return
            continue

        state.sub = sub
        _post_info(state, f"broker: subscribed to {state.topics} at "
                          f"{state.host}:{state.port}")
        try:
            for topic, payload in sub.frames():
                if state.stop_event.is_set():
                    break
                try:
                    msg = json.loads(payload.decode("utf-8"))
                except (json.JSONDecodeError, UnicodeDecodeError):
                    continue
                if msg.get("type") == "motion":
                    state.add_motion(topic, msg)
                    _request_redraw(state)
                # button / clipfog events are ignored for now.
        except (ConnectionError, OSError):
            pass
        finally:
            try: sub.close()
            except Exception: pass
            state.sub = None

        if state.stop_event.is_set():
            return
        if state.stop_event.wait(1.0):
            return


def _post_info(state, msg):
    state.session.ui.thread_safe(state.session.logger.info, msg)


def _post_status(state, msg):
    state.session.ui.thread_safe(state.session.logger.status, msg)


_redraw_pending_lock = threading.Lock()
_redraw_pending = [False]


def _request_redraw(state):
    """Coalesced wake-up: ensure a redraw is queued so 'new frame' fires."""
    with _redraw_pending_lock:
        if _redraw_pending[0]:
            return
        _redraw_pending[0] = True
    state.session.ui.thread_safe(_wakeup, state)


def _wakeup(state):
    with _redraw_pending_lock:
        _redraw_pending[0] = False
    state.session.main_view.redraw_needed = True


def _make_frame_handler(state):
    def _on_frame(*_):
        d = state.consume()
        dx, dy, dz, drx, dry, drz = d
        if dx == dy == dz == drx == dry == drz == 0:
            return

        view = state.session.main_view

        rmag = sqrt(drx*drx + dry*dry + drz*drz)
        tmag = sqrt(dx*dx + dy*dy + dz*dz)

        # Dominant mode: keep the larger of rotation/translation, drop the
        # smaller. Avoids accidental rotation while panning, etc.
        if tmag < rmag:
            tmag = 0.0
        elif rmag < tmag:
            rmag = 0.0

        from chimerax.geometry import place, translation as _trans
        from numpy import array, float32

        cam   = view.camera
        cp    = cam.position
        cpinv = cp.inverse()
        cr    = cpinv * view.center_of_rotation

        if rmag > 0:
            axis  = array((drx/rmag, dry/rmag, drz/rmag), float32)
            angle = ROT_F * rmag / ROT_REF
            rtf   = place.rotation(axis, angle)
            stf   = cp * _trans(cr) * rtf * _trans(-cr) * cpinv
            view.move(stf)

        if tmag > 0:
            b = view.drawing_bounds()
            if b is not None:
                view._update_center_of_rotation = True
                view_width = b.xyz_max - b.xyz_min
                axis  = array((dx/tmag, dy/tmag, dz/tmag), float32)
                shift = axis * 0.15 * TRANS_F * view_width * tmag / TRANS_REF
                ttf   = _trans(shift)
                stf   = cp * _trans(cr) * ttf * _trans(-cr) * cpinv
                view.move(stf)
    return _on_frame


def start(session, host, port, topics):
    if getattr(session, "_broker_input_state", None) is not None:
        session.logger.warning("broker subscriber already running; "
                               "runscript with 'stop' first")
        return
    state = _State(session, host, port, topics)
    state.handler = session.triggers.add_handler(
        "new frame", _make_frame_handler(state))
    state.thread = threading.Thread(
        target=_subscriber_loop, args=(state,),
        name="broker-sub", daemon=True)
    state.thread.start()
    session._broker_input_state = state
    session.logger.info(
        f"broker: started — {host}:{port}, topics {topics}")


def stop(session):
    state = getattr(session, "_broker_input_state", None)
    if state is None:
        session.logger.info("broker: not running")
        return
    state.stop_event.set()
    if state.sub is not None:
        try: state.sub.close()
        except Exception: pass
    if state.handler is not None:
        session.triggers.remove_handler(state.handler)
        state.handler = None
    session._broker_input_state = None
    session.logger.info("broker: stopped")


def _parse_args(argv):
    p = argparse.ArgumentParser(prog="chimerax_broker", add_help=False)
    p.add_argument("command", nargs="?", default="start",
                   choices=["start", "stop"])
    p.add_argument("--host", default=DEFAULT_HOST)
    p.add_argument("--port", type=int, default=DEFAULT_PORT)
    p.add_argument("--topics", default=DEFAULT_TOPICS,
                   help="comma-separated topic list")
    return p.parse_args(argv)


# `session` is provided by ChimeraX's `runscript` wrapper (and by the
# ~/chimerax_start/ exec mechanism) as a global. When the file is imported
# as a normal Python module (e.g. from a startup hook that wants to call
# start() with custom args), `session` is NOT present and we must skip
# this block — otherwise we'd hit NameError on the script's top-level.
if "session" in globals():
    _args = _parse_args(sys.argv[1:])
    _topics = [t.strip() for t in _args.topics.split(",") if t.strip()]
    if _args.command == "stop":
        stop(session)  # noqa: F821 — provided by runscript
    else:
        start(session, _args.host, _args.port, _topics)  # noqa: F821
