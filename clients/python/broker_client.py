"""Python client for the broker. v1 wire protocol.

Currently provides:
  - BrokerPublisher: sync TCP publisher to tcp/11001.
  - parse_target(): parse a "ws://..." or "broker://..." URL.

Subscriber support lands in Phase 3 (with the relay).

Wire format (matches PROTOCOL.md):
  [u32 total_len LE][u8 version=1][u16 topic_len LE][topic UTF-8][payload]
"""

from __future__ import annotations

import socket
import struct
from typing import NamedTuple, Optional, Union
from urllib.parse import urlparse

FRAME_VERSION = 1
FRAME_MAX_LEN = 1 << 20      # 1 MiB
TOPIC_MAX_LEN = 65535

DEFAULT_PUB_PORT = 11001
DEFAULT_SUB_PORT = 11002
DEFAULT_WS_PORT  = 8889


class WsTarget(NamedTuple):
    host: str
    port: int

    @property
    def url(self) -> str:
        return f"ws://{self.host}:{self.port}"


class BrokerTarget(NamedTuple):
    host: str
    port: int
    topic: str


Target = Union[WsTarget, BrokerTarget]


def parse_target(url: str) -> Target:
    """Parse a target URL.

    Supported forms:
      ws://HOST[:PORT]                         -> WsTarget (default port 8889)
      broker://HOST[:PORT]/TOPIC               -> BrokerTarget (default port 11001)
    """
    u = urlparse(url)
    if u.scheme == "ws":
        if not u.hostname:
            raise ValueError("ws:// URL must include a host")
        return WsTarget(u.hostname, u.port or DEFAULT_WS_PORT)
    if u.scheme == "broker":
        if not u.hostname:
            raise ValueError("broker:// URL must include a host, e.g. "
                             "broker://127.0.0.1:11001/input.knobs")
        topic = (u.path or "").lstrip("/")
        if not topic:
            raise ValueError("broker:// URL must include /<topic>, e.g. "
                             "broker://127.0.0.1:11001/input.knobs")
        return BrokerTarget(u.hostname, u.port or DEFAULT_PUB_PORT, topic)
    raise ValueError(f"unknown target scheme {u.scheme!r}; "
                     f"expected ws:// or broker://")


def encode_frame(topic: bytes, payload: bytes) -> bytes:
    """Encode a v1 wire frame. Returns the bytes to send."""
    if len(topic) > TOPIC_MAX_LEN:
        raise ValueError(f"topic too long ({len(topic)} > {TOPIC_MAX_LEN})")
    total_len = 1 + 2 + len(topic) + len(payload)
    if total_len > FRAME_MAX_LEN:
        raise ValueError(f"frame too large ({total_len} > {FRAME_MAX_LEN})")
    header = struct.pack("<IBH", total_len, FRAME_VERSION, len(topic))
    return header + topic + payload


class BrokerPublisher:
    """Sync TCP publisher to a single broker, single topic.

    Usage:
        pub = BrokerPublisher("127.0.0.1", 11001, "input.knobs")
        pub.connect()
        pub.publish(b'{"type":"motion","x":1}')
        pub.close()
    """

    def __init__(self, host: str, port: int, topic: str):
        self.host  = host
        self.port  = port
        self.topic = topic.encode("utf-8")
        if len(self.topic) > TOPIC_MAX_LEN:
            raise ValueError("topic too long")
        self._sock: Optional[socket.socket] = None

    def connect(self, timeout: Optional[float] = 5.0) -> None:
        s = socket.create_connection((self.host, self.port), timeout=timeout)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        # Back to blocking after connect — sendall handles partial writes.
        s.settimeout(None)
        self._sock = s

    def publish(self, payload: Union[bytes, bytearray, str]) -> None:
        if self._sock is None:
            raise RuntimeError("not connected; call connect() first")
        if isinstance(payload, str):
            payload = payload.encode("utf-8")
        frame = encode_frame(self.topic, bytes(payload))
        self._sock.sendall(frame)

    def close(self) -> None:
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None

    # context-manager sugar
    def __enter__(self) -> "BrokerPublisher":
        self.connect()
        return self

    def __exit__(self, *exc) -> None:
        self.close()
