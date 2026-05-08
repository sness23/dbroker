"""Python client for the broker. v1 wire protocol.

Provides:
  - BrokerPublisher  — sync TCP publisher to tcp/11001.
  - BrokerSubscriber — sync TCP subscriber to tcp/11002, iterates frames.
  - parse_target()   — parse a "ws://..." or "broker://..." URL.

Wire format (matches PROTOCOL.md):
  [u32 total_len LE][u8 version=1][u16 topic_len LE][topic UTF-8][payload]
"""

from __future__ import annotations

import socket
import struct
from typing import Iterable, Iterator, List, NamedTuple, Optional, Tuple, Union
from urllib.parse import urlparse

FRAME_VERSION = 1
FRAME_MAX_LEN = 1 << 20      # 1 MiB
TOPIC_MAX_LEN = 65535

DEFAULT_PUB_PORT = 11001
DEFAULT_SUB_PORT = 11002
DEFAULT_UDP_PORT = 11003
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


class BrokerUdpPublisher:
    """Sync UDP publisher: each publish() sends one datagram = one frame.

    Fire-and-forget. No connection state, no acks, no per-message error.
    The broker dispatches received datagrams to TCP subscribers (and SHM
    subscribers, once Phase 5 lands) just like any other publish.

    Usage:
        with BrokerUdpPublisher("127.0.0.1", 11003, "input.knobs") as pub:
            pub.publish(b'{"x":1}')
    """

    def __init__(self, host: str, port: int, topic: str):
        self.host  = host
        self.port  = port
        self.topic = topic.encode("utf-8")
        if len(self.topic) > TOPIC_MAX_LEN:
            raise ValueError("topic too long")
        self._sock: Optional[socket.socket] = None

    def connect(self) -> None:
        """Open the UDP socket. (UDP isn't really 'connected' — this just
        records the destination so we can use send() instead of sendto().)"""
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect((self.host, self.port))
        self._sock = s

    def publish(self, payload: Union[bytes, bytearray, str]) -> None:
        if self._sock is None:
            raise RuntimeError("not connected; call connect() first")
        if isinstance(payload, str):
            payload = payload.encode("utf-8")
        frame = encode_frame(self.topic, bytes(payload))
        self._sock.send(frame)

    def close(self) -> None:
        if self._sock is not None:
            try: self._sock.close()
            except OSError: pass
            self._sock = None

    def __enter__(self) -> "BrokerUdpPublisher":
        self.connect()
        return self

    def __exit__(self, *exc) -> None:
        self.close()


class BrokerSubscriber:
    """Sync TCP subscriber. Sends `SUB t1 t2 ...\\n`, then iterates frames.

    Usage:
        sub = BrokerSubscriber("127.0.0.1", 11002, ["input.knobs"])
        sub.connect()
        for topic, payload in sub.frames():
            print(topic, payload)
        sub.close()
    """

    def __init__(self, host: str, port: int, topics: Iterable[str]):
        self.host   = host
        self.port   = port
        self.topics = list(topics)
        if not self.topics:
            raise ValueError("must subscribe to at least one topic")
        for t in self.topics:
            if not t or " " in t or "\n" in t or "\r" in t:
                raise ValueError(f"invalid topic name {t!r}")
        self._sock: Optional[socket.socket] = None
        self._buf  = b""

    def connect(self, timeout: Optional[float] = 5.0) -> None:
        s = socket.create_connection((self.host, self.port), timeout=timeout)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        line = ("SUB " + " ".join(self.topics) + "\n").encode("utf-8")
        s.sendall(line)

        # read OK\n (or ERR ...\n)
        ack = b""
        while b"\n" not in ack:
            chunk = s.recv(64)
            if not chunk:
                raise ConnectionError("broker closed during handshake")
            ack += chunk
            if len(ack) > 1024:
                raise RuntimeError("broker handshake response too long")
        nl = ack.index(b"\n")
        first_line = ack[:nl]
        if not first_line.startswith(b"OK"):
            raise RuntimeError(f"broker handshake error: {first_line!r}")
        # any bytes after OK\n are the start of the frame stream (rare but possible)
        self._buf = ack[nl + 1:]
        s.settimeout(None)
        self._sock = s

    def frames(self) -> Iterator[Tuple[bytes, bytes]]:
        """Generator yielding (topic_bytes, payload_bytes) pairs.

        Blocks on socket reads. Raises ConnectionError when the broker closes.
        """
        if self._sock is None:
            raise RuntimeError("not connected; call connect() first")
        while True:
            # drain any complete frames in the buffer first
            while True:
                frame, rest = self._try_parse_one(self._buf)
                if frame is None:
                    break
                self._buf = rest
                yield frame
            # need more bytes
            chunk = self._sock.recv(8192)
            if not chunk:
                raise ConnectionError("broker closed connection")
            self._buf += chunk

    @staticmethod
    def _try_parse_one(buf: bytes):
        if len(buf) < 4:
            return None, buf
        (total_len,) = struct.unpack("<I", buf[:4])
        if total_len < 3 or total_len > FRAME_MAX_LEN:
            raise ValueError(f"malformed frame: total_len={total_len}")
        if len(buf) < 4 + total_len:
            return None, buf
        body = buf[4:4 + total_len]
        version, topic_len = struct.unpack("<BH", body[:3])
        if version != FRAME_VERSION:
            raise ValueError(f"unsupported frame version {version}")
        if 3 + topic_len > total_len:
            raise ValueError(f"malformed frame: topic_len={topic_len} > total_len={total_len}")
        topic   = body[3:3 + topic_len]
        payload = body[3 + topic_len:]
        return (topic, payload), buf[4 + total_len:]

    def close(self) -> None:
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None
        self._buf = b""

    def __enter__(self) -> "BrokerSubscriber":
        self.connect()
        return self

    def __exit__(self, *exc) -> None:
        self.close()
