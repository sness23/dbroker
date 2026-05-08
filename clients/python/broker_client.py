"""Python client for the broker. v1 wire protocol.

Provides:
  - BrokerPublisher     — sync TCP publisher to tcp/11001.
  - BrokerSubscriber    — sync TCP subscriber to tcp/11002, iterates frames.
  - BrokerUdpPublisher  — sync UDP publisher to udp/11003.
  - BrokerShmPublisher  — sync SHM publisher (memfd ring + eventfd).
  - BrokerShmSubscriber — sync SHM subscriber (memfd ring + eventfd).
  - parse_target()      — parse a "ws://..." or "broker://..." URL.

Wire format (matches PROTOCOL.md):
  [u32 total_len LE][u8 version=1][u16 topic_len LE][topic UTF-8][payload]

The SHM clients depend on x86 TSO memory ordering for the SPSC ring's
write_seq / read_seq publication. They will not work correctly on weakly-
ordered architectures (ARM, etc.) without explicit memory barriers.
"""

from __future__ import annotations

import array
import mmap
import os
import socket
import struct
from typing import Iterable, Iterator, List, NamedTuple, Optional, Tuple, Union
from urllib.parse import urlparse

FRAME_VERSION = 1
FRAME_MAX_LEN = 1 << 20      # 1 MiB
TOPIC_MAX_LEN = 65535

DEFAULT_PUB_PORT  = 11001
DEFAULT_SUB_PORT  = 11002
DEFAULT_UDP_PORT  = 11003
DEFAULT_WS_PORT   = 8889
DEFAULT_SHM_PATH  = "/tmp/broker.sock"

# Must match src/shm.h. SHM_HEADER_SIZE is 3 cache lines × 64 bytes.
SHM_HEADER_SIZE   = 192
WRITE_SEQ_OFFSET  = 64
READ_SEQ_OFFSET   = 128
SHM_SLOT_SIZE     = 256
SHM_SLOT_COUNT    = 4096
SHM_RING_DATA     = SHM_SLOT_SIZE * SHM_SLOT_COUNT
SHM_TOTAL_SIZE    = SHM_HEADER_SIZE + SHM_RING_DATA
SHM_RING_MASK     = SHM_SLOT_COUNT - 1
SHM_FRAME_MAX     = SHM_SLOT_SIZE - 4   # 4 bytes for the per-slot wire_len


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


class BrokerShmTarget(NamedTuple):
    path: str
    topic: str


Target = Union[WsTarget, BrokerTarget, BrokerShmTarget]


def parse_target(url: str) -> Target:
    """Parse a target URL.

    Supported forms:
      ws://HOST[:PORT]                         -> WsTarget (default port 8889)
      broker://HOST[:PORT]/TOPIC               -> BrokerTarget (default port 11001)
      broker-shm:///TOPIC                      -> BrokerShmTarget (default sock /tmp/broker.sock)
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
    if u.scheme == "broker-shm":
        # SHM is single-host (Unix socket); no remote host. Reject any host
        # to keep the URL form unambiguous.
        if u.hostname:
            raise ValueError("broker-shm:// URL must not include a host; "
                             "use broker-shm:///TOPIC")
        topic = (u.path or "").lstrip("/")
        if not topic:
            raise ValueError("broker-shm:// URL must include /<topic>, e.g. "
                             "broker-shm:///input.knobs")
        return BrokerShmTarget(DEFAULT_SHM_PATH, topic)
    raise ValueError(f"unknown target scheme {u.scheme!r}; "
                     f"expected ws://, broker://, or broker-shm://")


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


def _shm_handshake(unix_path: str, line: bytes) -> Tuple[socket.socket, mmap.mmap, int]:
    """Connect, send handshake line, receive (memfd, eventfd) via SCM_RIGHTS,
    mmap the memfd, return (unix_sock, ring_mmap, eventfd).

    The memfd is closed after mmap (the mapping keeps the kernel object alive).
    Caller owns the returned unix_sock and eventfd; closing them is up to them.
    """
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.connect(unix_path)
    s.sendall(line)

    # Receive ack + ancillary FDs. The broker sends "OK\n" + 2 fds in one msg.
    fds: List[int] = []
    data = b""
    while True:
        anc_size = socket.CMSG_LEN(struct.calcsize("ii"))
        chunk, ancdata, _flags, _addr = s.recvmsg(64, anc_size)
        if not chunk and not ancdata:
            raise ConnectionError("broker closed during shm handshake")
        data += chunk
        for cmsg_level, cmsg_type, cmsg_data in ancdata:
            if (cmsg_level == socket.SOL_SOCKET
                    and cmsg_type == socket.SCM_RIGHTS):
                a = array.array("i")
                a.frombytes(cmsg_data[: (len(cmsg_data) // a.itemsize) * a.itemsize])
                fds.extend(a.tolist())
        if b"\n" in data:
            break
        if len(data) > 1024:
            raise RuntimeError("shm handshake response too long")

    nl = data.index(b"\n")
    line_resp = data[:nl]
    if not line_resp.startswith(b"OK"):
        for fd in fds:
            try: os.close(fd)
            except OSError: pass
        raise RuntimeError(f"broker shm handshake error: {line_resp!r}")
    if len(fds) != 2:
        raise RuntimeError(f"expected 2 fds via SCM_RIGHTS, got {len(fds)}")

    memfd, eventfd = fds
    ring = mmap.mmap(memfd, SHM_TOTAL_SIZE,
                     mmap.MAP_SHARED, mmap.PROT_READ | mmap.PROT_WRITE)
    os.close(memfd)
    return s, ring, eventfd


class BrokerShmPublisher:
    """SHM publisher. SPSC ring; we are the only writer.

    publish() writes the v1 frame into the next slot, advances write_seq, and
    signals the broker via the eventfd. Drop-oldest happens on the broker side
    (it reads our seq with __ATOMIC_ACQUIRE and detects gaps).
    """

    def __init__(self, topic: str, path: str = DEFAULT_SHM_PATH):
        self.path  = path
        self.topic = topic.encode("utf-8")
        if len(self.topic) > TOPIC_MAX_LEN:
            raise ValueError("topic too long")
        self._sock: Optional[socket.socket] = None
        self._ring: Optional[mmap.mmap]     = None
        self._evfd: Optional[int]           = None

    def connect(self) -> None:
        self._sock, self._ring, self._evfd = _shm_handshake(self.path, b"PUB\n")

    def publish(self, payload: Union[bytes, bytearray, str]) -> None:
        if self._ring is None:
            raise RuntimeError("not connected; call connect() first")
        if isinstance(payload, str):
            payload = payload.encode("utf-8")
        frame = encode_frame(self.topic, bytes(payload))
        if len(frame) > SHM_FRAME_MAX:
            raise ValueError(
                f"frame too large for SHM ({len(frame)} > {SHM_FRAME_MAX})")

        # We are the only writer: read our own write_seq, write slot, bump seq.
        write_seq = struct.unpack_from("<Q", self._ring, WRITE_SEQ_OFFSET)[0]
        slot_off = SHM_HEADER_SIZE + (write_seq & SHM_RING_MASK) * SHM_SLOT_SIZE
        # Order matters: write payload first, then wire_len, then publish seq.
        self._ring[slot_off + 4 : slot_off + 4 + len(frame)] = frame
        struct.pack_into("<I", self._ring, slot_off, len(frame))
        # On x86 TSO this acts as a release barrier for the broker reader.
        struct.pack_into("<Q", self._ring, WRITE_SEQ_OFFSET, write_seq + 1)
        os.write(self._evfd, struct.pack("<Q", 1))

    def close(self) -> None:
        if self._evfd is not None:
            try: os.close(self._evfd)
            except OSError: pass
            self._evfd = None
        if self._ring is not None:
            self._ring.close()
            self._ring = None
        if self._sock is not None:
            try: self._sock.close()
            except OSError: pass
            self._sock = None

    def __enter__(self): self.connect(); return self
    def __exit__(self, *exc): self.close()


class BrokerShmSubscriber:
    """SHM subscriber. SPSC ring; broker writes, we read.

    frames() blocks (poll on eventfd) and yields (topic, payload) for each
    matching frame. Detects drops via gap between our read_seq and the broker's
    write_seq; bumps a `dropped` counter accordingly (no exception).
    """

    def __init__(self, topics: Iterable[str], path: str = DEFAULT_SHM_PATH):
        self.path   = path
        self.topics = list(topics)
        if not self.topics:
            raise ValueError("must subscribe to at least one topic")
        for t in self.topics:
            if not t or " " in t or "\n" in t or "\r" in t:
                raise ValueError(f"invalid topic name {t!r}")
        self._sock: Optional[socket.socket] = None
        self._ring: Optional[mmap.mmap]     = None
        self._evfd: Optional[int]           = None
        self._read_seq = 0
        self.dropped   = 0

    def connect(self) -> None:
        line = ("SUB " + " ".join(self.topics) + "\n").encode("utf-8")
        self._sock, self._ring, self._evfd = _shm_handshake(self.path, line)

    def _try_read_one(self) -> Optional[Tuple[bytes, bytes]]:
        write_seq = struct.unpack_from("<Q", self._ring, WRITE_SEQ_OFFSET)[0]
        if write_seq - self._read_seq > SHM_SLOT_COUNT:
            skipped = (write_seq - self._read_seq) - SHM_SLOT_COUNT
            self.dropped += skipped
            self._read_seq = write_seq - SHM_SLOT_COUNT
        if self._read_seq >= write_seq:
            return None
        slot_off = SHM_HEADER_SIZE + (self._read_seq & SHM_RING_MASK) * SHM_SLOT_SIZE
        wire_len = struct.unpack_from("<I", self._ring, slot_off)[0]
        if wire_len == 0 or wire_len > SHM_FRAME_MAX:
            self._read_seq += 1
            return None
        frame_bytes = bytes(self._ring[slot_off + 4 : slot_off + 4 + wire_len])
        # Parse v1 frame
        (total_len,) = struct.unpack_from("<I", frame_bytes, 0)
        body = frame_bytes[4:4 + total_len]
        version, topic_len = struct.unpack_from("<BH", body, 0)
        topic   = body[3:3 + topic_len]
        payload = body[3 + topic_len:]
        self._read_seq += 1
        struct.pack_into("<Q", self._ring, READ_SEQ_OFFSET, self._read_seq)
        if version != FRAME_VERSION:
            return None
        return (topic, payload)

    def frames(self, timeout: Optional[float] = None) -> Iterator[Tuple[bytes, bytes]]:
        """Yield (topic, payload) for each frame. Blocks on eventfd between
        batches. timeout: per-iteration block deadline in seconds (None = forever)."""
        if self._ring is None:
            raise RuntimeError("not connected; call connect() first")
        import select
        poll = select.poll()
        poll.register(self._evfd, select.POLLIN)
        while True:
            # Drain whatever's already published
            while True:
                f = self._try_read_one()
                if f is None: break
                yield f
            # Wait for more
            ms = -1 if timeout is None else int(timeout * 1000)
            evts = poll.poll(ms)
            if not evts:
                return
            try:
                os.read(self._evfd, 8)
            except BlockingIOError:
                pass

    def close(self) -> None:
        if self._evfd is not None:
            try: os.close(self._evfd)
            except OSError: pass
            self._evfd = None
        if self._ring is not None:
            self._ring.close()
            self._ring = None
        if self._sock is not None:
            try: self._sock.close()
            except OSError: pass
            self._sock = None

    def __enter__(self): self.connect(); return self
    def __exit__(self, *exc): self.close()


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
