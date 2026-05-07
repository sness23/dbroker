# Wire Protocol — v1

This document defines the bytes on the wire. It is the contract between the broker and every client. **Don't change it without bumping the version byte and updating this file.**

## Frame format

All multi-byte integers are little-endian.

```
+------------------+-----------+----------------+----------------+--------------+
| u32 total_len    | u8 ver=1  | u16 topic_len  | topic UTF-8    | payload      |
+------------------+-----------+----------------+----------------+--------------+
                   ^                                                            ^
                   |<-------- total_len bytes ----------------->                |
```

| Field | Size | Notes |
|-------|------|-------|
| `total_len` | 4 B | Bytes that follow this field. `total_len == 1 + 2 + topic_len + payload_len`. |
| `version` | 1 B | `0x01` for this spec. Broker rejects unknown versions. |
| `topic_len` | 2 B | Length of the topic string in bytes (0–65535). Practical max is much smaller. |
| `topic` | `topic_len` B | UTF-8. Convention: dot-separated namespaces (e.g. `input.knobs`). |
| `payload` | `total_len − 1 − 2 − topic_len` B | Opaque bytes. Broker never inspects. May be empty. |

### Limits

- Max `total_len`: 1 MiB (configurable; rejected with connection close).
- Max topic length: 65535 bytes (practical limit far smaller; broker may impose a tighter cap in stats).
- Min `total_len`: 3 (version + topic_len bytes — empty topic, empty payload — legal but useless).

### Examples

A `motion` event published by `zknobs` to `input.knobs` (payload is the existing JSON):

```
total_len = 1 + 2 + 11 + 57 = 71   →  0x47 00 00 00
version   = 0x01
topic_len = 0x0B 0x00
topic     = "input.knobs"
payload   = b'{"type":"motion","x":0,"y":0,"z":500,"rx":0,"ry":0,"rz":0}'
```

Total bytes on the wire: 4 + 71 = **75**.

## Transports

### TCP — pub-in (port 11001)

Producer connects, then writes frames continuously. No handshake. No server response. Connection close means producer is done.

### TCP — sub-out (port 11002)

Consumer connects, sends a one-line subscribe request, then receives frames.

```
Client → Server: "SUB <topic>[ <topic>]*\n"     (UTF-8, max 1 KiB)
Server → Client: "OK\n"      on success
Server → Client: "ERR <reason>\n"   on failure (then closes)
Server → Client: <frame> <frame> <frame> ...
```

The subscribe line is the only ASCII control message in the protocol. Everything after `OK\n` is binary frames. Subscribers receive any frame whose topic exactly matches one of their requested topics.

### UDP — port 11003 (publish-only in v1)

Each datagram contains exactly one frame. Producer sends; broker receives and routes. No handshake, no acks. Frames larger than the MTU are not supported (sender's responsibility to keep payloads small).

UDP-as-subscriber is not in v1 — it requires a registration mechanism we haven't designed yet.

### SHM — `/tmp/broker.sock` (handshake), then mmap'd ring

Phase-5 territory. Sketch (subject to revision when we get there):

1. Client connects to the Unix socket.
2. Client sends `PUB\n` or `SUB <topic>[ <topic>]*\n`.
3. Broker creates an anonymous file (`memfd_create`) and an `eventfd`, sends both to the client via `SCM_RIGHTS`.
4. Client `mmap`s the memfd and reads/writes frames into a single-producer/single-consumer ring. `eventfd` is used for cross-process wakeups.

Ring layout, sequence numbering, and overflow policy will be defined in Phase 5. Refer to `~/github/sness23/zbroker0/broker-unified.c` for the prior-art layout.

## Cross-transport fan-out

A frame published on any transport is delivered to all subscribers on all transports whose subscription matches the topic. The broker is the integration point.

## Backpressure

If a TCP subscriber's socket buffer fills, the broker drops the oldest queued frame for that subscriber and increments a per-subscriber counter (exposed via stats — TBD). This matches HID-input semantics: a fresh value matters more than a stale one.

UDP has no backpressure — it's already lossy.

SHM ring overflow: oldest entries are overwritten by the producer (single-writer ring); consumer can detect via sequence number gaps.

## Versioning

The `version` byte exists so we can change the frame layout without lying about it.

- Broker accepts `version == 0x01` only.
- Frames with any other version are dropped and the producer connection is closed with a logged error.
- When v2 lands, the broker may speak both v1 and v2 simultaneously during a transition window. Clients always send a single version per connection.

## Non-goals (v1)

- No authentication or encryption (local-only, single user).
- No durable storage / WAL (the recorder consumer handles that out-of-band).
- No message acknowledgment, redelivery, or guaranteed ordering across transports (within a single transport, frames are delivered in publish order).
- No flow control beyond drop-oldest.
- No wildcard or hierarchical topic subscriptions (`input.*` is not supported in v1).
