# Broker — Overview

Single-page reference for the local broker at `~/data/dev/broker/`. If you only read one file in this repo, read this one. Deep dives live in [`PROTOCOL.md`](PROTOCOL.md), [`ARCH.md`](ARCH.md), and [`BENCHMARK.md`](BENCHMARK.md).

## What it is

A small, local-first message broker. Single C process, three transports (TCP, UDP, shared memory), pub/sub across named topics. Designed to live on one machine, talk only to clients on that machine, and stay out of the way. Opaque payloads — the broker carries bytes; producers and consumers agree on what's inside.

Descended from `~/github/sness23/zbroker0/`. This is the production prototype of that idea — the spine `planetar` will build on.

## What it isn't

- Not a network broker. Loopback only by default; would require auth before going cross-host.
- No durability. No WAL. The recorder consumer (Phase 6) handles persistence out-of-band.
- No wildcard subscriptions (`input.*`). Topics are exact-match. Easy to add when needed.
- No QoS, no acks, no redelivery. Drop-oldest backpressure when a consumer falls behind.
- No JSON parsing in the broker. Payloads are bytes; convention determines content.

## Architecture

```
                                 ┌──────────────────────────────────┐
                                 │            broker (C)            │
                                 │  single process, single thread,  │
                                 │  epoll loop, ~1500 lines         │
                                 │                                  │
zknobs.py        ─tcp/11001 ────►│ pub-in   ┌────────────────────┐  │
spacemouse.py    ─tcp/11001 ────►│          │  per-client read   │  │
(any UDP pub)    ─udp/11003 ────►│ pub-in   │  buffer + frame    │  │
(SHM publishers) ─SHM ring  ────►│ pub-in   │  parse + dispatch  │  │
                                 │          │                    │  │
                                 │          │  topic match → all │  │
                                 │          │  matching subs on  │  │
                                 │          │  any transport     │  │
                                 │          └─────────┬──────────┘  │
                                 │                    │             │
                                 │  per-sub send     ▼              │
                                 │  queue (drop-     ┌──tcp/11002──►│ broker-relay #1 ─ws──► smol6 main
                                 │  oldest, 1 MiB)   ├──tcp/11002──►│ broker-relay #2 ─ws──► smol6 side
                                 │                   ├──tcp/11002──►│ broker-tail (debug print)
                                 │                   ├──tcp/11002──►│ broker-record (.brec)
                                 │                   └──SHM ring──►│ ChimeraX (chimerax_broker.py)
                                 │                                  │ bench-consumer
                                 └──────────────────────────────────┘
```

## Wire protocol (v1)

All multi-byte ints little-endian:

```
[u32 total_len][u8 version=1][u16 topic_len][topic UTF-8][payload]
```

`total_len` counts bytes after itself, so `total_len = 1 + 2 + topic_len + payload_len`. Max frame: 1 MiB. Max topic name: 64 KiB. Same frame on every transport. See [PROTOCOL.md](PROTOCOL.md) for the handshake details.

## Ports + paths

| Use | Where | Notes |
|---|---|---|
| TCP pub-in | `127.0.0.1:11001` | Producer connects, streams frames. No handshake. |
| TCP sub-out | `127.0.0.1:11002` | Consumer connects, sends `SUB topic [topic ...]\n`, receives `OK\n`, then frames. |
| UDP pub-in | `127.0.0.1:11003` | One datagram = one frame. Publish-only in v1. |
| SHM handshake | `/tmp/broker.sock` | Unix socket. Client sends `PUB\n` or `SUB topic ...\n`; broker returns `OK\n` + memfd + eventfd via SCM_RIGHTS. SPSC ring (4096 × 256-byte slots). |

## Topics in current use

| Topic | Producer | Payload |
|---|---|---|
| `input.knobs` | `~/github/sness23/zknobs/zknobs.py` | JSON: `{"type":"motion",...}` or `{"type":"clipfog","param":"...","value":N}` |
| `input.spacemouse` | `~/github/sness23/spacemouse/spacemouse.py` | JSON: `{"type":"motion",...}` or `{"type":"button",...}` |

Both producers also accept `--target ws://...` (direct to smol6, no broker) and `--target broker-shm:///TOPIC` (SHM publish). Default is broker via TCP.

Topics are dynamic — any UTF-8 string. New ones become real the first time someone subscribes or publishes.

## Consumer roster

| Consumer | Path | What it does |
|---|---|---|
| **smol6 main** | `~/github/sness23/smol6` | Molecular viewer (Electron). WS server on `:8889`, HTTP command server on `:8888`. Reached via a `broker-relay`. |
| **smol6 side** | same | Mirror window. WS `:9889`, HTTP `:9888`. Started with `npm run dev:side`. Separate Chromium profile (`~/.smol6-side`). |
| **ChimeraX** | `~/github/sness23/ChimeraX` (your other Claude session) | Native ChimeraX 6-DOF + knob driver. Subscribes via `~/data/dev/broker/clients/chimerax/chimerax_broker.py`. |
| **broker-tail** | `tools/broker-tail` | C debug CLI. Pretty-prints frames for any topic(s). |
| **broker-record** | `tools/broker-record` | Python. Captures topic streams to a binary `.brec` file (timestamped). |
| **broker-replay** | `tools/broker-replay` | Python. Re-publishes a `.brec` file at original (or scaled) timing. |
| **bench-consumer** | `bench/bench-consumer` | C. Latency benchmark consumer; raw-shm or broker-shm mode. |

## Adding a consumer

```python
# Python — TCP subscribe (most common)
from broker_client import BrokerSubscriber
sub = BrokerSubscriber("127.0.0.1", 11002, ["input.knobs", "input.spacemouse"])
sub.connect()
for topic, payload in sub.frames():
    do_something(topic, payload)
```

For SHM (lower latency, single-host only): `BrokerShmSubscriber(["topic1", ...])`. Same interface; uses memfd ring + eventfd. The Python module is `clients/python/broker_client.py` — producers find it via `sys.path.insert(0, "~/data/dev/broker/clients/python")`.

C consumer: see `tools/broker-tail.c` for the minimal pattern (~150 lines).

## Adding a producer

```python
from broker_client import BrokerPublisher                 # TCP, most common
from broker_client import BrokerUdpPublisher              # UDP, fire-and-forget
from broker_client import BrokerShmPublisher              # SHM, lowest latency

# Pick one:
pub = BrokerPublisher("127.0.0.1", 11001, "your.topic")
pub.connect()
pub.publish(b'{"hello":"world"}')
pub.close()
```

C producer: similar pattern; just open a TCP socket to 11001 and write framed bytes.

## Repo layout

```
src/             broker (C) — broker.c, frame.{h,c}, shm.{h,c}, log.h
tools/           broker-tail (C), broker-relay (Python), broker-record (Python), broker-replay (Python)
bench/           bench-producer.c, bench-consumer.c, raw-shm.{h,c}, bench-common.h, run.sh
clients/python/  broker_client.py — Publisher / Subscriber / SHM variants
clients/chimerax/  chimerax_broker.py — ChimeraX-side subscriber
test/            5 test files: smoke, client, relay, shm, record_replay (12 assertions, `make test`)
PROTOCOL.md      wire frame, handshake, transports
ARCH.md          module split, design rationale
BENCHMARK.md     methodology + actual numbers
README.md        quick start
```

## Performance (this dev box, 2026-05-08)

| Path | p50 | p99 | What it measures |
|---|---|---|---|
| Raw SPSC ring (broker bypassed) | 151 ns | 490 ns | The floor — same number zbroker0 reported |
| Raw ring ping-pong (RTT/2) | 236 ns | 468 ns | Same with the consumer echoing back |
| Broker-mediated, one-way | 3.6 µs | 13.6 µs | Producer-publish → broker dispatch → consumer-read, under flood |
| Broker-mediated, ping-pong (RTT/2) | 1.7 µs | 4.1 µs | Same, request-response style (no queue depth) |

Run yourself: `bench/run.sh --duration 5`. Sysinfo gets recorded to `bench/results/<timestamp>/sysinfo.txt` for reproducibility.

For HID-rate input (a few hundred Hz, JSON payloads), all four numbers are wildly faster than human reaction time. The broker-mediated number is what the relay path costs in practice.

## Key design decisions (one-liners)

- **Single C process for the broker.** Cross-transport fan-out is in-process; no IPC between transports.
- **Single epoll loop, single thread.** Simpler reasoning. Throughput already ~1M msg/s.
- **Drop-oldest on per-subscriber backpressure.** Fresh state matters more than history for HID input.
- **SPSC rings, never MPSC.** Lock-free, no CAS in the hot path.
- **Opaque payloads.** Broker doesn't parse JSON; producers and consumers do.
- **Sub-out and pub-in on different ports.** No role handshake on TCP, just connect to the right port.
- **C only for broker + bench.** Everything else (relay, record, replay, ChimeraX, Python clients) is Python — dev velocity wins where C buys nothing.

Why each, in more depth: see [`ARCH.md`](ARCH.md).

## Quick start (full chain, mirror setup)

```bash
# Terminal 1: broker
~/data/dev/broker/src/broker

# Terminal 2: smol6 main
cd ~/github/sness23/smol6 && npm run dev

# Terminal 3: smol6 side (mirror)
cd ~/github/sness23/smol6 && npm run dev:side

# Terminal 4: relay -> main smol6
~/data/dev/broker/tools/broker-relay --ws-url ws://127.0.0.1:8889 --verbose

# Terminal 5: relay -> side smol6
~/data/dev/broker/tools/broker-relay --ws-url ws://127.0.0.1:9889 --verbose

# Terminal 6 + 7: producers
python ~/github/sness23/zknobs/zknobs.py     --target broker://127.0.0.1:11001/input.knobs
python ~/github/sness23/spacemouse/spacemouse.py --target broker://127.0.0.1:11001/input.spacemouse

# Optional: ChimeraX consumer (from your other Claude session, inside ChimeraX)
runscript "/home/sness/data/dev/broker/clients/chimerax/chimerax_broker.py"
```

Verified working 2026-05-08: HID input fans out to two smol6 windows mirroring each other in real time. Latency feels indistinguishable from the direct-WS baseline that existed before the broker.

## Related external

- `~/github/sness23/zbroker0/` — original prototype. Inherited the SPSC ring + memfd pattern.
- `~/data/vaults/docs/ARCH-broker.md`, `PLAN-broker.md` — early-2026 design docs (now superseded by this repo).
- `~/data/vaults/docs/GRANT-ideas-ch13-planetar.md` — DND IDEaS CH13 grant where the broker is the spine of the proposed platform.
