# Architecture

## One-page picture

```
                                   ┌────────────────────────────────────┐
                                   │           broker (C)               │
                                   │                                    │
   zknobs.py ──TCP 11001──────────►│ pub-in   ┌─────────────┐           │
                                   │   ┌─────►│  topic      │           │
   spacemouse.py ──TCP 11001──────►│   │      │  registry   │           │
                                   │   │      │  + sub list │           │
   bench-producer ──SHM ring──────►│ pub-in   └──────┬──────┘           │
                                   │   │             │ fan-out          │
                                   │   │             ▼                  │
                                   │   │      ┌─────────────┐           │
                                   │   └─────►│  per-sub    │──TCP 11002┼──► broker-relay (Python)
                                   │          │  send queue │           │     ──WS 8889──► smol6
                                   │          │             │──TCP 11002┼──► broker-tail (debug)
                                   │          │             │           │
                                   │          │             │──SHM ring─┼──► bench-consumer
                                   │          └─────────────┘           │
                                   │                                    │
                                   │   listeners: TCP 11001/11002,      │
                                   │              UDP 11003,            │
                                   │              /tmp/broker.sock      │
                                   └────────────────────────────────────┘
```

## Components

### Core (C — `src/`)

| Module | Job |
|--------|-----|
| `broker.c` | `main()`, signal handling, event loop |
| `frame.c` | Parse / serialize the v1 wire frame |
| `topic.c` | Topic registry, per-topic subscriber lists |
| `tcp.c` | TCP pub-in (11001) + sub-out (11002) listeners |
| `udp.c` | UDP pub-in (11003) listener (Phase 4) |
| `shm.c` | SHM ring + handshake (Phase 5) |
| `dispatch.c` | Cross-transport fan-out logic |
| `log.c` | Structured logging to stderr |

Single binary, single process, single thread (initially). Event loop is `epoll`-based on Linux. The SHM transport uses `eventfd` for wakeup, plumbed into the same `epoll` set.

The broker **never inspects payloads**. Topics are routing keys; payloads are opaque bytes.

### Tools (`tools/`)

| Tool | Lang | Job |
|------|------|-----|
| `broker-tail` | C | Subscribe to one or more topics, pretty-print frames to stdout. Debug eyeball. |
| `broker-relay` | Python | Subscribe to `input.knobs` + `input.spacemouse`, forward payloads as-is over WS to `ws://127.0.0.1:8889`. |
| `broker-record` | Python (later) | Subscribe + write timestamped frames to disk. |
| `broker-replay` | Python (later) | Read recorded file, publish at original timing. |

### Bench (`bench/`)

Two binaries plus a driver script. See `BENCHMARK.md` for methodology.

| Binary | Job |
|--------|-----|
| `bench-producer` | Generate timestamped frames at high rate; supports `--mode raw-shm` (broker bypassed, direct ring) and `--mode broker-shm` (publish via broker). |
| `bench-consumer` | Read frames, compute one-way latency from in-payload timestamp; can also echo for ping-pong RTT mode. |
| `run.sh` | Spawn both, pin to CPUs, collect output, print summary. |

## Why these splits

- **Single broker process** keeps cross-transport fan-out atomic. No IPC between transports needed, no shared state to lock across processes.
- **C only for the broker and bench**. Everything else is Python — the relay is ~30 lines, recorder/replay is file I/O. Don't pay C costs where they don't buy us anything.
- **Bench has its own binaries** so we can claim a defensible nanosecond number against the same broker code that serves the HID path. Raw-SHM mode reproduces the zbroker0 headline; broker-mediated mode tells the truth about what we built.
- **Producers and the broker are decoupled by topic name**, not by transport. A `bench-producer` running over SHM and a `broker-tail` over TCP can observe each other.

## What lives outside this repo

- The **producers** (`zknobs.py`, `spacemouse.py`) live in their own GitHub repos. Phase 2 adds a `--target broker://...` flag to each. They keep working with `--target ws://...` (today's behavior) when the broker isn't running.
- The **consumer** (smol6) is unchanged. The relay impersonates today's direct WS producer.

## Lifecycle / ops

- Foreground process; logs to stderr. No daemonization in v1.
- pm2 is a possibility later if we want auto-restart, but for the dev broker we run it under `tmux` or by hand.
- No config file in v1. All knobs are command-line flags or compile-time constants. Add a config file when we have something worth configuring.
