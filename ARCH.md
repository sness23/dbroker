# Architecture

This is the *why* document. For the *what* (single-page reference), see [`OVERVIEW.md`](OVERVIEW.md).

## One-page picture

```
producers                      broker (C, single process, single thread)              consumers
─────────                      ────────────────────────────────────                   ─────────

zknobs.py     ─tcp/11001 ────► pub-in ┐                                  tcp/11002 ┐
                                      │                                  tcp/11002 ├─► broker-relay #1 ─ws──► smol6 main
spacemouse.py ─tcp/11001 ────► pub-in ┤                                  tcp/11002 ├─► broker-relay #2 ─ws──► smol6 side
                                      │   ┌────────────────────────┐    tcp/11002 ├─► broker-tail (debug print)
(any UDP pub) ─udp/11003 ────► pub-in ┼──►│  parse + topic-match   │    tcp/11002 ├─► broker-record (.brec)
                                      │   │  + per-sub send queue  │──►            │
SHM publisher ─SHM ring──────► pub-in ┤   │  (drop-oldest @ 1 MiB) │    SHM ring ──┼─► ChimeraX (chimerax_broker.py)
(bench-prod /                         │   └────────────────────────┘    SHM ring ──┴─► bench-consumer
 zknobs --target broker-shm:// ...)   │                                              
                                      └─ epoll loop wakes on:                       
                                         • tcp listener accept                      
                                         • client read / write                      
                                         • udp recvfrom                             
                                         • SHM eventfd (per-PUB ring)               
                                         • SHM sub unix-socket EOF                  
```

## Module split (`src/`)

The broker is small enough that everything except framing and the SHM ring header lives in `broker.c`. Splitting further would be premature.

| File | Lines | Job |
|------|------|-----|
| `broker.c` | ~700 | `main`, signal handling, epoll loop, all client lifecycle (TCP pub-in, TCP sub-out, UDP, SHM handshake/dispatch), per-sub send queue, drop-oldest backpressure, frame dispatch + cross-transport fan-out |
| `frame.c` / `frame.h` | ~80 | v1 wire-frame encode/decode with bounds checks against `FRAME_MAX_LEN` and the version byte |
| `shm.c` / `shm.h` | ~30 | SPSC ring header layout (3 cache lines), `shm_ring_init`, `shm_ring_check`, slot index helper |
| `log.h` | ~20 | Timestamped stderr logging macros (INFO/WARN/ERR), pedantic-clean variadic |

Single binary, single process, single thread. Event loop is `epoll`-based on Linux. The SHM transport plumbs each PUB-side `eventfd` into the same `epoll` set, so SHM doesn't need its own loop.

The broker **never inspects payloads**. Topics are routing keys; payload bytes are opaque.

## Tools (`tools/`)

| Tool | Lang | Job |
|------|------|-----|
| `broker-tail` | C | Subscribe to one or more topics, pretty-print frames to stdout. Debug eyeball. Hex-dumps non-printable payloads. |
| `broker-relay` | Python | Subscribe (TCP) to one or more topics, hold a WebSocket to a smol6, forward UTF-8 payloads verbatim. Reconnects either side on drop. Default subscribes to `input.knobs` + `input.spacemouse` and forwards to `ws://127.0.0.1:8889`. |
| `broker-record` | Python | Subscribe to topics, write `[u64 ns][u32 len][frame]` per-entry to a binary `.brec` file. `--duration N` for self-terminating capture. |
| `broker-replay` | Python | Read a `.brec`, open a TCP publisher to the broker, replay frames at original timing. `--speed N` scales; `--once-fast` ignores timestamps. |

## Bench (`bench/`)

Two C binaries plus a shell driver. See [`BENCHMARK.md`](BENCHMARK.md) for methodology and current numbers.

| Component | Job |
|-----------|-----|
| `bench-producer` | Generate timestamped 16-byte payloads. Modes: `raw-shm` (broker bypassed; producer is the SCM_RIGHTS server) and `broker-shm` (publish via the broker's SHM listener). Measurements: `one-way` (consumer measures), `ping-pong` (producer measures RTT/2), or both. Sequence numbers in payload allow ping-pong to discard stale echoes. |
| `bench-consumer` | Symmetric. Reads frames from its ring; one-way: subtract producer timestamp from now; ping-pong: re-emit the payload on an echo ring. |
| `raw-shm.{h,c}` | Side-channel for raw-SHM mode: producer `raw_shm_serve()` creates n rings + eventfds, listens on a Unix socket, sends fds via SCM_RIGHTS. Plus `broker_shm_connect()` for broker-mediated mode (speaks the broker's handshake). |
| `bench-common.h` | `now_ns()`, percentile/qsort summary, `pin_to_core()`, frame encode helper. Header-only. |
| `run.sh` | Records sysinfo (uname/lscpu/governor/mem/commit) to `bench/results/<timestamp>/sysinfo.txt`, taskset-pins producer + consumer to specified cores, runs both modes in sequence, prints summary lines. |

## Python clients (`clients/python/broker_client.py`)

| Class | Transport | Direction |
|-------|-----------|-----------|
| `BrokerPublisher` | TCP 11001 | Send framed bytes |
| `BrokerUdpPublisher` | UDP 11003 | Fire-and-forget; one datagram = one frame |
| `BrokerShmPublisher` | SHM (memfd ring + eventfd) | Sole writer of its ring; broker reads |
| `BrokerSubscriber` | TCP 11002 | Iterator yielding `(topic, payload)` tuples |
| `BrokerShmSubscriber` | SHM | Same iterator interface; broker writes, we read |
| `parse_target(url)` | n/a | Parses `ws://...`, `broker://...`, `broker-shm:///TOPIC` into a NamedTuple |

`encode_frame(topic, payload)` is exposed for tools that want to manipulate wire bytes directly (e.g. `broker-record` writing to disk).

The SHM clients depend on x86 TSO memory ordering for the SPSC ring's `write_seq` / `read_seq` publication; documented in the module docstring. Won't work correctly on weakly-ordered architectures without explicit barriers.

## Why these splits

- **Single broker process.** Cross-transport fan-out is in-process; no IPC between transports needed; no shared state to lock across processes. The whole epoll loop fits in one `broker.c`.
- **Single epoll thread.** Simpler reasoning, no locks. Throughput is already in the millions of msg/sec; multi-thread is only worth it if a real load hits that ceiling.
- **C only for broker + bench.** The relay is ~30 lines of "subscribe, forward, reconnect"; recorder/replay is file I/O. Don't pay C costs where they don't buy us anything. The bench needs C to defend the latency claim.
- **Bench has its own binaries with their own ring code.** That way the raw-shm headline (~150 ns p50) is a defensible claim *about the SPSC ring primitive* the broker uses, not a cherry-picked broker measurement. The broker-mediated number tells the truth about what *we* built (~1.7 µs ping-pong / hop).
- **Topics are routing keys; transports are just pipes.** A SHM publisher's frames reach a TCP subscriber and vice versa, because dispatch matches on `(topic == sub.topic)` regardless of who put it on what wire.

## What lives outside this repo

- **Producers** (`zknobs.py`, `spacemouse.py`) — own GitHub repos. Each grew a `--target` flag (Phase 2 + 5c) that routes to `ws://`, `broker://`, or `broker-shm:///`. Default is broker-via-TCP; `ws://` keeps the original direct-WS path working when the broker isn't running.
- **smol6** (`~/github/sness23/smol6`) — Electron app. Original WS server on port 8889 is unchanged — the relay impersonates the producers that used to connect directly. Phase-7 (mirror) added env-var support (`SMOL_HTTP_PORT`, `SMOL_WS_PORT`, `SMOL_USER_DATA_DIR`) and a `npm run dev:side` script so a second instance can run on `9888`/`9889` with its own Chromium profile.
- **ChimeraX** (`~/github/sness23/ChimeraX`) — driven from inside ChimeraX via `~/data/dev/broker/clients/chimerax/chimerax_broker.py`, which uses `BrokerSubscriber`. Pure consumer; no broker change needed.

## Lifecycle / ops

- Foreground process; logs to stderr. Ctrl-C is the shutdown signal.
- No daemonization in v1. No config file. All settings are compile-time or env-var.
- Run order: broker → consumers → producers. Reverse on shutdown for cleanest logs.
- pm2 / systemd unit is sketched but not built. Add when you stop tmux-ing the broker.
- The SHM Unix socket (`/tmp/broker.sock`) is unlinked on exit; binding fails noisily if a stale socket exists from a crashed prior run, in which case `rm /tmp/broker.sock` and restart.

## Test coverage

`make test` runs five Python test files (12 assertions) covering:

| File | What |
|------|------|
| `test/smoke.py` | TCP pub/sub fan-out, ordering, multi-topic |
| `test/test_client.py` | `parse_target`, `encode_frame`, TCP pub/sub round-trip, UDP→TCP cross-transport |
| `test/test_relay.py` | broker → relay → fake WS server end-to-end |
| `test/test_shm.py` | SHM↔TCP, TCP↔SHM, SHM↔SHM round-trips |
| `test/test_record_replay.py` | record → file parse + assert → fresh broker → replay → subscriber sees identical bytes |

The bench is exercised manually via `bench/run.sh`; it's not part of CI.
