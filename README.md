# broker

A small, local-first message broker. Single C process, three transports (TCP / UDP / shared memory), pub/sub across named topics. Reference design — descended from `zbroker0`, intended to be the spine that `planetar` will build on.

**v1 is complete and in active use.** zknobs + spacemouse → broker → mirrored smol6 windows + ChimeraX, end-to-end. Working benchmark (raw ring p50 ≈ 150 ns; broker-mediated ping-pong ≈ 1.7 µs).

For the full picture in one document, read [`OVERVIEW.md`](OVERVIEW.md).

## Layout

```
src/             broker source (C) — broker.c, frame.{h,c}, shm.{h,c}, log.h
tools/           broker-tail (C), broker-relay / broker-record / broker-replay (Python)
bench/           bench-producer, bench-consumer, raw-shm.{h,c}, run.sh
clients/python/  broker_client.py — Publisher / Subscriber / SHM variants
clients/chimerax/  chimerax_broker.py — ChimeraX-side subscriber
test/            5 test files, 12 assertions
OVERVIEW.md      single-page reference (start here)
PROTOCOL.md      wire frame and handshake
ARCH.md          module split and design rationale
BENCHMARK.md     latency methodology + numbers
```

## Build

```bash
make           # broker + tools + bench
make test      # smoke + client + relay + shm + record/replay
make clean
```

Requires a recent gcc on Linux (epoll, memfd_create, eventfd, SCM_RIGHTS).

## Run (minimal)

```bash
./src/broker                                     # foreground; logs to stderr
./tools/broker-tail input.knobs                  # subscribe + pretty-print
./tools/broker-relay --verbose                   # subscribe + forward to ws://127.0.0.1:8889
./bench/run.sh --duration 5                      # latency benchmark
```

## Run (full chain — mirrored smol6)

See OVERVIEW.md "Quick start". Roughly: broker → main smol6 (`npm run dev`) → side smol6 (`npm run dev:side`) → two `broker-relay` processes → producers (`zknobs`, `spacemouse` with `--target broker://...`).

## Python client

`clients/python/broker_client.py` is the canonical Python library. Producers and consumers in other repos import it via:

```python
try:
    from broker_client import BrokerPublisher, BrokerSubscriber, parse_target
except ImportError:
    sys.path.insert(0, os.path.expanduser("~/data/dev/broker/clients/python"))
    from broker_client import BrokerPublisher, BrokerSubscriber, parse_target
```

This means the broker repo must live at `~/data/dev/broker/` (or `clients/python/` must otherwise be on the producer's `PYTHONPATH`).

Available classes: `BrokerPublisher` (TCP), `BrokerUdpPublisher` (UDP), `BrokerShmPublisher` (SHM), and the matching `BrokerSubscriber` / `BrokerShmSubscriber`.

## Topics in current use

- `input.knobs` — events from `zknobs` (Midi Fighter Twister)
- `input.spacemouse` — events from `spacemouse` (3Dconnexion via spacenavd)

Topics are dynamic UTF-8 strings (max 64 KiB). New ones become real the first time someone subscribes or publishes.

## Milestones

| | Delivered |
|---|---|
| 0 | Repo skeleton, protocol spec, architecture, benchmark methodology |
| 1 | TCP-only broker + `broker-tail` CLI |
| 2 | `--target broker://` flag in zknobs/spacemouse + `BrokerPublisher` |
| 3 | Python relay → smol6 + end-to-end test |
| 4 | UDP transport + cross-transport fan-out |
| 5a | SHM transport (SPSC ring, memfd, eventfd, SCM_RIGHTS) |
| 5b | Bench harness (4 numbers: raw + broker × one-way + ping-pong) |
| 5c | `broker-shm://` target in zknobs/spacemouse |
| 6 | `broker-record` + `broker-replay` (.brec format, --speed, --once-fast) |
| 7 (mirror) | Two-smol6 mirror via `npm run dev:side` (smol6 env-var support) |

Optional next steps (when a real trigger arrives): stats endpoint, wildcard topics, systemd/pm2 service files, OBS overlay consumer, cross-host operation with auth.

## Related

- `~/github/sness23/zbroker0/` — original prototype this descends from
- `~/data/vaults/docs/ARCH-broker.md`, `PLAN-broker.md` — earlier design docs (Mar 2026)
- `~/github/sness23/zknobs/`, `~/github/sness23/spacemouse/`, `~/github/sness23/smol6/`, `~/github/sness23/ChimeraX/` — producer + consumer repos
