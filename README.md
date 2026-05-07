# broker

A small, local-first message broker. Single C process, three transports (TCP / UDP / shared memory), pub/sub across named topics. Reference design — descended from `zbroker0`, intended to be the spine that `planetar` will build on.

## Status

**Phase 0** (in progress) — repo skeleton and protocol spec. No compiled code yet.

| Phase | Status | Deliverable |
|-------|--------|-------------|
| 0 | in progress | Repo, protocol spec, architecture doc, benchmark methodology |
| 1 | not started | TCP-only broker + `broker-tail` CLI |
| 2 | not started | `zknobs` + `spacemouse` `--target` flag |
| 3 | not started | Python relay → smol6; end-to-end working |
| 4 | not started | UDP transport |
| 5 | not started | SHM transport (port from zbroker0) |
| 6 | not started | Recorder + replay |
| 7 | not started | Mirror smol6, OBS overlay |

## Layout

```
src/        broker source (C)
tools/      broker-tail, broker-relay (Python), other CLIs
bench/      bench-producer, bench-consumer
docs/       additional design notes
PROTOCOL.md wire frame and handshake
ARCH.md     high-level architecture
BENCHMARK.md latency methodology
```

## Build

```
make           # builds everything
make broker    # broker only
make bench     # bench tools only
make clean
```

(Makefile is a stub today; gets filled in during Phase 1.)

## Running

```
./broker                  # foreground; binds TCP 11001/11002, UDP 11003, /tmp/broker.sock
./tools/broker-tail input.knobs
./tools/broker-relay      # Python; subscribes and forwards to smol6 ws://127.0.0.1:8889
./bench/run.sh            # latency benchmark
```

## Topics

Two named topics for the first integration:

- `input.knobs` — events from `zknobs` (Midi Fighter Twister)
- `input.spacemouse` — events from `spacemouse` (3Dconnexion via spacenavd)

Topics are dynamic: any UTF-8 byte string up to 255 bytes. Subscribers register at connect time.

## Related

- `~/github/sness23/zbroker0/` — original prototype this descends from
- `~/data/vaults/docs/ARCH-broker.md`, `PLAN-broker.md` — earlier design docs (Mar 2026)
- `~/github/sness23/zknobs/`, `~/github/sness23/spacemouse/`, `~/github/sness23/smol6/` — first integration
