# broker

A small, local-first message broker. Single C process, three transports (TCP / UDP / shared memory), pub/sub across named topics. Reference design — descended from `zbroker0`, intended to be the spine that `planetar` will build on.

## Status

| Phase | Status | Deliverable |
|-------|--------|-------------|
| 0 | done | Repo, protocol spec, architecture doc, benchmark methodology |
| 1 | done | TCP-only broker + `broker-tail` CLI |
| 2 | done | `zknobs` + `spacemouse` `--target` flag, `broker_client.py` |
| 3 | done | Python relay → smol6; end-to-end test in place |
| 4 | done | UDP transport (publish-only) + cross-transport fan-out test |
| 5a | done | SHM transport (SPSC ring + memfd + eventfd via SCM_RIGHTS) |
| 5b | done | Bench harness (raw + broker-mediated, one-way + ping-pong, run.sh driver) |
| 5c | done | `broker-shm://` target in zknobs/spacemouse |
| 6 | done | `broker-record` + `broker-replay` (binary `.brec` format, --speed, --once-fast) |
| 7 | not started | Mirror smol6, OBS overlay |

## Layout

```
src/             broker source (C)
tools/           broker-tail, broker-relay (Python), other CLIs
bench/           bench-producer, bench-consumer
clients/python/  broker_client.py — Python publisher library
test/            integration tests
docs/            additional design notes
PROTOCOL.md      wire frame and handshake
ARCH.md          high-level architecture
BENCHMARK.md     latency methodology
```

## Python client

`clients/python/broker_client.py` is the canonical Python library — `BrokerPublisher` for v1, plus `parse_target()` that handles both `ws://...` and `broker://...` URLs.

Producers in other repos (e.g. `zknobs`, `spacemouse`) import it via:

```python
try:
    from broker_client import BrokerPublisher, BrokerTarget, parse_target
except ImportError:
    sys.path.insert(0, os.path.expanduser("~/data/dev/broker/clients/python"))
    from broker_client import BrokerPublisher, BrokerTarget, parse_target
```

This means the broker repo must live at `~/data/dev/broker/` (or `clients/python/` must otherwise be on the producer's `PYTHONPATH`).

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

Topics are dynamic: any UTF-8 byte string up to 65535 bytes. Subscribers register at connect time.

## Running the full system

The broker fans every input event out to as many consumers as you start. The current consumer roster:

| Consumer | What it does | How |
|----------|--------------|-----|
| smol6 (main) | Molecular viewer on default WS port 8889 | `tools/broker-relay --ws-url ws://127.0.0.1:8889` |
| smol6 (side) | A second smol6 window on 9889 — same input, mirrored | `tools/broker-relay --ws-url ws://127.0.0.1:9889` |
| ChimeraX | Native ChimeraX 6-DOF + knob driver | `clients/chimerax/chimerax_broker.py` (run from inside ChimeraX) |
| `broker-tail` | Debug eyeball | `tools/broker-tail input.knobs input.spacemouse` |
| `broker-record` | Session capture | `tools/broker-record session.brec --topic input.knobs --topic input.spacemouse` |

Typical "main + side smol6 + ChimeraX" setup:

```bash
# 1. broker (must be first)
~/data/dev/broker/src/broker

# 2. smol6 main (default ports 8888/8889)
cd ~/github/sness23/smol6 && npm run dev

# 3. smol6 side (ports 9888/9889, separate Chromium profile, Vite on 5174)
cd ~/github/sness23/smol6 && npm run dev:side
# (alternatively: ./smol-side runs the packaged AppImage with the same env)

# 4. one relay per smol6 instance
~/data/dev/broker/tools/broker-relay --ws-url ws://127.0.0.1:8889
~/data/dev/broker/tools/broker-relay --ws-url ws://127.0.0.1:9889

# 5. ChimeraX consumer (from inside ChimeraX command line)
runscript "/home/sness/data/dev/broker/clients/chimerax/chimerax_broker.py"

# 6. producers
python ~/github/sness23/zknobs/zknobs.py     --target broker://127.0.0.1:11001/input.knobs
python ~/github/sness23/spacemouse/spacemouse.py --target broker://127.0.0.1:11001/input.spacemouse
```

Adding more consumers requires no broker changes — they just `BrokerSubscriber("127.0.0.1", 11002, [topics])` (Python) or speak the protocol directly.

## Related

- `~/github/sness23/zbroker0/` — original prototype this descends from
- `~/data/vaults/docs/ARCH-broker.md`, `PLAN-broker.md` — earlier design docs (Mar 2026)
- `~/github/sness23/zknobs/`, `~/github/sness23/spacemouse/`, `~/github/sness23/smol6/` — first integration
