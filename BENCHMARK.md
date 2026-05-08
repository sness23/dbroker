# Benchmark Methodology

The "nanosecond broker" claim has to be reproducible and honest. This file says exactly what we measure, how, and what the numbers mean.

## What we measure

Two scopes, two methods, four numbers per run.

### Scope

**Raw SHM ring** — `bench-producer` and `bench-consumer` share a memory-mapped ring directly. The broker is not on the hot path. Reproduces the zbroker0 headline (~80–140 ns p50 on the dev box, 2026-04-24).

**Broker-mediated SHM** — `bench-producer` publishes via the broker over the SHM transport; `bench-consumer` subscribes via SHM. Measures what *our broker* costs on top of the raw ring. This is the number that represents the actual product.

### Method

**One-way** — Producer writes `CLOCK_MONOTONIC` at the start of each frame's payload. Consumer reads, calls `CLOCK_MONOTONIC` again, subtracts. Valid because both processes see the same monotonic clock on a single host.

**Ping-pong RTT** — Consumer reads, immediately publishes the same payload back (different topic). Producer reads its echo, computes round-trip, divides by two. Doesn't depend on shared-clock semantics — both reads happen on the producer's clock.

If one-way and ping-pong/2 agree to within noise, the claim is well-grounded. If they disagree meaningfully, dig in before publishing the number.

## Output format

```
$ ./bench/run.sh --duration 5

==> raw-shm (producer pin=2, consumer pin=4, duration=5s)
--- consumer one-way ---
label                     count    p50ns    p90ns    p99ns   p99.9ns    max_ns  dropped
raw-shm one-way         1000019      151      203      490     24647     74190        0
--- producer ping-pong ---
label                     count    p50ns    p90ns    p99ns   p99.9ns    max_ns  dropped
raw-shm ping-pong       1000000      236      322      468      2458   1957260     4105

==> broker-shm (producer pin=2, consumer pin=4, duration=5s)
broker-shm one-way       540K     3.6 µs   4.7 µs  13.6 µs   ...        ...        0
broker-shm ping-pong     421K     1.7 µs   2.4 µs   4.1 µs   ...        ...     4108
```

Numbers shown above are from a representative dev-box run on 2026-05-07. The exact figures depend on hardware, kernel version, and concurrent load.

**Headline numbers we cite:**
- **Raw SPSC ring p50: ~150 ns one-way** — same order as the zbroker0 result this descends from.
- **Broker-mediated p50: ~1.7 µs ping-pong (RTT/2)** — what one full hop through the broker costs.

The ~4096 `dropped` count at the start of every ping-pong run is the post-one-way drain (one ring's worth of stale echoes from the previous phase). After those, ping-pong measurements are clean. To skip this entirely, run the bench with `--measure ping-pong` (single phase) instead of `--measure both`.

Why broker-shm one-way (3.6 µs) > broker-shm ping-pong/2 (1.7 µs): one-way at full producer rate exercises the broker under load (eventfd queue depth grows). Ping-pong is naturally request-response and the broker never queues. The ping-pong number is closer to the "true" per-hop cost.

## Reproducibility checklist

For a number to be quotable, the run must record:

- Hostname + kernel version (`uname -a`).
- CPU model + frequency governor (`lscpu`, `cpupower frequency-info`).
- Whether `bench-producer` and `bench-consumer` were pinned (`taskset -c`) and to which cores. Default: same socket, different physical cores, no SMT siblings.
- Whether the bench process was running under `chrt -f 50` or normal scheduling.
- Whether the system was otherwise idle (`uptime`, top consumers).
- Compiler + flags (`gcc --version`, `CFLAGS`).
- Broker version (commit hash).

`run.sh` records all of these into a JSON sidecar next to the textual output, so historical runs stay comparable.

## Things that will mess up the number

In rough descending order of impact:

1. CPU frequency scaling — pin governor to `performance` before benchmarking.
2. SMT siblings sharing L1 — pin to physical cores only.
3. Other processes — close the browser, stop background sync.
4. Compiled with `-O0` instead of `-O2` or `-O3`.
5. `printf` inside the hot path — bench should buffer and dump samples after the run, never during.
6. `clock_gettime(CLOCK_MONOTONIC)` itself — typically ~25 ns on modern x86. We can subtract a measured per-call cost if we want a tighter floor number; document if we do.

## Non-goals

- We are not benchmarking TCP or UDP transports for headline numbers. Both are reported in CI for regression purposes only.
- We do not benchmark with the WAL on (there is no WAL in v1).
- We do not currently benchmark multiple subscribers; the bench is single-producer / single-consumer.
