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
$ ./bench/run.sh --duration 10 --rate max

scope            method     count       p50      p90      p99      max     dropped
raw-shm          one-way    8421003     91 ns   118 ns   210 ns   4.1 µs   0
raw-shm          ping-pong  8398201    104 ns   140 ns   244 ns   3.7 µs   0
broker-shm       one-way    7902110    340 ns   480 ns   1.1 µs   12 µs    0
broker-shm       ping-pong  7895044    362 ns   510 ns   1.2 µs    9 µs    0
```

The headline number we cite externally is **`broker-shm` one-way p50** — that's what the broker actually delivers under realistic use. The `raw-shm` row is reported alongside as the floor.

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
