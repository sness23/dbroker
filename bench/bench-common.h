#ifndef BROKER_BENCH_COMMON_H
#define BROKER_BENCH_COMMON_H

/* Shared bits between bench-producer and bench-consumer. */

#include <errno.h>
#include <sched.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <time.h>

#include "../src/shm.h"
#include "../src/frame.h"

#define BENCH_DEFAULT_SOCK     "/tmp/broker-bench.sock"
#define BENCH_DEFAULT_TOPIC    "bench.req"
#define BENCH_DEFAULT_ECHO     "bench.echo"
#define BENCH_DEFAULT_SAMPLES  (1u * 1000u * 1000u)
#define BENCH_DEFAULT_DURATION 5

/* The bench payload. Always 16 bytes, packed inside the v1 frame's payload.
 *  - timestamp_ns: CLOCK_MONOTONIC nanoseconds when producer published
 *  - sequence:     monotonic counter, lets the consumer detect drops
 */
typedef struct {
    uint64_t timestamp_ns;
    uint64_t sequence;
} bench_payload_t;

static inline uint64_t now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static int _cmp_u64(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}

/* In-place sort + percentile from a u64 sample buffer. */
static inline uint64_t pctile(uint64_t *samples, size_t n, double p) {
    if (n == 0) return 0;
    size_t idx = (size_t)((double)(n - 1) * p);
    return samples[idx];
}

static inline void print_stats(const char *label, uint64_t *samples,
                               size_t n, uint64_t dropped) {
    if (n == 0) {
        printf("%-20s no samples (dropped=%llu)\n",
               label, (unsigned long long)dropped);
        return;
    }
    qsort(samples, n, sizeof samples[0], _cmp_u64);
    uint64_t p50  = pctile(samples, n, 0.50);
    uint64_t p90  = pctile(samples, n, 0.90);
    uint64_t p99  = pctile(samples, n, 0.99);
    uint64_t p999 = pctile(samples, n, 0.999);
    uint64_t mx   = samples[n - 1];
    /* Header is printed once by the caller. */
    printf("%-20s %10zu  %7llu  %7llu  %7llu  %8llu  %8llu  %7llu\n",
           label, n,
           (unsigned long long)p50, (unsigned long long)p90,
           (unsigned long long)p99, (unsigned long long)p999,
           (unsigned long long)mx, (unsigned long long)dropped);
}

static inline void print_stats_header(void) {
    printf("%-20s %10s  %7s  %7s  %7s  %8s  %8s  %7s\n",
           "label", "count", "p50ns", "p90ns", "p99ns",
           "p99.9ns", "max_ns", "dropped");
}

/* Build a v1 frame containing a bench_payload_t. The buffer must hold at
 * least frame_wire_size(topic_len, sizeof(bench_payload_t)) bytes. */
static inline ssize_t bench_encode_frame(uint8_t *buf, size_t bufcap,
                                         const char *topic, uint16_t topic_len,
                                         uint64_t timestamp_ns,
                                         uint64_t sequence) {
    bench_payload_t pl = { .timestamp_ns = timestamp_ns, .sequence = sequence };
    return frame_encode(buf, bufcap, topic, topic_len,
                        (const uint8_t *)&pl, sizeof pl);
}

/* Pin the calling thread to a single CPU. core < 0 means no-op. */
static inline void pin_to_core(int core) {
    if (core < 0) return;
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(core, &set);
    if (sched_setaffinity(0, sizeof set, &set) < 0) {
        fprintf(stderr, "warning: pin_to_core(%d) failed: %s\n",
                core, strerror(errno));
    }
}

#endif
