/* bench-producer: drives the bench producer side.
 *
 * One-way mode: publishes timestamped frames at --rate Hz; the consumer is
 *   the one that reports latency (it subtracts our timestamp from its read
 *   time).
 *
 * Ping-pong mode: publishes a frame, waits for the consumer's echo, records
 *   RTT/2 as the latency sample. We are the timer.
 *
 *   --mode raw-shm     (default) — we are the SCM_RIGHTS server; consumer connects.
 *   --mode broker-shm  — we connect to the broker as PUB (req) [+ SUB (echo)].
 */

#include <errno.h>
#include <fcntl.h>
#include <getopt.h>
#include <sched.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "bench-common.h"
#include "raw-shm.h"

#define BROKER_SOCK "/tmp/broker.sock"

enum mode    { MODE_RAW, MODE_BROKER };
enum measure { MEAS_ONEWAY, MEAS_PINGPONG, MEAS_BOTH };

static struct {
    enum mode    mode;
    enum measure measure;
    int          duration_sec;
    int          rate_hz;
    const char  *topic;
    const char  *echo_topic;
    const char  *shm_sock;
    int          pin_core;
    size_t       max_samples;
} opt = {
    .mode = MODE_RAW, .measure = MEAS_BOTH,
    .duration_sec = BENCH_DEFAULT_DURATION,
    .rate_hz = 200000,
    .topic = BENCH_DEFAULT_TOPIC, .echo_topic = BENCH_DEFAULT_ECHO,
    .shm_sock = BENCH_DEFAULT_SOCK,
    .pin_core = -1, .max_samples = BENCH_DEFAULT_SAMPLES,
};

static volatile sig_atomic_t g_stop = 0;
static void on_sig(int s) { (void)s; g_stop = 1; }

static void usage(void) {
    fprintf(stderr,
        "bench-producer [opts]\n"
        "  --mode {raw-shm|broker-shm}     default raw-shm\n"
        "  --measure {one-way|ping-pong|both}  default both\n"
        "  --duration N                    seconds, default 5\n"
        "  --rate N                        target Hz for one-way, default 200000\n"
        "  --topic NAME                    default %s\n"
        "  --echo-topic NAME               default %s\n"
        "  --shm-sock PATH                 raw-shm side-channel, default %s\n"
        "  --pin CORE                      pin to CPU core; default off\n"
        "  --samples N                     ping-pong sample buffer cap, default 1M\n",
        BENCH_DEFAULT_TOPIC, BENCH_DEFAULT_ECHO, BENCH_DEFAULT_SOCK);
}

static void parse_args(int argc, char **argv) {
    static struct option lo[] = {
        {"mode", required_argument, 0, 'm'},
        {"measure", required_argument, 0, 's'},
        {"duration", required_argument, 0, 'd'},
        {"rate", required_argument, 0, 'r'},
        {"topic", required_argument, 0, 't'},
        {"echo-topic", required_argument, 0, 'e'},
        {"shm-sock", required_argument, 0, 'k'},
        {"pin", required_argument, 0, 'p'},
        {"samples", required_argument, 0, 'n'},
        {"help", no_argument, 0, 'h'},
        {0,0,0,0}
    };
    int c;
    while ((c = getopt_long(argc, argv, "m:s:d:r:t:e:k:p:n:h", lo, NULL)) != -1) {
        switch (c) {
        case 'm':
            if      (!strcmp(optarg, "raw-shm"))    opt.mode = MODE_RAW;
            else if (!strcmp(optarg, "broker-shm")) opt.mode = MODE_BROKER;
            else { fprintf(stderr, "bad --mode %s\n", optarg); exit(2); }
            break;
        case 's':
            if      (!strcmp(optarg, "one-way"))   opt.measure = MEAS_ONEWAY;
            else if (!strcmp(optarg, "ping-pong")) opt.measure = MEAS_PINGPONG;
            else if (!strcmp(optarg, "both"))      opt.measure = MEAS_BOTH;
            else { fprintf(stderr, "bad --measure %s\n", optarg); exit(2); }
            break;
        case 'd': opt.duration_sec = atoi(optarg); break;
        case 'r': opt.rate_hz      = atoi(optarg); break;
        case 't': opt.topic        = optarg; break;
        case 'e': opt.echo_topic   = optarg; break;
        case 'k': opt.shm_sock     = optarg; break;
        case 'p': opt.pin_core     = atoi(optarg); break;
        case 'n': opt.max_samples  = (size_t)atoll(optarg); break;
        case 'h': usage(); exit(0);
        default:  usage(); exit(2);
        }
    }
}

/* --------------------- ring access helpers --------------------- */

static inline void ring_publish(raw_shm_endpoint_t *ep,
                                const uint8_t *frame, uint32_t frame_len) {
    shm_ring_header_t *h = (shm_ring_header_t *)ep->ring;
    uint64_t seq = h->write_seq;
    shm_slot_t *slot = shm_slot_at(ep->ring, seq);
    memcpy(slot->payload, frame, frame_len);
    slot->wire_len = frame_len;
    __atomic_store_n(&h->write_seq, seq + 1, __ATOMIC_RELEASE);
    uint64_t one = 1;
    ssize_t _w = write(ep->eventfd, &one, sizeof one); (void)_w;
}

static inline int ring_try_read(raw_shm_endpoint_t *ep, uint64_t *seq_io,
                                uint8_t *out, uint32_t *out_len) {
    shm_ring_header_t *h = (shm_ring_header_t *)ep->ring;
    uint64_t wseq = __atomic_load_n(&h->write_seq, __ATOMIC_ACQUIRE);
    if (*seq_io >= wseq) return 0;
    /* Cap for the consumer side: detect overflow */
    if (wseq - *seq_io > SHM_SLOT_COUNT) {
        *seq_io = wseq - SHM_SLOT_COUNT;   /* skip */
    }
    shm_slot_t *slot = shm_slot_at(ep->ring, *seq_io);
    uint32_t wl = slot->wire_len;
    if (wl == 0 || wl > sizeof slot->payload) {
        (*seq_io)++;
        return -1;
    }
    memcpy(out, slot->payload, wl);
    *out_len = wl;
    (*seq_io)++;
    __atomic_store_n(&h->read_seq, *seq_io, __ATOMIC_RELEASE);
    return 1;
}

/* --------------------- one-way producer --------------------- */

static void run_oneway_producer(raw_shm_endpoint_t *req) {
    uint8_t buf[256];
    uint16_t topic_len = (uint16_t)strlen(opt.topic);
    uint64_t end = now_ns() + (uint64_t)opt.duration_sec * 1000000000ull;
    uint64_t interval = opt.rate_hz > 0 ? (1000000000ull / (uint64_t)opt.rate_hz) : 0;
    uint64_t next = now_ns();
    uint64_t seq = 0;

    fprintf(stderr, "[producer] one-way: %d Hz, %d s\n",
            opt.rate_hz, opt.duration_sec);

    while (!g_stop && now_ns() < end) {
        if (interval > 0) {
            while (now_ns() < next) { /* spin */ }
            next += interval;
        }
        uint64_t t = now_ns();
        ssize_t n = bench_encode_frame(buf, sizeof buf, opt.topic, topic_len, t, seq);
        if (n < 0) { fprintf(stderr, "[producer] encode failed\n"); break; }
        ring_publish(req, buf, (uint32_t)n);
        seq++;
    }
    fprintf(stderr, "[producer] one-way: published %llu frames\n",
            (unsigned long long)seq);
}

/* --------------------- ping-pong producer --------------------- */

static void run_pingpong_producer(raw_shm_endpoint_t *req,
                                  raw_shm_endpoint_t *echo,
                                  const char *label) {
    uint8_t buf[256];
    uint16_t topic_len = (uint16_t)strlen(opt.topic);
    uint64_t *samples = malloc(sizeof(uint64_t) * opt.max_samples);
    if (!samples) { fprintf(stderr, "[producer] oom samples\n"); return; }
    size_t   n_samples = 0;
    uint64_t dropped = 0;
    uint64_t my_read_seq = 0;
    uint8_t  rbuf[SHM_SLOT_SIZE]; uint32_t rlen;
    uint64_t end = now_ns() + (uint64_t)opt.duration_sec * 1000000000ull;
    uint64_t seq = 0;

    fprintf(stderr, "[producer] ping-pong: up to %zu samples, %d s\n",
            opt.max_samples, opt.duration_sec);

    while (!g_stop && now_ns() < end && n_samples < opt.max_samples) {
        uint64_t t_send = now_ns();
        ssize_t n = bench_encode_frame(buf, sizeof buf, opt.topic, topic_len,
                                       t_send, seq);
        if (n < 0) break;
        ring_publish(req, buf, (uint32_t)n);
        /* Wait for the echo whose payload sequence == our publish sequence.
         * Discard any stale echoes (e.g. from a previous --measure phase). */
        uint64_t deadline = t_send + 100000000ull;  /* 100 ms */
        int matched = 0;
        while (!matched && now_ns() < deadline) {
            int r = ring_try_read(echo, &my_read_seq, rbuf, &rlen);
            if (r == 0) continue;
            if (r < 0) { dropped++; continue; }
            if (rlen < 4u + 1u + 2u + sizeof(bench_payload_t)) continue;
            uint16_t etl = (uint16_t)rbuf[5] | ((uint16_t)rbuf[6] << 8);
            if ((size_t)4 + 3 + etl + sizeof(bench_payload_t) != rlen) continue;
            bench_payload_t pl;
            memcpy(&pl, rbuf + 4 + 3 + etl, sizeof pl);
            if (pl.sequence != seq) {
                /* stale echo for a previous iteration */
                dropped++;
                continue;
            }
            uint64_t rtt = now_ns() - pl.timestamp_ns;
            samples[n_samples++] = rtt / 2;
            matched = 1;
        }
        if (!matched) dropped++;
        seq++;
    }

    print_stats(label, samples, n_samples, dropped);
    free(samples);
}

/* --------------------- main --------------------- */

int main(int argc, char **argv) {
    parse_args(argc, argv);
    signal(SIGINT,  on_sig);
    signal(SIGTERM, on_sig);
    signal(SIGPIPE, SIG_IGN);
    pin_to_core(opt.pin_core);

    int n_rings = (opt.measure == MEAS_ONEWAY) ? 1 : 2;
    raw_shm_endpoint_t rings[2];
    for (int i = 0; i < 2; i++) {
        rings[i].memfd = -1; rings[i].eventfd = -1;
        rings[i].ring = NULL; rings[i].unix_sock = -1;
    }

    if (opt.mode == MODE_RAW) {
        if (raw_shm_serve(opt.shm_sock, n_rings, rings) < 0) return 1;
    } else {
        /* broker-shm: PUB ring for req; SUB ring for echo (if ping-pong). */
        if (broker_shm_connect(BROKER_SOCK, "PUB\n", &rings[0]) < 0) return 1;
        if (n_rings == 2) {
            char hs[256];
            snprintf(hs, sizeof hs, "SUB %s\n", opt.echo_topic);
            if (broker_shm_connect(BROKER_SOCK, hs, &rings[1]) < 0) return 1;
        }
    }

    print_stats_header();

    if (opt.measure == MEAS_ONEWAY || opt.measure == MEAS_BOTH) {
        run_oneway_producer(&rings[0]);
    }
    if (opt.measure == MEAS_PINGPONG || opt.measure == MEAS_BOTH) {
        char label[64];
        snprintf(label, sizeof label, "%s ping-pong",
                 opt.mode == MODE_RAW ? "raw-shm" : "broker-shm");
        run_pingpong_producer(&rings[0], &rings[1], label);
    }

    raw_shm_close(rings, n_rings);
    return 0;
}
