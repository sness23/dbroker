/* bench-consumer: drives the bench consumer side.
 *
 * One-way mode: reads frames, computes (now - producer's timestamp), records.
 * Ping-pong mode: reads frame, immediately republishes it on the echo ring/topic.
 *
 *   --mode raw-shm     (default) — connects to producer's side-channel.
 *   --mode broker-shm  — connects to broker as SUB (req) [+ PUB (echo)].
 */

#include <errno.h>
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
    const char  *topic;
    const char  *echo_topic;
    const char  *shm_sock;
    int          pin_core;
    size_t       max_samples;
} opt = {
    .mode = MODE_RAW, .measure = MEAS_BOTH,
    .duration_sec = BENCH_DEFAULT_DURATION,
    .topic = BENCH_DEFAULT_TOPIC, .echo_topic = BENCH_DEFAULT_ECHO,
    .shm_sock = BENCH_DEFAULT_SOCK,
    .pin_core = -1, .max_samples = BENCH_DEFAULT_SAMPLES,
};

static volatile sig_atomic_t g_stop = 0;
static void on_sig(int s) { (void)s; g_stop = 1; }

static void usage(void) {
    fprintf(stderr,
        "bench-consumer [opts]\n"
        "  --mode {raw-shm|broker-shm}     default raw-shm\n"
        "  --measure {one-way|ping-pong|both}  default both\n"
        "  --duration N                    seconds, default 5\n"
        "  --topic NAME                    default %s\n"
        "  --echo-topic NAME               default %s\n"
        "  --shm-sock PATH                 raw-shm side-channel, default %s\n"
        "  --pin CORE                      pin to CPU core; default off\n"
        "  --samples N                     one-way sample buffer cap, default 1M\n",
        BENCH_DEFAULT_TOPIC, BENCH_DEFAULT_ECHO, BENCH_DEFAULT_SOCK);
}

static void parse_args(int argc, char **argv) {
    static struct option lo[] = {
        {"mode", required_argument, 0, 'm'},
        {"measure", required_argument, 0, 's'},
        {"duration", required_argument, 0, 'd'},
        {"topic", required_argument, 0, 't'},
        {"echo-topic", required_argument, 0, 'e'},
        {"shm-sock", required_argument, 0, 'k'},
        {"pin", required_argument, 0, 'p'},
        {"samples", required_argument, 0, 'n'},
        {"help", no_argument, 0, 'h'},
        {0,0,0,0}
    };
    int c;
    while ((c = getopt_long(argc, argv, "m:s:d:t:e:k:p:n:h", lo, NULL)) != -1) {
        switch (c) {
        case 'm':
            if      (!strcmp(optarg, "raw-shm"))    opt.mode = MODE_RAW;
            else if (!strcmp(optarg, "broker-shm")) opt.mode = MODE_BROKER;
            else { fprintf(stderr, "bad --mode\n"); exit(2); }
            break;
        case 's':
            if      (!strcmp(optarg, "one-way"))   opt.measure = MEAS_ONEWAY;
            else if (!strcmp(optarg, "ping-pong")) opt.measure = MEAS_PINGPONG;
            else if (!strcmp(optarg, "both"))      opt.measure = MEAS_BOTH;
            else { fprintf(stderr, "bad --measure\n"); exit(2); }
            break;
        case 'd': opt.duration_sec = atoi(optarg); break;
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
                                uint8_t *out, uint32_t *out_len,
                                uint64_t *dropped) {
    shm_ring_header_t *h = (shm_ring_header_t *)ep->ring;
    uint64_t wseq = __atomic_load_n(&h->write_seq, __ATOMIC_ACQUIRE);
    if (*seq_io >= wseq) return 0;
    if (wseq - *seq_io > SHM_SLOT_COUNT) {
        *dropped += (wseq - *seq_io) - SHM_SLOT_COUNT;
        *seq_io = wseq - SHM_SLOT_COUNT;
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

static void run_oneway_consumer(raw_shm_endpoint_t *req, const char *label) {
    uint64_t *samples = malloc(sizeof(uint64_t) * opt.max_samples);
    if (!samples) { fprintf(stderr, "[consumer] oom\n"); return; }
    size_t n_samples = 0;
    uint64_t dropped = 0;
    uint64_t my_read_seq = 0;
    uint8_t buf[SHM_SLOT_SIZE]; uint32_t blen;
    /* Run for duration plus a small grace period in case our clocks differ. */
    uint64_t end = now_ns() + (uint64_t)(opt.duration_sec + 1) * 1000000000ull;

    fprintf(stderr, "[consumer] one-way: reading for ~%d s\n", opt.duration_sec);

    while (!g_stop && now_ns() < end && n_samples < opt.max_samples) {
        int r = ring_try_read(req, &my_read_seq, buf, &blen, &dropped);
        if (r == 0) continue;          /* nothing yet — busy spin */
        if (r < 0) continue;
        /* parse v1 frame to find payload */
        if (blen < 4 + 1 + 2 + sizeof(bench_payload_t)) continue;
        uint32_t total = ((uint32_t)buf[0]) | ((uint32_t)buf[1] << 8)
                       | ((uint32_t)buf[2] << 16) | ((uint32_t)buf[3] << 24);
        if (total + 4 != blen) continue;
        uint16_t topic_len = (uint16_t)buf[5] | ((uint16_t)buf[6] << 8);
        if ((size_t)4 + 3 + topic_len + sizeof(bench_payload_t) != blen) continue;
        bench_payload_t pl;
        memcpy(&pl, buf + 4 + 3 + topic_len, sizeof pl);
        uint64_t latency = now_ns() - pl.timestamp_ns;
        samples[n_samples++] = latency;
    }
    print_stats(label, samples, n_samples, dropped);
    free(samples);
}

static void run_pingpong_consumer(raw_shm_endpoint_t *req,
                                  raw_shm_endpoint_t *echo) {
    uint64_t my_read_seq = 0;
    uint64_t dropped = 0;
    uint8_t buf[SHM_SLOT_SIZE]; uint32_t blen;
    uint8_t echo_buf[SHM_SLOT_SIZE];
    uint16_t echo_topic_len = (uint16_t)strlen(opt.echo_topic);
    uint64_t end = now_ns() + (uint64_t)(opt.duration_sec + 1) * 1000000000ull;
    uint64_t echoed = 0;

    fprintf(stderr, "[consumer] ping-pong: echoing for ~%d s\n", opt.duration_sec);

    while (!g_stop && now_ns() < end) {
        int r = ring_try_read(req, &my_read_seq, buf, &blen, &dropped);
        if (r != 1) continue;
        /* Recover the producer's payload (timestamp + sequence) and echo it
         * back unchanged via a fresh frame on the echo topic. */
        if (blen < 4 + 1 + 2 + sizeof(bench_payload_t)) continue;
        uint16_t topic_len = (uint16_t)buf[5] | ((uint16_t)buf[6] << 8);
        if ((size_t)4 + 3 + topic_len + sizeof(bench_payload_t) != blen) continue;
        bench_payload_t pl;
        memcpy(&pl, buf + 4 + 3 + topic_len, sizeof pl);
        ssize_t n = bench_encode_frame(echo_buf, sizeof echo_buf,
                                       opt.echo_topic, echo_topic_len,
                                       pl.timestamp_ns, pl.sequence);
        if (n < 0) continue;
        ring_publish(echo, echo_buf, (uint32_t)n);
        echoed++;
    }
    fprintf(stderr, "[consumer] ping-pong: echoed %llu (dropped %llu)\n",
            (unsigned long long)echoed, (unsigned long long)dropped);
}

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
        if (raw_shm_connect(opt.shm_sock, n_rings, rings) < 0) return 1;
    } else {
        char hs[256];
        snprintf(hs, sizeof hs, "SUB %s\n", opt.topic);
        if (broker_shm_connect(BROKER_SOCK, hs, &rings[0]) < 0) return 1;
        if (n_rings == 2) {
            if (broker_shm_connect(BROKER_SOCK, "PUB\n", &rings[1]) < 0) return 1;
        }
    }

    print_stats_header();

    if (opt.measure == MEAS_ONEWAY || opt.measure == MEAS_BOTH) {
        char label[64];
        snprintf(label, sizeof label, "%s one-way",
                 opt.mode == MODE_RAW ? "raw-shm" : "broker-shm");
        run_oneway_consumer(&rings[0], label);
    }
    if (opt.measure == MEAS_PINGPONG || opt.measure == MEAS_BOTH) {
        run_pingpong_consumer(&rings[0], &rings[1]);
    }

    raw_shm_close(rings, n_rings);
    return 0;
}
