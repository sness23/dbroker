/* broker-tail: subscribe to one or more topics, pretty-print frames.
 *
 *   ./broker-tail input.knobs input.spacemouse
 *
 * env: BROKER_HOST (default 127.0.0.1), BROKER_SUB_PORT (default 11002).
 */

#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include "../src/frame.h"

#define DEFAULT_HOST "127.0.0.1"
#define DEFAULT_PORT 11002
#define BUF_SIZE     (FRAME_MAX_LEN + 16)

static volatile sig_atomic_t g_stop = 0;
static void on_sig(int s) { (void)s; g_stop = 1; }

static int connect_to(const char *host, int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { perror("socket"); return -1; }
    struct sockaddr_in sa = { .sin_family = AF_INET, .sin_port = htons(port) };
    if (inet_pton(AF_INET, host, &sa.sin_addr) <= 0) {
        fprintf(stderr, "broker-tail: bad host %s\n", host);
        close(fd); return -1;
    }
    if (connect(fd, (struct sockaddr *)&sa, sizeof sa) < 0) {
        fprintf(stderr, "broker-tail: connect %s:%d: %s\n",
                host, port, strerror(errno));
        close(fd); return -1;
    }
    return fd;
}

static void print_payload(const uint8_t *p, uint32_t len) {
    int printable = 1;
    uint32_t scan = len < 200 ? len : 200;
    for (uint32_t i = 0; i < scan; i++) {
        unsigned c = p[i];
        if (!(isprint(c) || c == '\n' || c == '\t' || c == ' ')) {
            printable = 0; break;
        }
    }
    if (printable) {
        fwrite(p, 1, len, stdout);
    } else {
        uint32_t hex = len < 64 ? len : 64;
        for (uint32_t i = 0; i < hex; i++) printf("%02x ", p[i]);
        if (len > hex) printf("... (%u B total)", len);
    }
}

int main(int argc, char **argv) {
    if (argc < 2) {
        fprintf(stderr,
                "usage: %s <topic> [<topic>...]\n"
                "env:   BROKER_HOST (default %s)\n"
                "       BROKER_SUB_PORT (default %d)\n",
                argv[0], DEFAULT_HOST, DEFAULT_PORT);
        return 2;
    }

    const char *host = getenv("BROKER_HOST"); if (!host) host = DEFAULT_HOST;
    int port = DEFAULT_PORT;
    const char *p_env = getenv("BROKER_SUB_PORT");
    if (p_env) { int v = atoi(p_env); if (v > 0 && v < 65536) port = v; }

    signal(SIGINT,  on_sig);
    signal(SIGTERM, on_sig);
    signal(SIGPIPE, SIG_IGN);

    int fd = connect_to(host, port);
    if (fd < 0) return 1;

    /* SUB line */
    char line[1024]; size_t off = 0;
    int w = snprintf(line + off, sizeof line - off, "SUB");
    if (w < 0) return 1;
    off += (size_t)w;
    for (int i = 1; i < argc; i++) {
        w = snprintf(line + off, sizeof line - off, " %s", argv[i]);
        if (w < 0 || off + (size_t)w + 2 > sizeof line) {
            fprintf(stderr, "broker-tail: topics too long\n"); return 2;
        }
        off += (size_t)w;
    }
    line[off++] = '\n';
    if (write(fd, line, off) < 0) {
        perror("broker-tail: write SUB"); return 1;
    }

    /* Read OK\n (might come with leftover binary right after, in principle) */
    char ok[64]; size_t ok_len = 0;
    while (ok_len < sizeof ok) {
        ssize_t r = read(fd, ok + ok_len, sizeof ok - ok_len);
        if (r <= 0) {
            fprintf(stderr, "broker-tail: no/empty handshake response\n");
            return 1;
        }
        ok_len += (size_t)r;
        if (memchr(ok, '\n', ok_len)) break;
    }
    char *nl = memchr(ok, '\n', ok_len);
    if (!nl) { fprintf(stderr, "broker-tail: no newline in response\n"); return 1; }
    *nl = '\0';
    if (strncmp(ok, "OK", 2) != 0) {
        fprintf(stderr, "broker-tail: broker error: %s\n", ok);
        return 1;
    }

    fprintf(stderr, "broker-tail: subscribed; printing frames (Ctrl-C to quit)\n");

    uint8_t *buf = malloc(BUF_SIZE);
    if (!buf) { perror("malloc"); return 1; }
    size_t buf_len = 0;
    /* preserve any leftover bytes after the OK line */
    size_t leftover = ok_len - (size_t)((nl + 1) - ok);
    if (leftover > 0) {
        memcpy(buf, nl + 1, leftover);
        buf_len = leftover;
    }

    while (!g_stop) {
        ssize_t n = read(fd, buf + buf_len, BUF_SIZE - buf_len);
        if (n < 0) {
            if (errno == EINTR) continue;
            perror("read"); break;
        }
        if (n == 0) { fprintf(stderr, "broker-tail: broker closed\n"); break; }
        buf_len += (size_t)n;

        size_t off2 = 0;
        for (;;) {
            frame_t f; size_t consumed;
            frame_parse_result_t res =
                frame_parse(buf + off2, buf_len - off2, &f, &consumed);
            if (res == FRAME_NEED_MORE) break;
            if (res == FRAME_ERR) {
                fprintf(stderr, "broker-tail: malformed frame from broker\n");
                g_stop = 1; break;
            }
            char topic[512];
            size_t tl = f.topic_len < sizeof topic - 1 ? f.topic_len : sizeof topic - 1;
            memcpy(topic, f.topic, tl); topic[tl] = '\0';
            printf("[%s] (%u B) ", topic, f.payload_len);
            print_payload(f.payload, f.payload_len);
            putchar('\n');
            fflush(stdout);
            off2 += consumed;
        }
        if (off2 > 0) {
            memmove(buf, buf + off2, buf_len - off2);
            buf_len -= off2;
        }
    }

    free(buf);
    close(fd);
    return 0;
}
