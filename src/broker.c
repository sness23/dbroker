/* broker — Phase 1: TCP-only pub/sub.
 *
 * Single-threaded epoll loop. Two listeners:
 *   tcp/11001 — producers connect and stream framed messages.
 *   tcp/11002 — consumers connect, send "SUB topic [topic...]\n", receive
 *               "OK\n" back, then read framed messages of matching topics.
 *
 * Backpressure on subscribers is drop-oldest: if a subscriber's pending
 * write buffer exceeds OUTQ_MAX_BYTES, we discard queued frames from the
 * head until there's room, and bump a per-subscriber counter.
 */

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include "frame.h"
#include "log.h"

#define PUB_PORT             11001
#define SUB_PORT             11002
#define UDP_PORT             11003
#define LISTEN_BACKLOG       64
#define READ_CHUNK           8192
#define READ_BUF_INITIAL     8192
#define READ_BUF_MAX         (FRAME_MAX_LEN + 16)
#define SUB_LINE_MAX         1024
#define MAX_TOPICS_PER_SUB   32
#define OUTQ_MAX_BYTES       (1u << 20)   /* 1 MiB pending per sub before drop-oldest */
#define EPOLL_BATCH          64

/* ----------- epoll dispatch tag (placed at offset 0 of every registered ptr) */

typedef enum {
    EV_LISTEN_PUB,
    EV_LISTEN_SUB,
    EV_LISTEN_UDP,
    EV_CLIENT,
} ev_kind_t;

typedef struct ev_handle {
    ev_kind_t kind;
} ev_handle_t;

/* ----------- client state */

enum client_kind {
    CLIENT_PUB,
    CLIENT_SUB,
};

enum sub_state {
    SUB_HANDSHAKE,
    SUB_RUNNING,
};

struct outq {
    uint8_t *data;
    size_t   len;
    size_t   off;
    struct outq *next;
};

struct client {
    ev_handle_t ev;             /* MUST be first */
    int               fd;
    enum client_kind  kind;
    enum sub_state    sub_state;

    /* read buffer */
    uint8_t *rbuf;
    size_t   rbuf_len;
    size_t   rbuf_cap;

    /* SUB clients */
    char    *topics[MAX_TOPICS_PER_SUB];
    size_t   n_topics;
    struct outq *outq_head, *outq_tail;
    size_t   outq_bytes;
    uint64_t dropped;
    int      want_write;

    char     peer[64];

    /* intrusive global list */
    struct client *next, *prev;
};

/* ----------- globals */

static int g_epfd = -1;
static struct client *g_clients = NULL;
static volatile sig_atomic_t g_stop = 0;

static ev_handle_t g_pub_handle = { EV_LISTEN_PUB };
static ev_handle_t g_sub_handle = { EV_LISTEN_SUB };
static ev_handle_t g_udp_handle = { EV_LISTEN_UDP };

/* ----------- helpers */

static int set_nonblock(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static int make_listener(int port) {
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) { LOG_ERR("socket: %s", strerror(errno)); return -1; }
    int yes = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes);
    struct sockaddr_in addr = {
        .sin_family      = AF_INET,
        .sin_addr.s_addr = htonl(INADDR_LOOPBACK),
        .sin_port        = htons(port),
    };
    if (bind(fd, (struct sockaddr *)&addr, sizeof addr) < 0) {
        LOG_ERR("bind tcp/%d: %s", port, strerror(errno));
        close(fd); return -1;
    }
    if (listen(fd, LISTEN_BACKLOG) < 0) {
        LOG_ERR("listen tcp/%d: %s", port, strerror(errno));
        close(fd); return -1;
    }
    if (set_nonblock(fd) < 0) {
        LOG_ERR("nonblock listener: %s", strerror(errno));
        close(fd); return -1;
    }
    return fd;
}

static int make_udp_listener(int port) {
    int fd = socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) { LOG_ERR("udp socket: %s", strerror(errno)); return -1; }
    int yes = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes);
    int rcvbuf = 1 << 20;
    /* Best-effort. Linux silently caps to /proc/sys/net/core/rmem_max. */
    setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof rcvbuf);
    struct sockaddr_in addr = {
        .sin_family      = AF_INET,
        .sin_addr.s_addr = htonl(INADDR_LOOPBACK),
        .sin_port        = htons(port),
    };
    if (bind(fd, (struct sockaddr *)&addr, sizeof addr) < 0) {
        LOG_ERR("bind udp/%d: %s", port, strerror(errno));
        close(fd); return -1;
    }
    return fd;
}

static int epoll_add(int fd, uint32_t events, void *ptr) {
    struct epoll_event ev = { .events = events, .data.ptr = ptr };
    return epoll_ctl(g_epfd, EPOLL_CTL_ADD, fd, &ev);
}
static int epoll_mod(int fd, uint32_t events, void *ptr) {
    struct epoll_event ev = { .events = events, .data.ptr = ptr };
    return epoll_ctl(g_epfd, EPOLL_CTL_MOD, fd, &ev);
}

/* ----------- client lifecycle */

static struct client *client_new(int fd, enum client_kind kind, const char *peer) {
    struct client *c = calloc(1, sizeof *c);
    if (!c) return NULL;
    c->ev.kind   = EV_CLIENT;
    c->fd        = fd;
    c->kind      = kind;
    c->sub_state = SUB_HANDSHAKE;
    c->rbuf_cap  = READ_BUF_INITIAL;
    c->rbuf      = malloc(c->rbuf_cap);
    if (!c->rbuf) { free(c); return NULL; }
    snprintf(c->peer, sizeof c->peer, "%s", peer);

    c->next = g_clients;
    if (g_clients) g_clients->prev = c;
    g_clients = c;
    return c;
}

static void outq_free_all(struct client *c) {
    struct outq *q = c->outq_head;
    while (q) {
        struct outq *next = q->next;
        free(q->data);
        free(q);
        q = next;
    }
    c->outq_head = c->outq_tail = NULL;
    c->outq_bytes = 0;
}

static void client_free(struct client *c) {
    if (!c) return;
    if (c->prev) c->prev->next = c->next; else g_clients = c->next;
    if (c->next) c->next->prev = c->prev;
    if (c->fd >= 0) {
        epoll_ctl(g_epfd, EPOLL_CTL_DEL, c->fd, NULL);
        close(c->fd);
    }
    free(c->rbuf);
    for (size_t i = 0; i < c->n_topics; i++) free(c->topics[i]);
    outq_free_all(c);
    LOG_INFO("disconnect %s (dropped=%llu)", c->peer,
             (unsigned long long)c->dropped);
    free(c);
}

static int rbuf_grow(struct client *c, size_t need_total) {
    if (need_total <= c->rbuf_cap) return 0;
    size_t cap = c->rbuf_cap;
    while (cap < need_total) cap *= 2;
    if (cap > READ_BUF_MAX) cap = READ_BUF_MAX;
    if (cap < need_total) return -1;
    uint8_t *p = realloc(c->rbuf, cap);
    if (!p) return -1;
    c->rbuf = p;
    c->rbuf_cap = cap;
    return 0;
}

/* ----------- subscriber send queue */

static void sub_update_epoll(struct client *c) {
    int want = (c->outq_bytes > 0) ? 1 : 0;
    if (want == c->want_write) return;
    c->want_write = want;
    epoll_mod(c->fd, EPOLLIN | (want ? EPOLLOUT : 0), c);
}

static void outq_append(struct client *c, const uint8_t *data, size_t len) {
    if (len > OUTQ_MAX_BYTES) {
        /* one frame larger than the entire queue cap — drop and count it */
        c->dropped++;
        return;
    }
    /* drop-oldest while we don't have room */
    while (c->outq_bytes + len > OUTQ_MAX_BYTES && c->outq_head) {
        struct outq *q = c->outq_head;
        c->outq_head = q->next;
        if (!c->outq_head) c->outq_tail = NULL;
        c->outq_bytes -= (q->len - q->off);
        free(q->data);
        free(q);
        c->dropped++;
    }
    struct outq *q = malloc(sizeof *q);
    if (!q) { c->dropped++; return; }
    q->data = malloc(len);
    if (!q->data) { free(q); c->dropped++; return; }
    memcpy(q->data, data, len);
    q->len  = len;
    q->off  = 0;
    q->next = NULL;
    if (c->outq_tail) c->outq_tail->next = q; else c->outq_head = q;
    c->outq_tail = q;
    c->outq_bytes += len;
}

/* Returns 0 on success, -1 if the client was freed (caller must not touch c). */
static int sub_drain(struct client *c) {
    while (c->outq_head) {
        struct outq *q = c->outq_head;
        ssize_t n = send(c->fd, q->data + q->off, q->len - q->off, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            LOG_WARN("send %s: %s", c->peer, strerror(errno));
            client_free(c);
            return -1;
        }
        q->off        += (size_t)n;
        c->outq_bytes -= (size_t)n;
        if (q->off == q->len) {
            c->outq_head = q->next;
            if (!c->outq_head) c->outq_tail = NULL;
            free(q->data);
            free(q);
        }
    }
    sub_update_epoll(c);
    return 0;
}

static int sub_matches(const struct client *c, const char *topic, uint16_t topic_len) {
    for (size_t i = 0; i < c->n_topics; i++) {
        const char *t = c->topics[i];
        size_t tl = strlen(t);
        if (tl == (size_t)topic_len && memcmp(t, topic, topic_len) == 0)
            return 1;
    }
    return 0;
}

/* ----------- dispatch */

static void dispatch_frame(const uint8_t *raw, size_t raw_len,
                           const char *topic, uint16_t topic_len) {
    struct client *c = g_clients;
    while (c) {
        struct client *next = c->next;
        if (c->kind == CLIENT_SUB &&
            c->sub_state == SUB_RUNNING &&
            sub_matches(c, topic, topic_len)) {
            outq_append(c, raw, raw_len);
            (void)sub_drain(c);   /* sub_drain may free c, but never `next` */
        }
        c = next;
    }
}

/* ----------- producer reads */

static void handle_pub_read(struct client *c) {
    for (;;) {
        if (rbuf_grow(c, c->rbuf_len + READ_CHUNK) < 0) {
            LOG_WARN("read buffer overflow %s", c->peer);
            client_free(c);
            return;
        }
        ssize_t n = recv(c->fd, c->rbuf + c->rbuf_len,
                         c->rbuf_cap - c->rbuf_len, 0);
        if (n < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            if (errno == EINTR) continue;
            LOG_WARN("recv %s: %s", c->peer, strerror(errno));
            client_free(c);
            return;
        }
        if (n == 0) { client_free(c); return; }
        c->rbuf_len += (size_t)n;

        size_t off = 0;
        for (;;) {
            frame_t f;
            size_t  consumed;
            frame_parse_result_t r =
                frame_parse(c->rbuf + off, c->rbuf_len - off, &f, &consumed);
            if (r == FRAME_NEED_MORE) break;
            if (r == FRAME_ERR) {
                LOG_WARN("malformed frame from %s", c->peer);
                client_free(c);
                return;
            }
            if (f.version != FRAME_VERSION) {
                LOG_WARN("unsupported frame version %u from %s",
                         (unsigned)f.version, c->peer);
                client_free(c);
                return;
            }
            dispatch_frame(c->rbuf + off, consumed, f.topic, f.topic_len);
            off += consumed;
        }
        if (off > 0) {
            memmove(c->rbuf, c->rbuf + off, c->rbuf_len - off);
            c->rbuf_len -= off;
        }
    }
}

/* ----------- subscriber handshake */

/* Best-effort short ASCII write. The subscriber's send buffer is empty at
 * this point so this is fine. */
static void send_str(int fd, const char *s) {
    size_t len = strlen(s);
    while (len > 0) {
        ssize_t n = send(fd, s, len, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR)            continue;
            if (errno == EAGAIN ||
                errno == EWOULDBLOCK)      continue;   /* tiny write, spin */
            return;
        }
        s   += n;
        len -= (size_t)n;
    }
}

static int parse_sub_line(struct client *c, char *line, size_t len) {
    if (len < 3 || memcmp(line, "SUB", 3) != 0) return -1;
    char *p   = line + 3;
    char *end = line + len;
    while (p < end) {
        while (p < end && (*p == ' ' || *p == '\t')) p++;
        if (p >= end) break;
        char *start = p;
        while (p < end && *p != ' ' && *p != '\t') p++;
        size_t tlen = (size_t)(p - start);
        if (tlen == 0) continue;
        if (tlen > 65535) return -1;
        if (c->n_topics >= MAX_TOPICS_PER_SUB) return -1;
        char *t = malloc(tlen + 1);
        if (!t) return -1;
        memcpy(t, start, tlen);
        t[tlen] = '\0';
        c->topics[c->n_topics++] = t;
    }
    return 0;
}

static void handle_sub_read(struct client *c) {
    for (;;) {
        if (rbuf_grow(c, c->rbuf_len + 256) < 0) { client_free(c); return; }
        ssize_t n = recv(c->fd, c->rbuf + c->rbuf_len,
                         c->rbuf_cap - c->rbuf_len, 0);
        if (n < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            if (errno == EINTR) continue;
            client_free(c); return;
        }
        if (n == 0) { client_free(c); return; }
        c->rbuf_len += (size_t)n;
        if (c->rbuf_len > SUB_LINE_MAX) {
            send_str(c->fd, "ERR sub line too long\n");
            client_free(c); return;
        }
        uint8_t *nl = memchr(c->rbuf, '\n', c->rbuf_len);
        if (!nl) continue;

        size_t line_len = (size_t)(nl - c->rbuf);
        if (line_len > 0 && c->rbuf[line_len - 1] == '\r') line_len--;
        if (parse_sub_line(c, (char *)c->rbuf, line_len) < 0 || c->n_topics == 0) {
            send_str(c->fd, "ERR bad sub line\n");
            client_free(c); return;
        }
        send_str(c->fd, "OK\n");
        c->sub_state = SUB_RUNNING;
        c->rbuf_len  = 0;

        /* log topics */
        char list[1024]; size_t off = 0;
        for (size_t i = 0; i < c->n_topics && off + 32 < sizeof list; i++) {
            int w = snprintf(list + off, sizeof list - off,
                             "%s%s", i ? "," : "", c->topics[i]);
            if (w > 0) off += (size_t)w;
        }
        LOG_INFO("subscriber %s topics=[%s]", c->peer, list);
        return;
    }
}

/* ----------- UDP read */

static void handle_udp_read(int fd) {
    /* One datagram = one frame. We loop until EAGAIN. */
    static uint8_t buf[FRAME_MAX_LEN + 16];
    for (;;) {
        struct sockaddr_in src;
        socklen_t sl = sizeof src;
        ssize_t n = recvfrom(fd, buf, sizeof buf, 0,
                             (struct sockaddr *)&src, &sl);
        if (n < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            if (errno == EINTR) continue;
            LOG_WARN("udp recvfrom: %s", strerror(errno));
            break;
        }
        if (n == 0) continue;

        frame_t f;
        size_t  consumed;
        frame_parse_result_t r = frame_parse(buf, (size_t)n, &f, &consumed);
        if (r != FRAME_OK) {
            LOG_WARN("udp dropping malformed datagram from %s:%u (%zd B)",
                     inet_ntoa(src.sin_addr),
                     (unsigned)ntohs(src.sin_port), n);
            continue;
        }
        if (f.version != FRAME_VERSION) {
            LOG_WARN("udp dropping unsupported version %u from %s:%u",
                     (unsigned)f.version,
                     inet_ntoa(src.sin_addr),
                     (unsigned)ntohs(src.sin_port));
            continue;
        }
        if (consumed != (size_t)n) {
            LOG_WARN("udp datagram has %zd trailing bytes from %s:%u "
                     "(parsing the leading frame anyway)",
                     (ssize_t)n - (ssize_t)consumed,
                     inet_ntoa(src.sin_addr),
                     (unsigned)ntohs(src.sin_port));
        }
        dispatch_frame(buf, consumed, f.topic, f.topic_len);
    }
}

/* ----------- accept */

static void accept_loop(int listen_fd, enum client_kind kind) {
    for (;;) {
        struct sockaddr_in sa;
        socklen_t sl = sizeof sa;
        int fd = accept4(listen_fd, (struct sockaddr *)&sa, &sl,
                         SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            if (errno == EINTR) continue;
            LOG_WARN("accept: %s", strerror(errno));
            break;
        }
        int yes = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof yes);

        char peer[64];
        snprintf(peer, sizeof peer, "%s:%u-%s",
                 inet_ntoa(sa.sin_addr), (unsigned)ntohs(sa.sin_port),
                 kind == CLIENT_PUB ? "pub" : "sub");
        struct client *c = client_new(fd, kind, peer);
        if (!c) { close(fd); continue; }
        if (epoll_add(fd, EPOLLIN, c) < 0) {
            LOG_WARN("epoll_add %s: %s", peer, strerror(errno));
            client_free(c);
            continue;
        }
        LOG_INFO("connect %s", peer);
    }
}

/* ----------- main loop */

static void on_signal(int sig) { (void)sig; g_stop = 1; }

int main(int argc, char **argv) {
    (void)argc; (void)argv;

    signal(SIGPIPE, SIG_IGN);
    struct sigaction sa = { 0 };
    sa.sa_handler = on_signal;
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    g_epfd = epoll_create1(EPOLL_CLOEXEC);
    if (g_epfd < 0) { LOG_ERR("epoll_create1: %s", strerror(errno)); return 1; }

    int pub_fd = make_listener(PUB_PORT);
    int sub_fd = make_listener(SUB_PORT);
    int udp_fd = make_udp_listener(UDP_PORT);
    if (pub_fd < 0 || sub_fd < 0 || udp_fd < 0) return 1;

    if (epoll_add(pub_fd, EPOLLIN, &g_pub_handle) < 0 ||
        epoll_add(sub_fd, EPOLLIN, &g_sub_handle) < 0 ||
        epoll_add(udp_fd, EPOLLIN, &g_udp_handle) < 0) {
        LOG_ERR("epoll_add listener: %s", strerror(errno));
        return 1;
    }

    LOG_INFO("broker listening: pub=tcp/%d sub=tcp/%d udp=udp/%d",
             PUB_PORT, SUB_PORT, UDP_PORT);

    struct epoll_event events[EPOLL_BATCH];
    while (!g_stop) {
        int n = epoll_wait(g_epfd, events, EPOLL_BATCH, 1000);
        if (n < 0) {
            if (errno == EINTR) continue;
            LOG_ERR("epoll_wait: %s", strerror(errno));
            break;
        }
        for (int i = 0; i < n; i++) {
            ev_handle_t *h = events[i].data.ptr;
            uint32_t evs = events[i].events;

            switch (h->kind) {
            case EV_LISTEN_PUB:
                accept_loop(pub_fd, CLIENT_PUB);
                break;
            case EV_LISTEN_SUB:
                accept_loop(sub_fd, CLIENT_SUB);
                break;
            case EV_LISTEN_UDP:
                handle_udp_read(udp_fd);
                break;
            case EV_CLIENT: {
                struct client *c = (struct client *)h;
                if (c->kind == CLIENT_PUB) {
                    if (evs & EPOLLIN) handle_pub_read(c);
                    else if (evs & (EPOLLERR | EPOLLHUP)) client_free(c);
                } else {
                    int still_alive = 1;
                    if (evs & EPOLLIN) {
                        if (c->sub_state == SUB_HANDSHAKE) {
                            handle_sub_read(c);
                            /* handle_sub_read may have freed c on error */
                        } else {
                            /* SUB_RUNNING — drain any unexpected client bytes
                             * (we don't expect any after handshake). */
                            char tmp[256];
                            ssize_t r;
                            do { r = recv(c->fd, tmp, sizeof tmp, 0); }
                            while (r > 0);
                            if (r == 0) { client_free(c); still_alive = 0; }
                            else if (r < 0 && errno != EAGAIN
                                           && errno != EWOULDBLOCK) {
                                client_free(c); still_alive = 0;
                            }
                        }
                    }
                    if (still_alive && (evs & EPOLLOUT)) (void)sub_drain(c);
                }
                break;
            }
            }
        }
    }

    LOG_INFO("shutting down");
    while (g_clients) client_free(g_clients);
    close(pub_fd);
    close(sub_fd);
    close(udp_fd);
    close(g_epfd);
    return 0;
}
