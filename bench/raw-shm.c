#include "raw-shm.h"
#include "../src/shm.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/eventfd.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>
#include <linux/memfd.h>

#ifndef MFD_CLOEXEC
#define MFD_CLOEXEC 0x0001U
#endif

static int memfd_create_compat(const char *name, unsigned int flags) {
    return (int)syscall(SYS_memfd_create, name, flags);
}

void raw_shm_close(raw_shm_endpoint_t *ep, int n_rings) {
    if (!ep) return;
    for (int i = 0; i < n_rings; i++) {
        if (ep[i].ring && ep[i].ring != MAP_FAILED)
            munmap(ep[i].ring, SHM_TOTAL_SIZE);
        if (ep[i].eventfd   >= 0) close(ep[i].eventfd);
        if (ep[i].memfd     >= 0) close(ep[i].memfd);
        if (ep[i].unix_sock >= 0) close(ep[i].unix_sock);
        ep[i].ring = NULL;
        ep[i].eventfd = -1;
        ep[i].memfd   = -1;
        ep[i].unix_sock = -1;
    }
}

int raw_shm_serve(const char *path, int n_rings, raw_shm_endpoint_t *out) {
    int listen_fd = -1, conn_fd = -1;
    int rc = -1;
    for (int i = 0; i < n_rings; i++) {
        out[i].memfd = -1; out[i].eventfd = -1; out[i].ring = NULL;
        out[i].unix_sock = -1;
    }

    if (unlink(path) < 0 && errno != ENOENT) {
        fprintf(stderr, "raw_shm: unlink %s: %s\n", path, strerror(errno));
    }
    listen_fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (listen_fd < 0) { perror("raw_shm: socket"); goto done; }
    struct sockaddr_un sa = { .sun_family = AF_UNIX };
    snprintf(sa.sun_path, sizeof sa.sun_path, "%s", path);
    if (bind(listen_fd, (struct sockaddr *)&sa, sizeof sa) < 0) {
        perror("raw_shm: bind"); goto done;
    }
    chmod(path, 0600);
    if (listen(listen_fd, 1) < 0) { perror("raw_shm: listen"); goto done; }

    /* Create rings before accepting so the consumer can immediately use them. */
    for (int i = 0; i < n_rings; i++) {
        out[i].memfd = memfd_create_compat("bench-ring", MFD_CLOEXEC);
        if (out[i].memfd < 0) { perror("raw_shm: memfd_create"); goto done; }
        if (ftruncate(out[i].memfd, (off_t)SHM_TOTAL_SIZE) < 0) {
            perror("raw_shm: ftruncate"); goto done;
        }
        out[i].ring = mmap(NULL, SHM_TOTAL_SIZE, PROT_READ | PROT_WRITE,
                           MAP_SHARED, out[i].memfd, 0);
        if (out[i].ring == MAP_FAILED) {
            perror("raw_shm: mmap"); goto done;
        }
        shm_ring_init(out[i].ring);
        out[i].eventfd = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
        if (out[i].eventfd < 0) { perror("raw_shm: eventfd"); goto done; }
    }

    conn_fd = accept(listen_fd, NULL, NULL);
    if (conn_fd < 0) { perror("raw_shm: accept"); goto done; }

    /* Send all 2*n_rings fds via SCM_RIGHTS in one message. */
    int n_fds = 2 * n_rings;
    int *fds  = malloc(sizeof(int) * (size_t)n_fds);
    if (!fds) { fprintf(stderr, "raw_shm: oom\n"); goto done; }
    for (int i = 0; i < n_rings; i++) {
        fds[2*i + 0] = out[i].memfd;
        fds[2*i + 1] = out[i].eventfd;
    }
    char ok[] = "OK\n";
    struct iovec iov = { .iov_base = ok, .iov_len = sizeof ok - 1 };
    size_t cmsg_sz = CMSG_SPACE(sizeof(int) * (size_t)n_fds);
    char *cbuf = calloc(1, cmsg_sz);
    if (!cbuf) { free(fds); fprintf(stderr, "raw_shm: oom\n"); goto done; }
    struct msghdr msg = {
        .msg_iov = &iov, .msg_iovlen = 1,
        .msg_control = cbuf, .msg_controllen = cmsg_sz,
    };
    struct cmsghdr *cmsg = CMSG_FIRSTHDR(&msg);
    cmsg->cmsg_level = SOL_SOCKET;
    cmsg->cmsg_type  = SCM_RIGHTS;
    cmsg->cmsg_len   = CMSG_LEN(sizeof(int) * (size_t)n_fds);
    memcpy(CMSG_DATA(cmsg), fds, sizeof(int) * (size_t)n_fds);
    ssize_t s = sendmsg(conn_fd, &msg, MSG_NOSIGNAL);
    free(fds); free(cbuf);
    if (s < 0) { perror("raw_shm: sendmsg"); goto done; }

    rc = 0;

done:
    if (conn_fd   >= 0) close(conn_fd);
    if (listen_fd >= 0) close(listen_fd);
    if (rc != 0) raw_shm_close(out, n_rings);
    /* Best-effort: remove the socket path so the next run is clean. */
    unlink(path);
    return rc;
}

int broker_shm_connect(const char *path, const char *handshake_line,
                       raw_shm_endpoint_t *out) {
    out->memfd = -1; out->eventfd = -1; out->ring = NULL; out->unix_sock = -1;
    int s = -1, rc = -1;
    s = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (s < 0) { perror("broker_shm: socket"); goto done; }
    struct sockaddr_un sa = { .sun_family = AF_UNIX };
    snprintf(sa.sun_path, sizeof sa.sun_path, "%s", path);
    for (int attempt = 0; attempt < 50; attempt++) {
        if (connect(s, (struct sockaddr *)&sa, sizeof sa) == 0) goto connected;
        if (errno != ENOENT && errno != ECONNREFUSED) {
            perror("broker_shm: connect"); goto done;
        }
        struct timespec ts = { 0, 20 * 1000 * 1000 };
        nanosleep(&ts, NULL);
    }
    perror("broker_shm: connect (timed out)"); goto done;
connected:;

    if (send(s, handshake_line, strlen(handshake_line), MSG_NOSIGNAL) < 0) {
        perror("broker_shm: send handshake"); goto done;
    }
    char buf[64];
    size_t cmsg_sz = CMSG_SPACE(sizeof(int) * 2);
    char *cbuf = calloc(1, cmsg_sz);
    if (!cbuf) { fprintf(stderr, "broker_shm: oom\n"); goto done; }
    struct iovec iov = { .iov_base = buf, .iov_len = sizeof buf };
    struct msghdr msg = {
        .msg_iov = &iov, .msg_iovlen = 1,
        .msg_control = cbuf, .msg_controllen = cmsg_sz,
    };
    ssize_t r = recvmsg(s, &msg, 0);
    if (r <= 0) {
        if (r < 0) perror("broker_shm: recvmsg");
        else fprintf(stderr, "broker_shm: server closed\n");
        free(cbuf); goto done;
    }
    /* Check for "OK\n" or "ERR ...\n" prefix. */
    if (r < 3 || memcmp(buf, "OK", 2) != 0) {
        fprintf(stderr, "broker_shm: handshake error: %.*s\n",
                (int)r, buf);
        free(cbuf); goto done;
    }
    int got = 0;
    for (struct cmsghdr *c = CMSG_FIRSTHDR(&msg); c; c = CMSG_NXTHDR(&msg, c)) {
        if (c->cmsg_level == SOL_SOCKET && c->cmsg_type == SCM_RIGHTS) {
            int n = (int)((c->cmsg_len - CMSG_LEN(0)) / sizeof(int));
            int *fds = (int *)CMSG_DATA(c);
            for (int i = 0; i < n && got < 2; i++) {
                if (got == 0) out->memfd   = fds[i];
                else          out->eventfd = fds[i];
                got++;
            }
        }
    }
    free(cbuf);
    if (got != 2) {
        fprintf(stderr, "broker_shm: expected 2 fds, got %d\n", got);
        goto done;
    }
    out->ring = mmap(NULL, SHM_TOTAL_SIZE, PROT_READ | PROT_WRITE,
                     MAP_SHARED, out->memfd, 0);
    if (out->ring == MAP_FAILED) {
        perror("broker_shm: mmap"); goto done;
    }
    if (shm_ring_check(out->ring) != 0) {
        fprintf(stderr, "broker_shm: ring header check failed\n");
        goto done;
    }
    /* Keep the unix socket alive — broker uses EOF on it to detect us going. */
    out->unix_sock = s;
    s = -1;
    rc = 0;

done:
    if (s >= 0) close(s);
    if (rc != 0) raw_shm_close(out, 1);
    return rc;
}

int raw_shm_connect(const char *path, int n_rings, raw_shm_endpoint_t *out) {
    for (int i = 0; i < n_rings; i++) {
        out[i].memfd = -1; out[i].eventfd = -1; out[i].ring = NULL;
        out[i].unix_sock = -1;
    }
    int s = -1, rc = -1;
    s = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (s < 0) { perror("raw_shm: socket"); goto done; }
    struct sockaddr_un sa = { .sun_family = AF_UNIX };
    snprintf(sa.sun_path, sizeof sa.sun_path, "%s", path);
    /* Brief retry while the server might still be coming up. */
    for (int attempt = 0; attempt < 50; attempt++) {
        if (connect(s, (struct sockaddr *)&sa, sizeof sa) == 0) goto connected;
        if (errno != ENOENT && errno != ECONNREFUSED) {
            perror("raw_shm: connect"); goto done;
        }
        struct timespec ts = { 0, 20 * 1000 * 1000 };  /* 20 ms */
        nanosleep(&ts, NULL);
    }
    perror("raw_shm: connect (timed out)"); goto done;
connected:;

    int n_fds = 2 * n_rings;
    char buf[64];
    size_t cmsg_sz = CMSG_SPACE(sizeof(int) * (size_t)n_fds);
    char *cbuf = calloc(1, cmsg_sz);
    if (!cbuf) { fprintf(stderr, "raw_shm: oom\n"); goto done; }
    struct iovec iov = { .iov_base = buf, .iov_len = sizeof buf };
    struct msghdr msg = {
        .msg_iov = &iov, .msg_iovlen = 1,
        .msg_control = cbuf, .msg_controllen = cmsg_sz,
    };
    ssize_t r = recvmsg(s, &msg, 0);
    if (r <= 0) {
        if (r < 0) perror("raw_shm: recvmsg");
        else fprintf(stderr, "raw_shm: server closed\n");
        free(cbuf); goto done;
    }
    /* Extract the fds. */
    int got = 0;
    for (struct cmsghdr *c = CMSG_FIRSTHDR(&msg); c; c = CMSG_NXTHDR(&msg, c)) {
        if (c->cmsg_level == SOL_SOCKET && c->cmsg_type == SCM_RIGHTS) {
            int n = (int)((c->cmsg_len - CMSG_LEN(0)) / sizeof(int));
            int *fds = (int *)CMSG_DATA(c);
            for (int i = 0; i < n && got < n_fds; i++) {
                if ((got % 2) == 0) {
                    out[got / 2].memfd = fds[i];
                } else {
                    out[got / 2].eventfd = fds[i];
                }
                got++;
            }
        }
    }
    free(cbuf);
    if (got != n_fds) {
        fprintf(stderr, "raw_shm: expected %d fds, got %d\n", n_fds, got);
        goto done;
    }
    /* mmap each ring. Memfd can be closed after mmap, but we keep it for
     * cleanup symmetry with the broker side. */
    for (int i = 0; i < n_rings; i++) {
        out[i].ring = mmap(NULL, SHM_TOTAL_SIZE, PROT_READ | PROT_WRITE,
                           MAP_SHARED, out[i].memfd, 0);
        if (out[i].ring == MAP_FAILED) {
            perror("raw_shm: mmap"); goto done;
        }
        if (shm_ring_check(out[i].ring) != 0) {
            fprintf(stderr, "raw_shm: ring header check failed\n");
            goto done;
        }
    }
    rc = 0;

done:
    if (s >= 0) close(s);
    if (rc != 0) raw_shm_close(out, n_rings);
    return rc;
}
