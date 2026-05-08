#ifndef BROKER_BENCH_RAW_SHM_H
#define BROKER_BENCH_RAW_SHM_H

/* Side-channel SHM ring setup for the bench's raw-shm mode.
 *
 * One side (the "server") creates the rings + eventfds and accepts a Unix
 * socket connection from the other side (the "client"). Server then sends
 * 2*n_rings file descriptors via SCM_RIGHTS. Client mmaps each ring.
 *
 * For one-way: 1 ring (producer→consumer).
 * For ping-pong: 2 rings (producer→consumer + consumer→producer).
 *
 * Convention: bench-producer is always the server (it owns the request ring).
 */

#include <stdint.h>

typedef struct {
    int   memfd;       /* dup of the memfd we sent (kept so we can close) */
    int   eventfd;     /* SPSC notify, signalled by the writer */
    void *ring;        /* mmap'd SHM_TOTAL_SIZE region */
    int   unix_sock;   /* For broker-shm only: kept open to signal "alive" to broker */
} raw_shm_endpoint_t;

/* Create n_rings rings + eventfds, listen on `path`, accept one connection,
 * send the (memfd,eventfd)*n_rings fds via SCM_RIGHTS, return endpoints to
 * the caller. Returns 0 on success, -1 on failure (anything created is freed).
 *
 * After this returns, the unix socket is closed; the rings stay alive via
 * mmap+memfd. */
int raw_shm_serve(const char *path, int n_rings,
                  raw_shm_endpoint_t *out);

/* Connect to `path`, recvmsg the (memfd,eventfd)*n_rings fds, mmap each. */
int raw_shm_connect(const char *path, int n_rings,
                    raw_shm_endpoint_t *out);

/* Connect to the broker's well-known unix socket, send the given handshake
 * line (e.g. "PUB\n" or "SUB topic\n"), receive "OK\n" + one (memfd, eventfd)
 * pair via SCM_RIGHTS. mmaps the ring. */
int broker_shm_connect(const char *path, const char *handshake_line,
                       raw_shm_endpoint_t *out);

void raw_shm_close(raw_shm_endpoint_t *ep, int n_rings);

#endif
