#ifndef BROKER_SHM_H
#define BROKER_SHM_H

#include <stdint.h>
#include <stddef.h>

/* Single-producer/single-consumer ring used by the SHM transport.
 *
 * Layout (mmap'd region):
 *   +--------------------------+
 *   | shm_ring_header_t        |  3 cache lines: immutable, writer's, reader's
 *   +--------------------------+
 *   | shm_slot_t  [slot_count] |  fixed-size slots, one frame per slot
 *   +--------------------------+
 *
 * Producer never blocks. On overflow (write outpaces read by >= slot_count),
 * the oldest entries are clobbered; the reader detects the gap and increments
 * a per-reader dropped counter. This matches the rest of the broker's
 * drop-oldest backpressure semantics.
 *
 * Atomics: writer publishes new entries with __ATOMIC_RELEASE on write_seq;
 * reader observes them with __ATOMIC_ACQUIRE. read_seq is published the same
 * way, but is advisory — the writer never blocks on it.
 */

#define SHM_RING_MAGIC       0x52494E47u           /* "RING" */
#define SHM_RING_VERSION     1u
#define SHM_SLOT_SIZE        256u                  /* bytes per slot */
#define SHM_SLOT_COUNT       4096u                 /* MUST be power of 2 */
#define SHM_RING_DATA_SIZE   ((size_t)SHM_SLOT_SIZE * (size_t)SHM_SLOT_COUNT)
#define SHM_RING_MASK        ((uint64_t)SHM_SLOT_COUNT - 1u)
#define SHM_FRAME_MAX        (SHM_SLOT_SIZE - 4u)  /* room left after wire_len */

#define SHM_CACHE_LINE       64u

/* All-zero header is invalid; magic must match after init. */
typedef struct {
    /* === immutable after init (cache line 0) === */
    uint32_t magic;       /* SHM_RING_MAGIC */
    uint32_t version;     /* SHM_RING_VERSION */
    uint32_t slot_size;
    uint32_t slot_count;
    uint8_t  pad_imm[SHM_CACHE_LINE - 16];

    /* === writer-owned (cache line 1) === */
    volatile uint64_t write_seq;
    uint8_t  pad_w[SHM_CACHE_LINE - sizeof(uint64_t)];

    /* === reader-owned (cache line 2) === */
    volatile uint64_t read_seq;
    uint8_t  pad_r[SHM_CACHE_LINE - sizeof(uint64_t)];
} shm_ring_header_t;

/* One slot. The wire frame (the entire v1 frame including the leading u32
 * total_len) is copied into payload[]; wire_len is the number of bytes used.
 * wire_len == 0 means "unused" (only meaningful pre-init). */
typedef struct {
    uint32_t wire_len;
    uint8_t  payload[SHM_SLOT_SIZE - sizeof(uint32_t)];
} shm_slot_t;

#define SHM_TOTAL_SIZE  (sizeof(shm_ring_header_t) + SHM_RING_DATA_SIZE)

/* Returns a pointer to the slot whose index is `seq & SHM_RING_MASK`. */
static inline shm_slot_t *shm_slot_at(void *ring_base, uint64_t seq) {
    shm_ring_header_t *h = (shm_ring_header_t *)ring_base;
    uint8_t *data = (uint8_t *)(h + 1);
    return (shm_slot_t *)(data + ((seq & SHM_RING_MASK) * (uint64_t)SHM_SLOT_SIZE));
}

/* Initialize a fresh ring. Caller has already mmap'd SHM_TOTAL_SIZE bytes. */
void shm_ring_init(void *ring_base);

/* Validate header magic/version after mmap. Returns 0 on OK, -1 on mismatch. */
int  shm_ring_check(const void *ring_base);

#endif
