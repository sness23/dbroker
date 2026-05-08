#include "shm.h"
#include <string.h>

void shm_ring_init(void *ring_base) {
    shm_ring_header_t *h = (shm_ring_header_t *)ring_base;
    memset(h, 0, sizeof *h);
    h->magic      = SHM_RING_MAGIC;
    h->version    = SHM_RING_VERSION;
    h->slot_size  = SHM_SLOT_SIZE;
    h->slot_count = SHM_SLOT_COUNT;
    /* write_seq, read_seq stay zero */
}

int shm_ring_check(const void *ring_base) {
    const shm_ring_header_t *h = (const shm_ring_header_t *)ring_base;
    if (h->magic      != SHM_RING_MAGIC)   return -1;
    if (h->version    != SHM_RING_VERSION) return -1;
    if (h->slot_size  != SHM_SLOT_SIZE)    return -1;
    if (h->slot_count != SHM_SLOT_COUNT)   return -1;
    return 0;
}
