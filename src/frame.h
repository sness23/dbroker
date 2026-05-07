#ifndef BROKER_FRAME_H
#define BROKER_FRAME_H

#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

#define FRAME_VERSION    1u
#define FRAME_MAX_LEN    (1u << 20)  /* 1 MiB total frame size on wire */
#define FRAME_HEADER_LEN 4u          /* size of the leading u32 total_len */

/* Wire layout (little-endian):
 *   [u32 total_len][u8 version][u16 topic_len][topic UTF-8][payload]
 * where total_len counts every byte after the u32 itself.
 */

/* A parsed frame. Pointers are borrowed from the source buffer; do not free. */
typedef struct frame {
    uint8_t  version;
    uint16_t topic_len;
    const char *topic;          /* not NUL-terminated */
    uint32_t payload_len;
    const uint8_t *payload;
    size_t   wire_len;          /* total bytes consumed (= 4 + total_len) */
} frame_t;

typedef enum {
    FRAME_OK = 1,
    FRAME_NEED_MORE = 0,
    FRAME_ERR = -1,
} frame_parse_result_t;

/* Try to parse one frame from `buf`. On FRAME_OK, fills *out (with borrowed
 * pointers into `buf`) and *consumed with the number of bytes the frame
 * occupied (= 4 + total_len). */
frame_parse_result_t frame_parse(const uint8_t *buf, size_t len,
                                 frame_t *out, size_t *consumed);

/* Encode a frame into `buf`. Returns bytes written, or -1 if `bufcap` is
 * too small or any field exceeds limits. */
ssize_t frame_encode(uint8_t *buf, size_t bufcap,
                     const char *topic, uint16_t topic_len,
                     const uint8_t *payload, uint32_t payload_len);

static inline size_t frame_wire_size(uint16_t topic_len, uint32_t payload_len) {
    return 4u + 1u + 2u + (size_t)topic_len + (size_t)payload_len;
}

#endif
