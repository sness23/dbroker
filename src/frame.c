#include "frame.h"
#include <string.h>

static inline uint32_t rd_u32_le(const uint8_t *p) {
    return  (uint32_t)p[0]
         | ((uint32_t)p[1] << 8)
         | ((uint32_t)p[2] << 16)
         | ((uint32_t)p[3] << 24);
}
static inline uint16_t rd_u16_le(const uint8_t *p) {
    return (uint16_t)p[0] | ((uint16_t)p[1] << 8);
}
static inline void wr_u32_le(uint8_t *p, uint32_t v) {
    p[0] = (uint8_t)(v       & 0xff);
    p[1] = (uint8_t)((v >> 8 ) & 0xff);
    p[2] = (uint8_t)((v >> 16) & 0xff);
    p[3] = (uint8_t)((v >> 24) & 0xff);
}
static inline void wr_u16_le(uint8_t *p, uint16_t v) {
    p[0] = (uint8_t)(v       & 0xff);
    p[1] = (uint8_t)((v >> 8) & 0xff);
}

frame_parse_result_t frame_parse(const uint8_t *buf, size_t len,
                                 frame_t *out, size_t *consumed) {
    if (len < 4) return FRAME_NEED_MORE;
    uint32_t total_len = rd_u32_le(buf);
    /* total_len must cover at least version(1) + topic_len(2) */
    if (total_len < 3 || total_len > FRAME_MAX_LEN) return FRAME_ERR;
    if (len < 4 + (size_t)total_len) return FRAME_NEED_MORE;

    const uint8_t *body = buf + 4;
    uint8_t  version   = body[0];
    uint16_t topic_len = rd_u16_le(body + 1);
    /* topic + version(1) + topic_len(2) must fit within total_len */
    if ((size_t)topic_len + 3u > (size_t)total_len) return FRAME_ERR;

    out->version     = version;
    out->topic_len   = topic_len;
    out->topic       = (const char *)(body + 3);
    out->payload     = body + 3 + topic_len;
    out->payload_len = (uint32_t)((size_t)total_len - 3u - (size_t)topic_len);
    out->wire_len    = 4u + (size_t)total_len;
    *consumed = out->wire_len;
    return FRAME_OK;
}

ssize_t frame_encode(uint8_t *buf, size_t bufcap,
                     const char *topic, uint16_t topic_len,
                     const uint8_t *payload, uint32_t payload_len) {
    size_t total_len = 1u + 2u + (size_t)topic_len + (size_t)payload_len;
    size_t wire = 4u + total_len;
    if (total_len < 3 || total_len > FRAME_MAX_LEN) return -1;
    if (wire > bufcap) return -1;

    wr_u32_le(buf, (uint32_t)total_len);
    buf[4] = FRAME_VERSION;
    wr_u16_le(buf + 5, topic_len);
    if (topic_len > 0)   memcpy(buf + 7,             topic,   topic_len);
    if (payload_len > 0) memcpy(buf + 7 + topic_len, payload, payload_len);
    return (ssize_t)wire;
}
