/* Header-only verifier for MonsterXt raw XXH3-framed GatePeer.sample frames.
 * Copy both sample.h and xxh3.h into your C11 WASM guest and #include "sample.h". */
#ifndef MONSTERXT_SAMPLE_H
#define MONSTERXT_SAMPLE_H

#include "xxh3.h"

#include <stddef.h>
#include <stdint.h>
#include <string.h>

#ifndef XT_CHK_FRAME
#define XT_CHK_FRAME 8U
#endif
#if XT_CHK_FRAME < 1U || XT_CHK_FRAME > 16U
#error "XT_CHK_FRAME must be between 1 and 16"
#endif

#define XT_GATE_PEER_PREFIX 0x01U

struct xt_sample {
    const uint8_t *to;
    size_t to_len;
    const uint8_t *from;
    size_t from_len;
    uint64_t run;
    uint64_t timestamp;
    const uint8_t *data;
    size_t data_len;
};

static inline uint64_t xt_read_le64(const uint8_t *p) {
    uint64_t v = 0;
    for (int i = 0; i < 8; i++) {
        v |= (uint64_t)p[i] << (i * 8);
    }
    return v;
}

static inline int xt_read_varint(const uint8_t *buf, size_t len, size_t *pos, uint64_t *out) {
    uint64_t result = 0;
    for (unsigned shift = 0; shift < 70; shift += 7) {
        if (*pos >= len) {
            return 0;
        }
        uint8_t b = buf[(*pos)++];
        if (shift == 63 && b > 1) {
            return 0;
        }
        result |= (uint64_t)(b & 0x7fU) << shift;
        if ((b & 0x80U) == 0) {
            *out = result;
            return 1;
        }
    }
    return 0;
}

static inline int xt_read_len_delimited(const uint8_t *buf, size_t len, size_t *pos,
                                        const uint8_t **out_ptr, size_t *out_len) {
    uint64_t field_len = 0;
    if (!xt_read_varint(buf, len, pos, &field_len) || field_len > len - *pos) {
        return 0;
    }
    *out_ptr = buf + *pos;
    *out_len = (size_t)field_len;
    *pos += (size_t)field_len;
    return 1;
}

static inline int xt_parse_sample_body(const uint8_t *buf, size_t len, struct xt_sample *out) {
    size_t pos = 0;
    int has_timestamp = 0;
    out->data = NULL;
    out->data_len = 0;
    while (pos < len) {
        uint64_t tag = 0;
        if (!xt_read_varint(buf, len, &pos, &tag)) {
            return 0;
        }
        uint64_t field = tag >> 3;
        uint64_t wire_type = tag & 0x07U;
        if (field == 1 && wire_type == 0) {
            if (!xt_read_varint(buf, len, &pos, &out->timestamp)) {
                return 0;
            }
            has_timestamp = 1;
        } else if (field == 2 && wire_type == 2) {
            if (!xt_read_len_delimited(buf, len, &pos, &out->data, &out->data_len)) {
                return 0;
            }
        } else {
            return 0;
        }
    }
    return has_timestamp;
}

/* Verifies the XXH3 frame checksum, 0x01 GatePeer prefix, and protobuf sample
 * envelope. On success returns 1 with zero-copy pointers into `frame`. */
static int xt_verify_sample(const uint8_t *frame, size_t len, struct xt_sample *out) {
    *out = (struct xt_sample){0};
    if (len <= XT_CHK_FRAME + 1U) {
        return 0;
    }
    const uint8_t *payload = frame + XT_CHK_FRAME;
    size_t payload_len = len - XT_CHK_FRAME;
    uint8_t digest[16];
    xxh3_128(payload, payload_len, digest);
    if (memcmp(digest, frame, XT_CHK_FRAME) != 0) {
        return 0;
    }
    if (payload[0] != XT_GATE_PEER_PREFIX) {
        return 0;
    }

    const uint8_t *msg = payload + 1;
    size_t msg_len = payload_len - 1;
    size_t pos = 0;
    int has_to = 0;
    int has_from = 0;
    int has_run = 0;
    int has_sample = 0;
    const uint8_t *body = NULL;
    size_t body_len = 0;

    while (pos < msg_len) {
        uint64_t tag = 0;
        if (!xt_read_varint(msg, msg_len, &pos, &tag)) {
            return 0;
        }
        uint64_t field = tag >> 3;
        uint64_t wire_type = tag & 0x07U;
        if (field == 1 && wire_type == 2) {
            if (!xt_read_len_delimited(msg, msg_len, &pos, &out->to, &out->to_len) ||
                out->to_len == 0) {
                return 0;
            }
            has_to = 1;
        } else if (field == 2 && wire_type == 2) {
            if (!xt_read_len_delimited(msg, msg_len, &pos, &out->from, &out->from_len) ||
                out->from_len == 0) {
                return 0;
            }
            has_from = 1;
        } else if (field == 3 && wire_type == 1) {
            if (msg_len - pos < 8) {
                return 0;
            }
            out->run = xt_read_le64(msg + pos);
            pos += 8;
            has_run = (out->run != 0);
        } else if (field == 4 && wire_type == 2) {
            if (has_sample || !xt_read_len_delimited(msg, msg_len, &pos, &body, &body_len)) {
                return 0;
            }
            if (!xt_parse_sample_body(body, body_len, out)) {
                return 0;
            }
            has_sample = 1;
        } else {
            return 0;
        }
    }
    return has_to && has_from && has_run && has_sample;
}

#endif
