/* Minimal zero-dependency C11 XXH3-128 (seed 0, canonical big-endian bytes).
 * Based on xxHash by Yann Collet (BSD 2-Clause License). */
#ifndef MONSTERXT_XXH3_H
#define MONSTERXT_XXH3_H

#include <stddef.h>
#include <stdint.h>

#define XXH3_PRIME32_1 0x9E3779B1U
#define XXH3_PRIME32_2 0x85EBCA77U
#define XXH3_PRIME32_3 0xC2B2AE3DU

#define XXH3_PRIME64_1 0x9E3779B185EBCA87ULL
#define XXH3_PRIME64_2 0xC2B2AE3D27D4EB4FULL
#define XXH3_PRIME64_3 0x165667B19E3779F9ULL
#define XXH3_PRIME64_4 0x85EBCA77C2B2AE63ULL
#define XXH3_PRIME64_5 0x27D4EB2F165667C5ULL

#define XXH3_PRIME_MX1 0x165667919E3779F9ULL
#define XXH3_PRIME_MX2 0x9FB21C651E98DF25ULL

#define XXH3_SECRET_DEFAULT_SIZE 192
#define XXH3_SECRET_SIZE_MIN 136
#define XXH3_STRIPE_LEN 64
#define XXH3_SECRET_CONSUME_RATE 8
#define XXH3_SECRET_LASTACC_START 7
#define XXH3_SECRET_MERGEACCS_START 11
#define XXH3_MIDSIZE_STARTOFFSET 3
#define XXH3_MIDSIZE_LASTOFFSET 17
#define XXH3_ACC_NB 8

static const uint8_t XXH3_K_SECRET[XXH3_SECRET_DEFAULT_SIZE] = {
    0xb8, 0xfe, 0x6c, 0x39, 0x23, 0xa4, 0x4b, 0xbe, 0x7c, 0x01, 0x81, 0x2c, 0xf7, 0x21, 0xad, 0x1c,
    0xde, 0xd4, 0x6d, 0xe9, 0x83, 0x90, 0x97, 0xdb, 0x72, 0x40, 0xa4, 0xa4, 0xb7, 0xb3, 0x67, 0x1f,
    0xcb, 0x79, 0xe6, 0x4e, 0xcc, 0xc0, 0xe5, 0x78, 0x82, 0x5a, 0xd0, 0x7d, 0xcc, 0xff, 0x72, 0x21,
    0xb8, 0x08, 0x46, 0x74, 0xf7, 0x43, 0x24, 0x8e, 0xe0, 0x35, 0x90, 0xe6, 0x81, 0x3a, 0x26, 0x4c,
    0x3c, 0x28, 0x52, 0xbb, 0x91, 0xc3, 0x00, 0xcb, 0x88, 0xd0, 0x65, 0x8b, 0x1b, 0x53, 0x2e, 0xa3,
    0x71, 0x64, 0x48, 0x97, 0xa2, 0x0d, 0xf9, 0x4e, 0x38, 0x19, 0xef, 0x46, 0xa9, 0xde, 0xac, 0xd8,
    0xa8, 0xfa, 0x76, 0x3f, 0xe3, 0x9c, 0x34, 0x3f, 0xf9, 0xdc, 0xbb, 0xc7, 0xc7, 0x0b, 0x4f, 0x1d,
    0x8a, 0x51, 0xe0, 0x4b, 0xcd, 0xb4, 0x59, 0x31, 0xc8, 0x9f, 0x7e, 0xc9, 0xd9, 0x78, 0x73, 0x64,
    0xea, 0xc5, 0xac, 0x83, 0x34, 0xd3, 0xeb, 0xc3, 0xc5, 0x81, 0xa0, 0xff, 0xfa, 0x13, 0x63, 0xeb,
    0x17, 0x0d, 0xdd, 0x51, 0xb7, 0xf0, 0xda, 0x49, 0xd3, 0x16, 0x55, 0x26, 0x29, 0xd4, 0x68, 0x9e,
    0x2b, 0x16, 0xbe, 0x58, 0x7d, 0x47, 0xa1, 0xfc, 0x8f, 0xf8, 0xb8, 0xd1, 0x7a, 0xd0, 0x31, 0xce,
    0x45, 0xcb, 0x3a, 0x8f, 0x95, 0x16, 0x04, 0x28, 0xaf, 0xd7, 0xfb, 0xca, 0xbb, 0x4b, 0x40, 0x7e,
};

struct xxh3_u128 {
    uint64_t low64;
    uint64_t high64;
};

static inline uint32_t xxh3_read_le32(const uint8_t *p) {
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

static inline uint64_t xxh3_read_le64(const uint8_t *p) {
    return (uint64_t)xxh3_read_le32(p) | ((uint64_t)xxh3_read_le32(p + 4) << 32);
}

static inline void xxh3_write_be64(uint8_t *p, uint64_t v) {
    p[0] = (uint8_t)(v >> 56);
    p[1] = (uint8_t)(v >> 48);
    p[2] = (uint8_t)(v >> 40);
    p[3] = (uint8_t)(v >> 32);
    p[4] = (uint8_t)(v >> 24);
    p[5] = (uint8_t)(v >> 16);
    p[6] = (uint8_t)(v >> 8);
    p[7] = (uint8_t)v;
}

static inline uint32_t xxh3_swap32(uint32_t x) {
    return ((x << 24) & 0xff000000U) | ((x << 8) & 0x00ff0000U) |
           ((x >> 8) & 0x0000ff00U) | ((x >> 24) & 0x000000ffU);
}

static inline uint64_t xxh3_swap64(uint64_t x) {
    return ((uint64_t)xxh3_swap32((uint32_t)x) << 32) | (uint64_t)xxh3_swap32((uint32_t)(x >> 32));
}

static inline uint32_t xxh3_rotl32(uint32_t x, int r) {
    return (x << r) | (x >> (32 - r));
}

static inline uint64_t xxh3_mult32to64(uint32_t a, uint32_t b) {
    return (uint64_t)a * (uint64_t)b;
}

static inline struct xxh3_u128 xxh3_mult64to128(uint64_t lhs, uint64_t rhs) {
    uint64_t lo_lo = xxh3_mult32to64((uint32_t)lhs, (uint32_t)rhs);
    uint64_t hi_lo = xxh3_mult32to64((uint32_t)(lhs >> 32), (uint32_t)rhs);
    uint64_t lo_hi = xxh3_mult32to64((uint32_t)lhs, (uint32_t)(rhs >> 32));
    uint64_t hi_hi = xxh3_mult32to64((uint32_t)(lhs >> 32), (uint32_t)(rhs >> 32));
    uint64_t cross = (lo_lo >> 32) + (uint32_t)hi_lo + lo_hi;
    uint64_t upper = (hi_lo >> 32) + (cross >> 32) + hi_hi;
    uint64_t lower = (cross << 32) | (uint32_t)lo_lo;
    struct xxh3_u128 r = { lower, upper };
    return r;
}

static inline uint64_t xxh3_mul128_fold64(uint64_t lhs, uint64_t rhs) {
    struct xxh3_u128 p = xxh3_mult64to128(lhs, rhs);
    return p.low64 ^ p.high64;
}

static inline uint64_t xxh64_avalanche(uint64_t h) {
    h ^= h >> 33;
    h *= XXH3_PRIME64_2;
    h ^= h >> 29;
    h *= XXH3_PRIME64_3;
    h ^= h >> 32;
    return h;
}

static inline uint64_t xxh3_avalanche(uint64_t h) {
    h ^= h >> 37;
    h *= XXH3_PRIME_MX1;
    h ^= h >> 32;
    return h;
}

static inline uint64_t xxh3_mix16b(const uint8_t *input, const uint8_t *secret) {
    uint64_t lo = xxh3_read_le64(input);
    uint64_t hi = xxh3_read_le64(input + 8);
    return xxh3_mul128_fold64(lo ^ xxh3_read_le64(secret), hi ^ xxh3_read_le64(secret + 8));
}

static inline struct xxh3_u128 xxh3_mix32b(struct xxh3_u128 acc, const uint8_t *in1,
                                            const uint8_t *in2, const uint8_t *secret) {
    acc.low64 += xxh3_mix16b(in1, secret);
    acc.low64 ^= xxh3_read_le64(in2) + xxh3_read_le64(in2 + 8);
    acc.high64 += xxh3_mix16b(in2, secret + 16);
    acc.high64 ^= xxh3_read_le64(in1) + xxh3_read_le64(in1 + 8);
    return acc;
}

static inline struct xxh3_u128 xxh3_len_0to16_128b(const uint8_t *input, size_t len) {
    const uint8_t *s = XXH3_K_SECRET;
    struct xxh3_u128 h;
    if (len > 8) {
        uint64_t bitflipl = xxh3_read_le64(s + 32) ^ xxh3_read_le64(s + 40);
        uint64_t bitfliph = xxh3_read_le64(s + 48) ^ xxh3_read_le64(s + 56);
        uint64_t in_lo = xxh3_read_le64(input);
        uint64_t in_hi = xxh3_read_le64(input + len - 8);
        struct xxh3_u128 m = xxh3_mult64to128(in_lo ^ in_hi ^ bitflipl, XXH3_PRIME64_1);
        m.low64 += (uint64_t)(len - 1) << 54;
        in_hi ^= bitfliph;
        m.high64 += (in_hi & 0xFFFFFFFF00000000ULL) + xxh3_mult32to64((uint32_t)in_hi, XXH3_PRIME32_2);
        m.low64 ^= xxh3_swap64(m.high64);
        h = xxh3_mult64to128(m.low64, XXH3_PRIME64_2);
        h.high64 += m.high64 * XXH3_PRIME64_2;
        h.low64 = xxh3_avalanche(h.low64);
        h.high64 = xxh3_avalanche(h.high64);
        return h;
    }
    if (len >= 4) {
        uint32_t in_lo = xxh3_read_le32(input);
        uint32_t in_hi = xxh3_read_le32(input + len - 4);
        uint64_t in64 = (uint64_t)in_lo + ((uint64_t)in_hi << 32);
        uint64_t bitflip = xxh3_read_le64(s + 16) ^ xxh3_read_le64(s + 24);
        struct xxh3_u128 m = xxh3_mult64to128(in64 ^ bitflip, XXH3_PRIME64_1 + ((uint64_t)len << 2));
        m.high64 += m.low64 << 1;
        m.low64 ^= m.high64 >> 3;
        m.low64 ^= m.low64 >> 35;
        m.low64 *= XXH3_PRIME_MX2;
        m.low64 ^= m.low64 >> 28;
        m.high64 = xxh3_avalanche(m.high64);
        return m;
    }
    if (len > 0) {
        uint8_t c1 = input[0];
        uint8_t c2 = input[len >> 1];
        uint8_t c3 = input[len - 1];
        uint32_t combinedl = ((uint32_t)c1 << 16) | ((uint32_t)c2 << 24) |
                             (uint32_t)c3 | ((uint32_t)len << 8);
        uint32_t combinedh = xxh3_rotl32(xxh3_swap32(combinedl), 13);
        uint64_t bitflipl = (uint64_t)(xxh3_read_le32(s) ^ xxh3_read_le32(s + 4));
        uint64_t bitfliph = (uint64_t)(xxh3_read_le32(s + 8) ^ xxh3_read_le32(s + 12));
        h.low64 = xxh64_avalanche((uint64_t)combinedl ^ bitflipl);
        h.high64 = xxh64_avalanche((uint64_t)combinedh ^ bitfliph);
        return h;
    }
    h.low64 = xxh64_avalanche(xxh3_read_le64(s + 64) ^ xxh3_read_le64(s + 72));
    h.high64 = xxh64_avalanche(xxh3_read_le64(s + 80) ^ xxh3_read_le64(s + 88));
    return h;
}

static inline struct xxh3_u128 xxh3_finalize_mid(struct xxh3_u128 acc, size_t len) {
    struct xxh3_u128 h;
    h.low64 = acc.low64 + acc.high64;
    h.high64 = (acc.low64 * XXH3_PRIME64_1) + (acc.high64 * XXH3_PRIME64_4) +
               ((uint64_t)len * XXH3_PRIME64_2);
    h.low64 = xxh3_avalanche(h.low64);
    h.high64 = (uint64_t)0 - xxh3_avalanche(h.high64);
    return h;
}

static inline struct xxh3_u128 xxh3_len_17to128_128b(const uint8_t *input, size_t len) {
    struct xxh3_u128 acc = { (uint64_t)len * XXH3_PRIME64_1, 0 };
    if (len > 32) {
        if (len > 64) {
            if (len > 96) {
                acc = xxh3_mix32b(acc, input + 48, input + len - 64, XXH3_K_SECRET + 96);
            }
            acc = xxh3_mix32b(acc, input + 32, input + len - 48, XXH3_K_SECRET + 64);
        }
        acc = xxh3_mix32b(acc, input + 16, input + len - 32, XXH3_K_SECRET + 32);
    }
    acc = xxh3_mix32b(acc, input, input + len - 16, XXH3_K_SECRET);
    return xxh3_finalize_mid(acc, len);
}

static inline struct xxh3_u128 xxh3_len_129to240_128b(const uint8_t *input, size_t len) {
    struct xxh3_u128 acc = { (uint64_t)len * XXH3_PRIME64_1, 0 };
    size_t i;
    for (i = 32; i < 160; i += 32) {
        acc = xxh3_mix32b(acc, input + i - 32, input + i - 16, XXH3_K_SECRET + i - 32);
    }
    acc.low64 = xxh3_avalanche(acc.low64);
    acc.high64 = xxh3_avalanche(acc.high64);
    for (i = 160; i <= len; i += 32) {
        acc = xxh3_mix32b(acc, input + i - 32, input + i - 16,
                          XXH3_K_SECRET + XXH3_MIDSIZE_STARTOFFSET + i - 160);
    }
    acc = xxh3_mix32b(acc, input + len - 16, input + len - 32,
                      XXH3_K_SECRET + XXH3_SECRET_SIZE_MIN - XXH3_MIDSIZE_LASTOFFSET - 16);
    return xxh3_finalize_mid(acc, len);
}

static inline void xxh3_accumulate_512(uint64_t acc[XXH3_ACC_NB], const uint8_t *input,
                                       const uint8_t *secret) {
    for (size_t i = 0; i < XXH3_ACC_NB; i++) {
        uint64_t data_val = xxh3_read_le64(input + i * 8);
        uint64_t data_key = data_val ^ xxh3_read_le64(secret + i * 8);
        acc[i ^ 1] += data_val;
        acc[i] += xxh3_mult32to64((uint32_t)data_key, (uint32_t)(data_key >> 32));
    }
}

static inline void xxh3_scramble_acc(uint64_t acc[XXH3_ACC_NB], const uint8_t *secret) {
    for (size_t i = 0; i < XXH3_ACC_NB; i++) {
        uint64_t v = acc[i];
        v ^= v >> 47;
        v ^= xxh3_read_le64(secret + i * 8);
        v *= XXH3_PRIME32_1;
        acc[i] = v;
    }
}

static inline uint64_t xxh3_merge_accs(const uint64_t acc[XXH3_ACC_NB], const uint8_t *secret,
                                       uint64_t start) {
    uint64_t r = start;
    for (size_t i = 0; i < 4; i++) {
        r += xxh3_mul128_fold64(acc[2 * i] ^ xxh3_read_le64(secret + 16 * i),
                                acc[2 * i + 1] ^ xxh3_read_le64(secret + 16 * i + 8));
    }
    return xxh3_avalanche(r);
}

static inline struct xxh3_u128 xxh3_hash_long_128b(const uint8_t *input, size_t len) {
    uint64_t acc[XXH3_ACC_NB] = {
        XXH3_PRIME32_3, XXH3_PRIME64_1, XXH3_PRIME64_2, XXH3_PRIME64_3,
        XXH3_PRIME64_4, XXH3_PRIME32_2, XXH3_PRIME64_5, XXH3_PRIME32_1,
    };
    const size_t stripes_per_block =
        (XXH3_SECRET_DEFAULT_SIZE - XXH3_STRIPE_LEN) / XXH3_SECRET_CONSUME_RATE;
    const size_t block_len = XXH3_STRIPE_LEN * stripes_per_block;
    const size_t nb_blocks = (len - 1) / block_len;
    for (size_t n = 0; n < nb_blocks; n++) {
        for (size_t s = 0; s < stripes_per_block; s++) {
            xxh3_accumulate_512(acc, input + n * block_len + s * XXH3_STRIPE_LEN,
                                XXH3_K_SECRET + s * XXH3_SECRET_CONSUME_RATE);
        }
        xxh3_scramble_acc(acc, XXH3_K_SECRET + XXH3_SECRET_DEFAULT_SIZE - XXH3_STRIPE_LEN);
    }
    const size_t nb_stripes = ((len - 1) - (block_len * nb_blocks)) / XXH3_STRIPE_LEN;
    for (size_t s = 0; s < nb_stripes; s++) {
        xxh3_accumulate_512(acc, input + nb_blocks * block_len + s * XXH3_STRIPE_LEN,
                            XXH3_K_SECRET + s * XXH3_SECRET_CONSUME_RATE);
    }
    xxh3_accumulate_512(
        acc, input + len - XXH3_STRIPE_LEN,
        XXH3_K_SECRET + XXH3_SECRET_DEFAULT_SIZE - XXH3_STRIPE_LEN - XXH3_SECRET_LASTACC_START);
    struct xxh3_u128 h;
    h.low64 = xxh3_merge_accs(acc, XXH3_K_SECRET + XXH3_SECRET_MERGEACCS_START,
                              (uint64_t)len * XXH3_PRIME64_1);
    h.high64 = xxh3_merge_accs(
        acc, XXH3_K_SECRET + XXH3_SECRET_DEFAULT_SIZE - XXH3_STRIPE_LEN - XXH3_SECRET_MERGEACCS_START,
        ~((uint64_t)len * XXH3_PRIME64_2));
    return h;
}

/* Computes XXH3-128 (seed 0) and writes canonical big-endian bytes matching
 * Node's XXHash128.hash() and Rust's xxh3_128().to_be_bytes(). */
static void xxh3_128(const uint8_t *input, size_t len, uint8_t out[16]) {
    struct xxh3_u128 h;
    if (len <= 16) {
        h = xxh3_len_0to16_128b(input, len);
    } else if (len <= 128) {
        h = xxh3_len_17to128_128b(input, len);
    } else if (len <= 240) {
        h = xxh3_len_129to240_128b(input, len);
    } else {
        h = xxh3_hash_long_128b(input, len);
    }
    xxh3_write_be64(out, h.high64);
    xxh3_write_be64(out + 8, h.low64);
}

#endif
