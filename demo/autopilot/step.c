#include "sample.h"

#include <math.h>
#include <stdint.h>
#include <string.h>

/*
 * MonsterXt Flight Control Law (WASM Reactor)
 *
 * Exports the exact MonsterApply ABI:
 *   uint8_t *input_buffer(uint32_t len);
 *   uint32_t step(const uint8_t *input, uint32_t len, uint64_t seq, uint32_t idx);
 *   uint8_t *output_buffer(void);
 *
 * Pure deterministic C11, fixed linear memory, zero heap allocation.
 * F-14 Tomcat flight control law (stabilized orbit + body-rate aerobatics).
 */

#define INPUT_KIND_SENSOR         1u
#define INPUT_KIND_COMMAND        2u
#define INPUT_KIND_COMMAND_BATCH  3u
#define INPUT_KIND_SENSOR_FRAMES  4u
#define INPUT_KIND_COMMAND_FRAMES 5u

#define SAMPLE_TAG_IMU       1u
#define SAMPLE_TAG_RF_CMD    2u
#define IMU_SAMPLE_WIRE_SIZE 60u

#define MODE_ORBIT        0u
#define MODE_AILERON_ROLL 1u
#define MODE_BARREL_ROLL  2u
#define MODE_LOOP         3u
#define MODE_HIGH_G_TURN  4u
#define MODE_DIVE         5u

#define PHASE_IDLE    0u
#define PHASE_ENTRY   1u
#define PHASE_EXEC    2u
#define PHASE_RECOVER 3u

#define MAX_SAMPLES 3u

/* SF Bay soft geofence center (Treasure Island / Berkeley — slightly east of SF
   so the western boundary stays along the Golden Gate / Ocean Beach coast). */
#define HOME_LAT_DEG       37.82f
#define HOME_LON_DEG      -122.34f
#define HOME_COS_LAT       0.7899f
#define FENCE_INNER_NM     8.0f
#define FENCE_BLEND_NM     10.5f
#define FENCE_MAX_VALID_NM 100.0f
#define FENCE_WEST_LON    -122.52f

struct imu_sample {
    float roll_deg;
    float pitch_deg;
    float heading_deg;
    float roll_rate_dps;
    float pitch_rate_dps;
    float yaw_rate_dps;
    float ias_kt;
    float alt_ft;
    float vsi_fpm;
    float lat_deg;
    float lon_deg;
    uint32_t crc32; /* IEEE 802.3 CRC32 over bytes 0..44 */
};

struct sensor_input {
    uint32_t kind;         /* INPUT_KIND_SENSOR */
    float dt_s;
    uint32_t sample_count; /* 1..=3 */
    uint32_t _pad;
    struct imu_sample samples[MAX_SAMPLES];
};

struct command_input {
    uint32_t kind;         /* INPUT_KIND_COMMAND */
    uint32_t mode;
    uint64_t mission_seq;
    float target_alt_ft;   /* <= 0 keeps current target */
    float target_ias_kt;   /* <= 0 keeps F-14 default (350 kt) */
    float param_deg;       /* orbit bank (ORBIT) or roll dir (+/-1) */
    uint32_t crc32;        /* IEEE 802.3 CRC32 over bytes 0..28 */
};

struct command_batch {
    uint32_t kind;         /* INPUT_KIND_COMMAND_BATCH */
    uint32_t cmd_count;    /* 1..=3 */
    struct command_input cmds[MAX_SAMPLES];
};

struct control_output {
    float roll;            /* -1..+1 yoke aileron (+ right) */
    float pitch;           /* -1..+1 yoke elevator (+ pull / nose up) */
    float yaw;             /* -1..+1 rudder (+ right) */
    float throttle;        /*  0..+1 throttle */
    uint32_t mode;
    uint32_t phase;
    uint64_t mission_seq;
    uint32_t crc32;        /* IEEE 802.3 CRC32 over bytes 0..32 */
    uint32_t _pad;
};

struct ap_state {
    uint32_t mode;
    uint32_t phase;
    uint64_t last_mission_seq;

    float target_alt_ft;
    float target_ias_kt;
    float orbit_bank_deg;

    /* Aerobatic maneuver tracking */
    float maneuver_dir;      /* +1.0 right, -1.0 left */
    float maneuver_accum;    /* accumulated roll or pitch degrees */
    float maneuver_timer;    /* sim seconds in current phase */
    float entry_alt_ft;
    float prev_roll_deg;     /* previous roll_deg for exact wrapped roll tracking */
    float prev_heading_deg;  /* previous heading_deg for exact wrapped turn tracking */

    /* PID integrators (part of consensus-checked WASM linear memory) */
    float roll_rate_int;
    float pitch_rate_int;
    float vsi_int;
    float ias_int;

    uint32_t initialized;
    struct control_output last_out;
};

static struct ap_state state;
static uint8_t input_bytes[1024];
static uint8_t output_bytes[sizeof(struct control_output)];

uint8_t *input_buffer(uint32_t len) {
    return len <= sizeof(input_bytes) ? input_bytes : NULL;
}

uint8_t *output_buffer(void) {
    return output_bytes;
}

static float clampf(float x, float lo, float hi) {
    if (!isfinite(x)) return 0.5f * (lo + hi);
    if (x < lo) return lo;
    if (x > hi) return hi;
    return x;
}

static float slew_limit(float prev, float target, float max_delta) {
    if (!isfinite(prev)) return isfinite(target) ? target : 0.0f;
    if (!isfinite(target) || !isfinite(max_delta)) return prev;
    float d = target - prev;
    if (d > max_delta) return prev + max_delta;
    if (d < -max_delta) return prev - max_delta;
    return target;
}

static float fabsf_local(float x) {
    return x < 0.0f ? -x : x;
}

static float wrap180(float deg) {
    if (!isfinite(deg)) return 0.0f;
    float x = fmodf(deg + 180.0f, 360.0f);
    if (x < 0.0f) x += 360.0f;
    return x - 180.0f;
}

static float wrap360(float deg) {
    if (!isfinite(deg)) return 0.0f;
    float x = fmodf(deg, 360.0f);
    if (x < 0.0f) x += 360.0f;
    return x;
}

static int imu_sample_is_valid(const struct imu_sample *s) {
    if (!isfinite(s->roll_deg) || !isfinite(s->pitch_deg) || !isfinite(s->heading_deg)
        || !isfinite(s->roll_rate_dps) || !isfinite(s->pitch_rate_dps) || !isfinite(s->yaw_rate_dps)
        || !isfinite(s->ias_kt) || !isfinite(s->alt_ft) || !isfinite(s->vsi_fpm)
        || !isfinite(s->lat_deg) || !isfinite(s->lon_deg)) {
        return 0;
    }
    if (s->roll_deg < -360.0f || s->roll_deg > 360.0f) return 0;
    if (s->pitch_deg < -180.0f || s->pitch_deg > 180.0f) return 0;
    if (s->heading_deg < -360.0f || s->heading_deg > 360.0f) return 0;
    if (s->roll_rate_dps < -1000.0f || s->roll_rate_dps > 1000.0f) return 0;
    if (s->pitch_rate_dps < -1000.0f || s->pitch_rate_dps > 1000.0f) return 0;
    if (s->yaw_rate_dps < -1000.0f || s->yaw_rate_dps > 1000.0f) return 0;
    if (s->ias_kt < -50.0f || s->ias_kt > 1200.0f) return 0;
    if (s->alt_ft < -2000.0f || s->alt_ft > 100000.0f) return 0;
    if (s->vsi_fpm < -60000.0f || s->vsi_fpm > 60000.0f) return 0;
    if (s->lat_deg < -90.0f || s->lat_deg > 90.0f) return 0;
    if (s->lon_deg < -180.0f || s->lon_deg > 180.0f) return 0;
    return 1;
}

static float median3(float a, float b, float c) {
    if (a > b) { float t = a; a = b; b = t; }
    if (b > c) { float t = b; b = c; c = t; }
    if (a > b) { float t = a; a = b; b = t; }
    return b;
}

static float circular_median3(float a, float b, float c) {
    float da = fabsf_local(wrap180(b - a)) + fabsf_local(wrap180(c - a));
    float db = fabsf_local(wrap180(a - b)) + fabsf_local(wrap180(c - b));
    float dc = fabsf_local(wrap180(a - c)) + fabsf_local(wrap180(b - c));
    if (da <= db && da <= dc) return wrap180(a);
    if (db <= dc) return wrap180(b);
    return wrap180(c);
}

static uint32_t crc32_ieee(const uint8_t *data, uint32_t len) {
    uint32_t crc = 0xFFFFFFFFu;
    for (uint32_t i = 0u; i < len; i++) {
        crc ^= (uint32_t)data[i];
        for (int b = 0; b < 8; b++) {
            uint32_t mask = -(crc & 1u);
            crc = (crc >> 1) ^ (0xEDB88320u & mask);
        }
    }
    return ~crc;
}

static int vote_samples(const struct sensor_input *in, struct imu_sample *out_voted) {
    struct imu_sample valid[MAX_SAMPLES];
    uint32_t n = 0u;
    for (uint32_t i = 0u; i < in->sample_count && i < MAX_SAMPLES; i++) {
        const struct imu_sample *s = &in->samples[i];
        if (s->crc32 == crc32_ieee((const uint8_t *)s, 44u) && imu_sample_is_valid(s)) {
            valid[n++] = *s;
        }
    }
    if (n == 0u) {
        return 0;
    }
    if (n >= 3u) {
        const struct imu_sample *a = &valid[0];
        const struct imu_sample *b = &valid[1];
        const struct imu_sample *c = &valid[2];
        struct imu_sample out;
        out.roll_deg = circular_median3(a->roll_deg, b->roll_deg, c->roll_deg);
        out.pitch_deg = median3(a->pitch_deg, b->pitch_deg, c->pitch_deg);
        out.heading_deg = wrap360(circular_median3(a->heading_deg, b->heading_deg, c->heading_deg));
        out.roll_rate_dps = median3(a->roll_rate_dps, b->roll_rate_dps, c->roll_rate_dps);
        out.pitch_rate_dps = median3(a->pitch_rate_dps, b->pitch_rate_dps, c->pitch_rate_dps);
        out.yaw_rate_dps = median3(a->yaw_rate_dps, b->yaw_rate_dps, c->yaw_rate_dps);
        out.ias_kt = median3(a->ias_kt, b->ias_kt, c->ias_kt);
        out.alt_ft = median3(a->alt_ft, b->alt_ft, c->alt_ft);
        out.vsi_fpm = median3(a->vsi_fpm, b->vsi_fpm, c->vsi_fpm);
        out.lat_deg = median3(a->lat_deg, b->lat_deg, c->lat_deg);
        out.lon_deg = median3(a->lon_deg, b->lon_deg, c->lon_deg);
        out.crc32 = 0u;
        *out_voted = out;
        return 1;
    }
    if (n == 2u) {
        const struct imu_sample *a = &valid[0];
        const struct imu_sample *b = &valid[1];
        struct imu_sample out;
        out.roll_deg = wrap180(a->roll_deg + 0.5f * wrap180(b->roll_deg - a->roll_deg));
        out.pitch_deg = 0.5f * (a->pitch_deg + b->pitch_deg);
        out.heading_deg = wrap360(a->heading_deg + 0.5f * wrap180(b->heading_deg - a->heading_deg));
        out.roll_rate_dps = 0.5f * (a->roll_rate_dps + b->roll_rate_dps);
        out.pitch_rate_dps = 0.5f * (a->pitch_rate_dps + b->pitch_rate_dps);
        out.yaw_rate_dps = 0.5f * (a->yaw_rate_dps + b->yaw_rate_dps);
        out.ias_kt = 0.5f * (a->ias_kt + b->ias_kt);
        out.alt_ft = 0.5f * (a->alt_ft + b->alt_ft);
        out.vsi_fpm = 0.5f * (a->vsi_fpm + b->vsi_fpm);
        out.lat_deg = 0.5f * (a->lat_deg + b->lat_deg);
        out.lon_deg = 0.5f * (a->lon_deg + b->lon_deg);
        out.crc32 = 0u;
        *out_voted = out;
        return 1;
    }
    struct imu_sample out = valid[0];
    out.roll_deg = wrap180(out.roll_deg);
    out.heading_deg = wrap360(out.heading_deg);
    out.crc32 = 0u;
    *out_voted = out;
    return 1;
}

static void reset_state(void) {
    memset(&state, 0, sizeof(state));
    state.mode = MODE_ORBIT;
    state.phase = PHASE_IDLE;
    state.target_alt_ft = 9000.0f;
    state.target_ias_kt = 350.0f;
    state.orbit_bank_deg = 15.0f;
    state.maneuver_dir = 1.0f;
    state.last_out.throttle = 0.62f;
    state.last_out.mode = state.mode;
    state.initialized = 1u;
}

static void box_limits(
    float *start_floor_ft,
    float *start_ceil_ft,
    float *hard_floor_ft,
    float *hard_ceil_ft,
    float *center_ft
) {
    *start_floor_ft = 7000.0f;
    *start_ceil_ft = 12000.0f;
    *hard_floor_ft = 4500.0f;
    *hard_ceil_ft = 24000.0f;
    *center_ft = 9000.0f;
}

static int command_is_valid(const struct command_input *cmd) {
    if (cmd->kind != INPUT_KIND_COMMAND) {
        return 0;
    }
    if (cmd->crc32 != crc32_ieee((const uint8_t *)cmd, 28u)) {
        return 0;
    }
    if (cmd->mode > MODE_DIVE
        || !isfinite(cmd->target_alt_ft)
        || !isfinite(cmd->target_ias_kt)
        || !isfinite(cmd->param_deg)) {
        return 0;
    }
    return 1;
}

static void handle_command(const struct command_input *cmd) {
    /* Verify app-level RF command checksum and payload bounds before trusting any field. */
    if (!command_is_valid(cmd)) {
        return;
    }
    if (cmd->mission_seq <= state.last_mission_seq) {
        return;
    }
    state.last_mission_seq = cmd->mission_seq;

    float start_floor, start_ceil, hard_floor, hard_ceil, center_ft;
    box_limits(&start_floor, &start_ceil, &hard_floor, &hard_ceil, &center_ft);

    if (cmd->target_alt_ft > 0.0f) {
        state.target_alt_ft = clampf(cmd->target_alt_ft, start_floor, start_ceil);
    } else if (state.target_alt_ft <= 0.0f || state.target_alt_ft < start_floor || state.target_alt_ft > start_ceil) {
        state.target_alt_ft = center_ft;
    }
    if (cmd->target_ias_kt > 0.0f) {
        state.target_ias_kt = clampf(cmd->target_ias_kt, 220.0f, 450.0f);
    } else if (state.target_ias_kt < 220.0f || state.target_ias_kt > 450.0f) {
        state.target_ias_kt = 350.0f;
    }

    state.mode = cmd->mode;
    state.maneuver_accum = 0.0f;
    state.maneuver_timer = 0.0f;

    if (cmd->mode == MODE_ORBIT) {
        state.phase = PHASE_IDLE;
        /* Explicit ORBIT reset clears accumulated PID integrators (e.g. post-crash teleport). */
        state.roll_rate_int = 0.0f;
        state.pitch_rate_int = 0.0f;
        state.vsi_int = 0.0f;
        state.ias_int = 0.0f;
        if (cmd->param_deg != 0.0f) {
            state.orbit_bank_deg = clampf(cmd->param_deg, -45.0f, 45.0f);
        } else {
            state.orbit_bank_deg = 15.0f;
        }
    } else {
        /* Aerobatic maneuver: bumpless entry (keep rate trim integrators intact) */
        state.phase = PHASE_ENTRY;
        state.maneuver_dir = (cmd->param_deg < 0.0f) ? -1.0f : 1.0f;
    }

    state.last_out.mode = state.mode;
    state.last_out.phase = state.phase;
    state.last_out.mission_seq = state.last_mission_seq;
}

/* Deterministic RF command voter under MonsterXt SYNC:
 * - Filters out any copy with a bad IEEE CRC32.
 * - Prefers a 2-of-3 byte-identical majority if present.
 * - Otherwise accepts a single valid CRC32 copy (e.g. leader radio dead, 1 follower heard RF). */
static void handle_command_batch(const struct command_batch *batch) {
    struct command_input valid[MAX_SAMPLES];
    uint32_t n = 0u;
    for (uint32_t i = 0u; i < batch->cmd_count && i < MAX_SAMPLES; i++) {
        const struct command_input *c = &batch->cmds[i];
        if (command_is_valid(c)) {
            valid[n++] = *c;
        }
    }
    if (n == 0u) {
        return;
    }
    for (uint32_t i = 0u; i < n; i++) {
        for (uint32_t j = i + 1u; j < n; j++) {
            if (memcmp(&valid[i], &valid[j], 28u) == 0) {
                handle_command(&valid[i]);
                return;
            }
        }
    }
    uint32_t best = 0u;
    for (uint32_t i = 1u; i < n; i++) {
        if (valid[i].mission_seq > valid[best].mission_seq) {
            best = i;
        }
    }
    handle_command(&valid[best]);
}

/* Inner-loop body-rate controller with F-14 dynamic-pressure scaling */
static void rate_controller(
    const struct imu_sample *s,
    float dt,
    float target_p,
    float target_q,
    float target_r,
    float *out_roll,
    float *out_pitch,
    float *out_yaw
) {
    float v = clampf(s->ias_kt, 180.0f, 520.0f);
    float q_scale = clampf((350.0f / v) * (350.0f / v), 0.55f, 2.0f);
    float kp_p = 0.0045f * q_scale;
    float ki_p = 0.0012f * q_scale;
    float kp_q = 0.014f * q_scale;
    float ki_q = 0.005f * q_scale;
    float kp_r = 0.008f * q_scale;
    float max_roll = 0.85f;
    float max_pitch = 0.85f;
    float max_yaw = 0.35f;

    float p_err = target_p - s->roll_rate_dps;
    state.roll_rate_int = clampf(state.roll_rate_int + p_err * dt, -35.0f, 35.0f);
    *out_roll = clampf(kp_p * p_err + ki_p * state.roll_rate_int, -max_roll, max_roll);

    float q_err = target_q - s->pitch_rate_dps;
    state.pitch_rate_int = clampf(state.pitch_rate_int + q_err * dt, -30.0f, 30.0f);
    *out_pitch = clampf(kp_q * q_err + ki_q * state.pitch_rate_int, -max_pitch, max_pitch);

    *out_yaw = clampf(kp_r * (target_r - s->yaw_rate_dps), -max_yaw, max_yaw);
}

static float coordinated_yaw_rate(const struct imu_sample *s) {
    float tas_mps = clampf(s->ias_kt * 0.514444f, 25.0f, 350.0f);
    float phi_rad = clampf(wrap180(s->roll_deg), -50.0f, 50.0f) * (3.14159265f / 180.0f);
    return clampf(
        (9.80665f * tanf(phi_rad) / tas_mps) * (180.0f / 3.14159265f),
        -15.0f,
        15.0f
    );
}

static float speed_throttle(const struct imu_sample *s, float dt, float target_ias) {
    float base_thr = 0.62f;
    float kp = 0.012f;
    float ki = 0.002f;
    float stall_ias = 175.0f;
    float overspeed_ias = 520.0f;
    float min_thr = 0.02f;
    if (s->ias_kt > overspeed_ias) {
        state.ias_int = 0.0f;
        return min_thr;
    }

    float ias_err = target_ias - s->ias_kt;
    state.ias_int = clampf(state.ias_int + ias_err * dt, -60.0f, 60.0f);
    float thr = clampf(base_thr + kp * ias_err + ki * state.ias_int, min_thr, 1.0f);
    if (s->ias_kt < stall_ias) {
        thr = 1.0f;
    }
    return thr;
}

static void fly_stabilized(
    const struct imu_sample *s,
    float dt,
    float target_bank_deg,
    float *out_roll,
    float *out_pitch,
    float *out_yaw,
    float *out_thr
) {
    float stall_low = 160.0f;
    float stall_high = 185.0f;
    float alt_err = state.target_alt_ft - s->alt_ft;
    /* Fast descent ramp: 0 at <=9,300 ft, 1 at >=10,300 ft (for target 9,000 ft).
       Descends briskly all the way from >12k down through 10k, then levels cleanly onto 9k. */
    float desc_blend = clampf((-alt_err - 300.0f) / 1000.0f, 0.0f, 1.0f);
    float max_climb_vsi = 6500.0f;
    float max_desc_vsi = 6500.0f + 7500.0f * desc_blend; /* up to 14,000 fpm when above 10.3k */
    float alt_kp = (alt_err < 0.0f) ? 6.0f : 4.0f;
    float trim_pitch = 2.0f;
    float min_pitch = -12.0f - 12.0f * desc_blend; /* -12 deg near 9k, down to -24 deg above 10.3k */
    if (s->ias_kt > 450.0f) {
        /* Shallow descent gently as airspeed climbs toward 500 kt so we never overspeed. */
        min_pitch += clampf((s->ias_kt - 450.0f) * 0.25f, 0.0f, 14.0f);
    }
    float max_pitch = 22.0f;
    float vsi_kp = 0.0045f;
    float vsi_ki = 0.0012f;
    float max_p = 65.0f;
    float max_q = 25.0f;

    /* Steep-dive recovery: keep 6 deg margin below commanded descent pitch when high so
       pull-out inertia never trips emergency recovery; keep strict (-12 deg) below 6500 ft. */
    float abs_roll = fabsf_local(wrap180(s->roll_deg));
    int inverted = (abs_roll >= 60.0f);
    float dive_limit = (s->alt_ft < 6500.0f) ? -12.0f : (min_pitch - 6.0f);
    int steep_dive = (s->pitch_deg < dive_limit);
    if (s->ias_kt < stall_high || steep_dive || inverted) {
        target_bank_deg = 0.0f;
    }
    if ((steep_dive && abs_roll > 45.0f) || inverted) {
        max_p = 95.0f;
    }

    float roll_err = wrap180(target_bank_deg - s->roll_deg);
    float target_p = clampf(1.5f * roll_err, -max_p, max_p);

    float target_pitch_deg;
    if (inverted) {
        /* Unload elevator and roll wings-level past 60 deg bank/inverted *before* applying any
           earth-frame pitch target (stall or dive), avoiding reversed body-pitch input while
           upside down. Full throttle still engages below 175 kt below. */
        target_pitch_deg = s->pitch_deg;
        max_q = 0.0f;
        state.vsi_int = 0.0f;
    } else if (s->ias_kt < stall_low) {
        target_pitch_deg = -4.0f;
        state.vsi_int = 0.0f;
    } else if (s->ias_kt < stall_high) {
        target_pitch_deg = 0.0f;
        state.vsi_int *= 0.95f;
    } else if (steep_dive) {
        target_pitch_deg = 12.0f;
        max_q = 42.0f;
        state.vsi_int = 0.0f;
    } else {
        float target_vsi = clampf(alt_err * alt_kp, -max_desc_vsi, max_climb_vsi);
        float vsi_err = target_vsi - s->vsi_fpm;
        state.vsi_int = clampf(state.vsi_int + vsi_err * dt, -500.0f, 500.0f);

        float bank_rad = clampf(wrap180(s->roll_deg), -50.0f, 50.0f) * (3.14159265f / 180.0f);
        float bank_ff = 3.5f * (1.0f / cosf(bank_rad) - 1.0f);
        target_pitch_deg = clampf(
            trim_pitch + vsi_kp * vsi_err + vsi_ki * state.vsi_int + bank_ff,
            min_pitch,
            max_pitch
        );
    }

    float pitch_err = target_pitch_deg - s->pitch_deg;
    float target_q = (max_q > 0.0f) ? clampf(1.5f * pitch_err, -max_q, max_q) : 0.0f;
    if (max_q == 0.0f) {
        state.pitch_rate_int *= 0.8f;
    }
    float target_r = inverted ? 0.0f : coordinated_yaw_rate(s);

    rate_controller(s, dt, target_p, target_q, target_r, out_roll, out_pitch, out_yaw);
    if (steep_dive && abs_roll < 55.0f && s->ias_kt >= stall_high) {
        /* Extra pull-out authority at high airspeed where dynamic-pressure scaling softens elevator. */
        float dive_ff = clampf((dive_limit - s->pitch_deg) * 0.015f, 0.0f, 0.45f);
        *out_pitch = clampf(*out_pitch + dive_ff, -0.85f, 0.80f);
    }
    int idle_descent = (desc_blend > 0.25f && s->ias_kt > 260.0f);
    if (s->ias_kt < 175.0f) {
        *out_thr = 1.0f;
    } else if (steep_dive || idle_descent) {
        state.ias_int = 0.0f;
        *out_thr = 0.02f;
    } else {
        *out_thr = speed_throttle(s, dt, state.target_ias_kt);
    }
}

/* Autonomous SF Bay soft geofence bank target (used in MODE_ORBIT and PHASE_RECOVER).
   Inside 8 NM: returns base_bank unchanged.
   Outside 8 NM (or west of the Golden Gate coastline): smoothly blends toward a
   proportional bank steering back toward SF Bay (37.82 N, -122.34 W).
   Disabled automatically when lat/lon is unset (0,0) or >100 NM away (--no-teleport elsewhere). */
static float geofence_bank(const struct imu_sample *s, float base_bank, float max_home_bank) {
    if (fabsf_local(s->lat_deg) < 0.01f && fabsf_local(s->lon_deg) < 0.01f) {
        return base_bank;
    }
    float north_nm = (s->lat_deg - HOME_LAT_DEG) * 60.0f;
    float east_nm  = (s->lon_deg - HOME_LON_DEG) * 60.0f * HOME_COS_LAT;
    float dist_nm  = sqrtf(north_nm * north_nm + east_nm * east_nm);
    if (dist_nm > FENCE_MAX_VALID_NM) {
        return base_bank;
    }

    float alpha_r = clampf((dist_nm - FENCE_INNER_NM) / (FENCE_BLEND_NM - FENCE_INNER_NM), 0.0f, 1.0f);
    float alpha_w = (s->lon_deg < FENCE_WEST_LON)
        ? clampf((FENCE_WEST_LON - s->lon_deg) / 0.04f, 0.0f, 1.0f)
        : 0.0f;
    float alpha = (alpha_w > alpha_r) ? alpha_w : alpha_r;
    if (alpha <= 0.0f) {
        return base_bank;
    }

    float bearing_deg = atan2f(-east_nm, -north_nm) * (180.0f / 3.14159265f);
    float hdg_err = wrap180(bearing_deg - s->heading_deg);
    float home_bank;
    if (fabsf_local(hdg_err) > 155.0f) {
        /* Avoid left/right chatter when flying directly away from center: commit to one side. */
        home_bank = (wrap180(s->roll_deg) < -5.0f) ? -max_home_bank : max_home_bank;
    } else {
        home_bank = clampf(0.75f * hdg_err, -max_home_bank, max_home_bank);
    }
    return base_bank + alpha * (home_bank - base_bank);
}

static void fly_aerobatic(
    const struct imu_sample *s,
    float dt,
    float *out_roll,
    float *out_pitch,
    float *out_yaw,
    float *out_thr
) {
    float overspeed_ias = 520.0f;
    state.maneuver_timer += dt;

    /* Overspeed safety: abort any active stunt and recover to level/orbit */
    if (s->ias_kt > overspeed_ias && state.phase != PHASE_RECOVER) {
        state.phase = PHASE_RECOVER;
        state.maneuver_timer = 0.0f;
        state.vsi_int = 0.0f;
    }

    if (state.phase == PHASE_ENTRY) {
        float abs_roll = fabsf_local(wrap180(s->roll_deg));
        if (s->ias_kt < 185.0f || abs_roll >= 60.0f) {
            state.mode = MODE_ORBIT;
            state.phase = PHASE_IDLE;
            state.maneuver_timer = 0.0f;
            float orbit_bank = geofence_bank(s, state.orbit_bank_deg, 35.0f);
            fly_stabilized(s, dt, orbit_bank, out_roll, out_pitch, out_yaw, out_thr);
            return;
        }
        /* Level wings (or lean smoothly into turn for HIGH_G_TURN), set entry pitch & energy */
        float entry_pitch = (state.mode == MODE_DIVE) ? -8.0f
            : ((state.mode == MODE_LOOP || state.mode == MODE_HIGH_G_TURN) ? 2.0f : 10.0f);
        float entry_thr = (state.mode == MODE_DIVE || s->pitch_deg < -12.0f || s->ias_kt > 420.0f) ? 0.02f
            : ((state.mode == MODE_LOOP) ? 1.0f
                : ((state.mode == MODE_HIGH_G_TURN) ? 0.90f : 0.82f));
        float min_ias = (state.mode == MODE_LOOP) ? 310.0f
            : ((state.mode == MODE_HIGH_G_TURN) ? 280.0f
                : ((state.mode == MODE_DIVE) ? 210.0f : 260.0f));

        /* Safety altitude floor before starting a loop */
        if (state.mode == MODE_LOOP && s->alt_ft < 3500.0f) {
            entry_pitch = 10.0f;
        }

        float entry_roll = (state.mode == MODE_HIGH_G_TURN) ? (state.maneuver_dir * 20.0f) : 0.0f;
        float target_p = clampf(1.0f * wrap180(entry_roll - s->roll_deg), -28.0f, 28.0f);
        float target_q = clampf(1.0f * (entry_pitch - s->pitch_deg), -10.0f, 10.0f);
        float target_r = coordinated_yaw_rate(s);
        rate_controller(s, dt, target_p, target_q, target_r, out_roll, out_pitch, out_yaw);
        *out_thr = entry_thr;

        int wings_ok = (state.mode == MODE_HIGH_G_TURN)
            ? (abs_roll < 35.0f && fabsf_local(s->roll_rate_dps) < 25.0f)
            : ((state.mode == MODE_DIVE)
                ? (abs_roll < 15.0f && fabsf_local(s->roll_rate_dps) < 20.0f)
                : (abs_roll < 8.0f && fabsf_local(s->roll_rate_dps) < 15.0f));
        int pitch_ok = (state.mode == MODE_LOOP)
            ? (s->pitch_deg > -5.0f && s->alt_ft >= 3200.0f)
            : ((state.mode == MODE_HIGH_G_TURN)
                ? (s->pitch_deg > -6.0f && s->pitch_deg < 16.0f)
                : ((state.mode == MODE_DIVE)
                    ? (s->pitch_deg < 10.0f)
                    : (s->pitch_deg >= 6.0f)));
        int speed_ok = s->ias_kt >= min_ias;

        if (wings_ok && pitch_ok && speed_ok) {
            state.phase = PHASE_EXEC;
            state.maneuver_accum = 0.0f;
            state.maneuver_timer = 0.0f;
            state.entry_alt_ft = s->alt_ft;
            state.prev_roll_deg = s->roll_deg;
            state.prev_heading_deg = s->heading_deg;
            state.roll_rate_int = 0.0f;
            state.pitch_rate_int = 0.0f;
        } else if (state.maneuver_timer > 6.0f) {
            /* Never force a stunt from an unstabilized attitude; abort safely back to orbit */
            state.mode = MODE_ORBIT;
            state.phase = PHASE_IDLE;
            state.maneuver_timer = 0.0f;
        }
        return;
    }

    if (state.phase == PHASE_EXEC) {
        /* Low-speed departure guard (non-dive stunts). Thresholds stay safely below natural
           aerobatic deceleration — in particular MODE_LOOP only aborts on a genuine tail-slide
           (< 95 kt) so normal 120-170 kt vertical loop apexes never false-abort. */
        if (state.mode != MODE_DIVE) {
            float stall_abort_ias = (state.mode == MODE_LOOP) ? 95.0f
                : ((state.mode == MODE_HIGH_G_TURN) ? 155.0f
                    : ((state.mode == MODE_BARREL_ROLL) ? 145.0f : 150.0f));
            if (s->ias_kt < stall_abort_ias) {
                state.phase = PHASE_RECOVER;
                state.maneuver_timer = 0.0f;
                state.vsi_int = 0.0f;
                float recover_bank = geofence_bank(s, 0.0f, 25.0f);
                fly_stabilized(s, dt, recover_bank, out_roll, out_pitch, out_yaw, out_thr);
                return;
            }
        }

        float target_p = 0.0f;
        float target_q = 0.0f;
        float target_r = 0.0f;
        float thr = 0.95f;
        float done_deg = 335.0f;

        if (state.mode == MODE_AILERON_ROLL) {
            target_p = state.maneuver_dir * 140.0f;
            target_q = 0.0f;
            thr = 0.80f;
            float droll = wrap180(s->roll_deg - state.prev_roll_deg) * state.maneuver_dir;
            state.prev_roll_deg = s->roll_deg;
            if (droll > 0.0f) {
                state.maneuver_accum += droll;
            }
            done_deg = 335.0f;
        } else if (state.mode == MODE_BARREL_ROLL) {
            /* Coordinated helical roll + positive pitch keeps positive G around the corkscrew */
            target_p = state.maneuver_dir * 65.0f;
            target_q = 14.0f;
            thr = 0.72f;
            float droll = wrap180(s->roll_deg - state.prev_roll_deg) * state.maneuver_dir;
            state.prev_roll_deg = s->roll_deg;
            if (droll > 0.0f) {
                state.maneuver_accum += droll;
            }
            done_deg = 335.0f;
        } else if (state.mode == MODE_HIGH_G_TURN) {
            /* Steep ~70 deg (~2.9G) level break turn with coordinated pitch pull & altitude hold */
            float bank_mag = 70.0f;
            if (s->ias_kt < 240.0f) {
                bank_mag = clampf(45.0f + (s->ias_kt - 200.0f) * (25.0f / 40.0f), 45.0f, 70.0f);
            }
            float target_bank = state.maneuver_dir * bank_mag;
            target_p = clampf(2.0f * wrap180(target_bank - s->roll_deg), -55.0f, 55.0f);

            float tas_mps = clampf(s->ias_kt * 0.514444f, 60.0f, 350.0f);
            float phi_rad = clampf(wrap180(s->roll_deg), -74.0f, 74.0f) * (3.14159265f / 180.0f);
            float abs_phi = fabsf_local(phi_rad);
            float q_ff = (9.80665f * tanf(abs_phi) * sinf(abs_phi) / tas_mps) * (180.0f / 3.14159265f);

            float alt_err = state.entry_alt_ft - s->alt_ft;
            float target_vsi = clampf(2.5f * alt_err, -2500.0f, 2500.0f);
            float q_alt = clampf(0.0045f * (target_vsi - s->vsi_fpm), -10.0f, 14.0f);
            float pitch_guard = 0.0f;
            if (s->pitch_deg > 10.0f) {
                pitch_guard = -1.0f * (s->pitch_deg - 10.0f);
            } else if (s->pitch_deg < -3.0f) {
                pitch_guard = 1.4f * (-3.0f - s->pitch_deg);
            }
            target_q = clampf(q_ff + q_alt + pitch_guard, -8.0f, 26.0f);
            target_r = clampf((9.80665f * sinf(phi_rad) / tas_mps) * (180.0f / 3.14159265f), -10.0f, 10.0f);

            thr = speed_throttle(s, dt, 360.0f);
            float dpsi = wrap180(s->heading_deg - state.prev_heading_deg) * state.maneuver_dir;
            state.prev_heading_deg = s->heading_deg;
            if (dpsi > 0.0f) {
                state.maneuver_accum += dpsi;
            }
            done_deg = 165.0f;
        } else if (state.mode == MODE_DIVE) {
            /* MODE_DIVE: dramatic steep (-68 deg) wings-level nose dive at idle throttle
               down to a speed-scaled pull-out floor (~8,000-9,200 ft -> bottoms ~6,300 ft).
               If steep bank/inversion develops during dive entry, roll upright and unload pitch first. */
            float abs_roll = fabsf_local(wrap180(s->roll_deg));
            if (abs_roll >= 60.0f) {
                target_p = clampf(1.8f * wrap180(0.0f - s->roll_deg), -75.0f, 75.0f);
                target_q = 0.0f;
                target_r = 0.0f;
                state.pitch_rate_int *= 0.8f;
            } else {
                target_p = clampf(1.8f * wrap180(0.0f - s->roll_deg), -55.0f, 55.0f);
                float dive_pitch = -68.0f;
                if (s->ias_kt > 450.0f) {
                    dive_pitch += clampf((s->ias_kt - 450.0f) * 0.85f, 0.0f, 43.0f);
                }
                target_q = clampf(1.5f * (dive_pitch - s->pitch_deg), -30.0f, 35.0f);
                target_r = coordinated_yaw_rate(s);
            }
            thr = 0.02f;
            done_deg = 1e9f;
        } else {
            /* MODE_LOOP: brisk body-rate pull-up over the top with zero gimbal-lock issues;
               keep full thrust over the top if airspeed is below 220 kt, otherwise cut to idle
               on the backside so dive exit speed stays crisp. */
            target_p = 0.0f;
            target_q = 28.0f;
            thr = (state.maneuver_accum < 165.0f || s->ias_kt < 220.0f) ? 1.0f : 0.02f;
            if (s->pitch_rate_dps > 0.0f) {
                state.maneuver_accum += s->pitch_rate_dps * dt;
            }
            done_deg = 340.0f;
        }

        rate_controller(s, dt, target_p, target_q, target_r, out_roll, out_pitch, out_yaw);
        if (state.mode == MODE_HIGH_G_TURN) {
            /* Direct load-factor elevator feedforward (1/cos(phi)-1) overcomes high-speed
               q_scale softening so the 70 deg break turn pulls a real ~3G level turn. */
            float abs_phi = clampf(fabsf_local(wrap180(s->roll_deg)), 0.0f, 74.0f) * (3.14159265f / 180.0f);
            float turn_pitch_ff = clampf(0.11f * (1.0f / cosf(abs_phi) - 1.0f), 0.0f, 0.28f);
            *out_pitch = clampf(*out_pitch + turn_pitch_ff, -0.85f, 0.85f);
        }
        *out_thr = thr;

        /* Seamless LOOP -> NOSE DIVE transition right on the vertical backside (~270+ deg,
           just past straight-down where Euler roll is upright and nose points at the ground):
           hold the steep dive down toward SF Bay instead of leveling off early! */
        if (state.mode == MODE_LOOP
            && state.maneuver_accum >= 270.0f
            && s->alt_ft > 9500.0f
            && fabsf_local(wrap180(s->roll_deg)) < 45.0f
            && s->pitch_deg < -45.0f) {
            state.mode = MODE_DIVE;
            state.phase = PHASE_EXEC;
            state.maneuver_accum = 0.0f;
            state.maneuver_timer = 0.0f;
            state.vsi_int = 0.0f;
            return;
        }

        float max_time = (state.mode == MODE_LOOP) ? 28.0f
            : ((state.mode == MODE_HIGH_G_TURN) ? 26.0f
                : ((state.mode == MODE_DIVE) ? 24.0f : 12.0f));
        float pullout_alt = 8000.0f + clampf((s->ias_kt - 320.0f) * 10.0f, 0.0f, 1200.0f);
        int dive_done = (state.mode == MODE_DIVE && (s->alt_ft <= pullout_alt || s->ias_kt >= 495.0f));
        if (dive_done || state.maneuver_accum >= done_deg || state.maneuver_timer > max_time) {
            state.phase = PHASE_RECOVER;
            state.maneuver_timer = 0.0f;
            state.vsi_int = 0.0f;
        }
        return;
    }

    /* PHASE_RECOVER: roll smoothly to wings-level (or gentle homing bank if outside 8 NM).
       Keep wings strictly level during a steep dive pull-out. */
    float recover_bank = (state.mode == MODE_DIVE && s->pitch_deg < -12.0f)
        ? 0.0f
        : geofence_bank(s, 0.0f, 25.0f);
    fly_stabilized(s, dt, recover_bank, out_roll, out_pitch, out_yaw, out_thr);
    float recover_max_t = (state.mode == MODE_DIVE) ? 8.0f : 5.0f;
    if ((fabsf_local(wrap180(s->roll_deg - recover_bank)) < 10.0f && fabsf_local(s->pitch_deg) < 12.0f
         && state.maneuver_timer > 1.5f)
        || state.maneuver_timer > recover_max_t) {
        state.mode = MODE_ORBIT;
        state.phase = PHASE_IDLE;
        state.maneuver_timer = 0.0f;
    }
}

static void handle_sensor(const struct sensor_input *in) {
    if (in->sample_count == 0u || in->sample_count > MAX_SAMPLES) {
        __builtin_trap();
    }
    float dt = isfinite(in->dt_s) ? clampf(in->dt_s, 0.005f, 0.25f) : 0.033f;
    struct imu_sample s;
    if (!vote_samples(in, &s)) {
        /* All incoming IMU samples failed CRC32: hold previous control output safely. */
        return;
    }

    float start_floor, start_ceil, hard_floor, hard_ceil, center_ft;
    box_limits(&start_floor, &start_ceil, &hard_floor, &hard_ceil, &center_ft);

    /* Two-band altitude guard: stunts may only start inside [start_floor, start_ceil]
       (except MODE_DIVE, which is explicitly meant to start above start_ceil!),
       and once executing are allowed to finish inside [hard_floor, hard_ceil]. */
    if (state.mode != MODE_ORBIT) {
        int outside_start = (state.mode == MODE_DIVE)
            ? (s.alt_ft < start_floor || s.alt_ft > hard_ceil)
            : (s.alt_ft < start_floor || s.alt_ft > start_ceil);
        int outside_hard = (s.alt_ft < hard_floor || s.alt_ft > hard_ceil);
        if ((state.phase == PHASE_ENTRY && outside_start) || outside_hard) {
            state.mode = MODE_ORBIT;
            state.phase = PHASE_IDLE;
            state.maneuver_timer = 0.0f;
        }
    }

    float roll = 0.0f;
    float pitch = 0.0f;
    float yaw = 0.0f;
    float throttle = 0.75f;

    if (state.mode == MODE_ORBIT) {
        float orbit_bank = geofence_bank(&s, state.orbit_bank_deg, 35.0f);
        fly_stabilized(&s, dt, orbit_bank, &roll, &pitch, &yaw, &throttle);
    } else {
        fly_aerobatic(&s, dt, &roll, &pitch, &yaw, &throttle);
    }

    /* Fly-by-wire stick/throttle slew-rate limiter for smooth pilot-like transitions.
       Bypass throttle slew during stall/overspeed protection so safety response stays instant. */
    roll = slew_limit(state.last_out.roll, roll, 2.0f * dt);
    pitch = slew_limit(state.last_out.pitch, pitch, 2.0f * dt);
    yaw = slew_limit(state.last_out.yaw, yaw, 1.5f * dt);
    if (s.ias_kt >= 175.0f && s.ias_kt <= 520.0f) {
        throttle = slew_limit(state.last_out.throttle, throttle, 1.2f * dt);
    }

    roll = clampf(roll, -1.0f, 1.0f);
    pitch = clampf(pitch, -1.0f, 1.0f);
    yaw = clampf(yaw, -1.0f, 1.0f);
    throttle = clampf(throttle, 0.0f, 1.0f);

    if (!isfinite(state.roll_rate_int)) state.roll_rate_int = 0.0f;
    if (!isfinite(state.pitch_rate_int)) state.pitch_rate_int = 0.0f;
    if (!isfinite(state.vsi_int)) state.vsi_int = 0.0f;
    if (!isfinite(state.ias_int)) state.ias_int = 0.0f;
    if (!isfinite(state.maneuver_accum)) state.maneuver_accum = 0.0f;
    if (!isfinite(state.maneuver_timer)) state.maneuver_timer = 0.0f;

    state.last_out.roll = roll;
    state.last_out.pitch = pitch;
    state.last_out.yaw = yaw;
    state.last_out.throttle = throttle;
    state.last_out.mode = state.mode;
    state.last_out.phase = state.phase;
    state.last_out.mission_seq = state.last_mission_seq;
}

static int sample_sender_seen(
    const uint8_t *froms[MAX_SAMPLES],
    const size_t lens[MAX_SAMPLES],
    uint32_t count,
    const uint8_t *from,
    size_t len
) {
    for (uint32_t i = 0u; i < count; i++) {
        if (lens[i] == len && memcmp(froms[i], from, len) == 0) {
            return 1;
        }
    }
    return 0;
}

static int accept_sample_frame(
    const uint8_t *frame,
    size_t len,
    uint8_t expected_tag,
    size_t expected_len,
    const uint8_t *seen_from[MAX_SAMPLES],
    size_t seen_len[MAX_SAMPLES],
    uint32_t *seen_count,
    struct xt_sample *out
) {
    if (!xt_verify_sample(frame, len, out)) {
        return 0;
    }
    if (out->data_len != expected_len || out->data[0] != expected_tag) {
        return 0;
    }
    if (*seen_count >= MAX_SAMPLES ||
        sample_sender_seen(seen_from, seen_len, *seen_count, out->from, out->from_len)) {
        return 0;
    }
    seen_from[*seen_count] = out->from;
    seen_len[*seen_count] = out->from_len;
    *seen_count += 1u;
    return 1;
}

static void handle_sensor_frames(const uint8_t *input, uint32_t len) {
    if (len < 12u) {
        return;
    }
    float dt_s = 0.0f;
    uint32_t frame_count = 0u;
    memcpy(&dt_s, input + 4u, sizeof(dt_s));
    memcpy(&frame_count, input + 8u, sizeof(frame_count));
    if (frame_count == 0u || frame_count > MAX_SAMPLES) {
        return;
    }
    struct sensor_input in;
    memset(&in, 0, sizeof(in));
    in.kind = INPUT_KIND_SENSOR;
    in.dt_s = dt_s;

    const uint8_t *seen_from[MAX_SAMPLES];
    size_t seen_len[MAX_SAMPLES];
    uint32_t seen_count = 0u;
    size_t pos = 12u;
    for (uint32_t i = 0u; i < frame_count; i++) {
        if ((size_t)len - pos < 2u) {
            return;
        }
        uint16_t flen = (uint16_t)input[pos] | ((uint16_t)input[pos + 1u] << 8);
        pos += 2u;
        if ((size_t)len - pos < flen) {
            return;
        }
        const uint8_t *frame = input + pos;
        pos += flen;

        struct xt_sample xs;
        if (!accept_sample_frame(
                frame,
                flen,
                SAMPLE_TAG_IMU,
                1u + IMU_SAMPLE_WIRE_SIZE,
                seen_from,
                seen_len,
                &seen_count,
                &xs)) {
            continue;
        }
        memcpy(&in.samples[in.sample_count], xs.data + 13u, sizeof(struct imu_sample));
        in.sample_count += 1u;
    }
    if (pos != len || in.sample_count == 0u) {
        return;
    }
    handle_sensor(&in);
}

static void handle_command_frames(const uint8_t *input, uint32_t len) {
    if (len < 8u) {
        return;
    }
    uint32_t frame_count = 0u;
    memcpy(&frame_count, input + 4u, sizeof(frame_count));
    if (frame_count == 0u || frame_count > MAX_SAMPLES) {
        return;
    }
    struct command_batch batch;
    memset(&batch, 0, sizeof(batch));
    batch.kind = INPUT_KIND_COMMAND_BATCH;

    const uint8_t *seen_from[MAX_SAMPLES];
    size_t seen_len[MAX_SAMPLES];
    uint32_t seen_count = 0u;
    size_t pos = 8u;
    for (uint32_t i = 0u; i < frame_count; i++) {
        if ((size_t)len - pos < 2u) {
            return;
        }
        uint16_t flen = (uint16_t)input[pos] | ((uint16_t)input[pos + 1u] << 8);
        pos += 2u;
        if ((size_t)len - pos < flen) {
            return;
        }
        const uint8_t *frame = input + pos;
        pos += flen;

        struct xt_sample xs;
        if (!accept_sample_frame(
                frame,
                flen,
                SAMPLE_TAG_RF_CMD,
                1u + sizeof(struct command_input),
                seen_from,
                seen_len,
                &seen_count,
                &xs)) {
            continue;
        }
        memcpy(&batch.cmds[batch.cmd_count], xs.data + 1u, sizeof(struct command_input));
        batch.cmd_count += 1u;
    }
    if (pos != len || batch.cmd_count == 0u) {
        return;
    }
    handle_command_batch(&batch);
}

uint32_t step(const uint8_t *input, uint32_t len, uint64_t seq, uint32_t idx) {
    if ((seq == 1u && idx == 0u) || !state.initialized) {
        reset_state();
    }
    if (len >= sizeof(uint32_t)) {
        uint32_t kind = 0u;
        memcpy(&kind, input, sizeof(kind));
        if (kind == INPUT_KIND_SENSOR && len == sizeof(struct sensor_input)) {
            struct sensor_input in;
            memcpy(&in, input, sizeof(in));
            handle_sensor(&in);
        } else if (kind == INPUT_KIND_COMMAND && len == sizeof(struct command_input)) {
            struct command_input cmd;
            memcpy(&cmd, input, sizeof(cmd));
            handle_command(&cmd);
        } else if (kind == INPUT_KIND_COMMAND_BATCH && len == sizeof(struct command_batch)) {
            struct command_batch batch;
            memcpy(&batch, input, sizeof(batch));
            handle_command_batch(&batch);
        } else if (kind == INPUT_KIND_SENSOR_FRAMES) {
            handle_sensor_frames(input, len);
        } else if (kind == INPUT_KIND_COMMAND_FRAMES) {
            handle_command_frames(input, len);
        } else {
            __builtin_trap();
        }
    }
    state.last_out._pad = 0u;
    state.last_out.crc32 = crc32_ieee((const uint8_t *)&state.last_out, 32u);
    memcpy(output_bytes, &state.last_out, sizeof(state.last_out));
    return (uint32_t)sizeof(state.last_out);
}
