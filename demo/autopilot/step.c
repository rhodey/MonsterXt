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
 * Supports Cessna 172 (POC) and F-14 Tomcat (aerobatics).
 */

#define INPUT_KIND_SENSOR        1u
#define INPUT_KIND_COMMAND       2u
#define INPUT_KIND_COMMAND_BATCH 3u

#define AIRCRAFT_C172 0u
#define AIRCRAFT_F14  1u

#define MODE_LEVEL_HOLD   0u
#define MODE_ORBIT        1u
#define MODE_AILERON_ROLL 2u
#define MODE_BARREL_ROLL  3u
#define MODE_LOOP         4u

#define PHASE_IDLE    0u
#define PHASE_ENTRY   1u
#define PHASE_EXEC    2u
#define PHASE_RECOVER 3u

#define MAX_SAMPLES 3u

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
    uint32_t crc32; /* IEEE 802.3 CRC32 over bytes 0..36 */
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
    float target_ias_kt;   /* <= 0 keeps aircraft default */
    float param_deg;       /* heading (LEVEL), bank (ORBIT), or roll dir (+/-1) */
    uint32_t aircraft;     /* AIRCRAFT_C172 or AIRCRAFT_F14 */
    uint32_t crc32;        /* IEEE 802.3 CRC32 over bytes 0..32 */
    uint32_t _pad;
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
    uint32_t initialized;
    uint32_t base_configured;
    uint32_t aircraft;
    uint32_t mode;
    uint32_t return_mode;
    uint32_t phase;
    uint64_t last_mission_seq;

    float target_alt_ft;
    float target_ias_kt;
    float target_hdg_deg;
    float orbit_bank_deg;

    /* Aerobatic maneuver tracking (body-rate integration avoids gimbal lock) */
    float maneuver_dir;      /* +1.0 right, -1.0 left */
    float maneuver_accum;    /* integrated roll or pitch degrees */
    float maneuver_timer;    /* seconds in current phase */
    float entry_alt_ft;

    /* PID integrators (part of consensus-checked WASM linear memory) */
    float roll_rate_int;
    float pitch_rate_int;
    float vsi_int;
    float ias_int;

    struct control_output last_out;
};

static struct ap_state state;
static uint8_t input_bytes[256];
static uint8_t output_bytes[sizeof(struct control_output)];

uint8_t *input_buffer(uint32_t len) {
    return len <= sizeof(input_bytes) ? input_bytes : NULL;
}

uint8_t *output_buffer(void) {
    return output_bytes;
}

static float clampf(float x, float lo, float hi) {
    if (x < lo) return lo;
    if (x > hi) return hi;
    return x;
}

static float fabsf_local(float x) {
    return x < 0.0f ? -x : x;
}

static float wrap180(float deg) {
    while (deg > 180.0f) deg -= 360.0f;
    while (deg < -180.0f) deg += 360.0f;
    return deg;
}

static float median3(float a, float b, float c) {
    if (a > b) { float t = a; a = b; b = t; }
    if (b > c) { float t = b; b = c; c = t; }
    if (a > b) { float t = a; a = b; b = t; }
    return b;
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
        if (s->crc32 == crc32_ieee((const uint8_t *)s, 36u)) {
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
        out.roll_deg = median3(a->roll_deg, b->roll_deg, c->roll_deg);
        out.pitch_deg = median3(a->pitch_deg, b->pitch_deg, c->pitch_deg);
        float db = wrap180(b->heading_deg - a->heading_deg);
        float dc = wrap180(c->heading_deg - a->heading_deg);
        float h = a->heading_deg + median3(0.0f, db, dc);
        while (h < 0.0f) h += 360.0f;
        while (h >= 360.0f) h -= 360.0f;
        out.heading_deg = h;
        out.roll_rate_dps = median3(a->roll_rate_dps, b->roll_rate_dps, c->roll_rate_dps);
        out.pitch_rate_dps = median3(a->pitch_rate_dps, b->pitch_rate_dps, c->pitch_rate_dps);
        out.yaw_rate_dps = median3(a->yaw_rate_dps, b->yaw_rate_dps, c->yaw_rate_dps);
        out.ias_kt = median3(a->ias_kt, b->ias_kt, c->ias_kt);
        out.alt_ft = median3(a->alt_ft, b->alt_ft, c->alt_ft);
        out.vsi_fpm = median3(a->vsi_fpm, b->vsi_fpm, c->vsi_fpm);
        out.crc32 = 0u;
        *out_voted = out;
        return 1;
    }
    if (n == 2u) {
        const struct imu_sample *a = &valid[0];
        const struct imu_sample *b = &valid[1];
        struct imu_sample out;
        out.roll_deg = 0.5f * (a->roll_deg + b->roll_deg);
        out.pitch_deg = 0.5f * (a->pitch_deg + b->pitch_deg);
        float h = a->heading_deg + 0.5f * wrap180(b->heading_deg - a->heading_deg);
        while (h < 0.0f) h += 360.0f;
        while (h >= 360.0f) h -= 360.0f;
        out.heading_deg = h;
        out.roll_rate_dps = 0.5f * (a->roll_rate_dps + b->roll_rate_dps);
        out.pitch_rate_dps = 0.5f * (a->pitch_rate_dps + b->pitch_rate_dps);
        out.yaw_rate_dps = 0.5f * (a->yaw_rate_dps + b->yaw_rate_dps);
        out.ias_kt = 0.5f * (a->ias_kt + b->ias_kt);
        out.alt_ft = 0.5f * (a->alt_ft + b->alt_ft);
        out.vsi_fpm = 0.5f * (a->vsi_fpm + b->vsi_fpm);
        out.crc32 = 0u;
        *out_voted = out;
        return 1;
    }
    *out_voted = valid[0];
    return 1;
}

static void reset_state(void) {
    memset(&state, 0, sizeof(state));
    state.aircraft = AIRCRAFT_C172;
    state.mode = MODE_ORBIT;
    state.return_mode = MODE_ORBIT;
    state.phase = PHASE_IDLE;
    state.target_ias_kt = 100.0f;
    state.orbit_bank_deg = 20.0f;
    state.maneuver_dir = 1.0f;
    state.last_out.throttle = 0.75f;
    state.last_out.mode = state.mode;
}

static void box_limits(
    float *start_floor_ft,
    float *start_ceil_ft,
    float *hard_floor_ft,
    float *hard_ceil_ft,
    float *center_ft
) {
    if (state.aircraft == AIRCRAFT_F14) {
        *start_floor_ft = 7000.0f;
        *start_ceil_ft = 12000.0f;
        *hard_floor_ft = 4500.0f;
        *hard_ceil_ft = 18000.0f;
        *center_ft = 9000.0f;
    } else {
        *start_floor_ft = 2800.0f;
        *start_ceil_ft = 5000.0f;
        *hard_floor_ft = 1800.0f;
        *hard_ceil_ft = 7000.0f;
        *center_ft = 4000.0f;
    }
}

static void handle_command(const struct command_input *cmd) {
    /* Verify app-level RF command checksum before trusting any field. */
    if (cmd->crc32 != crc32_ieee((const uint8_t *)cmd, 32u)) {
        return;
    }
    if (cmd->mission_seq == 0u) {
        if (state.base_configured || state.last_mission_seq > 0u) {
            return;
        }
        state.base_configured = 1u;
    } else if (cmd->mission_seq <= state.last_mission_seq) {
        return;
    } else {
        state.last_mission_seq = cmd->mission_seq;
    }
    state.initialized = 1u;
    state.aircraft = (cmd->aircraft == AIRCRAFT_F14) ? AIRCRAFT_F14 : AIRCRAFT_C172;

    float start_floor, start_ceil, hard_floor, hard_ceil, center_ft;
    box_limits(&start_floor, &start_ceil, &hard_floor, &hard_ceil, &center_ft);

    if (cmd->target_alt_ft > 0.0f) {
        state.target_alt_ft = clampf(cmd->target_alt_ft, start_floor, start_ceil);
    } else if (state.target_alt_ft <= 0.0f || state.target_alt_ft < start_floor || state.target_alt_ft > start_ceil) {
        state.target_alt_ft = center_ft;
    }
    if (cmd->target_ias_kt > 0.0f) {
        state.target_ias_kt = cmd->target_ias_kt;
    } else if (state.aircraft == AIRCRAFT_F14 && state.target_ias_kt < 200.0f) {
        state.target_ias_kt = 350.0f;
    }

    state.mode = cmd->mode;
    state.maneuver_accum = 0.0f;
    state.maneuver_timer = 0.0f;

    if (cmd->mode == MODE_LEVEL_HOLD) {
        state.return_mode = MODE_LEVEL_HOLD;
        state.phase = PHASE_IDLE;
        state.target_hdg_deg = cmd->param_deg;
    } else if (cmd->mode == MODE_ORBIT) {
        state.return_mode = MODE_ORBIT;
        state.phase = PHASE_IDLE;
        if (cmd->param_deg != 0.0f) {
            float limit = (state.aircraft == AIRCRAFT_F14) ? 45.0f : 35.0f;
            state.orbit_bank_deg = clampf(cmd->param_deg, -limit, limit);
        } else if (state.aircraft == AIRCRAFT_F14) {
            state.orbit_bank_deg = 25.0f;
        }
    } else {
        /* Aerobatic maneuver: start in ENTRY phase and return to return_mode after */
        state.phase = PHASE_ENTRY;
        state.maneuver_dir = (cmd->param_deg < 0.0f) ? -1.0f : 1.0f;
        state.roll_rate_int = 0.0f;
        state.pitch_rate_int = 0.0f;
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
        if (c->crc32 == crc32_ieee((const uint8_t *)c, 32u)) {
            valid[n++] = *c;
        }
    }
    if (n == 0u) {
        return;
    }
    for (uint32_t i = 0u; i < n; i++) {
        for (uint32_t j = i + 1u; j < n; j++) {
            if (memcmp(&valid[i], &valid[j], 32u) == 0) {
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

/* Inner-loop body-rate controller with aircraft-specific dynamic-pressure scaling */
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
    float kp_p, ki_p, kp_q, ki_q, kp_r;
    float max_roll, max_pitch, max_yaw;

    if (state.aircraft == AIRCRAFT_F14) {
        float v = clampf(s->ias_kt, 180.0f, 520.0f);
        float q_scale = clampf((350.0f / v) * (350.0f / v), 0.45f, 2.0f);
        kp_p = 0.0045f * q_scale;
        ki_p = 0.0012f * q_scale;
        kp_q = 0.014f * q_scale;
        ki_q = 0.005f * q_scale;
        kp_r = 0.008f * q_scale;
        max_roll = 0.85f;
        max_pitch = 0.85f;
        max_yaw = 0.35f;
    } else {
        kp_p = 0.014f;
        ki_p = 0.004f;
        kp_q = 0.025f;
        ki_q = 0.012f;
        kp_r = 0.012f;
        max_roll = 0.70f;
        max_pitch = 0.70f;
        max_yaw = 0.35f;
    }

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
    float phi_rad = clampf(s->roll_deg, -50.0f, 50.0f) * (3.14159265f / 180.0f);
    return clampf(
        (9.80665f * tanf(phi_rad) / tas_mps) * (180.0f / 3.14159265f),
        -15.0f,
        15.0f
    );
}

static float speed_throttle(const struct imu_sample *s, float dt, float target_ias) {
    int is_f14 = (state.aircraft == AIRCRAFT_F14);
    float base_thr = is_f14 ? 0.62f : 0.72f;
    float kp = is_f14 ? 0.012f : 0.030f;
    float ki = is_f14 ? 0.002f : 0.006f;
    float stall_ias = is_f14 ? 175.0f : 65.0f;
    float overspeed_ias = is_f14 ? 450.0f : 140.0f;

    float min_thr = is_f14 ? 0.02f : 0.20f;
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
    int is_f14 = (state.aircraft == AIRCRAFT_F14);
    float stall_low = is_f14 ? 160.0f : 58.0f;
    float stall_high = is_f14 ? 185.0f : 68.0f;
    float max_vsi = is_f14 ? 6500.0f : 600.0f;
    float alt_kp = is_f14 ? 3.0f : 2.0f;
    float trim_pitch = is_f14 ? 2.0f : 1.5f;
    float min_pitch = is_f14 ? -18.0f : -10.0f;
    float max_pitch = is_f14 ? 22.0f : 12.0f;
    float vsi_kp = is_f14 ? 0.0045f : 0.008f;
    float vsi_ki = is_f14 ? 0.0012f : 0.002f;
    float max_p = is_f14 ? 65.0f : 45.0f;
    float max_q = is_f14 ? 25.0f : 20.0f;

    if (s->ias_kt < stall_high) {
        target_bank_deg = 0.0f;
    }

    float roll_err = target_bank_deg - s->roll_deg;
    float target_p = clampf(1.5f * roll_err, -max_p, max_p);

    float target_pitch_deg;
    if (s->ias_kt < stall_low) {
        target_pitch_deg = -4.0f;
        state.vsi_int = 0.0f;
    } else if (s->ias_kt < stall_high) {
        target_pitch_deg = 0.0f;
        state.vsi_int *= 0.95f;
    } else {
        float alt_err = state.target_alt_ft - s->alt_ft;
        float target_vsi = clampf(alt_err * alt_kp, -max_vsi, max_vsi);
        float vsi_err = target_vsi - s->vsi_fpm;
        state.vsi_int = clampf(state.vsi_int + vsi_err * dt, -500.0f, 500.0f);

        float bank_rad = clampf(s->roll_deg, -50.0f, 50.0f) * (3.14159265f / 180.0f);
        float bank_ff = (is_f14 ? 3.5f : 2.0f) * (1.0f / cosf(bank_rad) - 1.0f);
        target_pitch_deg = clampf(
            trim_pitch + vsi_kp * vsi_err + vsi_ki * state.vsi_int + bank_ff,
            min_pitch,
            max_pitch
        );
    }

    float pitch_err = target_pitch_deg - s->pitch_deg;
    float target_q = clampf(1.5f * pitch_err, -max_q, max_q);
    float target_r = coordinated_yaw_rate(s);

    rate_controller(s, dt, target_p, target_q, target_r, out_roll, out_pitch, out_yaw);
    *out_thr = speed_throttle(s, dt, state.target_ias_kt);
}

static void fly_aerobatic(
    const struct imu_sample *s,
    float dt,
    float *out_roll,
    float *out_pitch,
    float *out_yaw,
    float *out_thr
) {
    float overspeed_ias = (state.aircraft == AIRCRAFT_F14) ? 450.0f : 140.0f;
    state.maneuver_timer += dt;

    /* Overspeed safety: abort any active stunt and recover to level/orbit */
    if (s->ias_kt > overspeed_ias && state.phase != PHASE_RECOVER) {
        state.phase = PHASE_RECOVER;
        state.maneuver_timer = 0.0f;
        state.vsi_int = 0.0f;
    }

    if (state.phase == PHASE_ENTRY) {
        /* Level wings, set entry pitch & energy before executing maneuver */
        float entry_pitch = (state.mode == MODE_LOOP) ? 2.0f : 10.0f;
        float entry_thr = (s->pitch_deg < -12.0f) ? 0.30f
            : ((state.mode == MODE_LOOP) ? 1.0f : 0.92f);
        float min_ias = (state.aircraft == AIRCRAFT_F14)
            ? ((state.mode == MODE_LOOP) ? 310.0f : 260.0f)
            : 95.0f;

        /* Safety altitude floor before starting a loop */
        if (state.mode == MODE_LOOP && s->alt_ft < 3500.0f) {
            entry_pitch = 10.0f;
        }

        float target_p = clampf(2.0f * (0.0f - s->roll_deg), -60.0f, 60.0f);
        float target_q = clampf(1.8f * (entry_pitch - s->pitch_deg), -20.0f, 20.0f);
        rate_controller(s, dt, target_p, target_q, 0.0f, out_roll, out_pitch, out_yaw);
        *out_thr = entry_thr;

        int wings_level = fabsf_local(s->roll_deg) < 8.0f && fabsf_local(s->roll_rate_dps) < 15.0f;
        int pitch_ok = (state.mode == MODE_LOOP)
            ? (s->pitch_deg > -5.0f && s->alt_ft >= 3200.0f)
            : (s->pitch_deg >= 6.0f);
        int speed_ok = s->ias_kt >= min_ias;

        if (wings_level && pitch_ok && speed_ok) {
            state.phase = PHASE_EXEC;
            state.maneuver_accum = 0.0f;
            state.maneuver_timer = 0.0f;
            state.entry_alt_ft = s->alt_ft;
            state.roll_rate_int = 0.0f;
            state.pitch_rate_int = 0.0f;
        } else if (state.maneuver_timer > 6.0f) {
            /* Never force a stunt from an unstabilized attitude; abort safely back to orbit */
            state.mode = state.return_mode;
            state.phase = PHASE_IDLE;
            state.maneuver_timer = 0.0f;
        }
        return;
    }

    if (state.phase == PHASE_EXEC) {
        float target_p = 0.0f;
        float target_q = 0.0f;
        float target_r = 0.0f;
        float thr = 0.95f;
        float done_deg = 335.0f;

        if (state.mode == MODE_AILERON_ROLL) {
            target_p = state.maneuver_dir * ((state.aircraft == AIRCRAFT_F14) ? 140.0f : 70.0f);
            target_q = 0.0f;
            thr = 0.92f;
            state.maneuver_accum += fabsf_local(s->roll_rate_dps) * dt;
            done_deg = 335.0f;
        } else if (state.mode == MODE_BARREL_ROLL) {
            /* Coordinated helical roll + positive pitch keeps positive G around the corkscrew */
            target_p = state.maneuver_dir * ((state.aircraft == AIRCRAFT_F14) ? 65.0f : 40.0f);
            target_q = (state.aircraft == AIRCRAFT_F14) ? 14.0f : 10.0f;
            thr = 0.95f;
            state.maneuver_accum += fabsf_local(s->roll_rate_dps) * dt;
            done_deg = 335.0f;
        } else {
            /* MODE_LOOP: body-rate pull-up straight over the top with zero gimbal-lock issues */
            target_p = 0.0f;
            target_q = (state.aircraft == AIRCRAFT_F14) ? 22.0f : 15.0f;
            thr = (state.maneuver_accum < 200.0f) ? 1.0f : 0.45f;
            state.maneuver_accum += s->pitch_rate_dps * dt;
            done_deg = 340.0f;
        }

        rate_controller(s, dt, target_p, target_q, target_r, out_roll, out_pitch, out_yaw);
        *out_thr = thr;

        float max_time = (state.mode == MODE_LOOP) ? 28.0f : 12.0f;
        if (state.maneuver_accum >= done_deg || state.maneuver_timer > max_time) {
            state.phase = PHASE_RECOVER;
            state.maneuver_timer = 0.0f;
            state.vsi_int = 0.0f;
        }
        return;
    }

    /* PHASE_RECOVER: level wings & smoothly return to return_mode */
    fly_stabilized(s, dt, 0.0f, out_roll, out_pitch, out_yaw, out_thr);
    if ((fabsf_local(s->roll_deg) < 10.0f && fabsf_local(s->pitch_deg) < 12.0f
         && state.maneuver_timer > 1.5f)
        || state.maneuver_timer > 5.0f) {
        state.mode = state.return_mode;
        state.phase = PHASE_IDLE;
        state.maneuver_timer = 0.0f;
    }
}

static void handle_sensor(const struct sensor_input *in) {
    if (in->sample_count == 0u || in->sample_count > MAX_SAMPLES) {
        __builtin_trap();
    }
    float dt = clampf(in->dt_s, 0.005f, 0.25f);
    struct imu_sample s;
    if (!vote_samples(in, &s)) {
        /* All incoming IMU samples failed CRC32: hold previous control output safely. */
        return;
    }

    float start_floor, start_ceil, hard_floor, hard_ceil, center_ft;
    box_limits(&start_floor, &start_ceil, &hard_floor, &hard_ceil, &center_ft);

    if (!state.initialized) {
        state.initialized = 1u;
        if (state.target_alt_ft <= 0.0f) {
            state.target_alt_ft = center_ft;
        }
        if (state.mode == MODE_LEVEL_HOLD && state.target_hdg_deg == 0.0f) {
            state.target_hdg_deg = s.heading_deg;
        }
    }

    /* Two-band altitude guard: stunts may only start inside [start_floor, start_ceil],
       and once executing are allowed to finish inside [hard_floor, hard_ceil]. */
    if (state.mode != MODE_ORBIT && state.mode != MODE_LEVEL_HOLD) {
        int outside_start = (s.alt_ft < start_floor || s.alt_ft > start_ceil);
        int outside_hard = (s.alt_ft < hard_floor || s.alt_ft > hard_ceil);
        if ((state.phase == PHASE_ENTRY && outside_start) || outside_hard) {
            state.mode = state.return_mode;
            state.phase = PHASE_IDLE;
            state.maneuver_timer = 0.0f;
        }
    }

    float roll = 0.0f;
    float pitch = 0.0f;
    float yaw = 0.0f;
    float throttle = 0.75f;

    if (state.mode == MODE_ORBIT) {
        fly_stabilized(&s, dt, state.orbit_bank_deg, &roll, &pitch, &yaw, &throttle);
    } else if (state.mode == MODE_LEVEL_HOLD) {
        float hdg_err = wrap180(state.target_hdg_deg - s.heading_deg);
        float max_b = (state.aircraft == AIRCRAFT_F14) ? 35.0f : 25.0f;
        float bank = clampf(1.2f * hdg_err, -max_b, max_b);
        fly_stabilized(&s, dt, bank, &roll, &pitch, &yaw, &throttle);
    } else {
        fly_aerobatic(&s, dt, &roll, &pitch, &yaw, &throttle);
    }

    state.last_out.roll = roll;
    state.last_out.pitch = pitch;
    state.last_out.yaw = yaw;
    state.last_out.throttle = throttle;
    state.last_out.mode = state.mode;
    state.last_out.phase = state.phase;
    state.last_out.mission_seq = state.last_mission_seq;
}

uint32_t step(const uint8_t *input, uint32_t len, uint64_t seq, uint32_t idx) {
    if (seq == 1u && idx == 0u) {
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
        } else {
            __builtin_trap();
        }
    }
    state.last_out._pad = 0u;
    state.last_out.crc32 = crc32_ieee((const uint8_t *)&state.last_out, 32u);
    memcpy(output_bytes, &state.last_out, sizeof(state.last_out));
    return (uint32_t)sizeof(state.last_out);
}
