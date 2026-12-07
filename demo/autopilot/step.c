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
 */

#define INPUT_KIND_SENSOR  1u
#define INPUT_KIND_COMMAND 2u

#define MODE_LEVEL_HOLD  0u
#define MODE_ORBIT       1u
#define MODE_AILERON_ROLL 2u
#define MODE_BARREL_ROLL 3u
#define MODE_LOOP        4u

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
    float target_ias_kt;   /* <= 0 keeps current target */
    float param_deg;       /* heading (LEVEL_HOLD) or bank angle (ORBIT) */
    float _pad;
};

struct control_output {
    float roll;            /* -1..+1 yoke aileron (+ right) */
    float pitch;           /* -1..+1 yoke elevator (+ pull / nose up) */
    float yaw;             /* -1..+1 rudder (+ right) */
    float throttle;        /*  0..+1 throttle */
    uint32_t mode;
    uint32_t phase;
    uint64_t mission_seq;
};

struct ap_state {
    uint32_t initialized;
    uint32_t mode;
    uint32_t phase;
    uint64_t last_mission_seq;

    float target_alt_ft;
    float target_ias_kt;
    float target_hdg_deg;
    float orbit_bank_deg;

    /* PID integrators (part of consensus-checked WASM linear memory) */
    float roll_rate_int;
    float pitch_rate_int;
    float vsi_int;
    float ias_int;

    /* Last voted control output */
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

static struct imu_sample vote_samples(const struct sensor_input *in) {
    if (in->sample_count >= 3u) {
        const struct imu_sample *a = &in->samples[0];
        const struct imu_sample *b = &in->samples[1];
        const struct imu_sample *c = &in->samples[2];
        struct imu_sample out;
        out.roll_deg = median3(a->roll_deg, b->roll_deg, c->roll_deg);
        out.pitch_deg = median3(a->pitch_deg, b->pitch_deg, c->pitch_deg);
        /* Wrap-safe heading median anchored on sample a */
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
        return out;
    }
    if (in->sample_count == 2u) {
        const struct imu_sample *a = &in->samples[0];
        const struct imu_sample *b = &in->samples[1];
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
        return out;
    }
    return in->samples[0];
}

static void reset_state(void) {
    memset(&state, 0, sizeof(state));
    state.mode = MODE_ORBIT;
    state.target_ias_kt = 100.0f;
    state.orbit_bank_deg = 20.0f;
    state.last_out.throttle = 0.75f;
    state.last_out.mode = state.mode;
}

static void handle_command(const struct command_input *cmd) {
    if (cmd->mission_seq <= state.last_mission_seq) {
        return;
    }
    state.last_mission_seq = cmd->mission_seq;
    state.mode = cmd->mode;
    state.phase = 0u;
    if (cmd->target_alt_ft > 0.0f) {
        state.target_alt_ft = cmd->target_alt_ft;
    }
    if (cmd->target_ias_kt > 0.0f) {
        state.target_ias_kt = cmd->target_ias_kt;
    }
    if (cmd->mode == MODE_LEVEL_HOLD) {
        state.target_hdg_deg = cmd->param_deg;
    } else if (cmd->mode == MODE_ORBIT && cmd->param_deg != 0.0f) {
        state.orbit_bank_deg = clampf(cmd->param_deg, -35.0f, 35.0f);
    }
    state.last_out.mode = state.mode;
    state.last_out.phase = state.phase;
    state.last_out.mission_seq = state.last_mission_seq;
}

static void handle_sensor(const struct sensor_input *in) {
    if (in->sample_count == 0u || in->sample_count > MAX_SAMPLES) {
        __builtin_trap();
    }
    float dt = clampf(in->dt_s, 0.005f, 0.25f);
    struct imu_sample s = vote_samples(in);

    if (!state.initialized) {
        state.initialized = 1u;
        if (state.target_alt_ft <= 0.0f) {
            state.target_alt_ft = clampf(s.alt_ft, 1500.0f, 15000.0f);
        }
        if (state.mode == MODE_LEVEL_HOLD && state.target_hdg_deg == 0.0f) {
            state.target_hdg_deg = s.heading_deg;
        }
    }

    /* 1. Lateral target bank angle */
    float target_bank_deg = 0.0f;
    if (state.mode == MODE_ORBIT) {
        /* Keep wings level while recovering from near-stall speed */
        if (s.ias_kt < 65.0f) {
            target_bank_deg = 0.0f;
        } else {
            target_bank_deg = state.orbit_bank_deg;
        }
    } else {
        float hdg_err = wrap180(state.target_hdg_deg - s.heading_deg);
        target_bank_deg = clampf(1.2f * hdg_err, -25.0f, 25.0f);
        if (s.ias_kt < 65.0f) {
            target_bank_deg = 0.0f;
        }
    }

    /* 2. Roll attitude -> roll rate -> aileron */
    float roll_err = target_bank_deg - s.roll_deg;
    float target_p = clampf(1.5f * roll_err, -45.0f, 45.0f);
    float p_err = target_p - s.roll_rate_dps;
    state.roll_rate_int = clampf(state.roll_rate_int + p_err * dt, -30.0f, 30.0f);
    float aileron = clampf(0.014f * p_err + 0.004f * state.roll_rate_int, -0.7f, 0.7f);

    /* 3. Altitude -> vertical speed -> pitch angle -> pitch rate -> elevator */
    float target_pitch_deg;
    if (s.ias_kt < 58.0f) {
        /* Stall protection: lower nose to regain flying airspeed */
        target_pitch_deg = -4.0f;
        state.vsi_int = 0.0f;
    } else if (s.ias_kt < 68.0f) {
        /* Transition band: gentle nose level while accelerating */
        target_pitch_deg = 0.0f;
        state.vsi_int *= 0.95f;
    } else {
        float alt_err = state.target_alt_ft - s.alt_ft;
        float target_vsi = clampf(alt_err * 2.0f, -500.0f, 500.0f);
        float vsi_err = target_vsi - s.vsi_fpm;
        state.vsi_int = clampf(state.vsi_int + vsi_err * dt, -400.0f, 400.0f);

        float bank_rad = clampf(s.roll_deg, -45.0f, 45.0f) * (3.14159265f / 180.0f);
        float bank_ff = 2.0f * (1.0f / cosf(bank_rad) - 1.0f);
        target_pitch_deg = clampf(
            1.5f + 0.008f * vsi_err + 0.002f * state.vsi_int + bank_ff,
            -10.0f,
            12.0f
        );
    }

    float pitch_err = target_pitch_deg - s.pitch_deg;
    float target_q = clampf(1.5f * pitch_err, -20.0f, 20.0f);
    float q_err = target_q - s.pitch_rate_dps;
    state.pitch_rate_int = clampf(state.pitch_rate_int + q_err * dt, -25.0f, 25.0f);
    float elevator = clampf(0.025f * q_err + 0.012f * state.pitch_rate_int, -0.7f, 0.7f);

    /* 4. Turn coordinator + yaw damper */
    float tas_mps = clampf(s.ias_kt * 0.514444f, 25.0f, 350.0f);
    float phi_rad = clampf(s.roll_deg, -45.0f, 45.0f) * (3.14159265f / 180.0f);
    float target_r = clampf((9.80665f * tanf(phi_rad) / tas_mps) * (180.0f / 3.14159265f), -15.0f, 15.0f);
    float rudder = clampf(0.012f * (target_r - s.yaw_rate_dps), -0.35f, 0.35f);

    /* 5. Airspeed -> throttle */
    float ias_err = state.target_ias_kt - s.ias_kt;
    state.ias_int = clampf(state.ias_int + ias_err * dt, -40.0f, 50.0f);
    float throttle = clampf(0.72f + 0.03f * ias_err + 0.006f * state.ias_int, 0.20f, 1.0f);
    if (s.ias_kt < 65.0f) {
        throttle = 1.0f;
    }

    state.last_out.roll = aileron;
    state.last_out.pitch = elevator;
    state.last_out.yaw = rudder;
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
        } else {
            __builtin_trap();
        }
    }
    memcpy(output_bytes, &state.last_out, sizeof(state.last_out));
    return (uint32_t)sizeof(state.last_out);
}
