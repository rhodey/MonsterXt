#include "sample.h"

#include <stdint.h>

#define MAX_INPUT_BYTES 4096U
#define OUTPUT_BYTES 25U

#define STATUS_OK 0U
#define STATUS_BAD_FRAME 1U
#define STATUS_BAD_RUN 2U
#define STATUS_BAD_PAYLOAD 3U

struct sample_state {
    uint64_t run;
    uint64_t count;
    uint64_t sum;
};

static struct sample_state state;
static uint8_t input_bytes[MAX_INPUT_BYTES];
static uint8_t output_bytes[OUTPUT_BYTES];

static void write_le64(uint8_t *p, uint64_t v) {
    for (int i = 0; i < 8; i++) {
        p[i] = (uint8_t)(v >> (i * 8));
    }
}

static uint32_t write_output(uint8_t status, uint64_t timestamp) {
    output_bytes[0] = status;
    write_le64(output_bytes + 1, state.count);
    write_le64(output_bytes + 9, state.sum);
    write_le64(output_bytes + 17, timestamp);
    return OUTPUT_BYTES;
}

uint8_t *input_buffer(uint32_t len) {
    return len <= sizeof(input_bytes) ? input_bytes : NULL;
}

uint8_t *output_buffer(void) {
    return output_bytes;
}

// Each command is a raw XXH3-framed GatePeer.sample returned by gate.samples().
// Invalid frames return an encoded error status without mutating state or trapping.
uint32_t step(const uint8_t *input, uint32_t len, uint64_t seq, uint32_t idx) {
    if (seq == 1 && idx == 0) {
        state = (struct sample_state){0};
    }
    struct xt_sample s;
    if (!xt_verify_sample(input, len, &s)) {
        return write_output(STATUS_BAD_FRAME, 0);
    }
    if (state.run == 0) {
        state.run = s.run;
    } else if (s.run != state.run) {
        return write_output(STATUS_BAD_RUN, 0);
    }
    if (s.data_len != sizeof(uint64_t)) {
        return write_output(STATUS_BAD_PAYLOAD, 0);
    }
    state.count += 1;
    state.sum += xt_read_le64(s.data);
    return write_output(STATUS_OK, s.timestamp);
}
