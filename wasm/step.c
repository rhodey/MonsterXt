#include <stdint.h>
#include <string.h>

#define WINDOW 8

struct rolling_sum {
    uint64_t samples[WINDOW];
    uint32_t next;
    uint64_t sum;
};

static struct rolling_sum state;
static uint8_t input_bytes[sizeof(uint64_t)];
static uint8_t output_bytes[sizeof(uint64_t)];

// The host copies the input into this guest-owned space before calling step.
uint8_t *input_buffer(uint32_t len) {
    return len <= sizeof(input_bytes) ? input_bytes : NULL;
}

uint8_t *output_buffer(void) {
    return output_bytes;
}

// Eight little-endian bytes append one sample. An empty input reads the sum.
// The return value is the byte length of the result at output_buffer().
uint32_t step(const uint8_t *input, uint32_t len, uint64_t seq, uint32_t idx) {
    if (seq == 1 && idx == 0) {
        state = (struct rolling_sum){0};
    }
    if (len != 0) {
        if (len != sizeof(uint64_t)) {
            __builtin_trap();
        }
        uint64_t sample;
        memcpy(&sample, input, sizeof(sample)); // WASM memory is little-endian.
        state.sum -= state.samples[state.next];
        state.sum += sample;
        state.samples[state.next] = sample;
        state.next = (state.next + 1) % WINDOW;
    }
    memcpy(output_bytes, &state.sum, sizeof(state.sum));
    return sizeof(output_bytes);
}
