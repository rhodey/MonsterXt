#!/bin/sh
set -eu

# WASI SDK 34.0. Usage: WASI_SDK_PATH=/path/to/wasi-sdk ./build.sh output.wasm
: "${WASI_SDK_PATH:?set WASI_SDK_PATH to the WASI SDK 34.0 installation}"
if [ "$(head -n 1 "$WASI_SDK_PATH/VERSION")" != "34.0" ]; then
    echo "example3 uses WASI SDK 34.0" >&2
    exit 1
fi
output=${1:?pass the output .wasm path}
exec "$WASI_SDK_PATH/bin/clang" --target=wasm32-wasip1 -std=c11 -O2 -Wall -Wextra \
    -I"$(dirname "$0")/../wasm" \
    -mexec-model=reactor -Wl,--export=input_buffer,--export=output_buffer,--export=step,--export-memory \
    -Wl,--initial-memory=131072,--max-memory=131072 \
    "$(dirname "$0")/step.c" -o "$output"
