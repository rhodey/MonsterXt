#!/bin/sh
set -eu

dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
default_sdk="$dir/../wasi/wasi-sdk-34.0"
WASI_SDK_PATH=${WASI_SDK_PATH:-$default_sdk}

if [ ! -f "$WASI_SDK_PATH/VERSION" ] || [ "$(head -n 1 "$WASI_SDK_PATH/VERSION")" != "34.0" ]; then
    echo "WASI SDK 34.0 not found at $WASI_SDK_PATH (run ./demo/wasi/fetch.sh or set WASI_SDK_PATH)" >&2
    exit 1
fi

output=${1:-"$dir/target/step.wasm"}
mkdir -p "$(dirname -- "$output")"

exec "$WASI_SDK_PATH/bin/clang" --target=wasm32-wasip1 -std=c11 -O2 -Wall -Wextra \
    -mexec-model=reactor -Wl,--export=input_buffer,--export=output_buffer,--export=step,--export-memory \
    -Wl,--initial-memory=131072,--max-memory=131072 \
    "$dir/step.c" -lm -o "$output"
