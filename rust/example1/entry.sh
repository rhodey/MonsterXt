#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p target
../wasm/build.sh target/step.wasm
cargo run --locked --example example1
