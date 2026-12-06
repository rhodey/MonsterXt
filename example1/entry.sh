#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p ../target
../wasm/build.sh ../target/step.wasm
node_bin="${NODE:-node}"
exec "$node_bin" entry.js
