#!/usr/bin/env bash
set -euo pipefail

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
nitro_root=$(CDPATH= cd -- "$root/.." && pwd)

mkdir -p "$script_dir/bin"

echo "1/3 Building demo/autopilot/target/step.wasm..."
"$root/demo/autopilot/build.sh"
cp "$root/demo/autopilot/target/step.wasm" "$script_dir/bin/step.wasm"

echo "2/3 Cross-compiling super-node (aarch64-linux-gnu.2.36)..."
(
    cd "$root/demo/super"
    zig build -Dtarget=aarch64-linux-gnu.2.36 -Doptimize=ReleaseSafe --prefix "$script_dir/zig-out-arm64"
)
cp "$script_dir/zig-out-arm64/bin/super-node" "$script_dir/bin/super-node"

echo "3/3 Building xt-node (linux/arm64 via monsterxt-rust-arm64:1.94-bookworm)..."
docker build --platform linux/arm64 -t monsterxt-rust-arm64:1.94-bookworm -f "$script_dir/Dockerfile.arm64" "$script_dir"
docker run --rm --platform linux/arm64 \
    -v "$nitro_root:/src" \
    -v monsterxt-cargo-registry:/usr/local/cargo/registry \
    -v monsterxt-cargo-git:/usr/local/cargo/git \
    -w /src/monsterxt/demo/cluster \
    monsterxt-rust-arm64:1.94-bookworm \
    cargo build --release --bin xt-node --target-dir /src/monsterxt/demo/pi/target-arm64
cp "$script_dir/target-arm64/release/xt-node" "$script_dir/bin/xt-node"

echo "=== ARM64 Artifacts ==="
file "$script_dir/bin/super-node" "$script_dir/bin/xt-node" "$script_dir/bin/step.wasm"
ls -lh "$script_dir/bin/super-node" "$script_dir/bin/xt-node" "$script_dir/bin/step.wasm"
