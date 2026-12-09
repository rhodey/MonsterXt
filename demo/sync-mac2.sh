#!/bin/sh
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
host=${1:-mac2}

ssh -o BatchMode=yes "$host" "mkdir -p ~/dev/nitro/monsterxt/demo/autopilot/target ~/dev/nitro/monsterxt/demo/bridge/target/release ~/dev/nitro/monsterxt/demo/zig/zig-out/bin"
rsync -az "$root/demo/autopilot/target/step.wasm" "$host:~/dev/nitro/monsterxt/demo/autopilot/target/"
rsync -az \
    "$root/demo/bridge/target/release/xt-node" \
    "$root/demo/bridge/target/release/ft-node" \
    "$host:~/dev/nitro/monsterxt/demo/bridge/target/release/"
rsync -az \
    "$root/demo/zig/zig-out/bin/super-node" \
    "$root/demo/zig/zig-out/bin/flight-bridge" \
    "$host:~/dev/nitro/monsterxt/demo/zig/zig-out/bin/"

echo "Synced step.wasm + Rust workers + Zig super-node/flight-bridge to $host:~/dev/nitro/monsterxt"
