#!/bin/sh
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
host=${1:-mac2}

rm -f "$root/log.txt"
ssh -o BatchMode=yes "$host" "rm -f ~/dev/nitro/monsterxt/log.txt && mkdir -p ~/dev/nitro/monsterxt/demo/autopilot/target ~/dev/nitro/monsterxt/demo/cluster/target/release ~/dev/nitro/monsterxt/demo/super/zig-out/bin"
rsync -az "$root/demo/autopilot/target/step.wasm" "$host:~/dev/nitro/monsterxt/demo/autopilot/target/"
rsync -az \
    "$root/demo/cluster/target/release/xt-node" \
    "$root/demo/cluster/target/release/ft-node" \
    "$host:~/dev/nitro/monsterxt/demo/cluster/target/release/"
rsync -az \
    "$root/demo/super/zig-out/bin/demo" \
    "$root/demo/super/zig-out/bin/super-node" \
    "$root/demo/super/zig-out/bin/flight-bridge" \
    "$host:~/dev/nitro/monsterxt/demo/super/zig-out/bin/"

echo "Synced step.wasm + cluster (xt-node, ft-node) + super (demo, super-node, flight-bridge) to $host:~/dev/nitro/monsterxt"
