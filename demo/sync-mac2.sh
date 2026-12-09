#!/bin/sh
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
host=${1:-mac2}

ssh -o BatchMode=yes "$host" "mkdir -p ~/dev/nitro/monsterxt/demo/autopilot/target ~/dev/nitro/monsterxt/demo/bridge/target/release"
rsync -az "$root/demo/autopilot/target/step.wasm" "$host:~/dev/nitro/monsterxt/demo/autopilot/target/"
rsync -az \
    "$root/demo/bridge/target/release/monsterxt-demo-bridge" \
    "$root/demo/bridge/target/release/xt-node" \
    "$root/demo/bridge/target/release/ft-node" \
    "$host:~/dev/nitro/monsterxt/demo/bridge/target/release/"

echo "Synced step.wasm + release binaries to $host:~/dev/nitro/monsterxt"
