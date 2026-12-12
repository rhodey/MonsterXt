#!/bin/sh
set -eu

caller_pwd=$(pwd)
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)

case "${1:-}" in
    ""|-*)
        host=mac2
        ;;
    *)
        host=$1
        shift
        ;;
esac

if [ "$#" -eq 0 ]; then
    set -- --chaos
fi

echo "Building demo/autopilot (step.wasm)..."
"$root/demo/autopilot/build.sh"

echo "Building demo/cluster (xt-node, ft-node)..."
(cd "$root/demo/cluster" && cargo build --release)

echo "Building demo/super (demo, super-node, flight-bridge)..."
(cd "$root/demo/super" && zig build -Doptimize=ReleaseSafe)

rm -f "$caller_pwd/log.txt" "$caller_pwd/error.txt"
ssh -o BatchMode=yes "$host" "rm -f ~/dev/nitro/monsterxt/log.txt ~/dev/nitro/monsterxt/error.txt && mkdir -p ~/dev/nitro/monsterxt/demo/autopilot/target ~/dev/nitro/monsterxt/demo/cluster/target/release ~/dev/nitro/monsterxt/demo/super/zig-out/bin"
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

echo "Starting demo on $host under caffeinate -dimsu ($*)..."
set +e
ssh -t "$host" "cd ~/dev/nitro/monsterxt && caffeinate -dimsu ./demo/super/zig-out/bin/demo $* 2>&1 | tee -i log.txt"
rc=$?
set -e

trap '' INT
echo "Fetching log.txt and error.txt from $host into $caller_pwd..."
rsync -az "$host:~/dev/nitro/monsterxt/log.txt" "$caller_pwd/" 2>/dev/null || true
rsync -az "$host:~/dev/nitro/monsterxt/error.txt" "$caller_pwd/" 2>/dev/null || true
exit "$rc"
