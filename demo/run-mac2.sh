#!/bin/sh
set -eu

caller_pwd=$(pwd)
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)

case "${1:-}" in
    ""|-*|stop)
        host=mac2
        ;;
    *)
        host=$1
        shift
        ;;
esac

remote_dir="~/dev/nitro/monsterxt"

remote_stop_previous() {
    ssh -o BatchMode=yes "$host" "
        set -eu
        cd $remote_dir 2>/dev/null || exit 0
        pid=\"\"
        if [ -f demo.pid ]; then
            pid=\$(tr -dc '0-9' < demo.pid || true)
        fi
        if [ -n \"\$pid\" ] && kill -0 \"\$pid\" 2>/dev/null && ps -p \"\$pid\" -o args= 2>/dev/null | grep -q 'demo/super/zig-out/bin/demo'; then
            echo \"Stopping previous detached demo (pid=\$pid)...\"
            kill -TERM \"\$pid\" 2>/dev/null || true
            i=0
            while [ \"\$i\" -lt 50 ]; do
                if ! kill -0 \"\$pid\" 2>/dev/null; then
                    break
                fi
                sleep 0.1
                i=\$((i + 1))
            done
            if kill -0 \"\$pid\" 2>/dev/null; then
                echo \"Demo did not exit within 5s; sending SIGKILL...\"
                kill -KILL \"\$pid\" 2>/dev/null || true
                sleep 0.2
            fi
        fi
        # Clean up any stray child processes if demo died uncleanly earlier.
        pkill -KILL -f 'demo/super/zig-out/bin/(demo|super-node|flight-bridge)' 2>/dev/null || true
        pkill -KILL -f 'cluster/target/release/(xt-node|ft-node)' 2>/dev/null || true
        rm -f demo.pid
    "
}

if [ "${1:-}" = "--stop" ] || [ "${1:-}" = "stop" ]; then
    echo "Stopping detached demo on $host..."
    remote_stop_previous
    echo "Fetching logs from $host into $caller_pwd..."
    for f in log.txt log.txt.1 error.txt error.txt.1; do
        rsync -az "$host:$remote_dir/$f" "$caller_pwd/" 2>/dev/null || true
    done
    echo "Stopped cleanly."
    exit 0
fi

if [ "$#" -eq 0 ]; then
    set -- --chaos
fi

# Build POSIX-quoted remote argument string.
quoted_args=""
for arg in "$@"; do
    esc=$(printf '%s' "$arg" | sed "s/'/'\\\\''/g")
    quoted_args="$quoted_args '$esc'"
done

echo "Building demo/autopilot (step.wasm)..."
"$root/demo/autopilot/build.sh"

echo "Building demo/cluster (xt-node, ft-node)..."
(cd "$root/demo/cluster" && cargo build --release)

echo "Building demo/super (demo, super-node, flight-bridge)..."
(cd "$root/demo/super" && zig build -Doptimize=ReleaseSafe)

echo "Stopping any previous demo run on $host before syncing binaries..."
remote_stop_previous

rm -f "$caller_pwd/log.txt" "$caller_pwd/log.txt.1" "$caller_pwd/error.txt" "$caller_pwd/error.txt.1"
ssh -o BatchMode=yes "$host" "
    rm -f $remote_dir/log.txt $remote_dir/log.txt.1 $remote_dir/error.txt $remote_dir/error.txt.1
    mkdir -p $remote_dir/demo/autopilot/target $remote_dir/demo/cluster/target/release $remote_dir/demo/super/zig-out/bin
"

rsync -az "$root/demo/autopilot/target/step.wasm" "$host:$remote_dir/demo/autopilot/target/"
rsync -az \
    "$root/demo/cluster/target/release/xt-node" \
    "$root/demo/cluster/target/release/ft-node" \
    "$host:$remote_dir/demo/cluster/target/release/"
rsync -az \
    "$root/demo/super/zig-out/bin/demo" \
    "$root/demo/super/zig-out/bin/super-node" \
    "$root/demo/super/zig-out/bin/flight-bridge" \
    "$host:$remote_dir/demo/super/zig-out/bin/"

echo "Starting detached demo on $host under caffeinate -dimsu ($*)..."
ssh -o BatchMode=yes "$host" "
    set -eu
    cd $remote_dir
    : > log.txt
    : > error.txt
    nohup caffeinate -dimsu ./demo/super/zig-out/bin/demo --log-file log.txt$quoted_args >>log.txt 2>&1 </dev/null &
    pid=\$!
    echo \"\$pid\" > demo.pid
    sleep 1
    if ! kill -0 \"\$pid\" 2>/dev/null; then
        echo 'ERROR: demo exited immediately after launch:'
        tail -n 30 log.txt || true
        rm -f demo.pid
        exit 1
    fi
    echo \"Detached demo running on $host (pid=\$pid). Stop and fetch logs with: $0 $host --stop\"
"
