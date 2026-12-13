#!/bin/sh
set -eu

caller_pwd=$(pwd)
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
ssh_opts="-o BatchMode=yes -o ConnectTimeout=10"

usage() {
    cat <<EOF
Usage:
  $0 [host] [demo options...]   Build, deploy, and start detached demo (default host: mac2, default options: --chaos)
  $0 [host] --stop | stop       Stop detached demo on host and fetch logs (log.txt*, error.txt*)
  $0 -h | --help                Show this help

Notes:
  --log-file is managed automatically by $0 (log.txt).
EOF
}

case "${1:-}" in
    -h|--help)
        usage
        exit 0
        ;;
    ""|-*|stop)
        host=mac2
        ;;
    *)
        host=$1
        shift
        ;;
esac

remote_rel="dev/nitro/monsterxt"

remote_stop_previous() {
    ssh $ssh_opts "$host" sh -s -- "$remote_rel" <<'EOF'
set -eu
cd "$HOME/$1" 2>/dev/null || exit 0
abs_dir=$(pwd -P)
esc_dir=$(printf '%s' "$abs_dir" | sed 's/[.[\*^$+?(){}|]/\\&/g')
demo_pat="(^|[[:space:]])(\./|${esc_dir}/)demo/super/zig-out/bin/demo([[:space:]]|$)"
zig_pat="(^|[[:space:]])(\./|${esc_dir}/)demo/super/zig-out/bin/(demo|super-node|flight-bridge)([[:space:]]|$)"
rust_pat="(^|[[:space:]])${esc_dir}/demo/cluster/target/release/(xt-node|ft-node)([[:space:]]|$)"

pid=""
if [ -f demo.pid ]; then
    pid=$(tr -dc '0-9' < demo.pid || true)
fi
if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null && ps -p "$pid" -o args= 2>/dev/null | grep -Eq "$demo_pat"; then
    echo "Stopping previous detached demo (pid=$pid)..."
    kill -TERM "$pid" 2>/dev/null || true
    i=0
    while [ "$i" -lt 80 ]; do
        if ! kill -0 "$pid" 2>/dev/null; then
            break
        fi
        sleep 0.1
        i=$((i + 1))
    done
    if kill -0 "$pid" 2>/dev/null; then
        echo "Demo did not exit within 8s; sending SIGKILL..."
        kill -KILL "$pid" 2>/dev/null || true
    fi
elif pgrep -f "$demo_pat" >/dev/null 2>&1; then
    echo "Stopping previous detached demo (found via pgrep)..."
    pkill -TERM -f "$demo_pat" 2>/dev/null || true
    i=0
    while [ "$i" -lt 80 ]; do
        if ! pgrep -f "$demo_pat" >/dev/null 2>&1; then
            break
        fi
        sleep 0.1
        i=$((i + 1))
    done
fi

# Allow children up to 2.5s to finish self-teardown via LifelinePipe (pausing X-Plane and
# unlinking macOS shm) before escalating to SIGKILL on any stragglers.
i=0
while [ "$i" -lt 25 ]; do
    if ! pgrep -f "$zig_pat" >/dev/null 2>&1 && ! pgrep -f "$rust_pat" >/dev/null 2>&1; then
        break
    fi
    sleep 0.1
    i=$((i + 1))
done

if pgrep -f "$zig_pat" >/dev/null 2>&1 || pgrep -f "$rust_pat" >/dev/null 2>&1; then
    echo "Escalating SIGKILL on remaining demo child processes..."
    pkill -KILL -f "$zig_pat" 2>/dev/null || true
    pkill -KILL -f "$rust_pat" 2>/dev/null || true
    i=0
    while [ "$i" -lt 20 ]; do
        if ! pgrep -f "$zig_pat" >/dev/null 2>&1 && ! pgrep -f "$rust_pat" >/dev/null 2>&1; then
            break
        fi
        sleep 0.1
        i=$((i + 1))
    done
fi

if pgrep -f "$zig_pat" >/dev/null 2>&1 || pgrep -f "$rust_pat" >/dev/null 2>&1; then
    echo "WARNING: some demo processes survived SIGKILL; skipping /tmp cleanup:" >&2
    pgrep -fl "$zig_pat" >&2 || true
    pgrep -fl "$rust_pat" >&2 || true
elif [ -x ./demo/super/zig-out/bin/demo ] && ./demo/super/zig-out/bin/demo --cleanup-tmp >/dev/null 2>&1; then
    :
else
    rm -rf /tmp/mxt-demo-* /tmp/mft-demo-* /tmp/mxt-gcs-* 2>/dev/null || true
fi
rm -f demo.pid
EOF
}

if [ "${1:-}" = "--stop" ] || [ "${1:-}" = "stop" ]; then
    if [ "$#" -gt 1 ]; then
        echo "ERROR: unexpected extra arguments with --stop: $*" >&2
        usage >&2
        exit 2
    fi
    echo "Stopping detached demo on $host..."
    remote_stop_previous
    echo "Fetching logs from $host into $caller_pwd..."
    rm -f "$caller_pwd/log.txt" "$caller_pwd/log.txt.1" "$caller_pwd/error.txt" "$caller_pwd/error.txt.1"
    present=$(ssh $ssh_opts "$host" sh -s -- "$remote_rel" <<'EOF'
cd "$HOME/$1" 2>/dev/null || exit 0
for f in log.txt error.txt log.txt.1 error.txt.1; do
    [ -e "$f" ] && printf '%s\n' "$f"
done
EOF
)
    for f in log.txt error.txt; do
        case "
$present
" in
            *"
$f
"*) ;;
            *)
                echo "Note: $f not present on $host" >&2
                ;;
        esac
    done
    if [ -n "$present" ]; then
        printf '%s\n' "$present" | rsync -az --files-from=- -e "ssh $ssh_opts" "$host:$remote_rel/" "$caller_pwd/"
    fi
    echo "Stopped cleanly."
    exit 0
fi

for arg in "$@"; do
    case "$arg" in
        -h|--help)
            usage
            exit 0
            ;;
        --log-file|--log-file=*)
            echo "ERROR: --log-file is managed by $0 (log.txt)" >&2
            exit 2
            ;;
        --stop|stop)
            echo "ERROR: pass --stop by itself: $0 $host --stop" >&2
            exit 2
            ;;
    esac
done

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
(cd "$root/demo/cluster" && cargo build --release --bins)

echo "Building demo/super (demo, super-node, flight-bridge)..."
(cd "$root/demo/super" && zig build -Doptimize=ReleaseSafe)

echo "Stopping any previous demo run on $host before syncing binaries..."
remote_stop_previous

ssh $ssh_opts "$host" sh -s -- "$remote_rel" <<'EOF'
set -eu
mkdir -p "$HOME/$1/demo/autopilot/target" "$HOME/$1/demo/cluster/target/release" "$HOME/$1/demo/super/zig-out/bin"
EOF

rsync -az -e "ssh $ssh_opts" "$root/demo/autopilot/target/step.wasm" "$host:$remote_rel/demo/autopilot/target/"
rsync -az -e "ssh $ssh_opts" \
    "$root/demo/cluster/target/release/xt-node" \
    "$root/demo/cluster/target/release/ft-node" \
    "$host:$remote_rel/demo/cluster/target/release/"
rsync -az -e "ssh $ssh_opts" \
    "$root/demo/super/zig-out/bin/demo" \
    "$root/demo/super/zig-out/bin/super-node" \
    "$root/demo/super/zig-out/bin/flight-bridge" \
    "$host:$remote_rel/demo/super/zig-out/bin/"

echo "Starting detached demo on $host under caffeinate -dimsu ($*)..."
remote_pid=$(ssh $ssh_opts "$host" "sh -s -- '$remote_rel'$quoted_args" <<'EOF'
set -eu
remote_rel=$1
shift
cd "$HOME/$remote_rel"
rm -f log.txt.1 log.txt.1.tmp error.txt.1 error.txt.1.tmp
: > log.txt
: > error.txt
nohup caffeinate -dimsu ./demo/super/zig-out/bin/demo --log-file log.txt "$@" >>log.txt 2>&1 </dev/null &
pid=$!
printf '%s\n' "$pid" > demo.pid.tmp && mv demo.pid.tmp demo.pid
sleep 1
if ! kill -0 "$pid" 2>/dev/null; then
    echo 'ERROR: demo exited immediately after launch:' >&2
    tail -n 30 log.txt >&2 || true
    rm -f demo.pid
    exit 1
fi
if [ -s error.txt ]; then
    echo 'WARNING: error.txt already has entries 1s after launch:' >&2
    tail -n 20 error.txt >&2 || true
fi
printf '%s\n' "$pid"
EOF
)

rm -f "$caller_pwd/log.txt" "$caller_pwd/log.txt.1" "$caller_pwd/error.txt" "$caller_pwd/error.txt.1"
printf 'Detached demo running on %s (pid=%s). Stop and fetch logs with: %s %s --stop\n' "$host" "$remote_pid" "$0" "$host"
