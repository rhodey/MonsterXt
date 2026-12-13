#!/bin/sh
set -eu

caller_pwd=$(pwd)
local_host=$(uname -n)
local_pwd=$(CDPATH= cd -- "$caller_pwd" && pwd -P)
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
ssh_opts="-o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=5 -o ServerAliveCountMax=3"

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
    ssh $ssh_opts -- "$host" sh -s -- "$remote_rel" <<'EOF'
set -eu
cd "$HOME/$1" 2>/dev/null || exit 0
abs_dir=$(pwd -P)
esc_dir=$(printf '%s' "$abs_dir" | sed 's/[][\.^$*+?(){}|]/\\&/g')
# Anchor at ^ so pgrep/pkill never match caffeinate, lldb, grep, rsync, or other clones.
# pid_pat also accepts legacy ./demo/... when validating an existing demo.pid during upgrade.
pid_pat="^(\./|${esc_dir}/)demo/super/zig-out/bin/demo([[:space:]]|$)"
demo_pat="^${esc_dir}/demo/super/zig-out/bin/demo([[:space:]]|$)"
zig_pat="^${esc_dir}/demo/super/zig-out/bin/(demo|super-node|flight-bridge)([[:space:]]|$)"
rust_pat="^${esc_dir}/demo/cluster/target/release/(xt-node|ft-node)([[:space:]]|$)"

pid=""
if [ -f demo.pid ]; then
    pid=$(tr -dc '0-9' < demo.pid || true)
fi
if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null && ps -p "$pid" -o args= 2>/dev/null | grep -Eq "$pid_pat"; then
    echo "Stopping previous detached demo (pid=$pid)..."
    kill -TERM "$pid" 2>/dev/null || true
    i=0
    while [ "$i" -lt 120 ]; do
        if ! kill -0 "$pid" 2>/dev/null; then
            break
        fi
        sleep 0.1
        i=$((i + 1))
    done
    if kill -0 "$pid" 2>/dev/null; then
        echo "Demo did not exit within 12s; sending SIGKILL..."
        kill -KILL "$pid" 2>/dev/null || true
    fi
fi

if pgrep -f "$demo_pat" >/dev/null 2>&1; then
    echo "Stopping previous detached demo (found via pgrep)..."
    pkill -TERM -f "$demo_pat" 2>/dev/null || true
    i=0
    while [ "$i" -lt 120 ]; do
        if ! pgrep -f "$demo_pat" >/dev/null 2>&1; then
            break
        fi
        sleep 0.1
        i=$((i + 1))
    done
    if pgrep -f "$demo_pat" >/dev/null 2>&1; then
        echo "Demo (pgrep) did not exit within 12s; sending SIGKILL..."
        pkill -KILL -f "$demo_pat" 2>/dev/null || true
    fi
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
    echo "ERROR: some demo processes survived SIGKILL; keeping demo.pid and skipping /tmp cleanup:" >&2
    pgrep -fl "$zig_pat" >&2 || true
    pgrep -fl "$rust_pat" >&2 || true
    exit 1
fi
if [ -x ./demo/super/zig-out/bin/demo ] && ./demo/super/zig-out/bin/demo --cleanup-tmp >/dev/null 2>&1; then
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
    stop_rc=0
    remote_stop_previous || stop_rc=$?
    echo "Fetching logs from $host into $caller_pwd..."
    present=$(ssh $ssh_opts -- "$host" sh -s -- "$remote_rel" "$local_host" "$local_pwd" <<'EOF'
set -eu
cd "$HOME/$1" 2>/dev/null || exit 0
if [ "$(uname -n)" = "$2" ] && [ "$(pwd -P)" = "$3" ]; then
    printf '%s\n' "__SAME_DIR__"
    exit 0
fi
for f in log.txt error.txt log.txt.1 error.txt.1; do
    [ -e "$f" ] && printf '%s\n' "$f"
done
EOF
)
    if [ "$present" = "__SAME_DIR__" ]; then
        echo "Logs are already in $caller_pwd (same host and directory)."
    else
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
        stage_dir=$(mktemp -d "$caller_pwd/.run-mac2-logs.XXXXXX")
        cleanup_stage() { rm -rf "$stage_dir"; }
        trap cleanup_stage EXIT INT TERM
        if [ -n "$present" ]; then
            printf '%s\n' "$present" | rsync -az --files-from=- -e "ssh $ssh_opts" "$host:$remote_rel/" "$stage_dir/"
        fi
        for f in log.txt log.txt.1 error.txt error.txt.1; do
            if [ -e "$stage_dir/$f" ]; then
                mv -f "$stage_dir/$f" "$caller_pwd/$f"
            else
                rm -f "$caller_pwd/$f"
            fi
        done
        rm -rf "$stage_dir"
        trap - EXIT INT TERM
    fi
    if [ "$stop_rc" -ne 0 ]; then
        echo "ERROR: some demo processes on $host did not stop cleanly." >&2
        exit "$stop_rc"
    fi
    echo "Stopped cleanly."
    exit 0
fi

nl=$(printf '\n_')
nl=${nl%_}
for arg in "$@"; do
    case "$arg" in
        *"$nl"*)
            echo "ERROR: arguments must not contain newlines" >&2
            exit 2
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        --log-file|--log-file=*)
            echo "ERROR: --log-file is managed by $0 (log.txt)" >&2
            exit 2
            ;;
        --cleanup-tmp|--check-args)
            echo "ERROR: $arg cannot be used with detached launch" >&2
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

echo "Validating demo options ($*)..."
"$root/demo/super/zig-out/bin/demo" --check-args "$@"

echo "Stopping any previous demo run on $host before syncing binaries..."
remote_stop_previous

ssh $ssh_opts -- "$host" sh -s -- "$remote_rel" <<'EOF'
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
launch_info=$(ssh $ssh_opts -- "$host" "sh -s -- '$remote_rel'$quoted_args" <<'EOF'
set -eu
remote_rel=$1
shift
cd "$HOME/$remote_rel"
abs_dir=$(pwd -P)
rm -f log.txt.1 log.txt.1.tmp error.txt.1 error.txt.1.tmp
: > log.txt
: > error.txt
nohup caffeinate -dimsu "$abs_dir/demo/super/zig-out/bin/demo" --log-file log.txt "$@" >>log.txt 2>&1 </dev/null &
pid=$!
printf '%s\n' "$pid" > demo.pid.tmp && mv demo.pid.tmp demo.pid
sleep 1
if ! kill -0 "$pid" 2>/dev/null; then
    echo 'ERROR: demo exited immediately after launch:' >&2
    if [ -s error.txt ]; then
        echo '--- error.txt ---' >&2
        tail -n 20 error.txt >&2 || true
    fi
    echo '--- log.txt ---' >&2
    tail -n 30 log.txt >&2 || true
    rm -f demo.pid
    exit 1
fi
if [ -s error.txt ]; then
    echo 'WARNING: error.txt already has entries 1s after launch:' >&2
    tail -n 20 error.txt >&2 || true
fi
printf '%s\n%s\n%s\n' "$pid" "$(uname -n)" "$abs_dir"
EOF
)
remote_pid=$(printf '%s\n' "$launch_info" | sed -n '1p')
remote_host=$(printf '%s\n' "$launch_info" | sed -n '2p')
remote_dir=$(printf '%s\n' "$launch_info" | sed -n '3p')

if [ "$remote_host" != "$local_host" ] || [ "$remote_dir" != "$local_pwd" ]; then
    rm -f "$caller_pwd/log.txt" "$caller_pwd/log.txt.1" "$caller_pwd/error.txt" "$caller_pwd/error.txt.1"
fi
printf 'Detached demo running on %s (pid=%s). Stop and fetch logs with: %s %s --stop\n' "$host" "$remote_pid" "$0" "$host"
