#!/bin/sh
set -eu

bin_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
. "$bin_dir/lib-mac.sh"

usage() {
    cat <<EOF
Usage:
  $0 [demo options...]   Build, deploy, and start detached demo on $host (default options: --chaos)
  $0 --stop | stop       Stop detached demo on $host and fetch log.txt* / error.txt*
  $0 -h | --help         Show this help

Notes:
  --log-file    Managed automatically by $0 (log.txt).
  Target host:  MONSTERXT_HOST (default: mac2).
  Raspberry Pi: use demo/bin/run-pi.sh for 3x Pi Xt deployment.
EOF
}

stop_mode=0
arg_count=$#
i=0
while [ "$i" -lt "$arg_count" ]; do
    arg=$1
    shift
    check_no_newline "$arg" "arguments"
    case "$arg" in
        -h|--help)
            usage
            exit 0
            ;;
        --stop|stop)
            stop_mode=1
            ;;
        --pi)
            echo "ERROR: --pi has moved; use demo/bin/run-pi.sh instead" >&2
            exit 2
            ;;
        *)
            set -- "$@" "$arg"
            ;;
    esac
    i=$((i + 1))
done

if [ "$stop_mode" -eq 1 ]; then
    if [ "$#" -gt 0 ]; then
        echo "ERROR: unexpected extra arguments with --stop: $*" >&2
        usage >&2
        exit 2
    fi
    echo "Stopping detached demo on $host..."
    stop_rc=0
    remote_stop_previous 1 || stop_rc=$?
    fetch_mac_logs || stop_rc=1
    if [ "$stop_rc" -ne 0 ]; then
        echo "ERROR: some demo processes did not stop cleanly." >&2
        exit "$stop_rc"
    fi
    echo "Stopped cleanly."
    exit 0
fi

for arg in "$@"; do
    check_common_demo_arg "$arg"
done

if [ "$#" -eq 0 ]; then
    set -- --chaos
fi

echo "Building demo/autopilot (step.wasm)..."
"$root/demo/autopilot/build.sh"

echo "Building demo/cluster (xt-node, ft-node)..."
(cd "$root/demo/cluster" && cargo build --release --bins)

echo "Building demo/super (demo, super-node, flight-bridge)..."
(cd "$root/demo/super" && zig build -Doptimize=ReleaseSafe)

echo "Validating demo options ($*)..."
"$root/demo/super/zig-out/bin/demo" --check-args "$@"

echo "Stopping any previous demo run on $host before syncing binaries..."
remote_stop_previous 0

ensure_remote_dirs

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

if ! launch_mac_demo "$@"; then
    remote_stop_previous 0 || true
    exit 1
fi

rm -f "$caller_pwd/log.txt" "$caller_pwd/log.txt.1" "$caller_pwd/error.txt" "$caller_pwd/error.txt.1"
printf 'Detached demo running on %s (pid=%s). Stop and fetch logs with: %s --stop\n' "$host" "$remote_pid" "$0"
