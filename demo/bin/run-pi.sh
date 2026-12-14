#!/bin/sh
set -eu

bin_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
. "$bin_dir/lib-mac.sh"
. "$bin_dir/lib-pi.sh"

usage() {
    cat <<EOF
Usage:
  $0 [demo options...]   Build/deploy Xt on pi1/pi2/pi3 and Ft + bridge + demo on $host (default: --chaos)
  $0 --stop | stop       Stop demo on $host and Pis, and fetch log.txt*, error.txt*, pi*.log*
  $0 -h | --help         Show this help

Notes:
  --log-file      Managed automatically by $0 (log.txt).
  --external-xt   Managed automatically by $0 (--external-xt 1=<pi1>:49101,...).
  Env overrides:  MONSTERXT_HOST, MONSTERXT_PI_USER, MONSTERXT_PI1_HOST, MONSTERXT_PI2_HOST, MONSTERXT_PI3_HOST.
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
    resolve_all_pis best-effort || stop_rc=1
    echo "Stopping Raspberry Pi Xt super-nodes (pi1=${pi1_ip:-unresolved}, pi2=${pi2_ip:-unresolved}, pi3=${pi3_ip:-unresolved})..."
    stop_all_pis || stop_rc=$?
    fetch_pi_logs || stop_rc=1
    if [ "$stop_rc" -ne 0 ]; then
        echo "ERROR: some demo processes did not stop cleanly." >&2
        exit "$stop_rc"
    fi
    echo "Stopped cleanly."
    exit 0
fi

no_xplane=0
for arg in "$@"; do
    check_common_demo_arg "$arg"
    case "$arg" in
        --external-xt|--external-xt=*)
            echo "ERROR: --external-xt is managed by $0" >&2
            exit 2
            ;;
        --no-xplane)
            no_xplane=1
            ;;
    esac
done

if [ "$#" -eq 0 ]; then
    set -- --chaos
fi

echo "Resolving Raspberry Pi and $host addresses..."
resolve_all_pis strict
mac2_ip=$(resolve_mac2_ip "$pi1_ip")
echo "Network layout: $host=$mac2_ip, pi1=$pi1_ip, pi2=$pi2_ip, pi3=$pi3_ip"

echo "Building ARM64 Pi artifacts (step.wasm, super-node, xt-node)..."
"$root/demo/pi/build-arm64.sh"

echo "Building demo/cluster for $host (ft-node)..."
(cd "$root/demo/cluster" && cargo build --release --bin ft-node)

echo "Building demo/super for $host (demo, super-node, flight-bridge)..."
(cd "$root/demo/super" && zig build -Doptimize=ReleaseSafe)

set -- --external-xt "1=${pi1_ip}:49101,2=${pi2_ip}:49101,3=${pi3_ip}:49101" --pi-115200 "$@"

echo "Validating demo options ($*)..."
"$root/demo/super/zig-out/bin/demo" --check-args "$@"

echo "Stopping any previous demo run on $host before syncing binaries..."
remote_stop_previous 0

echo "Stopping any previous Xt super-nodes on pi1/pi2/pi3 before syncing binaries..."
stop_all_pis

ensure_remote_dirs

rsync -az -e "ssh $ssh_opts" \
    "$root/demo/cluster/target/release/ft-node" \
    "$host:$remote_rel/demo/cluster/target/release/"
rsync -az -e "ssh $ssh_opts" \
    "$root/demo/super/zig-out/bin/demo" \
    "$root/demo/super/zig-out/bin/super-node" \
    "$root/demo/super/zig-out/bin/flight-bridge" \
    "$host:$remote_rel/demo/super/zig-out/bin/"

sync_all_pis

if [ "$no_xplane" -eq 1 ]; then
    xt_out_addr="${mac2_ip}:49300"
else
    xt_out_addr="${mac2_ip}:49100"
fi
dir_addr="${mac2_ip}:49300"

start_all_pis "$xt_out_addr" "$dir_addr"

if ! launch_mac_demo "$@"; then
    remote_stop_previous 0 || true
    stop_all_pis || true
    exit 1
fi

rm -f "$caller_pwd/log.txt" "$caller_pwd/log.txt.1" "$caller_pwd/error.txt" "$caller_pwd/error.txt.1"
rm -f "$caller_pwd/pi1.log" "$caller_pwd/pi1.log.1" "$caller_pwd/pi2.log" "$caller_pwd/pi2.log.1" "$caller_pwd/pi3.log" "$caller_pwd/pi3.log.1"
printf 'Detached demo running on %s (pid=%s) with Raspberry Pis (pi1=%s, pi2=%s, pi3=%s). Stop and fetch logs with: %s --stop\n' \
    "$host" "$remote_pid" "$pi1_ip" "$pi2_ip" "$pi3_ip" "$0"
