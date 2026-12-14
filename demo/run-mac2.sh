#!/bin/sh
set -eu

caller_pwd=$(pwd)
local_host=$(uname -n)
local_pwd=$(CDPATH= cd -- "$caller_pwd" && pwd -P)
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
ssh_opts="-o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=5 -o ServerAliveCountMax=3"
pi_ssh_opts="-4 -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=5 -o ServerAliveCountMax=3 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR"
pi_user=${MONSTERXT_PI_USER:-pi}
pi1_host=${MONSTERXT_PI1_HOST:-pi1.local}
pi2_host=${MONSTERXT_PI2_HOST:-pi2.local}
pi3_host=${MONSTERXT_PI3_HOST:-pi3.local}

usage() {
    cat <<EOF
Usage:
  $0 [host] [--pi] [demo options...]   Build, deploy, and start detached demo (default host: mac2, default options: --chaos)
  $0 [host] [--pi] --stop | stop       Stop detached demo on host (pass --pi to also stop Pis and fetch pi*.log)
  $0 -h | --help                       Show this help

Notes:
  --pi          With start: cross-compile/deploy Xt super-nodes onto the 3 Raspberry Pis (pi1/pi2/pi3)
                and launch Ft + flight-bridge + demo on host with --external-xt and --pi-115200.
                With --stop: also stop Xt super-nodes on the 3 Pis and fetch pi1.log, pi2.log, pi3.log.
  --log-file    Managed automatically by $0 (log.txt).
  Env overrides for --pi: MONSTERXT_PI_USER, MONSTERXT_PI1_HOST, MONSTERXT_PI2_HOST, MONSTERXT_PI3_HOST.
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
    _stop_mode=${1:-0}
    ssh $ssh_opts -- "$host" sh -s -- "$remote_rel" "$_stop_mode" <<'EOF'
set -eu
stop_mode=$2
cd "$HOME/$1" 2>/dev/null || exit 0
abs_dir=$(pwd -P)
esc_dir=$(printf '%s' "$abs_dir" | sed 's/[][\.^$*+?(){}|]/\\&/g')
# Anchor at ^ so pgrep/pkill never match caffeinate, lldb, grep, rsync, or other clones.
# pid_pat also accepts legacy ./demo/... when validating an existing demo.pid during upgrade.
pid_pat="^(\./|${esc_dir}/)demo/super/zig-out/bin/demo([[:space:]]|$)"
demo_pat="^${esc_dir}/demo/super/zig-out/bin/demo([[:space:]]|$)"
zig_pat="^${esc_dir}/demo/super/zig-out/bin/(demo|super-node|flight-bridge)([[:space:]]|$)"
rust_pat="^${esc_dir}/demo/cluster/target/release/(xt-node|ft-node)([[:space:]]|$)"

had_prev=0
pid=""
if [ -f demo.pid ]; then
    had_prev=1
    pid=$(tr -dc '0-9' < demo.pid || true)
fi
if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null && ps -p "$pid" -o args= 2>/dev/null | grep -Eq "$pid_pat"; then
    had_prev=1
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
    if kill -0 "$pid" 2>/dev/null && ps -p "$pid" -o args= 2>/dev/null | grep -Eq "$pid_pat"; then
        echo "Demo did not exit within 12s; sending SIGKILL..."
        kill -KILL "$pid" 2>/dev/null || true
        i=0
        while [ "$i" -lt 20 ]; do
            if ! kill -0 "$pid" 2>/dev/null; then
                break
            fi
            sleep 0.1
            i=$((i + 1))
        done
    fi
fi

if pgrep -f "$demo_pat" >/dev/null 2>&1; then
    had_prev=1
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

if pgrep -f "$zig_pat" >/dev/null 2>&1 || pgrep -f "$rust_pat" >/dev/null 2>&1; then
    had_prev=1
fi

# Allow children up to 3.5s to finish self-teardown via LifelinePipe (pausing X-Plane and
# unlinking macOS shm) before escalating to SIGKILL on any stragglers.
i=0
while [ "$i" -lt 35 ]; do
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
if [ -x ./demo/super/zig-out/bin/demo ]; then
    if ! ./demo/super/zig-out/bin/demo --cleanup-tmp >/dev/null; then
        echo "ERROR: ./demo/super/zig-out/bin/demo --cleanup-tmp failed; keeping demo.pid" >&2
        exit 1
    fi
elif [ "$stop_mode" -eq 1 ] || [ "$had_prev" -eq 1 ]; then
    echo "ERROR: ./demo/super/zig-out/bin/demo is missing; cannot run --cleanup-tmp" >&2
    exit 1
fi
rm -f demo.pid demo.pid.tmp
EOF
}

resolve_ipv4() {
    python3 - "$1" <<'PY'
import ipaddress
import socket
import sys
import time

host = sys.argv[1]
try:
    ipaddress.IPv4Address(host)
    print(host)
    sys.exit(0)
except ValueError:
    pass

last_err = None
for attempt in range(3):
    try:
        infos = socket.getaddrinfo(host, None, socket.AF_INET, socket.SOCK_STREAM)
        if infos:
            print(infos[0][4][0])
            sys.exit(0)
    except socket.gaierror as e:
        last_err = e
    if attempt < 2:
        time.sleep(0.5)

print(f"ERROR: failed to resolve IPv4 for '{host}': {last_err or 'no IPv4 address found'}", file=sys.stderr)
sys.exit(1)
PY
}

resolve_mac2_ip() {
    ssh $ssh_opts -- "$host" sh -s -- "$1" <<'EOF'
set -eu
iface=$(route -n get "$1" 2>/dev/null | awk '/interface:/ { print $2; exit }')
ip=""
if [ -n "$iface" ]; then
    ip=$(ipconfig getifaddr "$iface" 2>/dev/null || true)
fi
if [ -z "$ip" ]; then
    ip=$(ipconfig getifaddr en0 2>/dev/null || ipconfig getifaddr en1 2>/dev/null || true)
fi
if [ -z "$ip" ]; then
    echo "ERROR: could not determine LAN IPv4 address on $(uname -n)" >&2
    exit 1
fi
printf '%s\n' "$ip"
EOF
}

stop_pi_node() {
    _id=$1
    _ip=$2
    ssh $pi_ssh_opts -- "${pi_user}@${_ip}" sh -s -- "$_id" "$_ip" <<'EOF'
set -eu
id=$1
ip=$2
mkdir -p "$HOME/monsterxt"
abs_home=$(cd "$HOME" && pwd -P)
esc_home=$(printf '%s' "$abs_home" | sed 's/[][\.^$*+?(){}|]/\\&/g')
super_pat="^${esc_home}/monsterxt/super-node([[:space:]]|$)"
xt_pat="^${esc_home}/monsterxt/xt-node([[:space:]]|$)"
stopped=0

pid=""
if [ -f "$HOME/monsterxt/super.pid" ]; then
    pid=$(tr -dc '0-9' < "$HOME/monsterxt/super.pid" || true)
fi
if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null && ps -p "$pid" -o args= 2>/dev/null | grep -Eq "$super_pat"; then
    stopped=1
    echo "Stopping previous super-node on pi${id} (${ip}, pid=${pid})..."
    kill -TERM "$pid" 2>/dev/null || true
    i=0
    while [ "$i" -lt 50 ]; do
        if ! kill -0 "$pid" 2>/dev/null; then
            break
        fi
        sleep 0.1
        i=$((i + 1))
    done
    if kill -0 "$pid" 2>/dev/null && ps -p "$pid" -o args= 2>/dev/null | grep -Eq "$super_pat"; then
        echo "pi${id} super-node did not exit within 5s; sending SIGKILL..."
        kill -KILL "$pid" 2>/dev/null || true
        i=0
        while [ "$i" -lt 20 ]; do
            if ! kill -0 "$pid" 2>/dev/null; then
                break
            fi
            sleep 0.1
            i=$((i + 1))
        done
    fi
fi

if pgrep -f "$super_pat" >/dev/null 2>&1; then
    stopped=1
    echo "Stopping previous super-node on pi${id} (${ip}, found via pgrep)..."
    pkill -TERM -f "$super_pat" 2>/dev/null || true
    i=0
    while [ "$i" -lt 50 ]; do
        if ! pgrep -f "$super_pat" >/dev/null 2>&1; then
            break
        fi
        sleep 0.1
        i=$((i + 1))
    done
    if pgrep -f "$super_pat" >/dev/null 2>&1; then
        pkill -KILL -f "$super_pat" 2>/dev/null || true
    fi
fi

i=0
while [ "$i" -lt 25 ]; do
    if ! pgrep -f "$super_pat" >/dev/null 2>&1 && ! pgrep -f "$xt_pat" >/dev/null 2>&1; then
        break
    fi
    sleep 0.1
    i=$((i + 1))
done

if pgrep -f "$super_pat" >/dev/null 2>&1 || pgrep -f "$xt_pat" >/dev/null 2>&1; then
    stopped=1
    pkill -KILL -f "$super_pat" 2>/dev/null || true
    pkill -KILL -f "$xt_pat" 2>/dev/null || true
    i=0
    while [ "$i" -lt 20 ]; do
        if ! pgrep -f "$super_pat" >/dev/null 2>&1 && ! pgrep -f "$xt_pat" >/dev/null 2>&1; then
            break
        fi
        sleep 0.1
        i=$((i + 1))
    done
fi

if pgrep -f "$super_pat" >/dev/null 2>&1 || pgrep -f "$xt_pat" >/dev/null 2>&1; then
    echo "ERROR: some MonsterXt processes on pi${id} (${ip}) survived SIGKILL:" >&2
    pgrep -fl "$super_pat" >&2 || true
    pgrep -fl "$xt_pat" >&2 || true
    exit 1
fi

rm -rf "/tmp/mxt-pi-${id}" /tmp/mxt-pi-* /tmp/mxt-demo-* "$HOME/monsterxt/super.pid" "$HOME/monsterxt/super.pid.tmp" 2>/dev/null || true
if [ "$stopped" -eq 1 ]; then
    echo "pi${id} (${ip}): stopped"
else
    echo "pi${id} (${ip}): already idle"
fi
EOF
}

stop_all_pis() {
    _ip1=$1
    _ip2=$2
    _ip3=$3
    _sp1=""
    _sp2=""
    _sp3=""
    if [ -n "$_ip1" ]; then
        stop_pi_node 1 "$_ip1" &
        _sp1=$!
    fi
    if [ -n "$_ip2" ]; then
        stop_pi_node 2 "$_ip2" &
        _sp2=$!
    fi
    if [ -n "$_ip3" ]; then
        stop_pi_node 3 "$_ip3" &
        _sp3=$!
    fi
    _rc=0
    if [ -n "$_sp1" ]; then wait "$_sp1" || _rc=1; fi
    if [ -n "$_sp2" ]; then wait "$_sp2" || _rc=1; fi
    if [ -n "$_sp3" ]; then wait "$_sp3" || _rc=1; fi
    return "$_rc"
}

fetch_one_pi_log() {
    _id=$1
    _ip=$2
    _stage=$3
    _files=$(ssh $pi_ssh_opts -- "${pi_user}@${_ip}" sh -s <<'EOF'
set -eu
for f in mxt-pi.log mxt-pi.log.1; do
    if [ -e "/tmp/$f" ]; then
        printf '%s\n' "$f"
    fi
done
EOF
    ) || {
        echo "WARNING: failed to query logs from pi${_id} (${_ip})" >&2
        return 1
    }
    for _f in $_files; do
        case "$_f" in
            mxt-pi.log)
                if ! rsync -az -e "ssh $pi_ssh_opts" "${pi_user}@${_ip}:/tmp/mxt-pi.log" "$_stage/pi${_id}.log"; then
                    echo "WARNING: failed to fetch /tmp/mxt-pi.log from pi${_id} (${_ip})" >&2
                    return 1
                fi
                ;;
            mxt-pi.log.1)
                if ! rsync -az -e "ssh $pi_ssh_opts" "${pi_user}@${_ip}:/tmp/mxt-pi.log.1" "$_stage/pi${_id}.log.1"; then
                    echo "WARNING: failed to fetch /tmp/mxt-pi.log.1 from pi${_id} (${_ip})" >&2
                    return 1
                fi
                ;;
        esac
    done
    return 0
}

fetch_pi_logs() {
    _ip1=$1
    _ip2=$2
    _ip3=$3
    pi_stage_dir=$(mktemp -d "$caller_pwd/.run-mac2-pilogs.XXXXXX")
    cleanup_pi_stage() { rm -rf "$pi_stage_dir"; }
    trap cleanup_pi_stage EXIT
    trap 'cleanup_pi_stage; exit 130' INT
    trap 'cleanup_pi_stage; exit 143' TERM
    _lp1=""
    _lp2=""
    _lp3=""
    _ok1=0
    _ok2=0
    _ok3=0
    _rc=0
    if [ -n "$_ip1" ]; then
        fetch_one_pi_log 1 "$_ip1" "$pi_stage_dir" &
        _lp1=$!
    else
        echo "WARNING: skipping log fetch for unresolved pi1 (keeping any local pi1.log)" >&2
        _rc=1
    fi
    if [ -n "$_ip2" ]; then
        fetch_one_pi_log 2 "$_ip2" "$pi_stage_dir" &
        _lp2=$!
    else
        echo "WARNING: skipping log fetch for unresolved pi2 (keeping any local pi2.log)" >&2
        _rc=1
    fi
    if [ -n "$_ip3" ]; then
        fetch_one_pi_log 3 "$_ip3" "$pi_stage_dir" &
        _lp3=$!
    else
        echo "WARNING: skipping log fetch for unresolved pi3 (keeping any local pi3.log)" >&2
        _rc=1
    fi
    if [ -n "$_lp1" ]; then
        if wait "$_lp1"; then _ok1=1; else _rc=1; fi
    fi
    if [ -n "$_lp2" ]; then
        if wait "$_lp2"; then _ok2=1; else _rc=1; fi
    fi
    if [ -n "$_lp3" ]; then
        if wait "$_lp3"; then _ok3=1; else _rc=1; fi
    fi
    for _pair in "1:$_ok1" "2:$_ok2" "3:$_ok3"; do
        _n=${_pair%%:*}
        _ok=${_pair##*:}
        if [ "$_ok" -eq 1 ]; then
            for _sfx in "" ".1"; do
                _pf="pi${_n}.log${_sfx}"
                if [ -e "$pi_stage_dir/$_pf" ]; then
                    mv -f "$pi_stage_dir/$_pf" "$caller_pwd/$_pf"
                else
                    rm -f "$caller_pwd/$_pf"
                fi
            done
        fi
    done
    rm -rf "$pi_stage_dir"
    trap - EXIT INT TERM
    return "$_rc"
}

sync_pi_node() {
    _id=$1
    _ip=$2
    ssh $pi_ssh_opts -- "${pi_user}@${_ip}" 'mkdir -p "$HOME/monsterxt"'
    rsync -az -e "ssh $pi_ssh_opts" \
        "$root/demo/pi/bin/super-node" \
        "$root/demo/pi/bin/xt-node" \
        "$root/demo/pi/bin/step.wasm" \
        "${pi_user}@${_ip}:monsterxt/"
}

start_pi_node() {
    _id=$1
    _ip=$2
    _peer1=$3
    _peer2=$4
    _out_addr=$5
    _dir_addr=$6
    ssh $pi_ssh_opts -- "${pi_user}@${_ip}" sh -s -- "$_id" "$_ip" "$_peer1" "$_peer2" "$_out_addr" "$_dir_addr" <<'EOF'
set -eu
id=$1
ip=$2
peer1=$3
peer2=$4
out_addr=$5
dir_addr=$6
abs_home=$(cd "$HOME" && pwd -P)
rm -rf "/tmp/mxt-pi-${id}" /tmp/mxt-demo-* /tmp/mxt-pi.log /tmp/mxt-pi.log.1 /tmp/mxt-pi.log.1.tmp
: > /tmp/mxt-pi.log
nohup "$abs_home/monsterxt/super-node" \
    --kind xt \
    --id "$id" \
    --child-bin "$abs_home/monsterxt/xt-node" \
    --wasm "$abs_home/monsterxt/step.wasm" \
    --bridge-bind 0.0.0.0:49101 \
    --out-addr "$out_addr" \
    --director-addr "$dir_addr" \
    --peer "$peer1" \
    --peer "$peer2" \
    --pi-115200 \
    --log-file /tmp/mxt-pi.log \
    >>/tmp/mxt-pi.log 2>&1 </dev/null &
pid=$!
printf '%s\n' "$pid" > "$abs_home/monsterxt/super.pid.tmp" && mv "$abs_home/monsterxt/super.pid.tmp" "$abs_home/monsterxt/super.pid"
sleep 1
if ! kill -0 "$pid" 2>/dev/null; then
    echo "ERROR: pi${id} (${ip}) super-node exited immediately after launch:" >&2
    tail -n 30 /tmp/mxt-pi.log >&2 || true
    rm -f "$abs_home/monsterxt/super.pid"
    exit 1
fi
EOF
}

pi_mode=0
stop_mode=0
nl=$(printf '\n_')
nl=${nl%_}

case "$host" in
    *"$nl"*)
        echo "ERROR: host must not contain newlines" >&2
        exit 2
        ;;
esac

arg_count=$#
i=0
while [ "$i" -lt "$arg_count" ]; do
    arg=$1
    shift
    case "$arg" in
        *"$nl"*)
            echo "ERROR: arguments must not contain newlines" >&2
            exit 2
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        --pi)
            pi_mode=1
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
    echo "Fetching logs from $host into $caller_pwd..."
    fetch_host_rc=0
    present_raw=$(ssh $ssh_opts -- "$host" sh -s -- "$remote_rel" "$local_host" "$local_pwd" <<'EOF'
set -eu
if ! cd "$HOME/$1" 2>/dev/null; then
    printf '%s\n' "__RUN_MAC2_NO_DIR__"
    exit 0
fi
if [ "$(uname -n)" = "$2" ] && [ "$(pwd -P)" = "$3" ]; then
    printf '%s\n' "__RUN_MAC2_SAME_DIR__"
    exit 0
fi
printf '%s\n' "__RUN_MAC2_READY__"
for f in log.txt error.txt log.txt.1 error.txt.1; do
    if [ -e "$f" ]; then
        printf '__RUN_MAC2_FILE__|%s\n' "$f"
    fi
done
EOF
) || {
        echo "WARNING: failed to query logs from $host" >&2
        fetch_host_rc=1
        stop_rc=1
        present_raw=""
    }
    if [ "$fetch_host_rc" -eq 0 ] && printf '%s\n' "$present_raw" | grep -Fxq "__RUN_MAC2_SAME_DIR__"; then
        echo "Logs are already in $caller_pwd (same host and directory)."
    elif [ "$fetch_host_rc" -eq 0 ] && printf '%s\n' "$present_raw" | grep -Fxq "__RUN_MAC2_NO_DIR__"; then
        echo "Note: ~/$remote_rel not present on $host; keeping any local logs." >&2
    elif [ "$fetch_host_rc" -eq 0 ] && ! printf '%s\n' "$present_raw" | grep -Fxq "__RUN_MAC2_READY__"; then
        echo "WARNING: unexpected log query output from $host; keeping any local logs." >&2
        stop_rc=1
    elif [ "$fetch_host_rc" -eq 0 ]; then
        present=$(printf '%s\n' "$present_raw" | sed -n 's/^__RUN_MAC2_FILE__|//p')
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
        trap cleanup_stage EXIT
        trap 'cleanup_stage; exit 130' INT
        trap 'cleanup_stage; exit 143' TERM
        rsync_host_ok=1
        if [ -n "$present" ]; then
            if ! printf '%s\n' "$present" | rsync -az --files-from=- -e "ssh $ssh_opts" "$host:$remote_rel/" "$stage_dir/"; then
                echo "WARNING: failed to fetch logs from $host" >&2
                rsync_host_ok=0
                stop_rc=1
            fi
        fi
        if [ "$rsync_host_ok" -eq 1 ]; then
            for f in log.txt log.txt.1 error.txt error.txt.1; do
                if [ -e "$stage_dir/$f" ]; then
                    mv -f "$stage_dir/$f" "$caller_pwd/$f"
                else
                    rm -f "$caller_pwd/$f"
                fi
            done
        fi
        rm -rf "$stage_dir"
        trap - EXIT INT TERM
    fi

    if [ "$pi_mode" -eq 1 ]; then
        pi1_ip=$(resolve_ipv4 "$pi1_host") || { pi1_ip=""; stop_rc=1; }
        pi2_ip=$(resolve_ipv4 "$pi2_host") || { pi2_ip=""; stop_rc=1; }
        pi3_ip=$(resolve_ipv4 "$pi3_host") || { pi3_ip=""; stop_rc=1; }
        echo "Stopping Raspberry Pi Xt super-nodes (pi1=${pi1_ip:-unresolved}, pi2=${pi2_ip:-unresolved}, pi3=${pi3_ip:-unresolved})..."
        stop_all_pis "$pi1_ip" "$pi2_ip" "$pi3_ip" || stop_rc=$?
        echo "Fetching Pi logs into $caller_pwd (pi1.log, pi2.log, pi3.log)..."
        fetch_pi_logs "$pi1_ip" "$pi2_ip" "$pi3_ip" || stop_rc=1
    fi

    if [ "$stop_rc" -ne 0 ]; then
        echo "ERROR: some demo processes did not stop cleanly." >&2
        exit "$stop_rc"
    fi
    echo "Stopped cleanly."
    exit 0
fi

no_xplane=0
for arg in "$@"; do
    case "$arg" in
        --log-file|--log-file=*)
            echo "ERROR: --log-file is managed by $0 (log.txt)" >&2
            exit 2
            ;;
        --cleanup-tmp|--check-args)
            echo "ERROR: $arg cannot be used with detached launch" >&2
            exit 2
            ;;
        --external-xt|--external-xt=*)
            if [ "$pi_mode" -eq 1 ]; then
                echo "ERROR: --external-xt cannot be combined with --pi" >&2
                exit 2
            fi
            ;;
        --no-xplane)
            no_xplane=1
            ;;
    esac
done

if [ "$#" -eq 0 ]; then
    set -- --chaos
fi

pi1_ip=""
pi2_ip=""
pi3_ip=""
mac2_ip=""
if [ "$pi_mode" -eq 1 ]; then
    echo "Resolving Raspberry Pi and $host addresses..."
    pi1_ip=$(resolve_ipv4 "$pi1_host")
    pi2_ip=$(resolve_ipv4 "$pi2_host")
    pi3_ip=$(resolve_ipv4 "$pi3_host")
    mac2_ip=$(resolve_mac2_ip "$pi1_ip")
    echo "Network layout: $host=$mac2_ip, pi1=$pi1_ip, pi2=$pi2_ip, pi3=$pi3_ip"
    ssh $pi_ssh_opts -- "${pi_user}@${pi1_ip}" true &
    _ck1=$!
    ssh $pi_ssh_opts -- "${pi_user}@${pi2_ip}" true &
    _ck2=$!
    ssh $pi_ssh_opts -- "${pi_user}@${pi3_ip}" true &
    _ck3=$!
    _ck_rc=0
    wait "$_ck1" || _ck_rc=1
    wait "$_ck2" || _ck_rc=1
    wait "$_ck3" || _ck_rc=1
    if [ "$_ck_rc" -ne 0 ]; then
        echo "ERROR: SSH key check failed for one or more Raspberry Pis." >&2
        exit 1
    fi
fi

if [ "$pi_mode" -eq 1 ]; then
    echo "Building ARM64 Pi artifacts (step.wasm, super-node, xt-node)..."
    "$root/demo/pi/build-arm64.sh"

    echo "Building demo/cluster for $host (ft-node)..."
    (cd "$root/demo/cluster" && cargo build --release --bin ft-node)

    echo "Building demo/super for $host (demo, super-node, flight-bridge)..."
    (cd "$root/demo/super" && zig build -Doptimize=ReleaseSafe)

    set -- --external-xt "1=${pi1_ip}:49101,2=${pi2_ip}:49101,3=${pi3_ip}:49101" --pi-115200 "$@"
else
    echo "Building demo/autopilot (step.wasm)..."
    "$root/demo/autopilot/build.sh"

    echo "Building demo/cluster (xt-node, ft-node)..."
    (cd "$root/demo/cluster" && cargo build --release --bins)

    echo "Building demo/super (demo, super-node, flight-bridge)..."
    (cd "$root/demo/super" && zig build -Doptimize=ReleaseSafe)
fi

# Build POSIX-quoted remote argument string.
quoted_args=""
for arg in "$@"; do
    esc=$(printf '%s' "$arg" | sed "s/'/'\\\\''/g")
    quoted_args="$quoted_args '$esc'"
done

echo "Validating demo options ($*)..."
"$root/demo/super/zig-out/bin/demo" --check-args "$@"

echo "Stopping any previous demo run on $host before syncing binaries..."
remote_stop_previous 0

if [ "$pi_mode" -eq 1 ]; then
    echo "Stopping any previous Xt super-nodes on pi1/pi2/pi3 before syncing binaries..."
    stop_all_pis "$pi1_ip" "$pi2_ip" "$pi3_ip"
fi

ssh $ssh_opts -- "$host" sh -s -- "$remote_rel" <<'EOF'
set -eu
mkdir -p "$HOME/$1/demo/autopilot/target" "$HOME/$1/demo/cluster/target/release" "$HOME/$1/demo/super/zig-out/bin"
EOF

if [ "$pi_mode" -eq 1 ]; then
    rsync -az -e "ssh $ssh_opts" \
        "$root/demo/cluster/target/release/ft-node" \
        "$host:$remote_rel/demo/cluster/target/release/"
    rsync -az -e "ssh $ssh_opts" \
        "$root/demo/super/zig-out/bin/demo" \
        "$root/demo/super/zig-out/bin/super-node" \
        "$root/demo/super/zig-out/bin/flight-bridge" \
        "$host:$remote_rel/demo/super/zig-out/bin/"

    echo "Syncing ARM64 binaries to pi1 ($pi1_ip), pi2 ($pi2_ip), pi3 ($pi3_ip)..."
    sync_pi_node 1 "$pi1_ip" &
    sy1=$!
    sync_pi_node 2 "$pi2_ip" &
    sy2=$!
    sync_pi_node 3 "$pi3_ip" &
    sy3=$!
    sync_rc=0
    wait "$sy1" || sync_rc=1
    wait "$sy2" || sync_rc=1
    wait "$sy3" || sync_rc=1
    if [ "$sync_rc" -ne 0 ]; then
        echo "ERROR: failed to sync binaries to one or more Raspberry Pis." >&2
        exit 1
    fi

    if [ "$no_xplane" -eq 1 ]; then
        xt_out_addr="${mac2_ip}:49300"
    else
        xt_out_addr="${mac2_ip}:49100"
    fi
    dir_addr="${mac2_ip}:49300"

    echo "Starting Xt super-nodes on pi1 ($pi1_ip), pi2 ($pi2_ip), pi3 ($pi3_ip) -> $xt_out_addr..."
    start_pi_node 1 "$pi1_ip" "2=uart:///dev/ttySC0@115200" "3=uart:///dev/ttySC1@115200" "$xt_out_addr" "$dir_addr" &
    st1=$!
    start_pi_node 2 "$pi2_ip" "1=uart:///dev/ttySC0@115200" "3=uart:///dev/ttySC1@115200" "$xt_out_addr" "$dir_addr" &
    st2=$!
    start_pi_node 3 "$pi3_ip" "1=uart:///dev/ttySC0@115200" "2=uart:///dev/ttySC1@115200" "$xt_out_addr" "$dir_addr" &
    st3=$!
    start_rc=0
    wait "$st1" || start_rc=1
    wait "$st2" || start_rc=1
    wait "$st3" || start_rc=1
    if [ "$start_rc" -ne 0 ]; then
        echo "ERROR: one or more Raspberry Pi super-nodes failed to start; cleaning up..." >&2
        stop_all_pis "$pi1_ip" "$pi2_ip" "$pi3_ip" || true
        exit 1
    fi
else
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
fi

echo "Starting detached demo on $host under caffeinate -dimsu ($*)..."
launch_rc=0
launch_info=$(ssh $ssh_opts -- "$host" "sh -s -- '$remote_rel'$quoted_args" <<'EOF'
set -eu
remote_rel=$1
shift
cd "$HOME/$remote_rel"
abs_dir=$(pwd -P)
rm -f log.txt.1 log.txt.1.tmp error.txt.1 error.txt.1.tmp
: > log.txt
: > error.txt
nohup "$abs_dir/demo/super/zig-out/bin/demo" --log-file log.txt "$@" >>log.txt 2>&1 </dev/null &
pid=$!
printf '%s\n' "$pid" > demo.pid.tmp && mv demo.pid.tmp demo.pid
nohup caffeinate -dimsu -w "$pid" >/dev/null 2>&1 </dev/null &
sleep 1
if ! kill -0 "$pid" 2>/dev/null; then
    echo 'ERROR: demo exited immediately after launch:' >&2
    if [ -s error.txt ]; then
        echo '--- error.txt ---' >&2
        tail -n 20 error.txt >&2 || true
    fi
    echo '--- log.txt ---' >&2
    tail -n 30 log.txt >&2 || true
    rm -f demo.pid demo.pid.tmp
    exit 1
fi
if [ -s error.txt ]; then
    echo 'WARNING: error.txt already has entries 1s after launch:' >&2
    tail -n 20 error.txt >&2 || true
fi
printf '__RUN_MAC2_LAUNCH__|%s|%s|%s\n' "$pid" "$(uname -n)" "$abs_dir"
EOF
) || launch_rc=$?

remote_pid=""
remote_host=""
remote_dir=""
if [ "$launch_rc" -eq 0 ]; then
    launch_line=$(printf '%s\n' "$launch_info" | grep '^__RUN_MAC2_LAUNCH__|' | tail -n 1 || true)
    if [ -n "$launch_line" ]; then
        IFS='|' read -r _launch_tag remote_pid remote_host remote_dir <<EOF
$launch_line
EOF
    fi
    if [ -z "$remote_pid" ] || [ -z "$remote_host" ] || [ -z "$remote_dir" ]; then
        echo "ERROR: failed to parse remote launch metadata from $host; cleaning up..." >&2
        launch_rc=1
    fi
fi

if [ "$launch_rc" -ne 0 ]; then
    remote_stop_previous 0 || true
    if [ "$pi_mode" -eq 1 ]; then
        stop_all_pis "$pi1_ip" "$pi2_ip" "$pi3_ip" || true
    fi
    exit "$launch_rc"
fi

if [ "$remote_host" != "$local_host" ] || [ "$remote_dir" != "$local_pwd" ]; then
    rm -f "$caller_pwd/log.txt" "$caller_pwd/log.txt.1" "$caller_pwd/error.txt" "$caller_pwd/error.txt.1"
fi
if [ "$pi_mode" -eq 1 ]; then
    rm -f "$caller_pwd/pi1.log" "$caller_pwd/pi1.log.1" "$caller_pwd/pi2.log" "$caller_pwd/pi2.log.1" "$caller_pwd/pi3.log" "$caller_pwd/pi3.log.1"
fi
if [ "$pi_mode" -eq 1 ]; then
    printf 'Detached demo running on %s (pid=%s) with Raspberry Pis (pi1=%s, pi2=%s, pi3=%s). Stop and fetch logs with: %s %s --stop --pi\n' \
        "$host" "$remote_pid" "$pi1_ip" "$pi2_ip" "$pi3_ip" "$0" "$host"
else
    printf 'Detached demo running on %s (pid=%s). Stop and fetch logs with: %s %s --stop\n' "$host" "$remote_pid" "$0" "$host"
fi
