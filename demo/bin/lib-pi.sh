# Sourced by demo/bin/run-pi.sh; expects lib-mac.sh to be sourced first.

pi_ssh_opts="-4 -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=5 -o ServerAliveCountMax=3 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR"
pi_user=${MONSTERXT_PI_USER:-pi}
pi1_host=${MONSTERXT_PI1_HOST:-pi1.local}
pi2_host=${MONSTERXT_PI2_HOST:-pi2.local}
pi3_host=${MONSTERXT_PI3_HOST:-pi3.local}
pi1_ip=""
pi2_ip=""
pi3_ip=""

pi_host_for_id() {
    case "$1" in
        1) printf '%s' "$pi1_host" ;;
        2) printf '%s' "$pi2_host" ;;
        3) printf '%s' "$pi3_host" ;;
    esac
}

pi_ip_for_id() {
    case "$1" in
        1) printf '%s' "$pi1_ip" ;;
        2) printf '%s' "$pi2_ip" ;;
        3) printf '%s' "$pi3_ip" ;;
    esac
}

set_pi_ip() {
    case "$1" in
        1) pi1_ip=$2 ;;
        2) pi2_ip=$2 ;;
        3) pi3_ip=$2 ;;
    esac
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

resolve_all_pis() {
    _mode=${1:-strict}
    _rc=0
    for id in 1 2 3; do
        _pi_host=$(pi_host_for_id "$id")
        if _resolved=$(resolve_ipv4 "$_pi_host"); then
            set_pi_ip "$id" "$_resolved"
        else
            set_pi_ip "$id" ""
            if [ "$_mode" = "strict" ]; then
                return 1
            fi
            _rc=1
        fi
    done
    return "$_rc"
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
    _rc=0
    for id in 1 2 3; do
        _ip=$(pi_ip_for_id "$id")
        if [ -n "$_ip" ]; then
            stop_pi_node "$id" "$_ip" || _rc=1
        fi
    done
    return "$_rc"
}

fetch_pi_logs() {
    echo "Fetching Pi logs into $caller_pwd (pi1.log, pi2.log, pi3.log)..."
    _rc=0
    for id in 1 2 3; do
        _ip=$(pi_ip_for_id "$id")
        if [ -z "$_ip" ]; then
            echo "WARNING: skipping log fetch for unresolved pi${id} (keeping any local pi${id}.log)" >&2
            _rc=1
            continue
        fi
        if ! rsync -az -e "ssh $pi_ssh_opts" "${pi_user}@${_ip}:/tmp/mxt-pi.log" "$caller_pwd/pi${id}.log"; then
            echo "WARNING: failed to fetch /tmp/mxt-pi.log from pi${id} (${_ip})" >&2
            _rc=1
        fi
        rsync -az -e "ssh $pi_ssh_opts" "${pi_user}@${_ip}:/tmp/mxt-pi.log.1" "$caller_pwd/pi${id}.log.1" 2>/dev/null || true
    done
    return "$_rc"
}

sync_pi_node() {
    _id=$1
    _ip=$2
    _try=1
    while [ "$_try" -le 3 ]; do
        if ssh $pi_ssh_opts -- "${pi_user}@${_ip}" 'mkdir -p "$HOME/monsterxt"' && \
           rsync -az -e "ssh $pi_ssh_opts" \
               "$root/demo/pi/bin/super-node" \
               "$root/demo/pi/bin/xt-node" \
               "$root/demo/pi/bin/step.wasm" \
               "${pi_user}@${_ip}:monsterxt/"; then
            return 0
        fi
        if [ "$_try" -lt 3 ]; then
            echo "WARNING: sync to pi${_id} (${_ip}) failed (attempt ${_try}/3); retrying..." >&2
            sleep 1
        fi
        _try=$((_try + 1))
    done
    return 1
}

sync_all_pis() {
    echo "Syncing ARM64 binaries to pi1 ($pi1_ip), pi2 ($pi2_ip), pi3 ($pi3_ip)..."
    for id in 1 2 3; do
        _ip=$(pi_ip_for_id "$id")
        if ! sync_pi_node "$id" "$_ip"; then
            echo "ERROR: failed to sync binaries to pi${id} (${_ip})." >&2
            return 1
        fi
    done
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

start_all_pis() {
    _out_addr=$1
    _dir_addr=$2
    echo "Starting Xt super-nodes on pi1 ($pi1_ip), pi2 ($pi2_ip), pi3 ($pi3_ip) (6000000 baud) -> ${_out_addr}..."
    for id in 1 2 3; do
        _ip=$(pi_ip_for_id "$id")
        case "$id" in
            1) _peer1="2=uart:///dev/ttyUSB0@6000000"; _peer2="3=uart:///dev/ttyUSB1@6000000" ;;
            2) _peer1="1=uart:///dev/ttyUSB0@6000000"; _peer2="3=uart:///dev/ttyUSB1@6000000" ;;
            3) _peer1="1=uart:///dev/ttyUSB0@6000000"; _peer2="2=uart:///dev/ttyUSB1@6000000" ;;
        esac
        if ! start_pi_node "$id" "$_ip" "$_peer1" "$_peer2" "$_out_addr" "$_dir_addr"; then
            echo "ERROR: pi${id} (${_ip}) super-node failed to start; cleaning up..." >&2
            stop_all_pis || true
            return 1
        fi
    done
}
