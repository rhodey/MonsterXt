# Sourced by demo/bin/run-mac.sh and demo/bin/run-pi.sh; expects bin_dir to be set.

caller_pwd=$(pwd)
root=$(CDPATH= cd -- "$bin_dir/../.." && pwd)
host=${MONSTERXT_HOST:-mac2}
remote_rel="dev/nitro/monsterxt"
ssh_opts="-o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=5 -o ServerAliveCountMax=3"

nl=$(printf '\n_')
nl=${nl%_}

check_no_newline() {
    case "$1" in
        *"$nl"*)
            echo "ERROR: $2 must not contain newlines" >&2
            exit 2
            ;;
    esac
}

if [ -z "$host" ]; then
    echo "ERROR: MONSTERXT_HOST must not be empty" >&2
    exit 2
fi
check_no_newline "$host" "host"

check_common_demo_arg() {
    case "$1" in
        --log-file|--log-file=*)
            echo "ERROR: --log-file is managed by $0 (log.txt)" >&2
            exit 2
            ;;
        --cleanup-tmp|--check-args)
            echo "ERROR: $1 cannot be used with detached launch" >&2
            exit 2
            ;;
    esac
}

quote_args() {
    quoted_args=""
    for _arg in "$@"; do
        _esc=$(printf '%s' "$_arg" | sed "s/'/'\\\\''/g")
        quoted_args="$quoted_args '$_esc'"
    done
}

remote_stop_previous() {
    _stop_mode=${1:-0}
    ssh $ssh_opts -- "$host" sh -s -- "$remote_rel" "$_stop_mode" <<'EOF'
set -eu
stop_mode=$2
cd "$HOME/$1" 2>/dev/null || exit 0
abs_dir=$(pwd -P)
esc_dir=$(printf '%s' "$abs_dir" | sed 's/[][\.^$*+?(){}|]/\\&/g')
# Anchor at ^ so pgrep/pkill never match caffeinate, lldb, grep, rsync, or other clones.
demo_pat="^${esc_dir}/demo/super/zig-out/bin/demo([[:space:]]|$)"
zig_pat="^${esc_dir}/demo/super/zig-out/bin/(demo|super-node|flight-bridge)([[:space:]]|$)"
rust_pat="^${esc_dir}/demo/cluster/target/release/(xt-node|ft-node)([[:space:]]|$)"

had_prev=0
pid=""
if [ -f demo.pid ]; then
    had_prev=1
    pid=$(tr -dc '0-9' < demo.pid || true)
fi
if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null && ps -p "$pid" -o args= 2>/dev/null | grep -Eq "$demo_pat"; then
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
    if kill -0 "$pid" 2>/dev/null && ps -p "$pid" -o args= 2>/dev/null | grep -Eq "$demo_pat"; then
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
rm -f demo.pid demo.pid.tmp "/tmp/mxt-demo-launch-$(id -u).command"
EOF
}

fetch_mac_logs() {
    echo "Fetching logs from $host into $caller_pwd..."
    if ! rsync -az -e "ssh $ssh_opts" \
        --include='/log.txt' --include='/log.txt.1' \
        --include='/error.txt' --include='/error.txt.1' \
        --exclude='*' \
        "$host:$remote_rel/" "$caller_pwd/"; then
        echo "WARNING: failed to fetch logs from $host" >&2
        return 1
    fi
}

ensure_remote_dirs() {
    ssh $ssh_opts -- "$host" sh -s -- "$remote_rel" <<'EOF'
set -eu
mkdir -p "$HOME/$1/demo/autopilot/target" "$HOME/$1/demo/cluster/target/release" "$HOME/$1/demo/super/zig-out/bin"
EOF
}

launch_mac_demo() {
    quote_args "$@"
    echo "Starting detached demo on $host under caffeinate -dimsu ($*)..."
    _launch_rc=0
    _launch_info=$(ssh $ssh_opts -- "$host" "sh -s -- '$remote_rel'$quoted_args" <<'EOF'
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
printf '__RUN_DEMO_PID__|%s\n' "$pid"
EOF
    ) || _launch_rc=$?

    remote_pid=""
    if [ "$_launch_rc" -ne 0 ]; then
        return "$_launch_rc"
    fi

    _launch_line=$(printf '%s\n' "$_launch_info" | grep '^__RUN_DEMO_PID__|' | tail -n 1 || true)
    if [ -n "$_launch_line" ]; then
        remote_pid=${_launch_line#__RUN_DEMO_PID__|}
    fi
    case "$remote_pid" in
        ""|*[!0-9]*)
            echo "ERROR: failed to parse remote launch PID from $host; cleaning up..." >&2
            remote_pid=""
            return 1
            ;;
    esac
    return 0
}

# Intentionally launch via Terminal.app for run-pi.sh instead of nohup: macOS Local Network
# Privacy (TN3179) revokes LAN UDP (EHOSTUNREACH) as soon as sshd exits on detached nohup jobs.
launch_mac_demo_terminal() {
    quote_args "$@"
    echo "Starting detached demo on $host via Terminal.app under caffeinate -dimsu ($*)..."
    _launch_rc=0
    _launch_info=$(ssh $ssh_opts -- "$host" "sh -s -- '$remote_rel'$quoted_args" <<'EOF'
set -eu
remote_rel=$1
shift
cd "$HOME/$remote_rel"
abs_dir=$(pwd -P)
esc_dir=$(printf '%s' "$abs_dir" | sed 's/[][\.^$*+?(){}|]/\\&/g')
demo_pat="^${esc_dir}/demo/super/zig-out/bin/demo([[:space:]]|$)"
rm -f log.txt.1 log.txt.1.tmp error.txt.1 error.txt.1.tmp demo.pid demo.pid.tmp
: > log.txt
: > error.txt
q_abs_dir=$(printf '%s' "$abs_dir" | sed "s/'/'\\\\''/g")
cmd_args=""
for _arg in "$@"; do
    _esc=$(printf '%s' "$_arg" | sed "s/'/'\\\\''/g")
    cmd_args="$cmd_args '$_esc'"
done
launch_cmd="/tmp/mxt-demo-launch-$(id -u).command"
cat > "${launch_cmd}.tmp" <<CMD_EOF
#!/bin/sh
cd '$q_abs_dir' || exit 1
printf '%s\n' "\$\$" > demo.pid.tmp && mv demo.pid.tmp demo.pid
nohup caffeinate -dimsu -w "\$\$" >/dev/null 2>&1 </dev/null &
exec '$q_abs_dir/demo/super/zig-out/bin/demo' --log-file log.txt$cmd_args >>log.txt 2>&1 </dev/null
CMD_EOF
chmod 700 "${launch_cmd}.tmp"
mv "${launch_cmd}.tmp" "$launch_cmd"
open -g -j -a Terminal "$launch_cmd"
pid=""
started=0
i=0
while [ "$i" -lt 80 ]; do
    if [ -f demo.pid ]; then
        pid=$(tr -dc '0-9' < demo.pid || true)
        if [ -n "$pid" ]; then
            if kill -0 "$pid" 2>/dev/null; then
                if ps -p "$pid" -o args= 2>/dev/null | grep -Eq "$demo_pat"; then
                    started=1
                    break
                fi
            else
                break
            fi
        fi
    fi
    sleep 0.1
    i=$((i + 1))
done
if [ "$started" -ne 1 ]; then
    echo "ERROR: demo failed to start via Terminal.app on $(hostname -s 2>/dev/null || echo mac)" >&2
    if [ -s error.txt ]; then
        echo '--- error.txt ---' >&2
        tail -n 20 error.txt >&2 || true
    fi
    if [ -s log.txt ]; then
        echo '--- log.txt ---' >&2
        tail -n 30 log.txt >&2 || true
    fi
    rm -f demo.pid demo.pid.tmp "$launch_cmd"
    exit 1
fi
sleep 1
if ! kill -0 "$pid" 2>/dev/null || ! ps -p "$pid" -o args= 2>/dev/null | grep -Eq "$demo_pat"; then
    echo 'ERROR: demo exited immediately after launch:' >&2
    if [ -s error.txt ]; then
        echo '--- error.txt ---' >&2
        tail -n 20 error.txt >&2 || true
    fi
    echo '--- log.txt ---' >&2
    tail -n 30 log.txt >&2 || true
    rm -f demo.pid demo.pid.tmp "$launch_cmd"
    exit 1
fi
if [ -s error.txt ]; then
    echo 'WARNING: error.txt already has entries 1s after launch:' >&2
    tail -n 20 error.txt >&2 || true
fi
printf '__RUN_DEMO_PID__|%s\n' "$pid"
EOF
    ) || _launch_rc=$?

    remote_pid=""
    if [ "$_launch_rc" -ne 0 ]; then
        return "$_launch_rc"
    fi

    _launch_line=$(printf '%s\n' "$_launch_info" | grep '^__RUN_DEMO_PID__|' | tail -n 1 || true)
    if [ -n "$_launch_line" ]; then
        remote_pid=${_launch_line#__RUN_DEMO_PID__|}
    fi
    case "$remote_pid" in
        ""|*[!0-9]*)
            echo "ERROR: failed to parse remote launch PID from $host; cleaning up..." >&2
            remote_pid=""
            return 1
            ;;
    esac
    return 0
}
