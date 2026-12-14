const std = @import("std");
const posix = std.posix;
const c = std.c;
const sys = @import("sys.zig");
const wire = @import("wire.zig");
const voter_mod = @import("voter.zig");

const NodeKind = enum { xt, ft };
const DiskFault = enum { none, wipe, damage };
const ChildState = enum { idle, running, eof_grace, killing, draining_pgroup };

// Stall-tolerant active-loop watchdog budgets (each tick advances at most once per poll iteration).
const CHILD_WATCHDOG_TICKS: u32 = 5; // 5 active 1s ticks with no SuperLink RX
const XT_GATE_CLOSED_TICKS: u32 = 15; // 15 active 1s ticks with Gate closed
const FT_GATE_CLOSED_TICKS: u32 = 45; // 45 active 1s ticks with Gate closed
const HEALTHY_GATE_RESET_TICKS: u32 = 10; // 10 active 1s ticks with Gate open resets crash_streak
const CHILD_EOF_GRACE_TICKS: u32 = 22; // 22 active 100ms ticks (2.2s) for clean child exit after EOF
const CHILD_KILL_TIMEOUT_TICKS: u32 = 5; // 5 active 1s ticks unreapable after SIGKILL
const PGROUP_DRAIN_TIMEOUT_TICKS: u32 = 5; // 5 active 1s ticks waiting for child pgroup/lock to clear

const CHILD_SIGTERM_WAIT_MS: u64 = 2_000;
const CHILD_KILL_RETRY_MS: u64 = 250;
const CHILD_KILL_ALERT_INTERVAL_MS: u64 = 10_000;
const UART_ERR_ALERT_INTERVAL_MS: u64 = 60_000;
const DIRECTOR_HB_INTERVAL_MS: u64 = 1_000;
const INBOUND_IDLE_EVICT_MS: u64 = 15_000;
const PEER_TX_STALL_MS: u64 = 3_000;
const IMU_CACHE_TTL_MS: u64 = 500;
const XT_PEER_TX_CAP_BYTES: usize = 2 * 1024 * 1024;
const FT_PEER_TX_CAP_BYTES: usize = wire.MAX_FRAME_BYTES;
const JSON_ARENA_RETAIN_LIMIT_BYTES: usize = 64 * 1024;
const LOG_ROTATE_BYTES: u64 = 20 * 1024 * 1024;

const RotateJobState = enum(u8) {
    idle = 0,
    running = 1,
    rotated = 2,
    skipped = 3,
    failed = 4,
};

const PeerKind = union(enum) {
    tcp: sys.SockAddrV4,
    uart: struct {
        path: []const u8,
        baud: u32,
    },
};

const PeerLink = struct {
    id: []const u8,
    kind: PeerKind,
    fd: ?sys.fd_t = null,
    connecting: bool = false,
    connect_start_ms: u64 = 0,
    last_tx_progress_ms: u64 = 0,
    pfd_idx: ?usize = null,
    buf: wire.StreamBuf = .{},
    next_retry_ms: u64 = 0,
    uart_fail_streak: u8 = 0,
    last_uart_err_alert_ms: u64 = 0,
    cut_until_ms: u64 = 0,

    fn deinit(self: *PeerLink, alloc: std.mem.Allocator) void {
        if (self.fd) |fd| sys.closeFd(fd);
        self.buf.deinit(alloc);
    }

    fn resetConnection(self: *PeerLink, alloc: std.mem.Allocator) void {
        if (self.fd) |fd| sys.closeFd(fd);
        self.fd = null;
        self.connecting = false;
        self.connect_start_ms = 0;
        self.last_tx_progress_ms = 0;
        self.pfd_idx = null;
        self.buf.clear();
        self.buf.maybeShrink(alloc);
    }

    fn close(self: *PeerLink, alloc: std.mem.Allocator) void {
        self.resetConnection(alloc);
        self.uart_fail_streak = 0;
    }

    fn closeOnError(self: *PeerLink, alloc: std.mem.Allocator, now: u64) void {
        self.resetConnection(alloc);
        switch (self.kind) {
            .uart => {
                self.next_retry_ms = @max(self.next_retry_ms, now +| SuperNode.nextUartRetryDelayMs(&self.uart_fail_streak));
            },
            .tcp => {
                self.next_retry_ms = @max(self.next_retry_ms, now +| 50);
            },
        }
    }
};

const InboundTcp = struct {
    fd: sys.fd_t,
    last_rx_ms: u64 = 0,
    pfd_idx: ?usize = null,
    buf: wire.StreamBuf = .{},
};

const Config = struct {
    kind: NodeKind = .xt,
    id: []const u8 = "1",
    child_bin: []const u8 = "",
    wasm_path: ?[]const u8 = null,
    data_dir: ?[]const u8 = null,
    local_port: u16 = 34101,
    bridge_bind: sys.SockAddrV4 = .{ .ip = .{ 127, 0, 0, 1 }, .port = 49101 },
    out_addr: sys.SockAddrV4 = .{ .ip = .{ 127, 0, 0, 1 }, .port = 49100 },
    director_addr: ?sys.SockAddrV4 = null,
    listen_tcp: ?sys.SockAddrV4 = null,
    parent_fd: ?sys.fd_t = null,
    pi_115200: bool = false,
    log_file: ?[]const u8 = null,
};

const SuperNode = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    environ_map: *std.process.Environ.Map,
    cfg: Config,

    bridge_udp_fd: sys.fd_t,
    peer_listen_fd: ?sys.fd_t = null,

    // Active child Rust xt-node / ft-node process, its inherited Unix socketpair,
    // and the per-child 1-way parent lifeline pipe write fd (closed on kill/reap so
    // any surviving child/pgroup self-fences independently).
    child_lifeline_wr: ?sys.fd_t = null,
    child_state: ChildState = .idle,
    child_pid: ?sys.pid_t = null,
    draining_pgid: sys.pid_t = 0,
    child_eof_reason: []const u8 = "",
    gate_open: bool = false,
    node_enabled: bool = true,
    next_spawn_ms: u64 = 0,
    crash_streak: u8 = 0,
    fatal_exit: bool = false,
    last_hb_sent_ms: u64 = 0,
    lock_wait_since_ms: u64 = 0,
    last_lock_warn_ms: u64 = 0,

    // Stall-tolerant active-loop watchdog counters (immune to wall-clock jumps during host freezes).
    last_fast_tick_ms: u64 = 0,
    last_slow_tick_ms: u64 = 0,
    rx_seen_this_tick: bool = false,
    rx_silent_ticks: u32 = 0,
    gate_closed_ticks: u32 = 0,
    gate_open_ticks: u32 = 0,
    eof_grace_ticks: u32 = 0,
    kill_wait_ticks: u32 = 0,
    pgroup_drain_ticks: u32 = 0,
    last_kill_sig_ms: u64 = 0,
    last_kill_timeout_alert_ms: u64 = 0,

    child_fd: ?sys.fd_t = null,
    child_buf: wire.StreamBuf = .{},

    // Cluster peer links (outbound TCP or full-duplex UART) + inbound TCP peers.
    peers: std.ArrayList(PeerLink) = .empty,
    inbounds: std.ArrayList(InboundTcp) = .empty,
    inbounds_gen: u64 = 0,

    // Cached peripheral state served on embedded-style POLL_REQ from the child.
    latest_imu_buf: [2048]u8 = undefined,
    latest_imu_len: usize = 0,
    latest_imu_ms: u64 = 0,
    rf_cmd_queue: std.ArrayList([]u8) = .empty,
    ft_cmd_queue: std.ArrayList([]u8) = .empty,

    // Fault switchboard timers.
    cut_all_until_ms: u64 = 0,
    drop_pct: u8 = 0,
    drop_until_ms: u64 = 0,
    corrupt_out_crc_until_ms: u64 = 0,
    rogue_out_until_ms: u64 = 0,
    pending_disk_fault: DiskFault = .none,
    next_rotate_check_ms: u64 = 0,
    log_file_tracked_fd: ?sys.fd_t = null,
    rotate_thread: ?std.Thread = null,
    rotate_state: std.atomic.Value(u8) = std.atomic.Value(u8).init(@intFromEnum(RotateJobState.idle)),
    rotate_path_buf: [4096]u8 = @splat(0),
    rotate_path_len: usize = 0,
    prng: std.Random.DefaultPrng,

    // Scratch buffers reused across frames to avoid churn.
    frame_scratch: std.ArrayList(u8) = .empty,
    reply_scratch: std.ArrayList(u8) = .empty,
    json_arena: ?std.heap.ArenaAllocator = null,

    fn jsonAlloc(self: *SuperNode) std.mem.Allocator {
        if (self.json_arena == null) {
            self.json_arena = std.heap.ArenaAllocator.init(self.alloc);
        }
        return self.json_arena.?.allocator();
    }

    fn resetJsonArena(self: *SuperNode) void {
        if (self.json_arena) |*arena| {
            _ = arena.reset(.{ .retain_with_limit = JSON_ARENA_RETAIN_LIMIT_BYTES });
        }
    }

    fn tcpPeerTxCapBytes(self: *const SuperNode) usize {
        return switch (self.cfg.kind) {
            .xt => XT_PEER_TX_CAP_BYTES,
            .ft => FT_PEER_TX_CAP_BYTES,
        };
    }

    fn deinit(self: *SuperNode) void {
        self.stopChildGraceful();
        if (self.rotate_thread) |t| {
            t.join();
            self.rotate_thread = null;
        }
        self.closeChildLifeline();

        if (self.child_fd) |fd| sys.closeFd(fd);
        self.child_buf.deinit(self.alloc);

        for (self.peers.items) |*p| p.deinit(self.alloc);
        self.peers.deinit(self.alloc);

        for (self.inbounds.items) |*inb| {
            sys.closeFd(inb.fd);
            inb.buf.deinit(self.alloc);
        }
        self.inbounds.deinit(self.alloc);

        self.latest_imu_len = 0;
        for (self.rf_cmd_queue.items) |s| self.alloc.free(s);
        self.rf_cmd_queue.deinit(self.alloc);
        for (self.ft_cmd_queue.items) |s| self.alloc.free(s);
        self.ft_cmd_queue.deinit(self.alloc);

        self.frame_scratch.deinit(self.alloc);
        self.reply_scratch.deinit(self.alloc);
        if (self.json_arena) |*arena| {
            arena.deinit();
            self.json_arena = null;
        }

        if (self.peer_listen_fd) |fd| sys.closeFd(fd);
        sys.closeFd(self.bridge_udp_fd);
        if (self.cfg.parent_fd) |fd| sys.closeFd(fd);
    }

    fn tagPrefix(self: *const SuperNode) []const u8 {
        return switch (self.cfg.kind) {
            .xt => "xt",
            .ft => "ft",
        };
    }

    fn nodeLockPath(self: *const SuperNode, buf: *[512]u8) ?[:0]const u8 {
        switch (self.cfg.kind) {
            .xt => {
                const s = std.fmt.bufPrint(buf[0 .. buf.len - 1], "/tmp/mxt-lock-xt-{s}.lock", .{self.cfg.id}) catch return null;
                buf[s.len] = 0;
                return buf[0..s.len :0];
            },
            .ft => {
                const dir = self.cfg.data_dir orelse return null;
                const s = std.fmt.bufPrint(buf[0 .. buf.len - 1], "{s}.lock", .{dir}) catch return null;
                buf[s.len] = 0;
                return buf[0..s.len :0];
            },
        }
    }

    fn isNodeLockHeld(self: *const SuperNode) bool {
        var buf: [512]u8 = undefined;
        const lock_path = self.nodeLockPath(&buf) orelse return false;
        return sys.isFileFlocked(lock_path);
    }

    /// Sweep stale per-node iceoryx2 IPC tempdirs & macOS `.shm_state` entries once no owner holds the node flock.
    fn cleanupNodeIpcDirs(self: *SuperNode) void {
        if (self.isNodeLockHeld()) return;

        var pfx_buf: [32]u8 = undefined;
        const tag: []const u8 = switch (self.cfg.kind) {
            .xt => "mxt-demo-",
            .ft => "mft-demo-",
        };
        const pfx = std.fmt.bufPrint(&pfx_buf, "{s}{s}-", .{ tag, self.cfg.id }) catch return;
        if (std.Io.Dir.openDirAbsolute(self.io, "/tmp", .{ .iterate = true })) |opened_tmp| {
            var tmp = opened_tmp;
            defer tmp.close(self.io);

            var batch: sys.DirNameBatch = .{};
            for (0..32) |_| {
                batch.reset();
                var it = tmp.iterate();
                while (it.next(self.io) catch null) |entry| {
                    if (!std.mem.startsWith(u8, entry.name, pfx)) continue;
                    if (!batch.push(entry.name)) {
                        if (batch.truncated) break;
                    }
                }
                if (batch.count == 0) break;

                var deleted_in_pass: usize = 0;
                for (0..batch.count) |idx| {
                    if (tmp.deleteTree(self.io, batch.slice(idx))) |_| {
                        deleted_in_pass += 1;
                    } else |_| {}
                }
                if (deleted_in_pass == 0) break;
            }
        } else |_| {}

        var shm_pfx_buf: [32]u8 = undefined;
        const shm_tag: []const u8 = switch (self.cfg.kind) {
            .xt => "mxtd",
            .ft => "mftd",
        };
        const shm_pfx = std.fmt.bufPrint(&shm_pfx_buf, "{s}{s}_", .{ shm_tag, self.cfg.id }) catch return;
        sys.cleanupShmPrefix(self.io, shm_pfx);
    }

    fn clearPeripheralQueues(self: *SuperNode) void {
        self.latest_imu_len = 0;
        self.latest_imu_ms = 0;
        for (self.rf_cmd_queue.items) |s| self.alloc.free(s);
        self.rf_cmd_queue.clearRetainingCapacity();
        for (self.ft_cmd_queue.items) |s| self.alloc.free(s);
        self.ft_cmd_queue.clearRetainingCapacity();
    }

    fn resetChildTicks(self: *SuperNode) void {
        self.rx_seen_this_tick = false;
        self.rx_silent_ticks = 0;
        self.gate_closed_ticks = 0;
        self.gate_open_ticks = 0;
        self.eof_grace_ticks = 0;
        self.kill_wait_ticks = 0;
        self.pgroup_drain_ticks = 0;
        self.last_kill_sig_ms = 0;
        self.last_kill_timeout_alert_ms = 0;
    }

    fn closeChildLifeline(self: *SuperNode) void {
        if (self.child_lifeline_wr) |fd| {
            sys.closeFd(fd);
            self.child_lifeline_wr = null;
        }
    }

    fn spawnChild(self: *SuperNode) !void {
        if (self.child_state != .idle or self.child_pid != null) return;
        if (self.isNodeLockHeld()) return error.NodeLockHeld;
        self.cleanupNodeIpcDirs();

        var lp = try sys.LifelinePipe.open();
        errdefer lp.close();

        var sp = try sys.SocketPair.open();
        errdefer sp.close();

        var super_fd_buf: [16]u8 = undefined;
        const super_fd_str = try std.fmt.bufPrint(&super_fd_buf, "{d}", .{sp.child});
        var parent_fd_buf: [16]u8 = undefined;
        const parent_fd_str = try std.fmt.bufPrint(&parent_fd_buf, "{d}", .{lp.rd});

        var argv: std.ArrayList([]const u8) = .empty;
        defer argv.deinit(self.alloc);

        try argv.append(self.alloc, self.cfg.child_bin);
        try argv.append(self.alloc, "--id");
        try argv.append(self.alloc, self.cfg.id);
        try argv.append(self.alloc, "--super-fd");
        try argv.append(self.alloc, super_fd_str);
        try argv.append(self.alloc, "--parent-fd");
        try argv.append(self.alloc, parent_fd_str);

        switch (self.cfg.kind) {
            .xt => {
                if (self.cfg.wasm_path) |w| {
                    try argv.append(self.alloc, "--wasm");
                    try argv.append(self.alloc, w);
                }
            },
            .ft => {
                if (self.cfg.data_dir) |d| {
                    try argv.append(self.alloc, "--data-dir");
                    try argv.append(self.alloc, d);
                }
            },
        }

        const child = try std.process.spawn(self.io, .{
            .argv = argv.items,
            .environ_map = self.environ_map,
            .stdin = .ignore,
            .stdout = .inherit,
            .stderr = .inherit,
            .pgid = 0,
            .inherit_files = &.{
                .{ .handle = sp.child, .flags = .{ .nonblocking = true } },
                .{ .handle = lp.rd, .flags = .{ .nonblocking = true } },
            },
        });
        sys.closeFd(sp.child);
        sp.child = -1;
        sys.closeFd(lp.rd);
        lp.rd = -1;
        const pid = child.id orelse return error.SpawnNoPid;

        const now = sys.nowMs();
        self.closeChildLifeline();
        self.child_lifeline_wr = lp.wr;
        lp.wr = -1;
        self.child_fd = sp.parent;
        sp.parent = -1;
        self.child_state = .running;
        self.child_pid = pid;
        self.draining_pgid = 0;
        self.child_eof_reason = "";
        self.gate_open = false;
        self.lock_wait_since_ms = 0;
        self.last_lock_warn_ms = 0;
        self.resetChildTicks();
        self.last_fast_tick_ms = now;
        self.last_slow_tick_ms = now;
        self.sendDirectorHeartbeat(now);
    }

    fn sendDirectorHeartbeat(self: *SuperNode, now: u64) void {
        const dest = self.cfg.director_addr orelse return;
        self.last_hb_sent_ms = now;
        var buf: [256]u8 = undefined;
        const super_pid: sys.pid_t = c.getpid();
        const child_pid: sys.pid_t = self.child_pid orelse 0;
        const msg = std.fmt.bufPrint(
            &buf,
            "{{\"type\":\"super_hb\",\"kind\":\"{s}\",\"id\":\"{s}\",\"super_pid\":{d},\"child_pid\":{d},\"gate_open\":{s}}}",
            .{ self.tagPrefix(), self.cfg.id, super_pid, child_pid, if (self.gate_open) "true" else "false" },
        ) catch return;
        sys.udpSendTo(self.bridge_udp_fd, msg, dest);
    }

    fn nextCrashDelayMsWithReset(self: *SuperNode, base_ms: u64, allow_healthy_reset: bool) u64 {
        if (allow_healthy_reset and self.gate_open_ticks >= HEALTHY_GATE_RESET_TICKS) {
            self.crash_streak = 0;
        }
        const shift: u6 = @intCast(@min(self.crash_streak, 6));
        const delay = @min(base_ms << shift, 5_000);
        self.crash_streak = @min(self.crash_streak + 1, 8);
        return delay;
    }

    fn nextCrashDelayMs(self: *SuperNode, base_ms: u64) u64 {
        return self.nextCrashDelayMsWithReset(base_ms, true);
    }

    fn beginFinishDeadChild(self: *SuperNode, pid: sys.pid_t, was_killing: bool, now: u64) ?sys.ReapStatus {
        // Atomically deliver uncatchable SIGKILL to every remaining process in the child's
        // process group *before* reaping `pid`, while `pid` cannot be recycled by the OS.
        if (pid > 0) posix.kill(-pid, .KILL) catch {};
        const st = sys.reapNonBlockStatus(pid) orelse {
            if (self.child_state != .killing) {
                self.child_state = .killing;
                self.kill_wait_ticks = 0;
                self.last_slow_tick_ms = now;
                self.last_kill_sig_ms = now;
                self.last_kill_timeout_alert_ms = 0;
            }
            return null;
        };
        const is_crash_loop = switch (st) {
            .exited => |code| code == 72,
            else => false,
        };
        const next_delay: ?u64 = if (self.node_enabled and self.next_spawn_ms <= now)
            (if (was_killing) 75 else if (is_crash_loop) self.nextCrashDelayMsWithReset(1_000, false) else self.nextCrashDelayMs(75))
        else
            null;
        self.child_pid = null;
        self.gate_open = false;
        self.child_eof_reason = "";
        self.resetChildTicks();
        if (!was_killing) {
            if (self.child_fd) |fd| _ = self.drainChildOutOnly(fd);
        }
        self.dropChildSocket();
        self.closeChildLifeline();
        self.clearPeripheralQueues();
        // Once `pid` is reaped, never re-send kill(-draining_pgid, .KILL) (avoids PID reuse hazard):
        // every worker already received SIGKILL before reap; only wait for this child's pgroup to drain
        // (external flock contention is handled cleanly in `.idle` with `child_lock_busy` diagnostics).
        if (pid > 0 and sys.processGroupAlive(pid)) {
            self.draining_pgid = pid;
            self.child_state = .draining_pgroup;
            self.pgroup_drain_ticks = 0;
            self.last_slow_tick_ms = now;
        } else {
            self.draining_pgid = 0;
            self.child_state = .idle;
            self.cleanupNodeIpcDirs();
        }
        if (!was_killing and self.node_enabled) {
            self.reportUnexpectedChildExit(pid, st);
        }
        if (next_delay) |delay| {
            self.next_spawn_ms = now + delay;
        }
        self.sendDirectorHeartbeat(now);
        return st;
    }

    fn faultDest(self: *const SuperNode) sys.SockAddrV4 {
        return if (self.cfg.kind == .xt)
            (self.cfg.director_addr orelse self.cfg.out_addr)
        else
            self.cfg.out_addr;
    }

    fn outSendDest(self: *const SuperNode, payload: []const u8) sys.SockAddrV4 {
        if (self.cfg.kind == .xt and std.mem.indexOf(u8, payload, "\"type\":\"fault\"") != null) {
            return self.faultDest();
        }
        return self.cfg.out_addr;
    }

    fn writeJsonEscapedBounded(w: *std.Io.Writer, s: []const u8, reserve_tail: usize) void {
        const max_end = w.buffer.len -| reserve_tail;
        for (s) |ch| {
            const needed: usize = switch (ch) {
                '"', '\\', '\n', '\r', '\t' => 2,
                else => if (ch < 0x20) 6 else 1,
            };
            if (w.end + needed > max_end) break;
            switch (ch) {
                '"' => w.writeAll("\\\"") catch break,
                '\\' => w.writeAll("\\\\") catch break,
                '\n' => w.writeAll("\\n") catch break,
                '\r' => w.writeAll("\\r") catch break,
                '\t' => w.writeAll("\\t") catch break,
                else => if (ch < 0x20) {
                    w.print("\\u{x:0>4}", .{ch}) catch break;
                } else {
                    w.writeByte(ch) catch break;
                },
            }
        }
    }

    fn formatFaultJson(buf: []u8, from: []const u8, kind: []const u8, detail: []const u8) ?[]const u8 {
        var w: std.Io.Writer = .fixed(buf);
        w.writeAll("{\"type\":\"fault\",\"from\":\"") catch return null;
        writeJsonEscapedBounded(&w, from, 32);
        w.writeAll("\",\"kind\":\"") catch return null;
        writeJsonEscapedBounded(&w, kind, 16);
        w.writeAll("\",\"detail\":\"") catch return null;
        writeJsonEscapedBounded(&w, detail, 2);
        w.writeAll("\"}") catch return null;
        return w.buffered();
    }

    fn sendFault(self: *SuperNode, kind: []const u8, detail: []const u8) void {
        var buf: [512]u8 = undefined;
        const msg = formatFaultJson(&buf, self.cfg.id, kind, detail) orelse return;
        sys.udpSendTo(self.bridge_udp_fd, msg, self.faultDest());
    }

    fn sendWatchdogFault(self: *SuperNode, detail: []const u8) void {
        self.sendFault("child_watchdog_kill", detail);
    }

    fn decodeChildExitReason(status: ?sys.ReapStatus) ?[]const u8 {
        const st = status orelse return null;
        return switch (st) {
            .exited => |code| switch (code) {
                70 => "poll_timeout",
                71 => "health_timeout",
                72 => "crash_loop",
                73 => "close_timeout",
                74 => "link_io_error",
                else => null,
            },
            else => null,
        };
    }

    fn formatChildExitDetail(buf: *[128]u8, pid: sys.pid_t, status: ?sys.ReapStatus) []const u8 {
        var st_buf: [32]u8 = undefined;
        const st_str = if (status) |st| sys.formatReapStatus(st, &st_buf) else "unknown";
        if (decodeChildExitReason(status)) |reason| {
            return std.fmt.bufPrint(buf, "pid={d} {s} ({s})", .{ pid, st_str, reason }) catch st_str;
        }
        return std.fmt.bufPrint(buf, "pid={d} {s}", .{ pid, st_str }) catch st_str;
    }

    fn reportUnexpectedChildExit(self: *SuperNode, pid: sys.pid_t, status: ?sys.ReapStatus) void {
        var msg_buf: [128]u8 = undefined;
        const detail = formatChildExitDetail(&msg_buf, pid, status);
        std.debug.print("[super-{s}-{s}] child exited unexpectedly ({s}) — respawning\n", .{
            self.tagPrefix(), self.cfg.id, detail,
        });
        self.sendFault("child_unexpected_exit", detail);
    }

    fn resetPeerLinksAndFaultTimers(self: *SuperNode) void {
        self.cut_all_until_ms = 0;
        self.drop_pct = 0;
        self.drop_until_ms = 0;
        self.corrupt_out_crc_until_ms = 0;
        self.rogue_out_until_ms = 0;

        for (self.peers.items) |*p| {
            p.cut_until_ms = 0;
            switch (p.kind) {
                .tcp => {
                    p.close(self.alloc);
                    p.next_retry_ms = 0;
                },
                .uart => {
                    p.buf.clear();
                    p.buf.maybeShrink(self.alloc);
                },
            }
        }
        for (self.inbounds.items) |*inb| {
            sys.closeFd(inb.fd);
            inb.buf.deinit(self.alloc);
        }
        self.inbounds.clearRetainingCapacity();
        self.inbounds_gen +%= 1;
    }

    /// Sudden power-pull simulation (SIGKILL child process group immediately, non-blocking reap).
    fn beginKillChild(self: *SuperNode, restart_ms: ?u64, now: u64) void {
        self.dropChildSocket();
        self.closeChildLifeline();
        self.clearPeripheralQueues();
        self.resetPeerLinksAndFaultTimers();
        self.gate_open = false;
        self.gate_open_ticks = 0;
        self.gate_closed_ticks = 0;
        self.eof_grace_ticks = 0;
        self.child_eof_reason = "";

        if (restart_ms) |delay| {
            self.node_enabled = true;
            self.next_spawn_ms = now + delay;
        } else {
            self.node_enabled = false;
        }

        if (self.child_pid) |pid| {
            // `pid` is unreaped so `-pid` is guaranteed to belong to our child's process group.
            if (pid > 0) posix.kill(-pid, .KILL) catch {};
            sys.killPid(pid, .KILL);
            if (sys.childExitedPeek(pid)) {
                _ = self.beginFinishDeadChild(pid, true, now);
            } else if (self.child_state != .killing) {
                self.child_state = .killing;
                self.kill_wait_ticks = 0;
                self.last_slow_tick_ms = now;
                self.last_kill_sig_ms = now;
                self.last_kill_timeout_alert_ms = 0;
            }
        } else if (self.child_state == .draining_pgroup) {
            // Already reaped & SIGKILLed pre-reap; keep draining cleanly without signaling recycled PGIDs.
        } else {
            self.child_state = .idle;
        }
    }

    /// Side-effect-free shutdown drain: reads pending SuperLink frames and forwards only
    /// `TAG_OUT_SEND` (e.g. final shutdown faults) to `out_addr` without replying or touching peers.
    /// Returns false once the socket hits EOF/error/corrupt framing.
    fn drainChildOutOnly(self: *SuperNode, fd: sys.fd_t) bool {
        var passes: usize = 0;
        while (passes < 4) : (passes += 1) {
            const prev_rx = self.child_buf.rxLen();
            const read_st = self.child_buf.readFromFd(self.alloc, fd);
            if (read_st == .err) return false;
            const got_bytes = self.child_buf.rxLen() > prev_rx;
            while (true) {
                const got = self.child_buf.popLenFrame(self.alloc, &self.frame_scratch) catch return false;
                if (!got) break;
                const raw = self.frame_scratch.items;
                if (raw.len > 1 and raw[0] == wire.TAG_OUT_SEND) {
                    sys.udpSendTo(self.bridge_udp_fd, raw[1..], self.outSendDest(raw[1..]));
                }
            }
            if (read_st != .ok) return false;
            if (!got_bytes) return true;
        }
        return true;
    }

    fn stopChildGraceful(self: *SuperNode) void {
        var fully_cleared = true;
        if (self.child_pid) |pid| {
            if (self.child_state == .running or self.child_state == .eof_grace) {
                sys.killPid(pid, .TERM);
                const deadline = sys.nowMs() + CHILD_SIGTERM_WAIT_MS;
                while (sys.nowMs() < deadline) {
                    if (self.child_fd) |fd| {
                        const rem_ms = deadline -| sys.nowMs();
                        const wait_ms: i32 = @intCast(@min(rem_ms, 20));
                        var pfd: [1]posix.pollfd = .{.{ .fd = fd, .events = posix.POLL.IN, .revents = 0 }};
                        const ready = posix.poll(&pfd, wait_ms) catch 0;
                        if (ready > 0 or (pfd[0].revents & (posix.POLL.IN | posix.POLL.HUP | posix.POLL.ERR | posix.POLL.NVAL)) != 0) {
                            if (!self.drainChildOutOnly(fd)) {
                                self.dropChildSocket();
                            }
                        }
                    } else {
                        sys.sleepMs(20);
                    }
                    if (sys.childExitedPeek(pid)) break;
                }
                if (self.child_fd) |fd| {
                    _ = self.drainChildOutOnly(fd);
                }
            }
            // Close this child's lifeline write end before escalating to SIGKILL/reap so
            // any straggling workers also hit independent lifeline EOF self-fencing.
            self.closeChildLifeline();
            // Kill any straggling workers in the child's process group BEFORE reaping `pid`
            // so `pid` (still running or an unreaped zombie) cannot be reused by the OS.
            if (pid > 0) {
                posix.kill(-pid, .KILL) catch {};
            }
            if (!sys.childExitedPeek(pid)) {
                sys.killPid(pid, .KILL);
            }
            const reaped = sys.reapNonBlock(pid) or sys.reapBlockingBounded(pid, 300);
            const pgroup_gone = if (pid > 0) sys.waitProcessGroupGone(pid, 300) else true;
            fully_cleared = reaped and pgroup_gone;
        } else if (self.child_state == .draining_pgroup and self.draining_pgid > 0) {
            // Never re-kill `-draining_pgid` post-reap; wait passively for already-killed pgroup to exit.
            fully_cleared = sys.waitProcessGroupGone(self.draining_pgid, 300);
        }
        self.child_pid = null;
        self.draining_pgid = 0;
        self.child_state = .idle;
        self.child_eof_reason = "";
        self.gate_open = false;
        self.resetChildTicks();
        self.dropChildSocket();
        self.closeChildLifeline();
        if (fully_cleared and !self.isNodeLockHeld()) {
            self.cleanupNodeIpcDirs();
        }
    }

    fn dropChildSocket(self: *SuperNode) void {
        if (self.child_fd) |fd| sys.closeFd(fd);
        self.child_fd = null;
        self.child_buf.clear();
        self.child_buf.maybeShrink(self.alloc);
    }

    fn drainChildRx(self: *SuperNode, fd: sys.fd_t, now: u64, allow_reply: bool) wire.StreamBuf.ReadStatus {
        const read_st = self.child_buf.readFromFd(self.alloc, fd);
        if (read_st == .err) {
            self.abortChildLink("read_err", now);
            return .err;
        }
        var can_reply = allow_reply and read_st == .ok;
        var write_err_reason: ?[]const u8 = null;
        while (self.child_fd != null) {
            const got = self.child_buf.popLenFrame(self.alloc, &self.frame_scratch) catch |err| {
                self.abortChildLink(@errorName(err), now);
                return .err;
            };
            if (!got) break;
            if (self.handleChildFrame(self.frame_scratch.items, now, can_reply)) |reason| {
                // Disable further replies and finish draining all queued frames non-recursively.
                can_reply = false;
                if (write_err_reason == null) write_err_reason = reason;
            }
        }
        if (write_err_reason) |reason| {
            if (self.child_fd) |cur_fd| {
                const tail_st = self.child_buf.readFromFd(self.alloc, cur_fd);
                if (tail_st == .err) {
                    self.abortChildLink("read_err", now);
                    return .err;
                }
                while (self.child_fd != null) {
                    const got = self.child_buf.popLenFrame(self.alloc, &self.frame_scratch) catch |err| {
                        self.abortChildLink(@errorName(err), now);
                        return .err;
                    };
                    if (!got) break;
                    _ = self.handleChildFrame(self.frame_scratch.items, now, false);
                }
                if (self.child_fd != null) {
                    self.handleChildEof(reason, now);
                }
            }
            return .eof;
        }
        return read_st;
    }

    fn handleChildWriteErr(self: *SuperNode, reason: []const u8, now: u64) void {
        if (self.child_fd) |fd| {
            if (self.drainChildRx(fd, now, false) == .err) return;
        }
        if (self.child_fd != null) {
            self.handleChildEof(reason, now);
        }
    }

    fn handleChildEof(self: *SuperNode, reason: []const u8, now: u64) void {
        self.dropChildSocket();
        if (self.child_pid) |pid| {
            if (sys.childExitedPeek(pid)) {
                const was_killing = (self.child_state == .killing);
                _ = self.beginFinishDeadChild(pid, was_killing, now);
                return;
            }
            if (self.node_enabled and self.child_state == .running) {
                self.child_state = .eof_grace;
                self.eof_grace_ticks = 0;
                self.last_fast_tick_ms = now;
                self.child_eof_reason = reason;
            }
        }
    }

    /// Log an unexpected SuperLink error and restart the child cleanly so a node can
    /// never sit wedged with a severed local socket.
    fn abortChildLink(self: *SuperNode, reason: []const u8, now: u64) void {
        self.dropChildSocket();
        if (self.child_pid) |pid| {
            if (sys.childExitedPeek(pid)) {
                const was_killing = (self.child_state == .killing);
                _ = self.beginFinishDeadChild(pid, was_killing, now);
                return;
            }
            if (self.node_enabled and self.child_state != .killing) {
                std.debug.print("[super-{s}-{s}] SuperLink dropped ({s}) — restarting node\n", .{
                    self.tagPrefix(), self.cfg.id, reason,
                });
                self.sendWatchdogFault(reason);
                const delay = self.nextCrashDelayMs(100);
                self.beginKillChild(delay, now);
            }
        }
    }

    fn isLinkBlocked(self: *SuperNode, peer_id: ?[]const u8, now: u64) bool {
        if (now < self.cut_all_until_ms) return true;
        if (peer_id) |pid| {
            for (self.peers.items) |*p| {
                if (std.mem.eql(u8, p.id, pid) and now < p.cut_until_ms) return true;
            }
        }
        if (self.drop_pct > 0 and now < self.drop_until_ms) {
            const roll = self.prng.random().uintLessThan(u8, 100);
            if (roll < self.drop_pct) return true;
        }
        return false;
    }

    fn deliverToChild(self: *SuperNode, frame: []const u8) void {
        const fd = self.child_fd orelse return;
        if (self.child_buf.txLen() > wire.MAX_FRAME_BYTES * 2) {
            self.abortChildLink("tx_overflow", sys.nowMs());
            return;
        }
        self.child_buf.pushSuperFrame(self.alloc, wire.TAG_PEER_RECV, frame) catch {
            self.abortChildLink("peer_encode_err", sys.nowMs());
            return;
        };
        if (!self.child_buf.flushToFd(fd)) {
            self.handleChildWriteErr("peer_write_err", sys.nowMs());
            return;
        }
        self.child_buf.maybeShrink(self.alloc);
    }

    fn sendFaultInject(self: *SuperNode, raw_json: []const u8, now: u64) void {
        if (self.child_state != .running) return;
        const fd = self.child_fd orelse return;
        if (self.child_buf.txLen() > wire.MAX_FRAME_BYTES * 2) {
            self.abortChildLink("tx_overflow", now);
            return;
        }
        self.child_buf.pushSuperFrame(self.alloc, wire.TAG_FAULT_INJECT, raw_json) catch {
            self.abortChildLink("fault_encode_err", now);
            return;
        };
        if (!self.child_buf.flushToFd(fd)) {
            self.handleChildWriteErr("fault_write_err", now);
            return;
        }
        self.child_buf.maybeShrink(self.alloc);
    }

    fn canQueuePeerBytes(cur_tx: usize, next_frame_bytes: usize, tx_cap: usize) bool {
        // Always allow a single valid frame into an empty buffer; otherwise enforce strict byte cap.
        return cur_tx == 0 or (cur_tx +| next_frame_bytes) <= tx_cap;
    }

    fn sendToPeer(self: *SuperNode, to_id: []const u8, frame: []const u8, now: u64) void {
        if (self.isLinkBlocked(to_id, now)) return;

        for (self.peers.items) |*p| {
            if (!std.mem.eql(u8, p.id, to_id)) continue;
            switch (p.kind) {
                .tcp => {
                    if (p.fd == null) {
                        self.tryStartPeerConnect(p, now);
                    }
                    // TCP peer wire frame carries [from_len: u8][from_id][cluster_frame]
                    // so the receiving super-node can enforce symmetric per-peer cut_link.
                    const wire_payload_len = 1 + self.cfg.id.len + frame.len;
                    if (wire_payload_len > wire.MAX_FRAME_BYTES) return;
                    const wire_frame_len = 4 + wire_payload_len;
                    const cur_tx = p.buf.txLen();
                    if (p.fd != null and canQueuePeerBytes(cur_tx, wire_frame_len, self.tcpPeerTxCapBytes())) {
                        self.reply_scratch.clearRetainingCapacity();
                        defer {
                            if (self.reply_scratch.capacity > wire.StreamBuf.SHRINK_THRESHOLD_BYTES) {
                                self.reply_scratch.shrinkAndFree(self.alloc, 0);
                            } else {
                                self.reply_scratch.clearRetainingCapacity();
                            }
                        }
                        self.reply_scratch.append(self.alloc, @intCast(self.cfg.id.len)) catch return;
                        self.reply_scratch.appendSlice(self.alloc, self.cfg.id) catch return;
                        self.reply_scratch.appendSlice(self.alloc, frame) catch return;
                        const was_empty = cur_tx == 0;
                        p.buf.pushLenFrame(self.alloc, self.reply_scratch.items) catch return;
                        if (was_empty and p.buf.txLen() > 0) {
                            p.last_tx_progress_ms = now;
                        }
                        if (!p.connecting) {
                            const before = p.buf.txLen();
                            if (!p.buf.flushToFd(p.fd.?)) {
                                p.closeOnError(self.alloc, now);
                            } else {
                                const rem = p.buf.txLen();
                                if (rem == 0) {
                                    p.last_tx_progress_ms = 0;
                                } else if (rem < before) {
                                    p.last_tx_progress_ms = now;
                                }
                                p.buf.maybeShrink(self.alloc);
                            }
                        }
                    }
                },
                .uart => {
                    if (p.fd) |fd| {
                        if (frame.len > wire.MAX_UART_FRAME_BYTES) return;
                        const est_cobs_len = frame.len + (frame.len / 254) + 3;
                        const cur_tx = p.buf.txLen();
                        if (canQueuePeerBytes(cur_tx, est_cobs_len, wire.MAX_UART_FRAME_BYTES * 2)) {
                            const was_empty = cur_tx == 0;
                            p.buf.pushUartFrame(self.alloc, frame) catch return;
                            if (was_empty and p.buf.txLen() > 0) {
                                p.last_tx_progress_ms = now;
                            }
                            const before = p.buf.txLen();
                            if (!p.buf.flushToFd(fd)) {
                                p.closeOnError(self.alloc, now);
                            } else {
                                const rem = p.buf.txLen();
                                if (rem == 0) {
                                    p.last_tx_progress_ms = 0;
                                    p.uart_fail_streak = 0;
                                } else if (rem < before) {
                                    p.last_tx_progress_ms = now;
                                    p.uart_fail_streak = 0;
                                }
                                p.buf.maybeShrink(self.alloc);
                            }
                        }
                    }
                },
            }
            return;
        }
    }

    fn nextUartRetryDelayMs(streak: *u8) u64 {
        const delay: u64 = switch (streak.*) {
            0 => 50,
            1 => 250,
            else => 1_000,
        };
        if (streak.* < 2) streak.* += 1;
        return delay;
    }

    fn tryStartPeerConnect(self: *SuperNode, p: *PeerLink, now: u64) void {
        if (p.fd != null or now < p.next_retry_ms) return;
        switch (p.kind) {
            .tcp => |addr| {
                p.next_retry_ms = now + 50;
                if (sys.tcpConnectNonBlock(addr)) |res| {
                    p.fd = res.fd;
                    p.connecting = !res.connected;
                    p.connect_start_ms = if (p.connecting) now else 0;
                }
            },
            .uart => |u| {
                if (sys.uartOpen(u.path, u.baud)) |fd| {
                    p.fd = fd;
                    p.connecting = false;
                    p.next_retry_ms = now + 50;
                    p.uart_fail_streak = 0;
                    p.last_uart_err_alert_ms = 0;
                } else |err| {
                    p.fd = null;
                    p.connecting = false;
                    p.next_retry_ms = now + nextUartRetryDelayMs(&p.uart_fail_streak);
                    if (p.uart_fail_streak >= 2 and (p.last_uart_err_alert_ms == 0 or (now -| p.last_uart_err_alert_ms) >= UART_ERR_ALERT_INTERVAL_MS)) {
                        p.last_uart_err_alert_ms = now;
                        std.debug.print("[super-{s}-{s}] UART open failed for peer {s} ({s}): {s}\n", .{
                            self.tagPrefix(), self.cfg.id, p.id, u.path, @errorName(err),
                        });
                        var detail_buf: [160]u8 = undefined;
                        const detail = std.fmt.bufPrint(&detail_buf, "peer={s} dev={s} err={s}", .{
                            p.id, u.path, @errorName(err),
                        }) catch "uart open failed";
                        self.sendFault("uart_open_failed", detail);
                    }
                }
            },
        }
    }

    fn formatPathZ(path_buf: *[512]u8, base: []const u8, suffix: []const u8) ?[*:0]const u8 {
        const s = std.fmt.bufPrint(path_buf[0 .. path_buf.len - 1], "{s}{s}", .{ base, suffix }) catch return null;
        path_buf[s.len] = 0;
        return @ptrCast(path_buf.ptr);
    }

    fn unlinkZ(path_buf: *[512]u8, base: []const u8, suffix: []const u8) void {
        const p = formatPathZ(path_buf, base, suffix) orelse return;
        _ = c.unlink(p);
    }

    /// Execute any queued SQLite storage fault once the child Ft node is completely dead, reaped, and unlocked.
    fn applyPendingDiskFault(self: *SuperNode) void {
        const fault = self.pending_disk_fault;
        if (fault == .none) return;
        if (self.isNodeLockHeld()) return;
        self.pending_disk_fault = .none;

        const base = self.cfg.data_dir orelse return;
        var path_buf: [512]u8 = undefined;

        switch (fault) {
            .none => {},
            .wipe => {
                const db_suffixes = [_][]const u8{
                    "1a", "1a-wal", "1a-shm", "1a-journal",
                    "1b", "1b-wal", "1b-shm", "1b-journal",
                    "1c", "1c-wal", "1c-shm", "1c-journal",
                    "2",  "2-wal",  "2-shm",  "2-journal",
                    "2.incomplete", ".repair", ".repair.tmp",
                };
                for (db_suffixes) |sfx| {
                    unlinkZ(&path_buf, base, sfx);
                }
                std.debug.print("[super-ft-{s}] SQLITE DISK GONE: wiped all DB files at {s}*\n", .{ self.cfg.id, base });
            },
            .damage => {
                // Remove WAL/SHM so SQLite reads the corrupted main DB2 file directly on startup.
                unlinkZ(&path_buf, base, "2-wal");
                unlinkZ(&path_buf, base, "2-shm");
                const db2 = formatPathZ(&path_buf, base, "2") orelse return;
                const fd = c.open(db2, .{ .ACCMODE = .RDWR, .CLOEXEC = true }, @as(c.mode_t, 0));
                if (fd < 0) return;
                defer _ = c.close(fd);
                var hdr: [64]u8 = undefined;
                if (c.pread(fd, &hdr, hdr.len, 0) == hdr.len) {
                    for (&hdr) |*b| b.* ^= 0xFF;
                    _ = c.pwrite(fd, &hdr, hdr.len, 0);
                }
                std.debug.print("[super-ft-{s}] SQLITE DISK DAMAGE: corrupted DB2 header at {s}2\n", .{ self.cfg.id, base });
            },
        }
    }

    fn forwardOutSend(self: *SuperNode, payload: []const u8, now: u64) void {
        const dest = self.outSendDest(payload);
        const want_crc_bad = now < self.corrupt_out_crc_until_ms;
        const want_rogue = now < self.rogue_out_until_ms;
        if (!want_crc_bad and !want_rogue) {
            sys.udpSendTo(self.bridge_udp_fd, payload, dest);
            return;
        }
        if (std.mem.indexOf(u8, payload, "\"type\":\"control\"") == null) {
            sys.udpSendTo(self.bridge_udp_fd, payload, dest);
            return;
        }

        const Out = struct {
            roll: f32 = 0,
            pitch: f32 = 0,
            yaw: f32 = 0,
            throttle: f32 = 0.6,
            mode: u32 = 0,
            phase: u32 = 0,
            abort_reason: u32 = 0,
            mission_seq: u64 = 0,
            crc32: u32 = 0,
        };
        const Ctrl = struct {
            type: []const u8,
            from: []const u8 = "",
            run: []const u8 = "",
            seq: i64 = 0,
            latency_us: u64 = 0,
            sample_count: u32 = 0,
            output: ?Out = null,
        };
        defer self.resetJsonArena();
        const m = std.json.parseFromSliceLeaky(Ctrl, self.jsonAlloc(), payload, .{ .ignore_unknown_fields = true }) catch {
            sys.udpSendTo(self.bridge_udp_fd, payload, self.cfg.out_addr);
            return;
        };
        var out = m.output orelse {
            sys.udpSendTo(self.bridge_udp_fd, payload, self.cfg.out_addr);
            return;
        };

        if (want_rogue) {
            // Rewrite to a rogue hard-left deflection with a VALID recomputed CRC32 so voter.zig catches disagreement.
            out.roll = -1.0;
            out.pitch = -0.8;
            const cmd = voter_mod.ActuatorCmd{
                .roll = out.roll,
                .pitch = out.pitch,
                .yaw = out.yaw,
                .throttle = out.throttle,
                .mode = out.mode,
                .phase = out.phase,
                .mission_seq = out.mission_seq,
            };
            out.crc32 = cmd.computeCrc32();
        } else if (want_crc_bad) {
            out.crc32 ^= 0x0000_0001;
        }

        var buf: [1024]u8 = undefined;
        const mutated = std.fmt.bufPrint(
            &buf,
            "{{\"type\":\"control\",\"from\":\"{s}\",\"run\":\"{s}\",\"seq\":{d},\"latency_us\":{d},\"sample_count\":{d}," ++
                "\"output\":{{\"roll\":{d},\"pitch\":{d},\"yaw\":{d},\"throttle\":{d},\"mode\":{d},\"phase\":{d},\"abort_reason\":{d},\"mission_seq\":{d},\"crc32\":{d}}}}}",
            .{
                m.from,
                m.run,
                m.seq,
                m.latency_us,
                m.sample_count,
                out.roll,
                out.pitch,
                out.yaw,
                out.throttle,
                out.mode,
                out.phase,
                out.abort_reason,
                out.mission_seq,
                out.crc32,
            },
        ) catch {
            sys.udpSendTo(self.bridge_udp_fd, payload, self.cfg.out_addr);
            return;
        };
        sys.udpSendTo(self.bridge_udp_fd, mutated, self.cfg.out_addr);
    }

    /// Processes one child SuperLink frame. Returns a non-null write-error reason if flushing a
    /// reply failed so `drainChildRx` can finish draining non-recursively and enter `eof_grace`.
    fn handleChildFrame(self: *SuperNode, raw: []const u8, now: u64, allow_reply: bool) ?[]const u8 {
        if (raw.len == 0) return null;
        self.rx_seen_this_tick = true;
        self.rx_silent_ticks = 0;
        const tag = raw[0];
        const payload = raw[1..];

        switch (tag) {
            wire.TAG_PEER_SEND => {
                if (payload.len < 1) return null;
                const to_len: usize = payload[0];
                if (payload.len < 1 + to_len) return null;
                const to_id = payload[1 .. 1 + to_len];
                const cluster_frame = payload[1 + to_len ..];
                self.sendToPeer(to_id, cluster_frame, now);
            },
            wire.TAG_POLL_REQ => {
                self.gate_open = true;
                self.gate_closed_ticks = 0;
                if (allow_reply) {
                    return self.handlePollReq(now);
                }
            },
            wire.TAG_OUT_SEND => {
                // Forward NodeToSim / FtToSim JSON over UDP to --out-addr (applying any active output fault).
                self.forwardOutSend(payload, now);
            },
            wire.TAG_PING => {
                if (payload.len >= 1 and payload[0] != 0) {
                    self.gate_open = true;
                    self.gate_closed_ticks = 0;
                } else {
                    self.gate_open = false;
                    self.gate_open_ticks = 0;
                }
                if (allow_reply) {
                    if (self.child_fd) |fd| {
                        if (self.child_buf.txLen() > wire.MAX_FRAME_BYTES * 2) {
                            self.abortChildLink("tx_overflow", now);
                            return null;
                        }
                        self.child_buf.pushSuperFrame(self.alloc, wire.TAG_PONG, &.{}) catch {
                            self.abortChildLink("pong_encode_err", now);
                            return null;
                        };
                        if (!self.child_buf.flushToFd(fd)) {
                            return "pong_write_err";
                        }
                        self.child_buf.maybeShrink(self.alloc);
                    }
                }
            },
            else => {},
        }
        return null;
    }

    fn handlePollReq(self: *SuperNode, now: u64) ?[]const u8 {
        const fd = self.child_fd orelse return null;
        if (self.child_buf.txLen() > wire.MAX_FRAME_BYTES * 2) {
            self.abortChildLink("tx_overflow", now);
            return null;
        }
        self.reply_scratch.clearRetainingCapacity();
        defer {
            if (self.reply_scratch.capacity > wire.StreamBuf.SHRINK_THRESHOLD_BYTES) {
                self.reply_scratch.shrinkAndFree(self.alloc, 0);
            } else {
                self.reply_scratch.clearRetainingCapacity();
            }
        }

        const build_ok: bool = blk: {
            switch (self.cfg.kind) {
                .xt => {
                    if (self.latest_imu_len > 0 and (now -| self.latest_imu_ms) > IMU_CACHE_TTL_MS) {
                        self.latest_imu_len = 0;
                        self.latest_imu_ms = 0;
                    }
                    self.reply_scratch.appendSlice(self.alloc, "{\"imu\":") catch break :blk false;
                    if (self.latest_imu_len > 0) {
                        self.reply_scratch.appendSlice(self.alloc, self.latest_imu_buf[0..self.latest_imu_len]) catch break :blk false;
                    } else {
                        self.reply_scratch.appendSlice(self.alloc, "null") catch break :blk false;
                    }
                    self.reply_scratch.appendSlice(self.alloc, ",\"rf_cmds\":[") catch break :blk false;
                    for (self.rf_cmd_queue.items, 0..) |cmd, i| {
                        if (i > 0) self.reply_scratch.append(self.alloc, ',') catch break :blk false;
                        self.reply_scratch.appendSlice(self.alloc, cmd) catch break :blk false;
                    }
                    self.reply_scratch.appendSlice(self.alloc, "]}") catch break :blk false;
                },
                .ft => {
                    self.reply_scratch.appendSlice(self.alloc, "{\"cmds\":[") catch break :blk false;
                    for (self.ft_cmd_queue.items, 0..) |cmd, i| {
                        if (i > 0) self.reply_scratch.append(self.alloc, ',') catch break :blk false;
                        self.reply_scratch.appendSlice(self.alloc, cmd) catch break :blk false;
                    }
                    self.reply_scratch.appendSlice(self.alloc, "]}") catch break :blk false;
                },
            }
            self.child_buf.pushSuperFrame(self.alloc, wire.TAG_POLL_RES, self.reply_scratch.items) catch break :blk false;
            break :blk true;
        };

        if (!build_ok) {
            // Never silently leave TAG_POLL_REQ unanswered (would stall child for 8-16s); fail fast.
            self.abortChildLink("poll_encode_err", now);
            return null;
        }

        switch (self.cfg.kind) {
            .xt => {
                for (self.rf_cmd_queue.items) |cmd| self.alloc.free(cmd);
                self.rf_cmd_queue.clearRetainingCapacity();
            },
            .ft => {
                for (self.ft_cmd_queue.items) |cmd| self.alloc.free(cmd);
                self.ft_cmd_queue.clearRetainingCapacity();
            },
        }
        if (!self.child_buf.flushToFd(fd)) {
            return "poll_write_err";
        }
        self.child_buf.maybeShrink(self.alloc);
        return null;
    }

    fn handleBridgePacket(self: *SuperNode, raw: []const u8, now: u64) void {
        const Envelope = struct {
            type: []const u8,
            peer: ?[]const u8 = null,
            role: ?[]const u8 = null,
            duration_ms: ?u64 = null,
            restart_ms: ?u64 = null,
            pct: ?u8 = null,
        };
        defer self.resetJsonArena();
        const msg = std.json.parseFromSliceLeaky(Envelope, self.jsonAlloc(), raw, .{
            .ignore_unknown_fields = true,
        }) catch return;
        if (std.mem.eql(u8, msg.type, "imu")) {
            if (self.cfg.kind != .xt or self.child_state != .running) return;
            if (raw.len <= self.latest_imu_buf.len) {
                @memcpy(self.latest_imu_buf[0..raw.len], raw);
                self.latest_imu_len = raw.len;
                self.latest_imu_ms = now;
            }
            return;
        }
        if (std.mem.eql(u8, msg.type, "command")) {
            if (self.cfg.kind != .xt or self.child_state != .running) return;
            if (self.rf_cmd_queue.items.len >= 32) {
                self.alloc.free(self.rf_cmd_queue.orderedRemove(0));
            }
            const copy = self.alloc.dupe(u8, raw) catch return;
            self.rf_cmd_queue.append(self.alloc, copy) catch {
                self.alloc.free(copy);
            };
            return;
        }
        if (std.mem.eql(u8, msg.type, "issue_maneuver") or
            std.mem.eql(u8, msg.type, "record_black_box") or
            std.mem.eql(u8, msg.type, "record_fault"))
        {
            if (self.cfg.kind != .ft or self.child_state != .running) return;
            if (self.ft_cmd_queue.items.len >= 64) {
                self.alloc.free(self.ft_cmd_queue.orderedRemove(0));
            }
            const copy = self.alloc.dupe(u8, raw) catch return;
            self.ft_cmd_queue.append(self.alloc, copy) catch {
                self.alloc.free(copy);
            };
            return;
        }

        // --- In-band Worker Fault Switchboard (executed by authoritative xt-node / ft-node) ---
        if (std.mem.eql(u8, msg.type, "inject_bitflip") or
            std.mem.eql(u8, msg.type, "corrupt_proc") or
            std.mem.eql(u8, msg.type, "kill_worker") or
            std.mem.eql(u8, msg.type, "freeze_worker"))
        {
            self.sendFaultInject(raw, now);
            return;
        }

        // --- Node / Network / Output / Disk Fault Switchboard ---
        if (std.mem.eql(u8, msg.type, "kill_node")) {
            self.crash_streak = 0;
            self.pending_disk_fault = .none;
            self.beginKillChild(msg.restart_ms, now);
            return;
        }
        if (std.mem.eql(u8, msg.type, "start_node")) {
            self.node_enabled = true;
            self.next_spawn_ms = now;
            return;
        }
        if (std.mem.eql(u8, msg.type, "cut_net") or std.mem.eql(u8, msg.type, "cut_link")) {
            const dur = msg.duration_ms orelse 4000;
            const peer = msg.peer orelse "*";
            if (std.mem.eql(u8, peer, "*")) {
                self.cut_all_until_ms = now + dur;
            } else {
                for (self.peers.items) |*p| {
                    if (std.mem.eql(u8, p.id, peer)) {
                        p.cut_until_ms = now + dur;
                    }
                }
            }
            return;
        }
        if (std.mem.eql(u8, msg.type, "drop_rate")) {
            const dur = msg.duration_ms orelse 4000;
            self.drop_pct = @min(msg.pct orelse 30, 100);
            self.drop_until_ms = now + dur;
            return;
        }
        if (std.mem.eql(u8, msg.type, "corrupt_out_crc")) {
            const dur = msg.duration_ms orelse 4000;
            self.corrupt_out_crc_until_ms = now + dur;
            return;
        }
        if (std.mem.eql(u8, msg.type, "rogue_out")) {
            const dur = msg.duration_ms orelse 4000;
            self.rogue_out_until_ms = now + dur;
            return;
        }
        if (std.mem.eql(u8, msg.type, "wipe_sqlite")) {
            self.crash_streak = 0;
            self.pending_disk_fault = .wipe;
            self.beginKillChild(msg.restart_ms orelse 3000, now);
            return;
        }
        if (std.mem.eql(u8, msg.type, "damage_sqlite")) {
            self.crash_streak = 0;
            self.pending_disk_fault = .damage;
            self.beginKillChild(msg.restart_ms orelse 3000, now);
            return;
        }
    }

    /// Advance active-loop watchdog counters by at most 1 fast (100ms) and 1 slow (1s) tick per
    /// poll iteration, *after* ready SuperLink frames have been drained. Naturally stall-tolerant
    /// without warping wall-clock timestamps.
    fn advanceWatchdogTicks(self: *SuperNode, now: u64) void {
        if (self.last_fast_tick_ms == 0) self.last_fast_tick_ms = now;
        if (self.last_slow_tick_ms == 0) self.last_slow_tick_ms = now;

        if ((now -| self.last_fast_tick_ms) >= 100) {
            self.last_fast_tick_ms = now;
            if (self.child_state == .eof_grace) {
                self.eof_grace_ticks +|= 1;
            }
        }
        if ((now -| self.last_slow_tick_ms) >= 1_000) {
            self.last_slow_tick_ms = now;
            switch (self.child_state) {
                .running => {
                    if (self.rx_seen_this_tick) {
                        self.rx_silent_ticks = 0;
                        self.rx_seen_this_tick = false;
                    } else {
                        self.rx_silent_ticks +|= 1;
                    }
                    if (self.gate_open) {
                        self.gate_open_ticks +|= 1;
                        self.gate_closed_ticks = 0;
                    } else {
                        self.gate_closed_ticks +|= 1;
                        self.gate_open_ticks = 0;
                    }
                },
                .killing => {
                    self.kill_wait_ticks +|= 1;
                },
                .draining_pgroup => {
                    self.pgroup_drain_ticks +|= 1;
                },
                .idle, .eof_grace => {},
            }
        }
    }

    fn ensureLogFileAppend(self: *SuperNode) void {
        self.log_file_tracked_fd = null;
        const lf = self.cfg.log_file orelse return;
        if (lf.len == 0 or lf.len > 4090) return;
        var p_buf: [4096]u8 = @splat(0);
        @memcpy(p_buf[0..lf.len], lf);
        const path: [:0]const u8 = p_buf[0..lf.len :0];
        if (sys.fdMatchesPath(posix.STDERR_FILENO, path)) {
            sys.ensureAppendMode(posix.STDERR_FILENO);
            self.log_file_tracked_fd = posix.STDERR_FILENO;
        }
        if (sys.fdMatchesPath(posix.STDOUT_FILENO, path)) {
            sys.ensureAppendMode(posix.STDOUT_FILENO);
            if (self.log_file_tracked_fd == null) self.log_file_tracked_fd = posix.STDOUT_FILENO;
        }
    }

    fn rotateLogFileAt(log_file: []const u8, max_bytes: u64) sys.RotateStatus {
        if (log_file.len == 0 or log_file.len > 4090) return .skipped;
        var p_buf: [4096]u8 = @splat(0);
        var b_buf: [4098]u8 = @splat(0);
        @memcpy(p_buf[0..log_file.len], log_file);
        const path: [:0]const u8 = p_buf[0..log_file.len :0];
        @memcpy(b_buf[0..log_file.len], log_file);
        b_buf[log_file.len] = '.';
        b_buf[log_file.len + 1] = '1';
        const backup: [:0]const u8 = b_buf[0 .. log_file.len + 2 :0];
        return sys.rotateFileInPlace(path, backup, max_bytes);
    }

    fn logFileSize(log_file: []const u8) ?u64 {
        if (log_file.len == 0 or log_file.len > 4090) return null;
        var p_buf: [4096]u8 = @splat(0);
        @memcpy(p_buf[0..log_file.len], log_file);
        const path: [:0]const u8 = p_buf[0..log_file.len :0];
        return sys.getFileSize(path);
    }

    fn runRotateWorker(self: *SuperNode, max_bytes: u64) void {
        const res = rotateLogFileAt(self.rotate_path_buf[0..self.rotate_path_len], max_bytes);
        const next_state: RotateJobState = switch (res) {
            .rotated => .rotated,
            .skipped => .skipped,
            .failed => .failed,
        };
        self.rotate_state.store(@intFromEnum(next_state), .release);
    }

    fn maybeRotateLog(self: *SuperNode, now: u64) void {
        self.maybeRotateLogAt(now, LOG_ROTATE_BYTES);
    }

    fn maybeRotateLogAt(self: *SuperNode, now: u64, max_bytes: u64) void {
        const job: RotateJobState = @enumFromInt(self.rotate_state.load(.acquire));
        switch (job) {
            .running => return,
            .rotated, .skipped => {
                if (self.rotate_thread) |t| {
                    t.join();
                    self.rotate_thread = null;
                }
                self.rotate_state.store(@intFromEnum(RotateJobState.idle), .release);
                self.next_rotate_check_ms = now +| 5_000;
                return;
            },
            .failed => {
                if (self.rotate_thread) |t| {
                    t.join();
                    self.rotate_thread = null;
                }
                self.rotate_state.store(@intFromEnum(RotateJobState.idle), .release);
                std.debug.print("[super-{s}-{s}] warning: log rotation failed; retrying in 60s\n", .{
                    self.tagPrefix(), self.cfg.id,
                });
                self.sendFault("log_rotate_failed", "super-node log rotation failed; retrying in 60s");
                self.next_rotate_check_ms = now +| 60_000;
                return;
            },
            .idle => {},
        }

        const lf = self.cfg.log_file orelse return;
        if (now < self.next_rotate_check_ms) return;
        if (self.log_file_tracked_fd) |tfd| {
            if (lf.len > 0 and lf.len <= 4090) {
                var p_buf: [4096]u8 = @splat(0);
                @memcpy(p_buf[0..lf.len], lf);
                const path: [:0]const u8 = p_buf[0..lf.len :0];
                if (!sys.fdMatchesPath(tfd, path)) {
                    std.debug.print("[super-{s}-{s}] log file was moved/deleted — exiting\n", .{
                        self.tagPrefix(), self.cfg.id,
                    });
                    self.sendFault("log_rotate_failed", "super-node log file moved/deleted — exiting");
                    self.fatal_exit = true;
                    sys.stop_requested.store(true, .release);
                    return;
                }
            }
        }
        if (lf.len == 0 or lf.len > 4090 or (logFileSize(lf) orelse 0) < max_bytes) {
            self.next_rotate_check_ms = now +| 5_000;
            return;
        }

        @memcpy(self.rotate_path_buf[0..lf.len], lf);
        self.rotate_path_len = lf.len;
        self.rotate_state.store(@intFromEnum(RotateJobState.running), .release);
        self.rotate_thread = std.Thread.spawn(.{}, runRotateWorker, .{ self, max_bytes }) catch {
            self.rotate_state.store(@intFromEnum(RotateJobState.idle), .release);
            std.debug.print("[super-{s}-{s}] warning: log rotation failed; retrying in 60s\n", .{
                self.tagPrefix(), self.cfg.id,
            });
            self.sendFault("log_rotate_failed", "super-node log rotation thread spawn failed; retrying in 60s");
            self.next_rotate_check_ms = now +| 60_000;
            return;
        };
    }

    fn stepChildLifecycle(self: *SuperNode, now: u64) bool {
        switch (self.child_state) {
            .running => {
                if (self.child_pid) |pid| {
                    if (sys.childExitedPeek(pid)) {
                        _ = self.beginFinishDeadChild(pid, false, now);
                    }
                }
            },
            .eof_grace => {
                if (self.child_pid) |pid| {
                    if (sys.childExitedPeek(pid)) {
                        _ = self.beginFinishDeadChild(pid, false, now);
                    } else if (self.eof_grace_ticks >= CHILD_EOF_GRACE_TICKS) {
                        const reason = if (self.child_eof_reason.len > 0) self.child_eof_reason else "read_eof";
                        std.debug.print("[super-{s}-{s}] SuperLink dropped ({s}) — restarting node\n", .{
                            self.tagPrefix(), self.cfg.id, reason,
                        });
                        self.sendWatchdogFault(reason);
                        const delay = self.nextCrashDelayMs(100);
                        self.beginKillChild(delay, now);
                    }
                } else {
                    self.child_state = .idle;
                }
            },
            .killing => {
                if (self.child_pid) |pid| {
                    if (sys.childExitedPeek(pid)) {
                        _ = self.beginFinishDeadChild(pid, true, now);
                    } else if (self.kill_wait_ticks >= CHILD_KILL_TIMEOUT_TICKS) {
                        if (self.cfg.parent_fd != null) {
                            std.debug.print("[super-{s}-{s}] child pid={d} unreapable >5s — exiting for director respawn\n", .{
                                self.tagPrefix(), self.cfg.id, pid,
                            });
                            self.sendFault("child_kill_timeout", "child unreapable >5s");
                            self.fatal_exit = true;
                            sys.stop_requested.store(true, .release);
                            return false;
                        }
                        if (self.last_kill_timeout_alert_ms == 0 or
                            (now -| self.last_kill_timeout_alert_ms) >= CHILD_KILL_ALERT_INTERVAL_MS)
                        {
                            self.last_kill_timeout_alert_ms = now;
                            std.debug.print("[super-{s}-{s}] child pid={d} unreapable >5s — continuing SIGKILL retries\n", .{
                                self.tagPrefix(), self.cfg.id, pid,
                            });
                            self.sendFault("child_kill_timeout", "child unreapable >5s");
                        }
                        if (self.last_kill_sig_ms == 0 or (now -| self.last_kill_sig_ms) >= CHILD_KILL_RETRY_MS) {
                            self.last_kill_sig_ms = now;
                            if (pid > 0) posix.kill(-pid, .KILL) catch {};
                            sys.killPid(pid, .KILL);
                        }
                    } else if (self.last_kill_sig_ms == 0 or (now -| self.last_kill_sig_ms) >= CHILD_KILL_RETRY_MS) {
                        self.last_kill_sig_ms = now;
                        if (pid > 0) posix.kill(-pid, .KILL) catch {};
                        sys.killPid(pid, .KILL);
                    }
                } else {
                    self.child_state = .idle;
                }
            },
            .draining_pgroup => {
                const pgroup_gone = (self.draining_pgid <= 0) or !sys.processGroupAlive(self.draining_pgid);
                if (pgroup_gone) {
                    self.draining_pgid = 0;
                    self.child_state = .idle;
                    self.pgroup_drain_ticks = 0;
                    self.cleanupNodeIpcDirs();
                    self.sendDirectorHeartbeat(now);
                } else if (self.pgroup_drain_ticks >= PGROUP_DRAIN_TIMEOUT_TICKS) {
                    std.debug.print("[super-{s}-{s}] process group {d} still alive >5s — releasing drain wait\n", .{
                        self.tagPrefix(), self.cfg.id, self.draining_pgid,
                    });
                    self.sendFault("pgroup_drain_timeout", "child process group still alive >5s");
                    self.draining_pgid = 0;
                    self.child_state = .idle;
                    self.pgroup_drain_ticks = 0;
                    self.cleanupNodeIpcDirs();
                    self.sendDirectorHeartbeat(now);
                }
            },
            .idle => {},
        }
        return true;
    }

    fn run(self: *SuperNode) !void {
        // Open UART devices immediately if configured.
        const start_ms = sys.nowMs();
        self.last_fast_tick_ms = start_ms;
        self.last_slow_tick_ms = start_ms;
        self.next_rotate_check_ms = start_ms +| 5_000;
        for (self.peers.items) |*p| {
            if (p.kind == .uart) {
                self.tryStartPeerConnect(p, start_ms);
            }
        }

        // Launch the supervised Rust node right away (defer if predecessor still holds flock).
        self.spawnChild() catch |err| {
            if (err == error.NodeLockHeld) {
                self.lock_wait_since_ms = start_ms;
                self.next_spawn_ms = start_ms + 100;
            } else {
                std.debug.print("[super-{s}-{s}] initial spawn failed: {any}\n", .{
                    self.tagPrefix(), self.cfg.id, err,
                });
                var detail_buf: [128]u8 = undefined;
                const detail = std.fmt.bufPrint(&detail_buf, "initial spawn failed: {s}", .{@errorName(err)}) catch "initial spawn failed";
                self.sendFault("child_spawn_failed", detail);
                self.next_spawn_ms = start_ms + 1000;
            }
            self.sendDirectorHeartbeat(start_ms);
        };

        var udp_buf: [65536]u8 = undefined;
        var pollfds: [32]posix.pollfd = undefined;

        while (!sys.stop_requested.load(.acquire)) {
            const now = sys.nowMs();
            self.maybeRotateLog(now);
            if (sys.stop_requested.load(.acquire)) break;

            // 1. Non-blocking child lifecycle state machine: reap, eof_grace, killing, draining_pgroup, spawn.
            if (!self.stepChildLifecycle(now)) break;
            if (self.child_state == .idle and self.child_pid == null and self.pending_disk_fault != .none and !self.isNodeLockHeld()) {
                self.applyPendingDiskFault();
            }
            if (self.child_state == .idle and self.child_pid == null and self.node_enabled and now >= self.next_spawn_ms) {
                if (self.isNodeLockHeld()) {
                    if (self.lock_wait_since_ms == 0) self.lock_wait_since_ms = now;
                    if ((now -| self.lock_wait_since_ms) >= 2_500 and (self.last_lock_warn_ms == 0 or (now -| self.last_lock_warn_ms) >= 5_000)) {
                        self.last_lock_warn_ms = now;
                        const wait_ms = now -| self.lock_wait_since_ms;
                        std.debug.print("[super-{s}-{s}] waiting for predecessor node flock to release ({d}ms)\n", .{
                            self.tagPrefix(), self.cfg.id, wait_ms,
                        });
                        var detail_buf: [128]u8 = undefined;
                        const detail = std.fmt.bufPrint(&detail_buf, "waiting {d}ms for predecessor node flock", .{wait_ms}) catch "waiting for predecessor node flock";
                        self.sendFault("child_lock_busy", detail);
                    }
                    self.next_spawn_ms = now + 100;
                } else {
                    self.applyPendingDiskFault();
                    self.spawnChild() catch |err| {
                        if (err == error.NodeLockHeld) {
                            if (self.lock_wait_since_ms == 0) self.lock_wait_since_ms = now;
                            self.next_spawn_ms = now + 100;
                        } else {
                            std.debug.print("[super-{s}-{s}] spawn failed: {any}\n", .{
                                self.tagPrefix(), self.cfg.id, err,
                            });
                            var detail_buf: [128]u8 = undefined;
                            const detail = std.fmt.bufPrint(&detail_buf, "spawn failed: {s}", .{@errorName(err)}) catch "spawn failed";
                            self.sendFault("child_spawn_failed", detail);
                            self.next_spawn_ms = now + self.nextCrashDelayMs(1000);
                        }
                    };
                }
            }
            if ((now -| self.last_hb_sent_ms) >= DIRECTOR_HB_INTERVAL_MS) {
                self.sendDirectorHeartbeat(now);
            }

            // 2. Maintain peer connections (UART retry / TCP connect).
            for (self.peers.items) |*p| {
                if (p.fd == null and (p.kind == .uart or p.buf.txLen() > 0)) {
                    self.tryStartPeerConnect(p, now);
                }
            }

            // 3. Build poll() table: optional parent lifeline, bridge UDP, peer listener, child fd, peers, inbounds.
            var nfds: usize = 0;
            const addPoll = struct {
                fn f(arr: *[32]posix.pollfd, count: *usize, fd: sys.fd_t, events: i16) ?usize {
                    if (count.* < arr.len) {
                        const idx = count.*;
                        arr[idx] = .{ .fd = fd, .events = events, .revents = 0 };
                        count.* += 1;
                        return idx;
                    }
                    return null;
                }
            }.f;

            const parent_pfd_idx: ?usize = if (self.cfg.parent_fd) |pfd| addPoll(&pollfds, &nfds, pfd, posix.POLL.IN) else null;
            _ = addPoll(&pollfds, &nfds, self.bridge_udp_fd, posix.POLL.IN);
            if (self.peer_listen_fd) |fd| _ = addPoll(&pollfds, &nfds, fd, posix.POLL.IN);
            if (self.child_fd) |fd| {
                const ev: i16 = posix.POLL.IN | (if (self.child_buf.txLen() > 0) @as(i16, posix.POLL.OUT) else @as(i16, 0));
                _ = addPoll(&pollfds, &nfds, fd, ev);
            }
            for (self.peers.items) |*p| {
                p.pfd_idx = null;
                if (p.fd) |fd| {
                    var ev: i16 = 0;
                    if (p.kind == .uart or !p.connecting) ev |= posix.POLL.IN;
                    if (p.connecting or p.buf.txLen() > 0) ev |= posix.POLL.OUT;
                    if (ev != 0) p.pfd_idx = addPoll(&pollfds, &nfds, fd, ev);
                }
            }
            for (self.inbounds.items) |*inb| {
                inb.pfd_idx = addPoll(&pollfds, &nfds, inb.fd, posix.POLL.IN);
            }

            _ = posix.poll(pollfds[0..nfds], 10) catch 0;
            if (sys.stop_requested.load(.acquire)) break;
            if (parent_pfd_idx) |pidx| {
                if (sys.parentPipeClosed(self.cfg.parent_fd.?, pollfds[pidx].revents)) {
                    std.debug.print("[super-{s}-{s}] parent exited — shutting down\n", .{
                        self.tagPrefix(), self.cfg.id,
                    });
                    sys.stop_requested.store(true, .release);
                    break;
                }
            }
            const after = sys.nowMs();

            // 4. Accept incoming peer TCP connections, evicting idle (>15s) or stalest slots if >= 12.
            if (self.peer_listen_fd) |lfd| {
                while (sys.tcpAccept(lfd)) |new_fd| {
                    if (self.inbounds.items.len >= 12) {
                        var evicted = false;
                        var j: usize = 0;
                        while (j < self.inbounds.items.len) {
                            if ((after -| self.inbounds.items[j].last_rx_ms) >= INBOUND_IDLE_EVICT_MS) {
                                var old = self.inbounds.swapRemove(j);
                                sys.closeFd(old.fd);
                                old.buf.deinit(self.alloc);
                                evicted = true;
                                continue;
                            }
                            j += 1;
                        }
                        if (!evicted and self.inbounds.items.len >= 12) {
                            var stalest: usize = 0;
                            for (self.inbounds.items[1..], 1..) |*inb, k| {
                                if (inb.last_rx_ms < self.inbounds.items[stalest].last_rx_ms) {
                                    stalest = k;
                                }
                            }
                            var old = self.inbounds.swapRemove(stalest);
                            sys.closeFd(old.fd);
                            old.buf.deinit(self.alloc);
                        }
                    }
                    self.inbounds.append(self.alloc, .{ .fd = new_fd, .last_rx_ms = after }) catch {
                        sys.closeFd(new_fd);
                    };
                }
            }

            // 5. Drain bridge UDP commands (IMU, RF, Ft commands, Chaos commands).
            while (sys.udpRecv(self.bridge_udp_fd, &udp_buf)) |pkt| {
                self.handleBridgePacket(pkt, after);
            }

            // 6. Service child local socketpair (SuperLink), draining rx frames before flushing tx or acting on EOF.
            if (self.child_fd) |fd| {
                const read_st = self.drainChildRx(fd, after, true);
                if (self.child_fd != null and read_st != .err) {
                    if (read_st == .eof) {
                        self.handleChildEof("read_eof", after);
                    } else if (!self.child_buf.flushToFd(fd)) {
                        self.handleChildWriteErr("write_err", after);
                    } else {
                        self.child_buf.maybeShrink(self.alloc);
                    }
                }
            }

            // 6b. Advance active-loop watchdog ticks *after* draining ready socket frames, then evaluate watchdogs.
            self.advanceWatchdogTicks(after);
            if (self.child_pid) |pid| {
                if (sys.childExitedPeek(pid)) {
                    const was_killing = (self.child_state == .killing);
                    _ = self.beginFinishDeadChild(pid, was_killing, after);
                } else if (self.child_state == .running and self.node_enabled) {
                    const gate_limit: u32 = if (self.cfg.kind == .ft) FT_GATE_CLOSED_TICKS else XT_GATE_CLOSED_TICKS;
                    if (self.rx_silent_ticks >= CHILD_WATCHDOG_TICKS) {
                        std.debug.print("[super-{s}-{s}] WATCHDOG: SuperLink silent >{d}s — restarting\n", .{
                            self.tagPrefix(), self.cfg.id, CHILD_WATCHDOG_TICKS,
                        });
                        self.sendWatchdogFault("superlink silence >5s");
                        const delay = self.nextCrashDelayMs(200);
                        self.beginKillChild(delay, after);
                    } else if (self.gate_closed_ticks >= gate_limit) {
                        std.debug.print("[super-{s}-{s}] WATCHDOG: Gate closed >{d}s — restarting\n", .{
                            self.tagPrefix(), self.cfg.id, gate_limit,
                        });
                        self.sendWatchdogFault("gate closed timeout");
                        const delay = self.nextCrashDelayMs(200);
                        self.beginKillChild(delay, after);
                    }
                }
            }

            // 7. Service outbound TCP / full-duplex UART peer links.
            for (self.peers.items) |*p| {
                const fd = p.fd orelse continue;
                if (p.connecting) {
                    if (p.pfd_idx) |pi| {
                        const pfd = pollfds[pi];
                        if (pfd.fd == fd and (pfd.revents & (posix.POLL.OUT | posix.POLL.ERR | posix.POLL.HUP | posix.POLL.NVAL)) != 0) {
                            if (sys.tcpConnectOk(fd)) {
                                p.connecting = false;
                                p.connect_start_ms = 0;
                                if (p.buf.txLen() > 0) {
                                    p.last_tx_progress_ms = after;
                                }
                            } else {
                                p.closeOnError(self.alloc, after);
                            }
                        }
                    }
                    if (p.connecting and p.connect_start_ms > 0 and (after -| p.connect_start_ms) >= 3000) {
                        p.closeOnError(self.alloc, after);
                    }
                    if (p.fd == null or p.connecting) continue;
                } else if (p.kind == .tcp) {
                    if (p.pfd_idx) |pi| {
                        const pfd = pollfds[pi];
                        if (pfd.fd == fd and (pfd.revents & (posix.POLL.IN | posix.POLL.ERR | posix.POLL.HUP | posix.POLL.NVAL)) != 0) {
                            if ((pfd.revents & posix.POLL.NVAL) != 0) {
                                p.closeOnError(self.alloc, after);
                                continue;
                            }
                            var tmp: [256]u8 = undefined;
                            switch (sys.fdRead(fd, &tmp)) {
                                .eof, .err => {
                                    p.closeOnError(self.alloc, after);
                                    continue;
                                },
                                .bytes, .would_block => {
                                    if ((pfd.revents & (posix.POLL.ERR | posix.POLL.HUP)) != 0) {
                                        p.closeOnError(self.alloc, after);
                                        continue;
                                    }
                                },
                            }
                        }
                    }
                }

                if (p.buf.txLen() > 0) {
                    const before = p.buf.txLen();
                    if (!p.buf.flushToFd(fd)) {
                        p.closeOnError(self.alloc, after);
                        continue;
                    }
                    const rem = p.buf.txLen();
                    if (rem == 0) {
                        p.last_tx_progress_ms = 0;
                        if (p.kind == .uart) p.uart_fail_streak = 0;
                    } else {
                        if (rem < before) {
                            p.last_tx_progress_ms = after;
                            if (p.kind == .uart) p.uart_fail_streak = 0;
                        } else if (p.last_tx_progress_ms > 0 and (after -| p.last_tx_progress_ms) >= PEER_TX_STALL_MS) {
                            std.debug.print("[super-{s}-{s}] peer {s} tx stalled >3s — closing link\n", .{
                                self.tagPrefix(), self.cfg.id, p.id,
                            });
                            p.closeOnError(self.alloc, after);
                            continue;
                        }
                    }
                    p.buf.maybeShrink(self.alloc);
                }

                if (p.kind == .uart) {
                    const revents: i16 = if (p.pfd_idx) |pidx| pollfds[pidx].revents else 0;
                    if ((revents & (posix.POLL.ERR | posix.POLL.HUP | posix.POLL.NVAL)) != 0) {
                        p.closeOnError(self.alloc, after);
                        continue;
                    }
                    if ((revents & posix.POLL.IN) != 0) {
                        if (!self.drainUartRx(p, fd, after)) {
                            continue;
                        }
                    }
                }
            }

            // 8. Service inbound TCP peer links and proactively evict idle connections.
            self.serviceInbounds(pollfds[0..nfds], after);
            if (self.frame_scratch.capacity > wire.StreamBuf.SHRINK_THRESHOLD_BYTES) {
                self.frame_scratch.shrinkAndFree(self.alloc, 0);
            }
        }
    }

    fn drainUartRx(self: *SuperNode, p: *PeerLink, fd: sys.fd_t, now: u64) bool {
        if (p.buf.readFromUartFd(self.alloc, fd) == .err) {
            p.closeOnError(self.alloc, now);
            return false;
        }
        var uart_pop_err = false;
        while (true) {
            const got = p.buf.popUartFrame(self.alloc, &self.frame_scratch) catch {
                uart_pop_err = true;
                break;
            };
            if (!got) break;
            p.uart_fail_streak = 0;
            if (!self.isLinkBlocked(p.id, now)) {
                const had_child = (self.child_fd != null);
                if (had_child) {
                    self.deliverToChild(self.frame_scratch.items);
                    if (self.child_fd == null) break;
                }
            }
        }
        if (uart_pop_err) {
            p.closeOnError(self.alloc, now);
            return false;
        }
        p.buf.maybeShrink(self.alloc);
        return true;
    }

    fn serviceInbounds(self: *SuperNode, pollfds: []const posix.pollfd, now: u64) void {
        const inbounds_gen = self.inbounds_gen;
        var idx: usize = 0;
        while (idx < self.inbounds.items.len) {
            var inb = &self.inbounds.items[idx];
            if ((now -| inb.last_rx_ms) >= INBOUND_IDLE_EVICT_MS) {
                sys.closeFd(inb.fd);
                inb.buf.deinit(self.alloc);
                _ = self.inbounds.swapRemove(idx);
                continue;
            }
            const revents: i16 = if (inb.pfd_idx) |pi| pollfds[pi].revents else 0;
            if ((revents & (posix.POLL.ERR | posix.POLL.HUP | posix.POLL.NVAL)) != 0 and
                (revents & posix.POLL.IN) == 0)
            {
                sys.closeFd(inb.fd);
                inb.buf.deinit(self.alloc);
                _ = self.inbounds.swapRemove(idx);
                continue;
            }
            if ((revents & (posix.POLL.IN | posix.POLL.ERR | posix.POLL.HUP)) == 0) {
                idx += 1;
                continue;
            }
            const prev_rx = inb.buf.rxLen();
            const inb_read_st = inb.buf.readFromFd(self.alloc, inb.fd);
            if (inb_read_st == .err) {
                sys.closeFd(inb.fd);
                inb.buf.deinit(self.alloc);
                _ = self.inbounds.swapRemove(idx);
                continue;
            }
            if (inb.buf.rxLen() > prev_rx) {
                inb.last_rx_ms = now;
            }
            var dead = (inb_read_st == .eof);
            var inbounds_reset = false;
            while (true) {
                const got = inb.buf.popLenFrame(self.alloc, &self.frame_scratch) catch {
                    dead = true;
                    break;
                };
                if (!got) break;
                // Strip [from_len: u8][from_id] prefix added by sender super-node.
                const raw = self.frame_scratch.items;
                if (raw.len >= 1) {
                    const from_len: usize = raw[0];
                    if (raw.len >= 1 + from_len) {
                        const from_id = raw[1 .. 1 + from_len];
                        const cluster_frame = raw[1 + from_len ..];
                        if (!self.isLinkBlocked(from_id, now)) {
                            const had_child = (self.child_fd != null);
                            if (had_child) {
                                self.deliverToChild(cluster_frame);
                                if (self.inbounds_gen != inbounds_gen) {
                                    // deliverToChild reset `self.inbounds` (e.g. abortChildLink -> beginKillChild).
                                    inbounds_reset = true;
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            if (inbounds_reset) break;
            inb.buf.maybeShrink(self.alloc);
            if (dead) {
                sys.closeFd(inb.fd);
                inb.buf.deinit(self.alloc);
                _ = self.inbounds.swapRemove(idx);
                continue;
            }
            idx += 1;
        }
    }
};

fn parsePeerSpec(spec: []const u8) !PeerLink {
    const eq = std.mem.indexOfScalar(u8, spec, '=') orelse return error.InvalidPeerSpec;
    const id = spec[0..eq];
    const target = spec[eq + 1 ..];

    if (std.mem.startsWith(u8, target, "tcp://")) {
        const addr = try sys.SockAddrV4.parse(target["tcp://".len..]);
        return .{ .id = id, .kind = .{ .tcp = addr } };
    }
    if (std.mem.startsWith(u8, target, "uart://")) {
        const rest = target["uart://".len..];
        const at = std.mem.lastIndexOfScalar(u8, rest, '@');
        const path = if (at) |pos| rest[0..pos] else rest;
        const baud: u32 = if (at) |pos| try std.fmt.parseInt(u32, rest[pos + 1 ..], 10) else 921600;
        return .{ .id = id, .kind = .{ .uart = .{ .path = path, .baud = baud } } };
    }
    // Bare host:port defaults to TCP.
    const addr = try sys.SockAddrV4.parse(target);
    return .{ .id = id, .kind = .{ .tcp = addr } };
}

fn usage() noreturn {
    std.debug.print(
        \\Usage: super-node [options]
        \\  --kind xt|ft                    Node cluster type (default xt)
        \\  --id 1|2|3                      Node ID (default 1)
        \\  --child-bin PATH                Path to xt-node or ft-node binary (required)
        \\  --wasm PATH                     Path to step.wasm (for --kind xt)
        \\  --data-dir PATH                 SQLite directory (for --kind ft)
        \\  --local-port PORT               Ignored legacy option (children use inherited Unix socketpair)
        \\  --bridge-bind IP:PORT           UDP bind for IMU / RF / Chaos commands
        \\  --out-addr IP:PORT              UDP target for pushed Xt/Ft node messages
        \\  --director-addr IP:PORT         Optional UDP target of demo director for 1s supervision heartbeats
        \\  --listen-tcp IP:PORT            TCP listen address for peer super-nodes (optional)
        \\  --peer ID=tcp://IP:PORT         Add TCP peer link (repeatable)
        \\  --peer ID=uart:///dev/ttySC0@921600  Add UART peer link (repeatable)
        \\  --parent-fd FD                  Optional inherited parent lifeline pipe fd
        \\  --pi-115200                     Set MONSTERXT_PI_115200=1 for 115200-baud Pi UART tuning
        \\  --log-file PATH                 Rotate stdout/stderr log file at 20 MiB (.1 backup)
        \\
    , .{});
    std.process.exit(2);
}

pub fn main(init: std.process.Init) !void {
    sys.installStopSignals();
    const alloc = sys.prodAllocator(init.gpa);
    const args = try init.minimal.args.toSlice(init.arena.allocator());

    var cfg: Config = .{};
    var peers: std.ArrayList(PeerLink) = .empty;
    errdefer {
        for (peers.items) |*p| p.deinit(alloc);
        peers.deinit(alloc);
    }

    var i: usize = 1;
    while (i < args.len) : (i += 1) {
        const a = args[i];
        const next = struct {
            fn f(argv: []const []const u8, idx: *usize) []const u8 {
                idx.* += 1;
                if (idx.* >= argv.len) usage();
                return argv[idx.*];
            }
        }.f;

        if (std.mem.eql(u8, a, "--kind")) {
            const v = next(args, &i);
            if (std.mem.eql(u8, v, "xt")) cfg.kind = .xt else if (std.mem.eql(u8, v, "ft")) cfg.kind = .ft else usage();
        } else if (std.mem.eql(u8, a, "--id")) {
            cfg.id = next(args, &i);
        } else if (std.mem.eql(u8, a, "--child-bin")) {
            cfg.child_bin = next(args, &i);
        } else if (std.mem.eql(u8, a, "--wasm")) {
            cfg.wasm_path = next(args, &i);
        } else if (std.mem.eql(u8, a, "--data-dir")) {
            cfg.data_dir = next(args, &i);
        } else if (std.mem.eql(u8, a, "--local-port")) {
            cfg.local_port = try std.fmt.parseInt(u16, next(args, &i), 10);
        } else if (std.mem.eql(u8, a, "--bridge-bind")) {
            cfg.bridge_bind = try sys.SockAddrV4.parse(next(args, &i));
        } else if (std.mem.eql(u8, a, "--out-addr")) {
            cfg.out_addr = try sys.SockAddrV4.parse(next(args, &i));
        } else if (std.mem.eql(u8, a, "--director-addr")) {
            cfg.director_addr = try sys.SockAddrV4.parse(next(args, &i));
        } else if (std.mem.eql(u8, a, "--listen-tcp")) {
            cfg.listen_tcp = try sys.SockAddrV4.parse(next(args, &i));
        } else if (std.mem.eql(u8, a, "--peer")) {
            try peers.append(alloc, try parsePeerSpec(next(args, &i)));
        } else if (std.mem.eql(u8, a, "--parent-fd")) {
            const pfd = try std.fmt.parseInt(sys.fd_t, next(args, &i), 10);
            if (pfd < 3) usage();
            try sys.setCloExec(pfd);
            try sys.setNonBlock(pfd);
            cfg.parent_fd = pfd;
        } else if (std.mem.eql(u8, a, "--pi-115200")) {
            cfg.pi_115200 = true;
        } else if (std.mem.eql(u8, a, "--log-file")) {
            const lf = next(args, &i);
            if (lf.len == 0 or lf.len > 4090) {
                std.debug.print("invalid --log-file: length must be 1..4090 bytes\n", .{});
                return error.InvalidLogFile;
            }
            cfg.log_file = lf;
        } else if (std.mem.eql(u8, a, "-h") or std.mem.eql(u8, a, "--help")) {
            usage();
        } else {
            std.debug.print("unknown flag: {s}\n", .{a});
            usage();
        }
    }

    if (cfg.child_bin.len == 0) {
        std.debug.print("missing --child-bin\n", .{});
        usage();
    }

    if (cfg.pi_115200) {
        try init.environ_map.put("MONSTERXT_PI_115200", "1");
    } else {
        _ = init.environ_map.swapRemove("MONSTERXT_PI_115200");
    }

    if (cfg.parent_fd) |pfd| {
        if (sys.isParentPipeClosedNow(pfd)) {
            std.debug.print("[super-{s}-{s}] parent already exited before startup — exiting\n", .{
                switch (cfg.kind) {
                    .xt => "xt",
                    .ft => "ft",
                },
                cfg.id,
            });
            sys.closeFd(pfd);
            for (peers.items) |*p| p.deinit(alloc);
            peers.deinit(alloc);
            return;
        }
    }

    const bridge_udp = try sys.udpBind(cfg.bridge_bind);
    errdefer sys.closeFd(bridge_udp);

    const peer_listen = if (cfg.listen_tcp) |addr| try sys.tcpListen(addr) else null;

    var node = SuperNode{
        .alloc = alloc,
        .io = init.io,
        .environ_map = init.environ_map,
        .cfg = cfg,
        .bridge_udp_fd = bridge_udp,
        .peer_listen_fd = peer_listen,
        .peers = peers,
        .prng = std.Random.DefaultPrng.init(sys.nowMs() ^ (@as(u64, cfg.bridge_bind.port) << 16)),
    };

    node.ensureLogFileAppend();

    const run_res = node.run();
    const fatal = node.fatal_exit;
    node.deinit();
    try run_res;
    if (fatal) {
        std.process.exit(1);
    }
}

test "nextCrashDelayMs backs off until gate stays open for 10 active ticks" {
    const gpa = std.testing.allocator;
    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{},
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(1),
    };
    defer node.deinit();

    node.gate_open_ticks = 0;
    try std.testing.expectEqual(@as(u64, 200), node.nextCrashDelayMs(200));
    try std.testing.expectEqual(@as(u64, 400), node.nextCrashDelayMs(200));
    try std.testing.expectEqual(@as(u64, 800), node.nextCrashDelayMs(200));

    node.gate_open_ticks = HEALTHY_GATE_RESET_TICKS - 1;
    try std.testing.expectEqual(@as(u64, 1600), node.nextCrashDelayMs(200));

    node.gate_open_ticks = HEALTHY_GATE_RESET_TICKS;
    try std.testing.expectEqual(@as(u64, 200), node.nextCrashDelayMs(200));
}

test "advanceWatchdogTicks advances at most 1 tick across multi-second host stalls" {
    const gpa = std.testing.allocator;
    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{},
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(2),
    };
    defer node.deinit();

    node.child_state = .running;
    node.last_fast_tick_ms = 1_000;
    node.last_slow_tick_ms = 1_000;

    // A 12-second host freeze advances slow watchdog by ONLY 1 tick (not 12!).
    node.advanceWatchdogTicks(13_000);
    try std.testing.expectEqual(@as(u32, 1), node.rx_silent_ticks);
    try std.testing.expectEqual(@as(u32, 1), node.gate_closed_ticks);

    // Receiving a frame before the next tick resets rx_silent_ticks cleanly.
    node.rx_seen_this_tick = true;
    node.gate_open = true;
    node.advanceWatchdogTicks(14_000);
    try std.testing.expectEqual(@as(u32, 0), node.rx_silent_ticks);
    try std.testing.expectEqual(@as(u32, 0), node.gate_closed_ticks);
    try std.testing.expectEqual(@as(u32, 1), node.gate_open_ticks);

    // Same stall immunity for .eof_grace 100ms fast ticks.
    node.child_state = .eof_grace;
    node.eof_grace_ticks = 0;
    node.last_fast_tick_ms = 14_000;
    node.advanceWatchdogTicks(19_000);
    try std.testing.expectEqual(@as(u32, 1), node.eof_grace_ticks);
}

test "handleChildEof enters eof_grace and preserves trailing frame before child exit" {
    const gpa = std.testing.allocator;
    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{ .kind = .xt, .id = "1" },
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(3),
    };
    defer node.deinit();

    var sp = try sys.SocketPair.open();
    defer sp.close();
    const dummy = try std.process.spawn(std.testing.io, .{
        .argv = &.{ "/bin/sh", "-c", "sleep 5" },
        .stdin = .ignore,
        .stdout = .ignore,
        .stderr = .ignore,
        .pgid = 0,
    });
    const dummy_pid = dummy.id orelse return error.SpawnNoPid;
    errdefer {
        posix.kill(-dummy_pid, .KILL) catch {};
        _ = sys.reapBlockingBounded(dummy_pid, 500);
    }

    node.child_fd = sp.parent;
    sp.parent = -1;
    node.child_pid = dummy_pid;
    node.child_state = .running;

    var child_out: wire.StreamBuf = .{};
    defer child_out.deinit(gpa);
    try child_out.pushSuperFrame(gpa, wire.TAG_PING, &.{1});
    try std.testing.expect(child_out.flushToFd(sp.child));
    sys.closeFd(sp.child);
    sp.child = -1;

    const now: u64 = 5_000;
    const read_st = node.child_buf.readFromFd(gpa, node.child_fd.?);
    try std.testing.expectEqual(wire.StreamBuf.ReadStatus.eof, read_st);
    while (try node.child_buf.popLenFrame(gpa, &node.frame_scratch)) {
        _ = node.handleChildFrame(node.frame_scratch.items, now, false);
    }
    try std.testing.expect(node.gate_open);

    node.handleChildEof("read_eof", now);
    try std.testing.expectEqual(ChildState.eof_grace, node.child_state);
    try std.testing.expectEqual(@as(?sys.fd_t, null), node.child_fd);
    try std.testing.expectEqual(@as(u32, 0), node.eof_grace_ticks);

    node.child_pid = null;
    node.child_state = .idle;
    posix.kill(-dummy_pid, .KILL) catch {};
    try std.testing.expect(sys.reapBlockingBounded(dummy_pid, 1000));
}

test "handleBridgePacket forwards worker faults in-band over TAG_FAULT_INJECT" {
    const gpa = std.testing.allocator;
    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{ .kind = .xt, .id = "1" },
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(4),
    };
    defer node.deinit();

    var sp = try sys.SocketPair.open();
    defer sp.close();
    node.child_fd = sp.parent;
    sp.parent = -1;
    node.child_state = .running;

    const payload = "{\"type\":\"freeze_worker\",\"role\":\"procB\",\"duration_ms\":1500}";
    node.handleBridgePacket(payload, 10_000);

    var rx_buf: wire.StreamBuf = .{};
    defer rx_buf.deinit(gpa);
    try std.testing.expectEqual(wire.StreamBuf.ReadStatus.ok, rx_buf.readFromFd(gpa, sp.child));
    var frame: std.ArrayList(u8) = .empty;
    defer frame.deinit(gpa);
    try std.testing.expect(try rx_buf.popLenFrame(gpa, &frame));
    try std.testing.expectEqual(wire.TAG_FAULT_INJECT, frame.items[0]);
    try std.testing.expectEqualStrings(payload, frame.items[1..]);
}

test "beginFinishDeadChild resets crash_streak when gate was open >=10 ticks" {
    const gpa = std.testing.allocator;
    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{ .kind = .xt, .id = "9" },
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(5),
    };
    defer node.deinit();

    const child = try std.process.spawn(std.testing.io, .{
        .argv = &.{ "/bin/sh", "-c", "exit 1" },
        .stdin = .ignore,
        .stdout = .ignore,
        .stderr = .ignore,
        .pgid = 0,
    });
    const pid = child.id orelse return error.SpawnNoPid;
    var tries: usize = 0;
    while (!sys.childExitedPeek(pid) and tries < 200) : (tries += 1) {
        sys.sleepMs(5);
    }
    try std.testing.expect(sys.childExitedPeek(pid));

    node.child_pid = pid;
    node.child_state = .running;
    node.crash_streak = 5;
    node.gate_open_ticks = HEALTHY_GATE_RESET_TICKS;
    const now: u64 = 12_000;
    const st = node.beginFinishDeadChild(pid, false, now);
    try std.testing.expect(st != null);
    try std.testing.expectEqual(@as(u8, 1), node.crash_streak);
    try std.testing.expectEqual(now + 75, node.next_spawn_ms);
}

test "handleChildWriteErr drains trailing rx frame before entering eof_grace" {
    const gpa = std.testing.allocator;
    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{ .kind = .xt, .id = "1" },
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(6),
    };
    defer node.deinit();

    var sp = try sys.SocketPair.open();
    defer sp.close();
    const dummy = try std.process.spawn(std.testing.io, .{
        .argv = &.{ "/bin/sh", "-c", "sleep 5" },
        .stdin = .ignore,
        .stdout = .ignore,
        .stderr = .ignore,
        .pgid = 0,
    });
    const dummy_pid = dummy.id orelse return error.SpawnNoPid;
    errdefer {
        posix.kill(-dummy_pid, .KILL) catch {};
        _ = sys.reapBlockingBounded(dummy_pid, 500);
    }

    node.child_fd = sp.parent;
    sp.parent = -1;
    node.child_pid = dummy_pid;
    node.child_state = .running;

    var child_out: wire.StreamBuf = .{};
    defer child_out.deinit(gpa);
    try child_out.pushSuperFrame(gpa, wire.TAG_PING, &.{1});
    try std.testing.expect(child_out.flushToFd(sp.child));
    sys.closeFd(sp.child);
    sp.child = -1;

    const now: u64 = 8_000;
    node.handleChildWriteErr("peer_write_err", now);
    try std.testing.expect(node.gate_open);
    try std.testing.expectEqual(ChildState.eof_grace, node.child_state);
    try std.testing.expectEqual(@as(?sys.fd_t, null), node.child_fd);

    node.child_pid = null;
    node.child_state = .idle;
    posix.kill(-dummy_pid, .KILL) catch {};
    try std.testing.expect(sys.reapBlockingBounded(dummy_pid, 1000));
}

test "beginKillChild preserves kill_wait_ticks and cleanupNodeIpcDirs respects active node flock" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = io,
        .environ_map = undefined,
        .cfg = .{ .kind = .xt, .id = "9" },
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(7),
    };
    defer node.deinit();

    // Verify shutdown budget alignment: EOF grace >= 2.2s (22x100ms), SIGTERM wait >= 2.0s.
    try std.testing.expect(CHILD_EOF_GRACE_TICKS >= 22);
    try std.testing.expect(CHILD_SIGTERM_WAIT_MS >= 2_000);

    // Repeated beginKillChild while already .killing must NOT reset kill_wait_ticks.
    const dummy = try std.process.spawn(io, .{
        .argv = &.{ "/bin/sh", "-c", "sleep 5" },
        .stdin = .ignore,
        .stdout = .ignore,
        .stderr = .ignore,
        .pgid = 0,
    });
    const dummy_pid = dummy.id orelse return error.SpawnNoPid;
    node.child_pid = dummy_pid;
    node.child_state = .killing;
    node.kill_wait_ticks = 3;
    node.beginKillChild(1000, 13_500);
    if (node.child_state == .killing) {
        try std.testing.expectEqual(@as(u32, 3), node.kill_wait_ticks);
    }
    node.stopChildGraceful();
    try std.testing.expectEqual(ChildState.idle, node.child_state);
    try std.testing.expectEqual(@as(?sys.pid_t, null), node.child_pid);

    // While node flock is held, spawnChild refuses with NodeLockHeld and cleanupNodeIpcDirs leaves tempdir intact.
    const pid = c.getpid();
    var dir_buf: [64]u8 = undefined;
    const dir_name = try std.fmt.bufPrint(&dir_buf, "mxt-demo-9-test-{d}", .{pid});
    var tmp = try std.Io.Dir.openDirAbsolute(io, "/tmp", .{});
    defer tmp.close(io);
    try tmp.createDirPath(io, dir_name);
    defer tmp.deleteTree(io, dir_name) catch {};

    const lock_path: [:0]const u8 = "/tmp/mxt-lock-xt-9.lock";
    const lock_fd = try posix.openat(posix.AT.FDCWD, lock_path, .{
        .ACCMODE = .RDWR,
        .CREAT = true,
        .CLOEXEC = true,
    }, 0o644);
    var lock_open = true;
    defer if (lock_open) sys.closeFd(lock_fd);
    defer _ = c.unlink(lock_path.ptr);
    const flock_fn = struct {
        extern "c" fn flock(fd: sys.fd_t, op: c_int) c_int;
    }.flock;
    try std.testing.expectEqual(@as(c_int, 0), flock_fn(lock_fd, 2 | 4)); // LOCK_EX | LOCK_NB

    try std.testing.expectError(error.NodeLockHeld, node.spawnChild());
    node.cleanupNodeIpcDirs();
    var kept = try tmp.openDir(io, dir_name, .{});
    kept.close(io);

    // Once flock is released, cleanupNodeIpcDirs sweeps the stale tempdir cleanly.
    sys.closeFd(lock_fd);
    lock_open = false;
    node.cleanupNodeIpcDirs();
    try std.testing.expectError(error.FileNotFound, tmp.openDir(io, dir_name, .{}));
}

test "peer TX caps, strict admission rule, and UART retry backoff" {
    try std.testing.expect(SuperNode.canQueuePeerBytes(0, wire.MAX_FRAME_BYTES, XT_PEER_TX_CAP_BYTES));
    try std.testing.expect(SuperNode.canQueuePeerBytes(1024, 1024, XT_PEER_TX_CAP_BYTES));
    try std.testing.expect(!SuperNode.canQueuePeerBytes(XT_PEER_TX_CAP_BYTES - 10, 100, XT_PEER_TX_CAP_BYTES));
    try std.testing.expect(SuperNode.canQueuePeerBytes(FT_PEER_TX_CAP_BYTES - 100, 100, FT_PEER_TX_CAP_BYTES));
    try std.testing.expect(!SuperNode.canQueuePeerBytes(FT_PEER_TX_CAP_BYTES - 100, 101, FT_PEER_TX_CAP_BYTES));

    var streak: u8 = 0;
    try std.testing.expectEqual(@as(u64, 50), SuperNode.nextUartRetryDelayMs(&streak));
    try std.testing.expectEqual(@as(u64, 250), SuperNode.nextUartRetryDelayMs(&streak));
    try std.testing.expectEqual(@as(u64, 1_000), SuperNode.nextUartRetryDelayMs(&streak));
    try std.testing.expectEqual(@as(u64, 1_000), SuperNode.nextUartRetryDelayMs(&streak));
}

test "peripheral queues drop frames while powered off, guard by kind, and clear on beginKillChild" {
    const gpa = std.testing.allocator;
    const xt_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var xt_node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{ .kind = .xt, .id = "1" },
        .bridge_udp_fd = xt_udp,
        .prng = std.Random.DefaultPrng.init(8),
    };
    defer xt_node.deinit();

    // While child_state is .idle (powered off), incoming IMU/RF commands are dropped.
    xt_node.handleBridgePacket("{\"type\":\"imu\",\"tick\":1}", 100);
    xt_node.handleBridgePacket("{\"type\":\"command\",\"mode\":1}", 100);
    xt_node.handleBridgePacket("{\"type\":\"issue_maneuver\",\"mode\":1}", 100);
    try std.testing.expectEqual(@as(usize, 0), xt_node.latest_imu_len);
    try std.testing.expectEqual(@as(usize, 0), xt_node.rf_cmd_queue.items.len);
    try std.testing.expectEqual(@as(usize, 0), xt_node.ft_cmd_queue.items.len);

    // While .running on .xt, Xt packets enqueue while Ft commands are ignored; beginKillChild clears queues.
    xt_node.child_state = .running;
    xt_node.handleBridgePacket("{\"type\":\"imu\",\"tick\":2}", 200);
    xt_node.handleBridgePacket("{\"type\":\"command\",\"mode\":2}", 200);
    xt_node.handleBridgePacket("{\"type\":\"issue_maneuver\",\"mode\":2}", 200);
    try std.testing.expect(xt_node.latest_imu_len > 0);
    try std.testing.expectEqual(@as(usize, 1), xt_node.rf_cmd_queue.items.len);
    try std.testing.expectEqual(@as(usize, 0), xt_node.ft_cmd_queue.items.len);

    xt_node.beginKillChild(3000, 300);
    try std.testing.expectEqual(@as(usize, 0), xt_node.latest_imu_len);
    try std.testing.expectEqual(@as(usize, 0), xt_node.rf_cmd_queue.items.len);
    try std.testing.expectEqual(@as(usize, 0), xt_node.ft_cmd_queue.items.len);

    // Symmetric test for .ft node: accepts Ft commands only when .running and ignores Xt IMU/RF commands.
    const ft_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var ft_node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{ .kind = .ft, .id = "1" },
        .bridge_udp_fd = ft_udp,
        .prng = std.Random.DefaultPrng.init(88),
    };
    defer ft_node.deinit();

    ft_node.handleBridgePacket("{\"type\":\"issue_maneuver\",\"mode\":1}", 100);
    try std.testing.expectEqual(@as(usize, 0), ft_node.ft_cmd_queue.items.len);

    ft_node.child_state = .running;
    ft_node.handleBridgePacket("{\"type\":\"imu\",\"tick\":3}", 200);
    ft_node.handleBridgePacket("{\"type\":\"command\",\"mode\":3}", 200);
    ft_node.handleBridgePacket("{\"type\":\"issue_maneuver\",\"mode\":3}", 200);
    try std.testing.expectEqual(@as(usize, 0), ft_node.latest_imu_len);
    try std.testing.expectEqual(@as(usize, 0), ft_node.rf_cmd_queue.items.len);
    try std.testing.expectEqual(@as(usize, 1), ft_node.ft_cmd_queue.items.len);

    ft_node.beginKillChild(3000, 300);
    try std.testing.expectEqual(@as(usize, 0), ft_node.ft_cmd_queue.items.len);
}

test "formatFaultJson escapes quotes, backslashes, control chars and truncates safely" {
    var buf: [512]u8 = undefined;
    const msg = SuperNode.formatFaultJson(
        &buf,
        "1",
        "child_spawn_failed",
        "bad \"quote\" \\ path\nline2\t\x07end",
    ) orelse return error.ExpectedJson;

    const Parsed = struct {
        type: []const u8,
        from: []const u8,
        kind: []const u8,
        detail: []const u8,
    };
    const parsed = try std.json.parseFromSlice(Parsed, std.testing.allocator, msg, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("fault", parsed.value.type);
    try std.testing.expectEqualStrings("1", parsed.value.from);
    try std.testing.expectEqualStrings("child_spawn_failed", parsed.value.kind);
    try std.testing.expectEqualStrings("bad \"quote\" \\ path\nline2\t\x07end", parsed.value.detail);

    // Long detail exceeding 512 bytes must still produce valid JSON instead of dropping the packet.
    var long_detail: [700]u8 = undefined;
    @memset(&long_detail, '"');
    const long_msg = SuperNode.formatFaultJson(&buf, "2", "supervisor_fatal", &long_detail) orelse return error.ExpectedJson;
    const long_parsed = try std.json.parseFromSlice(Parsed, std.testing.allocator, long_msg, .{});
    defer long_parsed.deinit();
    try std.testing.expectEqualStrings("supervisor_fatal", long_parsed.value.kind);
    try std.testing.expect(long_parsed.value.detail.len > 0);
}

test "beginKillChild closes TCP peers, clears inbounds, keeps UART fd, and resets fault timers" {
    const gpa = std.testing.allocator;
    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{ .kind = .xt, .id = "1" },
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(9),
    };
    defer node.deinit();

    const tcp_sp = try sys.SocketPair.open();
    defer sys.closeFd(tcp_sp.child);
    const uart_sp = try sys.SocketPair.open();
    defer sys.closeFd(uart_sp.child);
    const inb_sp = try sys.SocketPair.open();
    defer sys.closeFd(inb_sp.child);

    var tcp_peer = PeerLink{
        .id = "2",
        .kind = .{ .tcp = .{ .ip = .{ 127, 0, 0, 1 }, .port = 32402 } },
        .fd = tcp_sp.parent,
        .cut_until_ms = 99_999,
        .next_retry_ms = 55_555,
    };
    try tcp_peer.buf.pushLenFrame(gpa, "stale-tcp");
    try node.peers.append(gpa, tcp_peer);

    var uart_peer = PeerLink{
        .id = "3",
        .kind = .{ .uart = .{ .path = "/dev/null", .baud = 921600 } },
        .fd = uart_sp.parent,
        .cut_until_ms = 88_888,
    };
    try uart_peer.buf.pushLenFrame(gpa, "stale-uart");
    try node.peers.append(gpa, uart_peer);

    try node.inbounds.append(gpa, .{ .fd = inb_sp.parent, .last_rx_ms = 100 });

    node.cut_all_until_ms = 50_000;
    node.drop_pct = 50;
    node.drop_until_ms = 50_000;
    node.corrupt_out_crc_until_ms = 50_000;
    node.rogue_out_until_ms = 50_000;

    node.beginKillChild(1000, 1000);

    // TCP peer socket closed & retry/cut cleared.
    try std.testing.expectEqual(@as(?sys.fd_t, null), node.peers.items[0].fd);
    try std.testing.expectEqual(@as(u64, 0), node.peers.items[0].cut_until_ms);
    try std.testing.expectEqual(@as(u64, 0), node.peers.items[0].next_retry_ms);
    try std.testing.expectEqual(@as(usize, 0), node.peers.items[0].buf.txLen());

    // UART peer fd stays open, but queued bytes and cut timer are cleared.
    try std.testing.expect(node.peers.items[1].fd != null);
    try std.testing.expectEqual(@as(u64, 0), node.peers.items[1].cut_until_ms);
    try std.testing.expectEqual(@as(usize, 0), node.peers.items[1].buf.txLen());

    // Inbound sockets drained & all global fault timers cleared.
    try std.testing.expectEqual(@as(usize, 0), node.inbounds.items.len);
    try std.testing.expectEqual(@as(u64, 0), node.cut_all_until_ms);
    try std.testing.expectEqual(@as(u8, 0), node.drop_pct);
    try std.testing.expectEqual(@as(u64, 0), node.drop_until_ms);
    try std.testing.expectEqual(@as(u64, 0), node.corrupt_out_crc_until_ms);
    try std.testing.expectEqual(@as(u64, 0), node.rogue_out_until_ms);
}

test "formatChildExitDetail decodes Rust fatal exit codes and preserves generic statuses" {
    var buf: [128]u8 = undefined;
    try std.testing.expectEqualStrings(
        "pid=100 exit=70 (poll_timeout)",
        SuperNode.formatChildExitDetail(&buf, 100, .{ .exited = 70 }),
    );
    try std.testing.expectEqualStrings(
        "pid=101 exit=71 (health_timeout)",
        SuperNode.formatChildExitDetail(&buf, 101, .{ .exited = 71 }),
    );
    try std.testing.expectEqualStrings(
        "pid=102 exit=72 (crash_loop)",
        SuperNode.formatChildExitDetail(&buf, 102, .{ .exited = 72 }),
    );
    try std.testing.expectEqualStrings(
        "pid=103 exit=73 (close_timeout)",
        SuperNode.formatChildExitDetail(&buf, 103, .{ .exited = 73 }),
    );
    try std.testing.expectEqualStrings(
        "pid=104 exit=74 (link_io_error)",
        SuperNode.formatChildExitDetail(&buf, 104, .{ .exited = 74 }),
    );
    try std.testing.expectEqualStrings(
        "pid=105 exit=1",
        SuperNode.formatChildExitDetail(&buf, 105, .{ .exited = 1 }),
    );
    try std.testing.expectEqualStrings(
        "pid=106 sig=9",
        SuperNode.formatChildExitDetail(&buf, 106, .{ .signaled = 9 }),
    );
}

test "drainChildRx handles write failure non-recursively and still forwards trailing TAG_OUT_SEND" {
    const gpa = std.testing.allocator;
    const out_rx = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    defer sys.closeFd(out_rx);
    var out_sa: posix.sockaddr.in = undefined;
    var out_len: posix.socklen_t = @sizeOf(posix.sockaddr.in);
    try std.testing.expectEqual(@as(c_int, 0), c.getsockname(out_rx, @ptrCast(&out_sa), &out_len));
    const out_port = std.mem.bigToNative(u16, out_sa.port);

    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{ .kind = .xt, .id = "1", .out_addr = .{ .ip = .{ 127, 0, 0, 1 }, .port = out_port } },
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(11),
    };
    defer node.deinit();

    var sp = try sys.SocketPair.open();
    defer if (sp.child >= 0) sys.closeFd(sp.child);

    // Queue TAG_PING followed by TAG_OUT_SEND from child, then shut down parent's write side
    // so parent's PONG write fails with EPIPE while parent can still read both queued frames.
    var child_tx: wire.StreamBuf = .{};
    defer child_tx.deinit(gpa);
    try child_tx.pushSuperFrame(gpa, wire.TAG_PING, &.{1});
    const trailing_fault = "{\"type\":\"fault\",\"from\":\"1\",\"kind\":\"supervisor_fatal\",\"detail\":\"nonrec\"}";
    try child_tx.pushSuperFrame(gpa, wire.TAG_OUT_SEND, trailing_fault);
    try std.testing.expect(child_tx.flushToFd(sp.child));
    _ = c.shutdown(sp.parent, posix.SHUT.WR);

    node.child_fd = sp.parent;
    sp.parent = -1;
    node.child_state = .running;

    const st = node.drainChildRx(node.child_fd.?, 1000, true);
    try std.testing.expectEqual(wire.StreamBuf.ReadStatus.eof, st);
    try std.testing.expectEqual(@as(?sys.fd_t, null), node.child_fd);

    var pfd: [1]posix.pollfd = .{.{ .fd = out_rx, .events = posix.POLL.IN, .revents = 0 }};
    _ = try posix.poll(&pfd, 200);
    var pkt_buf: [512]u8 = undefined;
    const pkt = sys.udpRecv(out_rx, &pkt_buf) orelse return error.MissingForwardedFault;
    try std.testing.expectEqualStrings(trailing_fault, pkt);
}

test "stopChildGraceful drains TAG_OUT_SEND before closing child socket" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const out_rx = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    defer sys.closeFd(out_rx);
    var out_sa: posix.sockaddr.in = undefined;
    var out_len: posix.socklen_t = @sizeOf(posix.sockaddr.in);
    try std.testing.expectEqual(@as(c_int, 0), c.getsockname(out_rx, @ptrCast(&out_sa), &out_len));
    const out_port = std.mem.bigToNative(u16, out_sa.port);

    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = io,
        .environ_map = undefined,
        .cfg = .{ .kind = .xt, .id = "1", .out_addr = .{ .ip = .{ 127, 0, 0, 1 }, .port = out_port } },
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(12),
    };
    defer node.deinit();

    var sp = try sys.SocketPair.open();
    defer if (sp.child >= 0) sys.closeFd(sp.child);

    var child_tx: wire.StreamBuf = .{};
    defer child_tx.deinit(gpa);
    const shutdown_fault = "{\"type\":\"fault\",\"from\":\"1\",\"kind\":\"supervisor_fatal\",\"detail\":\"close_timeout\"}";
    try child_tx.pushSuperFrame(gpa, wire.TAG_OUT_SEND, shutdown_fault);
    try std.testing.expect(child_tx.flushToFd(sp.child));

    const dummy = try std.process.spawn(io, .{
        .argv = &.{ "/bin/sh", "-c", "sleep 5" },
        .stdin = .ignore,
        .stdout = .ignore,
        .stderr = .ignore,
        .pgid = 0,
    });
    const dummy_pid = dummy.id orelse return error.SpawnNoPid;
    node.child_pid = dummy_pid;
    node.child_fd = sp.parent;
    sp.parent = -1;
    node.child_state = .running;

    node.stopChildGraceful();
    try std.testing.expectEqual(ChildState.idle, node.child_state);
    try std.testing.expectEqual(@as(?sys.fd_t, null), node.child_fd);

    var pfd: [1]posix.pollfd = .{.{ .fd = out_rx, .events = posix.POLL.IN, .revents = 0 }};
    _ = try posix.poll(&pfd, 200);
    var pkt_buf: [512]u8 = undefined;
    const pkt = sys.udpRecv(out_rx, &pkt_buf) orelse return error.MissingShutdownFault;
    try std.testing.expectEqualStrings(shutdown_fault, pkt);
}

test "kill_node clears stale pending_disk_fault" {
    const gpa = std.testing.allocator;
    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{ .kind = .ft, .id = "1" },
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(13),
    };
    defer node.deinit();

    node.handleBridgePacket("{\"type\":\"wipe_sqlite\",\"restart_ms\":3000}", 100);
    try std.testing.expectEqual(DiskFault.wipe, node.pending_disk_fault);

    node.handleBridgePacket("{\"type\":\"kill_node\",\"restart_ms\":1000}", 200);
    try std.testing.expectEqual(DiskFault.none, node.pending_disk_fault);
}

test "beginFinishDeadChild drains trailing TAG_OUT_SEND before closing child socket" {
    const gpa = std.testing.allocator;
    const out_rx = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    defer sys.closeFd(out_rx);
    var out_sa: posix.sockaddr.in = undefined;
    var out_len: posix.socklen_t = @sizeOf(posix.sockaddr.in);
    try std.testing.expectEqual(@as(c_int, 0), c.getsockname(out_rx, @ptrCast(&out_sa), &out_len));
    const out_port = std.mem.bigToNative(u16, out_sa.port);

    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{ .kind = .xt, .id = "1", .out_addr = .{ .ip = .{ 127, 0, 0, 1 }, .port = out_port } },
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(14),
    };
    defer node.deinit();

    var sp = try sys.SocketPair.open();
    defer if (sp.child >= 0) sys.closeFd(sp.child);

    var child_tx: wire.StreamBuf = .{};
    defer child_tx.deinit(gpa);
    const fatal_fault = "{\"type\":\"fault\",\"from\":\"1\",\"kind\":\"supervisor_fatal\",\"detail\":\"fast_exit\"}";
    try child_tx.pushSuperFrame(gpa, wire.TAG_OUT_SEND, fatal_fault);
    try std.testing.expect(child_tx.flushToFd(sp.child));
    sys.closeFd(sp.child);
    sp.child = -1;

    const child = try std.process.spawn(std.testing.io, .{
        .argv = &.{ "/bin/sh", "-c", "exit 1" },
        .stdin = .ignore,
        .stdout = .ignore,
        .stderr = .ignore,
        .pgid = 0,
    });
    const pid = child.id orelse return error.SpawnNoPid;
    var tries: usize = 0;
    while (!sys.childExitedPeek(pid) and tries < 200) : (tries += 1) {
        sys.sleepMs(5);
    }
    try std.testing.expect(sys.childExitedPeek(pid));

    node.child_pid = pid;
    node.child_fd = sp.parent;
    sp.parent = -1;
    node.child_state = .running;

    const st = node.beginFinishDeadChild(pid, false, 15_000);
    try std.testing.expect(st != null);
    try std.testing.expectEqual(@as(?sys.fd_t, null), node.child_fd);

    var pfd: [1]posix.pollfd = .{.{ .fd = out_rx, .events = posix.POLL.IN, .revents = 0 }};
    _ = try posix.poll(&pfd, 200);
    var pkt_buf: [512]u8 = undefined;
    const pkt = sys.udpRecv(out_rx, &pkt_buf) orelse return error.MissingFatalFault;
    try std.testing.expectEqualStrings(fatal_fault, pkt);
}

test "serviceInbounds and drainUartRx drain all frames without stalling when child_fd is null" {
    const gpa = std.testing.allocator;
    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{ .kind = .xt, .id = "1" },
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(15),
    };
    defer node.deinit();
    try std.testing.expectEqual(@as(?sys.fd_t, null), node.child_fd);

    // 1. Two inbound TCP sockets: first sends 3 frames and closes (EOF), second sends 2 frames and closes.
    var inb1_sp = try sys.SocketPair.open();
    defer if (inb1_sp.child >= 0) sys.closeFd(inb1_sp.child);
    var inb2_sp = try sys.SocketPair.open();
    defer if (inb2_sp.child >= 0) sys.closeFd(inb2_sp.child);

    var tx: wire.StreamBuf = .{};
    defer tx.deinit(gpa);
    try tx.pushLenFrame(gpa, "\x012frame-a");
    try tx.pushLenFrame(gpa, "\x012frame-b");
    try tx.pushLenFrame(gpa, "\x012frame-c");
    try std.testing.expect(tx.flushToFd(inb1_sp.child));
    sys.closeFd(inb1_sp.child);
    inb1_sp.child = -1;

    tx.clear();
    try tx.pushLenFrame(gpa, "\x013frame-d");
    try tx.pushLenFrame(gpa, "\x013frame-e");
    try std.testing.expect(tx.flushToFd(inb2_sp.child));
    sys.closeFd(inb2_sp.child);
    inb2_sp.child = -1;

    try node.inbounds.append(gpa, .{ .fd = inb1_sp.parent, .last_rx_ms = 1000, .pfd_idx = 0 });
    inb1_sp.parent = -1;
    try node.inbounds.append(gpa, .{ .fd = inb2_sp.parent, .last_rx_ms = 1000, .pfd_idx = 1 });
    inb2_sp.parent = -1;

    const pfds: [2]posix.pollfd = .{
        .{ .fd = node.inbounds.items[0].fd, .events = posix.POLL.IN, .revents = posix.POLL.IN | posix.POLL.HUP },
        .{ .fd = node.inbounds.items[1].fd, .events = posix.POLL.IN, .revents = posix.POLL.IN | posix.POLL.HUP },
    };
    node.serviceInbounds(&pfds, 1100);
    // Both EOF'd inbound sockets must be fully drained and closed in a single pass.
    try std.testing.expectEqual(@as(usize, 0), node.inbounds.items.len);

    // 2. UART peer sends 3 COBS frames while child_fd is null -> drains all 3 without closing fd.
    var uart_sp = try sys.SocketPair.open();
    defer sys.closeFd(uart_sp.child);
    var uart_tx: wire.StreamBuf = .{};
    defer uart_tx.deinit(gpa);
    try uart_tx.pushUartFrame(gpa, "uart-1");
    try uart_tx.pushUartFrame(gpa, "uart-2");
    try uart_tx.pushUartFrame(gpa, "uart-3");
    try std.testing.expect(uart_tx.flushToFd(uart_sp.child));

    var uart_peer = PeerLink{
        .id = "2",
        .kind = .{ .uart = .{ .path = "/dev/null", .baud = 921600 } },
        .fd = uart_sp.parent,
    };
    uart_sp.parent = -1;
    defer uart_peer.deinit(gpa);

    try std.testing.expect(node.drainUartRx(&uart_peer, uart_peer.fd.?, 1200));
    try std.testing.expect(uart_peer.fd != null);
    try std.testing.expectEqual(@as(usize, 0), uart_peer.buf.rxLen());
}

test "PeerLink closeOnError escalates UART backoff and enforces TCP retry cooldown" {
    const gpa = std.testing.allocator;

    var uart_peer = PeerLink{
        .id = "2",
        .kind = .{ .uart = .{ .path = "/dev/null", .baud = 921600 } },
    };
    defer uart_peer.deinit(gpa);

    uart_peer.closeOnError(gpa, 1_000);
    try std.testing.expectEqual(@as(u8, 1), uart_peer.uart_fail_streak);
    try std.testing.expectEqual(@as(u64, 1_050), uart_peer.next_retry_ms);

    uart_peer.closeOnError(gpa, 1_050);
    try std.testing.expectEqual(@as(u8, 2), uart_peer.uart_fail_streak);
    try std.testing.expectEqual(@as(u64, 1_300), uart_peer.next_retry_ms);

    uart_peer.closeOnError(gpa, 1_300);
    try std.testing.expectEqual(@as(u8, 2), uart_peer.uart_fail_streak);
    try std.testing.expectEqual(@as(u64, 2_300), uart_peer.next_retry_ms);

    // Clean close resets the streak.
    uart_peer.close(gpa);
    try std.testing.expectEqual(@as(u8, 0), uart_peer.uart_fail_streak);

    var tcp_peer = PeerLink{
        .id = "3",
        .kind = .{ .tcp = .{ .ip = .{ 127, 0, 0, 1 }, .port = 32403 } },
        .next_retry_ms = 500,
    };
    defer tcp_peer.deinit(gpa);

    tcp_peer.closeOnError(gpa, 1_000);
    try std.testing.expectEqual(@as(u64, 1_050), tcp_peer.next_retry_ms);
}

test "outSendDest routes Xt fault frames directly to director_addr and control frames to out_addr" {
    const gpa = std.testing.allocator;
    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    const out_addr: sys.SockAddrV4 = .{ .ip = .{ 127, 0, 0, 1 }, .port = 49100 };
    const dir_addr: sys.SockAddrV4 = .{ .ip = .{ 127, 0, 0, 1 }, .port = 49300 };
    var xt_node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{ .kind = .xt, .id = "1", .out_addr = out_addr, .director_addr = dir_addr },
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(1),
    };
    defer xt_node.deinit();

    const fault_json = "{\"type\":\"fault\",\"from\":\"1\",\"kind\":\"supervisor_fatal\",\"detail\":\"boom\"}";
    const ctrl_json = "{\"type\":\"control\",\"from\":\"1\",\"run\":\"r1\",\"seq\":1}";
    try std.testing.expectEqual(dir_addr, xt_node.outSendDest(fault_json));
    try std.testing.expectEqual(out_addr, xt_node.outSendDest(ctrl_json));

    const ft_out: sys.SockAddrV4 = .{ .ip = .{ 127, 0, 0, 1 }, .port = 49200 };
    const ft_bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var ft_node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{ .kind = .ft, .id = "1", .out_addr = ft_out, .director_addr = dir_addr },
        .bridge_udp_fd = ft_bridge_udp,
        .prng = std.Random.DefaultPrng.init(2),
    };
    defer ft_node.deinit();
    try std.testing.expectEqual(ft_out, ft_node.outSendDest(fault_json));
}

test "rotateLogFileAt rotates oversize log in place to .1 and preserves O_APPEND fd" {
    const pid = c.getpid();
    var p_buf: [96]u8 = @splat(0);
    var b_buf: [98]u8 = @splat(0);
    const p_s = try std.fmt.bufPrint(p_buf[0 .. p_buf.len - 1], "/tmp/mxt_super_rot_{d}.log", .{pid});
    p_buf[p_s.len] = 0;
    const path_z: [:0]const u8 = p_buf[0..p_s.len :0];
    const b_s = try std.fmt.bufPrint(b_buf[0 .. b_buf.len - 1], "{s}.1", .{p_s});
    b_buf[b_s.len] = 0;
    const backup_z: [:0]const u8 = b_buf[0..b_s.len :0];
    _ = c.unlink(path_z.ptr);
    _ = c.unlink(backup_z.ptr);
    defer {
        _ = c.unlink(path_z.ptr);
        _ = c.unlink(backup_z.ptr);
    }

    const fd = try posix.openat(posix.AT.FDCWD, path_z, .{
        .ACCMODE = .RDWR,
        .CREAT = true,
        .TRUNC = true,
        .APPEND = true,
        .CLOEXEC = true,
    }, 0o644);
    defer sys.closeFd(fd);

    try std.testing.expectEqual(@as(isize, 10), c.write(fd, "0123456789", 10));
    try std.testing.expectEqual(sys.RotateStatus.rotated, SuperNode.rotateLogFileAt(p_s, 10));
    try std.testing.expectEqual(@as(?u64, 10), sys.getFileSize(backup_z));
    try std.testing.expectEqual(@as(?u64, 0), sys.getFileSize(path_z));

    try std.testing.expectEqual(@as(isize, 5), c.write(fd, "after", 5));
    try std.testing.expectEqual(@as(?u64, 5), sys.getFileSize(path_z));
}

test "pgroup_drain_timeout releases wait to idle without fatal exit and resets last_slow_tick_ms" {
    const gpa = std.testing.allocator;
    const prev_stop = sys.stop_requested.load(.acquire);
    defer sys.stop_requested.store(prev_stop, .release);
    sys.stop_requested.store(false, .release);

    const fault_rx = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    defer sys.closeFd(fault_rx);
    var sa: posix.sockaddr.in = undefined;
    var slen: posix.socklen_t = @sizeOf(posix.sockaddr.in);
    try std.testing.expectEqual(@as(c_int, 0), c.getsockname(fault_rx, @ptrCast(&sa), &slen));
    const fault_port = std.mem.bigToNative(u16, sa.port);

    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{
            .kind = .xt,
            .id = "9",
            .out_addr = .{ .ip = .{ 127, 0, 0, 1 }, .port = fault_port },
            .director_addr = .{ .ip = .{ 127, 0, 0, 1 }, .port = fault_port },
        },
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(21),
    };
    defer node.deinit();

    const getpgrp_fn = struct {
        extern "c" fn getpgrp() sys.pid_t;
    }.getpgrp;

    // Entering .draining_pgroup or .killing resets last_slow_tick_ms to `now`.
    node.last_slow_tick_ms = 1_000;
    node.beginKillChild(1000, 5_500);
    // Use a separate live dummy child to verify beginKillChild's .killing transition timing.
    node.child_state = .idle;
    node.child_pid = null;
    const sleeper = try std.process.spawn(std.testing.io, .{
        .argv = &.{ "/bin/sh", "-c", "sleep 5" },
        .stdin = .ignore,
        .stdout = .ignore,
        .stderr = .ignore,
        .pgid = 0,
    });
    const sleeper_pid = sleeper.id orelse return error.SpawnNoPid;
    node.child_pid = sleeper_pid;
    node.child_state = .running;
    node.last_slow_tick_ms = 1_000;
    node.beginKillChild(1000, 6_000);
    if (node.child_state == .killing) {
        try std.testing.expectEqual(@as(u64, 6_000), node.last_slow_tick_ms);
        try std.testing.expectEqual(@as(u64, 6_000), node.last_kill_sig_ms);
    }
    node.stopChildGraceful();

    // Simulate a live pgid (our own pgroup) hitting PGROUP_DRAIN_TIMEOUT_TICKS.
    node.draining_pgid = getpgrp_fn();
    node.child_state = .draining_pgroup;
    node.pgroup_drain_ticks = PGROUP_DRAIN_TIMEOUT_TICKS;
    try std.testing.expect(node.stepChildLifecycle(10_000));
    try std.testing.expectEqual(ChildState.idle, node.child_state);
    try std.testing.expectEqual(@as(sys.pid_t, 0), node.draining_pgid);
    try std.testing.expectEqual(@as(u32, 0), node.pgroup_drain_ticks);
    try std.testing.expect(!node.fatal_exit);
    try std.testing.expect(!sys.stop_requested.load(.acquire));

    var pfd: [1]posix.pollfd = .{.{ .fd = fault_rx, .events = posix.POLL.IN, .revents = 0 }};
    _ = try posix.poll(&pfd, 200);
    var buf: [512]u8 = undefined;
    const pkt = sys.udpRecv(fault_rx, &buf) orelse return error.MissingPgroupTimeoutFault;
    try std.testing.expect(std.mem.indexOf(u8, pkt, "\"kind\":\"pgroup_drain_timeout\"") != null);
}

test "child_kill_timeout keeps standalone node alive with rate-limited alerts and exits when supervised" {
    const gpa = std.testing.allocator;
    const prev_stop = sys.stop_requested.load(.acquire);
    defer sys.stop_requested.store(prev_stop, .release);
    sys.stop_requested.store(false, .release);

    const fault_rx = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    defer sys.closeFd(fault_rx);
    var sa: posix.sockaddr.in = undefined;
    var slen: posix.socklen_t = @sizeOf(posix.sockaddr.in);
    try std.testing.expectEqual(@as(c_int, 0), c.getsockname(fault_rx, @ptrCast(&sa), &slen));
    const fault_port = std.mem.bigToNative(u16, sa.port);

    // Use a stopped child as a stand-in for an unreapable process; verify our throttling & state transitions.
    // Note: SIGKILL kills even a stopped child, so test the timeout branch when child_pid is a live
    // child whose pgroup != our pgroup? No — use a forked/spawned child only after verifying we won't
    // actually kill our own test process; instead use a child that hasn't exited yet and inspect
    // throttled kill_sig timestamps before timeout, then test timeout with a fresh child.
    const child = try std.process.spawn(std.testing.io, .{
        .argv = &.{ "/bin/sh", "-c", "sleep 5" },
        .stdin = .ignore,
        .stdout = .ignore,
        .stderr = .ignore,
        .pgid = 0,
    });
    const child_pid = child.id orelse return error.SpawnNoPid;

    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{
            .kind = .xt,
            .id = "9",
            .parent_fd = null,
            .out_addr = .{ .ip = .{ 127, 0, 0, 1 }, .port = fault_port },
            .director_addr = .{ .ip = .{ 127, 0, 0, 1 }, .port = fault_port },
        },
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(22),
    };
    defer node.deinit();

    // 1. Standalone (parent_fd == null) at kill_wait_ticks == CHILD_KILL_TIMEOUT_TICKS:
    //    must stay alive, emit rate-limited fault, and throttle SIGKILL retries.
    node.child_pid = child_pid;
    node.child_state = .killing;
    node.kill_wait_ticks = CHILD_KILL_TIMEOUT_TICKS;
    node.last_kill_sig_ms = 20_000;
    try std.testing.expect(node.stepChildLifecycle(20_100));
    try std.testing.expect(!node.fatal_exit);
    try std.testing.expect(!sys.stop_requested.load(.acquire));
    try std.testing.expectEqual(@as(u64, 20_100), node.last_kill_timeout_alert_ms);
    // last_kill_sig_ms must NOT advance within CHILD_KILL_RETRY_MS (250ms).
    try std.testing.expectEqual(@as(u64, 20_000), node.last_kill_sig_ms);

    var pfd1: [1]posix.pollfd = .{.{ .fd = fault_rx, .events = posix.POLL.IN, .revents = 0 }};
    _ = try posix.poll(&pfd1, 200);
    var buf: [512]u8 = undefined;
    const pkt1 = sys.udpRecv(fault_rx, &buf) orelse return error.MissingKillTimeoutFault;
    try std.testing.expect(std.mem.indexOf(u8, pkt1, "\"kind\":\"child_kill_timeout\"") != null);

    // Next poll within 10s must NOT spam another child_kill_timeout alert.
    if (node.child_state == .killing) {
        try std.testing.expect(node.stepChildLifecycle(20_200));
        try std.testing.expect(sys.udpRecv(fault_rx, &buf) == null);
    }

    // Wait for the SIGKILLed child or clean it up before testing supervised mode.
    node.stopChildGraceful();

    // 2. Supervised (parent_fd != null) at kill_wait_ticks == CHILD_KILL_TIMEOUT_TICKS:
    //    must set fatal_exit and stop_requested.
    const child2 = try std.process.spawn(std.testing.io, .{
        .argv = &.{ "/bin/sh", "-c", "sleep 5" },
        .stdin = .ignore,
        .stdout = .ignore,
        .stderr = .ignore,
        .pgid = 0,
    });
    const child2_pid = child2.id orelse return error.SpawnNoPid;
    node.cfg.parent_fd = 999; // non-null marker; avoid closing bogus fd by clearing in defer
    defer node.cfg.parent_fd = null;
    node.child_pid = child2_pid;
    node.child_state = .killing;
    node.kill_wait_ticks = CHILD_KILL_TIMEOUT_TICKS;
    try std.testing.expect(!node.stepChildLifecycle(30_000));
    try std.testing.expect(node.fatal_exit);
    try std.testing.expect(sys.stop_requested.load(.acquire));
    var pfd2: [1]posix.pollfd = .{.{ .fd = fault_rx, .events = posix.POLL.IN, .revents = 0 }};
    _ = try posix.poll(&pfd2, 200);
    const pkt2 = sys.udpRecv(fault_rx, &buf) orelse return error.MissingSupervisedKillTimeoutFault;
    try std.testing.expect(std.mem.indexOf(u8, pkt2, "\"kind\":\"child_kill_timeout\"") != null);
}

test "serviceInbounds shrinks buffers and closes EOF peers when deliverToChild enters eof_grace" {
    const gpa = std.testing.allocator;
    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{ .kind = .xt, .id = "1" },
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(23),
    };
    defer node.deinit();

    const dummy = try std.process.spawn(std.testing.io, .{
        .argv = &.{ "/bin/sh", "-c", "sleep 5" },
        .stdin = .ignore,
        .stdout = .ignore,
        .stderr = .ignore,
        .pgid = 0,
    });
    const dummy_pid = dummy.id orelse return error.SpawnNoPid;

    // 1. Open inbound with oversized rx capacity: deliverToChild hits EPIPE -> eof_grace
    //    without resetting inbounds, and serviceInbounds must still maybeShrink the inbound rx buf.
    var child_sp1 = try sys.SocketPair.open();
    defer child_sp1.close();
    sys.closeFd(child_sp1.child);
    child_sp1.child = -1;
    node.child_fd = child_sp1.parent;
    child_sp1.parent = -1;
    node.child_pid = dummy_pid;
    node.child_state = .running;

    var in_sp1 = try sys.SocketPair.open();
    defer in_sp1.close();
    var tx_tmp: wire.StreamBuf = .{};
    defer tx_tmp.deinit(gpa);
    try tx_tmp.pushLenFrame(gpa, &.{ 1, '2', 'h', 'i' });
    try std.testing.expect(tx_tmp.flushToFd(in_sp1.parent));

    var inb1 = InboundTcp{
        .fd = in_sp1.child,
        .last_rx_ms = 10_000,
        .pfd_idx = 0,
    };
    in_sp1.child = -1;
    try inb1.buf.rx.ensureTotalCapacity(gpa, wire.StreamBuf.SHRINK_THRESHOLD_BYTES + 4096);
    try node.inbounds.append(gpa, inb1);

    const pollfds_one = [_]posix.pollfd{
        .{ .fd = node.inbounds.items[0].fd, .events = posix.POLL.IN, .revents = posix.POLL.IN },
    };
    node.serviceInbounds(&pollfds_one, 10_000);
    try std.testing.expectEqual(ChildState.eof_grace, node.child_state);
    try std.testing.expectEqual(@as(?sys.fd_t, null), node.child_fd);
    try std.testing.expectEqual(@as(usize, 1), node.inbounds.items.len);
    try std.testing.expect(node.inbounds.items[0].buf.rx.capacity <= wire.StreamBuf.SHRINK_TAIL_LIMIT_BYTES);

    // 2. When the first inbound hits EOF after deliverToChild -> eof_grace, serviceInbounds
    //    must close & remove the EOF socket immediately and still service subsequent inbounds.
    var child_sp2 = try sys.SocketPair.open();
    defer child_sp2.close();
    sys.closeFd(child_sp2.child);
    child_sp2.child = -1;
    node.child_fd = child_sp2.parent;
    child_sp2.parent = -1;
    node.child_state = .running;

    var in_sp_eof = try sys.SocketPair.open();
    defer in_sp_eof.close();
    try tx_tmp.pushLenFrame(gpa, &.{ 1, '3', 'o', 'k' });
    try std.testing.expect(tx_tmp.flushToFd(in_sp_eof.parent));
    sys.closeFd(in_sp_eof.parent);
    in_sp_eof.parent = -1;

    node.inbounds.items[0].pfd_idx = 0;
    const kept_fd = node.inbounds.items[0].fd;
    const eof_inb = InboundTcp{
        .fd = in_sp_eof.child,
        .last_rx_ms = 20_000,
        .pfd_idx = 1,
    };
    in_sp_eof.child = -1;
    // Place the EOF socket at index 1 and the already-open socket at index 0, then trigger EOF
    // via deliverToChild on index 1 -> swapped/removed cleanly without disturbing kept_fd.
    try node.inbounds.append(gpa, eof_inb);

    const pollfds_two = [_]posix.pollfd{
        .{ .fd = kept_fd, .events = posix.POLL.IN, .revents = 0 },
        .{ .fd = node.inbounds.items[1].fd, .events = posix.POLL.IN, .revents = posix.POLL.IN | posix.POLL.HUP },
    };
    node.serviceInbounds(&pollfds_two, 20_000);
    try std.testing.expectEqual(ChildState.eof_grace, node.child_state);
    try std.testing.expectEqual(@as(usize, 1), node.inbounds.items.len);
    try std.testing.expectEqual(kept_fd, node.inbounds.items[0].fd);
}

test "tryStartPeerConnect reports sustained UART open failures to director with 60s rate limit" {
    const gpa = std.testing.allocator;
    const fault_rx = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    defer sys.closeFd(fault_rx);
    var sa: posix.sockaddr.in = undefined;
    var slen: posix.socklen_t = @sizeOf(posix.sockaddr.in);
    try std.testing.expectEqual(@as(c_int, 0), c.getsockname(fault_rx, @ptrCast(&sa), &slen));
    const fault_port = std.mem.bigToNative(u16, sa.port);

    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{
            .kind = .xt,
            .id = "1",
            .out_addr = .{ .ip = .{ 127, 0, 0, 1 }, .port = fault_port },
            .director_addr = .{ .ip = .{ 127, 0, 0, 1 }, .port = fault_port },
        },
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(24),
    };
    defer node.deinit();

    var link = PeerLink{
        .id = "2",
        .kind = .{ .uart = .{ .path = "/dev/mxt-nonexistent-uart-test", .baud = 115200 } },
    };
    defer link.deinit(gpa);

    var buf: [512]u8 = undefined;
    // First failure increments streak to 1 without emitting a fault (single-glitch tolerance).
    node.tryStartPeerConnect(&link, 1_000);
    try std.testing.expectEqual(@as(u8, 1), link.uart_fail_streak);
    try std.testing.expectEqual(@as(u64, 0), link.last_uart_err_alert_ms);
    try std.testing.expect(sys.udpRecv(fault_rx, &buf) == null);

    // Second consecutive failure (streak >= 2) emits uart_open_failed to director_addr.
    node.tryStartPeerConnect(&link, 1_100);
    try std.testing.expectEqual(@as(u8, 2), link.uart_fail_streak);
    try std.testing.expectEqual(@as(u64, 1_100), link.last_uart_err_alert_ms);
    var pfd1: [1]posix.pollfd = .{.{ .fd = fault_rx, .events = posix.POLL.IN, .revents = 0 }};
    _ = try posix.poll(&pfd1, 200);
    const pkt1 = sys.udpRecv(fault_rx, &buf) orelse return error.MissingUartOpenFault;
    try std.testing.expect(std.mem.indexOf(u8, pkt1, "\"kind\":\"uart_open_failed\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, pkt1, "/dev/mxt-nonexistent-uart-test") != null);

    // Further failures inside UART_ERR_ALERT_INTERVAL_MS are rate-limited.
    node.tryStartPeerConnect(&link, 10_000);
    try std.testing.expectEqual(@as(u64, 1_100), link.last_uart_err_alert_ms);
    try std.testing.expect(sys.udpRecv(fault_rx, &buf) == null);

    // After UART_ERR_ALERT_INTERVAL_MS elapses, another sustained failure alerts again.
    node.tryStartPeerConnect(&link, 1_100 + UART_ERR_ALERT_INTERVAL_MS);
    try std.testing.expectEqual(1_100 + UART_ERR_ALERT_INTERVAL_MS, link.last_uart_err_alert_ms);
    var pfd2: [1]posix.pollfd = .{.{ .fd = fault_rx, .events = posix.POLL.IN, .revents = 0 }};
    _ = try posix.poll(&pfd2, 200);
    const pkt2 = sys.udpRecv(fault_rx, &buf) orelse return error.MissingUartOpenRepeatFault;
    try std.testing.expect(std.mem.indexOf(u8, pkt2, "\"kind\":\"uart_open_failed\"") != null);
}

test "maybeRotateLogAt skips background thread below threshold and rotates asynchronously above threshold" {
    const gpa = std.testing.allocator;
    const pid = c.getpid();
    var p_buf: [96]u8 = @splat(0);
    var b_buf: [96]u8 = @splat(0);
    const p_s = try std.fmt.bufPrint(p_buf[0 .. p_buf.len - 1], "/tmp/mxt_async_rot_{d}.log", .{pid});
    p_buf[p_s.len] = 0;
    const path: [:0]const u8 = p_buf[0..p_s.len :0];
    const b_s = try std.fmt.bufPrint(b_buf[0 .. b_buf.len - 1], "/tmp/mxt_async_rot_{d}.log.1", .{pid});
    b_buf[b_s.len] = 0;
    const backup: [:0]const u8 = b_buf[0..b_s.len :0];
    _ = c.unlink(path.ptr);
    _ = c.unlink(backup.ptr);
    defer _ = c.unlink(path.ptr);
    defer _ = c.unlink(backup.ptr);

    const fd = try posix.openat(posix.AT.FDCWD, path, .{
        .ACCMODE = .RDWR,
        .CREAT = true,
        .TRUNC = true,
        .CLOEXEC = true,
    }, 0o644);
    defer sys.closeFd(fd);
    sys.ensureAppendMode(fd);
    const payload = "0123456789abcdef";
    try std.testing.expectEqual(@as(isize, payload.len), c.write(fd, payload.ptr, payload.len));

    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{
            .kind = .xt,
            .id = "1",
            .log_file = p_s,
        },
        .bridge_udp_fd = bridge_udp,
        .next_rotate_check_ms = 1_000,
        .prng = std.Random.DefaultPrng.init(25),
    };
    defer node.deinit();

    // Below threshold: fast stat only, no background thread spawned, next check in 5s.
    node.maybeRotateLogAt(1_000, payload.len + 1);
    try std.testing.expect(node.rotate_thread == null);
    try std.testing.expectEqual(@as(u64, 6_000), node.next_rotate_check_ms);

    // At/above threshold: spawns background rotation worker, completes asynchronously, joins cleanly.
    node.maybeRotateLogAt(6_000, payload.len);
    try std.testing.expect(node.rotate_thread != null);
    var tries: usize = 0;
    while (node.rotate_thread != null and tries < 200) : (tries += 1) {
        sys.sleepMs(5);
        node.maybeRotateLogAt(6_010 + tries * 5, payload.len);
    }
    try std.testing.expect(node.rotate_thread == null);
    try std.testing.expectEqual(@as(u8, @intFromEnum(RotateJobState.idle)), node.rotate_state.load(.acquire));
    try std.testing.expectEqual(@as(?u64, 0), sys.getFileSize(path));
    try std.testing.expectEqual(@as(?u64, payload.len), sys.getFileSize(backup));
}

test "beginKillChild and stopChildGraceful close child_lifeline_wr for per-child EOF fencing" {
    const gpa = std.testing.allocator;
    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{ .kind = .xt, .id = "1" },
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(26),
    };
    defer node.deinit();

    var lp1 = try sys.LifelinePipe.open();
    defer lp1.close();
    node.child_lifeline_wr = lp1.wr;
    lp1.wr = -1;
    try std.testing.expect(!sys.isParentPipeClosedNow(lp1.rd));

    node.beginKillChild(100, 1_000);
    try std.testing.expectEqual(@as(?sys.fd_t, null), node.child_lifeline_wr);
    try std.testing.expect(sys.isParentPipeClosedNow(lp1.rd));

    var lp2 = try sys.LifelinePipe.open();
    defer lp2.close();
    node.child_lifeline_wr = lp2.wr;
    lp2.wr = -1;
    try std.testing.expect(!sys.isParentPipeClosedNow(lp2.rd));

    node.stopChildGraceful();
    try std.testing.expectEqual(@as(?sys.fd_t, null), node.child_lifeline_wr);
    try std.testing.expect(sys.isParentPipeClosedNow(lp2.rd));
}

test "beginFinishDeadChild exit=72 crash-loop preserves crash_streak and uses 1000ms base backoff" {
    const gpa = std.testing.allocator;
    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{ .kind = .xt, .id = "9" },
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(27),
    };
    defer node.deinit();

    const child = try std.process.spawn(std.testing.io, .{
        .argv = &.{ "/bin/sh", "-c", "exit 72" },
        .stdin = .ignore,
        .stdout = .ignore,
        .stderr = .ignore,
        .pgid = 0,
    });
    const pid = child.id orelse return error.SpawnNoPid;
    var tries: usize = 0;
    while (!sys.childExitedPeek(pid) and tries < 200) : (tries += 1) {
        sys.sleepMs(5);
    }
    try std.testing.expect(sys.childExitedPeek(pid));

    node.child_pid = pid;
    node.child_state = .running;
    node.crash_streak = 2;
    node.gate_open_ticks = HEALTHY_GATE_RESET_TICKS;
    const now: u64 = 20_000;
    const st = node.beginFinishDeadChild(pid, false, now);
    try std.testing.expect(st != null);
    try std.testing.expectEqual(@as(u8, 3), node.crash_streak);
    try std.testing.expectEqual(now + 4_000, node.next_spawn_ms);
}

test "maybeRotateLogAt exits fast and alerts when tracked log file is unlinked" {
    const gpa = std.testing.allocator;
    const prev_stop = sys.stop_requested.swap(false, .acq_rel);
    defer sys.stop_requested.store(prev_stop, .release);

    const fault_rx = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    defer sys.closeFd(fault_rx);
    var sa: posix.sockaddr.in = undefined;
    var slen: posix.socklen_t = @sizeOf(posix.sockaddr.in);
    try std.testing.expectEqual(@as(c_int, 0), c.getsockname(fault_rx, @ptrCast(&sa), &slen));
    const fault_port = std.mem.bigToNative(u16, sa.port);

    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });

    const pid = c.getpid();
    var p_buf: [96]u8 = @splat(0);
    const p_s = try std.fmt.bufPrint(p_buf[0 .. p_buf.len - 1], "/tmp/mxt_missing_log_{d}.log", .{pid});
    p_buf[p_s.len] = 0;
    const path: [:0]const u8 = p_buf[0..p_s.len :0];
    _ = c.unlink(path.ptr);
    defer _ = c.unlink(path.ptr);

    const log_fd = try posix.openat(posix.AT.FDCWD, path, .{
        .ACCMODE = .RDWR,
        .CREAT = true,
        .TRUNC = true,
        .CLOEXEC = true,
    }, 0o644);
    defer sys.closeFd(log_fd);

    var node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{
            .kind = .xt,
            .id = "2",
            .out_addr = .{ .ip = .{ 127, 0, 0, 1 }, .port = fault_port },
            .director_addr = .{ .ip = .{ 127, 0, 0, 1 }, .port = fault_port },
            .log_file = p_s,
        },
        .bridge_udp_fd = bridge_udp,
        .next_rotate_check_ms = 1_000,
        .log_file_tracked_fd = log_fd,
        .prng = std.Random.DefaultPrng.init(28),
    };
    defer node.deinit();

    // While file exists at the tracked inode, rotation check passes cleanly without stopping.
    node.maybeRotateLogAt(1_000, 1024 * 1024);
    try std.testing.expect(!node.fatal_exit);
    try std.testing.expect(!sys.stop_requested.load(.acquire));

    // Delete the log file externally -> next check triggers fast-exit + fault alert without rotating.
    try std.testing.expectEqual(@as(c_int, 0), c.unlink(path.ptr));
    node.maybeRotateLogAt(6_000, 1024 * 1024);
    try std.testing.expect(node.fatal_exit);
    try std.testing.expect(sys.stop_requested.load(.acquire));
    try std.testing.expect(node.rotate_thread == null);

    var pfd: [1]posix.pollfd = .{.{ .fd = fault_rx, .events = posix.POLL.IN, .revents = 0 }};
    _ = try posix.poll(&pfd, 200);
    var pkt_buf: [512]u8 = undefined;
    const pkt = sys.udpRecv(fault_rx, &pkt_buf) orelse return error.MissingRotateFault;
    try std.testing.expect(std.mem.indexOf(u8, pkt, "\"type\":\"fault\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, pkt, "\"kind\":\"log_rotate_failed\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, pkt, "moved/deleted") != null);
}
