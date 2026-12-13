const std = @import("std");
const posix = std.posix;
const c = std.c;
const sys = @import("sys.zig");
const wire = @import("wire.zig");
const voter_mod = @import("voter.zig");

const NodeKind = enum { xt, ft };
const DiskFault = enum { none, wipe, damage };
const CHILD_WATCHDOG_MS: u64 = 5_000;
const XT_GATE_CLOSED_WATCHDOG_MS: u64 = 15_000;
const FT_GATE_CLOSED_WATCHDOG_MS: u64 = 45_000;
const DIRECTOR_HB_INTERVAL_MS: u64 = 1_000;
const INBOUND_IDLE_EVICT_MS: u64 = 15_000;
const PEER_TX_STALL_MS: u64 = 3_000;
const IMU_CACHE_TTL_MS: u64 = 500;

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
    cut_until_ms: u64 = 0,

    fn deinit(self: *PeerLink, alloc: std.mem.Allocator) void {
        if (self.fd) |fd| sys.closeFd(fd);
        self.buf.deinit(alloc);
    }

    fn close(self: *PeerLink, alloc: std.mem.Allocator) void {
        if (self.fd) |fd| sys.closeFd(fd);
        self.fd = null;
        self.connecting = false;
        self.connect_start_ms = 0;
        self.last_tx_progress_ms = 0;
        self.pfd_idx = null;
        self.buf.clear();
        self.buf.maybeShrink(alloc);
    }
};

const InboundTcp = struct {
    fd: sys.fd_t,
    last_rx_ms: u64 = 0,
    pfd_idx: ?usize = null,
    buf: wire.StreamBuf = .{},
};

const WorkerPidMap = struct {
    node_pid: sys.pid_t = 0,
    procA: sys.pid_t = 0,
    procB: sys.pid_t = 0,
    procC: sys.pid_t = 0,
    apply: sys.pid_t = 0,

    fn clear(self: *WorkerPidMap) void {
        self.* = .{};
    }

    fn clearRole(self: *WorkerPidMap, role: []const u8) void {
        if (std.mem.eql(u8, role, "procA")) {
            self.procA = 0;
        } else if (std.mem.eql(u8, role, "procB")) {
            self.procB = 0;
        } else if (std.mem.eql(u8, role, "procC")) {
            self.procC = 0;
        } else if (std.mem.eql(u8, role, "apply")) {
            self.apply = 0;
        } else if (std.mem.eql(u8, role, "gate") or std.mem.eql(u8, role, "node")) {
            self.node_pid = 0;
        }
    }

    fn containsPid(self: *const WorkerPidMap, pid: sys.pid_t) bool {
        if (pid <= 0) return false;
        return self.node_pid == pid or self.procA == pid or self.procB == pid or self.procC == pid or self.apply == pid;
    }

    fn pidForRole(self: *const WorkerPidMap, role: []const u8) sys.pid_t {
        if (std.mem.eql(u8, role, "procA")) return self.procA;
        if (std.mem.eql(u8, role, "procB")) return self.procB;
        if (std.mem.eql(u8, role, "procC")) return self.procC;
        if (std.mem.eql(u8, role, "apply")) return self.apply;
        return 0;
    }
};

const FrozenWorker = struct {
    pid: sys.pid_t,
    thaw_at_ms: u64,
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
    laptop_timeouts: bool = false,
};

const SuperNode = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    environ_map: *std.process.Environ.Map,
    cfg: Config,

    local_listen_fd: sys.fd_t,
    bridge_udp_fd: sys.fd_t,
    peer_listen_fd: ?sys.fd_t = null,

    // Active child Rust xt-node / ft-node process & its local TCP connection.
    child_pid: ?sys.pid_t = null,
    child_spawned_ms: u64 = 0,
    last_child_rx_ms: u64 = 0,
    last_gate_open_ms: u64 = 0,
    gate_open: bool = false,
    child_killing: bool = false,
    node_enabled: bool = true,
    next_spawn_ms: u64 = 0,
    crash_streak: u8 = 0,
    last_hb_sent_ms: u64 = 0,
    child_fd: ?sys.fd_t = null,
    child_buf: wire.StreamBuf = .{},
    workers: WorkerPidMap = .{},
    ipc_dir_buf: [128]u8 = undefined,
    ipc_dir_len: usize = 0,
    ipc_prefix_buf: [64]u8 = undefined,
    ipc_prefix_len: usize = 0,

    // Cluster peer links (outbound TCP or full-duplex UART) + inbound TCP peers.
    peers: std.ArrayList(PeerLink) = .empty,
    inbounds: std.ArrayList(InboundTcp) = .empty,

    // Cached peripheral state served on embedded-style POLL_REQ from the child.
    latest_imu_json: ?[]u8 = null,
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
    frozen: ?FrozenWorker = null,
    prng: std.Random.DefaultPrng,

    // Scratch buffers reused across frames to avoid churn.
    frame_scratch: std.ArrayList(u8) = .empty,
    reply_scratch: std.ArrayList(u8) = .empty,

    fn deinit(self: *SuperNode) void {
        self.thawFrozen();
        self.stopChildGraceful();
        self.cleanupDeadIpc();

        if (self.child_fd) |fd| sys.closeFd(fd);
        self.child_buf.deinit(self.alloc);

        for (self.peers.items) |*p| p.deinit(self.alloc);
        self.peers.deinit(self.alloc);

        for (self.inbounds.items) |*inb| {
            sys.closeFd(inb.fd);
            inb.buf.deinit(self.alloc);
        }
        self.inbounds.deinit(self.alloc);

        if (self.latest_imu_json) |s| self.alloc.free(s);
        for (self.rf_cmd_queue.items) |s| self.alloc.free(s);
        self.rf_cmd_queue.deinit(self.alloc);
        for (self.ft_cmd_queue.items) |s| self.alloc.free(s);
        self.ft_cmd_queue.deinit(self.alloc);

        self.frame_scratch.deinit(self.alloc);
        self.reply_scratch.deinit(self.alloc);

        if (self.peer_listen_fd) |fd| sys.closeFd(fd);
        sys.closeFd(self.bridge_udp_fd);
        sys.closeFd(self.local_listen_fd);
        if (self.cfg.parent_fd) |fd| sys.closeFd(fd);
    }

    fn tagPrefix(self: *const SuperNode) []const u8 {
        return switch (self.cfg.kind) {
            .xt => "xt",
            .ft => "ft",
        };
    }

    /// Sweep stale per-node iceoryx2 IPC tempdirs after the prior child has exited & been reaped.
    /// Sweep stale per-node iceoryx2 IPC tempdirs & macOS `.shm_state` entries after child exit.
    fn cleanupNodeIpcDirs(self: *SuperNode) void {
        var pfx_buf: [32]u8 = undefined;
        const tag: []const u8 = switch (self.cfg.kind) {
            .xt => "mxt-demo-",
            .ft => "mft-demo-",
        };
        const pfx = std.fmt.bufPrint(&pfx_buf, "{s}{s}-", .{ tag, self.cfg.id }) catch return;
        var tmp = std.Io.Dir.openDirAbsolute(self.io, "/tmp", .{ .iterate = true }) catch return;
        defer tmp.close(self.io);
        var it = tmp.iterate();
        while (it.next(self.io) catch null) |entry| {
            if (std.mem.startsWith(u8, entry.name, pfx)) {
                tmp.deleteTree(self.io, entry.name) catch {};
            }
        }
        var shm_pfx_buf: [32]u8 = undefined;
        const shm_tag: []const u8 = switch (self.cfg.kind) {
            .xt => "mxtd",
            .ft => "mftd",
        };
        const shm_pfx = std.fmt.bufPrint(&shm_pfx_buf, "{s}{s}_", .{ shm_tag, self.cfg.id }) catch return;
        sys.cleanupShmPrefix(self.io, shm_pfx);
    }

    /// Sweep macOS iceoryx2 `.shm_state` trampolines and tempdir for an exited child.
    fn cleanupDeadIpc(self: *SuperNode) void {
        if (self.ipc_prefix_len > 0) {
            sys.cleanupShmPrefix(self.io, self.ipc_prefix_buf[0..self.ipc_prefix_len]);
            self.ipc_prefix_len = 0;
        }
        if (self.ipc_dir_len > 0) {
            const dir_path = self.ipc_dir_buf[0..self.ipc_dir_len];
            if (std.mem.startsWith(u8, dir_path, "/tmp/")) {
                if (std.Io.Dir.openDirAbsolute(self.io, "/tmp", .{})) |tmp_dir| {
                    var tmp = tmp_dir;
                    defer tmp.close(self.io);
                    tmp.deleteTree(self.io, dir_path[5..]) catch {};
                } else |_| {}
            }
            self.ipc_dir_len = 0;
        }
    }

    fn spawnChild(self: *SuperNode) !void {
        if (self.child_pid != null) return;
        self.drainLocalAcceptQueue();
        self.cleanupDeadIpc();
        self.cleanupNodeIpcDirs();

        var super_addr_buf: [64]u8 = undefined;
        const super_addr = try std.fmt.bufPrint(&super_addr_buf, "127.0.0.1:{d}", .{self.cfg.local_port});

        var argv: std.ArrayList([]const u8) = .empty;
        defer argv.deinit(self.alloc);

        try argv.append(self.alloc, self.cfg.child_bin);
        try argv.append(self.alloc, "--id");
        try argv.append(self.alloc, self.cfg.id);
        try argv.append(self.alloc, "--super-addr");
        try argv.append(self.alloc, super_addr);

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

        if (self.cfg.laptop_timeouts) {
            try self.environ_map.put("MONSTERXT_LAPTOP_TIMEOUTS", "1");
        } else {
            _ = self.environ_map.swapRemove("MONSTERXT_LAPTOP_TIMEOUTS");
        }

        const child = try std.process.spawn(self.io, .{
            .argv = argv.items,
            .environ_map = self.environ_map,
            .stdin = .ignore,
            .stdout = .inherit,
            .stderr = .inherit,
            .pgid = 0,
        });
        self.child_pid = child.id;
        self.child_spawned_ms = sys.nowMs();
        self.last_child_rx_ms = 0;
        self.last_gate_open_ms = self.child_spawned_ms;
        self.gate_open = false;
        self.child_killing = false;
        self.workers.clear();
        if (child.id) |pid| {
            self.workers.node_pid = pid;
        }
        self.sendDirectorHeartbeat(self.child_spawned_ms);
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

    fn nextCrashDelayMs(self: *SuperNode, base_ms: u64, now: u64) u64 {
        if (self.child_spawned_ms > 0 and (now -| self.child_spawned_ms) >= 10_000) {
            self.crash_streak = 0;
        }
        const shift: u6 = @intCast(@min(self.crash_streak, 6));
        const delay = @min(base_ms << shift, 5_000);
        self.crash_streak = @min(self.crash_streak + 1, 8);
        return delay;
    }

    fn drainLocalAcceptQueue(self: *SuperNode) void {
        while (sys.tcpAccept(self.local_listen_fd)) |stale_fd| {
            sys.closeFd(stale_fd);
        }
    }

    fn finishDeadChild(self: *SuperNode, pid: sys.pid_t, now: u64) ?sys.ReapStatus {
        self.frozen = null;
        if (pid > 0) posix.kill(-pid, .KILL) catch {};
        const st = sys.reapNonBlockStatus(pid);
        _ = sys.waitProcessGroupGone(pid, 200);
        self.child_pid = null;
        self.child_killing = false;
        self.gate_open = false;
        self.workers.clear();
        self.dropChildSocket();
        self.cleanupDeadIpc();
        self.cleanupNodeIpcDirs();
        self.sendDirectorHeartbeat(now);
        return st;
    }

    fn faultDest(self: *const SuperNode) sys.SockAddrV4 {
        return if (self.cfg.kind == .xt)
            (self.cfg.director_addr orelse self.cfg.out_addr)
        else
            self.cfg.out_addr;
    }

    fn sendFault(self: *SuperNode, kind: []const u8, detail: []const u8) void {
        var buf: [256]u8 = undefined;
        const msg = std.fmt.bufPrint(
            &buf,
            "{{\"type\":\"fault\",\"from\":\"{s}\",\"kind\":\"{s}\",\"detail\":\"{s}\"}}",
            .{ self.cfg.id, kind, detail },
        ) catch return;
        sys.udpSendTo(self.bridge_udp_fd, msg, self.faultDest());
    }

    fn sendWatchdogFault(self: *SuperNode, detail: []const u8) void {
        self.sendFault("child_watchdog_kill", detail);
    }

    fn reportUnexpectedChildExit(self: *SuperNode, pid: sys.pid_t, status: ?sys.ReapStatus) void {
        var st_buf: [32]u8 = undefined;
        const st_str = if (status) |st| sys.formatReapStatus(st, &st_buf) else "unknown";
        var msg_buf: [128]u8 = undefined;
        const detail = std.fmt.bufPrint(&msg_buf, "pid={d} {s}", .{ pid, st_str }) catch st_str;
        std.debug.print("[super-{s}-{s}] child exited unexpectedly ({s}) — respawning\n", .{
            self.tagPrefix(), self.cfg.id, detail,
        });
        self.sendFault("child_unexpected_exit", detail);
    }

    /// Sudden power-pull simulation (SIGKILL child process group immediately).
    fn killChildNow(self: *SuperNode, restart_ms: ?u64, now: u64) void {
        self.frozen = null;
        if (self.child_pid) |pid| {
            if (pid > 0) posix.kill(-pid, .KILL) catch {};
            sys.killPid(pid, .KILL);
            if (sys.reapBlockingBounded(pid, 200)) {
                _ = sys.waitProcessGroupGone(pid, 200);
                self.child_pid = null;
                self.child_killing = false;
                self.gate_open = false;
                self.workers.clear();
                self.cleanupDeadIpc();
                self.cleanupNodeIpcDirs();
                self.sendDirectorHeartbeat(now);
            } else {
                self.child_killing = true;
            }
        } else {
            self.child_killing = false;
            self.gate_open = false;
            self.workers.clear();
        }
        self.dropChildSocket();
        if (restart_ms) |delay| {
            self.node_enabled = true;
            self.next_spawn_ms = now + delay;
        } else {
            self.node_enabled = false;
        }
    }

    fn stopChildGraceful(self: *SuperNode) void {
        self.thawFrozen();
        if (self.child_pid) |pid| {
            if (!self.child_killing) {
                sys.killPid(pid, .TERM);
                const deadline = sys.nowMs() + 2200;
                while (sys.nowMs() < deadline) {
                    if (sys.childExitedPeek(pid)) {
                        _ = self.finishDeadChild(pid, sys.nowMs());
                        return;
                    }
                    sys.sleepMs(20);
                }
            }
            self.frozen = null;
            if (pid > 0) posix.kill(-pid, .KILL) catch {};
            sys.killPid(pid, .KILL);
            _ = sys.reapBlockingBounded(pid, 300);
            _ = sys.waitProcessGroupGone(pid, 200);
            self.workers.clear();
            self.child_pid = null;
            self.child_killing = false;
            self.gate_open = false;
            self.dropChildSocket();
            self.cleanupDeadIpc();
            self.cleanupNodeIpcDirs();
        }
    }

    fn dropChildSocket(self: *SuperNode) void {
        if (self.child_fd) |fd| sys.closeFd(fd);
        self.child_fd = null;
        self.last_child_rx_ms = 0;
        self.child_buf.clear();
        self.child_buf.maybeShrink(self.alloc);
        self.drainLocalAcceptQueue();
    }

    /// Log an unexpected SuperLink error and restart the child cleanly so a node can
    /// never sit wedged with a severed local socket.
    fn abortChildLink(self: *SuperNode, reason: []const u8, now: u64) void {
        self.dropChildSocket();
        if (self.child_pid) |pid| {
            // If the child already exited normally/intentionally, reap it quietly instead of logging a link error.
            if (sys.childExitedPeek(pid)) {
                const was_killing = self.child_killing;
                const st = self.finishDeadChild(pid, now);
                if (!was_killing and self.node_enabled) {
                    self.reportUnexpectedChildExit(pid, st);
                }
                if (self.node_enabled and self.next_spawn_ms <= now) {
                    const delay = if (was_killing) 75 else self.nextCrashDelayMs(75, now);
                    self.next_spawn_ms = now + delay;
                }
                return;
            }
            if (self.node_enabled and !self.child_killing) {
                std.debug.print("[super-{s}-{s}] SuperLink dropped ({s}) — restarting node\n", .{
                    self.tagPrefix(), self.cfg.id, reason,
                });
                self.sendWatchdogFault(reason);
                const delay = self.nextCrashDelayMs(100, now);
                self.killChildNow(delay, now);
            }
        }
    }

    fn verifiedWorkerPid(self: *const SuperNode, pid: sys.pid_t) ?sys.pid_t {
        const pgid = self.child_pid orelse return null;
        if (self.child_killing or pid <= 0 or pid == pgid) return null;
        if (!sys.pidInProcessGroup(pid, pgid)) return null;
        return pid;
    }

    fn thawFrozen(self: *SuperNode) void {
        if (self.frozen) |fr| {
            if (self.verifiedWorkerPid(fr.pid)) |pid| {
                sys.killPid(pid, .CONT);
            }
            self.frozen = null;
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
        if (self.child_buf.tx.items.len > wire.MAX_FRAME_BYTES * 2) {
            self.abortChildLink("tx_overflow", sys.nowMs());
            return;
        }
        self.child_buf.pushSuperFrame(self.alloc, wire.TAG_PEER_RECV, frame) catch return;
        if (!self.child_buf.flushToFd(fd)) {
            self.abortChildLink("peer_write_err", sys.nowMs());
        }
        self.child_buf.maybeShrink(self.alloc);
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
                    if (p.fd != null and p.buf.tx.items.len < wire.MAX_FRAME_BYTES) {
                        if (1 + self.cfg.id.len + frame.len > wire.MAX_FRAME_BYTES) return;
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
                        const was_empty = p.buf.tx.items.len == 0;
                        p.buf.pushLenFrame(self.alloc, self.reply_scratch.items) catch return;
                        if (was_empty and p.buf.tx.items.len > 0) {
                            p.last_tx_progress_ms = now;
                        }
                        if (!p.connecting) {
                            const before = p.buf.tx.items.len;
                            if (!p.buf.flushToFd(p.fd.?)) {
                                p.close(self.alloc);
                            } else {
                                if (p.buf.tx.items.len == 0) {
                                    p.last_tx_progress_ms = 0;
                                } else if (p.buf.tx.items.len < before) {
                                    p.last_tx_progress_ms = now;
                                }
                                p.buf.maybeShrink(self.alloc);
                            }
                        }
                    }
                },
                .uart => {
                    if (p.fd) |fd| {
                        if (p.buf.tx.items.len < wire.MAX_UART_FRAME_BYTES * 2) {
                            const was_empty = p.buf.tx.items.len == 0;
                            p.buf.pushUartFrame(self.alloc, frame) catch return;
                            if (was_empty and p.buf.tx.items.len > 0) {
                                p.last_tx_progress_ms = now;
                            }
                            const before = p.buf.tx.items.len;
                            if (!p.buf.flushToFd(fd)) {
                                p.close(self.alloc);
                            } else {
                                if (p.buf.tx.items.len == 0) {
                                    p.last_tx_progress_ms = 0;
                                } else if (p.buf.tx.items.len < before) {
                                    p.last_tx_progress_ms = now;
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

    fn tryStartPeerConnect(self: *SuperNode, p: *PeerLink, now: u64) void {
        _ = self;
        if (p.fd != null or now < p.next_retry_ms) return;
        p.next_retry_ms = now + 50;
        switch (p.kind) {
            .tcp => |addr| {
                if (sys.tcpConnectNonBlock(addr)) |res| {
                    p.fd = res.fd;
                    p.connecting = !res.connected;
                    p.connect_start_ms = if (p.connecting) now else 0;
                }
            },
            .uart => |u| {
                p.fd = sys.uartOpen(u.path, u.baud) catch null;
                p.connecting = false;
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

    /// Execute any queued SQLite storage fault once the child Ft node is completely dead & reaped.
    fn applyPendingDiskFault(self: *SuperNode) void {
        const fault = self.pending_disk_fault;
        if (fault == .none) return;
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
                    "2.incomplete",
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
                const fd = c.open(db2, .{ .ACCMODE = .RDWR }, @as(c.mode_t, 0));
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
        const want_crc_bad = now < self.corrupt_out_crc_until_ms;
        const want_rogue = now < self.rogue_out_until_ms;
        if (!want_crc_bad and !want_rogue) {
            sys.udpSendTo(self.bridge_udp_fd, payload, self.cfg.out_addr);
            return;
        }
        if (std.mem.indexOf(u8, payload, "\"type\":\"control\"") == null) {
            sys.udpSendTo(self.bridge_udp_fd, payload, self.cfg.out_addr);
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
        const parsed = std.json.parseFromSlice(Ctrl, self.alloc, payload, .{ .ignore_unknown_fields = true }) catch {
            sys.udpSendTo(self.bridge_udp_fd, payload, self.cfg.out_addr);
            return;
        };
        defer parsed.deinit();
        const m = parsed.value;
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

    fn handleChildFrame(self: *SuperNode, raw: []const u8, now: u64) void {
        if (raw.len == 0) return;
        self.last_child_rx_ms = now;
        const tag = raw[0];
        const payload = raw[1..];

        switch (tag) {
            wire.TAG_PEER_SEND => {
                if (payload.len < 1) return;
                const to_len: usize = payload[0];
                if (payload.len < 1 + to_len) return;
                const to_id = payload[1 .. 1 + to_len];
                const cluster_frame = payload[1 + to_len ..];
                self.sendToPeer(to_id, cluster_frame, now);
            },
            wire.TAG_POLL_REQ => {
                self.last_gate_open_ms = now;
                self.gate_open = true;
                self.handlePollReq(now);
            },
            wire.TAG_OUT_SEND => {
                // Forward NodeToSim / FtToSim JSON over UDP to --out-addr (applying any active output fault).
                self.forwardOutSend(payload, now);
            },
            wire.TAG_WORKER_PIDS => {
                self.updateWorkerPids(payload);
            },
            wire.TAG_PING => {
                if (payload.len >= 1 and payload[0] != 0) {
                    self.last_gate_open_ms = now;
                    self.gate_open = true;
                } else {
                    self.gate_open = false;
                }
            },
            else => {},
        }
    }

    fn handlePollReq(self: *SuperNode, now: u64) void {
        const fd = self.child_fd orelse return;
        if (self.child_buf.tx.items.len > wire.MAX_FRAME_BYTES * 2) {
            self.abortChildLink("tx_overflow", now);
            return;
        }
        self.reply_scratch.clearRetainingCapacity();
        defer {
            if (self.reply_scratch.capacity > wire.StreamBuf.SHRINK_THRESHOLD_BYTES) {
                self.reply_scratch.shrinkAndFree(self.alloc, 0);
            } else {
                self.reply_scratch.clearRetainingCapacity();
            }
        }

        switch (self.cfg.kind) {
            .xt => {
                // Build PollXtReply JSON without freeing queued commands until frame assembly succeeds.
                if (self.latest_imu_json) |imu| {
                    if ((now -| self.latest_imu_ms) > IMU_CACHE_TTL_MS) {
                        self.alloc.free(imu);
                        self.latest_imu_json = null;
                        self.latest_imu_ms = 0;
                    }
                }
                self.reply_scratch.appendSlice(self.alloc, "{\"imu\":") catch return;
                if (self.latest_imu_json) |imu| {
                    self.reply_scratch.appendSlice(self.alloc, imu) catch return;
                } else {
                    self.reply_scratch.appendSlice(self.alloc, "null") catch return;
                }
                self.reply_scratch.appendSlice(self.alloc, ",\"rf_cmds\":[") catch return;
                for (self.rf_cmd_queue.items, 0..) |cmd, i| {
                    if (i > 0) self.reply_scratch.append(self.alloc, ',') catch return;
                    self.reply_scratch.appendSlice(self.alloc, cmd) catch return;
                }
                self.reply_scratch.appendSlice(self.alloc, "]}") catch return;
            },
            .ft => {
                // Build PollFtReply JSON without freeing queued commands until frame assembly succeeds.
                self.reply_scratch.appendSlice(self.alloc, "{\"cmds\":[") catch return;
                for (self.ft_cmd_queue.items, 0..) |cmd, i| {
                    if (i > 0) self.reply_scratch.append(self.alloc, ',') catch return;
                    self.reply_scratch.appendSlice(self.alloc, cmd) catch return;
                }
                self.reply_scratch.appendSlice(self.alloc, "]}") catch return;
            },
        }

        self.child_buf.pushSuperFrame(self.alloc, wire.TAG_POLL_RES, self.reply_scratch.items) catch return;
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
            self.abortChildLink("poll_write_err", sys.nowMs());
        }
        self.child_buf.maybeShrink(self.alloc);
    }

    fn updateWorkerPids(self: *SuperNode, json_bytes: []const u8) void {
        const WorkersObj = struct {
            procA: ?u32 = null,
            procB: ?u32 = null,
            procC: ?u32 = null,
            apply: ?u32 = null,
        };
        const WirePids = struct {
            node_pid: u32 = 0,
            ipc_dir: ?[]const u8 = null,
            ipc_prefix: ?[]const u8 = null,
            workers: WorkersObj = .{},
        };
        const parsed = std.json.parseFromSlice(WirePids, self.alloc, json_bytes, .{
            .ignore_unknown_fields = true,
        }) catch return;
        defer parsed.deinit();

        const p = parsed.value;
        if (p.node_pid > 0) self.workers.node_pid = @intCast(p.node_pid);
        self.workers.procA = @intCast(p.workers.procA orelse 0);
        self.workers.procB = @intCast(p.workers.procB orelse 0);
        self.workers.procC = @intCast(p.workers.procC orelse 0);
        self.workers.apply = @intCast(p.workers.apply orelse 0);
        if (self.frozen) |fr| {
            if (!self.workers.containsPid(fr.pid)) {
                self.frozen = null;
            }
        }
        if (p.ipc_dir) |dir| {
            if (dir.len > 0 and dir.len <= self.ipc_dir_buf.len) {
                @memcpy(self.ipc_dir_buf[0..dir.len], dir);
                self.ipc_dir_len = dir.len;
            }
        }
        if (p.ipc_prefix) |pfx| {
            if (pfx.len > 0 and pfx.len <= self.ipc_prefix_buf.len) {
                @memcpy(self.ipc_prefix_buf[0..pfx.len], pfx);
                self.ipc_prefix_len = pfx.len;
            }
        }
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
        const parsed = std.json.parseFromSlice(Envelope, self.alloc, raw, .{
            .ignore_unknown_fields = true,
        }) catch return;
        defer parsed.deinit();

        const msg = parsed.value;
        if (std.mem.eql(u8, msg.type, "imu")) {
            const copy = self.alloc.dupe(u8, raw) catch return;
            if (self.latest_imu_json) |old| self.alloc.free(old);
            self.latest_imu_json = copy;
            self.latest_imu_ms = now;
            return;
        }
        if (std.mem.eql(u8, msg.type, "command")) {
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
            if (self.ft_cmd_queue.items.len >= 64) {
                self.alloc.free(self.ft_cmd_queue.orderedRemove(0));
            }
            const copy = self.alloc.dupe(u8, raw) catch return;
            self.ft_cmd_queue.append(self.alloc, copy) catch {
                self.alloc.free(copy);
            };
            return;
        }

        // --- Fault Switchboard Commands ---
        if (std.mem.eql(u8, msg.type, "inject_bitflip")) {
            if (self.verifiedWorkerPid(self.workers.apply)) |pid| {
                sys.killPid(pid, .USR1);
            }
            return;
        }
        if (std.mem.eql(u8, msg.type, "corrupt_proc")) {
            const role = msg.role orelse "procA";
            if (self.verifiedWorkerPid(self.workers.pidForRole(role))) |pid| {
                sys.killPid(pid, .USR1);
            }
            return;
        }
        if (std.mem.eql(u8, msg.type, "kill_worker")) {
            const role = msg.role orelse "procB";
            if (self.verifiedWorkerPid(self.workers.pidForRole(role))) |pid| {
                if (self.frozen) |fr| {
                    if (fr.pid == pid) {
                        sys.killPid(pid, .CONT);
                        self.frozen = null;
                    }
                }
                sys.killPid(pid, .KILL);
            }
            self.workers.clearRole(role);
            return;
        }
        if (std.mem.eql(u8, msg.type, "freeze_worker")) {
            const role = msg.role orelse "procB";
            const dur = msg.duration_ms orelse 1500;
            if (self.verifiedWorkerPid(self.workers.pidForRole(role))) |pid| {
                self.thawFrozen();
                sys.killPid(pid, .STOP);
                self.frozen = .{ .pid = pid, .thaw_at_ms = now + dur };
            }
            return;
        }
        if (std.mem.eql(u8, msg.type, "kill_node")) {
            self.crash_streak = 0;
            self.killChildNow(msg.restart_ms, now);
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
            self.killChildNow(msg.restart_ms orelse 3000, now);
            return;
        }
        if (std.mem.eql(u8, msg.type, "damage_sqlite")) {
            self.crash_streak = 0;
            self.pending_disk_fault = .damage;
            self.killChildNow(msg.restart_ms orelse 3000, now);
            return;
        }
    }

    fn run(self: *SuperNode) !void {
        // Open UART devices immediately if configured.
        const start_ms = sys.nowMs();
        for (self.peers.items) |*p| {
            if (p.kind == .uart) {
                self.tryStartPeerConnect(p, start_ms);
            }
        }

        // Launch the supervised Rust node right away (retry in loop on transient error).
        self.spawnChild() catch |err| {
            std.debug.print("[super-{s}-{s}] initial spawn failed: {any}\n", .{
                self.tagPrefix(), self.cfg.id, err,
            });
            self.next_spawn_ms = start_ms + 1000;
            self.sendDirectorHeartbeat(start_ms);
        };

        var udp_buf: [65536]u8 = undefined;
        var pollfds: [32]posix.pollfd = undefined;
        var last_loop_ms: u64 = start_ms;

        while (!sys.stop_requested.load(.acquire)) {
            const now = sys.nowMs();

            // 1. Check frozen worker thaw timer.
            if (self.frozen) |fr| {
                if (now >= fr.thaw_at_ms) {
                    self.thawFrozen();
                }
            }

            // 2. Reap exited child, finish pending kills, and spawn if enabled.
            if (self.child_pid) |pid| {
                if (sys.childExitedPeek(pid)) {
                    const was_killing = self.child_killing;
                    const st = self.finishDeadChild(pid, now);
                    if (!was_killing and self.node_enabled) {
                        self.reportUnexpectedChildExit(pid, st);
                    }
                    if (self.node_enabled and self.next_spawn_ms <= now) {
                        const delay = if (was_killing) 75 else self.nextCrashDelayMs(75, now);
                        self.next_spawn_ms = now + delay;
                    }
                } else if (self.child_killing) {
                    if (pid > 0) posix.kill(-pid, .KILL) catch {};
                    sys.killPid(pid, .KILL);
                }
            }
            if (self.child_pid == null and self.node_enabled and now >= self.next_spawn_ms) {
                self.applyPendingDiskFault();
                self.spawnChild() catch |err| {
                    std.debug.print("[super-{s}-{s}] spawn failed: {any}\n", .{
                        self.tagPrefix(), self.cfg.id, err,
                    });
                    self.next_spawn_ms = now + self.nextCrashDelayMs(1000, now);
                };
            }
            if ((now -| self.last_hb_sent_ms) >= DIRECTOR_HB_INTERVAL_MS) {
                self.sendDirectorHeartbeat(now);
            }

            // 3. Maintain peer connections (UART retry / TCP connect).
            for (self.peers.items) |*p| {
                if (p.fd == null and (p.kind == .uart or p.buf.tx.items.len > 0)) {
                    self.tryStartPeerConnect(p, now);
                }
            }

            // 4. Build poll() table: optional parent lifeline, local listener, bridge UDP, peer listener, child fd, peers, inbounds.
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
            _ = addPoll(&pollfds, &nfds, self.local_listen_fd, posix.POLL.IN);
            _ = addPoll(&pollfds, &nfds, self.bridge_udp_fd, posix.POLL.IN);
            if (self.peer_listen_fd) |fd| _ = addPoll(&pollfds, &nfds, fd, posix.POLL.IN);
            if (self.child_fd) |fd| {
                const ev: i16 = posix.POLL.IN | (if (self.child_buf.tx.items.len > 0) @as(i16, posix.POLL.OUT) else @as(i16, 0));
                _ = addPoll(&pollfds, &nfds, fd, ev);
            }
            for (self.peers.items) |*p| {
                p.pfd_idx = null;
                if (p.fd) |fd| {
                    var ev: i16 = 0;
                    if (p.kind == .uart or !p.connecting) ev |= posix.POLL.IN;
                    if (p.connecting or p.buf.tx.items.len > 0) ev |= posix.POLL.OUT;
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
            const loop_gap_ms = after -| last_loop_ms;
            last_loop_ms = after;
            if (loop_gap_ms >= 1000) {
                self.child_spawned_ms = @min(after, self.child_spawned_ms +| loop_gap_ms);
                if (self.last_child_rx_ms > 0) {
                    self.last_child_rx_ms = @min(after, self.last_child_rx_ms +| loop_gap_ms);
                }
                self.last_gate_open_ms = @min(after, self.last_gate_open_ms +| loop_gap_ms);
            }

            // 5. Accept child local TCP connection (ignoring stale/stray connects).
            while (sys.tcpAccept(self.local_listen_fd)) |new_fd| {
                if (self.child_pid == null or self.child_killing) {
                    sys.closeFd(new_fd);
                    continue;
                }
                if (self.child_fd != null) {
                    std.debug.print("[super-{s}-{s}] ignoring stray local connect while child_fd is active\n", .{
                        self.tagPrefix(), self.cfg.id,
                    });
                    sys.closeFd(new_fd);
                    continue;
                }
                self.child_fd = new_fd;
                self.last_child_rx_ms = after;
            }

            // 6. Accept incoming peer TCP connections, evicting idle (>5s) or stalest slots if >= 12.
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

            // 7. Drain bridge UDP commands (IMU, RF, Ft commands, Chaos commands).
            while (sys.udpRecv(self.bridge_udp_fd, &udp_buf)) |pkt| {
                self.handleBridgePacket(pkt, after);
            }

            // 8. Service child local TCP socket (SuperLink).
            if (self.child_fd) |fd| {
                if (!self.child_buf.flushToFd(fd)) {
                    self.abortChildLink("write_err", after);
                } else if (!self.child_buf.readFromFd(self.alloc, fd)) {
                    self.abortChildLink("read_eof", after);
                } else {
                    while (true) {
                        const got = self.child_buf.popLenFrame(self.alloc, &self.frame_scratch) catch |err| {
                            self.abortChildLink(@errorName(err), after);
                            break;
                        };
                        if (!got) break;
                        self.handleChildFrame(self.frame_scratch.items, after);
                    }
                    self.child_buf.maybeShrink(self.alloc);
                }
            }

            // 8b. Evaluate SuperLink & gate-open watchdogs *after* draining ready socket frames.
            if (self.child_pid) |pid| {
                if (sys.childExitedPeek(pid)) {
                    const was_killing = self.child_killing;
                    const st = self.finishDeadChild(pid, after);
                    if (!was_killing and self.node_enabled) {
                        self.reportUnexpectedChildExit(pid, st);
                    }
                    if (self.node_enabled and self.next_spawn_ms <= after) {
                        const delay = if (was_killing) 75 else self.nextCrashDelayMs(75, after);
                        self.next_spawn_ms = after + delay;
                    }
                } else if (!self.child_killing and self.node_enabled) {
                    const gate_limit: u64 = if (self.cfg.kind == .ft) FT_GATE_CLOSED_WATCHDOG_MS else XT_GATE_CLOSED_WATCHDOG_MS;
                    if (self.child_fd == null) {
                        if ((after -| self.child_spawned_ms) >= CHILD_WATCHDOG_MS) {
                            std.debug.print("[super-{s}-{s}] WATCHDOG: child failed to connect within 5s — restarting\n", .{
                                self.tagPrefix(), self.cfg.id,
                            });
                            self.sendWatchdogFault("child connect timeout >5s");
                            const delay = self.nextCrashDelayMs(200, after);
                            self.killChildNow(delay, after);
                        }
                    } else if ((after -| self.last_child_rx_ms) >= CHILD_WATCHDOG_MS) {
                        std.debug.print("[super-{s}-{s}] WATCHDOG: SuperLink silent >5s — restarting\n", .{
                            self.tagPrefix(), self.cfg.id,
                        });
                        self.sendWatchdogFault("superlink silence >5s");
                        const delay = self.nextCrashDelayMs(200, after);
                        self.killChildNow(delay, after);
                    } else if ((after -| self.last_gate_open_ms) >= gate_limit) {
                        std.debug.print("[super-{s}-{s}] WATCHDOG: Gate closed >{d}s — restarting\n", .{
                            self.tagPrefix(), self.cfg.id, gate_limit / 1000,
                        });
                        self.sendWatchdogFault("gate closed timeout");
                        const delay = self.nextCrashDelayMs(200, after);
                        self.killChildNow(delay, after);
                    }
                }
            }

            // 9. Service outbound TCP / full-duplex UART peer links.
            for (self.peers.items) |*p| {
                const fd = p.fd orelse continue;
                if (p.connecting) {
                    if (p.pfd_idx) |pi| {
                        const pfd = pollfds[pi];
                        if (pfd.fd == fd and (pfd.revents & (posix.POLL.OUT | posix.POLL.ERR | posix.POLL.HUP)) != 0) {
                            if (sys.tcpConnectOk(fd)) {
                                p.connecting = false;
                                p.connect_start_ms = 0;
                                if (p.buf.tx.items.len > 0) {
                                    p.last_tx_progress_ms = after;
                                }
                            } else {
                                p.close(self.alloc);
                            }
                        }
                    }
                    if (p.connecting and p.connect_start_ms > 0 and (after -| p.connect_start_ms) >= 3000) {
                        p.close(self.alloc);
                    }
                    if (p.fd == null or p.connecting) continue;
                } else if (p.kind == .tcp) {
                    if (p.pfd_idx) |pi| {
                        const pfd = pollfds[pi];
                        if (pfd.fd == fd and (pfd.revents & (posix.POLL.IN | posix.POLL.ERR | posix.POLL.HUP)) != 0) {
                            var tmp: [256]u8 = undefined;
                            switch (sys.fdRead(fd, &tmp)) {
                                .eof, .err => {
                                    p.close(self.alloc);
                                    continue;
                                },
                                .bytes, .would_block => {
                                    if ((pfd.revents & (posix.POLL.ERR | posix.POLL.HUP)) != 0) {
                                        p.close(self.alloc);
                                        continue;
                                    }
                                },
                            }
                        }
                    }
                }

                if (p.buf.tx.items.len > 0) {
                    const before = p.buf.tx.items.len;
                    if (!p.buf.flushToFd(fd)) {
                        p.close(self.alloc);
                        continue;
                    }
                    if (p.buf.tx.items.len == 0) {
                        p.last_tx_progress_ms = 0;
                    } else {
                        if (p.buf.tx.items.len < before) {
                            p.last_tx_progress_ms = after;
                        } else if (p.last_tx_progress_ms > 0 and (after -| p.last_tx_progress_ms) >= PEER_TX_STALL_MS) {
                            std.debug.print("[super-{s}-{s}] peer {s} tx stalled >3s — closing link\n", .{
                                self.tagPrefix(), self.cfg.id, p.id,
                            });
                            p.close(self.alloc);
                            continue;
                        }
                    }
                    p.buf.maybeShrink(self.alloc);
                }

                if (p.kind == .uart) {
                    const revents: i16 = if (p.pfd_idx) |pidx| pollfds[pidx].revents else 0;
                    if ((revents & (posix.POLL.ERR | posix.POLL.HUP | posix.POLL.NVAL)) != 0) {
                        p.close(self.alloc);
                        continue;
                    }
                    if ((revents & posix.POLL.IN) != 0) {
                        if (!p.buf.readFromUartFd(self.alloc, fd)) {
                            p.close(self.alloc);
                            continue;
                        }
                        while (true) {
                            const got = p.buf.popUartFrame(self.alloc, &self.frame_scratch) catch false;
                            if (!got) break;
                            if (!self.isLinkBlocked(p.id, after)) {
                                self.deliverToChild(self.frame_scratch.items);
                            }
                        }
                        p.buf.maybeShrink(self.alloc);
                    }
                }
            }

            // 10. Service inbound TCP peer links and proactively evict idle connections.
            var idx: usize = 0;
            while (idx < self.inbounds.items.len) {
                var inb = &self.inbounds.items[idx];
                if ((after -| inb.last_rx_ms) >= INBOUND_IDLE_EVICT_MS) {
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
                const prev_rx = inb.buf.rx.items.len;
                if (!inb.buf.readFromFd(self.alloc, inb.fd)) {
                    sys.closeFd(inb.fd);
                    inb.buf.deinit(self.alloc);
                    _ = self.inbounds.swapRemove(idx);
                    continue;
                }
                if (inb.buf.rx.items.len > prev_rx) {
                    inb.last_rx_ms = after;
                }
                var dead = false;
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
                            if (!self.isLinkBlocked(from_id, after)) {
                                self.deliverToChild(cluster_frame);
                            }
                        }
                    }
                }
                inb.buf.maybeShrink(self.alloc);
                if (dead) {
                    sys.closeFd(inb.fd);
                    inb.buf.deinit(self.alloc);
                    _ = self.inbounds.swapRemove(idx);
                    continue;
                }
                idx += 1;
            }
            if (self.frame_scratch.capacity > wire.StreamBuf.SHRINK_THRESHOLD_BYTES) {
                self.frame_scratch.shrinkAndFree(self.alloc, 0);
            }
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
        \\  --local-port PORT               Localhost TCP port for child --super-addr
        \\  --bridge-bind IP:PORT           UDP bind for IMU / RF / Chaos commands
        \\  --out-addr IP:PORT              UDP target for pushed Xt/Ft node messages
        \\  --director-addr IP:PORT         Optional UDP target of demo director for 1s supervision heartbeats
        \\  --listen-tcp IP:PORT            TCP listen address for peer super-nodes (optional)
        \\  --peer ID=tcp://IP:PORT         Add TCP peer link (repeatable)
        \\  --peer ID=uart:///dev/ttySC0@921600  Add UART peer link (repeatable)
        \\  --parent-fd FD                  Optional inherited parent lifeline pipe fd
        \\  --laptop-timeouts               Set MONSTERXT_LAPTOP_TIMEOUTS=1 for child
        \\
    , .{});
    std.process.exit(2);
}

pub fn main(init: std.process.Init) !void {
    sys.installStopSignals();
    const alloc = init.gpa;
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
        } else if (std.mem.eql(u8, a, "--laptop-timeouts")) {
            cfg.laptop_timeouts = true;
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

    const local_listen = try sys.tcpListen(.{ .ip = .{ 127, 0, 0, 1 }, .port = cfg.local_port });
    errdefer sys.closeFd(local_listen);

    const bridge_udp = try sys.udpBind(cfg.bridge_bind);
    errdefer sys.closeFd(bridge_udp);

    const peer_listen = if (cfg.listen_tcp) |addr| try sys.tcpListen(addr) else null;

    var node = SuperNode{
        .alloc = alloc,
        .io = init.io,
        .environ_map = init.environ_map,
        .cfg = cfg,
        .local_listen_fd = local_listen,
        .bridge_udp_fd = bridge_udp,
        .peer_listen_fd = peer_listen,
        .peers = peers,
        .prng = std.Random.DefaultPrng.init(sys.nowMs() ^ (@as(u64, cfg.local_port) << 16)),
    };
    defer node.deinit();

    try node.run();
}
