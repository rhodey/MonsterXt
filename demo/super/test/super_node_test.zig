const std = @import("std");
const super = @import("super");
const super_node = super.super_node;
const sys = super.sys;
const wire = super.wire;

const posix = std.posix;
const c = std.c;

const SuperNode = super_node.SuperNode;
const ChildState = super_node.ChildState;
const PeerLink = super_node.PeerLink;
const InboundTcp = super_node.InboundTcp;
const DiskFault = super_node.DiskFault;
const RotateJobState = super_node.RotateJobState;
const HEALTHY_GATE_RESET_TICKS = super_node.HEALTHY_GATE_RESET_TICKS;
const CHILD_EOF_GRACE_TICKS = super_node.CHILD_EOF_GRACE_TICKS;
const CHILD_SIGTERM_WAIT_MS = super_node.CHILD_SIGTERM_WAIT_MS;
const CHILD_KILL_TIMEOUT_TICKS = super_node.CHILD_KILL_TIMEOUT_TICKS;
const PGROUP_DRAIN_TIMEOUT_TICKS = super_node.PGROUP_DRAIN_TIMEOUT_TICKS;
const XT_PEER_TX_CAP_BYTES = super_node.XT_PEER_TX_CAP_BYTES;
const FT_PEER_TX_CAP_BYTES = super_node.FT_PEER_TX_CAP_BYTES;
const UART_ERR_ALERT_INTERVAL_MS = super_node.UART_ERR_ALERT_INTERVAL_MS;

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

    node.handleBridgePacket("{\"type\":\"wipe_sqlite\",\"restart_ms\":3000,\"first_ever\":true}", 100);
    try std.testing.expectEqual(DiskFault.wipe, node.pending_disk_fault);
    try std.testing.expect(node.pending_wipe_first_ever);

    node.handleBridgePacket("{\"type\":\"kill_node\",\"restart_ms\":1000}", 200);
    try std.testing.expectEqual(DiskFault.none, node.pending_disk_fault);
    try std.testing.expect(!node.pending_wipe_first_ever);
}

test "wipe_sqlite arms next_spawn_first_ever only when first_ever is true" {
    const gpa = std.testing.allocator;
    const pid = std.c.getpid();
    var dir_buf: [128]u8 = undefined;
    const data_prefix = try std.fmt.bufPrint(&dir_buf, "/tmp/mxt-wipe-test-{d}-", .{pid});
    var file_buf: [160]u8 = undefined;
    const file_len = (try std.fmt.bufPrint(&file_buf, "{s}1a", .{data_prefix})).len;
    file_buf[file_len] = 0;
    const db1a_z: [*:0]const u8 = @ptrCast(&file_buf);
    defer _ = c.unlink(db1a_z);

    const bridge_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    var node = SuperNode{
        .alloc = gpa,
        .io = std.testing.io,
        .environ_map = undefined,
        .cfg = .{ .kind = .ft, .id = "1", .data_dir = data_prefix },
        .bridge_udp_fd = bridge_udp,
        .prng = std.Random.DefaultPrng.init(130),
        .next_spawn_first_ever = true,
    };
    defer node.deinit();

    // 1. Single-node chaos wipe omits first_ever, unlinks files, and clears next_spawn_first_ever.
    const fd1 = c.open(db1a_z, .{ .ACCMODE = .WRONLY, .CREAT = true, .TRUNC = true }, @as(c.mode_t, 0o600));
    try std.testing.expect(fd1 >= 0);
    _ = c.close(fd1);
    node.handleBridgePacket("{\"type\":\"wipe_sqlite\",\"restart_ms\":3000}", 100);
    try std.testing.expectEqual(DiskFault.wipe, node.pending_disk_fault);
    try std.testing.expect(!node.pending_wipe_first_ever);
    node.applyPendingDiskFault();
    try std.testing.expectEqual(DiskFault.none, node.pending_disk_fault);
    try std.testing.expect(c.access(db1a_z, c.F_OK) != 0);
    try std.testing.expect(!node.next_spawn_first_ever);

    // 2. Full-cluster recovery wipe sets first_ever=true and arms next_spawn_first_ever.
    const fd2 = c.open(db1a_z, .{ .ACCMODE = .WRONLY, .CREAT = true, .TRUNC = true }, @as(c.mode_t, 0o600));
    try std.testing.expect(fd2 >= 0);
    _ = c.close(fd2);
    node.handleBridgePacket("{\"type\":\"wipe_sqlite\",\"restart_ms\":500,\"first_ever\":true}", 200);
    try std.testing.expectEqual(DiskFault.wipe, node.pending_disk_fault);
    try std.testing.expect(node.pending_wipe_first_ever);
    node.applyPendingDiskFault();
    try std.testing.expect(c.access(db1a_z, c.F_OK) != 0);
    try std.testing.expect(node.next_spawn_first_ever);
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
