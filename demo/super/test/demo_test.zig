const std = @import("std");
const super = @import("super");
const demo = super.demo;
const sys = super.sys;
const voter_mod = super.voter;
const hud_mod = super.hud;

const posix = std.posix;

const nextBackoffMs = demo.nextBackoffMs;
const HEALTHY_RESET_TICKS = demo.HEALTHY_RESET_TICKS;
const SUPER_KILL_ESCALATE_TICKS = demo.SUPER_KILL_ESCALATE_TICKS;
const SUPERVISE_TICK_MS = demo.SUPERVISE_TICK_MS;
const cleanupDemoTmpDirsWith = demo.cleanupDemoTmpDirsWith;
const HudSnapshotArgs = demo.HudSnapshotArgs;
const formatHudSnapshot = demo.formatHudSnapshot;
const isStaleFtLeader = demo.isStaleFtLeader;
const isStaleXtLeader = demo.isStaleXtLeader;
const advanceTermOnNonLeader = demo.advanceTermOnNonLeader;
const cooldownElapsed = demo.cooldownElapsed;
const rotateLogsIfNeeded = demo.rotateLogsIfNeeded;
const formatLogLine = demo.formatLogLine;
const formatErrorLine = demo.formatErrorLine;
const SuperSlot = demo.SuperSlot;
const isSlotChildPgroupDraining = demo.isSlotChildPgroupDraining;
const SUPER_PGROUP_WAIT_CAP_MS = demo.SUPER_PGROUP_WAIT_CAP_MS;
const writeClusterNodesJson = demo.writeClusterNodesJson;
const writeClusterNodesJsonWithGrace = demo.writeClusterNodesJsonWithGrace;
const HUD_JOIN_GRACE_MS = demo.HUD_JOIN_GRACE_MS;
const HUD_ELECTION_GRACE_MS = demo.HUD_ELECTION_GRACE_MS;
const HUD_OUT_DEGRADE_GRACE_MS = demo.HUD_OUT_DEGRADE_GRACE_MS;
const OutVoterDisplay = demo.OutVoterDisplay;
const xtListenIp = demo.xtListenIp;
const isSimActive = demo.isSimActive;
const xtNonLeaderAppliesToRun = demo.xtNonLeaderAppliesToRun;
const isXtTelemetryLive = demo.isXtTelemetryLive;
const shouldIgnoreActuatorVotedRun = demo.shouldIgnoreActuatorVotedRun;
const canAdoptFollowerLeader = demo.canAdoptFollowerLeader;
const shouldAcceptMirroredControlMeta = demo.shouldAcceptMirroredControlMeta;
const isXtLeaderFresh = demo.isXtLeaderFresh;
const SmallStr = demo.SmallStr;
const clearClusterLeaderIfNode = demo.clearClusterLeaderIfNode;
const isFtSlotReadyForUdp = demo.isFtSlotReadyForUdp;
const setFtSlotFirstEver = demo.setFtSlotFirstEver;
const pollSlotChildPgroupDrain = demo.pollSlotChildPgroupDrain;
const PgroupDrainState = demo.PgroupDrainState;

test "nextBackoffMs requires 10s of active healthy ticks before resetting streak" {
    var streak: u8 = 3;
    // Never became healthy -> streak must not reset.
    try std.testing.expectEqual(@as(u64, 5000), nextBackoffMs(1000, &streak, 0));
    try std.testing.expectEqual(@as(u8, 4), streak);

    // Healthy < 10s (19x500ms) -> still backs off.
    try std.testing.expectEqual(@as(u64, 5000), nextBackoffMs(1000, &streak, HEALTHY_RESET_TICKS - 1));
    try std.testing.expectEqual(@as(u8, 5), streak);

    // Healthy >= 10s (20x500ms) -> streak resets to 0 and returns base delay.
    try std.testing.expectEqual(@as(u64, 1000), nextBackoffMs(1000, &streak, HEALTHY_RESET_TICKS));
    try std.testing.expectEqual(@as(u8, 1), streak);

    // Nested shutdown budget invariant: demo escalation strictly > super-node graceful max (2.6s).
    try std.testing.expect(SUPER_KILL_ESCALATE_TICKS * SUPERVISE_TICK_MS >= 3_500);
}

test "cleanupDemoTmpDirs preserves flock files and skips actively locked gcs dir" {
    const io = std.testing.io;
    const pid = std.c.getpid();
    var tmp = try std.Io.Dir.openDirAbsolute(io, "/tmp", .{});
    defer tmp.close(io);

    // Create a fixed Xt lock file path and ensure cleanupDemoTmpDirs does NOT unlink it.
    var xt_lock_buf: [64]u8 = undefined;
    const xt_lock_name = try std.fmt.bufPrint(&xt_lock_buf, "mxt-lock-xt-test-{d}.lock", .{pid});
    {
        const f = try tmp.createFile(io, xt_lock_name, .{});
        f.close(io);
    }
    defer tmp.deleteFile(io, xt_lock_name) catch {};

    // Create two Ft gcs dirs: one locked (must survive), one unlocked (must be removed).
    var gcs_pfx_buf: [48]u8 = undefined;
    const gcs_pfx = try std.fmt.bufPrint(&gcs_pfx_buf, "mxt-gcs-ztest-{d}-", .{pid});
    var locked_dir_buf: [64]u8 = undefined;
    const locked_dir = try std.fmt.bufPrint(&locked_dir_buf, "{s}locked", .{gcs_pfx});
    var stale_dir_buf: [64]u8 = undefined;
    const stale_dir = try std.fmt.bufPrint(&stale_dir_buf, "{s}stale", .{gcs_pfx});
    try tmp.createDirPath(io, locked_dir);
    defer tmp.deleteTree(io, locked_dir) catch {};
    try tmp.createDirPath(io, stale_dir);
    defer tmp.deleteTree(io, stale_dir) catch {};

    var lock_path_buf: [128]u8 = @splat(0);
    const lock_path_s = try std.fmt.bufPrint(lock_path_buf[0 .. lock_path_buf.len - 1], "/tmp/{s}/1.lock", .{locked_dir});
    lock_path_buf[lock_path_s.len] = 0;
    const lock_path_z: [:0]const u8 = lock_path_buf[0..lock_path_s.len :0];

    const lock_fd = try posix.openat(posix.AT.FDCWD, lock_path_z, .{
        .ACCMODE = .RDWR,
        .CREAT = true,
        .CLOEXEC = true,
    }, 0o644);
    defer sys.closeFd(lock_fd);
    const flock_fn = struct {
        extern "c" fn flock(fd: sys.fd_t, op: c_int) c_int;
    }.flock;
    try std.testing.expectEqual(@as(c_int, 0), flock_fn(lock_fd, 2 | 4)); // LOCK_EX | LOCK_NB

    var xt_pfx_buf: [48]u8 = undefined;
    const xt_pfx = try std.fmt.bufPrint(&xt_pfx_buf, "mxt-demo-ztest-{d}-", .{pid});
    var ft_pfx_buf: [48]u8 = undefined;
    const ft_pfx = try std.fmt.bufPrint(&ft_pfx_buf, "mft-demo-ztest-{d}-", .{pid});
    var xt_demo_buf: [64]u8 = undefined;
    const xt_demo_dir = try std.fmt.bufPrint(&xt_demo_buf, "{s}9", .{xt_pfx});
    try tmp.createDirPath(io, xt_demo_dir);
    defer tmp.deleteTree(io, xt_demo_dir) catch {};

    // include_local_xt=false leaves xt_demo_dir untouched while still cleaning stale_dir.
    cleanupDemoTmpDirsWith(io, false, gcs_pfx, xt_pfx, ft_pfx);
    var xt_kept_dir = try tmp.openDir(io, xt_demo_dir, .{});
    xt_kept_dir.close(io);
    try std.testing.expectError(error.FileNotFound, tmp.openDir(io, stale_dir, .{}));

    // Re-create stale_dir and verify include_local_xt=true cleans both stale_dir and xt_demo_dir.
    try tmp.createDirPath(io, stale_dir);
    cleanupDemoTmpDirsWith(io, true, gcs_pfx, xt_pfx, ft_pfx);

    // Fixed Xt lock file must remain intact.
    const xt_kept = try tmp.openFile(io, xt_lock_name, .{});
    xt_kept.close(io);
    // Locked gcs dir must remain intact.
    var locked_kept = try tmp.openDir(io, locked_dir, .{});
    locked_kept.close(io);
    // Stale unlocked gcs dir and local Xt IPC dir must both be deleted.
    try std.testing.expectError(error.FileNotFound, tmp.openDir(io, stale_dir, .{}));
    try std.testing.expectError(error.FileNotFound, tmp.openDir(io, xt_demo_dir, .{}));
}

test "formatHudSnapshot falls back to fewer log lines instead of dropping on tight buffer" {
    var logs: hud_mod.LogRing = .{};
    var line_buf: [192]u8 = undefined;
    for (0..64) |idx| {
        @memcpy(line_buf[idx * 3 .. idx * 3 + 3], "\"\\x");
    }
    const long_line = line_buf[0..];
    logs.push(long_line);
    logs.push(long_line);
    logs.push(long_line);
    logs.push(long_line);

    const ft_notes: [3]hud_mod.NodeNote = @splat(.{});
    const xt_notes: [3]hud_mod.NodeNote = @splat(.{});
    const toast: hud_mod.Toast = .{};
    const args: HudSnapshotArgs = .{
        .now_ms = 1000,
        .rf_up = true,
        .rf_queued = false,
        .sim = .{},
        .last_control = null,
        .active_dir = 1.0,
        .ft_leader = "1",
        .ft_followers = .{ false, true, true },
        .ft_seq = 10,
        .ft_missions = 2,
        .ft_notes = &ft_notes,
        .xt_leader = "2",
        .xt_followers = .{ true, false, true },
        .xt_seq = 20,
        .xt_lat_us = 1500,
        .xt_imu = 3,
        .xt_out = 3,
        .xt_notes = &xt_notes,
        .toast = &toast,
    };

    // Full 8 KiB buffer includes all 4 lines.
    var full_buf: [8192]u8 = undefined;
    const full_json = formatHudSnapshot(&full_buf, args, &logs) orelse return error.ExpectedJson;
    const full_parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, full_json, .{});
    defer full_parsed.deinit();
    try std.testing.expectEqual(@as(usize, 4), full_parsed.value.object.get("logs").?.array.items.len);

    // Tight buffer that fits prefix + 0 logs (too small for 4 or 2 escaped lines) still emits valid JSON with [].
    var tight_buf: [700]u8 = undefined;
    const tight_json = formatHudSnapshot(&tight_buf, args, &logs) orelse return error.ExpectedFallbackJson;
    const tight_parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, tight_json, .{});
    defer tight_parsed.deinit();
    try std.testing.expectEqual(@as(usize, 0), tight_parsed.value.object.get("logs").?.array.items.len);
}

test "Raft term filtering rejects deposed Ft and Xt leaders even with stale followers" {
    // Deposed Ft leader at term 3 (even reporting 2 followers and higher seq!) is rejected once term 4 is active.
    try std.testing.expect(isStaleFtLeader("2", 4, 100, 2, 100, "1", 3, 105, 2));
    // New Ft leader at term 5 is accepted even with 0 followers initially.
    try std.testing.expect(!isStaleFtLeader("2", 4, 100, 2, 100, "3", 5, 100, 0));
    // Same-term lower-seq different node is rejected.
    try std.testing.expect(isStaleFtLeader("2", 4, 100, 2, 100, "1", 4, 99, 2));

    // Deposed Xt leader on same run at term 2 (even with 2 stale followers) is rejected at term 3.
    try std.testing.expect(isStaleXtLeader(true, "2", 3, 2, true, "1", 2, 2));
    // New Xt leader on same run at term 4 is accepted immediately.
    try std.testing.expect(!isStaleXtLeader(true, "2", 3, 2, true, "3", 4, 0));
    // Unretired 0-follower minority on a different run cannot hijack an active leader with fresh control.
    try std.testing.expect(isStaleXtLeader(false, "2", 9, 2, true, "1", 1, 0));
    // Different run IS accepted once old control goes stale or the new run already has a follower.
    try std.testing.expect(!isStaleXtLeader(false, "2", 9, 2, false, "1", 1, 0));
    try std.testing.expect(!isStaleXtLeader(false, "2", 9, 2, true, "1", 1, 1));
}

test "non-leader candidate term inflation does not poison Ft or Xt leader term" {
    // Partitioned Ft follower "2" cycling elections to term 10 must not raise ft_term above active leader "1" at term 5.
    var ft_term_state: i64 = 5;
    ft_term_state = advanceTermOnNonLeader(ft_term_state, "1", "2", 10);
    try std.testing.expectEqual(@as(i64, 5), ft_term_state);
    try std.testing.expect(!isStaleFtLeader("1", ft_term_state, 40, 2, 100, "1", 5, 41, 2));

    // When active leader "1" itself steps down to term 6, the watermark updates so delayed term 5 packets are rejected.
    ft_term_state = advanceTermOnNonLeader(ft_term_state, "1", "1", 6);
    try std.testing.expectEqual(@as(i64, 6), ft_term_state);
    try std.testing.expect(isStaleFtLeader("1", ft_term_state, 40, 2, 100, "1", 5, 41, 2));

    // Same invariant holds for partitioned Xt candidate "3" on the same run.
    var xt_term_state: i64 = 4;
    xt_term_state = advanceTermOnNonLeader(xt_term_state, "1", "3", 12);
    try std.testing.expectEqual(@as(i64, 4), xt_term_state);
    try std.testing.expect(!isStaleXtLeader(true, "1", xt_term_state, 2, true, "1", 4, 2));
}

test "cooldownElapsed allows immediate firing on freshly booted hosts when last_ms is zero" {
    try std.testing.expect(cooldownElapsed(1_000, 0, 45_000));
    try std.testing.expect(!cooldownElapsed(10_000, 5_000, 15_000));
    try std.testing.expect(cooldownElapsed(20_000, 5_000, 15_000));
}

test "rotateLogsIfNeeded flags missing when tracked log file is unlinked" {
    const pid = std.c.getpid();
    var p_buf: [96]u8 = @splat(0);
    const p_s = try std.fmt.bufPrint(p_buf[0 .. p_buf.len - 1], "/tmp/mxt_missing_log_{d}.log", .{pid});
    p_buf[p_s.len] = 0;
    const path_z: [:0]const u8 = p_buf[0..p_s.len :0];
    defer _ = std.c.unlink(path_z.ptr);

    const fd = try posix.openat(posix.AT.FDCWD, path_z, .{
        .ACCMODE = .WRONLY,
        .CREAT = true,
        .TRUNC = true,
        .CLOEXEC = true,
    }, 0o644);
    defer sys.closeFd(fd);

    const prev_err_fd = demo.error_log_fd;
    const prev_log_fd = demo.log_file_tracked_fd;
    defer {
        demo.error_log_fd = prev_err_fd;
        demo.log_file_tracked_fd = prev_log_fd;
    }
    demo.error_log_fd = null;
    demo.log_file_tracked_fd = fd;

    const ok_res = rotateLogsIfNeeded(p_s);
    try std.testing.expect(!ok_res.missing);
    try std.testing.expect(!ok_res.error_log_missing);

    _ = std.c.unlink(path_z.ptr);
    const gone_res = rotateLogsIfNeeded(p_s);
    try std.testing.expect(gone_res.missing);
    try std.testing.expect(!gone_res.error_log_missing);
}

test "formatLogLine and formatErrorLine truncate long messages with ellipsis instead of dropping" {
    var long_msg: [700]u8 = undefined;
    @memset(&long_msg, 'x');
    var buf: [512]u8 = undefined;
    const out = formatLogLine(&buf, "LONG {s}", .{&long_msg});
    try std.testing.expectEqual(@as(usize, 512), out.len);
    try std.testing.expect(std.mem.endsWith(u8, out, "..."));
    try std.testing.expect(std.mem.indexOf(u8, out, "LONG xxx") != null);

    var err_buf: [512]u8 = undefined;
    const err_out = formatErrorLine(&err_buf, "ERR {s}", .{&long_msg});
    try std.testing.expectEqual(@as(usize, 512), err_out.len);
    try std.testing.expect(std.mem.endsWith(u8, err_out, "...\n"));
    try std.testing.expect(std.mem.indexOf(u8, err_out, "ERR xxx") != null);
}

test "isSlotChildPgroupDraining waits on live pgroup and bounds wait against PID reuse" {
    const getpgrp_fn = struct {
        extern "c" fn getpgrp() sys.pid_t;
    }.getpgrp;
    var slot = SuperSlot{
        .kind = "xt",
        .id = "1",
        .idx = 0,
        .child_bin = "",
        .extra_flag = "",
        .extra_val = "",
        .bridge_bind_port = 0,
        .out_target_port = 0,
        .tcp_base_port = 0,
        .last_child_pid = getpgrp_fn(),
    };
    // Current process group is alive -> draining returns true initially, then clears after cap.
    try std.testing.expect(isSlotChildPgroupDraining(&slot, 1_000));
    try std.testing.expect(isSlotChildPgroupDraining(&slot, 1_000 + SUPER_PGROUP_WAIT_CAP_MS - 1));
    try std.testing.expect(!isSlotChildPgroupDraining(&slot, 1_000 + SUPER_PGROUP_WAIT_CAP_MS));
    try std.testing.expectEqual(@as(sys.pid_t, 0), slot.last_child_pid);

    // Non-existent process group clears immediately without waiting.
    slot.last_child_pid = 99_999_999;
    try std.testing.expect(!isSlotChildPgroupDraining(&slot, 5_000));
    try std.testing.expectEqual(@as(sys.pid_t, 0), slot.last_child_pid);
}

test "writeClusterNodesJson keeps live healthy nodes electing or joining during Raft transitions" {
    var notes: [3]hud_mod.NodeNote = @splat(.{});
    var buf: [512]u8 = undefined;

    // 1. Election after leader-1 power-off: live nodes 2 & 3 are electing, dead node 1 is offline.
    notes[0].set("power-off", 1_000, 4_200);
    var w: std.Io.Writer = .fixed(&buf);
    try writeClusterNodesJson(&w, "", .{ false, false, false }, .{ false, true, true }, &notes, 1_000, 0, 1_500);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, w.buffered(), .{});
    try std.testing.expectEqualStrings("offline", parsed.value.array.items[0].object.get("role").?.string);
    try std.testing.expectEqualStrings("power-off", parsed.value.array.items[0].object.get("note").?.string);
    try std.testing.expectEqualStrings("electing", parsed.value.array.items[1].object.get("role").?.string);
    try std.testing.expectEqualStrings("electing", parsed.value.array.items[2].object.get("role").?.string);
    parsed.deinit();

    // 2. Post-cut-net election: all 3 live gates emit electing while cut-net retains its note.
    notes = @splat(.{});
    notes[0].set("cut-net", 1_000, 4_500);
    w = .fixed(&buf);
    try writeClusterNodesJson(&w, "", .{ false, false, false }, .{ true, true, true }, &notes, 5_000, 0, 5_200);
    parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, w.buffered(), .{});
    try std.testing.expectEqualStrings("electing", parsed.value.array.items[0].object.get("role").?.string);
    try std.testing.expectEqualStrings("cut-net", parsed.value.array.items[0].object.get("note").?.string);
    try std.testing.expectEqualStrings("electing", parsed.value.array.items[1].object.get("role").?.string);
    try std.testing.expectEqualStrings("electing", parsed.value.array.items[2].object.get("role").?.string);
    parsed.deinit();

    // 3. New leader elected at 5_500 reporting only follower [1]: healthy live node 3 stays follower
    // within HUD_JOIN_GRACE_MS, whereas faulted node 1 still reflects followers[0]=true -> follower
    // and faulted node 1 if unjoined or dead node stays offline.
    notes = @splat(.{});
    notes[0].set("cut-net", 1_000, 4_500);
    w = .fixed(&buf);
    // Leader="2", followers=[true, false, false], live=[true, true, true]: node 3 (live, clean note) -> follower within grace.
    try writeClusterNodesJson(&w, "2", .{ true, false, false }, .{ true, true, true }, &notes, 5_000, 5_500, 5_600);
    parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, w.buffered(), .{});
    try std.testing.expectEqualStrings("follower", parsed.value.array.items[0].object.get("role").?.string);
    try std.testing.expectEqualStrings("leader", parsed.value.array.items[1].object.get("role").?.string);
    try std.testing.expectEqualStrings("follower", parsed.value.array.items[2].object.get("role").?.string);
    parsed.deinit();

    // Unjoined node with an active fault note or dead gate during join grace is offline (not promoted).
    notes = @splat(.{});
    notes[0].set("power-off", 5_400, 4_200);
    w = .fixed(&buf);
    try writeClusterNodesJson(&w, "2", .{ false, false, true }, .{ false, true, true }, &notes, 5_000, 5_500, 5_600);
    parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, w.buffered(), .{});
    try std.testing.expectEqualStrings("offline", parsed.value.array.items[0].object.get("role").?.string);
    parsed.deinit();

    // After HUD_JOIN_GRACE_MS expires, an unjoined node reverts to offline.
    notes = @splat(.{});
    w = .fixed(&buf);
    try writeClusterNodesJson(&w, "2", .{ true, false, false }, .{ true, true, true }, &notes, 5_000, 5_500, 5_500 + HUD_JOIN_GRACE_MS);
    parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, w.buffered(), .{});
    try std.testing.expectEqualStrings("offline", parsed.value.array.items[2].object.get("role").?.string);
    parsed.deinit();

    // 4. Expired HUD_ELECTION_GRACE_MS (real blackout): live nodes fall through to offline.
    notes = @splat(.{});
    w = .fixed(&buf);
    try writeClusterNodesJson(&w, "", .{ false, false, false }, .{ true, true, true }, &notes, 5_000, 0, 5_000 + HUD_ELECTION_GRACE_MS);
    parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, w.buffered(), .{});
    for (parsed.value.array.items) |item| {
        try std.testing.expectEqualStrings("offline", item.object.get("role").?.string);
    }
    parsed.deinit();

    // 5. Custom election grace stays electing past HUD_ELECTION_GRACE_MS and expires at custom grace.
    const custom_grace_ms: u64 = HUD_ELECTION_GRACE_MS + 2_000;
    notes = @splat(.{});
    w = .fixed(&buf);
    try writeClusterNodesJsonWithGrace(&w, "", .{ false, false, false }, .{ true, true, true }, &notes, 5_000, 0, custom_grace_ms, 5_000 + HUD_ELECTION_GRACE_MS + 500);
    parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, w.buffered(), .{});
    for (parsed.value.array.items) |item| {
        try std.testing.expectEqualStrings("electing", item.object.get("role").?.string);
    }
    parsed.deinit();

    w = .fixed(&buf);
    try writeClusterNodesJsonWithGrace(&w, "", .{ false, false, false }, .{ true, true, true }, &notes, 5_000, 0, custom_grace_ms, 5_000 + custom_grace_ms);
    parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, w.buffered(), .{});
    for (parsed.value.array.items) |item| {
        try std.testing.expectEqualStrings("offline", item.object.get("role").?.string);
    }
    parsed.deinit();
}

test "xtListenIp binds localhost locally and 0.0.0.0 with external Xt" {
    try std.testing.expectEqual([4]u8{ 127, 0, 0, 1 }, xtListenIp(null));
    try std.testing.expectEqual([4]u8{ 0, 0, 0, 0 }, xtListenIp("1=192.168.0.207:49101"));
}

test "isSimActive stays false before bridge_ready_sent even if X-Plane initially reports unpaused" {
    try std.testing.expect(!isSimActive(false, false, false));
    try std.testing.expect(!isSimActive(true, false, true));
    try std.testing.expect(isSimActive(false, false, true));
    try std.testing.expect(isSimActive(false, true, false));
}

test "xtNonLeaderAppliesToRun blocks delayed other-run non-leader status from clearing live leader" {
    try std.testing.expect(xtNonLeaderAppliesToRun("", "runA"));
    try std.testing.expect(xtNonLeaderAppliesToRun("runB", null));
    try std.testing.expect(xtNonLeaderAppliesToRun("runB", ""));
    try std.testing.expect(xtNonLeaderAppliesToRun("runB", "runB"));
    try std.testing.expect(!xtNonLeaderAppliesToRun("runB", "runA"));
}

test "quorum leader run transition retires previous run against paused delayed leader status" {
    var v: voter_mod.ActuatorVoter = .{};
    // Simulate active runA before any actuator_voted arrives (e.g. paused), then quorum switches to runB.
    try std.testing.expect(!v.isRetiredRun("runA"));
    v.retireRun("runA");
    try std.testing.expect(v.isRetiredRun("runA"));
    try std.testing.expect(!v.isRetiredRun("runB"));
}

test "isXtTelemetryLive requires a live flight-bridge unless in --no-xplane mode" {
    try std.testing.expect(!isXtTelemetryLive(false, false, true, false));
    try std.testing.expect(!isXtTelemetryLive(false, true, false, false));
    try std.testing.expect(!isXtTelemetryLive(false, true, true, true));
    try std.testing.expect(isXtTelemetryLive(false, true, true, false));
    try std.testing.expect(isXtTelemetryLive(true, false, false, true));
}

test "cleanupDemoTmpDirs removes >128 IPC dirs across batches while keeping locked gcs dir" {
    const io = std.testing.io;
    const pid = std.c.getpid();
    var tmp = try std.Io.Dir.openDirAbsolute(io, "/tmp", .{});
    defer tmp.close(io);

    var gcs_pfx_buf: [48]u8 = undefined;
    const gcs_pfx = try std.fmt.bufPrint(&gcs_pfx_buf, "mxt-gcs-btest-{d}-", .{pid});
    var xt_pfx_buf: [48]u8 = undefined;
    const xt_pfx = try std.fmt.bufPrint(&xt_pfx_buf, "mxt-demo-btest-{d}-", .{pid});
    var ft_pfx_buf: [48]u8 = undefined;
    const ft_pfx = try std.fmt.bufPrint(&ft_pfx_buf, "mft-demo-btest-{d}-", .{pid});

    // 1. Create 1 locked gcs dir + 10 unlocked gcs dirs.
    var locked_dir_buf: [64]u8 = undefined;
    const locked_dir = try std.fmt.bufPrint(&locked_dir_buf, "{s}locked", .{gcs_pfx});
    try tmp.createDirPath(io, locked_dir);
    defer tmp.deleteTree(io, locked_dir) catch {};

    var lock_path_buf: [128]u8 = @splat(0);
    const lock_path_s = try std.fmt.bufPrint(lock_path_buf[0 .. lock_path_buf.len - 1], "/tmp/{s}/1.lock", .{locked_dir});
    lock_path_buf[lock_path_s.len] = 0;
    const lock_path_z: [:0]const u8 = lock_path_buf[0..lock_path_s.len :0];
    const lock_fd = try posix.openat(posix.AT.FDCWD, lock_path_z, .{
        .ACCMODE = .RDWR,
        .CREAT = true,
        .CLOEXEC = true,
    }, 0o644);
    defer sys.closeFd(lock_fd);
    const flock_fn = struct {
        extern "c" fn flock(fd: sys.fd_t, op: c_int) c_int;
    }.flock;
    try std.testing.expectEqual(@as(c_int, 0), flock_fn(lock_fd, 2 | 4));

    const gcs_unlocked_count: usize = 10;
    var name_buf: [64]u8 = undefined;
    for (0..gcs_unlocked_count) |idx| {
        const dname = try std.fmt.bufPrint(&name_buf, "{s}u{d:0>3}", .{ gcs_pfx, idx });
        try tmp.createDirPath(io, dname);
    }
    defer {
        for (0..gcs_unlocked_count) |idx| {
            const dname = std.fmt.bufPrint(&name_buf, "{s}u{d:0>3}", .{ gcs_pfx, idx }) catch break;
            tmp.deleteTree(io, dname) catch {};
        }
    }

    // 2. Create 150 matching xt IPC dirs (>128 batch cap).
    const xt_dir_count: usize = 150;
    for (0..xt_dir_count) |idx| {
        const dname = try std.fmt.bufPrint(&name_buf, "{s}{d:0>3}", .{ xt_pfx, idx });
        try tmp.createDirPath(io, dname);
    }
    defer {
        for (0..xt_dir_count) |idx| {
            const dname = std.fmt.bufPrint(&name_buf, "{s}{d:0>3}", .{ xt_pfx, idx }) catch break;
            tmp.deleteTree(io, dname) catch {};
        }
    }

    cleanupDemoTmpDirsWith(io, true, gcs_pfx, xt_pfx, ft_pfx);

    // Locked gcs dir survives.
    var locked_kept = try tmp.openDir(io, locked_dir, .{});
    locked_kept.close(io);

    // All 10 unlocked gcs dirs and all 150 xt dirs are removed.
    for (0..gcs_unlocked_count) |idx| {
        const dname = try std.fmt.bufPrint(&name_buf, "{s}u{d:0>3}", .{ gcs_pfx, idx });
        try std.testing.expectError(error.FileNotFound, tmp.openDir(io, dname, .{}));
    }
    for (0..xt_dir_count) |idx| {
        const dname = try std.fmt.bufPrint(&name_buf, "{s}{d:0>3}", .{ xt_pfx, idx });
        try std.testing.expectError(error.FileNotFound, tmp.openDir(io, dname, .{}));
    }
}

test "shouldIgnoreActuatorVotedRun drops retired runs" {
    var voter: voter_mod.ActuatorVoter = .{};
    voter.observeAppliedRun("run-1", 10);
    voter.retireRun("run-1");
    voter.observeAppliedRun("run-2", 11);

    try std.testing.expect(shouldIgnoreActuatorVotedRun(&voter, "run-1"));
    try std.testing.expect(!shouldIgnoreActuatorVotedRun(&voter, "run-2"));
    try std.testing.expect(!shouldIgnoreActuatorVotedRun(&voter, null));
    try std.testing.expect(!shouldIgnoreActuatorVotedRun(&voter, ""));
}

test "canAdoptFollowerLeader rejects recently cleared leader hearsay for 5s" {
    try std.testing.expect(!canAdoptFollowerLeader("1", "2", "1", 10_000, 12_000));
    try std.testing.expect(!canAdoptFollowerLeader("1", "1", "", 10_000, 12_000));
    try std.testing.expect(!canAdoptFollowerLeader("bad", "2", "", 10_000, 12_000));
    try std.testing.expect(canAdoptFollowerLeader("1", "2", "1", 10_000, 15_000));
    try std.testing.expect(canAdoptFollowerLeader("3", "2", "1", 10_000, 12_000));
}

test "shouldAcceptMirroredControlMeta drops outlier, empty, and recently cleared leader" {
    try std.testing.expect(!shouldAcceptMirroredControlMeta("1", 0, false, "", 10_000, 12_000));
    try std.testing.expect(!shouldAcceptMirroredControlMeta("1", 3, true, "", 10_000, 12_000));
    try std.testing.expect(!shouldAcceptMirroredControlMeta("1", 3, false, "1", 10_000, 14_999));
    try std.testing.expect(shouldAcceptMirroredControlMeta("1", 3, false, "1", 10_000, 15_000));
    try std.testing.expect(shouldAcceptMirroredControlMeta("2", 3, false, "1", 10_000, 12_000));
}

test "isXtLeaderFresh preserves quorum protection while paused or at 10Hz UART" {
    // Paused: last_control_ms is old, but leader status arrived 1s ago -> fresh.
    try std.testing.expect(isXtLeaderFresh(19_000, 5_000, 20_000));
    // UART 10Hz gap or slow control with recent leader status -> fresh.
    try std.testing.expect(isXtLeaderFresh(17_500, null, 20_000));
    // Control packet arrived 2.5s ago even without leader status timestamp -> fresh.
    try std.testing.expect(isXtLeaderFresh(0, 17_500, 20_000));
    // Both timestamps >= 3s old -> stale.
    try std.testing.expect(!isXtLeaderFresh(17_000, 17_000, 20_000));
    try std.testing.expect(!isXtLeaderFresh(0, null, 20_000));
}

test "clearClusterLeaderIfNode clears matching leader only and records cleared_leader" {
    var leader: SmallStr = .{};
    var followers: SmallStr = .{};
    var cleared: SmallStr = .{};
    var mask: [3]bool = .{ false, true, true };
    var lost_ms: u64 = 0;
    leader.set("1");
    followers.set("[2, 3]");

    // Non-matching node leaves leader state intact.
    try std.testing.expect(!clearClusterLeaderIfNode("2", &leader, &followers, &mask, &lost_ms, &cleared, 10_000));
    try std.testing.expect(leader.eql("1"));
    try std.testing.expect(cleared.isEmpty());

    // Matching node clears leader, followers, mask, and populates cleared_leader + lost_ms.
    try std.testing.expect(clearClusterLeaderIfNode("1", &leader, &followers, &mask, &lost_ms, &cleared, 12_345));
    try std.testing.expect(leader.isEmpty());
    try std.testing.expect(followers.isEmpty());
    try std.testing.expectEqual([3]bool{ false, false, false }, mask);
    try std.testing.expectEqual(@as(u64, 12_345), lost_ms);
    try std.testing.expect(cleared.eql("1"));

    // Empty leader returns false cleanly.
    try std.testing.expect(!clearClusterLeaderIfNode("1", &leader, &followers, &mask, &lost_ms, &cleared, 13_000));
}

test "isFtSlotReadyForUdp requires matching live non-killing ft slot" {
    const slots = [_]SuperSlot{
        .{ .kind = "xt", .id = "1", .idx = 0, .child_bin = "", .extra_flag = "", .extra_val = "", .bridge_bind_port = 0, .out_target_port = 0, .tcp_base_port = 0, .spawned_idx = 0 },
        .{ .kind = "ft", .id = "1", .idx = 0, .child_bin = "", .extra_flag = "", .extra_val = "", .bridge_bind_port = 0, .out_target_port = 0, .tcp_base_port = 0, .spawned_idx = 1 },
        .{ .kind = "ft", .id = "2", .idx = 1, .child_bin = "", .extra_flag = "", .extra_val = "", .bridge_bind_port = 0, .out_target_port = 0, .tcp_base_port = 0, .spawned_idx = 2, .killing = true },
        .{ .kind = "ft", .id = "3", .idx = 2, .child_bin = "", .extra_flag = "", .extra_val = "", .bridge_bind_port = 0, .out_target_port = 0, .tcp_base_port = 0, .spawned_idx = 3 },
    };
    const pids = [_]sys.pid_t{ 101, 201, 202, 0 };

    try std.testing.expect(isFtSlotReadyForUdp(&slots, &pids, 0));
    try std.testing.expect(!isFtSlotReadyForUdp(&slots, &pids, 1));
    try std.testing.expect(!isFtSlotReadyForUdp(&slots, &pids, 2));
}

test "pollSlotChildPgroupDrain returns draining, timed_out, then clear" {
    const getpgrp_fn = struct {
        extern "c" fn getpgrp() sys.pid_t;
    }.getpgrp;
    var slot = SuperSlot{
        .kind = "ft",
        .id = "2",
        .idx = 1,
        .child_bin = "",
        .extra_flag = "",
        .extra_val = "",
        .bridge_bind_port = 0,
        .out_target_port = 0,
        .tcp_base_port = 0,
        .last_child_pid = getpgrp_fn(),
    };
    try std.testing.expectEqual(PgroupDrainState.draining, pollSlotChildPgroupDrain(&slot, 2_000));
    try std.testing.expectEqual(PgroupDrainState.draining, pollSlotChildPgroupDrain(&slot, 2_000 + SUPER_PGROUP_WAIT_CAP_MS - 1));
    try std.testing.expectEqual(PgroupDrainState.timed_out, pollSlotChildPgroupDrain(&slot, 2_000 + SUPER_PGROUP_WAIT_CAP_MS));
    try std.testing.expectEqual(@as(sys.pid_t, 0), slot.last_child_pid);
    try std.testing.expectEqual(PgroupDrainState.clear, pollSlotChildPgroupDrain(&slot, 5_000));
}

test "OutVoterDisplay upgrades immediately on startup and recovery" {
    var d: OutVoterDisplay = .{};
    try std.testing.expectEqual(@as(u8, 0), d.value(100));

    // Ignored < 2 votes at startup.
    d.observeVote(1, false, 110);
    try std.testing.expectEqual(@as(u8, 0), d.value(110));

    // 0 -> 2 immediately.
    d.observeVote(2, false, 120);
    try std.testing.expectEqual(@as(u8, 2), d.value(120));

    // 2 -> 3 immediately.
    d.observeVote(3, false, 125);
    try std.testing.expectEqual(@as(u8, 3), d.value(125));

    // Reset (blackout) -> 0 immediately, then recover 0 -> 2 -> 3 immediately.
    d.reset();
    try std.testing.expectEqual(@as(u8, 0), d.value(200));
    d.observeVote(2, false, 210);
    try std.testing.expectEqual(@as(u8, 2), d.value(210));
    d.observeVote(3, false, 215);
    try std.testing.expectEqual(@as(u8, 3), d.value(215));
}

test "OutVoterDisplay hides transient Wi-Fi stagger and clears grace timer on 3/3" {
    var d: OutVoterDisplay = .{};
    d.observeVote(3, false, 1_000);

    // 2nd Pi arrives at t=1_050, 3rd Pi arrives 8ms later at t=1_058.
    d.observeVote(2, false, 1_050);
    try std.testing.expectEqual(@as(u8, 3), d.value(1_055));
    d.observeVote(3, false, 1_058);
    try std.testing.expectEqual(@as(u8, 3), d.value(1_058));
    try std.testing.expectEqual(@as(?u64, null), d.degrade_since_ms);

    // Next stagger much later at t=1_500 must start a fresh grace window rather than degrading immediately.
    d.observeVote(2, false, 1_500);
    try std.testing.expectEqual(@as(u8, 3), d.value(1_500 + HUD_OUT_DEGRADE_GRACE_MS - 1));
    d.observeVote(3, false, 1_500 + HUD_OUT_DEGRADE_GRACE_MS - 1);
    try std.testing.expectEqual(@as(u8, 3), d.value(1_500 + HUD_OUT_DEGRADE_GRACE_MS + 50));
}

test "OutVoterDisplay degrades cleanly at grace expiry on sustained 2/3" {
    var d: OutVoterDisplay = .{};
    d.observeVote(3, false, 2_000);

    // Repeated 2/3 votes do not push out degrade_since_ms.
    d.observeVote(2, false, 2_100);
    try std.testing.expectEqual(@as(?u64, 2_100), d.degrade_since_ms);
    d.observeVote(2, false, 2_180);
    try std.testing.expectEqual(@as(?u64, 2_100), d.degrade_since_ms);
    try std.testing.expectEqual(@as(u8, 3), d.value(2_100 + HUD_OUT_DEGRADE_GRACE_MS - 1));

    // Degrades at exact boundary via observeVote.
    d.observeVote(2, false, 2_100 + HUD_OUT_DEGRADE_GRACE_MS);
    try std.testing.expectEqual(@as(u8, 2), d.value(2_100 + HUD_OUT_DEGRADE_GRACE_MS));

    // Also degrades at exact boundary purely via value(t) even if no further votes arrive.
    d.observeVote(3, false, 3_000);
    d.observeVote(2, false, 3_050);
    try std.testing.expectEqual(@as(u8, 3), d.value(3_050 + HUD_OUT_DEGRADE_GRACE_MS - 1));
    try std.testing.expectEqual(@as(u8, 2), d.value(3_050 + HUD_OUT_DEGRADE_GRACE_MS));
    try std.testing.expectEqual(@as(?u64, null), d.degrade_since_ms);
}

test "OutVoterDisplay drops 3->2 immediately on outlier or bad CRC without fabricating 2 from 0" {
    var d: OutVoterDisplay = .{};
    // Never fabricate 2/3 from 0/3.
    d.observeDegraded();
    try std.testing.expectEqual(@as(u8, 0), d.value(100));

    // Case A: rogue arrived 1st or 2nd -> observeVote(2, has_outlier=true).
    d.observeVote(3, false, 1_000);
    d.observeVote(2, true, 1_010);
    try std.testing.expectEqual(@as(u8, 2), d.value(1_010));
    try std.testing.expectEqual(@as(?u64, null), d.degrade_since_ms);

    // Case B: rogue arrived 3rd (voters=0, outlier!=null) or bad actuator CRC -> observeDegraded().
    d.observeVote(3, false, 2_000);
    d.observeVote(2, false, 2_010); // even if a grace timer is pending
    d.observeDegraded();
    try std.testing.expectEqual(@as(u8, 2), d.value(2_010));
    try std.testing.expectEqual(@as(?u64, null), d.degrade_since_ms);
}

test "setFtSlotFirstEver updates only the matching ft slot" {
    var slots = [_]SuperSlot{
        .{ .kind = "xt", .id = "2", .idx = 1, .child_bin = "", .extra_flag = "", .extra_val = "", .bridge_bind_port = 0, .out_target_port = 0, .tcp_base_port = 0, .spawned_idx = 0 },
        .{ .kind = "ft", .id = "1", .idx = 0, .child_bin = "", .extra_flag = "", .extra_val = "", .bridge_bind_port = 0, .out_target_port = 0, .tcp_base_port = 0, .spawned_idx = 1 },
        .{ .kind = "ft", .id = "2", .idx = 1, .child_bin = "", .extra_flag = "", .extra_val = "", .bridge_bind_port = 0, .out_target_port = 0, .tcp_base_port = 0, .spawned_idx = 2 },
        .{ .kind = "ft", .id = "3", .idx = 2, .child_bin = "", .extra_flag = "", .extra_val = "", .bridge_bind_port = 0, .out_target_port = 0, .tcp_base_port = 0, .spawned_idx = 3 },
    };

    setFtSlotFirstEver(&slots, 1, true);
    try std.testing.expect(!slots[0].ft_first_ever);
    try std.testing.expect(!slots[1].ft_first_ever);
    try std.testing.expect(slots[2].ft_first_ever);
    try std.testing.expect(!slots[3].ft_first_ever);

    setFtSlotFirstEver(&slots, 1, false);
    try std.testing.expect(!slots[2].ft_first_ever);
}
