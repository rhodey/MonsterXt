const std = @import("std");
const posix = std.posix;
const sys = @import("sys.zig");
const voter_mod = @import("voter.zig");
const xplane = @import("xplane.zig");
const hud_mod = @import("hud.zig");

// Must match demo/autopilot/step.c & demo/cluster/src/autopilot.rs!
const MODE_ORBIT: u32 = 0;
const MODE_AILERON_ROLL: u32 = 1;
const MODE_BARREL_ROLL: u32 = 2;
const MODE_LOOP: u32 = 3;
const MODE_HIGH_G_TURN: u32 = 4;
const MODE_DIVE: u32 = 5;

const PHASE_IDLE: u32 = 0;

const NODE_IDS = [_][]const u8{ "1", "2", "3" };
const SHOW_SEQUENCE = [_]u32{ MODE_AILERON_ROLL, MODE_BARREL_ROLL, MODE_LOOP, MODE_HIGH_G_TURN };

// SF Bay soft geofence center (Treasure Island / Berkeley — matches step.c).
const SF_HOME_LAT_DEG: f32 = 37.82;
const SF_HOME_LON_DEG: f32 = -122.34;
const SF_HOME_COS_LAT: f32 = 0.7899;
const SF_RIM_NM: f32 = 10.5;
const SF_WEST_RIM_LON: f32 = -122.54;
const SF_MAX_VALID_NM: f32 = 100.0;

const ChaosFault = enum {
    xt_corrupt_imu,
    ft_worker_damage,
    xt_bitflip,
    xt_imu_crc_bad,
    ft_worker_crash,
    xt_worker_damage,
    xt_actuator_crc_bad,
    ft_net_partition,
    xt_worker_crash,
    xt_leader_rf_fail,
    ft_worker_freeze,
    xt_net_partition,
    xt_actuator_disagree,
    ft_power_off_follower,
    xt_worker_freeze,
    rf_crc_bad,
    ft_packet_loss,
    xt_power_off_follower,
    ft_sqlite_gone,
    xt_packet_loss,
    ft_power_off_leader,
    xt_power_off_leader,
    ft_sqlite_damage,
    rf_blackout,
};

const ALL_CHAOS_FAULTS = [_]ChaosFault{
    .xt_corrupt_imu,
    .ft_worker_damage,
    .xt_bitflip,
    .xt_imu_crc_bad,
    .ft_worker_crash,
    .xt_worker_damage,
    .xt_actuator_crc_bad,
    .ft_net_partition,
    .xt_worker_crash,
    .xt_leader_rf_fail,
    .ft_worker_freeze,
    .xt_net_partition,
    .xt_actuator_disagree,
    .ft_power_off_follower,
    .xt_worker_freeze,
    .rf_crc_bad,
    .ft_packet_loss,
    .xt_power_off_follower,
    .ft_sqlite_gone,
    .xt_packet_loss,
    .ft_power_off_leader,
    .xt_power_off_leader,
    .ft_sqlite_damage,
    .rf_blackout,
};

const BRIDGE_XT_PORT: u16 = 49100;
const BRIDGE_FT_PORT: u16 = 49200;
const DIRECTOR_UDP_PORT: u16 = 49300;
const BRIDGE_CTRL_PORT: u16 = 49301;

// Stall-tolerant active-loop supervision budgets (500ms tick advances at most once per poll iteration).
const SUPERVISE_TICK_MS: u64 = 500;
const SUPER_HANG_TICKS: u32 = 12; // 6.0s active time with no super_hb
const SUPER_KILL_ESCALATE_TICKS: u32 = 7; // 3.5s active SIGTERM grace before SIGKILL
const BRIDGE_HANG_UNPAUSED_TICKS: u32 = 10; // 5.0s active time with no bridge RX
const BRIDGE_HANG_BOOT_TICKS: u32 = 20; // 10.0s active boot grace
const HEALTHY_RESET_TICKS: u32 = 20; // 10.0s active healthy time resets crash_streak
const CHILD_UNREAPABLE_LOG_TICKS: u32 = 10; // 5.0s active time unreapable after SIGKILL
const CHILD_KILL_RETRY_MS: u64 = 250;
const HUD_NODE_LIVE_TTL_MS: u64 = 3_500;
const HUD_ELECTION_GRACE_MS: u64 = 3_000;
const HUD_ELECTION_GRACE_PI_115200_MS: u64 = 5_000;
const HUD_JOIN_GRACE_MS: u64 = 1_000;
const FT_MANEUVER_INFLIGHT_TIMEOUT_MS: u64 = 3_000;
const FT_WIPE_IGNORE_MS: u64 = 400;
const XT_BLACKOUT_ALERT_MS: u64 = 2_500;
const XT_BLACKOUT_ALERT_PI_115200_MS: u64 = 5_000;
const EXT_XT_SILENT_MS: u64 = 10_000;
const EXT_XT_BOOT_GRACE_MS: u64 = 15_000;

fn modeName(mode: u32) []const u8 {
    return switch (mode) {
        MODE_ORBIT => "ORBIT",
        MODE_AILERON_ROLL => "ROLL",
        MODE_BARREL_ROLL => "BARREL",
        MODE_LOOP => "LOOP",
        MODE_HIGH_G_TURN => "TURN",
        MODE_DIVE => "DIVE",
        else => "UNKNOWN",
    };
}

fn dirSuffix(mode: u32, dir: f32) []const u8 {
    return switch (mode) {
        MODE_AILERON_ROLL, MODE_BARREL_ROLL => if (dir < 0.0) " LEFT" else " RIGHT",
        MODE_HIGH_G_TURN => if (dir < 0.0) " LEFT HARD" else " RIGHT HARD",
        else => "",
    };
}

fn phaseName(phase: u32) []const u8 {
    return switch (phase) {
        0 => "IDLE",
        1 => "ENTRY",
        2 => "EXEC",
        3 => "RECOVER",
        else => "?",
    };
}

fn insideStartBox(alt_ft: f32) bool {
    return alt_ft >= 7000.0 and alt_ft <= 12000.0;
}

fn nodeIndex(id: []const u8) ?usize {
    if (std.mem.eql(u8, id, "1")) return 0;
    if (std.mem.eql(u8, id, "2")) return 1;
    if (std.mem.eql(u8, id, "3")) return 2;
    return null;
}

fn pickFollower(leader: ?[]const u8, turn: usize) []const u8 {
    var followers: [3][]const u8 = undefined;
    var count: usize = 0;
    for (NODE_IDS) |id| {
        if (leader) |l| {
            if (std.mem.eql(u8, l, id)) continue;
        }
        followers[count] = id;
        count += 1;
    }
    if (count == 0) return "2";
    return followers[turn % count];
}

const Config = struct {
    xplane_addr: []const u8 = "127.0.0.1:49000",
    hz: i32 = 30,
    seconds: u64 = 0,
    chaos: bool = false,
    pi_115200: bool = false,
    teleport: bool = true,
    time_spec: []const u8 = "daylight",
    weather_spec: []const u8 = "fair",
    physics_visual: ?u32 = null,
    hud_port: u16 = hud_mod.DEFAULT_PORT,
    no_xplane: bool = false,
    wasm_path: ?[]const u8 = null,
    cluster_bin_dir: ?[]const u8 = null,
    external_xt_spec: ?[]const u8 = null,
    log_file: ?[]const u8 = null,
    xt_addrs: [3]sys.SockAddrV4 = .{
        .{ .ip = .{ 127, 0, 0, 1 }, .port = 49101 },
        .{ .ip = .{ 127, 0, 0, 1 }, .port = 49102 },
        .{ .ip = .{ 127, 0, 0, 1 }, .port = 49103 },
    },
    ft_addrs: [3]sys.SockAddrV4 = .{
        .{ .ip = .{ 127, 0, 0, 1 }, .port = 49201 },
        .{ .ip = .{ 127, 0, 0, 1 }, .port = 49202 },
        .{ .ip = .{ 127, 0, 0, 1 }, .port = 49203 },
    },
};

const ControlOutput = struct {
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

const PendingRfCmd = struct {
    mode: u32,
    mission_seq: u64,
    target_alt_ft: f32,
    target_ias_kt: f32,
    param_deg: f32,
    crc32: u32,
};

const SimState = struct {
    paused: bool = true,
    alt_ft: f32 = 0,
    ias_kt: f32 = 0,
    roll_deg: f32 = 0,
    pitch_deg: f32 = 0,
    heading_deg: f32 = 0,
    lat_deg: f32 = 0,
    lon_deg: f32 = 0,
};

const BayNav = struct {
    dist_nm: f32,
    hdg_err_deg: f32,
    home_dir: f32,
    rim_turn_needed: bool,
};

fn wrap180(deg: f32) f32 {
    if (!std.math.isFinite(deg)) return 0.0;
    return @mod(deg + 180.0, 360.0) - 180.0;
}

fn sfBayNav(sim: SimState) ?BayNav {
    if (!std.math.isFinite(sim.lat_deg) or
        !std.math.isFinite(sim.lon_deg) or
        !std.math.isFinite(sim.heading_deg) or
        !std.math.isFinite(sim.roll_deg))
    {
        return null;
    }
    if (@abs(sim.lat_deg) < 0.01 and @abs(sim.lon_deg) < 0.01) return null;
    const north_nm = (sim.lat_deg - SF_HOME_LAT_DEG) * 60.0;
    const east_nm = (sim.lon_deg - SF_HOME_LON_DEG) * 60.0 * SF_HOME_COS_LAT;
    const dist_nm = @sqrt(north_nm * north_nm + east_nm * east_nm);
    if (dist_nm > SF_MAX_VALID_NM) return null;

    const bearing_deg = std.math.atan2(-east_nm, -north_nm) * (180.0 / std.math.pi);
    const hdg_err = wrap180(bearing_deg - sim.heading_deg);
    const home_dir: f32 = if (@abs(hdg_err) > 155.0)
        (if (wrap180(sim.roll_deg) < -5.0) -1.0 else 1.0)
    else
        (if (hdg_err < 0.0) -1.0 else 1.0);
    const rim_turn_needed = (dist_nm >= SF_RIM_NM and @abs(hdg_err) > 55.0) or
        (sim.lon_deg <= SF_WEST_RIM_LON and @abs(hdg_err) > 45.0);
    return .{
        .dist_nm = dist_nm,
        .hdg_err_deg = hdg_err,
        .home_dir = home_dir,
        .rim_turn_needed = rim_turn_needed,
    };
}

const SmallStr = struct {
    buf: [64]u8 = undefined,
    len: usize = 0,

    fn set(self: *SmallStr, s: []const u8) void {
        const n = @min(s.len, self.buf.len);
        @memcpy(self.buf[0..n], s[0..n]);
        self.len = n;
    }

    fn clear(self: *SmallStr) void {
        self.len = 0;
    }

    fn slice(self: *const SmallStr) []const u8 {
        return self.buf[0..self.len];
    }

    fn isEmpty(self: *const SmallStr) bool {
        return self.len == 0;
    }

    fn eql(self: *const SmallStr, other: []const u8) bool {
        return std.mem.eql(u8, self.slice(), other);
    }
};

fn formatFollowers(out: *SmallStr, list: []const []const u8) void {
    var tmp: [64]u8 = undefined;
    var fbs: std.Io.Writer = .fixed(&tmp);
    fbs.writeByte('[') catch {};
    for (list, 0..) |item, i| {
        if (i > 0) fbs.writeAll(", ") catch {};
        fbs.writeAll(item) catch {};
    }
    fbs.writeByte(']') catch {};
    out.set(fbs.buffered());
}

fn parseAddrMap(spec: []const u8, out: *[3]sys.SockAddrV4) !void {
    var it = std.mem.splitScalar(u8, spec, ',');
    while (it.next()) |entry| {
        const eq = std.mem.indexOfScalar(u8, entry, '=') orelse return error.InvalidAddrMap;
        const id = entry[0..eq];
        const idx = nodeIndex(id) orelse return error.InvalidAddrMap;
        const addr = try sys.SockAddrV4.parse(entry[eq + 1 ..]);
        out[idx] = addr;
    }
}

const LOG_ROTATE_BYTES: u64 = 100 * 1024 * 1024;

var hud_logs: hud_mod.LogRing = .{};
var error_log_fd: ?sys.fd_t = null;
var log_file_tracked_fd: ?sys.fd_t = null;
var error_log_write_failed: bool = false;

fn openErrorLog() !sys.fd_t {
    return posix.openat(posix.AT.FDCWD, "error.txt", .{
        .ACCMODE = .WRONLY,
        .CREAT = true,
        .APPEND = true,
        .CLOEXEC = true,
    }, 0o644);
}

fn ensureLogFileAppend(log_file: ?[]const u8) void {
    log_file_tracked_fd = null;
    const lf = log_file orelse return;
    if (lf.len == 0 or lf.len > 4090) return;
    var p_buf: [4096]u8 = @splat(0);
    @memcpy(p_buf[0..lf.len], lf);
    const path: [:0]const u8 = p_buf[0..lf.len :0];
    if (sys.fdMatchesPath(posix.STDERR_FILENO, path)) {
        sys.ensureAppendMode(posix.STDERR_FILENO);
        log_file_tracked_fd = posix.STDERR_FILENO;
    }
    if (sys.fdMatchesPath(posix.STDOUT_FILENO, path)) {
        sys.ensureAppendMode(posix.STDOUT_FILENO);
        if (log_file_tracked_fd == null) log_file_tracked_fd = posix.STDOUT_FILENO;
    }
}

const RotateResult = struct {
    ok: bool = true,
    attempted: bool = false,
    missing: bool = false,
    error_log_missing: bool = false,
};

fn rotateLogsIfNeeded(log_file: ?[]const u8) RotateResult {
    var res: RotateResult = .{};
    if (error_log_fd) |efd| {
        if (!sys.fdMatchesPath(efd, "error.txt")) {
            res.missing = true;
            res.error_log_missing = true;
            return res;
        }
    }
    switch (sys.rotateFileInPlace("error.txt", "error.txt.1", LOG_ROTATE_BYTES)) {
        .skipped => {},
        .rotated => res.attempted = true,
        .failed => {
            res.ok = false;
            res.attempted = true;
        },
    }
    if (log_file) |lf| {
        if (lf.len > 0 and lf.len <= 4090) {
            var p_buf: [4096]u8 = @splat(0);
            var b_buf: [4098]u8 = @splat(0);
            @memcpy(p_buf[0..lf.len], lf);
            const path: [:0]const u8 = p_buf[0..lf.len :0];
            if (log_file_tracked_fd) |tfd| {
                if (!sys.fdMatchesPath(tfd, path)) {
                    res.missing = true;
                    return res;
                }
            }
            if (error_log_fd) |efd| {
                if (sys.fdMatchesPath(efd, path)) return res;
            }
            @memcpy(b_buf[0..lf.len], lf);
            b_buf[lf.len] = '.';
            b_buf[lf.len + 1] = '1';
            const backup: [:0]const u8 = b_buf[0 .. lf.len + 2 :0];
            switch (sys.rotateFileInPlace(path, backup, LOG_ROTATE_BYTES)) {
                .skipped => {},
                .rotated => res.attempted = true,
                .failed => {
                    res.ok = false;
                    res.attempted = true;
                },
            }
        }
    }
    return res;
}

fn formatErrorLine(buf: *[512]u8, comptime fmt: []const u8, args: anytype) []const u8 {
    var date_buf: [10]u8 = undefined;
    var ts_buf: [11]u8 = undefined;
    var fbs: std.Io.Writer = .fixed(buf[0 .. buf.len - 1]);
    fbs.print("{s} {s} ", .{ sys.formatUtcDate(&date_buf), sys.formatUtcTime(&ts_buf) }) catch {};
    var len = fbs.end;
    if (fbs.print(fmt, args)) |_| {
        len = fbs.end;
    } else |_| {
        const cap: usize = @min(fbs.end, buf.len - 4);
        @memcpy(buf[cap .. cap + 3], "...");
        len = cap + 3;
    }
    buf[len] = '\n';
    return buf[0 .. len + 1];
}

fn logError(comptime fmt: []const u8, args: anytype) void {
    var buf: [512]u8 = undefined;
    const line = formatErrorLine(&buf, fmt, args);
    const fd = error_log_fd orelse {
        std.debug.print("[ERROR] {s}", .{line});
        return;
    };
    var off: usize = 0;
    var retries: usize = 0;
    while (off < line.len) {
        switch (sys.fdWrite(fd, line[off..])) {
            .bytes => |n| {
                if (n == 0) break;
                off += n;
                retries = 0;
            },
            .would_block => {
                retries += 1;
                if (retries >= 16) break;
            },
            .err => break,
        }
    }
    if (off < line.len) {
        std.debug.print("[ERROR] {s}", .{line});
        error_log_write_failed = true;
        sys.stop_requested.store(true, .release);
    }
}

fn setFollowerMask(mask: *[3]bool, list: []const []const u8) void {
    mask.* = .{ false, false, false };
    for (list) |item| {
        if (std.mem.eql(u8, item, "1")) mask[0] = true else if (std.mem.eql(u8, item, "2")) mask[1] = true else if (std.mem.eql(u8, item, "3")) mask[2] = true;
    }
}

fn clearClusterLeader(
    leader: *SmallStr,
    followers: *SmallStr,
    mask: *[3]bool,
    lost_ms: *u64,
    cleared_leader: *SmallStr,
    now_ms: u64,
) void {
    if (!leader.isEmpty()) {
        lost_ms.* = now_ms;
        cleared_leader.set(leader.slice());
    }
    leader.clear();
    followers.clear();
    mask.* = .{ false, false, false };
}

fn clearClusterLeaderIfNode(
    node_id: []const u8,
    leader: *SmallStr,
    followers: *SmallStr,
    mask: *[3]bool,
    lost_ms: *u64,
    cleared_leader: *SmallStr,
    now_ms: u64,
) bool {
    if (!leader.eql(node_id)) return false;
    clearClusterLeader(leader, followers, mask, lost_ms, cleared_leader, now_ms);
    return true;
}

fn markFollowersLive(live_ms: *[3]u64, list: []const []const u8, now_ms: u64) void {
    for (list) |item| {
        if (nodeIndex(item)) |idx| live_ms[idx] = now_ms;
    }
}

fn nodeLiveMask(live_ms: [3]u64, now_ms: u64) [3]bool {
    var out: [3]bool = .{ false, false, false };
    for (live_ms, 0..) |at, idx| {
        out[idx] = at > 0 and (now_ms -| at) < HUD_NODE_LIVE_TTL_MS;
    }
    return out;
}

fn formatLogLine(buf: *[512]u8, comptime fmt: []const u8, args: anytype) []const u8 {
    var ts: [11]u8 = undefined;
    var w: std.Io.Writer = .fixed(buf);
    w.print("{s} ", .{sys.formatUtcTime(&ts)}) catch {};
    var len = w.end;
    if (w.print(fmt, args)) |_| {
        len = w.end;
    } else |_| {
        const cap: usize = @min(w.end, buf.len - 3);
        @memcpy(buf[cap .. cap + 3], "...");
        len = cap + 3;
    }
    return buf[0..len];
}

fn logLine(comptime fmt: []const u8, args: anytype) void {
    var buf: [512]u8 = undefined;
    const line = formatLogLine(&buf, fmt, args);
    hud_logs.push(line);
    std.debug.print("{s}\n", .{line});
}

fn logCallout(comptime fmt: []const u8, args: anytype) void {
    var buf: [512]u8 = undefined;
    const line = formatLogLine(&buf, fmt, args);
    hud_logs.push(line);
    std.debug.print("\n{s}\n\n", .{line});
}

const HudSnapshotArgs = struct {
    now_ms: u64,
    rf_up: bool,
    rf_queued: bool,
    sim: SimState,
    last_control: ?ControlOutput,
    active_dir: f32,
    ft_leader: []const u8,
    ft_followers: [3]bool,
    ft_live: [3]bool = .{ false, false, false },
    ft_leader_lost_ms: u64 = 0,
    ft_leader_elected_ms: u64 = 0,
    ft_seq: i64,
    ft_missions: i64,
    ft_notes: *const [3]hud_mod.NodeNote,
    xt_leader: []const u8,
    xt_followers: [3]bool,
    xt_live: [3]bool = .{ false, false, false },
    xt_leader_lost_ms: u64 = 0,
    xt_leader_elected_ms: u64 = 0,
    xt_election_grace_ms: u64 = HUD_ELECTION_GRACE_MS,
    xt_seq: i64,
    xt_lat_us: u64,
    xt_imu: u32,
    xt_out: u8,
    xt_notes: *const [3]hud_mod.NodeNote,
    toast: *const hud_mod.Toast,
};

fn writeClusterNodesJsonWithGrace(
    w: *std.Io.Writer,
    leader: []const u8,
    followers: [3]bool,
    live: [3]bool,
    notes: *const [3]hud_mod.NodeNote,
    leader_lost_ms: u64,
    leader_elected_ms: u64,
    election_grace_ms: u64,
    now_ms: u64,
) std.Io.Writer.Error!void {
    const in_election_grace = leader.len == 0 and (now_ms -| leader_lost_ms) < election_grace_ms;
    const in_join_grace = leader.len > 0 and leader_elected_ms > 0 and (now_ms -| leader_elected_ms) < HUD_JOIN_GRACE_MS;
    try w.writeByte('[');
    for (NODE_IDS, 0..) |id, idx| {
        if (idx > 0) try w.writeByte(',');
        const note = notes[idx].slice(now_ms);
        const role: []const u8 = if (leader.len > 0 and std.mem.eql(u8, leader, id))
            "leader"
        else if (followers[idx])
            "follower"
        else if (in_election_grace and live[idx])
            "electing"
        else if (in_join_grace and live[idx] and note.len == 0)
            "follower"
        else
            "offline";
        try w.print("{{\"id\":\"{s}\",\"role\":\"{s}\",\"note\":", .{ id, role });
        try hud_mod.writeJsonEscaped(w, note);
        try w.writeByte('}');
    }
    try w.writeByte(']');
}

fn writeClusterNodesJson(
    w: *std.Io.Writer,
    leader: []const u8,
    followers: [3]bool,
    live: [3]bool,
    notes: *const [3]hud_mod.NodeNote,
    leader_lost_ms: u64,
    leader_elected_ms: u64,
    now_ms: u64,
) std.Io.Writer.Error!void {
    return writeClusterNodesJsonWithGrace(
        w,
        leader,
        followers,
        live,
        notes,
        leader_lost_ms,
        leader_elected_ms,
        HUD_ELECTION_GRACE_MS,
        now_ms,
    );
}

fn formatHudSnapshot(buf: []u8, a: HudSnapshotArgs, logs: *const hud_mod.LogRing) ?[]const u8 {
    var w: std.Io.Writer = .fixed(buf);

    const out = a.last_control orelse ControlOutput{};
    const dir_trim = std.mem.trim(u8, dirSuffix(out.mode, a.active_dir), " ");
    const lat_ms: f64 = @as(f64, @floatFromInt(a.xt_lat_us)) / 1000.0;

    w.print(
        "{{\"paused\":{s},\"rf_up\":{s},\"rf_queued\":{s}," ++
            "\"sim\":{{\"ias_kt\":{d:.1},\"alt_ft\":{d:.1},\"roll_deg\":{d:.1},\"pitch_deg\":{d:.1}}}," ++
            "\"stick\":{{\"roll\":{d:.3},\"pitch\":{d:.3},\"yaw\":{d:.3},\"throttle\":{d:.3}}}," ++
            "\"maneuver\":{{\"mission_seq\":{d},\"mode\":\"{s}\",\"dir\":\"{s}\",\"phase\":\"{s}\"}}," ++
            "\"ft\":{{\"seq\":{d},\"missions\":{d},\"nodes\":",
        .{
            if (a.sim.paused) "true" else "false",
            if (a.rf_up) "true" else "false",
            if (a.rf_queued) "true" else "false",
            a.sim.ias_kt,
            a.sim.alt_ft,
            a.sim.roll_deg,
            a.sim.pitch_deg,
            out.roll,
            out.pitch,
            out.yaw,
            out.throttle,
            out.mission_seq,
            modeName(out.mode),
            dir_trim,
            phaseName(out.phase),
            a.ft_seq,
            a.ft_missions,
        },
    ) catch return null;
    writeClusterNodesJson(&w, a.ft_leader, a.ft_followers, a.ft_live, a.ft_notes, a.ft_leader_lost_ms, a.ft_leader_elected_ms, a.now_ms) catch return null;

    w.print(
        "}},\"xt\":{{\"seq\":{d},\"lat_ms\":{d:.2},\"imu\":{d},\"out\":{d},\"nodes\":",
        .{ a.xt_seq, lat_ms, a.xt_imu, a.xt_out },
    ) catch return null;
    writeClusterNodesJsonWithGrace(&w, a.xt_leader, a.xt_followers, a.xt_live, a.xt_notes, a.xt_leader_lost_ms, a.xt_leader_elected_ms, a.xt_election_grace_ms, a.now_ms) catch return null;

    if (a.toast.isActive(a.now_ms)) {
        w.print("}},\"toast\":{{\"active\":true,\"kind\":\"{s}\",\"title\":", .{a.toast.kind.str()}) catch return null;
        hud_mod.writeJsonEscaped(&w, a.toast.title[0..a.toast.title_len]) catch return null;
        w.writeAll(",\"detail\":") catch return null;
        hud_mod.writeJsonEscaped(&w, a.toast.detail[0..a.toast.detail_len]) catch return null;
        w.writeAll("},\"logs\":") catch return null;
    } else {
        w.writeAll("},\"toast\":{\"active\":false},\"logs\":") catch return null;
    }

    const logs_start = w.end;
    for ([_]usize{ hud_mod.LogRing.CAP, 2, 0 }) |max_lines| {
        w.end = logs_start;
        logs.writeJsonArrayMax(&w, max_lines) catch continue;
        w.writeByte('}') catch continue;
        return w.buffered();
    }
    return null;
}

fn publishHudSnapshot(hud: *hud_mod.HudServer, a: HudSnapshotArgs) void {
    if (!hud.isEnabled()) return;
    var buf: [8192]u8 = undefined;
    const payload = formatHudSnapshot(&buf, a, &hud_logs) orelse return;
    hud.broadcast(payload);
}

fn sendJson(fd: sys.fd_t, dest: sys.SockAddrV4, comptime fmt_str: []const u8, args: anytype) void {
    var buf: [2048]u8 = undefined;
    const msg = std.fmt.bufPrint(&buf, fmt_str, args) catch return;
    sys.udpSendTo(fd, msg, dest);
}

fn sendSynthImu(fd: sys.fd_t, dest: sys.SockAddrV4, tick: u64, dt_s: f32, sim: SimState, corrupt_spike: bool, corrupt_crc: bool) void {
    const base_roll = wrap180(sim.roll_deg);
    const roll: f32 = if (corrupt_spike) wrap180(base_roll + 90.0) else base_roll;
    const roll_rate: f32 = if (corrupt_spike) 120.0 else 0.0;
    var crc = voter_mod.imuSampleCrc32(roll, sim.pitch_deg, sim.heading_deg, roll_rate, 0.0, 0.0, sim.ias_kt, sim.alt_ft, 0.0, sim.lat_deg, sim.lon_deg);
    if (corrupt_crc) crc ^= 0x0000_0001;
    sendJson(
        fd,
        dest,
        "{{\"type\":\"imu\",\"tick\":{d},\"dt_s\":{d},\"sample\":{{\"roll_deg\":{d},\"pitch_deg\":{d},\"heading_deg\":{d},\"roll_rate_dps\":{d},\"pitch_rate_dps\":0.0,\"yaw_rate_dps\":0.0,\"ias_kt\":{d},\"alt_ft\":{d},\"vsi_fpm\":0.0,\"lat_deg\":{d},\"lon_deg\":{d},\"crc32\":{d}}}}}",
        .{ tick, dt_s, roll, sim.pitch_deg, sim.heading_deg, roll_rate, sim.ias_kt, sim.alt_ft, sim.lat_deg, sim.lon_deg, crc },
    );
}

fn isStaleFtLeader(
    cur_leader: []const u8,
    cur_term: i64,
    cur_seq: i64,
    cur_followers: usize,
    last_activity_age_ms: u64,
    from: []const u8,
    msg_term: i64,
    msg_seq: i64,
    msg_followers: usize,
) bool {
    if (msg_term > 0 and cur_term > 0 and msg_term < cur_term) return true;
    if (msg_term == cur_term and cur_leader.len > 0 and !std.mem.eql(u8, cur_leader, from)) {
        if (msg_seq < cur_seq) return true;
        if (msg_followers == 0 and cur_followers > 0 and last_activity_age_ms < 3000) return true;
    }
    return false;
}

fn advanceTermOnNonLeader(cur_term: i64, cur_leader: []const u8, from: []const u8, msg_term: i64) i64 {
    if (cur_leader.len > 0 and std.mem.eql(u8, cur_leader, from) and msg_term > cur_term) {
        return msg_term;
    }
    return cur_term;
}

fn isStaleXtLeader(
    same_run: bool,
    cur_leader: []const u8,
    cur_term: i64,
    cur_followers: usize,
    ctrl_fresh: bool,
    from: []const u8,
    msg_term: i64,
    msg_followers: usize,
) bool {
    if (cur_leader.len > 0 and !std.mem.eql(u8, cur_leader, from) and
        msg_followers == 0 and cur_followers > 0 and ctrl_fresh)
    {
        if (!same_run or msg_term <= cur_term) return true;
    }
    if (!same_run) return false;
    if (msg_term > 0 and cur_term > 0 and msg_term < cur_term) return true;
    return false;
}

fn xtNonLeaderAppliesToRun(cur_run: []const u8, msg_run: ?[]const u8) bool {
    if (cur_run.len == 0) return true;
    const r = msg_run orelse return true;
    if (r.len == 0) return true;
    return std.mem.eql(u8, cur_run, r);
}

fn shouldIgnoreActuatorVotedRun(voter: *const voter_mod.ActuatorVoter, run: ?[]const u8) bool {
    const r = run orelse return false;
    return r.len > 0 and voter.isRetiredRun(r);
}

fn canAdoptFollowerLeader(
    msg_leader: []const u8,
    from: []const u8,
    cleared_leader: []const u8,
    lost_ms: u64,
    now_ms: u64,
) bool {
    if (nodeIndex(msg_leader) == null or std.mem.eql(u8, msg_leader, from)) return false;
    if (cleared_leader.len > 0 and std.mem.eql(u8, msg_leader, cleared_leader) and (now_ms -| lost_ms) < 5_000) {
        return false;
    }
    return true;
}

fn shouldAcceptMirroredControlMeta(
    from: []const u8,
    sample_count: u32,
    is_known_outlier: bool,
    cleared_leader: []const u8,
    lost_ms: u64,
    now_ms: u64,
) bool {
    if (sample_count == 0 or is_known_outlier) return false;
    if (cleared_leader.len > 0 and std.mem.eql(u8, from, cleared_leader) and (now_ms -| lost_ms) < 5_000) {
        return false;
    }
    return true;
}

fn isXtLeaderFresh(
    cur_leader_live_ms: u64,
    last_control_ms: ?u64,
    now_ms: u64,
) bool {
    const live_fresh = cur_leader_live_ms > 0 and (now_ms -| cur_leader_live_ms) < 3_000;
    const ctrl_fresh = if (last_control_ms) |at| (now_ms -| at) < 3_000 else false;
    return live_fresh or ctrl_fresh;
}

fn isSimActive(paused: bool, no_xplane: bool, bridge_ready_sent: bool) bool {
    return !paused and (no_xplane or bridge_ready_sent);
}

fn isXtTelemetryLive(no_xplane: bool, bridge_alive: bool, sim_state_fresh: bool, rref_stale_alerted: bool) bool {
    return no_xplane or (bridge_alive and sim_state_fresh and !rref_stale_alerted);
}

fn broadcastRfCommand(fd: sys.fd_t, addrs: [3]sys.SockAddrV4, cmd: PendingRfCmd, drop_node: ?[]const u8) void {
    for (NODE_IDS, 0..) |id, idx| {
        if (drop_node) |skip| {
            if (std.mem.eql(u8, skip, id)) continue;
        }
        sendJson(
            fd,
            addrs[idx],
            "{{\"type\":\"command\",\"mode\":{d},\"mission_seq\":{d},\"target_alt_ft\":{d},\"target_ias_kt\":{d},\"param_deg\":{d},\"crc32\":{d}}}",
            .{ cmd.mode, cmd.mission_seq, cmd.target_alt_ft, cmd.target_ias_kt, cmd.param_deg, cmd.crc32 },
        );
    }
}

fn broadcastBadCrcRfCommand(fd: sys.fd_t, addrs: [3]sys.SockAddrV4, spoof_mission_seq: u64) void {
    const crc = voter_mod.rfCommandCrc32(MODE_LOOP, spoof_mission_seq, 0.0, 0.0, 1.0) ^ 0xDEAD_BEEF;
    for (addrs) |dest| {
        sendJson(
            fd,
            dest,
            "{{\"type\":\"command\",\"mode\":{d},\"mission_seq\":{d},\"target_alt_ft\":0.0,\"target_ias_kt\":0.0,\"param_deg\":1.0,\"crc32\":{d}}}",
            .{ MODE_LOOP, spoof_mission_seq, crc },
        );
    }
}

fn cooldownElapsed(now_ms: u64, last_ms: u64, cooldown_ms: u64) bool {
    return last_ms == 0 or (now_ms -| last_ms) >= cooldown_ms;
}

fn sendStaggeredXtRestart(
    dir_udp: sys.fd_t,
    xt_addrs: [3]sys.SockAddrV4,
    xt_node_notes: *[3]hud_mod.NodeNote,
    xt_node_live_ms: *[3]u64,
    t: u64,
) void {
    xt_node_live_ms.* = .{ 0, 0, 0 };
    for (xt_addrs, 0..) |addr, x_idx| {
        const delay_ms: u64 = 500 + x_idx * 700;
        sendJson(dir_udp, addr, "{{\"type\":\"kill_node\",\"restart_ms\":{d}}}", .{delay_ms});
        xt_node_notes[x_idx].set("recovery", t, 4500);
    }
}

fn sendFtIssueManeuver(fd: sys.fd_t, dest: sys.SockAddrV4, mode: u32, param_deg: f32, min_mission_seq: u64) void {
    sendJson(
        fd,
        dest,
        "{{\"type\":\"issue_maneuver\",\"mode\":{d},\"target_alt_ft\":0.0,\"target_ias_kt\":0.0,\"param_deg\":{d},\"min_mission_seq\":{d}}}",
        .{ mode, param_deg, min_mission_seq },
    );
}

fn sendFtRecordBlackBox(
    fd: sys.fd_t,
    dest: sys.SockAddrV4,
    xt_run: []const u8,
    xt_seq: i64,
    mode: []const u8,
    sim: SimState,
    imu_count: u32,
) void {
    sendJson(
        fd,
        dest,
        "{{\"type\":\"record_black_box\",\"xt_run\":\"{s}\",\"xt_seq\":{d},\"mode\":\"{s}\",\"alt_ft\":{d:.1},\"ias_kt\":{d:.1},\"roll_deg\":{d:.1},\"pitch_deg\":{d:.1},\"imu_count\":{d}}}",
        .{ xt_run, xt_seq, mode, sim.alt_ft, sim.ias_kt, sim.roll_deg, sim.pitch_deg, imu_count },
    );
}

fn sendFtRecordFault(fd: sys.fd_t, dest: sys.SockAddrV4, cluster: []const u8, node: []const u8, kind: []const u8, detail: []const u8) void {
    var buf: [2048]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    w.writeAll("{\"type\":\"record_fault\",\"cluster\":") catch return;
    hud_mod.writeJsonEscaped(&w, cluster) catch return;
    w.writeAll(",\"node\":") catch return;
    hud_mod.writeJsonEscaped(&w, node) catch return;
    w.writeAll(",\"kind\":") catch return;
    hud_mod.writeJsonEscaped(&w, kind) catch return;
    w.writeAll(",\"detail\":") catch return;
    hud_mod.writeJsonEscaped(&w, detail) catch return;
    w.writeByte('}') catch return;
    sys.udpSendTo(fd, w.buffered(), dest);
}

const SuperSlot = struct {
    kind: []const u8,
    id: []const u8,
    idx: usize,
    child_bin: []const u8,
    extra_flag: []const u8,
    extra_val: []const u8,
    bridge_bind_port: u16,
    out_target_port: u16,
    tcp_base_port: u16,
    spawned_idx: usize = 0,
    next_spawn_ms: u64 = 0,
    hb_seen_this_tick: bool = false,
    silent_ticks: u32 = 0,
    gate_open: bool = false,
    healthy_ticks: u32 = 0,
    killing: bool = false,
    kill_term_ticks: u32 = 0,
    kill_hard_ticks: u32 = 0,
    last_kill_sig_ms: u64 = 0,
    kill_escalated_logged: bool = false,
    unreapable_logged: bool = false,
    lock_wait_since_ms: u64 = 0,
    last_lock_warn_ms: u64 = 0,
    last_child_pid: sys.pid_t = 0,
    pgroup_wait_since_ms: u64 = 0,
    crash_streak: u8 = 0,
};

fn isFtSlotReadyForUdp(slots: []const SuperSlot, spawned_pids: []const sys.pid_t, ft_idx: usize) bool {
    for (slots) |slot| {
        if (std.mem.eql(u8, slot.kind, "ft") and slot.idx == ft_idx) {
            return spawned_pids[slot.spawned_idx] > 0 and !slot.killing;
        }
    }
    return false;
}

const SUPER_PGROUP_WAIT_CAP_MS: u64 = 2_500;

const PgroupDrainState = enum { clear, draining, timed_out };

/// Passively checks whether the previous supervised child's process group (including worker
/// grandchildren that do not hold the parent's flock) is still draining. Strictly bounded by
/// `SUPER_PGROUP_WAIT_CAP_MS` so OS PID reuse can never stall respawn indefinitely.
fn pollSlotChildPgroupDrain(slot: *SuperSlot, now_ms: u64) PgroupDrainState {
    if (slot.last_child_pid <= 0) return .clear;
    if (!sys.processGroupAlive(slot.last_child_pid)) {
        slot.last_child_pid = 0;
        slot.pgroup_wait_since_ms = 0;
        return .clear;
    }
    if (slot.pgroup_wait_since_ms == 0) {
        slot.pgroup_wait_since_ms = now_ms;
    }
    if ((now_ms -| slot.pgroup_wait_since_ms) >= SUPER_PGROUP_WAIT_CAP_MS) {
        slot.last_child_pid = 0;
        slot.pgroup_wait_since_ms = 0;
        return .timed_out;
    }
    return .draining;
}

fn isSlotChildPgroupDraining(slot: *SuperSlot, now_ms: u64) bool {
    return pollSlotChildPgroupDrain(slot, now_ms) == .draining;
}

fn slotLockPath(slot: *const SuperSlot, buf: *[256]u8) ?[:0]const u8 {
    if (std.mem.eql(u8, slot.kind, "xt")) {
        const s = std.fmt.bufPrint(buf[0 .. buf.len - 1], "/tmp/mxt-lock-xt-{s}.lock", .{slot.id}) catch return null;
        buf[s.len] = 0;
        return buf[0..s.len :0];
    }
    if (std.mem.eql(u8, slot.kind, "ft") and slot.extra_val.len > 0) {
        const s = std.fmt.bufPrint(buf[0 .. buf.len - 1], "{s}.lock", .{slot.extra_val}) catch return null;
        buf[s.len] = 0;
        return buf[0..s.len :0];
    }
    return null;
}

fn isSlotLockHeld(slot: *const SuperSlot) bool {
    var buf: [256]u8 = undefined;
    const lp = slotLockPath(slot, &buf) orelse return false;
    return sys.isFileFlocked(lp);
}

fn nextBackoffMs(base_ms: u64, streak: *u8, healthy_ticks: u32) u64 {
    if (healthy_ticks >= HEALTHY_RESET_TICKS) {
        streak.* = 0;
    }
    const shift: u6 = @intCast(@min(streak.*, 6));
    const delay = @min(base_ms << shift, 5_000);
    streak.* = @min(streak.* + 1, 6);
    return delay;
}

fn spawnSuperNode(
    alloc: std.mem.Allocator,
    io: std.Io,
    super_bin: []const u8,
    kind: []const u8,
    id: []const u8,
    idx: usize,
    child_bin: []const u8,
    extra_flag: []const u8,
    extra_val: []const u8,
    bridge_bind_port: u16,
    out_target_port: u16,
    tcp_base_port: u16,
    pi_115200: bool,
    parent_rd_fd: sys.fd_t,
) !sys.pid_t {
    var bridge_bind_s: [32]u8 = undefined;
    var out_addr_s: [32]u8 = undefined;
    var director_addr_s: [32]u8 = undefined;
    var listen_tcp_s: [32]u8 = undefined;
    var parent_fd_s: [16]u8 = undefined;
    var peer_s: [2][48]u8 = undefined;

    const bb = try std.fmt.bufPrint(&bridge_bind_s, "127.0.0.1:{d}", .{bridge_bind_port});
    const oa = try std.fmt.bufPrint(&out_addr_s, "127.0.0.1:{d}", .{out_target_port});
    const da = try std.fmt.bufPrint(&director_addr_s, "127.0.0.1:{d}", .{DIRECTOR_UDP_PORT});
    const lt = try std.fmt.bufPrint(&listen_tcp_s, "127.0.0.1:{d}", .{tcp_base_port + idx});
    const pf = try std.fmt.bufPrint(&parent_fd_s, "{d}", .{parent_rd_fd});

    var argv: std.ArrayList([]const u8) = .empty;
    defer argv.deinit(alloc);

    try argv.appendSlice(alloc, &.{
        super_bin,
        "--kind",          kind,
        "--id",            id,
        "--child-bin",     child_bin,
        extra_flag,        extra_val,
        "--bridge-bind",   bb,
        "--out-addr",      oa,
        "--director-addr", da,
        "--listen-tcp",    lt,
        "--parent-fd",     pf,
    });

    var p_count: usize = 0;
    for (NODE_IDS, 0..) |peer_id, p_idx| {
        if (p_idx == idx) continue;
        const spec = try std.fmt.bufPrint(
            &peer_s[p_count],
            "{s}=tcp://127.0.0.1:{d}",
            .{ peer_id, tcp_base_port + p_idx },
        );
        try argv.append(alloc, "--peer");
        try argv.append(alloc, spec);
        p_count += 1;
    }

    if (pi_115200 and std.mem.eql(u8, kind, "xt")) {
        try argv.append(alloc, "--pi-115200");
    }

    const child = try std.process.spawn(io, .{
        .argv = argv.items,
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
        .inherit_files = &.{.{ .handle = parent_rd_fd, .flags = .{ .nonblocking = true } }},
    });
    return child.id orelse return error.SpawnNoPid;
}

fn xtListenIp(external_xt_spec: ?[]const u8) [4]u8 {
    return if (external_xt_spec != null) .{ 0, 0, 0, 0 } else .{ 127, 0, 0, 1 };
}

fn spawnFlightBridge(
    alloc: std.mem.Allocator,
    io: std.Io,
    bridge_bin: []const u8,
    cfg: Config,
    resume_live: bool,
    parent_rd_fd: sys.fd_t,
) !sys.pid_t {
    var hz_s: [16]u8 = undefined;
    var parent_fd_s: [16]u8 = undefined;
    var xt_bind_s: [32]u8 = undefined;
    const hz = try std.fmt.bufPrint(&hz_s, "{d}", .{cfg.hz});
    const pf = try std.fmt.bufPrint(&parent_fd_s, "{d}", .{parent_rd_fd});
    const xt_ip = xtListenIp(cfg.external_xt_spec);
    const xt_bind = try std.fmt.bufPrint(&xt_bind_s, "{d}.{d}.{d}.{d}:{d}", .{
        xt_ip[0], xt_ip[1], xt_ip[2], xt_ip[3], BRIDGE_XT_PORT,
    });

    var argv: std.ArrayList([]const u8) = .empty;
    defer argv.deinit(alloc);

    try argv.appendSlice(alloc, &.{
        bridge_bin,
        "--addr",      cfg.xplane_addr,
        "--hz",        hz,
        "--xt-bind",   xt_bind,
        "--parent-fd", pf,
    });
    if (cfg.external_xt_spec) |spec| {
        try argv.append(alloc, "--xt");
        try argv.append(alloc, spec);
    }
    if (resume_live) {
        try argv.append(alloc, "--resume");
    }
    if (!cfg.teleport) {
        try argv.append(alloc, "--no-teleport");
    }
    try argv.append(alloc, "--time");
    try argv.append(alloc, cfg.time_spec);
    try argv.append(alloc, "--weather");
    try argv.append(alloc, cfg.weather_spec);
    var phys_buf: [16]u8 = undefined;
    if (cfg.physics_visual) |lvl| {
        const phys_str = try std.fmt.bufPrint(&phys_buf, "{d}", .{lvl});
        try argv.append(alloc, "--physics-visual");
        try argv.append(alloc, phys_str);
    }

    const child = try std.process.spawn(io, .{
        .argv = argv.items,
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
        .inherit_files = &.{.{ .handle = parent_rd_fd, .flags = .{ .nonblocking = true } }},
    });
    return child.id orelse return error.SpawnNoPid;
}

fn gcsDirHasActiveLock(dir_name: []const u8) bool {
    var path_buf: [256]u8 = undefined;
    for (NODE_IDS) |id| {
        const s = std.fmt.bufPrint(path_buf[0 .. path_buf.len - 1], "/tmp/{s}/{s}.lock", .{ dir_name, id }) catch return true;
        path_buf[s.len] = 0;
        const z: [:0]const u8 = path_buf[0..s.len :0];
        if (sys.isFileFlocked(z)) return true;
    }
    return false;
}

fn anyXtLockHeld() bool {
    var path_buf: [64]u8 = undefined;
    for (NODE_IDS) |id| {
        const s = std.fmt.bufPrint(path_buf[0 .. path_buf.len - 1], "/tmp/mxt-lock-xt-{s}.lock", .{id}) catch return true;
        path_buf[s.len] = 0;
        const z: [:0]const u8 = path_buf[0..s.len :0];
        if (sys.isFileFlocked(z)) return true;
    }
    return false;
}

fn cleanupDemoTmpDirsWith(
    io: std.Io,
    include_local_xt: bool,
    gcs_prefix: []const u8,
    xt_dir_prefix: []const u8,
    ft_dir_prefix: []const u8,
) void {
    const xt_locked = if (include_local_xt) anyXtLockHeld() else false;
    var ft_locked = false;

    var tmp = std.Io.Dir.openDirAbsolute(io, "/tmp", .{ .iterate = true }) catch return;
    defer tmp.close(io);

    var batch: sys.DirNameBatch = .{};

    // Pass 1: clean unlocked `mxt-gcs-*` dirs and detect if any active Ft cluster holds a lock.
    for (0..32) |pass_idx| {
        batch.reset();
        var it = tmp.iterate();
        while (it.next(io) catch null) |entry| {
            if (!std.mem.startsWith(u8, entry.name, gcs_prefix)) continue;
            if (gcsDirHasActiveLock(entry.name)) {
                ft_locked = true;
                if (pass_idx == 0) {
                    std.debug.print("[demo] warning: skipping /tmp/{s} (active Ft flock held)\n", .{entry.name});
                }
                continue;
            }
            if (!batch.push(entry.name)) {
                if (batch.truncated) break;
            }
        }
        if (batch.count == 0) break;

        var deleted_in_pass: usize = 0;
        for (0..batch.count) |idx| {
            if (tmp.deleteTree(io, batch.slice(idx))) |_| {
                deleted_in_pass += 1;
            } else |_| {}
        }
        if (deleted_in_pass == 0) break;
    }

    if (include_local_xt and !xt_locked) {
        sys.cleanupShmPrefix(io, "mxtd");
    }
    if (!ft_locked) {
        sys.cleanupShmPrefix(io, "mftd");
    }

    // Pass 2: clean unlocked IPC tempdirs (never unlink `/tmp/mxt-lock-xt-*.lock` so flock inode stays stable).
    if ((include_local_xt and !xt_locked) or !ft_locked) {
        for (0..32) |_| {
            batch.reset();
            var it = tmp.iterate();
            while (it.next(io) catch null) |entry| {
                const match = (include_local_xt and !xt_locked and std.mem.startsWith(u8, entry.name, xt_dir_prefix)) or
                    (!ft_locked and std.mem.startsWith(u8, entry.name, ft_dir_prefix));
                if (!match) continue;
                if (!batch.push(entry.name)) {
                    if (batch.truncated) break;
                }
            }
            if (batch.count == 0) break;

            var deleted_in_pass: usize = 0;
            for (0..batch.count) |idx| {
                if (tmp.deleteTree(io, batch.slice(idx))) |_| {
                    deleted_in_pass += 1;
                } else |_| {}
            }
            if (deleted_in_pass == 0) break;
        }
    }
}

/// Remove stale demo temp dirs & macOS shm trampolines while preserving fixed flock files
/// (`/tmp/mxt-lock-xt-*.lock`) and refusing to touch directories owned by live locked nodes.
fn cleanupDemoTmpDirs(io: std.Io, include_local_xt: bool) void {
    cleanupDemoTmpDirsWith(io, include_local_xt, "mxt-gcs-", "mxt-demo-", "mft-demo-");
}

/// Wait up to `max_ms` for any orphaned `xt-node` / `ft-node` grandchildren (e.g. after a
/// `super-node` required SIGKILL) and their worker process groups to finish exiting and release
/// their exclusive flocks so `/tmp` and SHM cleanup succeeds cleanly before `demo` exits.
fn waitNodeLocksReleased(gcs_dir_name: ?[]const u8, slots: []const SuperSlot, check_local_xt: bool, max_ms: u32) void {
    const deadline = sys.nowMs() + @as(u64, max_ms);
    while (true) {
        const xt_held = if (check_local_xt) anyXtLockHeld() else false;
        const ft_held = if (gcs_dir_name) |d| gcsDirHasActiveLock(d) else false;
        var pgroup_alive = false;
        for (slots) |slot| {
            if (slot.last_child_pid > 0 and sys.processGroupAlive(slot.last_child_pid)) {
                pgroup_alive = true;
                break;
            }
        }
        if (!xt_held and !ft_held and !pgroup_alive) return;
        if (sys.nowMs() >= deadline) return;
        sys.sleepMs(25);
    }
}

fn stopAll(pids: []sys.pid_t) void {
    for (pids) |pid| {
        if (pid > 0) sys.killPid(pid, .TERM);
    }
    // Strictly exceeds super-node's 2.6s stopChildGraceful() budget so super-nodes finish
    // stopping, reaping, and cleaning up xt-node/ft-node cleanly before SIGKILL escalation.
    const deadline = sys.nowMs() + 4000;
    while (sys.nowMs() < deadline) {
        var alive: usize = 0;
        for (pids) |*pid| {
            if (pid.* <= 0) continue;
            if (sys.reapNonBlock(pid.*)) {
                pid.* = 0;
            } else {
                alive += 1;
            }
        }
        if (alive == 0) return;
        sys.sleepMs(25);
    }
    for (pids) |*pid| {
        if (pid.* > 0) {
            sys.killPid(pid.*, .KILL);
        }
    }
    const kill_deadline = sys.nowMs() + 500;
    while (sys.nowMs() < kill_deadline) {
        var alive: usize = 0;
        for (pids) |*pid| {
            if (pid.* <= 0) continue;
            if (sys.reapNonBlock(pid.*)) {
                pid.* = 0;
            } else {
                alive += 1;
            }
        }
        if (alive == 0) return;
        sys.sleepMs(10);
    }
    for (pids) |*pid| {
        if (pid.* > 0) {
            _ = sys.reapNonBlock(pid.*);
            pid.* = 0;
        }
    }
}

fn usage() noreturn {
    std.debug.print(
        \\Usage: demo [options]
        \\  --addr HOST:PORT        X-Plane 12 UDP address (default 127.0.0.1:49000)
        \\  --hz N                  Sim dataref frequency in Hz (default 30)
        \\  --seconds N             Run duration in seconds (default 0 = Ctrl+C)
        \\  --chaos                 Enable automated 24-fault Chaos Director
        \\  --pi-115200             Use 115200-baud Pi UART timeouts/retention and default --hz 10
        \\  --external-xt SPEC      Use remote Pi Xt super-nodes (1=IP:PORT,2=...,3=...)
        \\  --no-teleport           Skip initial SF Bay PREL teleport
        \\  --time SPEC             Time of day: daylight|morning|noon|afternoon|sunset|night|keep|HH:MM (UTC, default daylight)
        \\  --weather PRESET        Weather: clear|fair|cloudy|storm|keep (default fair)
        \\  --physics-visual N      X-Plane 3D aero force overlay (0=off, 1=forces, 2=streamlines, ...)
        \\  --hud-port PORT         OBS Browser Source HUD HTTP/SSE port (default 49400, 0=off)
        \\  --no-xplane             Headless synthetic IMU smoke-test mode (no flight-bridge)
        \\  --wasm PATH             Path to step.wasm
        \\  --cluster-bin-dir PATH  Directory containing xt-node and ft-node
        \\  --log-file PATH         Rotate main stdout/stderr log file at 100 MiB (.1 backup)
        \\  --cleanup-tmp           Clean stale unlocked /tmp demo dirs & macOS SHM trampolines and exit
        \\  --check-args            Validate CLI arguments and exit 0 without starting the demo
        \\
    , .{});
    std.process.exit(2);
}

/// Root show director:
/// - Spawns local super-nodes (Xt unless --external-xt, plus Ft) and flight-bridge
///   (unless --no-xplane).
/// - Runs the simulated 1-radio RF bus, Ft-driven airshow scheduler, 9-fault Chaos Director,
///   and live console status dashboard.
pub fn main(init: std.process.Init) !void {
    sys.installStopSignals();
    const alloc = sys.prodAllocator(init.gpa);
    const arena = init.arena.allocator();
    const io = init.io;
    const args = try init.minimal.args.toSlice(arena);

    var cfg: Config = .{};
    var hz_set = false;
    var cleanup_tmp = false;
    var check_args = false;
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

        if (std.mem.eql(u8, a, "--addr")) {
            const addr_str = next(args, &i);
            _ = sys.SockAddrV4.parse(addr_str) catch {
                std.debug.print("invalid --addr '{s}': expected IPv4:PORT (or localhost:PORT)\n", .{addr_str});
                return error.InvalidAddress;
            };
            cfg.xplane_addr = addr_str;
        } else if (std.mem.eql(u8, a, "--hz")) {
            const hz = try std.fmt.parseInt(i32, next(args, &i), 10);
            if (hz < 1 or hz > 120) {
                std.debug.print("invalid --hz {d}: must be 1..120\n", .{hz});
                return error.InvalidHz;
            }
            cfg.hz = hz;
            hz_set = true;
        } else if (std.mem.eql(u8, a, "--seconds")) {
            cfg.seconds = try std.fmt.parseInt(u64, next(args, &i), 10);
        } else if (std.mem.eql(u8, a, "--chaos")) {
            cfg.chaos = true;
        } else if (std.mem.eql(u8, a, "--pi-115200")) {
            cfg.pi_115200 = true;
        } else if (std.mem.eql(u8, a, "--no-teleport")) {
            cfg.teleport = false;
        } else if (std.mem.eql(u8, a, "--time")) {
            cfg.time_spec = next(args, &i);
            _ = try xplane.parseTimeMode(cfg.time_spec);
        } else if (std.mem.eql(u8, a, "--weather")) {
            cfg.weather_spec = next(args, &i);
            _ = try xplane.WeatherPreset.parse(cfg.weather_spec);
        } else if (std.mem.eql(u8, a, "--physics-visual")) {
            cfg.physics_visual = try std.fmt.parseInt(u32, next(args, &i), 10);
        } else if (std.mem.eql(u8, a, "--hud-port")) {
            cfg.hud_port = try std.fmt.parseInt(u16, next(args, &i), 10);
        } else if (std.mem.eql(u8, a, "--no-xplane")) {
            cfg.no_xplane = true;
        } else if (std.mem.eql(u8, a, "--wasm")) {
            cfg.wasm_path = next(args, &i);
        } else if (std.mem.eql(u8, a, "--cluster-bin-dir")) {
            cfg.cluster_bin_dir = next(args, &i);
        } else if (std.mem.eql(u8, a, "--log-file")) {
            const lf = next(args, &i);
            if (lf.len == 0 or lf.len > 4090) {
                std.debug.print("invalid --log-file: length must be 1..4090 bytes\n", .{});
                return error.InvalidLogFile;
            }
            cfg.log_file = lf;
        } else if (std.mem.eql(u8, a, "--cleanup-tmp")) {
            cleanup_tmp = true;
        } else if (std.mem.eql(u8, a, "--check-args")) {
            check_args = true;
        } else if (std.mem.eql(u8, a, "--external-xt")) {
            const spec = next(args, &i);
            cfg.external_xt_spec = spec;
            try parseAddrMap(spec, &cfg.xt_addrs);
        } else if (std.mem.eql(u8, a, "-h") or std.mem.eql(u8, a, "--help")) {
            usage();
        } else {
            std.debug.print("unknown flag: {s}\n", .{a});
            usage();
        }
    }

    if (cfg.pi_115200 and !hz_set) {
        cfg.hz = 10;
    }

    if (check_args) return;

    if (cleanup_tmp) {
        cleanupDemoTmpDirs(io, true);
        return;
    }

    const exe_path = try std.process.executablePathAlloc(io, arena);
    const exe_dir = std.fs.path.dirname(exe_path) orelse ".";
    const super_bin = try std.fs.path.join(arena, &.{ exe_dir, "super-node" });
    const bridge_bin = try std.fs.path.join(arena, &.{ exe_dir, "flight-bridge" });
    const raw_cluster_dir = cfg.cluster_bin_dir orelse try std.fs.path.join(arena, &.{ exe_dir, "../../../cluster/target/release" });
    const cluster_dir = try std.fs.path.resolve(arena, &.{raw_cluster_dir});
    const raw_wasm_path = cfg.wasm_path orelse try std.fs.path.join(arena, &.{ exe_dir, "../../../autopilot/target/step.wasm" });
    const wasm_path = try std.fs.path.resolve(arena, &.{raw_wasm_path});
    const xt_bin = try std.fs.path.join(arena, &.{ cluster_dir, "xt-node" });
    const ft_bin = try std.fs.path.join(arena, &.{ cluster_dir, "ft-node" });

    error_log_write_failed = false;
    error_log_fd = try openErrorLog();
    defer if (error_log_fd) |efd| {
        sys.closeFd(efd);
        error_log_fd = null;
    };
    ensureLogFileAppend(cfg.log_file);

    // Director UDP sockets:
    // - dir_udp (49300): receives mirrored Xt messages + sim_state from flight-bridge (or direct Xt in --no-xplane).
    //   Bind localhost-only in local mode so stray LAN/Pi nodes cannot pollute local runs.
    // - ft_udp (49200): receives Ft Ground Control messages directly from Ft super-nodes.
    const dir_udp = sys.udpBind(.{ .ip = xtListenIp(cfg.external_xt_spec), .port = DIRECTOR_UDP_PORT }) catch |err| {
        logError("DEMO_FATAL bind director UDP port {d} failed: {any}", .{ DIRECTOR_UDP_PORT, err });
        return err;
    };
    defer sys.closeFd(dir_udp);
    const ft_udp = sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = BRIDGE_FT_PORT }) catch |err| {
        logError("DEMO_FATAL bind ft UDP port {d} failed: {any}", .{ BRIDGE_FT_PORT, err });
        return err;
    };
    defer sys.closeFd(ft_udp);
    const bridge_ctrl_addr = sys.SockAddrV4{ .ip = .{ 127, 0, 0, 1 }, .port = BRIDGE_CTRL_PORT };

    // Remove stale SQLite/IPC temp dirs from earlier runs before spawning nodes,
    // and clean up our own temp dirs after stopping all children on exit.
    const has_local_xt = cfg.external_xt_spec == null;
    cleanupDemoTmpDirs(io, has_local_xt);

    var lifeline = sys.LifelinePipe.open() catch |err| {
        logError("DEMO_FATAL lifeline pipe open failed: {any}", .{err});
        return err;
    };
    defer lifeline.close();

    var super_slots: [6]SuperSlot = undefined;
    var super_slot_count: usize = 0;
    var spawned: std.ArrayList(sys.pid_t) = .empty;
    var gcs_dir_name: ?[]const u8 = null;
    defer {
        stopAll(spawned.items);
        lifeline.close();
        spawned.deinit(alloc);
        waitNodeLocksReleased(gcs_dir_name, super_slots[0..super_slot_count], has_local_xt, 2_200);
        cleanupDemoTmpDirs(io, has_local_xt);
    }
    try spawned.ensureTotalCapacity(alloc, 7);

    // 1. Spawn flight-bridge (unless --no-xplane headless smoke test).
    var bridge_slot: ?usize = null;
    var bridge_init_backoff_ms: u64 = 0;
    if (!cfg.no_xplane) {
        const pid: sys.pid_t = spawnFlightBridge(alloc, io, bridge_bin, cfg, false, lifeline.rd) catch |err| blk: {
            logError("BRIDGE_EXIT flight-bridge initial spawn failed: {any}", .{err});
            bridge_init_backoff_ms = sys.nowMs() + 1000;
            break :blk 0;
        };
        bridge_slot = spawned.items.len;
        spawned.appendAssumeCapacity(pid);
    }

    // 2. Spawn 3 local Xt super-nodes (unless talking to remote Raspberry Pis).
    const xt_push_port: u16 = if (cfg.no_xplane) DIRECTOR_UDP_PORT else BRIDGE_XT_PORT;
    if (cfg.external_xt_spec == null) {
        logLine(
            "[demo] Spawning 3 local Xt super-nodes (4-proc xt-node, timeouts={s})...",
            .{if (cfg.pi_115200) "pi-115200" else "default"},
        );
        for (NODE_IDS, 0..) |id, idx| {
            var slot = SuperSlot{
                .kind = "xt",
                .id = id,
                .idx = idx,
                .child_bin = xt_bin,
                .extra_flag = "--wasm",
                .extra_val = wasm_path,
                .bridge_bind_port = @intCast(49101 + idx),
                .out_target_port = xt_push_port,
                .tcp_base_port = 32401,
            };
            const pid: sys.pid_t = spawnSuperNode(
                alloc,
                io,
                super_bin,
                slot.kind,
                slot.id,
                slot.idx,
                slot.child_bin,
                slot.extra_flag,
                slot.extra_val,
                slot.bridge_bind_port,
                slot.out_target_port,
                slot.tcp_base_port,
                cfg.pi_115200,
                lifeline.rd,
            ) catch |err| blk: {
                logError("SUPER_EXIT xt-{s} initial spawn failed: {any}", .{ id, err });
                slot.next_spawn_ms = sys.nowMs() + 1000;
                break :blk 0;
            };
            slot.spawned_idx = spawned.items.len;
            spawned.appendAssumeCapacity(pid);
            super_slots[super_slot_count] = slot;
            super_slot_count += 1;
        }
    } else {
        logLine("[demo] Using external Xt super-nodes ({s})", .{cfg.external_xt_spec.?});
    }

    // 3. Spawn 3 local Ft Ground Control super-nodes (5-proc SQLite cluster).
    {
        const gcs_name = try std.fmt.allocPrint(arena, "mxt-gcs-{d}-{d}", .{ std.c.getpid(), sys.nowMs() % 1_000_000 });
        gcs_dir_name = gcs_name;
        const gcs_root = try std.fmt.allocPrint(arena, "/tmp/{s}", .{gcs_name});
        logLine("[demo] Spawning 3 local Ft super-nodes (5-proc ft-node, SQLite at {s})...", .{gcs_root});
        for (NODE_IDS, 0..) |id, idx| {
            const data_dir = try std.fmt.allocPrint(arena, "{s}/{s}", .{ gcs_root, id });
            var slot = SuperSlot{
                .kind = "ft",
                .id = id,
                .idx = idx,
                .child_bin = ft_bin,
                .extra_flag = "--data-dir",
                .extra_val = data_dir,
                .bridge_bind_port = @intCast(49201 + idx),
                .out_target_port = BRIDGE_FT_PORT,
                .tcp_base_port = 33401,
            };
            const pid: sys.pid_t = spawnSuperNode(
                alloc,
                io,
                super_bin,
                slot.kind,
                slot.id,
                slot.idx,
                slot.child_bin,
                slot.extra_flag,
                slot.extra_val,
                slot.bridge_bind_port,
                slot.out_target_port,
                slot.tcp_base_port,
                cfg.pi_115200,
                lifeline.rd,
            ) catch |err| blk: {
                logError("SUPER_EXIT ft-{s} initial spawn failed: {any}", .{ id, err });
                slot.next_spawn_ms = sys.nowMs() + 1000;
                break :blk 0;
            };
            slot.spawned_idx = spawned.items.len;
            spawned.appendAssumeCapacity(pid);
            super_slots[super_slot_count] = slot;
            super_slot_count += 1;
        }
    }

    var hud = hud_mod.HudServer.init(cfg.hud_port);
    defer hud.deinit();
    if (hud.isEnabled()) {
        logLine("[demo] HUD overlay ready at http://127.0.0.1:{d}/ (OBS Browser Source 1920x1080)", .{cfg.hud_port});
    } else if (cfg.hud_port > 0) {
        logError("HUD_BIND_FAIL failed to bind HUD port {d} (HUD disabled)", .{cfg.hud_port});
    }

    var date_buf: [10]u8 = undefined;
    logLine(
        "[demo] Director active ({s} UTC, F-14 airshow, chaos={any}, xplane={any})",
        .{ sys.formatUtcDate(&date_buf), cfg.chaos, !cfg.no_xplane },
    );

    var sim: SimState = .{};
    if (cfg.no_xplane) {
        sim = .{
            .paused = false,
            .alt_ft = 9500.0,
            .ias_kt = 350.0,
            .roll_deg = 0.0,
            .pitch_deg = 2.0,
            .heading_deg = 90.0,
            .lat_deg = SF_HOME_LAT_DEG,
            .lon_deg = SF_HOME_LON_DEG,
        };
    }

    const start_ms = sys.nowMs();
    var last_print_ms = start_ms;
    var last_hud_push_ms: u64 = 0;
    var last_synth_ms = start_ms;
    var last_ft_black_box_ms = start_ms;
    var synth_tick: u64 = 0;

    var xt_leader: SmallStr = .{};
    var xt_run: SmallStr = .{};
    var xt_logged_run: SmallStr = .{};
    var xt_term: i64 = 0;
    var xt_followers: SmallStr = .{};
    var xt_follower_mask: [3]bool = .{ false, false, false };
    var xt_node_notes: [3]hud_mod.NodeNote = @splat(.{});
    var xt_node_live_ms: [3]u64 = .{ 0, 0, 0 };
    var xt_leader_lost_ms: u64 = start_ms;
    var xt_cleared_leader: SmallStr = .{};
    var xt_leader_elected_ms: u64 = 0;
    var last_xt_leader_activity_ms: u64 = 0;
    var last_control: ?ControlOutput = null;
    var last_control_from: SmallStr = .{};
    var last_control_meta_seq: i64 = -1;
    var xt_leader_from_control = false;
    var last_control_seq: i64 = 0;
    var last_control_lat_us: u64 = 0;
    var last_control_samples: u32 = 0;
    var last_control_ms: ?u64 = null;
    var actuator_voters: u8 = 0;
    var synth_voter: voter_mod.ActuatorVoter = .{};
    var last_outlier_seq: i64 = -1;
    var last_outlier_node: SmallStr = .{};
    var stale_logged = false;
    var controls_applied: u64 = 0;
    var last_sync_log_seq: i64 = -1;
    var ever_unpaused = false;

    var ft_leader: SmallStr = .{};
    var ft_term: i64 = 0;
    var ft_followers: SmallStr = .{};
    var ft_follower_mask: [3]bool = .{ false, false, false };
    var ft_node_notes: [3]hud_mod.NodeNote = @splat(.{});
    var ft_node_live_ms: [3]u64 = .{ 0, 0, 0 };
    var ft_leader_lost_ms: u64 = start_ms;
    var ft_cleared_leader: SmallStr = .{};
    var ft_leader_elected_ms: u64 = 0;
    var ft_follower_count: usize = 0;
    var ft_missions: i64 = 0;
    var ft_seq: i64 = 0;
    var last_ft_mission_seq: u64 = 0;
    var ft_maneuver_inflight_ms: ?u64 = null;
    var pending_show_advance = false;
    var pending_crash_orbit_reset = false;
    var last_ft_activity_ms: u64 = start_ms;

    var rf_up = true;
    var rf_restore_ms: ?u64 = null;
    var pending_rf_cmd: ?PendingRfCmd = null;
    var show_idle_since_ms: ?u64 = null;
    var show_idx: usize = 0;
    var active_maneuver_dir: f32 = 1.0;

    var hud_toast: hud_mod.Toast = .{};
    var toast_buf: [160]u8 = undefined;
    var hud_dirty = true;

    var next_chaos_ms: ?u64 = null;
    var chaos_step: usize = 0;
    var ft_chaos_turn: usize = 0;
    var corrupt_imu_node: ?[]const u8 = null;
    var corrupt_imu_until_ms: u64 = 0;
    var corrupt_imu_crc_node: ?[]const u8 = null;
    var corrupt_imu_crc_until_ms: u64 = 0;
    var rf_drop_node: SmallStr = .{};
    var rf_drop_until_ms: u64 = 0;
    var last_out_crc_log_ms: u64 = 0;
    var last_out_disagree_log_ms: u64 = 0;
    var last_imu_crc_log_ms: u64 = 0;
    var chaos_busy_until_ms: u64 = 0;
    var bridge_ready_sent = false;
    var last_ready_send_ms: u64 = 0;
    var next_bridge_spawn_ms: u64 = bridge_init_backoff_ms;
    var bridge_rx_this_tick = false;
    var bridge_silent_ticks: u32 = 0;
    var bridge_seen_sim_state = false;
    var bridge_healthy_ticks: u32 = 0;
    var bridge_crash_streak: u8 = 0;
    var bridge_restarting = false;
    var bridge_killing = false;
    var bridge_kill_hard_ticks: u32 = 0;
    var bridge_last_kill_sig_ms: u64 = 0;
    var bridge_unreapable_logged = false;
    var last_supervise_tick_ms: u64 = start_ms;
    var last_sim_state_ms: u64 = 0;
    var unpaused_since_ms: ?u64 = null;
    var last_loop_ms: u64 = sys.nowMs();
    var next_rotate_check_ms: u64 = start_ms;
    var blackout_alerted = false;
    var blackout_since_ms: u64 = 0;
    var xt_boot_blackout_alerted = false;
    var last_xt_recovery_ms: u64 = 0;
    var ext_xt_hb_ms: [3]u64 = .{ 0, 0, 0 };
    var ext_xt_silent_alerted: [3]bool = .{ false, false, false };
    var ext_xt_silent_since_ms: [3]u64 = .{ 0, 0, 0 };
    var ft_blackout_alerted = false;
    var ft_blackout_since_ms: u64 = 0;
    var last_ft_recovery_ms: u64 = 0;
    var ft_recovery_attempts: u32 = 0;
    var ft_wipe_ignore_until_ms: u64 = 0;
    var ft_wipe_pending: [3]bool = .{ false, false, false };
    var rref_stale_alerted = false;
    var rref_stale_since_ms: u64 = 0;
    var last_rref_stale_log_ms: u64 = 0;
    var last_low_alt_alert_ms: u64 = 0;
    var fatal_exit_err: ?anyerror = null;

    var udp_buf: [8192]u8 = undefined;
    var pollfds: [3]posix.pollfd = undefined;
    const synth_period_ms: u64 = @intCast(@max(@divTrunc(1000, @max(cfg.hz, 1)), 10));
    var json_arena = std.heap.ArenaAllocator.init(alloc);
    defer json_arena.deinit();

    while (!sys.stop_requested.load(.acquire)) {
        const now = sys.nowMs();
        if (cfg.seconds > 0 and (now -| start_ms) >= cfg.seconds * 1000) break;

        pollfds[0] = .{ .fd = dir_udp, .events = posix.POLL.IN, .revents = 0 };
        pollfds[1] = .{ .fd = ft_udp, .events = posix.POLL.IN, .revents = 0 };
        var nfds: usize = 2;
        if (hud.listen_fd) |lfd| {
            pollfds[2] = .{ .fd = lfd, .events = posix.POLL.IN, .revents = 0 };
            nfds = 3;
        }
        _ = posix.poll(pollfds[0..nfds], 10) catch 0;
        if (sys.stop_requested.load(.acquire)) break;
        const t = sys.nowMs();
        const loop_gap_ms = t -| last_loop_ms;
        last_loop_ms = t;
        if (t >= next_rotate_check_ms) {
            const rot = rotateLogsIfNeeded(cfg.log_file);
            if (rot.missing) {
                if (!rot.error_log_missing) {
                    logError("DEMO_FATAL log file moved/deleted — exiting", .{});
                }
                std.debug.print("[demo] error.txt or log file was moved/deleted — exiting\n", .{});
                fatal_exit_err = error.LogFileMissing;
                break;
            }
            if (rot.ok) {
                next_rotate_check_ms = t +| 5000;
            } else {
                logError("LOG_ROTATE_FAIL log rotation failed; retrying in 60s", .{});
                std.debug.print("[demo] warning: log rotation failed; retrying in 60s\n", .{});
                next_rotate_check_ms = t +| 60_000;
            }
            // Refresh last_loop_ms whenever rotation actually attempted copy/clone work so
            // I/O time (even on a failed copy) is never misreported as a HOST_STALL.
            if (rot.attempted) {
                last_loop_ms = sys.nowMs();
            }
        }
        if (ever_unpaused and loop_gap_ms >= 300) {
            logError("HOST_STALL demo loop stalled {d}ms (alt={d:.0}ft ias={d:.0}kt)", .{
                loop_gap_ms,
                sim.alt_ft,
                sim.ias_kt,
            });
        }
        hud.tick();

        // 1. Restore expired IMU corruption, leader-only RF drop, & RF blackout timers.
        if (corrupt_imu_node != null and t >= corrupt_imu_until_ms) {
            const bad = corrupt_imu_node.?;
            logCallout("[CHAOS] <<< IMU corruption cleared on Xt node {s} >>>", .{bad});
            if (nodeIndex(bad)) |idx| xt_node_notes[idx].clear();
            hud_dirty = true;
            corrupt_imu_node = null;
        }
        if (corrupt_imu_crc_node != null and t >= corrupt_imu_crc_until_ms) {
            const bad = corrupt_imu_crc_node.?;
            if (nodeIndex(bad)) |idx| xt_node_notes[idx].clear();
            hud_dirty = true;
            corrupt_imu_crc_node = null;
        }
        if (!rf_drop_node.isEmpty() and t >= rf_drop_until_ms) {
            if (nodeIndex(rf_drop_node.slice())) |idx| xt_node_notes[idx].clear();
            rf_drop_node.clear();
            hud_dirty = true;
        }
        if (!rf_up) {
            if (rf_restore_ms) |restore| {
                if (t >= restore) {
                    rf_up = true;
                    rf_restore_ms = null;
                    logCallout("[RADIO] <<< RF LINK RESTORED (GCS <-> Aircraft online) >>>", .{});
                    hud_dirty = true;
                    if (!sim.paused) {
                        if (pending_rf_cmd) |cmd| {
                            pending_rf_cmd = null;
                            active_maneuver_dir = cmd.param_deg;
                            logCallout(
                                ">>> [RF->XT] RETRY m={d} {s}{s}",
                                .{ cmd.mission_seq, modeName(cmd.mode), dirSuffix(cmd.mode, cmd.param_deg) },
                            );
                            broadcastRfCommand(dir_udp, cfg.xt_addrs, cmd, if (rf_drop_node.isEmpty()) null else rf_drop_node.slice());
                        }
                    }
                }
            }
        }

        // 2. Drain MonsterFt Ground Control messages (ft_change, maneuver_committed, black_box_stats, fault).
        while (sys.udpRecv(ft_udp, &udp_buf)) |pkt| {
            defer _ = json_arena.reset(.{ .retain_with_limit = 64 * 1024 });
            const FtMsg = struct {
                type: []const u8,
                from: ?[]const u8 = null,
                state: ?[]const u8 = null,
                leader: ?[]const u8 = null,
                term: i64 = 0,
                seq: i64 = 0,
                followers: []const []const u8 = &.{},
                ft_seq: i64 = 0,
                mission_seq: u64 = 0,
                mode: u32 = 0,
                target_alt_ft: f32 = 0,
                target_ias_kt: f32 = 0,
                param_deg: f32 = 0,
                crc32: u32 = 0,
                missions: i64 = 0,
                black_box_rows: i64 = 0,
                faults: i64 = 0,
                kind: ?[]const u8 = null,
                detail: ?[]const u8 = null,
            };
            const m = std.json.parseFromSliceLeaky(FtMsg, json_arena.allocator(), pkt, .{ .ignore_unknown_fields = true }) catch continue;
            const from = m.from orelse "?";
            if (t < ft_wipe_ignore_until_ms and !std.mem.eql(u8, m.type, "fault")) {
                continue;
            }

            if (std.mem.eql(u8, m.type, "ft_change")) {
                if (nodeIndex(from)) |idx| ft_node_live_ms[idx] = t;
                if (std.mem.eql(u8, m.state orelse "", "leader")) {
                    if (isStaleFtLeader(
                        ft_leader.slice(),
                        ft_term,
                        ft_seq,
                        ft_follower_count,
                        t -| last_ft_activity_ms,
                        from,
                        m.term,
                        m.seq,
                        m.followers.len,
                    )) {
                        continue;
                    }
                    if (m.term > ft_term) ft_term = m.term;
                    var f_str: SmallStr = .{};
                    formatFollowers(&f_str, m.followers);
                    const leader_changed = !ft_leader.eql(from);
                    const followers_changed = !ft_followers.eql(f_str.slice());
                    ft_leader.set(from);
                    ft_cleared_leader.clear();
                    ft_followers = f_str;
                    setFollowerMask(&ft_follower_mask, m.followers);
                    markFollowersLive(&ft_node_live_ms, m.followers, t);
                    ft_follower_count = m.followers.len;
                    if (m.seq > ft_seq) ft_seq = m.seq;
                    if (m.followers.len >= 1) {
                        last_ft_activity_ms = t;
                        ft_recovery_attempts = 0;
                        if (ft_blackout_alerted) {
                            logError("FT_RECOVERED leader ft-{s} resumed after {d}ms (seq={d} m={d})", .{
                                from,
                                t -| ft_blackout_since_ms,
                                ft_seq,
                                ft_missions,
                            });
                            ft_blackout_alerted = false;
                        }
                    }
                    if (leader_changed) {
                        ft_leader_elected_ms = t;
                        ft_maneuver_inflight_ms = null;
                        pending_show_advance = false;
                        logLine("[FT-GCS] NEW LEADER ft-{s} seq={d} followers={s}", .{ from, m.seq, f_str.slice() });
                        hud_dirty = true;
                    } else if (followers_changed) {
                        logLine("[FT-GCS] FOLLOWERS leader=ft-{s} followers={s}", .{ from, f_str.slice() });
                        hud_dirty = true;
                    }
                } else {
                    if (m.term > 0 and ft_term > 0 and m.term < ft_term) continue;
                    ft_term = advanceTermOnNonLeader(ft_term, ft_leader.slice(), from, m.term);
                    if (ft_leader.eql(from)) {
                        clearClusterLeader(&ft_leader, &ft_followers, &ft_follower_mask, &ft_leader_lost_ms, &ft_cleared_leader, t);
                        ft_follower_count = 0;
                        hud_dirty = true;
                    } else if (m.leader) |l| {
                        if (ft_leader.isEmpty() and canAdoptFollowerLeader(l, from, ft_cleared_leader.slice(), ft_leader_lost_ms, t)) {
                            ft_leader.set(l);
                            ft_leader_elected_ms = t;
                        }
                    }
                }
            } else if (std.mem.eql(u8, m.type, "maneuver_committed")) {
                if (m.mission_seq == 0) continue;
                if (nodeIndex(from)) |idx| ft_node_live_ms[idx] = t;
                if (ft_leader.eql(from)) {
                    last_ft_activity_ms = t;
                    ft_recovery_attempts = 0;
                    if (ft_blackout_alerted) {
                        logError("FT_RECOVERED leader ft-{s} resumed after {d}ms (seq={d} m={d})", .{
                            from,
                            t -| ft_blackout_since_ms,
                            @max(ft_seq, m.ft_seq),
                            @max(ft_missions, @as(i64, @intCast(m.mission_seq))),
                        });
                        ft_blackout_alerted = false;
                    }
                }
                const is_new = m.mission_seq > last_ft_mission_seq;
                if (m.ft_seq > ft_seq) ft_seq = m.ft_seq;
                const rf_cmd = PendingRfCmd{
                    .mode = m.mode,
                    .mission_seq = m.mission_seq,
                    .target_alt_ft = m.target_alt_ft,
                    .target_ias_kt = m.target_ias_kt,
                    .param_deg = m.param_deg,
                    .crc32 = m.crc32,
                };
                if (is_new) {
                    last_ft_mission_seq = m.mission_seq;
                    ft_maneuver_inflight_ms = null;
                    show_idle_since_ms = null;
                    if (m.mode == MODE_ORBIT) {
                        pending_crash_orbit_reset = false;
                    }
                    if (pending_show_advance) {
                        show_idx += 1;
                        pending_show_advance = false;
                    }
                    ft_missions = @intCast(m.mission_seq);
                    active_maneuver_dir = m.param_deg;
                    hud_dirty = true;
                }
                if (rf_up and m.mission_seq == last_ft_mission_seq) {
                    const drop_opt: ?[]const u8 = if (rf_drop_node.isEmpty()) null else rf_drop_node.slice();
                    if (is_new) {
                        if (drop_opt) |skip| {
                            logCallout(
                                ">>> [FT->RF->XT] m={d} {s}{s} (ft-{s} :{d}, xt-{s} RF dropped -> follower relay)",
                                .{ m.mission_seq, modeName(m.mode), dirSuffix(m.mode, m.param_deg), from, m.ft_seq, skip },
                            );
                        } else {
                            logCallout(
                                ">>> [FT->RF->XT] m={d} {s}{s} (ft-{s} :{d})",
                                .{ m.mission_seq, modeName(m.mode), dirSuffix(m.mode, m.param_deg), from, m.ft_seq },
                            );
                        }
                    }
                    broadcastRfCommand(dir_udp, cfg.xt_addrs, rf_cmd, drop_opt);
                } else if (is_new) {
                    logCallout(
                        ">>> [FT] m={d} {s}{s} (ft-{s} :{d}) — RF DOWN, queued",
                        .{ m.mission_seq, modeName(m.mode), dirSuffix(m.mode, m.param_deg), from, m.ft_seq },
                    );
                    pending_rf_cmd = rf_cmd;
                }
            } else if (std.mem.eql(u8, m.type, "black_box_stats")) {
                if (nodeIndex(from)) |idx| ft_node_live_ms[idx] = t;
                if (m.missions > ft_missions) ft_missions = m.missions;
                if (m.missions > 0) {
                    last_ft_mission_seq = @max(last_ft_mission_seq, @as(u64, @intCast(m.missions)));
                }
                if (m.ft_seq > ft_seq) ft_seq = m.ft_seq;
                if (ft_leader.eql(from)) {
                    last_ft_activity_ms = t;
                    ft_recovery_attempts = 0;
                    if (ft_blackout_alerted) {
                        logError("FT_RECOVERED leader ft-{s} resumed after {d}ms (seq={d} m={d})", .{
                            from,
                            t -| ft_blackout_since_ms,
                            ft_seq,
                            ft_missions,
                        });
                        ft_blackout_alerted = false;
                    }
                }
            } else if (std.mem.eql(u8, m.type, "fault")) {
                const kind_s = m.kind orelse "?";
                const detail_s = m.detail orelse "";
                logLine("[FT-GCS] FAULT ft-{s} kind={s}: {s}", .{ from, kind_s, detail_s });
                if (std.mem.eql(u8, kind_s, "ft_slow_restart") or
                    std.mem.indexOf(u8, detail_s, "startup timeout") != null)
                {
                    logError("FT_SLOW ft-{s} kind={s}: {s}", .{ from, kind_s, detail_s });
                } else if (std.mem.eql(u8, kind_s, "child_watchdog_kill")) {
                    logError("CHILD_WATCHDOG_KILL ft-{s}: {s}", .{ from, detail_s });
                } else if (std.mem.eql(u8, kind_s, "child_unexpected_exit")) {
                    logError("CHILD_EXIT ft-{s}: {s}", .{ from, detail_s });
                } else if (std.mem.eql(u8, kind_s, "child_spawn_failed")) {
                    logError("CHILD_SPAWN_FAIL ft-{s}: {s}", .{ from, detail_s });
                } else if (std.mem.eql(u8, kind_s, "child_lock_busy")) {
                    logError("CHILD_LOCK_BUSY ft-{s}: {s}", .{ from, detail_s });
                } else if (std.mem.eql(u8, kind_s, "child_kill_timeout")) {
                    logError("CHILD_KILL_TIMEOUT ft-{s}: {s}", .{ from, detail_s });
                } else if (std.mem.eql(u8, kind_s, "pgroup_drain_timeout")) {
                    logError("PGROUP_DRAIN_TIMEOUT ft-{s}: {s}", .{ from, detail_s });
                } else if (std.mem.eql(u8, kind_s, "log_rotate_failed")) {
                    logError("SUPER_LOG_ROTATE_FAIL ft-{s}: {s}", .{ from, detail_s });
                } else if (std.mem.eql(u8, kind_s, "ft_supervisor_fatal")) {
                    logError("FT_FATAL ft-{s}: {s}", .{ from, detail_s });
                }
            }
        }

        // 3. Drain mirrored Xt messages and X-Plane sim_state snapshots from flight-bridge (or direct Xt).
        while (sys.udpRecv(dir_udp, &udp_buf)) |pkt| {
            defer _ = json_arena.reset(.{ .retain_with_limit = 64 * 1024 });
            const DirMsg = struct {
                type: []const u8,
                // sim_state fields (from flight-bridge)
                paused: bool = false,
                alt_ft: f32 = 0,
                ias_kt: f32 = 0,
                roll_deg: f32 = 0,
                pitch_deg: f32 = 0,
                heading_deg: f32 = 0,
                lat_deg: f32 = 0,
                lon_deg: f32 = 0,
                // actuator_voted fields (from flight-bridge authoritative 2-of-3 voter)
                voters: u8 = 0,
                applied: bool = false,
                outlier: ?[]const u8 = null,
                // bridge_stall / rref_stale / crash_reset fields (from flight-bridge)
                stall_ms: u64 = 0,
                stale_ms: u64 = 0,
                has_crashed: bool = false,
                onground: bool = false,
                // Xt message fields
                from: ?[]const u8 = null,
                state: ?[]const u8 = null,
                leader: ?[]const u8 = null,
                run: ?[]const u8 = null,
                term: i64 = 0,
                seq: i64 = 0,
                latency_us: u64 = 0,
                sample_count: u32 = 0,
                followers: []const []const u8 = &.{},
                clock_ready: bool = false,
                output: ?ControlOutput = null,
                cmd_seq: i64 = 0,
                quorum: bool = true,
                agree: []const []const u8 = &.{},
                disagree: []const []const u8 = &.{},
                kind: ?[]const u8 = null,
                id: ?[]const u8 = null,
                super_pid: i32 = 0,
                child_pid: i32 = 0,
                gate_open: bool = false,
                detail: ?[]const u8 = null,
            };
            const m = std.json.parseFromSliceLeaky(DirMsg, json_arena.allocator(), pkt, .{ .ignore_unknown_fields = true }) catch continue;

            if (std.mem.eql(u8, m.type, "super_hb")) {
                const k = m.kind orelse "";
                const sid = m.id orelse "";
                var matched_local = false;
                for (super_slots[0..super_slot_count]) |*slot| {
                    if (std.mem.eql(u8, slot.kind, k) and std.mem.eql(u8, slot.id, sid)) {
                        matched_local = true;
                        const cur_pid = spawned.items[slot.spawned_idx];
                        if (cur_pid <= 0 or slot.killing or m.super_pid != cur_pid) break;
                        slot.hb_seen_this_tick = true;
                        slot.silent_ticks = 0;
                        slot.gate_open = m.gate_open;
                        if (std.mem.eql(u8, k, "ft") and ft_wipe_pending[slot.idx]) {
                            ft_wipe_pending[slot.idx] = false;
                            sendJson(ft_udp, cfg.ft_addrs[slot.idx], "{{\"type\":\"wipe_sqlite\",\"restart_ms\":500}}", .{});
                            ft_node_notes[slot.idx].set("wipe-recovery", t, 8000);
                            logLine("[demo] Delivered deferred FT_RECOVERY_WIPE to respawned ft-{s}", .{slot.id});
                            hud_dirty = true;
                        }
                        const live_at: u64 = if (m.gate_open) t else 0;
                        if (std.mem.eql(u8, k, "xt")) {
                            xt_node_live_ms[slot.idx] = live_at;
                            if (!m.gate_open and clearClusterLeaderIfNode(sid, &xt_leader, &xt_followers, &xt_follower_mask, &xt_leader_lost_ms, &xt_cleared_leader, t)) {
                                last_xt_leader_activity_ms = 0;
                                xt_leader_from_control = false;
                                hud_dirty = true;
                            }
                        } else if (std.mem.eql(u8, k, "ft")) {
                            ft_node_live_ms[slot.idx] = live_at;
                            if (!m.gate_open and clearClusterLeaderIfNode(sid, &ft_leader, &ft_followers, &ft_follower_mask, &ft_leader_lost_ms, &ft_cleared_leader, t)) {
                                ft_follower_count = 0;
                                hud_dirty = true;
                            }
                        }
                        if (m.child_pid > 0) {
                            slot.last_child_pid = m.child_pid;
                            slot.pgroup_wait_since_ms = 0;
                        } else if (slot.last_child_pid > 0 and !sys.processGroupAlive(slot.last_child_pid)) {
                            slot.last_child_pid = 0;
                            slot.pgroup_wait_since_ms = 0;
                        }
                        if (!m.gate_open) {
                            slot.healthy_ticks = 0;
                        }
                        break;
                    }
                }
                if (!matched_local and cfg.external_xt_spec != null and std.mem.eql(u8, k, "xt")) {
                    if (nodeIndex(sid)) |idx| {
                        xt_node_live_ms[idx] = if (m.gate_open) t else 0;
                        if (!m.gate_open and clearClusterLeaderIfNode(sid, &xt_leader, &xt_followers, &xt_follower_mask, &xt_leader_lost_ms, &xt_cleared_leader, t)) {
                            last_xt_leader_activity_ms = 0;
                            xt_leader_from_control = false;
                            hud_dirty = true;
                        }
                        if (ext_xt_silent_alerted[idx]) {
                            logError("EXT_XT_RECOVERED xt-{s} super_hb resumed after {d}ms", .{
                                sid,
                                t -| ext_xt_silent_since_ms[idx],
                            });
                            ext_xt_silent_alerted[idx] = false;
                        }
                        ext_xt_hb_ms[idx] = t;
                    }
                }
                continue;
            }

            if (std.mem.eql(u8, m.type, "sim_state")) {
                bridge_rx_this_tick = true;
                bridge_silent_ticks = 0;
                bridge_seen_sim_state = true;
                const sim_state_was_stale = !cfg.no_xplane and last_sim_state_ms > 0 and (t -| last_sim_state_ms) >= 5_000;
                last_sim_state_ms = t;
                const recovered_telemetry = rref_stale_alerted or sim_state_was_stale or bridge_restarting;
                bridge_restarting = false;
                if (rref_stale_alerted) {
                    logError("XPLANE_RREF_RECOVERED telemetry resumed after {d}ms", .{t -| rref_stale_since_ms});
                    rref_stale_alerted = false;
                }
                sim = .{
                    .paused = m.paused,
                    .alt_ft = m.alt_ft,
                    .ias_kt = m.ias_kt,
                    .roll_deg = m.roll_deg,
                    .pitch_deg = m.pitch_deg,
                    .heading_deg = m.heading_deg,
                    .lat_deg = m.lat_deg,
                    .lon_deg = m.lon_deg,
                };
                if (!isSimActive(sim.paused, cfg.no_xplane, bridge_ready_sent)) {
                    unpaused_since_ms = null;
                    show_idle_since_ms = null;
                    last_control_ms = null;
                    last_control_meta_seq = -1;
                    stale_logged = false;
                    blackout_alerted = false;
                } else if (recovered_telemetry) {
                    // Give Xt a fresh 2.5s grace window after an X-Plane or bridge telemetry outage.
                    last_control_ms = null;
                    last_control_meta_seq = -1;
                    unpaused_since_ms = t;
                    stale_logged = false;
                }
                continue;
            }
            if (std.mem.eql(u8, m.type, "rref_stale")) {
                bridge_rx_this_tick = true;
                bridge_silent_ticks = 0;
                if (!rref_stale_alerted) {
                    rref_stale_alerted = true;
                    rref_stale_since_ms = t;
                    last_rref_stale_log_ms = t;
                    logError("XPLANE_RREF_STALE telemetry silent for {d}ms — resubscribed RREF", .{m.stale_ms});
                } else if ((t -| last_rref_stale_log_ms) >= 30_000) {
                    last_rref_stale_log_ms = t;
                    logError("XPLANE_RREF_STALE telemetry still silent ({d}ms outage)", .{t -| rref_stale_since_ms});
                }
                continue;
            }
            if (std.mem.eql(u8, m.type, "rref_recovered")) {
                bridge_rx_this_tick = true;
                bridge_silent_ticks = 0;
                if (rref_stale_alerted) {
                    logError("XPLANE_RREF_RECOVERED telemetry resumed after {d}ms", .{t -| rref_stale_since_ms});
                    rref_stale_alerted = false;
                    if (!sim.paused) {
                        last_control_ms = null;
                        unpaused_since_ms = t;
                        stale_logged = false;
                    }
                }
                continue;
            }
            if (std.mem.eql(u8, m.type, "crash_reset")) {
                bridge_rx_this_tick = true;
                bridge_silent_ticks = 0;
                show_idle_since_ms = null;
                pending_rf_cmd = null;
                pending_show_advance = false;
                pending_crash_orbit_reset = true;
                ft_maneuver_inflight_ms = null;
                logError(
                    "AIRCRAFT_CRASH_RESET alt={d:.1}ft ias={d:.1}kt has_crashed={s} onground={s} — teleported to SF Bay",
                    .{ m.alt_ft, m.ias_kt, if (m.has_crashed) "true" else "false", if (m.onground) "true" else "false" },
                );
                logCallout("[BRIDGE] >>> AIRCRAFT_CRASH_RESET — repositioned to SF Bay (9,000 ft / 350 kt) <<<", .{});
                if (!ft_leader.isEmpty()) {
                    if (nodeIndex(ft_leader.slice())) |ft_idx| {
                        ft_maneuver_inflight_ms = t;
                        sendFtIssueManeuver(ft_udp, cfg.ft_addrs[ft_idx], MODE_ORBIT, 15.0, last_ft_mission_seq + 1);
                    }
                }
                continue;
            }
            if (std.mem.eql(u8, m.type, "bridge_stall")) {
                bridge_rx_this_tick = true;
                bridge_silent_ticks = 0;
                if (ever_unpaused and m.stall_ms >= 300) {
                    logError("BRIDGE_STALL flight-bridge loop stalled {d}ms (alt={d:.0}ft ias={d:.0}kt)", .{
                        m.stall_ms,
                        sim.alt_ft,
                        sim.ias_kt,
                    });
                }
                continue;
            }
            if (std.mem.eql(u8, m.type, "actuator_voted")) {
                bridge_rx_this_tick = true;
                bridge_silent_ticks = 0;
                if (shouldIgnoreActuatorVotedRun(&synth_voter, m.run)) continue;
                if (m.outlier) |bad_id| {
                    last_outlier_seq = m.seq;
                    last_outlier_node.set(bad_id);
                    if (last_control_meta_seq == m.seq and last_control_from.eql(bad_id)) {
                        last_control_from.clear();
                        last_control_samples = 0;
                        last_control_meta_seq = -1;
                        if (xt_leader_from_control and xt_leader.eql(bad_id)) {
                            clearClusterLeader(&xt_leader, &xt_followers, &xt_follower_mask, &xt_leader_lost_ms, &xt_cleared_leader, t);
                            last_xt_leader_activity_ms = 0;
                            xt_leader_from_control = false;
                            hud_dirty = true;
                        }
                    }
                    if ((t -| last_out_disagree_log_ms) >= 2000) {
                        last_out_disagree_log_ms = t;
                        logLine("[XT-FC] ACTUATOR DISAGREE from=xt-{s} :{d} — outlier rejected (2/3 majority flying)", .{ bad_id, m.seq });
                    }
                }
                if (m.voters >= 2) {
                    actuator_voters = m.voters;
                }
                if (m.applied) {
                    const run_s = m.run orelse "";
                    if (run_s.len > 0) {
                        synth_voter.observeAppliedRun(run_s, m.seq);
                        if (!xt_run.eql(run_s)) {
                            clearClusterLeader(&xt_leader, &xt_followers, &xt_follower_mask, &xt_leader_lost_ms, &xt_cleared_leader, t);
                            last_xt_leader_activity_ms = 0;
                            xt_leader_from_control = false;
                            xt_run.set(run_s);
                            xt_term = 0;
                            last_outlier_seq = -1;
                            last_outlier_node.clear();
                            last_sync_log_seq = -1;
                            show_idle_since_ms = null;
                            hud_dirty = true;
                        }
                    }
                    if (m.output) |out| {
                        last_control = out;
                        last_control_seq = m.seq;
                    }
                    if (blackout_alerted) {
                        logError("XT_RECOVERED control resumed after {d}ms (alt={d:.0}ft ias={d:.0}kt pitch={d:.1})", .{
                            t -| blackout_since_ms,
                            sim.alt_ft,
                            sim.ias_kt,
                            sim.pitch_deg,
                        });
                        blackout_alerted = false;
                    }
                    controls_applied += 1;
                    last_control_ms = t;
                    stale_logged = false;
                }
                continue;
            }

            const from = m.from orelse "?";
            if (std.mem.eql(u8, m.type, "control")) {
                if (m.output) |out| {
                    const run_s = m.run orelse "";
                    const cmd = voter_mod.ActuatorCmd{
                        .roll = out.roll,
                        .pitch = out.pitch,
                        .yaw = out.yaw,
                        .throttle = out.throttle,
                        .mode = out.mode,
                        .phase = out.phase,
                        .mission_seq = out.mission_seq,
                        .crc32 = out.crc32,
                    };
                    if (cfg.no_xplane) {
                        // Headless mode: synth_voter is the single authoritative 2-of-3 actuator voter.
                        const vote = synth_voter.submit(from, run_s, m.seq, cmd);
                        if (vote.crc_bad) {
                            if ((t -| last_out_crc_log_ms) >= 2000) {
                                last_out_crc_log_ms = t;
                                logLine("[XT-FC] ACTUATOR CRC BAD from=xt-{s} :{d} — dropped (2/3 majority flying)", .{ from, m.seq });
                            }
                            continue;
                        }
                        if (nodeIndex(from)) |idx| xt_node_live_ms[idx] = t;
                        if (voter_mod.firstNodeFromMask(vote.outlier_mask)) |bad_id| {
                            if ((t -| last_out_disagree_log_ms) >= 2000) {
                                last_out_disagree_log_ms = t;
                                logLine("[XT-FC] ACTUATOR DISAGREE from=xt-{s} :{d} — outlier rejected (2/3 majority flying)", .{ bad_id, m.seq });
                            }
                        }
                        if (vote.apply_now) {
                            if (run_s.len > 0 and !xt_run.eql(run_s)) {
                                clearClusterLeader(&xt_leader, &xt_followers, &xt_follower_mask, &xt_leader_lost_ms, &xt_cleared_leader, t);
                                last_xt_leader_activity_ms = 0;
                                xt_leader_from_control = false;
                                xt_run.set(run_s);
                                xt_term = 0;
                                last_outlier_seq = -1;
                                last_outlier_node.clear();
                                last_sync_log_seq = -1;
                                show_idle_since_ms = null;
                                hud_dirty = true;
                            }
                            last_control = .{
                                .roll = vote.cmd.roll,
                                .pitch = vote.cmd.pitch,
                                .yaw = vote.cmd.yaw,
                                .throttle = vote.cmd.throttle,
                                .mode = vote.cmd.mode,
                                .phase = vote.cmd.phase,
                                .abort_reason = out.abort_reason,
                                .mission_seq = vote.cmd.mission_seq,
                                .crc32 = vote.cmd.crc32,
                            };
                            last_control_seq = m.seq;
                            if (blackout_alerted) {
                                logError("XT_RECOVERED control resumed after {d}ms (alt={d:.0}ft)", .{
                                    t -| blackout_since_ms,
                                    sim.alt_ft,
                                });
                                blackout_alerted = false;
                            }
                            controls_applied += 1;
                            last_control_ms = t;
                            stale_logged = false;
                        }
                        if (vote.voters >= 2) actuator_voters = vote.voters;
                        if (m.sample_count > 0 and vote.voters > 0 and !vote.is_outlier) {
                            if (xt_leader.isEmpty() and nodeIndex(from) != null and !(xt_cleared_leader.eql(from) and (t -| xt_leader_lost_ms) < 5_000)) {
                                xt_leader.set(from);
                                xt_leader_elected_ms = t;
                            }
                            last_control_from.set(from);
                            last_control_lat_us = m.latency_us;
                            last_control_samples = m.sample_count;
                        }
                    } else {
                        // X-Plane mode: flight-bridge is the single authoritative voter (via actuator_voted);
                        // mirrored control frames only validate CRC/range for logging and extract leader timing/IMU count.
                        if (!cmd.isValid() or !cmd.verifyCrc32()) {
                            if ((t -| last_out_crc_log_ms) >= 2000) {
                                last_out_crc_log_ms = t;
                                logLine("[XT-FC] ACTUATOR CRC BAD from=xt-{s} :{d} — dropped (2/3 majority flying)", .{ from, m.seq });
                            }
                            continue;
                        }
                        if (run_s.len > 0 and synth_voter.isRetiredRun(run_s)) continue;
                        if (nodeIndex(from)) |idx| xt_node_live_ms[idx] = t;
                        const is_known_outlier = (last_outlier_seq == m.seq and last_outlier_node.eql(from));
                        if (shouldAcceptMirroredControlMeta(from, m.sample_count, is_known_outlier, xt_cleared_leader.slice(), xt_leader_lost_ms, t)) {
                            if (xt_leader.isEmpty() and nodeIndex(from) != null) {
                                xt_leader.set(from);
                                xt_leader_elected_ms = t;
                                xt_leader_from_control = true;
                            }
                            last_control_from.set(from);
                            last_control_meta_seq = m.seq;
                            last_control_lat_us = m.latency_us;
                            last_control_samples = m.sample_count;
                        }
                    }
                }
            } else if (std.mem.eql(u8, m.type, "status")) {
                if (m.run) |r| {
                    if (r.len > 0 and synth_voter.isRetiredRun(r)) continue;
                }
                if (nodeIndex(from)) |idx| xt_node_live_ms[idx] = t;
                const run_s = m.run orelse "-";
                const same_run = !xt_run.isEmpty() and xt_run.eql(run_s);
                if (std.mem.eql(u8, m.state orelse "", "leader")) {
                    const leader_run = m.run orelse continue;
                    if (leader_run.len == 0) continue;
                    var cur_xt_followers: usize = 0;
                    for (xt_follower_mask) |b| {
                        if (b) cur_xt_followers += 1;
                    }
                    const xt_leader_fresh = isXtLeaderFresh(last_xt_leader_activity_ms, last_control_ms, t);
                    if (isStaleXtLeader(
                        same_run,
                        xt_leader.slice(),
                        xt_term,
                        cur_xt_followers,
                        xt_leader_fresh,
                        from,
                        m.term,
                        m.followers.len,
                    )) {
                        continue;
                    }
                    var f_str: SmallStr = .{};
                    formatFollowers(&f_str, m.followers);
                    const run_changed = !xt_run.eql(leader_run);
                    const logged_run_changed = !xt_logged_run.eql(leader_run);
                    const leader_changed = !xt_leader.eql(from);
                    const changed = leader_changed or run_changed or logged_run_changed;
                    const followers_changed = !xt_followers.eql(f_str.slice());
                    if (run_changed and !xt_run.isEmpty() and m.followers.len >= 1) {
                        synth_voter.retireRun(xt_run.slice());
                    }
                    xt_leader.set(from);
                    xt_cleared_leader.clear();
                    xt_leader_from_control = false;
                    if (m.followers.len >= 1) last_xt_leader_activity_ms = t;
                    if (leader_changed) xt_leader_elected_ms = t;
                    xt_run.set(leader_run);
                    xt_logged_run.set(leader_run);
                    if (run_changed) {
                        xt_term = m.term;
                        last_control_seq = 0;
                        last_outlier_seq = -1;
                        last_outlier_node.clear();
                        last_sync_log_seq = -1;
                    } else if (m.term > xt_term) {
                        xt_term = m.term;
                    }
                    xt_followers = f_str;
                    setFollowerMask(&xt_follower_mask, m.followers);
                    markFollowersLive(&xt_node_live_ms, m.followers, t);
                    if (changed) {
                        show_idle_since_ms = null;
                        logLine(
                            "[XT-FC] NEW LEADER xt-{s} run={s} followers={s} clock={s}",
                            .{ from, leader_run, f_str.slice(), if (m.clock_ready) "ready" else "syncing" },
                        );
                        hud_dirty = true;
                        if (rf_up and !ft_leader.isEmpty()) {
                            if (nodeIndex(ft_leader.slice())) |ft_idx| {
                                sendFtRecordFault(ft_udp, cfg.ft_addrs[ft_idx], "xt", from, "leader_elected", leader_run);
                            }
                        }
                    } else if (followers_changed) {
                        logLine("[XT-FC] FOLLOWERS leader=xt-{s} followers={s}", .{ from, f_str.slice() });
                        hud_dirty = true;
                    }
                } else {
                    if (same_run and m.term > 0 and xt_term > 0 and m.term < xt_term) continue;
                    if (same_run) {
                        xt_term = advanceTermOnNonLeader(xt_term, xt_leader.slice(), from, m.term);
                    }
                    if (xtNonLeaderAppliesToRun(xt_run.slice(), m.run) and xt_leader.eql(from)) {
                        clearClusterLeader(&xt_leader, &xt_followers, &xt_follower_mask, &xt_leader_lost_ms, &xt_cleared_leader, t);
                        last_xt_leader_activity_ms = 0;
                        xt_leader_from_control = false;
                        hud_dirty = true;
                    } else if (m.leader) |l| {
                        if ((same_run or xt_run.isEmpty()) and xt_leader.isEmpty() and canAdoptFollowerLeader(l, from, xt_cleared_leader.slice(), xt_leader_lost_ms, t)) {
                            xt_leader.set(l);
                            xt_leader_elected_ms = t;
                            xt_leader_from_control = false;
                        }
                    }
                }
            } else if (std.mem.eql(u8, m.type, "sync")) {
                if (m.cmd_seq != last_sync_log_seq) {
                    last_sync_log_seq = m.cmd_seq;
                    var a_str: SmallStr = .{};
                    var d_str: SmallStr = .{};
                    formatFollowers(&a_str, m.agree);
                    formatFollowers(&d_str, m.disagree);
                    if (m.quorum) {
                        logLine(
                            "[XT-FC] SYNC CAUGHT :{d} — quorum agree={s}, outlier={s} isolated & restarting",
                            .{ m.cmd_seq, a_str.slice(), d_str.slice() },
                        );
                    } else {
                        logLine(
                            "[XT-FC] SYNC NO QUORUM :{d} — agree={s} disagree={s}",
                            .{ m.cmd_seq, a_str.slice(), d_str.slice() },
                        );
                        logError("XT_SYNC_NO_QUORUM :{d} agree={s} disagree={s}", .{ m.cmd_seq, a_str.slice(), d_str.slice() });
                    }
                    hud_dirty = true;
                }
            } else if (std.mem.eql(u8, m.type, "fault")) {
                const kind_s = m.kind orelse "?";
                const detail_s = m.detail orelse "";
                if (std.mem.eql(u8, kind_s, "imu_crc_bad")) {
                    if ((t -| last_imu_crc_log_ms) < 2000) continue;
                    last_imu_crc_log_ms = t;
                }
                logLine("[XT-FC] FAULT xt-{s} kind={s}: {s}", .{ from, kind_s, detail_s });
                if (std.mem.eql(u8, kind_s, "slow_restart") or
                    std.mem.indexOf(u8, detail_s, "startup timeout") != null)
                {
                    logError("XT_SLOW xt-{s} kind={s}: {s}", .{ from, kind_s, detail_s });
                } else if (std.mem.eql(u8, kind_s, "child_watchdog_kill")) {
                    logError("CHILD_WATCHDOG_KILL xt-{s}: {s}", .{ from, detail_s });
                } else if (std.mem.eql(u8, kind_s, "child_unexpected_exit")) {
                    logError("CHILD_EXIT xt-{s}: {s}", .{ from, detail_s });
                } else if (std.mem.eql(u8, kind_s, "child_spawn_failed")) {
                    logError("CHILD_SPAWN_FAIL xt-{s}: {s}", .{ from, detail_s });
                } else if (std.mem.eql(u8, kind_s, "child_lock_busy")) {
                    logError("CHILD_LOCK_BUSY xt-{s}: {s}", .{ from, detail_s });
                } else if (std.mem.eql(u8, kind_s, "child_kill_timeout")) {
                    logError("CHILD_KILL_TIMEOUT xt-{s}: {s}", .{ from, detail_s });
                } else if (std.mem.eql(u8, kind_s, "pgroup_drain_timeout")) {
                    logError("PGROUP_DRAIN_TIMEOUT xt-{s}: {s}", .{ from, detail_s });
                } else if (std.mem.eql(u8, kind_s, "log_rotate_failed")) {
                    logError("SUPER_LOG_ROTATE_FAIL xt-{s}: {s}", .{ from, detail_s });
                } else if (std.mem.eql(u8, kind_s, "uart_open_failed")) {
                    logError("XT_UART_FAIL xt-{s}: {s}", .{ from, detail_s });
                } else if (std.mem.eql(u8, kind_s, "supervisor_fatal")) {
                    logError("XT_FATAL xt-{s}: {s}", .{ from, detail_s });
                }
                if (rf_up and !ft_leader.isEmpty()) {
                    if (nodeIndex(ft_leader.slice())) |ft_idx| {
                        sendFtRecordFault(ft_udp, cfg.ft_addrs[ft_idx], "xt", from, kind_s, detail_s);
                    }
                }
            }
        }

        // 3b. Advance active-loop supervision tick (at most 1 tick per poll iteration) *after*
        // draining UDP heartbeats, then supervise flight-bridge & local super-nodes.
        const supervise_tick_due = (t -| last_supervise_tick_ms) >= SUPERVISE_TICK_MS;
        if (supervise_tick_due) {
            last_supervise_tick_ms = t;
            if (bridge_slot) |bslot| {
                if (spawned.items[bslot] > 0) {
                    if (bridge_killing) {
                        bridge_kill_hard_ticks +|= 1;
                    } else {
                        if (bridge_rx_this_tick) {
                            bridge_silent_ticks = 0;
                            bridge_rx_this_tick = false;
                        } else {
                            bridge_silent_ticks +|= 1;
                        }
                        if (bridge_seen_sim_state) {
                            bridge_healthy_ticks +|= 1;
                        }
                    }
                }
            }
            for (super_slots[0..super_slot_count]) |*slot| {
                if (spawned.items[slot.spawned_idx] > 0) {
                    if (slot.killing) {
                        if (slot.kill_term_ticks < SUPER_KILL_ESCALATE_TICKS) {
                            slot.kill_term_ticks +|= 1;
                        } else {
                            slot.kill_hard_ticks +|= 1;
                        }
                    } else {
                        if (slot.hb_seen_this_tick) {
                            slot.silent_ticks = 0;
                            slot.hb_seen_this_tick = false;
                        } else {
                            slot.silent_ticks +|= 1;
                        }
                        if (slot.gate_open) {
                            slot.healthy_ticks +|= 1;
                        } else {
                            slot.healthy_ticks = 0;
                        }
                    }
                }
            }
        }

        if (bridge_slot) |bslot| {
            const bpid = spawned.items[bslot];
            const bridge_hang_ticks: u32 = if (ever_unpaused) BRIDGE_HANG_UNPAUSED_TICKS else BRIDGE_HANG_BOOT_TICKS;
            if (bpid > 0) {
                if (sys.reapNonBlockStatus(bpid)) |st| {
                    const was_killing = bridge_killing;
                    bridge_killing = false;
                    bridge_kill_hard_ticks = 0;
                    bridge_last_kill_sig_ms = 0;
                    bridge_unreapable_logged = false;
                    spawned.items[bslot] = 0;
                    next_bridge_spawn_ms = t +| nextBackoffMs(250, &bridge_crash_streak, bridge_healthy_ticks);
                    bridge_seen_sim_state = false;
                    bridge_healthy_ticks = 0;
                    bridge_rx_this_tick = false;
                    bridge_silent_ticks = 0;
                    last_sim_state_ms = 0;
                    bridge_restarting = true;
                    if (!was_killing) {
                        var st_buf: [32]u8 = undefined;
                        const st_str = sys.formatReapStatus(st, &st_buf);
                        logError("BRIDGE_EXIT flight-bridge exited unexpectedly (pid={d} {s}, alt={d:.0}ft)", .{ bpid, st_str, sim.alt_ft });
                        logCallout("[demo] flight-bridge exited unexpectedly (pid={d} {s}) — respawning", .{ bpid, st_str });
                    }
                } else if (bridge_killing) {
                    if ((t -| bridge_last_kill_sig_ms) >= CHILD_KILL_RETRY_MS) {
                        bridge_last_kill_sig_ms = t;
                        sys.killPid(bpid, .KILL);
                    }
                    if (!bridge_unreapable_logged and bridge_kill_hard_ticks >= CHILD_UNREAPABLE_LOG_TICKS) {
                        bridge_unreapable_logged = true;
                        logError("BRIDGE_UNREAPABLE flight-bridge pid={d} still unreapable >5s after SIGKILL", .{bpid});
                    }
                } else if (!cfg.no_xplane and bridge_silent_ticks >= bridge_hang_ticks) {
                    logError("BRIDGE_EXIT flight-bridge hung (>{d}s no bridge rx, pid={d}) — killing & respawning", .{
                        (bridge_hang_ticks * SUPERVISE_TICK_MS) / 1000,
                        bpid,
                    });
                    logCallout("[demo] flight-bridge hung (pid={d}) — killing & respawning", .{bpid});
                    sys.killPid(bpid, .KILL);
                    bridge_killing = true;
                    bridge_kill_hard_ticks = 0;
                    bridge_last_kill_sig_ms = t;
                    bridge_unreapable_logged = false;
                    bridge_silent_ticks = 0;
                    last_sim_state_ms = 0;
                    bridge_restarting = true;
                }
            }
            if (spawned.items[bslot] == 0 and t >= next_bridge_spawn_ms) {
                const resume_live = ever_unpaused;
                if (spawnFlightBridge(alloc, io, bridge_bin, cfg, resume_live, lifeline.rd)) |new_pid| {
                    spawned.items[bslot] = new_pid;
                    bridge_killing = false;
                    bridge_kill_hard_ticks = 0;
                    bridge_last_kill_sig_ms = 0;
                    bridge_unreapable_logged = false;
                    bridge_seen_sim_state = false;
                    bridge_healthy_ticks = 0;
                    bridge_rx_this_tick = false;
                    bridge_silent_ticks = 0;
                    logLine("[demo] flight-bridge respawned (pid={d}, resume={s})", .{
                        new_pid,
                        if (resume_live) "true" else "false",
                    });
                } else |err| {
                    next_bridge_spawn_ms = t +| nextBackoffMs(250, &bridge_crash_streak, bridge_healthy_ticks);
                    logError("BRIDGE_EXIT flight-bridge respawn failed: {any}", .{err});
                    logLine("[demo] flight-bridge respawn failed: {any}", .{err});
                }
            }
        }

        for (super_slots[0..super_slot_count]) |*slot| {
            const spid = spawned.items[slot.spawned_idx];
            if (spid > 0) {
                if (sys.reapNonBlockStatus(spid)) |st| {
                    const was_killing = slot.killing;
                    slot.killing = false;
                    slot.kill_term_ticks = 0;
                    slot.kill_hard_ticks = 0;
                    slot.last_kill_sig_ms = 0;
                    slot.kill_escalated_logged = false;
                    slot.unreapable_logged = false;
                    spawned.items[slot.spawned_idx] = 0;
                    slot.next_spawn_ms = t +| nextBackoffMs(1000, &slot.crash_streak, slot.healthy_ticks);
                    slot.gate_open = false;
                    if (std.mem.eql(u8, slot.kind, "xt")) {
                        xt_node_live_ms[slot.idx] = 0;
                        if (clearClusterLeaderIfNode(slot.id, &xt_leader, &xt_followers, &xt_follower_mask, &xt_leader_lost_ms, &xt_cleared_leader, t)) {
                            last_xt_leader_activity_ms = 0;
                            xt_leader_from_control = false;
                            hud_dirty = true;
                        }
                    } else if (std.mem.eql(u8, slot.kind, "ft")) {
                        ft_node_live_ms[slot.idx] = 0;
                        if (clearClusterLeaderIfNode(slot.id, &ft_leader, &ft_followers, &ft_follower_mask, &ft_leader_lost_ms, &ft_cleared_leader, t)) {
                            ft_follower_count = 0;
                            hud_dirty = true;
                        }
                    }
                    slot.healthy_ticks = 0;
                    slot.hb_seen_this_tick = false;
                    slot.silent_ticks = 0;
                    if (!was_killing) {
                        var st_buf: [32]u8 = undefined;
                        const st_str = sys.formatReapStatus(st, &st_buf);
                        logError("SUPER_EXIT {s}-{s} exited unexpectedly (pid={d} {s}, alt={d:.0}ft) — respawning", .{
                            slot.kind, slot.id, spid, st_str, sim.alt_ft,
                        });
                        logCallout("[demo] {s}-{s} super-node exited unexpectedly (pid={d} {s}) — respawning", .{
                            slot.kind, slot.id, spid, st_str,
                        });
                    }
                } else if (slot.killing) {
                    if (slot.kill_term_ticks >= SUPER_KILL_ESCALATE_TICKS) {
                        if (!slot.kill_escalated_logged) {
                            slot.kill_escalated_logged = true;
                            logError("SUPER_KILL_ESCALATED {s}-{s} pid={d} ignored SIGTERM >3.5s — escalating to SIGKILL", .{
                                slot.kind, slot.id, spid,
                            });
                        }
                        if (slot.last_kill_sig_ms == 0 or (t -| slot.last_kill_sig_ms) >= CHILD_KILL_RETRY_MS) {
                            slot.last_kill_sig_ms = t;
                            sys.killPid(spid, .KILL);
                        }
                        if (!slot.unreapable_logged and slot.kill_hard_ticks >= CHILD_UNREAPABLE_LOG_TICKS) {
                            slot.unreapable_logged = true;
                            logError("SUPER_UNREAPABLE {s}-{s} pid={d} still unreapable >5s after SIGKILL", .{
                                slot.kind, slot.id, spid,
                            });
                        }
                    }
                } else if (slot.silent_ticks >= SUPER_HANG_TICKS) {
                    logError("SUPER_HANG {s}-{s} silent >6s (pid={d}) — killing & respawning", .{
                        slot.kind, slot.id, spid,
                    });
                    logCallout("[demo] {s}-{s} super-node hung (pid={d}) — killing & respawning", .{
                        slot.kind, slot.id, spid,
                    });
                    sys.killPid(spid, .TERM);
                    slot.gate_open = false;
                    if (std.mem.eql(u8, slot.kind, "xt")) {
                        xt_node_live_ms[slot.idx] = 0;
                        if (clearClusterLeaderIfNode(slot.id, &xt_leader, &xt_followers, &xt_follower_mask, &xt_leader_lost_ms, &xt_cleared_leader, t)) {
                            last_xt_leader_activity_ms = 0;
                            xt_leader_from_control = false;
                        }
                    } else if (std.mem.eql(u8, slot.kind, "ft")) {
                        ft_node_live_ms[slot.idx] = 0;
                        if (clearClusterLeaderIfNode(slot.id, &ft_leader, &ft_followers, &ft_follower_mask, &ft_leader_lost_ms, &ft_cleared_leader, t)) {
                            ft_follower_count = 0;
                        }
                    }
                    hud_dirty = true;
                    slot.killing = true;
                    slot.kill_term_ticks = 0;
                    slot.kill_hard_ticks = 0;
                    slot.last_kill_sig_ms = 0;
                    slot.kill_escalated_logged = false;
                    slot.unreapable_logged = false;
                    slot.silent_ticks = 0;
                }
            }
            if (spawned.items[slot.spawned_idx] == 0 and t >= slot.next_spawn_ms) {
                const lock_held = isSlotLockHeld(slot);
                const prev_child_pid = slot.last_child_pid;
                const pgroup_state: PgroupDrainState = if (lock_held) .clear else pollSlotChildPgroupDrain(slot, t);
                if (pgroup_state == .timed_out) {
                    logError("SUPER_PGROUP_DRAIN_TIMEOUT {s}-{s} previous child pgroup pid={d} still alive >2.5s — proceeding with respawn", .{
                        slot.kind, slot.id, prev_child_pid,
                    });
                    logLine("[demo] {s}-{s} previous child pgroup pid={d} still alive >2.5s — proceeding with respawn", .{
                        slot.kind, slot.id, prev_child_pid,
                    });
                }
                const pgroup_busy = (pgroup_state == .draining);
                if (lock_held or pgroup_busy) {
                    // Wait for an orphaned xt-node/ft-node (or its worker process group) from a
                    // crashed/SIGKILLed super-node to finish exiting before respawning a replacement.
                    if (slot.lock_wait_since_ms == 0) slot.lock_wait_since_ms = t;
                    if (lock_held and (t -| slot.lock_wait_since_ms) >= 3_000 and (slot.last_lock_warn_ms == 0 or (t -| slot.last_lock_warn_ms) >= 10_000)) {
                        slot.last_lock_warn_ms = t;
                        logError("SUPER_LOCK_BUSY {s}-{s} waiting {d}ms for previous node flock to clear", .{
                            slot.kind, slot.id, t -| slot.lock_wait_since_ms,
                        });
                    }
                    slot.next_spawn_ms = t + 100;
                } else if (spawnSuperNode(
                    alloc,
                    io,
                    super_bin,
                    slot.kind,
                    slot.id,
                    slot.idx,
                    slot.child_bin,
                    slot.extra_flag,
                    slot.extra_val,
                    slot.bridge_bind_port,
                    slot.out_target_port,
                    slot.tcp_base_port,
                    cfg.pi_115200,
                    lifeline.rd,
                )) |new_pid| {
                    spawned.items[slot.spawned_idx] = new_pid;
                    slot.killing = false;
                    slot.kill_term_ticks = 0;
                    slot.kill_hard_ticks = 0;
                    slot.last_kill_sig_ms = 0;
                    slot.kill_escalated_logged = false;
                    slot.unreapable_logged = false;
                    slot.lock_wait_since_ms = 0;
                    slot.last_lock_warn_ms = 0;
                    slot.last_child_pid = 0;
                    slot.pgroup_wait_since_ms = 0;
                    slot.gate_open = false;
                    if (std.mem.eql(u8, slot.kind, "xt")) {
                        xt_node_live_ms[slot.idx] = 0;
                        if (clearClusterLeaderIfNode(slot.id, &xt_leader, &xt_followers, &xt_follower_mask, &xt_leader_lost_ms, &xt_cleared_leader, t)) {
                            last_xt_leader_activity_ms = 0;
                            xt_leader_from_control = false;
                            hud_dirty = true;
                        }
                    } else if (std.mem.eql(u8, slot.kind, "ft")) {
                        ft_node_live_ms[slot.idx] = 0;
                        if (clearClusterLeaderIfNode(slot.id, &ft_leader, &ft_followers, &ft_follower_mask, &ft_leader_lost_ms, &ft_cleared_leader, t)) {
                            ft_follower_count = 0;
                            hud_dirty = true;
                        }
                    }
                    slot.healthy_ticks = 0;
                    slot.hb_seen_this_tick = false;
                    slot.silent_ticks = 0;
                    logLine("[demo] {s}-{s} super-node respawned (pid={d})", .{ slot.kind, slot.id, new_pid });
                } else |err| {
                    slot.next_spawn_ms = t +| nextBackoffMs(1000, &slot.crash_streak, slot.healthy_ticks);
                    logError("SUPER_EXIT {s}-{s} respawn failed: {any}", .{ slot.kind, slot.id, err });
                }
            }
        }

        // 3c. Track remote Pi Xt super_hb silence in --external-xt mode.
        if (cfg.external_xt_spec != null and (t -| start_ms) >= EXT_XT_BOOT_GRACE_MS) {
            for (NODE_IDS, 0..) |id, idx| {
                const ref_ms = if (ext_xt_hb_ms[idx] > 0) ext_xt_hb_ms[idx] else start_ms;
                const gap_ms = t -| ref_ms;
                if (gap_ms >= EXT_XT_SILENT_MS and !ext_xt_silent_alerted[idx]) {
                    ext_xt_silent_alerted[idx] = true;
                    ext_xt_silent_since_ms[idx] = ref_ms;
                    xt_node_live_ms[idx] = 0;
                    if (clearClusterLeaderIfNode(id, &xt_leader, &xt_followers, &xt_follower_mask, &xt_leader_lost_ms, &xt_cleared_leader, t)) {
                        last_xt_leader_activity_ms = 0;
                        xt_leader_from_control = false;
                    }
                    hud_dirty = true;
                    logError("EXT_XT_SILENT xt-{s} no super_hb for {d}ms", .{ id, gap_ms });
                }
            }
        }

        // 4. Synthesize 30 Hz IMU frames in headless --no-xplane mode.
        if (cfg.no_xplane and (t -| last_synth_ms) >= synth_period_ms) {
            last_synth_ms = t;
            synth_tick += 1;
            const dt_s: f32 = 1.0 / @as(f32, @floatFromInt(@max(cfg.hz, 1)));
            for (NODE_IDS, 0..) |id, idx| {
                const corrupt = if (corrupt_imu_node) |bad| std.mem.eql(u8, bad, id) else false;
                const corrupt_crc = if (corrupt_imu_crc_node) |bad| std.mem.eql(u8, bad, id) else false;
                sendSynthImu(dir_udp, cfg.xt_addrs[idx], synth_tick, dt_s, sim, corrupt, corrupt_crc);
            }
        }

        // 4b. Notify flight-bridge once clusters have leaders so it can auto-unpause X-Plane.
        if (!cfg.no_xplane and !xt_leader.isEmpty() and !ft_leader.isEmpty()) {
            if (!bridge_ready_sent) {
                bridge_ready_sent = true;
                last_ready_send_ms = t;
                sendJson(dir_udp, bridge_ctrl_addr, "{{\"type\":\"ready_to_fly\"}}", .{});
                logLine("[demo] Clusters ready — {s}auto-unpausing X-Plane", .{
                    if (cfg.teleport) "teleported to SF Bay (9000ft / 350kt), " else "",
                });
            } else if (!ever_unpaused and (t -| last_ready_send_ms) >= 1000) {
                last_ready_send_ms = t;
                sendJson(dir_udp, bridge_ctrl_addr, "{{\"type\":\"ready_to_fly\"}}", .{});
            }
        }

        // 4c. Boot-time Xt watchdog while paused: if Xt never elects a leader at startup,
        // recover automatically instead of staying paused forever.
        if (!xt_leader.isEmpty() and xt_boot_blackout_alerted) {
            logError("XT_BOOT_RECOVERED leader xt-{s} elected after {d}ms", .{ xt_leader.slice(), t -| start_ms });
            xt_boot_blackout_alerted = false;
        }
        if (!ever_unpaused and xt_leader.isEmpty()) {
            const boot_age_ms = t -| start_ms;
            if (boot_age_ms >= 15_000 and !xt_boot_blackout_alerted) {
                xt_boot_blackout_alerted = true;
                logError("XT_BOOT_BLACKOUT no Xt leader after {d}ms at startup", .{boot_age_ms});
            }
            if (boot_age_ms >= 25_000 and cooldownElapsed(t, last_xt_recovery_ms, 25_000)) {
                last_xt_recovery_ms = t;
                logError("XT_RECOVERY_RESTART startup Xt election timeout ({d}ms) — staggered Xt restart", .{boot_age_ms});
                logCallout("[demo] >>> XT_RECOVERY_RESTART (startup timeout {d}ms) — staggered Xt restart <<<", .{boot_age_ms});
                clearClusterLeader(&xt_leader, &xt_followers, &xt_follower_mask, &xt_leader_lost_ms, &xt_cleared_leader, t);
                last_xt_leader_activity_ms = 0;
                xt_leader_from_control = false;
                sendStaggeredXtRestart(dir_udp, cfg.xt_addrs, &xt_node_notes, &xt_node_live_ms, t);
                hud_toast.show(.warn, "RECOVERY: Staggered Xt Restart", "", t, 5000);
                hud_dirty = true;
            }
        }

        // 5. Log stale control notice when flight-bridge fail-safe takes over during election.
        const boot_ready = cfg.no_xplane or bridge_ready_sent;
        const sim_active = isSimActive(sim.paused, cfg.no_xplane, bridge_ready_sent);
        const control_fresh = if (last_control_ms) |at| (t -| at) < 500 else false;
        if (sim_active and !control_fresh and last_control_ms != null and !stale_logged) {
            stale_logged = true;
            clearClusterLeader(&xt_leader, &xt_followers, &xt_follower_mask, &xt_leader_lost_ms, &xt_cleared_leader, t);
            last_xt_leader_activity_ms = 0;
            xt_leader_from_control = false;
            actuator_voters = 0;
            last_control_samples = 0;
            hud_dirty = true;
            logLine("[XT-FC] NO FRESH CONTROL (>500ms) — emergency fail-safe active while cluster elects", .{});
        }
        if (sim_active) {
            if (unpaused_since_ms == null) unpaused_since_ms = t;
            const bridge_alive = cfg.no_xplane or (if (bridge_slot) |bslot| spawned.items[bslot] > 0 and !bridge_killing else false);
            const sim_state_fresh = cfg.no_xplane or (last_sim_state_ms > 0 and (t -| last_sim_state_ms) < 5_000);
            const telemetry_live = isXtTelemetryLive(cfg.no_xplane, bridge_alive, sim_state_fresh, rref_stale_alerted);
            const control_ref_ms = last_control_ms orelse unpaused_since_ms.?;
            const gap_ms = t -| control_ref_ms;
            const xt_blackout_alert_ms: u64 = if (cfg.pi_115200) XT_BLACKOUT_ALERT_PI_115200_MS else XT_BLACKOUT_ALERT_MS;
            if (telemetry_live and gap_ms >= xt_blackout_alert_ms and !blackout_alerted) {
                blackout_alerted = true;
                blackout_since_ms = control_ref_ms;
                logError("XT_BLACKOUT no fresh control for {d}ms (alt={d:.0}ft ias={d:.0}kt pitch={d:.1} roll={d:.1})", .{
                    gap_ms,
                    sim.alt_ft,
                    sim.ias_kt,
                    sim.pitch_deg,
                    sim.roll_deg,
                });
            }
            const unpaused_long_enough = (t -| unpaused_since_ms.?) >= 10_000;
            if (blackout_alerted and unpaused_long_enough and telemetry_live and (t -| blackout_since_ms) >= 10_000 and cooldownElapsed(t, last_xt_recovery_ms, 15_000)) {
                last_xt_recovery_ms = t;
                const total_ms = t -| blackout_since_ms;
                logError("XT_RECOVERY_RESTART prolonged blackout ({d}ms, alt={d:.0}ft) — staggered Xt restart", .{
                    total_ms,
                    sim.alt_ft,
                });
                logCallout("[demo] >>> XT_RECOVERY_RESTART ({d}ms blackout) — staggered Xt restart <<<", .{total_ms});
                clearClusterLeader(&xt_leader, &xt_followers, &xt_follower_mask, &xt_leader_lost_ms, &xt_cleared_leader, t);
                last_xt_leader_activity_ms = 0;
                xt_leader_from_control = false;
                sendStaggeredXtRestart(dir_udp, cfg.xt_addrs, &xt_node_notes, &xt_node_live_ms, t);
                hud_toast.show(.warn, "RECOVERY: Staggered Xt Restart", "", t, 5000);
                hud_dirty = true;
            }
            if (telemetry_live and ever_unpaused and controls_applied > 0 and sim.ias_kt > 50.0 and sim.alt_ft > 0.0 and sim.alt_ft < 2500.0 and cooldownElapsed(t, last_low_alt_alert_ms, 30_000)) {
                last_low_alt_alert_ms = t;
                logError("LOW_ALT alt={d:.0}ft ias={d:.0}kt pitch={d:.1} roll={d:.1}", .{
                    sim.alt_ft,
                    sim.ias_kt,
                    sim.pitch_deg,
                    sim.roll_deg,
                });
            }
        }

        if ((t -| start_ms) >= 15_000) {
            const ft_gap_ms = t -| last_ft_activity_ms;
            if (ft_gap_ms >= 8_000) {
                if (!ft_blackout_alerted) {
                    ft_blackout_alerted = true;
                    ft_blackout_since_ms = last_ft_activity_ms;
                    logError("FT_BLACKOUT no Ft leader activity for {d}ms (leader={s} seq={d} m={d})", .{
                        ft_gap_ms,
                        if (ft_leader.isEmpty()) "?" else ft_leader.slice(),
                        ft_seq,
                        ft_missions,
                    });
                }
                if ((t -| ft_blackout_since_ms) >= 25_000 and cooldownElapsed(t, last_ft_recovery_ms, 45_000)) {
                    last_ft_recovery_ms = t;
                    ft_recovery_attempts +|= 1;
                    const ft_total_ms = t -| ft_blackout_since_ms;
                    clearClusterLeader(&ft_leader, &ft_followers, &ft_follower_mask, &ft_leader_lost_ms, &ft_cleared_leader, t);
                    ft_follower_count = 0;
                    ft_node_live_ms = .{ 0, 0, 0 };
                    if (ft_recovery_attempts >= 3) {
                        ft_cleared_leader.clear();
                        ft_term = 0;
                        ft_seq = 0;
                        ft_maneuver_inflight_ms = null;
                        pending_show_advance = false;
                        ft_wipe_ignore_until_ms = t +| FT_WIPE_IGNORE_MS;
                        logError("FT_RECOVERY_WIPE prolonged Ft blackout ({d}ms, attempt={d}) — staggered 3-node SQLite wipe", .{ ft_total_ms, ft_recovery_attempts });
                        logCallout("[demo] >>> FT_RECOVERY_WIPE ({d}ms blackout, attempt={d}) — wiping all 3 Ft SQLite DBs <<<", .{ ft_total_ms, ft_recovery_attempts });
                        for (cfg.ft_addrs, 0..) |addr, f_idx| {
                            if (isFtSlotReadyForUdp(super_slots[0..super_slot_count], spawned.items, f_idx)) {
                                ft_wipe_pending[f_idx] = false;
                                const delay_ms: u64 = 500 + f_idx * 1200;
                                sendJson(ft_udp, addr, "{{\"type\":\"wipe_sqlite\",\"restart_ms\":{d}}}", .{delay_ms});
                                ft_node_notes[f_idx].set("wipe-recovery", t, 8000);
                            } else {
                                ft_wipe_pending[f_idx] = true;
                                ft_node_notes[f_idx].set("wipe-queued", t, 8000);
                            }
                        }
                        hud_toast.show(.warn, "RECOVERY: Wiping Ft SQLite Cluster", "", t, 6000);
                    } else {
                        logError("FT_RECOVERY_RESTART prolonged Ft blackout ({d}ms, attempt={d}) — staggered Ft restart", .{ ft_total_ms, ft_recovery_attempts });
                        logCallout("[demo] >>> FT_RECOVERY_RESTART ({d}ms blackout, attempt={d}) — staggered Ft restart <<<", .{ ft_total_ms, ft_recovery_attempts });
                        for (cfg.ft_addrs, 0..) |addr, f_idx| {
                            const delay_ms: u64 = 500 + f_idx * 1200;
                            sendJson(ft_udp, addr, "{{\"type\":\"kill_node\",\"restart_ms\":{d}}}", .{delay_ms});
                            ft_node_notes[f_idx].set("recovery", t, 6000);
                        }
                        hud_toast.show(.warn, "RECOVERY: Staggered Ft Restart", "", t, 5000);
                    }
                    hud_dirty = true;
                }
            }
        }

        if (!sim_active) {
            unpaused_since_ms = null;
            if ((t -| last_print_ms) >= 1000) {
                last_print_ms = t;
                logLine(
                    "{s} | FT[leader={s}] XT[leader={s}] | {s}",
                    .{
                        if (!boot_ready) "BOOT" else "PAUSED",
                        if (ft_leader.isEmpty()) "electing..." else ft_leader.slice(),
                        if (xt_leader.isEmpty()) "electing..." else xt_leader.slice(),
                        if (ever_unpaused) "press 'p' in X-Plane to resume" else if (bridge_ready_sent) "waiting for X-Plane unpause..." else "waiting for clusters...",
                    },
                );
                hud_dirty = true;
            }
            if (hud_dirty or (t -| last_hud_push_ms) >= 100) {
                last_hud_push_ms = t;
                hud_dirty = false;
                publishHudSnapshot(&hud, .{
                    .now_ms = t,
                    .rf_up = rf_up,
                    .rf_queued = pending_rf_cmd != null,
                    .sim = sim,
                    .last_control = last_control,
                    .active_dir = active_maneuver_dir,
                    .ft_leader = ft_leader.slice(),
                    .ft_followers = ft_follower_mask,
                    .ft_live = nodeLiveMask(ft_node_live_ms, t),
                    .ft_leader_lost_ms = ft_leader_lost_ms,
                    .ft_leader_elected_ms = ft_leader_elected_ms,
                    .ft_seq = ft_seq,
                    .ft_missions = ft_missions,
                    .ft_notes = &ft_node_notes,
                    .xt_leader = xt_leader.slice(),
                    .xt_followers = xt_follower_mask,
                    .xt_live = nodeLiveMask(xt_node_live_ms, t),
                    .xt_leader_lost_ms = xt_leader_lost_ms,
                    .xt_leader_elected_ms = xt_leader_elected_ms,
                    .xt_election_grace_ms = if (cfg.pi_115200) HUD_ELECTION_GRACE_PI_115200_MS else HUD_ELECTION_GRACE_MS,
                    .xt_seq = last_control_seq,
                    .xt_lat_us = last_control_lat_us,
                    .xt_imu = last_control_samples,
                    .xt_out = actuator_voters,
                    .xt_notes = &xt_node_notes,
                    .toast = &hud_toast,
                });
            }
            continue;
        }
        ever_unpaused = true;

        if (rf_up) {
            if (pending_rf_cmd) |cmd| {
                pending_rf_cmd = null;
                active_maneuver_dir = cmd.param_deg;
                logCallout(
                    ">>> [RF->XT] RETRY m={d} {s}{s}",
                    .{ cmd.mission_seq, modeName(cmd.mode), dirSuffix(cmd.mode, cmd.param_deg) },
                );
                broadcastRfCommand(dir_udp, cfg.xt_addrs, cmd, if (rf_drop_node.isEmpty()) null else rf_drop_node.slice());
            }
        }

        // 6. Periodic 1.5s black-box downlink: Xt -> Radio -> Ft SQLite.
        if (rf_up and control_fresh and (t -| last_ft_black_box_ms) >= 1500 and !ft_leader.isEmpty()) {
            if (last_control) |out| {
                if (nodeIndex(ft_leader.slice())) |ft_idx| {
                    last_ft_black_box_ms = t;
                    sendFtRecordBlackBox(
                        ft_udp,
                        cfg.ft_addrs[ft_idx],
                        if (xt_run.isEmpty()) "-" else xt_run.slice(),
                        last_control_seq,
                        modeName(out.mode),
                        sim,
                        last_control_samples,
                    );
                }
            }
        }

        if (ft_maneuver_inflight_ms) |at| {
            if ((t -| at) >= FT_MANEUVER_INFLIGHT_TIMEOUT_MS) {
                ft_maneuver_inflight_ms = null;
                pending_show_advance = false;
            }
        }

        if (pending_crash_orbit_reset) {
            show_idle_since_ms = null;
            if (!ft_leader.isEmpty() and ft_maneuver_inflight_ms == null) {
                if (nodeIndex(ft_leader.slice())) |ft_idx| {
                    pending_show_advance = false;
                    ft_maneuver_inflight_ms = t;
                    sendFtIssueManeuver(ft_udp, cfg.ft_addrs[ft_idx], MODE_ORBIT, 15.0, last_ft_mission_seq + 1);
                }
            }
        }

        // 7. Airshow maneuver scheduler: commits via Ft GCS -> RF multi-drop -> Xt.
        // If ORBIT/IDLE ever finds itself above 12,000 ft (up to hard_ceil 24,000 ft),
        // dispatch a standalone NOSE DIVE after a short 2.5s beat instead of idling.
        const need_dive = sim.alt_ft > 12000.0 and sim.alt_ft <= 24000.0;
        if (control_fresh and !pending_crash_orbit_reset and pending_rf_cmd == null and !ft_leader.isEmpty() and (insideStartBox(sim.alt_ft) or need_dive)) {
            if (last_control) |out| {
                if (out.phase == PHASE_IDLE) {
                    const idle_start = show_idle_since_ms orelse blk: {
                        show_idle_since_ms = t;
                        break :blk t;
                    };
                    const idle_wait_ms: u64 = if (need_dive) 2500 else 6000;
                    if ((t -| idle_start) >= idle_wait_ms and ft_maneuver_inflight_ms == null) {
                        if (nodeIndex(ft_leader.slice())) |ft_idx| {
                            const nav = sfBayNav(sim);
                            const rim_override = !need_dive and (if (nav) |n| n.rim_turn_needed else false);
                            const slot = show_idx % SHOW_SEQUENCE.len;
                            const cycle = show_idx / SHOW_SEQUENCE.len;
                            const alt_dir: f32 = if ((cycle + slot) % 2 == 0) 1.0 else -1.0;
                            const is_show_stunt = !need_dive and !rim_override;
                            const next_mode: u32 = if (need_dive) MODE_DIVE else if (rim_override) MODE_HIGH_G_TURN else SHOW_SEQUENCE[slot];
                            const dir: f32 = if (next_mode == MODE_HIGH_G_TURN) blk: {
                                if (nav) |n| {
                                    if (n.dist_nm >= 3.5 or rim_override) break :blk n.home_dir;
                                }
                                break :blk alt_dir;
                            } else alt_dir;

                            pending_show_advance = is_show_stunt;
                            ft_maneuver_inflight_ms = t;
                            sendFtIssueManeuver(
                                ft_udp,
                                cfg.ft_addrs[ft_idx],
                                next_mode,
                                dir,
                                last_ft_mission_seq + 1,
                            );
                        }
                    }
                } else {
                    show_idle_since_ms = null;
                }
            }
        } else {
            show_idle_since_ms = null;
        }

        // 8. 24-Fault Chaos Director: fires only when both clusters are healthy & prior fault settled.
        const xt_healthy = control_fresh and !xt_leader.isEmpty() and corrupt_imu_node == null and corrupt_imu_crc_node == null and rf_drop_node.isEmpty() and last_control_samples == 3 and t >= chaos_busy_until_ms;
        const ft_healthy = !ft_leader.isEmpty() and ft_follower_count == 2 and (t -| last_ft_activity_ms) < 5_000;
        if (cfg.chaos and xt_healthy and ft_healthy and rf_up) {
            const scheduled = next_chaos_ms orelse blk: {
                next_chaos_ms = t + 10_000;
                break :blk t + 10_000;
            };
            if (t >= scheduled) {
                const fault = ALL_CHAOS_FAULTS[chaos_step % ALL_CHAOS_FAULTS.len];
                chaos_step += 1;
                next_chaos_ms = t + 14_000;

                const xt_l_opt: ?[]const u8 = if (xt_leader.isEmpty()) null else xt_leader.slice();
                const xt_f = pickFollower(xt_l_opt, chaos_step);
                const xt_f_idx = nodeIndex(xt_f) orelse 0;
                const xt_f_addr = cfg.xt_addrs[xt_f_idx];

                const ft_l_opt: ?[]const u8 = if (ft_leader.isEmpty()) null else ft_leader.slice();

                switch (fault) {
                    .xt_corrupt_imu => {
                        logCallout("[CHAOS] >>> IMU BAD (+90 deg roll spike) on Xt node {s} for 4s (triplex median voter!) <<<", .{xt_f});
                        corrupt_imu_node = xt_f;
                        corrupt_imu_until_ms = t + 4000;
                        xt_node_notes[xt_f_idx].set("imu +90°", t, 4500);
                        const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: IMU Bad (+90° diff) on xt-{s}", .{xt_f}) catch "CHAOS: IMU Bad";
                        hud_toast.show(.warn, ttl_txt, "", t, 5000);
                        hud_dirty = true;
                        if (!cfg.no_xplane) {
                            sendJson(dir_udp, bridge_ctrl_addr, "{{\"type\":\"corrupt_imu\",\"node\":\"{s}\",\"duration_ms\":4000}}", .{xt_f});
                        }
                    },
                    .xt_imu_crc_bad => {
                        logCallout("[CHAOS] >>> IMU CRC BAD on Xt node {s} for 4s (step.c CRC32 rejection) <<<", .{xt_f});
                        corrupt_imu_crc_node = xt_f;
                        corrupt_imu_crc_until_ms = t + 4000;
                        xt_node_notes[xt_f_idx].set("imu crc", t, 4500);
                        const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: IMU CRC Bad on xt-{s}", .{xt_f}) catch "CHAOS: IMU CRC Bad";
                        hud_toast.show(.warn, ttl_txt, "", t, 5000);
                        hud_dirty = true;
                        if (!cfg.no_xplane) {
                            sendJson(dir_udp, bridge_ctrl_addr, "{{\"type\":\"corrupt_imu_crc\",\"node\":\"{s}\",\"duration_ms\":4000}}", .{xt_f});
                        }
                    },
                    .xt_bitflip => {
                        logCallout("[CHAOS] >>> COSMIC RAY BIT-FLIP (SIGUSR1 -> apply WASM RAM) on Xt node {s} <<<", .{xt_f});
                        xt_node_notes[xt_f_idx].set("bit-flip", t, 4500);
                        const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: Cosmic Ray Bit-Flip on xt-{s}", .{xt_f}) catch "CHAOS: Bit-Flip";
                        hud_toast.show(.warn, ttl_txt, "", t, 5000);
                        hud_dirty = true;
                        sendJson(dir_udp, xt_f_addr, "{{\"type\":\"inject_bitflip\"}}", .{});
                        chaos_busy_until_ms = t + 4000;
                    },
                    .xt_worker_damage => {
                        logCallout("[CHAOS] >>> WORKER DAMAGE (SIGUSR1 -> procA reply bit-flip) on Xt node {s} <<<", .{xt_f});
                        xt_node_notes[xt_f_idx].set("procA dmg", t, 4500);
                        const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: Worker Damage (procA) on xt-{s}", .{xt_f}) catch "CHAOS: Worker Damage";
                        hud_toast.show(.warn, ttl_txt, "", t, 5000);
                        hud_dirty = true;
                        sendJson(dir_udp, xt_f_addr, "{{\"type\":\"corrupt_proc\",\"role\":\"procA\"}}", .{});
                        chaos_busy_until_ms = t + 4000;
                    },
                    .xt_worker_crash => {
                        logCallout("[CHAOS] >>> WORKER CRASH (SIGKILL -> procB OS process) on Xt node {s} <<<", .{xt_f});
                        xt_node_notes[xt_f_idx].set("procB crash", t, 4500);
                        const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: Worker Crash (procB) on xt-{s}", .{xt_f}) catch "CHAOS: Worker Crash";
                        hud_toast.show(.warn, ttl_txt, "", t, 5000);
                        hud_dirty = true;
                        sendJson(dir_udp, xt_f_addr, "{{\"type\":\"kill_worker\",\"role\":\"procB\"}}", .{});
                        chaos_busy_until_ms = t + 4000;
                    },
                    .xt_worker_freeze => {
                        logCallout("[CHAOS] >>> WORKER FREEZE (SIGSTOP -> procB 1.5s) on Xt node {s} <<<", .{xt_f});
                        xt_node_notes[xt_f_idx].set("freeze", t, 4500);
                        const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: Worker Freeze (procB) on xt-{s}", .{xt_f}) catch "CHAOS: Worker Freeze";
                        hud_toast.show(.warn, ttl_txt, "", t, 5000);
                        hud_dirty = true;
                        sendJson(dir_udp, xt_f_addr, "{{\"type\":\"freeze_worker\",\"role\":\"procB\",\"duration_ms\":1500}}", .{});
                        chaos_busy_until_ms = t + 5000;
                    },
                    .xt_net_partition => {
                        logCallout("[CHAOS] >>> NET PARTITION (cut_net 4s) on Xt node {s} <<<", .{xt_f});
                        xt_node_notes[xt_f_idx].set("cut-net", t, 4500);
                        const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: Net Partition (4s) on xt-{s}", .{xt_f}) catch "CHAOS: Net Partition";
                        hud_toast.show(.warn, ttl_txt, "", t, 5000);
                        hud_dirty = true;
                        sendJson(dir_udp, xt_f_addr, "{{\"type\":\"cut_net\",\"peer\":\"*\",\"duration_ms\":4000}}", .{});
                        chaos_busy_until_ms = t + 5000;
                    },
                    .xt_packet_loss => {
                        logCallout("[CHAOS] >>> PACKET LOSS (35% for 4.5s) on Xt node {s} <<<", .{xt_f});
                        xt_node_notes[xt_f_idx].set("35% loss", t, 4500);
                        const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: Packet Loss (35%) on xt-{s}", .{xt_f}) catch "CHAOS: Packet Loss";
                        hud_toast.show(.warn, ttl_txt, "", t, 5000);
                        hud_dirty = true;
                        sendJson(dir_udp, xt_f_addr, "{{\"type\":\"drop_rate\",\"pct\":35,\"duration_ms\":4500}}", .{});
                        chaos_busy_until_ms = t + 5000;
                    },
                    .xt_actuator_crc_bad => {
                        logCallout("[CHAOS] >>> ACTUATOR CRC BAD on Xt node {s} for 4s (bridge drops bad CRC32) <<<", .{xt_f});
                        xt_node_notes[xt_f_idx].set("out crc", t, 4500);
                        const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: Actuator CRC Bad on xt-{s}", .{xt_f}) catch "CHAOS: Actuator CRC Bad";
                        hud_toast.show(.warn, ttl_txt, "", t, 5000);
                        hud_dirty = true;
                        sendJson(dir_udp, xt_f_addr, "{{\"type\":\"corrupt_out_crc\",\"duration_ms\":4000}}", .{});
                        chaos_busy_until_ms = t + 4500;
                    },
                    .xt_actuator_disagree => {
                        logCallout("[CHAOS] >>> ACTUATOR DISAGREE (rogue roll=-1.0 valid CRC32) on Xt node {s} for 4s <<<", .{xt_f});
                        xt_node_notes[xt_f_idx].set("out rogue", t, 4500);
                        const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: Actuator Disagree on xt-{s}", .{xt_f}) catch "CHAOS: Actuator Disagree";
                        hud_toast.show(.warn, ttl_txt, "", t, 5000);
                        hud_dirty = true;
                        sendJson(dir_udp, xt_f_addr, "{{\"type\":\"rogue_out\",\"duration_ms\":4000}}", .{});
                        chaos_busy_until_ms = t + 4500;
                    },
                    .xt_leader_rf_fail => {
                        const xt_l = xt_leader.slice();
                        if (nodeIndex(xt_l)) |xt_l_idx| {
                            logCallout("[CHAOS] >>> LEADER-ONLY RF FAILURE on Xt leader xt-{s} (10s — followers relay via gate.sample!) <<<", .{xt_l});
                            rf_drop_node.set(xt_l);
                            rf_drop_until_ms = t + 10_000;
                            xt_node_notes[xt_l_idx].set("rf down", t, 10_000);
                            const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: Leader-Only RF Failure on xt-{s}", .{xt_l}) catch "CHAOS: Leader RF Failure";
                            hud_toast.show(.warn, ttl_txt, "", t, 6000);
                            hud_dirty = true;
                        }
                    },
                    .rf_crc_bad => {
                        const spoof_seq: u64 = @intCast(@max(ft_missions, 0) + 100);
                        logCallout("[CHAOS] >>> RF CRC BAD (corrupted uplink command m={d} — step.c rejects) <<<", .{spoof_seq});
                        hud_toast.show(.warn, "CHAOS: RF CRC Bad (corrupt uplink)", "", t, 5000);
                        hud_dirty = true;
                        broadcastBadCrcRfCommand(dir_udp, cfg.xt_addrs, spoof_seq);
                    },
                    .xt_power_off_follower => {
                        logCallout("[CHAOS] >>> POWER-OFF Xt FOLLOWER node {s} (3s via super-node) <<<", .{xt_f});
                        xt_node_notes[xt_f_idx].set("power-off", t, 4200);
                        xt_node_live_ms[xt_f_idx] = 0;
                        const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: Power-Off Xt Follower xt-{s}", .{xt_f}) catch "CHAOS: Power-Off Follower";
                        hud_toast.show(.warn, ttl_txt, "", t, 5000);
                        hud_dirty = true;
                        sendJson(dir_udp, xt_f_addr, "{{\"type\":\"kill_node\",\"restart_ms\":3000}}", .{});
                        chaos_busy_until_ms = t + 5000;
                    },
                    .xt_power_off_leader => {
                        const xt_l = xt_leader.slice();
                        if (nodeIndex(xt_l)) |xt_l_idx| {
                            logCallout("[CHAOS] >>> POWER-OFF Xt LEADER node {s} (3s mid-flight failover) <<<", .{xt_l});
                            xt_node_notes[xt_l_idx].set("power-off", t, 4200);
                            xt_node_live_ms[xt_l_idx] = 0;
                            const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: Power-Off Xt Leader xt-{s}", .{xt_l}) catch "CHAOS: Power-Off Leader";
                            hud_toast.show(.warn, ttl_txt, "", t, 5000);
                            hud_dirty = true;
                            sendJson(dir_udp, cfg.xt_addrs[xt_l_idx], "{{\"type\":\"kill_node\",\"restart_ms\":3000}}", .{});
                            clearClusterLeader(&xt_leader, &xt_followers, &xt_follower_mask, &xt_leader_lost_ms, &xt_cleared_leader, t);
                            last_xt_leader_activity_ms = 0;
                            xt_leader_from_control = false;
                            chaos_busy_until_ms = t + 5000;
                        }
                    },
                    .ft_worker_damage => {
                        const ft_f = pickFollower(ft_l_opt, ft_chaos_turn);
                        ft_chaos_turn += 1;
                        if (nodeIndex(ft_f)) |ft_f_idx| {
                            logCallout("[CHAOS] >>> WORKER DAMAGE (SIGUSR1 -> procA reply bit-flip) on Ft node {s} <<<", .{ft_f});
                            ft_node_notes[ft_f_idx].set("procA dmg", t, 4500);
                            const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: Worker Damage (procA) on ft-{s}", .{ft_f}) catch "CHAOS: Ft Worker Damage";
                            hud_toast.show(.warn, ttl_txt, "", t, 5000);
                            hud_dirty = true;
                            sendJson(ft_udp, cfg.ft_addrs[ft_f_idx], "{{\"type\":\"corrupt_proc\",\"role\":\"procA\"}}", .{});
                            chaos_busy_until_ms = t + 5000;
                        }
                    },
                    .ft_worker_crash => {
                        const ft_f = pickFollower(ft_l_opt, ft_chaos_turn);
                        ft_chaos_turn += 1;
                        if (nodeIndex(ft_f)) |ft_f_idx| {
                            logCallout("[CHAOS] >>> WORKER CRASH (SIGKILL -> procB OS process) on Ft node {s} <<<", .{ft_f});
                            ft_node_notes[ft_f_idx].set("procB crash", t, 4500);
                            const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: Worker Crash (procB) on ft-{s}", .{ft_f}) catch "CHAOS: Ft Worker Crash";
                            hud_toast.show(.warn, ttl_txt, "", t, 5000);
                            hud_dirty = true;
                            sendJson(ft_udp, cfg.ft_addrs[ft_f_idx], "{{\"type\":\"kill_worker\",\"role\":\"procB\"}}", .{});
                            chaos_busy_until_ms = t + 5000;
                        }
                    },
                    .ft_worker_freeze => {
                        const ft_f = pickFollower(ft_l_opt, ft_chaos_turn);
                        ft_chaos_turn += 1;
                        if (nodeIndex(ft_f)) |ft_f_idx| {
                            logCallout("[CHAOS] >>> WORKER FREEZE (SIGSTOP -> procB 1.8s) on Ft node {s} <<<", .{ft_f});
                            ft_node_notes[ft_f_idx].set("freeze", t, 4500);
                            const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: Worker Freeze (procB) on ft-{s}", .{ft_f}) catch "CHAOS: Ft Worker Freeze";
                            hud_toast.show(.warn, ttl_txt, "", t, 5000);
                            hud_dirty = true;
                            sendJson(ft_udp, cfg.ft_addrs[ft_f_idx], "{{\"type\":\"freeze_worker\",\"role\":\"procB\",\"duration_ms\":1800}}", .{});
                            chaos_busy_until_ms = t + 6000;
                        }
                    },
                    .ft_net_partition => {
                        const ft_f = pickFollower(ft_l_opt, ft_chaos_turn);
                        ft_chaos_turn += 1;
                        if (nodeIndex(ft_f)) |ft_f_idx| {
                            logCallout("[CHAOS] >>> NET PARTITION (cut_net 4s) on Ft node {s} <<<", .{ft_f});
                            ft_node_notes[ft_f_idx].set("cut-net", t, 4500);
                            const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: Net Partition (4s) on ft-{s}", .{ft_f}) catch "CHAOS: Ft Net Partition";
                            hud_toast.show(.warn, ttl_txt, "", t, 5000);
                            hud_dirty = true;
                            sendJson(ft_udp, cfg.ft_addrs[ft_f_idx], "{{\"type\":\"cut_net\",\"peer\":\"*\",\"duration_ms\":4000}}", .{});
                            chaos_busy_until_ms = t + 5500;
                        }
                    },
                    .ft_packet_loss => {
                        const ft_f = pickFollower(ft_l_opt, ft_chaos_turn);
                        ft_chaos_turn += 1;
                        if (nodeIndex(ft_f)) |ft_f_idx| {
                            logCallout("[CHAOS] >>> PACKET LOSS (35% for 4.5s) on Ft node {s} <<<", .{ft_f});
                            ft_node_notes[ft_f_idx].set("35% loss", t, 4500);
                            const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: Packet Loss (35%) on ft-{s}", .{ft_f}) catch "CHAOS: Ft Packet Loss";
                            hud_toast.show(.warn, ttl_txt, "", t, 5000);
                            hud_dirty = true;
                            sendJson(ft_udp, cfg.ft_addrs[ft_f_idx], "{{\"type\":\"drop_rate\",\"pct\":35,\"duration_ms\":4500}}", .{});
                            chaos_busy_until_ms = t + 5500;
                        }
                    },
                    .ft_power_off_follower => {
                        const ft_f = pickFollower(ft_l_opt, ft_chaos_turn);
                        ft_chaos_turn += 1;
                        if (nodeIndex(ft_f)) |ft_f_idx| {
                            logCallout("[CHAOS] >>> POWER-OFF Ft FOLLOWER node {s} (SQLite 2/3, 4s restart) <<<", .{ft_f});
                            ft_node_notes[ft_f_idx].set("power-off", t, 4500);
                            ft_node_live_ms[ft_f_idx] = 0;
                            const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: Power-Off Ft Follower ft-{s}", .{ft_f}) catch "CHAOS: Power-Off Ft";
                            hud_toast.show(.warn, ttl_txt, "", t, 5000);
                            hud_dirty = true;
                            sendJson(ft_udp, cfg.ft_addrs[ft_f_idx], "{{\"type\":\"kill_node\",\"restart_ms\":4000}}", .{});
                            chaos_busy_until_ms = t + 6000;
                            if (nodeIndex(ft_leader.slice())) |ft_l_idx| {
                                sendFtRecordFault(ft_udp, cfg.ft_addrs[ft_l_idx], "ft", ft_f, "node_power_off", "GCS follower power-off 4s");
                            }
                        }
                    },
                    .ft_power_off_leader => {
                        const ft_l = ft_leader.slice();
                        if (nodeIndex(ft_l)) |ft_l_idx| {
                            logCallout("[CHAOS] >>> POWER-OFF Ft LEADER node {s} (SQLite failover, 4s restart) <<<", .{ft_l});
                            ft_node_notes[ft_l_idx].set("power-off", t, 4500);
                            ft_node_live_ms[ft_l_idx] = 0;
                            const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: Power-Off Ft Leader ft-{s}", .{ft_l}) catch "CHAOS: Power-Off Ft Leader";
                            hud_toast.show(.warn, ttl_txt, "", t, 5000);
                            hud_dirty = true;
                            sendJson(ft_udp, cfg.ft_addrs[ft_l_idx], "{{\"type\":\"kill_node\",\"restart_ms\":4000}}", .{});
                            clearClusterLeader(&ft_leader, &ft_followers, &ft_follower_mask, &ft_leader_lost_ms, &ft_cleared_leader, t);
                            ft_follower_count = 0;
                            chaos_busy_until_ms = t + 6500;
                        }
                    },
                    .ft_sqlite_gone => {
                        const ft_f = pickFollower(ft_l_opt, ft_chaos_turn);
                        ft_chaos_turn += 1;
                        if (nodeIndex(ft_f)) |ft_f_idx| {
                            logCallout("[CHAOS] >>> SQLITE DISK GONE on Ft node {s} (wiping DB files, online peer rebuild) <<<", .{ft_f});
                            ft_node_notes[ft_f_idx].set("disk gone", t, 6000);
                            ft_node_live_ms[ft_f_idx] = 0;
                            const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: SQLite Disk Gone on ft-{s}", .{ft_f}) catch "CHAOS: SQLite Disk Gone";
                            hud_toast.show(.warn, ttl_txt, "", t, 5500);
                            hud_dirty = true;
                            sendJson(ft_udp, cfg.ft_addrs[ft_f_idx], "{{\"type\":\"wipe_sqlite\",\"restart_ms\":3000}}", .{});
                            chaos_busy_until_ms = t + 7500;
                            if (nodeIndex(ft_leader.slice())) |ft_l_idx| {
                                sendFtRecordFault(ft_udp, cfg.ft_addrs[ft_l_idx], "ft", ft_f, "sqlite_disk_gone", "DB files wiped, peer rebuild");
                            }
                        }
                    },
                    .ft_sqlite_damage => {
                        const ft_f = pickFollower(ft_l_opt, ft_chaos_turn);
                        ft_chaos_turn += 1;
                        if (nodeIndex(ft_f)) |ft_f_idx| {
                            logCallout("[CHAOS] >>> SQLITE DISK DAMAGE on Ft node {s} (corrupting DB2, online repair) <<<", .{ft_f});
                            ft_node_notes[ft_f_idx].set("disk dmg", t, 6000);
                            ft_node_live_ms[ft_f_idx] = 0;
                            const ttl_txt = std.fmt.bufPrint(&toast_buf, "CHAOS: SQLite Disk Damage on ft-{s}", .{ft_f}) catch "CHAOS: SQLite Disk Damage";
                            hud_toast.show(.warn, ttl_txt, "", t, 5500);
                            hud_dirty = true;
                            sendJson(ft_udp, cfg.ft_addrs[ft_f_idx], "{{\"type\":\"damage_sqlite\",\"restart_ms\":3000}}", .{});
                            chaos_busy_until_ms = t + 7500;
                            if (nodeIndex(ft_leader.slice())) |ft_l_idx| {
                                sendFtRecordFault(ft_udp, cfg.ft_addrs[ft_l_idx], "ft", ft_f, "sqlite_disk_damage", "DB2 corrupted, online repair");
                            }
                        }
                    },
                    .rf_blackout => {
                        logCallout("[CHAOS] >>> SIMULATING RF BLACKOUT (6s) — aircraft flies autonomously on MonsterXt! <<<", .{});
                        rf_up = false;
                        rf_restore_ms = t + 6000;
                        hud_toast.show(.warn, "CHAOS: RF Link Blackout (6s)", "", t, 6000);
                        hud_dirty = true;
                        if (nodeIndex(ft_leader.slice())) |ft_l_idx| {
                            sendFtRecordFault(ft_udp, cfg.ft_addrs[ft_l_idx], "radio", "rf", "rf_blackout", "6s blackout");
                        }
                    },
                }
            }
        }

        // 9. Compact 1-line console status every 500ms.
        if ((t -| last_print_ms) >= 500) {
            last_print_ms = t;
            const rf_tag: []const u8 = if (rf_up) "UP" else "DOWN";
            if (last_control) |out| {
                logLine(
                    "FT[L={s} :{d} m={d}] RF={s} | XT[L={s} :{d} {d:.2}ms imu={d}/3 out={d}/3] | {s}/{s} | alt={d:.0}ft ias={d:.0}kt roll={d:.1} pitch={d:.1} | stick({d:.2},{d:.2}) thr={d:.2}",
                    .{
                        if (ft_leader.isEmpty()) "?" else ft_leader.slice(),
                        ft_seq,
                        ft_missions,
                        rf_tag,
                        if (xt_leader.isEmpty()) last_control_from.slice() else xt_leader.slice(),
                        last_control_seq,
                        @as(f64, @floatFromInt(last_control_lat_us)) / 1000.0,
                        last_control_samples,
                        actuator_voters,
                        modeName(out.mode),
                        phaseName(out.phase),
                        sim.alt_ft,
                        sim.ias_kt,
                        sim.roll_deg,
                        sim.pitch_deg,
                        out.roll,
                        out.pitch,
                        out.throttle,
                    },
                );
            } else {
                logLine(
                    "FT[L={s}] RF={s} | XT[electing...] | alt={d:.0}ft ias={d:.0}kt | applied={d}",
                    .{
                        if (ft_leader.isEmpty()) "?" else ft_leader.slice(),
                        rf_tag,
                        sim.alt_ft,
                        sim.ias_kt,
                        controls_applied,
                    },
                );
            }
            hud_dirty = true;
        }

        // 10. Push live HUD state snapshot over SSE (~10 Hz or immediately on discrete events).
        if (hud_dirty or (t -| last_hud_push_ms) >= 100) {
            last_hud_push_ms = t;
            hud_dirty = false;
            publishHudSnapshot(&hud, .{
                .now_ms = t,
                .rf_up = rf_up,
                .rf_queued = pending_rf_cmd != null,
                .sim = sim,
                .last_control = last_control,
                .active_dir = active_maneuver_dir,
                .ft_leader = ft_leader.slice(),
                .ft_followers = ft_follower_mask,
                .ft_live = nodeLiveMask(ft_node_live_ms, t),
                .ft_leader_lost_ms = ft_leader_lost_ms,
                .ft_leader_elected_ms = ft_leader_elected_ms,
                .ft_seq = ft_seq,
                .ft_missions = ft_missions,
                .ft_notes = &ft_node_notes,
                .xt_leader = xt_leader.slice(),
                .xt_followers = xt_follower_mask,
                .xt_live = nodeLiveMask(xt_node_live_ms, t),
                .xt_leader_lost_ms = xt_leader_lost_ms,
                .xt_leader_elected_ms = xt_leader_elected_ms,
                .xt_election_grace_ms = if (cfg.pi_115200) HUD_ELECTION_GRACE_PI_115200_MS else HUD_ELECTION_GRACE_MS,
                .xt_seq = last_control_seq,
                .xt_lat_us = last_control_lat_us,
                .xt_imu = last_control_samples,
                .xt_out = actuator_voters,
                .xt_notes = &xt_node_notes,
                .toast = &hud_toast,
            });
        }
    }

    logLine("[demo] Shutting down super-nodes and flight-bridge (controls applied: {d})...", .{controls_applied});
    if (error_log_write_failed and fatal_exit_err == null) {
        fatal_exit_err = error.ErrorLogWriteFailed;
    }
    if (fatal_exit_err) |err| return err;
}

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

    const prev_err_fd = error_log_fd;
    const prev_log_fd = log_file_tracked_fd;
    defer {
        error_log_fd = prev_err_fd;
        log_file_tracked_fd = prev_log_fd;
    }
    error_log_fd = null;
    log_file_tracked_fd = fd;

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

    // 5. Custom Pi-115200 grace stays electing past HUD_ELECTION_GRACE_MS and expires at HUD_ELECTION_GRACE_PI_115200_MS.
    notes = @splat(.{});
    w = .fixed(&buf);
    try writeClusterNodesJsonWithGrace(&w, "", .{ false, false, false }, .{ true, true, true }, &notes, 5_000, 0, HUD_ELECTION_GRACE_PI_115200_MS, 5_000 + HUD_ELECTION_GRACE_MS + 500);
    parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, w.buffered(), .{});
    for (parsed.value.array.items) |item| {
        try std.testing.expectEqualStrings("electing", item.object.get("role").?.string);
    }
    parsed.deinit();

    w = .fixed(&buf);
    try writeClusterNodesJsonWithGrace(&w, "", .{ false, false, false }, .{ true, true, true }, &notes, 5_000, 0, HUD_ELECTION_GRACE_PI_115200_MS, 5_000 + HUD_ELECTION_GRACE_PI_115200_MS);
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
