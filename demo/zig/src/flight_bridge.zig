const std = @import("std");
const posix = std.posix;
const sys = @import("sys.zig");
const xplane = @import("xplane.zig");

const AIRCRAFT_C172: u32 = 0;
const AIRCRAFT_F14: u32 = 1;

const MODE_ORBIT: u32 = 0;
const MODE_LEVEL_HOLD: u32 = 1;
const MODE_AILERON_ROLL: u32 = 2;
const MODE_BARREL_ROLL: u32 = 3;
const MODE_LOOP: u32 = 4;

const PHASE_IDLE: u32 = 0;

const NODE_IDS = [_][]const u8{ "1", "2", "3" };
const SHOW_SEQUENCE = [_]u32{ MODE_AILERON_ROLL, MODE_BARREL_ROLL, MODE_LOOP };

const BRIDGE_XT_PORT: u16 = 49100;
const BRIDGE_FT_PORT: u16 = 49200;

fn modeName(mode: u32) []const u8 {
    return switch (mode) {
        MODE_ORBIT => "ORBIT",
        MODE_LEVEL_HOLD => "LEVEL",
        MODE_AILERON_ROLL => "ROLL",
        MODE_BARREL_ROLL => "BARREL",
        MODE_LOOP => "LOOP",
        else => "UNKNOWN",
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

fn insideStartBox(aircraft: u32, alt_ft: f32) bool {
    if (aircraft == AIRCRAFT_F14) {
        return alt_ft >= 7000.0 and alt_ft <= 12000.0;
    }
    return alt_ft >= 2800.0 and alt_ft <= 5000.0;
}

fn nodeIndex(id: []const u8) usize {
    if (std.mem.eql(u8, id, "1")) return 0;
    if (std.mem.eql(u8, id, "2")) return 1;
    return 2;
}

fn pickFollower(leader: ?[]const u8) []const u8 {
    for (NODE_IDS) |id| {
        if (leader) |l| {
            if (std.mem.eql(u8, l, id)) continue;
        }
        return id;
    }
    return "2";
}

const Config = struct {
    xplane_addr: sys.SockAddrV4 = xplane.DEFAULT_ADDR,
    hz: i32 = 30,
    seconds: u64 = 0,
    aircraft: u32 = AIRCRAFT_F14,
    mode: u32 = MODE_ORBIT,
    show: bool = true,
    target_alt_ft: f32 = 0.0,
    ias_kt: ?f32 = null,
    bank_deg: ?f32 = null,
    hdg_deg: f32 = 0.0,
    chaos: bool = false,
    use_gcs: bool = true,
    laptop_timeouts: bool = true,
    no_xplane: bool = false,
    wasm_path: ?[]const u8 = null,
    rust_bin_dir: ?[]const u8 = null,
    super_node_bin: ?[]const u8 = null,
    external_xt: bool = false,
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
};

const PendingRfCmd = struct {
    aircraft: u32,
    mode: u32,
    mission_seq: u64,
    target_alt_ft: f32,
    target_ias_kt: f32,
    param_deg: f32,
};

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

fn spawnSuperNode(
    alloc: std.mem.Allocator,
    io: std.Io,
    super_bin: []const u8,
    kind: []const u8,
    id: []const u8,
    child_bin: []const u8,
    extra_flag: []const u8,
    extra_val: []const u8,
    local_port: u16,
    bridge_bind_port: u16,
    bridge_target_port: u16,
    tcp_base_port: u16,
    laptop_timeouts: bool,
) !sys.pid_t {
    const idx = nodeIndex(id);

    var local_port_s: [16]u8 = undefined;
    var bridge_bind_s: [32]u8 = undefined;
    var bridge_addr_s: [32]u8 = undefined;
    var listen_tcp_s: [32]u8 = undefined;
    var peer_s: [2][48]u8 = undefined;

    const lp = try std.fmt.bufPrint(&local_port_s, "{d}", .{local_port});
    const bb = try std.fmt.bufPrint(&bridge_bind_s, "127.0.0.1:{d}", .{bridge_bind_port});
    const ba = try std.fmt.bufPrint(&bridge_addr_s, "127.0.0.1:{d}", .{bridge_target_port});
    const lt = try std.fmt.bufPrint(&listen_tcp_s, "127.0.0.1:{d}", .{tcp_base_port + idx});

    var argv: std.ArrayList([]const u8) = .empty;
    defer argv.deinit(alloc);

    try argv.appendSlice(alloc, &.{
        super_bin,
        "--kind",        kind,
        "--id",          id,
        "--child-bin",   child_bin,
        extra_flag,      extra_val,
        "--local-port",  lp,
        "--bridge-bind", bb,
        "--bridge-addr", ba,
        "--listen-tcp",  lt,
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

    if (laptop_timeouts) {
        try argv.append(alloc, "--laptop-timeouts");
    }

    const child = try std.process.spawn(io, .{
        .argv = argv.items,
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    });
    return child.id orelse return error.SpawnNoPid;
}

fn sendJson(fd: sys.fd_t, dest: sys.SockAddrV4, comptime fmt_str: []const u8, args: anytype) void {
    var buf: [2048]u8 = undefined;
    const msg = std.fmt.bufPrint(&buf, fmt_str, args) catch return;
    sys.udpSendTo(fd, msg, dest);
}

fn sendImu(fd: sys.fd_t, dest: sys.SockAddrV4, tick: u64, dt_s: f32, st: xplane.FlightState, corrupt: bool) void {
    const roll = if (corrupt) 90.0 else st.roll_deg;
    const roll_rate = if (corrupt) 120.0 else st.roll_rate_dps;
    sendJson(
        fd,
        dest,
        "{{\"type\":\"imu\",\"tick\":{d},\"dt_s\":{d:.4},\"sample\":{{\"roll_deg\":{d:.4},\"pitch_deg\":{d:.4},\"heading_deg\":{d:.4},\"roll_rate_dps\":{d:.4},\"pitch_rate_dps\":{d:.4},\"yaw_rate_dps\":{d:.4},\"ias_kt\":{d:.4},\"alt_ft\":{d:.4},\"vsi_fpm\":{d:.4}}}}}",
        .{ tick, dt_s, roll, st.pitch_deg, st.heading_deg, roll_rate, st.pitch_rate_dps, st.yaw_rate_dps, st.ias_kt, st.altFt(), st.vsi_fpm },
    );
}

fn broadcastRfCommand(fd: sys.fd_t, addrs: [3]sys.SockAddrV4, cmd: PendingRfCmd) void {
    for (addrs) |dest| {
        sendJson(
            fd,
            dest,
            "{{\"type\":\"command\",\"aircraft\":{d},\"mode\":{d},\"mission_seq\":{d},\"target_alt_ft\":{d:.2},\"target_ias_kt\":{d:.2},\"param_deg\":{d:.2}}}",
            .{ cmd.aircraft, cmd.mode, cmd.mission_seq, cmd.target_alt_ft, cmd.target_ias_kt, cmd.param_deg },
        );
    }
}

fn sendFtIssueManeuver(fd: sys.fd_t, dest: sys.SockAddrV4, aircraft: u32, mode: u32, param_deg: f32) void {
    sendJson(
        fd,
        dest,
        "{{\"type\":\"issue_maneuver\",\"aircraft\":{d},\"mode\":{d},\"target_alt_ft\":0.0,\"target_ias_kt\":0.0,\"param_deg\":{d:.2}}}",
        .{ aircraft, mode, param_deg },
    );
}

fn sendFtRecordTelemetry(
    fd: sys.fd_t,
    dest: sys.SockAddrV4,
    xt_run: []const u8,
    xt_seq: i64,
    mode: []const u8,
    st: xplane.FlightState,
    imu_count: u32,
) void {
    sendJson(
        fd,
        dest,
        "{{\"type\":\"record_telemetry\",\"xt_run\":\"{s}\",\"xt_seq\":{d},\"mode\":\"{s}\",\"alt_ft\":{d:.1},\"ias_kt\":{d:.1},\"roll_deg\":{d:.1},\"pitch_deg\":{d:.1},\"imu_count\":{d}}}",
        .{ xt_run, xt_seq, mode, st.altFt(), st.ias_kt, st.roll_deg, st.pitch_deg, imu_count },
    );
}

fn sendFtRecordFault(fd: sys.fd_t, dest: sys.SockAddrV4, cluster: []const u8, node: []const u8, kind: []const u8, detail: []const u8) void {
    sendJson(
        fd,
        dest,
        "{{\"type\":\"record_fault\",\"cluster\":\"{s}\",\"node\":\"{s}\",\"kind\":\"{s}\",\"detail\":\"{s}\"}}",
        .{ cluster, node, kind, detail },
    );
}

fn parseExternalXt(spec: []const u8, out: *[3]sys.SockAddrV4) !void {
    var it = std.mem.splitScalar(u8, spec, ',');
    while (it.next()) |entry| {
        const eq = std.mem.indexOfScalar(u8, entry, '=') orelse return error.InvalidExternalXt;
        const id = entry[0..eq];
        const addr = try sys.SockAddrV4.parse(entry[eq + 1 ..]);
        out[nodeIndex(id)] = addr;
    }
}

fn usage() noreturn {
    std.debug.print(
        \\Usage: flight-bridge [options]
        \\  --addr HOST:PORT        X-Plane UDP address (default 127.0.0.1:49000)
        \\  --hz N                  RREF telemetry frequency in Hz (default 30)
        \\  --seconds N             Duration in seconds (default 0 = Ctrl+C)
        \\  --aircraft c172|f14     Aircraft profile (default f14)
        \\  --mode orbit|level|roll|barrel|loop|show  (default show)
        \\  --alt FT                Target altitude in feet (default 0 = box center)
        \\  --ias KT                Target IAS in knots (default 100 c172, 350 f14)
        \\  --bank DEG              Orbit bank angle (default 20 c172, 25 f14)
        \\  --hdg DEG               Target heading for --mode level
        \\  --chaos                 Enable automated 9-fault Chaos Director
        \\  --no-gcs                Run MonsterXt only (no MonsterFt Ground Control)
        \\  --strict-timeouts       Use tight Pi timeouts instead of laptop timeouts
        \\  --wasm PATH             Path to step.wasm
        \\  --rust-bin-dir PATH     Directory containing xt-node and ft-node binaries
        \\  --super-node-bin PATH   Path to super-node binary (default sibling)
        \\  --external-xt SPEC      Remote Pi super-nodes (1=IP:PORT,2=IP:PORT,3=IP:PORT)
        \\  --no-xplane             Headless synthetic IMU mode for cluster smoke tests
        \\
    , .{});
    std.process.exit(2);
}

pub fn main(init: std.process.Init) !void {
    sys.installStopSignals();
    const alloc = init.gpa;
    const arena = init.arena.allocator();
    const io = init.io;
    const args = try init.minimal.args.toSlice(arena);

    var cfg: Config = .{};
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
            cfg.xplane_addr = try sys.SockAddrV4.parse(next(args, &i));
        } else if (std.mem.eql(u8, a, "--hz")) {
            cfg.hz = try std.fmt.parseInt(i32, next(args, &i), 10);
        } else if (std.mem.eql(u8, a, "--seconds")) {
            cfg.seconds = try std.fmt.parseInt(u64, next(args, &i), 10);
        } else if (std.mem.eql(u8, a, "--aircraft")) {
            const v = next(args, &i);
            if (std.mem.eql(u8, v, "c172")) cfg.aircraft = AIRCRAFT_C172 else if (std.mem.eql(u8, v, "f14")) cfg.aircraft = AIRCRAFT_F14 else usage();
        } else if (std.mem.eql(u8, a, "--mode")) {
            const v = next(args, &i);
            cfg.show = false;
            if (std.mem.eql(u8, v, "orbit")) cfg.mode = MODE_ORBIT else if (std.mem.eql(u8, v, "level")) cfg.mode = MODE_LEVEL_HOLD else if (std.mem.eql(u8, v, "roll")) cfg.mode = MODE_AILERON_ROLL else if (std.mem.eql(u8, v, "barrel")) cfg.mode = MODE_BARREL_ROLL else if (std.mem.eql(u8, v, "loop")) cfg.mode = MODE_LOOP else if (std.mem.eql(u8, v, "show")) {
                cfg.mode = MODE_ORBIT;
                cfg.show = true;
            } else usage();
        } else if (std.mem.eql(u8, a, "--alt")) {
            cfg.target_alt_ft = try std.fmt.parseFloat(f32, next(args, &i));
        } else if (std.mem.eql(u8, a, "--ias")) {
            cfg.ias_kt = try std.fmt.parseFloat(f32, next(args, &i));
        } else if (std.mem.eql(u8, a, "--bank")) {
            cfg.bank_deg = try std.fmt.parseFloat(f32, next(args, &i));
        } else if (std.mem.eql(u8, a, "--hdg")) {
            cfg.hdg_deg = try std.fmt.parseFloat(f32, next(args, &i));
        } else if (std.mem.eql(u8, a, "--chaos")) {
            cfg.chaos = true;
        } else if (std.mem.eql(u8, a, "--no-gcs")) {
            cfg.use_gcs = false;
        } else if (std.mem.eql(u8, a, "--strict-timeouts")) {
            cfg.laptop_timeouts = false;
        } else if (std.mem.eql(u8, a, "--no-xplane")) {
            cfg.no_xplane = true;
        } else if (std.mem.eql(u8, a, "--wasm")) {
            cfg.wasm_path = next(args, &i);
        } else if (std.mem.eql(u8, a, "--rust-bin-dir")) {
            cfg.rust_bin_dir = next(args, &i);
        } else if (std.mem.eql(u8, a, "--super-node-bin")) {
            cfg.super_node_bin = next(args, &i);
        } else if (std.mem.eql(u8, a, "--external-xt")) {
            cfg.external_xt = true;
            try parseExternalXt(next(args, &i), &cfg.xt_addrs);
        } else if (std.mem.eql(u8, a, "-h") or std.mem.eql(u8, a, "--help")) {
            usage();
        } else {
            std.debug.print("unknown flag: {s}\n", .{a});
            usage();
        }
    }

    // Resolve paths relative to our own binary directory (demo/zig/zig-out/bin/flight-bridge).
    const exe_path = try std.process.executablePathAlloc(io, arena);
    const exe_dir = std.fs.path.dirname(exe_path) orelse ".";
    const super_bin = cfg.super_node_bin orelse try std.fs.path.join(arena, &.{ exe_dir, "super-node" });
    const rust_dir = cfg.rust_bin_dir orelse try std.fs.path.join(arena, &.{ exe_dir, "../../../bridge/target/release" });
    const wasm_path = cfg.wasm_path orelse try std.fs.path.join(arena, &.{ exe_dir, "../../../autopilot/target/step.wasm" });
    const xt_bin = try std.fs.path.join(arena, &.{ rust_dir, "xt-node" });
    const ft_bin = try std.fs.path.join(arena, &.{ rust_dir, "ft-node" });

    // Bind UDP sockets receiving events pushed by Xt and Ft super-nodes.
    const xt_udp = try sys.udpBind(.{ .ip = .{ 0, 0, 0, 0 }, .port = BRIDGE_XT_PORT });
    defer sys.closeFd(xt_udp);
    const ft_udp = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = BRIDGE_FT_PORT });
    defer sys.closeFd(ft_udp);

    // Open X-Plane UDP socket (unless --no-xplane smoke-test mode).
    var xp_opt: ?xplane.XPlaneUdp = if (!cfg.no_xplane) try xplane.XPlaneUdp.open(cfg.xplane_addr) else null;
    defer if (xp_opt) |*xp| {
        xp.setJoystickOverride(false);
        xp.unsubscribeTelemetry();
        xp.close();
    };

    var spawned_pids: std.ArrayList(sys.pid_t) = .empty;
    defer {
        for (spawned_pids.items) |pid| sys.killPid(pid, .TERM);
        const deadline = sys.nowMs() + 2000;
        var remaining = spawned_pids.items.len;
        while (remaining > 0 and sys.nowMs() < deadline) {
            remaining = 0;
            for (spawned_pids.items) |*pid| {
                if (pid.* <= 0) continue;
                if (sys.reapNonBlock(pid.*)) {
                    pid.* = 0;
                } else {
                    remaining += 1;
                }
            }
            if (remaining > 0) sys.sleepMs(25);
        }
        for (spawned_pids.items) |pid| {
            if (pid > 0) {
                sys.killPid(pid, .KILL);
                _ = sys.reapNonBlock(pid);
            }
        }
        spawned_pids.deinit(alloc);
    }

    // Spawn 3 local Xt super-nodes (unless talking to remote Raspberry Pi super-nodes).
    if (!cfg.external_xt) {
        std.debug.print(
            "Launching 3 Zig super-nodes -> MonsterXt onboard nodes (1, 2, 3, timeouts={s})...\n",
            .{if (cfg.laptop_timeouts) "laptop" else "strict"},
        );
        for (NODE_IDS, 0..) |id, idx| {
            const pid = try spawnSuperNode(
                alloc,
                io,
                super_bin,
                "xt",
                id,
                xt_bin,
                "--wasm",
                wasm_path,
                @intCast(34101 + idx),
                @intCast(49101 + idx),
                BRIDGE_XT_PORT,
                32401,
                cfg.laptop_timeouts,
            );
            try spawned_pids.append(alloc, pid);
        }
    } else {
        std.debug.print("Connecting to 3 external Xt super-nodes...\n", .{});
    }

    // Spawn 3 local Ft super-nodes (5-process SQLite Ground Control cluster).
    var gcs_root_buf: [64]u8 = undefined;
    const gcs_root = try std.fmt.bufPrint(&gcs_root_buf, "/tmp/mxt-gcs-{d}", .{sys.nowMs() % 1_000_000});
    if (cfg.use_gcs) {
        std.debug.print(
            "Launching 3 Zig super-nodes -> MonsterFt 5-proc Ground Control nodes (SQLite at {s})...\n",
            .{gcs_root},
        );
        for (NODE_IDS, 0..) |id, idx| {
            var dir_buf: [96]u8 = undefined;
            const data_dir = try std.fmt.bufPrint(&dir_buf, "{s}/{s}", .{ gcs_root, id });
            const pid = try spawnSuperNode(
                alloc,
                io,
                super_bin,
                "ft",
                id,
                ft_bin,
                "--data-dir",
                data_dir,
                @intCast(34201 + idx),
                @intCast(49201 + idx),
                BRIDGE_FT_PORT,
                33401,
                false,
            );
            try spawned_pids.append(alloc, pid);
        }
    }

    if (xp_opt) |xp| {
        xp.subscribeTelemetry(cfg.hz);
        xp.setJoystickOverride(true);
    }

    const ias_kt = cfg.ias_kt orelse (if (cfg.aircraft == AIRCRAFT_F14) @as(f32, 350.0) else @as(f32, 100.0));
    const bank_deg = cfg.bank_deg orelse (if (cfg.aircraft == AIRCRAFT_F14) @as(f32, 25.0) else @as(f32, 20.0));
    const base_mode = if (cfg.show) MODE_ORBIT else cfg.mode;
    const base_param = if (base_mode == MODE_LEVEL_HOLD) cfg.hdg_deg else bank_deg;
    const base_cmd = PendingRfCmd{
        .aircraft = cfg.aircraft,
        .mode = base_mode,
        .mission_seq = 0,
        .target_alt_ft = cfg.target_alt_ft,
        .target_ias_kt = ias_kt,
        .param_deg = base_param,
    };

    std.debug.print(
        "Zig flight-bridge active (aircraft={s}, mode={s}, gcs={any}, chaos={any}, xplane={any})\n",
        .{
            if (cfg.aircraft == AIRCRAFT_F14) "f14" else "c172",
            if (cfg.show) "SHOW" else modeName(cfg.mode),
            cfg.use_gcs,
            cfg.chaos,
            !cfg.no_xplane,
        },
    );

    // Runtime cluster & flight state.
    var state: xplane.FlightState = .{};
    if (cfg.no_xplane) {
        state.alt_m = 9500.0 / 3.28084;
        state.ias_kt = ias_kt;
        state.pitch_deg = 2.0;
        state.paused = false;
    }

    const start_ms = sys.nowMs();
    var last_print_ms = start_ms;
    var last_step_ms: ?u64 = null;
    var last_synth_ms = start_ms;
    var last_ft_telem_ms = start_ms;
    var tick: u64 = 0;

    var xt_leader: SmallStr = .{};
    var xt_run: SmallStr = .{};
    var xt_followers: SmallStr = .{};
    var last_control: ?ControlOutput = null;
    var last_control_from: SmallStr = .{};
    var last_control_seq: i64 = 0;
    var last_control_lat_us: u64 = 0;
    var last_control_samples: u32 = 0;
    var last_control_ms: ?u64 = null;
    var neutral_sent = false;
    var controls_applied: u64 = 0;

    var ft_leader: SmallStr = .{};
    var ft_followers: SmallStr = .{};
    var ft_follower_count: usize = 0;
    var ft_missions: i64 = 0;
    var ft_db_rows: i64 = 0;
    var ft_faults: i64 = 0;
    var ft_maneuver_inflight_ms: ?u64 = null;

    var rf_up = true;
    var rf_restore_ms: ?u64 = null;
    var pending_rf_cmd: ?PendingRfCmd = null;
    var show_idle_since_ms: ?u64 = null;
    var show_idx: usize = 0;
    var local_mission_seq: u64 = 0;

    // Chaos Director timers.
    var next_chaos_ms: ?u64 = null;
    var chaos_step: usize = 0;
    var corrupt_imu_node: ?[]const u8 = null;
    var corrupt_imu_until_ms: u64 = 0;
    var chaos_busy_until_ms: u64 = 0;

    var udp_buf: [8192]u8 = undefined;
    var pollfds: [3]posix.pollfd = undefined;
    const synth_period_ms: u64 = @intCast(@max(@divTrunc(1000, @max(cfg.hz, 1)), 10));

    while (!sys.stop_requested.load(.acquire)) {
        const now = sys.nowMs();
        if (cfg.seconds > 0 and (now - start_ms) >= cfg.seconds * 1000) break;

        // 1. Poll X-Plane UDP + Xt UDP + Ft UDP (10ms timeout keeps synthetic & timers responsive).
        var nfds: usize = 0;
        pollfds[nfds] = .{ .fd = xt_udp, .events = posix.POLL.IN, .revents = 0 };
        nfds += 1;
        pollfds[nfds] = .{ .fd = ft_udp, .events = posix.POLL.IN, .revents = 0 };
        nfds += 1;
        if (xp_opt) |xp| {
            pollfds[nfds] = .{ .fd = xp.fd, .events = posix.POLL.IN, .revents = 0 };
            nfds += 1;
        }
        _ = posix.poll(pollfds[0..nfds], 10) catch 0;
        const t = sys.nowMs();

        // 2. Restore expired IMU corruption & RF blackout timers.
        if (corrupt_imu_node != null and t >= corrupt_imu_until_ms) {
            std.debug.print("\n[CHAOS] <<< IMU corruption cleared on Xt node {s} >>>\n\n", .{corrupt_imu_node.?});
            corrupt_imu_node = null;
        }
        if (!rf_up) {
            if (rf_restore_ms) |restore| {
                if (t >= restore) {
                    rf_up = true;
                    rf_restore_ms = null;
                    std.debug.print("\n[RADIO] <<< RF LINK RESTORED (GCS <-> Aircraft online) >>>\n\n", .{});
                    if (pending_rf_cmd) |cmd| {
                        pending_rf_cmd = null;
                        std.debug.print(
                            "\n>>> RF UPLINK RETRY (queued during blackout) #{d}: {s} <<<\n\n",
                            .{ cmd.mission_seq, modeName(cmd.mode) },
                        );
                        broadcastRfCommand(xt_udp, cfg.xt_addrs, cmd);
                    }
                }
            }
        }

        // 3. Drain MonsterFt Ground Control events pushed via Ft super-nodes.
        while (sys.udpRecv(ft_udp, &udp_buf)) |pkt| {
            const FtMsg = struct {
                type: []const u8,
                from: ?[]const u8 = null,
                state: ?[]const u8 = null,
                leader: ?[]const u8 = null,
                seq: i64 = 0,
                followers: []const []const u8 = &.{},
                ft_seq: i64 = 0,
                mission_seq: u64 = 0,
                aircraft: u32 = 0,
                mode: u32 = 0,
                target_alt_ft: f32 = 0,
                target_ias_kt: f32 = 0,
                param_deg: f32 = 0,
                missions: i64 = 0,
                telemetry_rows: i64 = 0,
                faults: i64 = 0,
                kind: ?[]const u8 = null,
                detail: ?[]const u8 = null,
            };
            const parsed = std.json.parseFromSlice(FtMsg, alloc, pkt, .{ .ignore_unknown_fields = true }) catch continue;
            defer parsed.deinit();
            const m = parsed.value;
            const from = m.from orelse "?";

            if (std.mem.eql(u8, m.type, "status")) {
                if (std.mem.eql(u8, m.state orelse "", "leader")) {
                    var f_str: SmallStr = .{};
                    formatFollowers(&f_str, m.followers);
                    const leader_changed = !ft_leader.eql(from);
                    const followers_changed = !ft_followers.eql(f_str.slice());
                    ft_leader.set(from);
                    ft_followers = f_str;
                    ft_follower_count = m.followers.len;
                    if (leader_changed) {
                        std.debug.print("[FT-GCS] NEW LEADER ft-{s} seq={d} followers={s}\n", .{ from, m.seq, f_str.slice() });
                    } else if (followers_changed) {
                        std.debug.print("[FT-GCS] FOLLOWERS leader=ft-{s} followers={s}\n", .{ from, f_str.slice() });
                    }
                } else if (m.leader) |l| {
                    if (ft_leader.isEmpty()) ft_leader.set(l);
                }
            } else if (std.mem.eql(u8, m.type, "maneuver_committed")) {
                ft_maneuver_inflight_ms = null;
                ft_missions = @intCast(m.mission_seq);
                const rf_cmd = PendingRfCmd{
                    .aircraft = m.aircraft,
                    .mode = m.mode,
                    .mission_seq = m.mission_seq,
                    .target_alt_ft = m.target_alt_ft,
                    .target_ias_kt = m.target_ias_kt,
                    .param_deg = m.param_deg,
                };
                if (rf_up) {
                    std.debug.print(
                        "\n>>> [FT-GCS -> RF -> XT] COMMITTED #{d} (ft_seq={d} via ft-{s}): {s} (dir={d:.0}) <<<\n\n",
                        .{ m.mission_seq, m.ft_seq, from, modeName(m.mode), m.param_deg },
                    );
                    broadcastRfCommand(xt_udp, cfg.xt_addrs, rf_cmd);
                } else {
                    std.debug.print(
                        "\n>>> [FT-GCS] COMMITTED #{d} ({s}) — RF BLACKOUT, queued for uplink! <<<\n\n",
                        .{ m.mission_seq, modeName(m.mode) },
                    );
                    pending_rf_cmd = rf_cmd;
                }
            } else if (std.mem.eql(u8, m.type, "black_box_stats")) {
                ft_missions = m.missions;
                ft_db_rows = m.telemetry_rows;
                ft_faults = m.faults;
            } else if (std.mem.eql(u8, m.type, "fault")) {
                std.debug.print("[FT-GCS] FAULT ft-{s} kind={s}: {s}\n", .{ from, m.kind orelse "?", m.detail orelse "" });
            }
        }

        // 4. Drain MonsterXt onboard events pushed via Xt super-nodes.
        while (sys.udpRecv(xt_udp, &udp_buf)) |pkt| {
            const XtMsg = struct {
                type: []const u8,
                from: ?[]const u8 = null,
                state: ?[]const u8 = null,
                leader: ?[]const u8 = null,
                run: ?[]const u8 = null,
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
                detail: ?[]const u8 = null,
            };
            const parsed = std.json.parseFromSlice(XtMsg, alloc, pkt, .{ .ignore_unknown_fields = true }) catch continue;
            defer parsed.deinit();
            const m = parsed.value;
            const from = m.from orelse "?";

            if (std.mem.eql(u8, m.type, "control")) {
                if (m.output) |out| {
                    controls_applied += 1;
                    xt_leader.set(from);
                    if (m.run) |r| xt_run.set(r);
                    last_control = out;
                    last_control_from.set(from);
                    last_control_seq = m.seq;
                    last_control_lat_us = m.latency_us;
                    last_control_samples = m.sample_count;
                    last_control_ms = t;
                    neutral_sent = false;
                    if (xp_opt) |xp| {
                        if (!state.paused) {
                            xp.setYoke(out.roll, out.pitch, out.yaw);
                            xp.setThrottle(out.throttle);
                        }
                    }
                }
            } else if (std.mem.eql(u8, m.type, "status")) {
                if (std.mem.eql(u8, m.state orelse "", "leader")) {
                    var f_str: SmallStr = .{};
                    formatFollowers(&f_str, m.followers);
                    const run_s = m.run orelse "-";
                    const changed = !xt_leader.eql(from) or !xt_run.eql(run_s);
                    const followers_changed = !xt_followers.eql(f_str.slice());
                    xt_leader.set(from);
                    xt_run.set(run_s);
                    xt_followers = f_str;
                    if (changed) {
                        show_idle_since_ms = null;
                        std.debug.print(
                            "[XT-FCC] NEW LEADER xt-{s} run={s} followers={s} clock={s}\n",
                            .{ from, run_s, f_str.slice(), if (m.clock_ready) "ready" else "syncing" },
                        );
                        if (rf_up) {
                            broadcastRfCommand(xt_udp, cfg.xt_addrs, base_cmd);
                        }
                        if (cfg.use_gcs and rf_up and !ft_leader.isEmpty()) {
                            sendFtRecordFault(ft_udp, cfg.ft_addrs[nodeIndex(ft_leader.slice())], "xt", from, "leader_elected", run_s);
                        }
                    } else if (followers_changed) {
                        std.debug.print("[XT-FCC] FOLLOWERS leader=xt-{s} followers={s}\n", .{ from, f_str.slice() });
                    }
                } else if (m.leader) |l| {
                    if (xt_leader.isEmpty()) xt_leader.set(l);
                }
            } else if (std.mem.eql(u8, m.type, "sync")) {
                var a_str: SmallStr = .{};
                var d_str: SmallStr = .{};
                formatFollowers(&a_str, m.agree);
                formatFollowers(&d_str, m.disagree);
                std.debug.print(
                    "\n[XT-FCC] *** SYNC DISAGREEMENT (via xt-{s}) seq={d} quorum={any} agree={s} disagree={s} ***\n\n",
                    .{ from, m.cmd_seq, m.quorum, a_str.slice(), d_str.slice() },
                );
            } else if (std.mem.eql(u8, m.type, "fault")) {
                const kind_s = m.kind orelse "?";
                const detail_s = m.detail orelse "";
                std.debug.print("[XT-FCC] FAULT xt-{s} kind={s}: {s}\n", .{ from, kind_s, detail_s });
                if (cfg.use_gcs and rf_up and !ft_leader.isEmpty()) {
                    sendFtRecordFault(ft_udp, cfg.ft_addrs[nodeIndex(ft_leader.slice())], "xt", from, kind_s, detail_s);
                }
            }
        }

        // 5. Center stick safely if no fresh Xt control arrives for >500ms while flying.
        const control_fresh = if (last_control_ms) |at| (t - at) < 500 else false;
        if (!state.paused and !control_fresh and last_control_ms != null and !neutral_sent) {
            neutral_sent = true;
            xt_leader.clear();
            if (xp_opt) |xp| {
                xp.setYoke(0.0, 0.0, 0.0);
                xp.setThrottle(0.60);
            }
            std.debug.print("[XT-FCC] NO FRESH CONTROL (>500ms) — centering stick while cluster elects\n", .{});
        }

        // 6. Receive X-Plane telemetry (or synthesize at 30 Hz in --no-xplane mode).
        var got_frame = false;
        if (xp_opt) |xp| {
            var total_fields: usize = 0;
            while (true) {
                const n = xp.recvInto(&state);
                if (n == 0) break;
                total_fields += n;
            }
            got_frame = total_fields > 0;
        } else if (t - last_synth_ms >= synth_period_ms) {
            last_synth_ms = t;
            got_frame = true;
        }

        if (!got_frame) continue;

        if (state.paused) {
            last_step_ms = null;
            show_idle_since_ms = null;
            if (t - last_print_ms >= 1000) {
                last_print_ms = t;
                std.debug.print(
                    "PAUSED | XT[leader={s}] FT[leader={s}] | press 'p' in X-Plane to fly\n",
                    .{
                        if (xt_leader.isEmpty()) "electing..." else xt_leader.slice(),
                        if (!cfg.use_gcs) "off" else if (ft_leader.isEmpty()) "electing..." else ft_leader.slice(),
                    },
                );
            }
            continue;
        }

        const dt_s: f32 = if (last_step_ms) |prev|
            @as(f32, @floatFromInt(@max(t - prev, 1))) / 1000.0
        else
            1.0 / @as(f32, @floatFromInt(@max(cfg.hz, 1)));
        last_step_ms = t;
        tick += 1;

        // Fan out 3 independent IMU streams to the 3 Xt super-nodes (each Xt polls its own).
        for (NODE_IDS, 0..) |id, idx| {
            const corrupt = if (corrupt_imu_node) |bad| std.mem.eql(u8, bad, id) else false;
            sendImu(xt_udp, cfg.xt_addrs[idx], tick, dt_s, state, corrupt);
        }

        // Periodic 1.5s black-box telemetry downlink: Xt -> Radio Sim -> Ft SQLite.
        if (cfg.use_gcs and rf_up and control_fresh and (t - last_ft_telem_ms) >= 1500 and !ft_leader.isEmpty()) {
            if (last_control) |out| {
                last_ft_telem_ms = t;
                sendFtRecordTelemetry(
                    ft_udp,
                    cfg.ft_addrs[nodeIndex(ft_leader.slice())],
                    if (xt_run.isEmpty()) "-" else xt_run.slice(),
                    last_control_seq,
                    modeName(out.mode),
                    state,
                    last_control_samples,
                );
            }
        }

        // Clear stale inflight Ft maneuver request after 2s.
        if (ft_maneuver_inflight_ms) |at| {
            if (t - at >= 2000) ft_maneuver_inflight_ms = null;
        }

        // Airshow maneuver scheduler: commits via Ft GCS -> RF multi-drop -> Xt.
        if (cfg.show and control_fresh and insideStartBox(cfg.aircraft, state.altFt())) {
            if (last_control) |out| {
                if (out.phase == PHASE_IDLE) {
                    const idle_start = show_idle_since_ms orelse blk: {
                        show_idle_since_ms = t;
                        break :blk t;
                    };
                    if ((t - idle_start) >= 6000 and ft_maneuver_inflight_ms == null) {
                        const next_mode = SHOW_SEQUENCE[show_idx % SHOW_SEQUENCE.len];
                        show_idx += 1;
                        const dir: f32 = if (show_idx % 2 == 0) -1.0 else 1.0;
                        show_idle_since_ms = null;

                        if (cfg.use_gcs) {
                            if (!ft_leader.isEmpty()) {
                                ft_maneuver_inflight_ms = t;
                                sendFtIssueManeuver(
                                    ft_udp,
                                    cfg.ft_addrs[nodeIndex(ft_leader.slice())],
                                    cfg.aircraft,
                                    next_mode,
                                    dir,
                                );
                            }
                        } else if (rf_up) {
                            local_mission_seq += 1;
                            std.debug.print(
                                "\n>>> RF UPLINK COMMAND #{d}: {s} (dir={d:.0}) <<<\n\n",
                                .{ local_mission_seq, modeName(next_mode), dir },
                            );
                            broadcastRfCommand(xt_udp, cfg.xt_addrs, .{
                                .aircraft = cfg.aircraft,
                                .mode = next_mode,
                                .mission_seq = local_mission_seq,
                                .target_alt_ft = 0.0,
                                .target_ias_kt = 0.0,
                                .param_deg = dir,
                            });
                        }
                    }
                } else {
                    show_idle_since_ms = null;
                }
            }
        }

        // 9-Fault Chaos Director: fires only when both clusters are healthy & prior fault settled.
        const xt_healthy = control_fresh and !xt_leader.isEmpty() and corrupt_imu_node == null and last_control_samples == 3 and t >= chaos_busy_until_ms;
        const ft_healthy = !cfg.use_gcs or (!ft_leader.isEmpty() and ft_follower_count == 2);
        if (cfg.chaos and xt_healthy and ft_healthy and rf_up) {
            const scheduled = next_chaos_ms orelse blk: {
                next_chaos_ms = t + 10_000;
                break :blk t + 10_000;
            };
            if (t >= scheduled) {
                const total_faults: usize = if (cfg.use_gcs) 9 else 7;
                const fault = chaos_step % total_faults;
                chaos_step += 1;
                next_chaos_ms = t + 14_000;

                const leader_opt: ?[]const u8 = if (xt_leader.isEmpty()) null else xt_leader.slice();
                const xt_f = pickFollower(leader_opt);
                const xt_f_addr = cfg.xt_addrs[nodeIndex(xt_f)];

                switch (fault) {
                    0 => {
                        std.debug.print("\n[CHAOS] >>> CORRUPT IMU (+90 deg roll spike) on Xt node {s} for 4s (triplex median voter!) <<<\n\n", .{xt_f});
                        corrupt_imu_node = xt_f;
                        corrupt_imu_until_ms = t + 4000;
                    },
                    1 => {
                        std.debug.print("\n[CHAOS] >>> COSMIC RAY BIT-FLIP (SIGUSR1 -> apply WASM RAM) on Xt node {s} <<<\n\n", .{xt_f});
                        sendJson(xt_udp, xt_f_addr, "{{\"type\":\"inject_bitflip\"}}", .{});
                        chaos_busy_until_ms = t + 4000;
                    },
                    2 => {
                        std.debug.print("\n[CHAOS] >>> LOCAL WORKER CORRUPTION (SIGUSR1 -> procA reply bit-flip) on Xt node {s} <<<\n\n", .{xt_f});
                        sendJson(xt_udp, xt_f_addr, "{{\"type\":\"corrupt_proc\",\"role\":\"procA\"}}", .{});
                        chaos_busy_until_ms = t + 4000;
                    },
                    3 => {
                        std.debug.print("\n[CHAOS] >>> LOCAL WORKER CRASH (SIGKILL -> procB OS process) on Xt node {s} <<<\n\n", .{xt_f});
                        sendJson(xt_udp, xt_f_addr, "{{\"type\":\"kill_worker\",\"role\":\"procB\"}}", .{});
                        chaos_busy_until_ms = t + 4000;
                    },
                    4 => {
                        std.debug.print("\n[CHAOS] >>> LINK PARTITION (cut_link 4s) on Xt node {s} <<<\n\n", .{xt_f});
                        sendJson(xt_udp, xt_f_addr, "{{\"type\":\"cut_link\",\"peer\":\"*\",\"duration_ms\":4000}}", .{});
                        chaos_busy_until_ms = t + 5000;
                    },
                    5 => {
                        std.debug.print("\n[CHAOS] >>> KILLING Xt FOLLOWER node {s} (3s power-pull via super-node!) <<<\n\n", .{xt_f});
                        sendJson(xt_udp, xt_f_addr, "{{\"type\":\"kill_node\",\"restart_ms\":3000}}", .{});
                        chaos_busy_until_ms = t + 5000;
                    },
                    6 => {
                        const xt_l = xt_leader.slice();
                        std.debug.print("\n[CHAOS] >>> KILLING Xt LEADER node {s} (mid-flight leader election via super-node!) <<<\n\n", .{xt_l});
                        sendJson(xt_udp, cfg.xt_addrs[nodeIndex(xt_l)], "{{\"type\":\"kill_node\",\"restart_ms\":3000}}", .{});
                        chaos_busy_until_ms = t + 5000;
                    },
                    7 => {
                        const ft_l_opt: ?[]const u8 = if (ft_leader.isEmpty()) null else ft_leader.slice();
                        const ft_f = pickFollower(ft_l_opt);
                        std.debug.print("\n[CHAOS] >>> KILLING Ft GROUND CONTROL node {s} (SQLite 2/3, 4s restart via super-node!) <<<\n\n", .{ft_f});
                        sendJson(ft_udp, cfg.ft_addrs[nodeIndex(ft_f)], "{{\"type\":\"kill_node\",\"restart_ms\":4000}}", .{});
                        chaos_busy_until_ms = t + 6000;
                        if (!ft_leader.isEmpty()) {
                            sendFtRecordFault(ft_udp, cfg.ft_addrs[nodeIndex(ft_leader.slice())], "ft", ft_f, "node_killed", "GCS follower killed for 4s");
                        }
                    },
                    8 => {
                        std.debug.print("\n[CHAOS] >>> SIMULATING RF BLACKOUT (6s) — aircraft flies autonomously on MonsterXt! <<<\n\n", .{});
                        rf_up = false;
                        rf_restore_ms = t + 6000;
                        if (!ft_leader.isEmpty()) {
                            sendFtRecordFault(ft_udp, cfg.ft_addrs[nodeIndex(ft_leader.slice())], "radio", "rf", "rf_blackout", "6s blackout");
                        }
                    },
                    else => {},
                }
            }
        }

        // Compact 1-line status report every 500ms.
        if (t - last_print_ms >= 500) {
            last_print_ms = t;
            const rf_tag: []const u8 = if (rf_up) "UP" else "BLACKOUT";
            if (last_control) |out| {
                std.debug.print(
                    "XT[L={s} #{d} {d:.2}ms imu={d}/3] FT[L={s} m={d} db={d} f={d}] RF={s} | {s}/{s} | alt={d:.0}ft ias={d:.0}kt roll={d:.1} pitch={d:.1} | stick({d:.2},{d:.2}) thr={d:.2}\n",
                    .{
                        last_control_from.slice(),
                        last_control_seq,
                        @as(f64, @floatFromInt(last_control_lat_us)) / 1000.0,
                        last_control_samples,
                        if (!cfg.use_gcs) "off" else if (ft_leader.isEmpty()) "?" else ft_leader.slice(),
                        ft_missions,
                        ft_db_rows,
                        ft_faults,
                        rf_tag,
                        modeName(out.mode),
                        phaseName(out.phase),
                        state.altFt(),
                        state.ias_kt,
                        state.roll_deg,
                        state.pitch_deg,
                        out.roll,
                        out.pitch,
                        out.throttle,
                    },
                );
            } else {
                std.debug.print(
                    "XT[electing...] FT[L={s}] RF={s} | alt={d:.0}ft ias={d:.0}kt | applied={d}\n",
                    .{
                        if (!cfg.use_gcs) "off" else if (ft_leader.isEmpty()) "?" else ft_leader.slice(),
                        rf_tag,
                        state.altFt(),
                        state.ias_kt,
                        controls_applied,
                    },
                );
            }
        }
    }

    std.debug.print("Stopping Zig flight-bridge cleanly (controls applied: {d})...\n", .{controls_applied});
}
