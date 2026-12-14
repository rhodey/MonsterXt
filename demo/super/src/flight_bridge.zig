const std = @import("std");
const posix = std.posix;
const sys = @import("sys.zig");
const voter_mod = @import("voter.zig");
const xplane = @import("xplane.zig");

const NODE_IDS = [_][]const u8{ "1", "2", "3" };

// Default airshow spawn: San Francisco Bay / Golden Gate, 9,000 ft MSL, eastbound at ~350 kt.
const SF_LAT_DEG: f64 = 37.8199;
const SF_LON_DEG: f64 = -122.4783;
const SF_ELE_MTR: f64 = 2743.2;
const SF_PSI_TRU: f64 = 90.0;
const SF_SPD_MSC: f64 = 180.0;

const Config = struct {
    xplane_addr: sys.SockAddrV4 = xplane.DEFAULT_ADDR,
    hz: i32 = 30,
    teleport: bool = true,
    resume_live: bool = false,
    time_mode: xplane.TimeMode = .daylight,
    weather: xplane.WeatherPreset = .fair,
    physics_visual: ?u32 = null,
    xt_bind: sys.SockAddrV4 = .{ .ip = .{ 0, 0, 0, 0 }, .port = 49100 },
    ctrl_bind: sys.SockAddrV4 = .{ .ip = .{ 127, 0, 0, 1 }, .port = 49301 },
    xp_bind: sys.SockAddrV4 = xplane.DEFAULT_LOCAL_BIND,
    xp_bind_explicit: bool = false,
    director_addr: sys.SockAddrV4 = .{ .ip = .{ 127, 0, 0, 1 }, .port = 49300 },
    parent_fd: ?sys.fd_t = null,
    xt_addrs: [3]sys.SockAddrV4 = .{
        .{ .ip = .{ 127, 0, 0, 1 }, .port = 49101 },
        .{ .ip = .{ 127, 0, 0, 1 }, .port = 49102 },
        .{ .ip = .{ 127, 0, 0, 1 }, .port = 49103 },
    },
};

fn nodeIndex(id: []const u8) ?usize {
    if (std.mem.eql(u8, id, "1")) return 0;
    if (std.mem.eql(u8, id, "2")) return 1;
    if (std.mem.eql(u8, id, "3")) return 2;
    return null;
}

fn wrap180(deg: f32) f32 {
    if (!std.math.isFinite(deg)) return 0.0;
    return @mod(deg + 180.0, 360.0) - 180.0;
}

fn wrap360(deg: f32) f32 {
    if (!std.math.isFinite(deg)) return 0.0;
    return @mod(deg, 360.0);
}

fn clampFinite(v: f32, lo: f32, hi: f32, fallback: f32) f32 {
    if (!std.math.isFinite(v)) return fallback;
    return std.math.clamp(v, lo, hi);
}

const ClampedImu = struct {
    roll_deg: f32,
    pitch_deg: f32,
    heading_deg: f32,
    roll_rate_dps: f32,
    pitch_rate_dps: f32,
    yaw_rate_dps: f32,
    ias_kt: f32,
    alt_ft: f32,
    vsi_fpm: f32,
    lat_deg: f32,
    lon_deg: f32,
    crc32: u32,
};

fn buildImuSample(st: xplane.FlightState, corrupt_spike: bool, corrupt_crc: bool) ClampedImu {
    const base_roll = wrap180(st.roll_deg);
    const pitch = clampFinite(st.pitch_deg, -180.0, 180.0, 0.0);
    const heading = wrap360(st.heading_deg);
    const base_roll_rate = clampFinite(st.roll_rate_dps, -999.0, 999.0, 0.0);
    const pitch_rate = clampFinite(st.pitch_rate_dps, -999.0, 999.0, 0.0);
    const yaw_rate = clampFinite(st.yaw_rate_dps, -999.0, 999.0, 0.0);
    const ias = clampFinite(st.ias_kt, -50.0, 1200.0, 0.0);
    const alt_ft = clampFinite(st.altFt(), -2000.0, 100000.0, 0.0);
    const vsi = clampFinite(st.vsi_fpm, -59000.0, 59000.0, 0.0);
    const lat = clampFinite(st.lat_deg, -90.0, 90.0, 0.0);
    const lon = clampFinite(st.lon_deg, -180.0, 180.0, 0.0);

    const roll: f32 = if (corrupt_spike) wrap180(base_roll + 90.0) else base_roll;
    const roll_rate: f32 = if (corrupt_spike)
        clampFinite(base_roll_rate + 120.0, -999.0, 999.0, 120.0)
    else
        base_roll_rate;
    var crc = voter_mod.imuSampleCrc32(
        roll,
        pitch,
        heading,
        roll_rate,
        pitch_rate,
        yaw_rate,
        ias,
        alt_ft,
        vsi,
        lat,
        lon,
    );
    if (corrupt_crc) crc ^= 0x0000_0001;
    return .{
        .roll_deg = roll,
        .pitch_deg = pitch,
        .heading_deg = heading,
        .roll_rate_dps = roll_rate,
        .pitch_rate_dps = pitch_rate,
        .yaw_rate_dps = yaw_rate,
        .ias_kt = ias,
        .alt_ft = alt_ft,
        .vsi_fpm = vsi,
        .lat_deg = lat,
        .lon_deg = lon,
        .crc32 = crc,
    };
}

fn parseAddrMap(spec: []const u8, out: *[3]sys.SockAddrV4) !void {
    var it = std.mem.splitScalar(u8, spec, ',');
    while (it.next()) |entry| {
        const eq = std.mem.indexOfScalar(u8, entry, '=') orelse return error.InvalidAddrMap;
        const id = entry[0..eq];
        const idx = nodeIndex(id) orelse return error.InvalidNodeId;
        const addr = try sys.SockAddrV4.parse(entry[eq + 1 ..]);
        out[idx] = addr;
    }
}

fn cooldownElapsed(now_ms: u64, last_ms: u64, cooldown_ms: u64) bool {
    return last_ms == 0 or (now_ms -| last_ms) >= cooldown_ms;
}

fn shouldApplyActuator(paused: bool, now_ms: u64, settle_until_ms: u64) bool {
    return !paused and now_ms >= settle_until_ms;
}

fn postCrashGraceUntil(now_ms: u64, current_grace_until_ms: u64) u64 {
    return @max(current_grace_until_ms, now_ms +| 500);
}

fn shouldClearPausedCrashState(has_crashed: bool, crash_unpause_until_ms: u64) bool {
    return !has_crashed and crash_unpause_until_ms == 0;
}

fn rrefIsUnhealthy(state: xplane.FlightState, rref_silent: bool) bool {
    return rref_silent or !state.hasCoreFlightState();
}

fn applyEnvironment(xp: xplane.XPlaneUdp, cfg: Config) void {
    switch (cfg.time_mode) {
        .keep => {},
        .daylight => xp.setTimeOfDay(xplane.SF_DAYLIGHT_START_UTC_SEC, xplane.SF_DAYLIGHT_DATE_DAYS),
        .fixed => |zulu_sec| xp.setTimeOfDay(zulu_sec, xplane.SF_DAYLIGHT_DATE_DAYS),
    }
    xp.setWeather(cfg.weather);
    if (cfg.physics_visual) |lvl| {
        xp.setPhysicsVisual(lvl);
    }
    xp.setCircleView();
}

fn sendJson(fd: sys.fd_t, dest: sys.SockAddrV4, comptime fmt_str: []const u8, args: anytype) void {
    var buf: [2048]u8 = undefined;
    const msg = std.fmt.bufPrint(&buf, fmt_str, args) catch return;
    sys.udpSendTo(fd, msg, dest);
}

fn sendImu(fd: sys.fd_t, dest: sys.SockAddrV4, tick: u64, dt_s: f32, st: xplane.FlightState, corrupt_spike: bool, corrupt_crc: bool) void {
    const s = buildImuSample(st, corrupt_spike, corrupt_crc);
    sendJson(
        fd,
        dest,
        "{{\"type\":\"imu\",\"tick\":{d},\"dt_s\":{d},\"sample\":{{\"roll_deg\":{d},\"pitch_deg\":{d},\"heading_deg\":{d},\"roll_rate_dps\":{d},\"pitch_rate_dps\":{d},\"yaw_rate_dps\":{d},\"ias_kt\":{d},\"alt_ft\":{d},\"vsi_fpm\":{d},\"lat_deg\":{d},\"lon_deg\":{d},\"crc32\":{d}}}}}",
        .{ tick, dt_s, s.roll_deg, s.pitch_deg, s.heading_deg, s.roll_rate_dps, s.pitch_rate_dps, s.yaw_rate_dps, s.ias_kt, s.alt_ft, s.vsi_fpm, s.lat_deg, s.lon_deg, s.crc32 },
    );
}

fn usage() noreturn {
    std.debug.print(
        \\Usage: flight-bridge [options]
        \\  --addr HOST:PORT        X-Plane 12 UDP address (default 127.0.0.1:49000)
        \\  --hz N                  RREF sim dataref frequency in Hz (default 30)
        \\  --xt-bind IP:PORT       UDP bind for Xt super-node events (default 0.0.0.0:49100)
        \\  --ctrl-bind IP:PORT     UDP bind for demo commands like corrupt_imu (default 127.0.0.1:49301)
        \\  --xp-bind IP:PORT       Local UDP bind for X-Plane RREF/DREF socket (default 0.0.0.0:49302)
        \\  --director-addr IP:PORT UDP target of demo director for mirrored events (default 127.0.0.1:49300)
        \\  --xt SPEC               Xt super-node UDP map (default 1=127.0.0.1:49101,...)
        \\  --no-teleport           Skip initial SF Bay PREL teleport
        \\  --resume                Mid-flight respawn: skip teleport, env reset, and boot pause
        \\  --time SPEC             Time of day: daylight|morning|noon|afternoon|sunset|night|keep|HH:MM (UTC, default daylight)
        \\  --weather PRESET        Weather: clear|fair|cloudy|storm|keep (default fair)
        \\  --physics-visual N      X-Plane 3D aero force overlay level (0=off, 1=forces, 2=streamlines, ...)
        \\  --parent-fd FD          Optional inherited parent lifeline pipe fd
        \\
    , .{});
    std.process.exit(2);
}

/// Pure X-Plane 12 hardware adapter:
/// - Reads X-Plane RREF datarefs and fans out 3 independent IMU streams to Xt super-nodes.
/// - Receives Xt Control outputs and writes X-Plane DREF yoke/throttle directly (zero extra hop),
///   with 500ms stale-control neutral stick centering.
/// - Mirrors Xt messages and X-Plane `sim_state` snapshots to `demo` (the show director).
/// - Accepts `corrupt_imu` fault commands from `demo` on `--ctrl-bind`.
pub fn main(init: std.process.Init) !void {
    sys.installStopSignals();
    const alloc = sys.prodAllocator(init.gpa);
    const args = try init.minimal.args.toSlice(init.arena.allocator());

    var cfg: Config = .{};
    var allow_crash_reset = true;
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
            if (cfg.hz <= 0 or cfg.hz > 120) {
                std.debug.print("invalid --hz {d}: must be in 1..120\n", .{cfg.hz});
                usage();
            }
        } else if (std.mem.eql(u8, a, "--xt-bind")) {
            cfg.xt_bind = try sys.SockAddrV4.parse(next(args, &i));
        } else if (std.mem.eql(u8, a, "--ctrl-bind")) {
            cfg.ctrl_bind = try sys.SockAddrV4.parse(next(args, &i));
        } else if (std.mem.eql(u8, a, "--xp-bind")) {
            cfg.xp_bind = try sys.SockAddrV4.parse(next(args, &i));
            cfg.xp_bind_explicit = true;
        } else if (std.mem.eql(u8, a, "--director-addr")) {
            cfg.director_addr = try sys.SockAddrV4.parse(next(args, &i));
        } else if (std.mem.eql(u8, a, "--xt")) {
            try parseAddrMap(next(args, &i), &cfg.xt_addrs);
        } else if (std.mem.eql(u8, a, "--no-teleport")) {
            cfg.teleport = false;
            allow_crash_reset = false;
        } else if (std.mem.eql(u8, a, "--resume")) {
            cfg.resume_live = true;
            cfg.teleport = false;
        } else if (std.mem.eql(u8, a, "--time")) {
            cfg.time_mode = try xplane.parseTimeMode(next(args, &i));
        } else if (std.mem.eql(u8, a, "--weather")) {
            cfg.weather = try xplane.WeatherPreset.parse(next(args, &i));
        } else if (std.mem.eql(u8, a, "--physics-visual")) {
            cfg.physics_visual = try std.fmt.parseInt(u32, next(args, &i), 10);
        } else if (std.mem.eql(u8, a, "--parent-fd")) {
            const pfd = try std.fmt.parseInt(sys.fd_t, next(args, &i), 10);
            if (pfd < 3) usage();
            try sys.setCloExec(pfd);
            try sys.setNonBlock(pfd);
            cfg.parent_fd = pfd;
        } else if (std.mem.eql(u8, a, "-h") or std.mem.eql(u8, a, "--help")) {
            usage();
        } else {
            std.debug.print("unknown flag: {s}\n", .{a});
            usage();
        }
    }

    if (cfg.parent_fd) |pfd| {
        if (sys.isParentPipeClosedNow(pfd)) {
            std.debug.print("[BRIDGE] parent already exited before startup — exiting\n", .{});
            sys.closeFd(pfd);
            return;
        }
    }

    const xt_udp = try sys.udpBind(cfg.xt_bind);
    defer sys.closeFd(xt_udp);

    const ctrl_udp = try sys.udpBind(cfg.ctrl_bind);
    defer sys.closeFd(ctrl_udp);
    defer if (cfg.parent_fd) |pfd| sys.closeFd(pfd);

    var state: xplane.FlightState = .{};
    var xp = xplane.XPlaneUdp.open(cfg.xplane_addr, cfg.xp_bind) catch |err| blk: {
        if (err == error.BindFailed and !cfg.xp_bind_explicit) {
            std.debug.print("[BRIDGE] warning: default --xp-bind port {d} busy, falling back to ephemeral port\n", .{cfg.xp_bind.port});
            break :blk try xplane.XPlaneUdp.open(cfg.xplane_addr, .{ .ip = .{ 0, 0, 0, 0 }, .port = 0 });
        }
        return err;
    };
    defer {
        if (sys.stop_requested.load(.acquire) and state.hasPauseState() and !state.paused) {
            xp.togglePause();
        }
        xp.setJoystickOverride(false);
        xp.unsubscribeDatarefs();
        xp.close();
    }
    xp.subscribeDatarefs(cfg.hz);
    if (cfg.resume_live) {
        xp.subscribeCameraDatarefs(0);
    }
    xp.setJoystickOverride(true);

    var actuator_voter: voter_mod.ActuatorVoter = .{};
    var last_step_ms: ?u64 = null;
    var last_control_ms: ?u64 = null;
    var failsafe_last_ms: ?u64 = null;
    var last_rref_ms: u64 = sys.nowMs();
    var last_att_ms: u64 = sys.nowMs();
    var last_rref_resub_ms: u64 = sys.nowMs();
    var last_crash_resub_ms: u64 = sys.nowMs();
    var rref_was_stale = false;
    var rref_stale_since_ms: u64 = 0;
    var last_override_assert_ms: u64 = sys.nowMs();
    var crash_since_ms: ?u64 = null;
    var last_crash_reset_ms: u64 = 0;
    var crash_settle_until_ms: u64 = 0;
    var crash_unpause_until_ms: u64 = 0;
    var last_crash_unpause_ms: u64 = 0;
    var gear_retracted = false;
    var gear_retract_at_ms: ?u64 = null;
    var target_fuel_kg: [xplane.FUEL_TANK_COUNT]f32 = @splat(0);
    var last_refuel_ms: u64 = sys.nowMs();
    var last_daylight_wrap_ms: u64 = 0;
    var tick: u64 = 0;

    var env_applied = cfg.resume_live;
    var teleport_done = !cfg.teleport or cfg.resume_live;
    var teleport_at_ms: u64 = 0;
    var boot_pause_sent_ms: ?u64 = if (cfg.resume_live) sys.nowMs() else null;
    var boot_pause_observed = cfg.resume_live;
    var was_paused = true;
    var unpaused_grace_until_ms: u64 = 0;
    var ready_to_fly = cfg.resume_live;
    var auto_unpaused = cfg.resume_live;
    var resume_unpause_done = !cfg.resume_live;
    var unpause_sent_ms: ?u64 = null;
    var camera_dist_done = cfg.resume_live;
    var camera_rref_subscribed = false;
    var camera_adjust_start_ms: ?u64 = null;
    var last_camera_step_ms: u64 = 0;
    var camera_steps_sent: u32 = 0;
    var camera_checkpoint_dist_m: ?f32 = null;
    var camera_stall_checks: u32 = 0;
    var last_camera_updates: u64 = 0;
    var camera_settled_since_ms: ?u64 = null;
    var last_circle_retry_ms: u64 = 0;

    var corrupt_node_buf: [8]u8 = undefined;
    var corrupt_node_len: usize = 0;
    var corrupt_until_ms: u64 = 0;
    var corrupt_crc_node_buf: [8]u8 = undefined;
    var corrupt_crc_node_len: usize = 0;
    var corrupt_crc_until_ms: u64 = 0;
    var last_crc_warn_ms: u64 = 0;
    var last_disagree_warn_ms: u64 = 0;

    var udp_buf: [8192]u8 = undefined;
    var json_arena = std.heap.ArenaAllocator.init(alloc);
    defer json_arena.deinit();
    var pollfds: [4]posix.pollfd = undefined;
    var last_loop_ms: u64 = sys.nowMs();

    while (!sys.stop_requested.load(.acquire)) {
        pollfds[0] = .{ .fd = xt_udp, .events = posix.POLL.IN, .revents = 0 };
        pollfds[1] = .{ .fd = ctrl_udp, .events = posix.POLL.IN, .revents = 0 };
        pollfds[2] = .{ .fd = xp.fd, .events = posix.POLL.IN, .revents = 0 };
        var nfds: usize = 3;
        if (cfg.parent_fd) |pfd| {
            pollfds[3] = .{ .fd = pfd, .events = posix.POLL.IN, .revents = 0 };
            nfds = 4;
        }
        _ = posix.poll(pollfds[0..nfds], 10) catch 0;
        if (sys.stop_requested.load(.acquire)) break;
        if (cfg.parent_fd) |pfd| {
            if (sys.parentPipeClosed(pfd, pollfds[3].revents)) {
                std.debug.print("[BRIDGE] parent exited — shutting down\n", .{});
                sys.stop_requested.store(true, .release);
                break;
            }
        }
        const t = sys.nowMs();
        const loop_gap_ms = t -| last_loop_ms;
        last_loop_ms = t;
        if (loop_gap_ms >= 300) {
            sendJson(
                xt_udp,
                cfg.director_addr,
                "{{\"type\":\"bridge_stall\",\"stall_ms\":{d}}}",
                .{loop_gap_ms},
            );
        }

        if (corrupt_node_len > 0 and t >= corrupt_until_ms) {
            corrupt_node_len = 0;
        }
        if (corrupt_crc_node_len > 0 and t >= corrupt_crc_until_ms) {
            corrupt_crc_node_len = 0;
        }

        // 1. Handle control commands from `demo` (e.g. corrupt_imu, corrupt_imu_crc, ready_to_fly).
        while (sys.udpRecv(ctrl_udp, &udp_buf)) |pkt| {
            defer _ = json_arena.reset(.{ .retain_with_limit = 64 * 1024 });
            const CtrlMsg = struct {
                type: []const u8,
                node: ?[]const u8 = null,
                duration_ms: u64 = 4000,
            };
            const msg = std.json.parseFromSliceLeaky(CtrlMsg, json_arena.allocator(), pkt, .{ .ignore_unknown_fields = true }) catch continue;
            if (std.mem.eql(u8, msg.type, "corrupt_imu")) {
                if (msg.node) |n| {
                    const len = @min(n.len, corrupt_node_buf.len);
                    @memcpy(corrupt_node_buf[0..len], n[0..len]);
                    corrupt_node_len = len;
                    corrupt_until_ms = t +| msg.duration_ms;
                }
            } else if (std.mem.eql(u8, msg.type, "corrupt_imu_crc")) {
                if (msg.node) |n| {
                    const len = @min(n.len, corrupt_crc_node_buf.len);
                    @memcpy(corrupt_crc_node_buf[0..len], n[0..len]);
                    corrupt_crc_node_len = len;
                    corrupt_crc_until_ms = t +| msg.duration_ms;
                }
            } else if (std.mem.eql(u8, msg.type, "ready_to_fly")) {
                ready_to_fly = true;
            }
        }

        // 2. Receive Xt super-node messages: 2-of-3 actuator vote before moving X-Plane surfaces + mirror to `demo`.
        while (sys.udpRecv(xt_udp, &udp_buf)) |pkt| {
            defer _ = json_arena.reset(.{ .retain_with_limit = 64 * 1024 });

            const Out = struct {
                roll: f32 = 0,
                pitch: f32 = 0,
                yaw: f32 = 0,
                throttle: f32 = 0.6,
                mode: u32 = 0,
                phase: u32 = 0,
                mission_seq: u64 = 0,
                crc32: u32 = 0,
            };
            const XtCtrl = struct {
                type: []const u8,
                from: ?[]const u8 = null,
                run: ?[]const u8 = null,
                seq: i64 = -1,
                output: ?Out = null,
            };
            const m = std.json.parseFromSliceLeaky(XtCtrl, json_arena.allocator(), pkt, .{ .ignore_unknown_fields = true }) catch {
                sys.udpSendTo(xt_udp, pkt, cfg.director_addr);
                continue;
            };
            if (!std.mem.eql(u8, m.type, "control")) {
                sys.udpSendTo(xt_udp, pkt, cfg.director_addr);
                continue;
            }
            const out = m.output orelse {
                sys.udpSendTo(xt_udp, pkt, cfg.director_addr);
                continue;
            };
            const from = m.from orelse {
                sys.udpSendTo(xt_udp, pkt, cfg.director_addr);
                continue;
            };
            const run = m.run orelse {
                sys.udpSendTo(xt_udp, pkt, cfg.director_addr);
                continue;
            };
            const vote = actuator_voter.submit(from, run, m.seq, .{
                .roll = out.roll,
                .pitch = out.pitch,
                .yaw = out.yaw,
                .throttle = out.throttle,
                .mode = out.mode,
                .phase = out.phase,
                .mission_seq = out.mission_seq,
                .crc32 = out.crc32,
            });
            if (vote.crc_bad) {
                if ((t -| last_crc_warn_ms) >= 2000) {
                    last_crc_warn_ms = t;
                    std.debug.print(
                        "[BRIDGE] ACTUATOR CRC BAD from=xt-{s} :{d} — dropped\n",
                        .{ from, m.seq },
                    );
                }
                sys.udpSendTo(xt_udp, pkt, cfg.director_addr);
                continue;
            }
            const outlier_node = voter_mod.firstNodeFromMask(vote.outlier_mask);
            if (outlier_node) |bad_id| {
                if ((t -| last_disagree_warn_ms) >= 2000) {
                    last_disagree_warn_ms = t;
                    std.debug.print(
                        "[BRIDGE] ACTUATOR DISAGREE from=xt-{s} :{d} — outlier rejected (2/3 majority flying)\n",
                        .{ bad_id, m.seq },
                    );
                }
            }
            if (vote.apply_now) {
                last_control_ms = t;
                failsafe_last_ms = null;
                if (shouldApplyActuator(state.paused, t, crash_settle_until_ms)) {
                    xp.setYoke(vote.cmd.roll, vote.cmd.pitch, vote.cmd.yaw);
                    xp.setThrottle(vote.cmd.throttle);
                }
                if (outlier_node) |bad_id| {
                    sendJson(
                        xt_udp,
                        cfg.director_addr,
                        "{{\"type\":\"actuator_voted\",\"run\":\"{s}\",\"seq\":{d},\"voters\":{d},\"applied\":true,\"outlier\":\"{s}\"," ++
                            "\"output\":{{\"roll\":{d},\"pitch\":{d},\"yaw\":{d},\"throttle\":{d},\"mode\":{d},\"phase\":{d},\"mission_seq\":{d},\"crc32\":{d}}}}}",
                        .{
                            run,
                            m.seq,
                            vote.voters,
                            bad_id,
                            vote.cmd.roll,
                            vote.cmd.pitch,
                            vote.cmd.yaw,
                            vote.cmd.throttle,
                            vote.cmd.mode,
                            vote.cmd.phase,
                            vote.cmd.mission_seq,
                            vote.cmd.crc32,
                        },
                    );
                } else {
                    sendJson(
                        xt_udp,
                        cfg.director_addr,
                        "{{\"type\":\"actuator_voted\",\"run\":\"{s}\",\"seq\":{d},\"voters\":{d},\"applied\":true," ++
                            "\"output\":{{\"roll\":{d},\"pitch\":{d},\"yaw\":{d},\"throttle\":{d},\"mode\":{d},\"phase\":{d},\"mission_seq\":{d},\"crc32\":{d}}}}}",
                        .{
                            run,
                            m.seq,
                            vote.voters,
                            vote.cmd.roll,
                            vote.cmd.pitch,
                            vote.cmd.yaw,
                            vote.cmd.throttle,
                            vote.cmd.mode,
                            vote.cmd.phase,
                            vote.cmd.mission_seq,
                            vote.cmd.crc32,
                        },
                    );
                }
            } else if (vote.voters >= 2) {
                if (outlier_node) |bad_id| {
                    sendJson(
                        xt_udp,
                        cfg.director_addr,
                        "{{\"type\":\"actuator_voted\",\"run\":\"{s}\",\"seq\":{d},\"voters\":{d},\"applied\":false,\"outlier\":\"{s}\"}}",
                        .{ run, m.seq, vote.voters, bad_id },
                    );
                } else {
                    sendJson(
                        xt_udp,
                        cfg.director_addr,
                        "{{\"type\":\"actuator_voted\",\"run\":\"{s}\",\"seq\":{d},\"voters\":{d},\"applied\":false}}",
                        .{ run, m.seq, vote.voters },
                    );
                }
            } else if (outlier_node) |bad_id| {
                sendJson(
                    xt_udp,
                    cfg.director_addr,
                    "{{\"type\":\"actuator_voted\",\"run\":\"{s}\",\"seq\":{d},\"voters\":0,\"applied\":false,\"outlier\":\"{s}\"}}",
                    .{ run, m.seq, bad_id },
                );
            }
            if (!vote.is_outlier) {
                sys.udpSendTo(xt_udp, pkt, cfg.director_addr);
            }
        }

        // 3. Closed-loop 30 Hz wings-level / pull-out emergency PD fail-safe whenever Xt control is stale/absent.
        const control_fresh = if (last_control_ms) |at| (t -| at) < 500 else false;
        if (state.paused) {
            was_paused = true;
            unpaused_grace_until_ms = 0;
            last_control_ms = null;
            failsafe_last_ms = null;
            if (!state.has_crashed) crash_since_ms = null;
        } else {
            if (state.hasCoreFlightState() and was_paused) {
                was_paused = false;
                unpaused_grace_until_ms = t + 500;
            }
            if (ready_to_fly and !control_fresh and t >= unpaused_grace_until_ms and
                state.hasCoreFlightState() and state.attitude_updates > 0 and
                (t -| last_rref_ms) < 2000 and (t -| last_att_ms) < 2000 and
                (failsafe_last_ms == null or (t -| failsafe_last_ms.?) >= 33))
            {
                failsafe_last_ms = t;
                const roll_deg = wrap180(state.roll_deg);
                const roll_cmd = std.math.clamp(-0.025 * roll_deg - 0.008 * state.roll_rate_dps, -0.85, 0.85);
                const pitch_cmd: f32 = if (@abs(roll_deg) >= 60.0)
                    // Unload pitch while rolling wings-level from an inverted/steep bank attitude.
                    std.math.clamp(-0.012 * state.pitch_rate_dps, -0.35, 0.35)
                else blk: {
                    const target_pitch: f32 = if (state.ias_kt < 180.0)
                        -2.0
                    else if (state.pitch_deg < -12.0)
                        10.0
                    else
                        std.math.clamp((9000.0 - state.altFt()) * 0.006, -8.0, 12.0);
                    break :blk std.math.clamp(0.025 * (target_pitch - state.pitch_deg) - 0.012 * state.pitch_rate_dps, -0.75, 0.75);
                };
                const yaw_cmd = std.math.clamp(-0.010 * state.yaw_rate_dps, -0.40, 0.40);
                const thr_cmd: f32 = if (state.ias_kt < 175.0)
                    1.0
                else if (state.pitch_deg < -12.0 or state.ias_kt > 480.0)
                    0.02
                else if (state.ias_kt < 260.0)
                    0.90
                else if (state.ias_kt > 440.0)
                    0.25
                else
                    std.math.clamp(0.62 + (350.0 - state.ias_kt) * 0.008, 0.25, 0.95);
                xp.setYoke(roll_cmd, pitch_cmd, yaw_cmd);
                xp.setThrottle(thr_cmd);
            }
        }

        // 4. Drain X-Plane UDP packets (including non-RREF packets without aborting early),
        //    auto-re-subscribe on >2s RREF stalls/drops, and mirror sim_state to `demo`.
        const prev_att = state.attitude_updates;
        var fields: usize = 0;
        while (xp.recvInto(&state)) |n| {
            fields += n;
        }
        if (fields > 0) {
            last_rref_ms = t;
        }
        if (state.attitude_updates > prev_att) {
            last_att_ms = t;
        }
        const att_silent = (t -| last_att_ms) >= 2000;
        const rref_silent = (t -| last_rref_ms) >= 2000 or att_silent;
        const rref_unhealthy = rrefIsUnhealthy(state, rref_silent);
        if (rref_unhealthy and (t -| last_rref_resub_ms) >= 2000) {
            last_rref_resub_ms = t;
            if (!rref_was_stale) {
                rref_was_stale = true;
                rref_stale_since_ms = t;
            }
            if (rref_silent) {
                state.seen_mask = 0;
                state.crash_seen_mask = 0;
            }
            xp.subscribeDatarefs(cfg.hz);
            xp.setJoystickOverride(true);
            last_override_assert_ms = t;
            sendJson(
                xt_udp,
                cfg.director_addr,
                "{{\"type\":\"rref_stale\",\"stale_ms\":{d}}}",
                .{@max(t -| last_rref_ms, t -| last_att_ms)},
            );
        } else if (!rref_unhealthy and (state.crash_seen_mask & 0x3) != 0x3 and (t -| last_crash_resub_ms) >= 5000) {
            // Core 30 Hz flight datarefs are flowing, so quietly re-subscribe the 2 crash
            // datarefs without tripping rref_stale/rref_recovered ping-pong alerts.
            last_crash_resub_ms = t;
            xp.subscribeCrashDatarefs(cfg.hz);
        }
        if (fields == 0) {
            continue;
        }

        // Boot sequence once X-Plane is live:
        // 1. If X-Plane started unpaused before clusters are ready, pause it briefly (retry >= 4s).
        // 2. Teleport to San Francisco Bay at 9,000 ft / 350 kt (unless --no-teleport).
        // 3. Once teleport has settled and clusters report ready_to_fly, unpause automatically (retry >= 4s).
        if (state.hasPauseState()) {
            if (state.paused) {
                boot_pause_observed = true;
            }
            if (!cfg.resume_live and !ready_to_fly and !state.paused) {
                const boot_retry_ok = if (boot_pause_sent_ms) |at| (t -| at) >= 4000 else true;
                if (boot_retry_ok) {
                    boot_pause_sent_ms = t;
                    xp.togglePause();
                }
            }
            if (!env_applied) {
                env_applied = true;
                applyEnvironment(xp, cfg);
            }
            if (!teleport_done) {
                teleport_done = true;
                teleport_at_ms = t;
                xp.sendPrel(SF_LAT_DEG, SF_LON_DEG, SF_ELE_MTR, SF_PSI_TRU, SF_SPD_MSC);
                xp.retractLandingGear();
                xp.setCircleView();
            }
            if (cfg.resume_live and !resume_unpause_done) {
                if (!state.paused) {
                    resume_unpause_done = true;
                } else {
                    const retry_ok = if (unpause_sent_ms) |at| (t -| at) >= 4000 else true;
                    if (retry_ok) {
                        unpause_sent_ms = t;
                        xp.setJoystickOverride(true);
                        xp.setCircleView();
                        xp.togglePause();
                    }
                }
            } else if (teleport_done and ready_to_fly and !auto_unpaused and (t -| teleport_at_ms) >= 1500) {
                if (!state.paused) {
                    if (boot_pause_sent_ms == null or boot_pause_observed or (t -| boot_pause_sent_ms.?) >= 4000) {
                        auto_unpaused = true;
                    }
                } else {
                    const retry_ok = if (unpause_sent_ms) |at| (t -| at) >= 4000 else true;
                    if (retry_ok) {
                        unpause_sent_ms = t;
                        xp.setCircleView();
                        xp.togglePause();
                    }
                }
            }
        }

        if (!state.hasCoreFlightState()) {
            last_step_ms = null;
            continue;
        }

        if (rref_was_stale and !rref_unhealthy) {
            const outage_ms = t -| rref_stale_since_ms;
            rref_was_stale = false;
            rref_stale_since_ms = 0;
            xp.setJoystickOverride(true);
            last_override_assert_ms = t;
            if (outage_ms >= 10_000) {
                // Prolonged outage (>= 10s) typically means X-Plane restarted unattended:
                // restore weather, time-of-day, physics-visual overlay, and Circle view.
                applyEnvironment(xp, cfg);
            }
            sendJson(xt_udp, cfg.director_addr, "{{\"type\":\"rref_recovered\"}}", .{});
        }

        sendJson(
            xt_udp,
            cfg.director_addr,
            "{{\"type\":\"sim_state\",\"paused\":{s},\"alt_ft\":{d:.2},\"ias_kt\":{d:.2},\"roll_deg\":{d:.2},\"pitch_deg\":{d:.2},\"heading_deg\":{d:.2},\"lat_deg\":{d:.5},\"lon_deg\":{d:.5}}}",
            .{ if (state.paused) "true" else "false", state.altFt(), state.ias_kt, state.roll_deg, state.pitch_deg, state.heading_deg, state.lat_deg, state.lon_deg },
        );

        if (!state.paused and !gear_retracted) {
            gear_retracted = true;
            xp.retractLandingGear();
        }
        if (gear_retract_at_ms) |due| {
            if (!state.paused and t >= due) {
                gear_retract_at_ms = null;
                xp.retractLandingGear();
                xp.setJoystickOverride(true);
                last_override_assert_ms = t;
            }
        }

        // Automatic crash / water-impact recovery reset (>3s sustained crash or onground/low-speed water state,
        // including when X-Plane auto-pauses on crash with has_crashed == true).
        if (ready_to_fly and allow_crash_reset and (!state.paused or state.has_crashed)) {
            const crashed_or_water = state.has_crashed or state.onground_any or
                (state.hasPauseState() and state.attitude_updates > 10 and state.altFt() < 150.0 and state.ias_kt < 120.0);
            if (crashed_or_water) {
                if (crash_since_ms == null) {
                    crash_since_ms = t;
                } else if ((t -| crash_since_ms.?) >= 3000 and cooldownElapsed(t, last_crash_reset_ms, 10_000)) {
                    crash_since_ms = null;
                    last_crash_reset_ms = t;
                    crash_unpause_until_ms = t + 12_000;
                    last_crash_unpause_ms = t;
                    last_override_assert_ms = t;
                    sendJson(
                        xt_udp,
                        cfg.director_addr,
                        "{{\"type\":\"crash_reset\",\"alt_ft\":{d:.1},\"ias_kt\":{d:.1},\"has_crashed\":{s},\"onground\":{s}}}",
                        .{ state.altFt(), state.ias_kt, if (state.has_crashed) "true" else "false", if (state.onground_any) "true" else "false" },
                    );
                    xp.fixAllSystems();
                    xp.setYoke(0.0, 0.0, 0.0);
                    xp.setThrottle(0.62);
                    if (state.paused) xp.togglePause();
                    xp.sendPrel(SF_LAT_DEG, SF_LON_DEG, SF_ELE_MTR, SF_PSI_TRU, SF_SPD_MSC);
                    xp.retractLandingGear();
                    state.has_crashed = false;
                    state.onground_any = false;
                    last_step_ms = null;
                    crash_settle_until_ms = t + 300;
                    unpaused_grace_until_ms = postCrashGraceUntil(t, unpaused_grace_until_ms);
                    failsafe_last_ms = null;
                    gear_retracted = false;
                    gear_retract_at_ms = t + 1000;
                    xp.setJoystickOverride(true);
                    xp.setCircleView();
                }
            } else {
                crash_since_ms = null;
            }
        }

        if (crash_unpause_until_ms > 0) {
            if (!state.paused or t >= crash_unpause_until_ms) {
                crash_unpause_until_ms = 0;
            } else if ((t -| last_crash_unpause_ms) >= 4000) {
                last_crash_unpause_ms = t;
                xp.setJoystickOverride(true);
                last_override_assert_ms = t;
                xp.setCircleView();
                xp.togglePause();
            }
        }

        if (camera_rref_subscribed and !camera_dist_done) {
            if (camera_adjust_start_ms) |start_ms| {
                if ((t -| start_ms) >= 15_000) {
                    camera_dist_done = true;
                    xp.subscribeCameraDatarefs(0);
                    if (state.cameraDistanceM()) |dist_m| {
                        std.debug.print(
                            "[BRIDGE] Circle camera distance timed out at {d:.1}m (target {d:.1}m, steps={d})\n",
                            .{ dist_m, xplane.TARGET_CIRCLE_DIST_M, camera_steps_sent },
                        );
                    }
                }
            }
        }

        if (state.paused or (!cfg.resume_live and !ready_to_fly)) {
            last_step_ms = null;
            if (shouldClearPausedCrashState(state.has_crashed, crash_unpause_until_ms)) {
                gear_retracted = false;
                gear_retract_at_ms = null;
                crash_since_ms = null;
            }
            continue;
        }

        if ((t -| last_override_assert_ms) >= 10_000) {
            last_override_assert_ms = t;
            xp.setJoystickOverride(true);
        }

        // One-time closed-loop startup adjustment of Circle-view camera distance to match live framing.
        if (auto_unpaused and !camera_dist_done) {
            if (!camera_rref_subscribed) {
                camera_rref_subscribed = true;
                camera_adjust_start_ms = t;
                xp.subscribeCameraDatarefs(15);
            } else if (camera_adjust_start_ms) |start_ms| {
                if ((t -| start_ms) >= 500 and state.camera_updates != last_camera_updates) {
                    last_camera_updates = state.camera_updates;
                    if (state.view_type != null and !state.isCircleView()) {
                        camera_settled_since_ms = null;
                        if ((t -| last_circle_retry_ms) >= 500) {
                            last_circle_retry_ms = t;
                            xp.setCircleView();
                        }
                    } else if (state.cameraDistanceM()) |dist_m| {
                        const err_m = xplane.TARGET_CIRCLE_DIST_M - dist_m;
                        if (@abs(err_m) <= xplane.CAMERA_DIST_TOLERANCE_M) {
                            if (camera_settled_since_ms) |since_ms| {
                                if ((t -| since_ms) >= 500) {
                                    camera_dist_done = true;
                                    xp.subscribeCameraDatarefs(0);
                                    std.debug.print(
                                        "[BRIDGE] Circle camera distance settled at {d:.1}m (target {d:.1}m, steps={d})\n",
                                        .{ dist_m, xplane.TARGET_CIRCLE_DIST_M, camera_steps_sent },
                                    );
                                }
                            } else {
                                camera_settled_since_ms = t;
                            }
                        } else {
                            camera_settled_since_ms = null;
                            if (camera_steps_sent >= 150) {
                                camera_dist_done = true;
                                xp.subscribeCameraDatarefs(0);
                                std.debug.print(
                                    "[BRIDGE] Circle camera distance stopped at {d:.1}m (target {d:.1}m, steps={d})\n",
                                    .{ dist_m, xplane.TARGET_CIRCLE_DIST_M, camera_steps_sent },
                                );
                            } else if ((t -| last_camera_step_ms) >= 100) {
                                if (camera_steps_sent > 0 and camera_steps_sent % 10 == 0) {
                                    if (camera_checkpoint_dist_m) |prev_dist| {
                                        if (@abs(dist_m - prev_dist) < 0.05) {
                                            camera_stall_checks += 1;
                                            if (camera_stall_checks >= 3) {
                                                camera_dist_done = true;
                                                xp.subscribeCameraDatarefs(0);
                                                std.debug.print(
                                                    "[BRIDGE] Circle camera distance stalled at {d:.1}m (target {d:.1}m, steps={d})\n",
                                                    .{ dist_m, xplane.TARGET_CIRCLE_DIST_M, camera_steps_sent },
                                                );
                                            }
                                        } else {
                                            camera_stall_checks = 0;
                                        }
                                    }
                                    camera_checkpoint_dist_m = dist_m;
                                }
                                if (!camera_dist_done) {
                                    if (camera_checkpoint_dist_m == null) camera_checkpoint_dist_m = dist_m;
                                    last_camera_step_ms = t;
                                    camera_steps_sent += 1;
                                    const fast = @abs(err_m) > 4.0;
                                    if (err_m > 0) xp.dollyCameraBack(fast) else xp.dollyCameraForward(fast);
                                }
                            }
                        }
                    }
                }
            }
        }

        // Capture each active tank's initial fuel mass and top up every 30s so long demos never run dry.
        for (0..xplane.FUEL_TANK_COUNT) |ti| {
            const kg = state.fuel_kg[ti];
            if (std.math.isFinite(kg) and kg > target_fuel_kg[ti] and kg < 100_000.0) {
                target_fuel_kg[ti] = kg;
            }
        }
        if ((t -| last_refuel_ms) >= 30_000) {
            last_refuel_ms = t;
            xp.topUpFuel(target_fuel_kg);
        }

        // In --time daylight mode, let June 21 progress naturally from 7:00 AM PDT to 8:20 PM PDT
        // (13h 20m of continuous daylight), then jump smoothly back to 7:00 AM PDT with no pause/reload.
        if (cfg.time_mode == .daylight) {
            if (state.zulu_time_sec) |zulu_sec| {
                if (xplane.isOutsideSfDaylight(zulu_sec) and cooldownElapsed(t, last_daylight_wrap_ms, 5_000)) {
                    last_daylight_wrap_ms = t;
                    xp.setTimeOfDay(xplane.SF_DAYLIGHT_START_UTC_SEC, xplane.SF_DAYLIGHT_DATE_DAYS);
                    std.debug.print("[BRIDGE] Daylight cycle wrap: 8:20 PM PDT -> 7:00 AM PDT (June 21)\n", .{});
                }
            }
        }

        // Ignore 1 Hz fuel/clock-only packets; step Xt only on 30 Hz flight-model packets,
        // and hold IMU fanout briefly during PREL crash-reset relocation.
        if (state.attitude_updates == prev_att) continue;
        if (t < crash_settle_until_ms) {
            last_step_ms = null;
            continue;
        }

        const default_dt_s: f32 = 1.0 / @as(f32, @floatFromInt(@max(cfg.hz, 1)));
        const wall_dt_s: f32 = if (last_step_ms) |prev|
            @as(f32, @floatFromInt(@max(t -| prev, 1))) / 1000.0
        else
            default_dt_s;
        last_step_ms = t;
        const sim_scale: f32 = if (state.sim_speed_actual > 0.05)
            std.math.clamp(state.sim_speed_actual, 0.05, 2.0)
        else
            1.0;
        const dt_s: f32 = std.math.clamp(wall_dt_s * sim_scale, 0.005, 0.25);
        tick += 1;

        const bad_node = corrupt_node_buf[0..corrupt_node_len];
        const bad_crc_node = corrupt_crc_node_buf[0..corrupt_crc_node_len];
        for (NODE_IDS, 0..) |id, idx| {
            const corrupt = bad_node.len > 0 and std.mem.eql(u8, bad_node, id);
            const corrupt_crc = bad_crc_node.len > 0 and std.mem.eql(u8, bad_crc_node, id);
            sendImu(xt_udp, cfg.xt_addrs[idx], tick, dt_s, state, corrupt, corrupt_crc);
        }
    }
}

test "buildImuSample clamps extreme X-Plane telemetry and injects relative +90 deg roll spike" {
    const st: xplane.FlightState = .{
        .roll_deg = 70.0,
        .pitch_deg = 210.0,
        .heading_deg = 375.0,
        .roll_rate_dps = 1500.0,
        .pitch_rate_dps = -1500.0,
        .yaw_rate_dps = 2000.0,
        .ias_kt = 1500.0,
        .alt_m = 40_000.0,
        .vsi_fpm = 90_000.0,
        .lat_deg = 95.0,
        .lon_deg = -190.0,
    };
    const clean = buildImuSample(st, false, false);
    try std.testing.expectApproxEqAbs(@as(f32, 70.0), clean.roll_deg, 1e-3);
    try std.testing.expectApproxEqAbs(@as(f32, 180.0), clean.pitch_deg, 1e-3);
    try std.testing.expectApproxEqAbs(@as(f32, 15.0), clean.heading_deg, 1e-3);
    try std.testing.expectApproxEqAbs(@as(f32, 999.0), clean.roll_rate_dps, 1e-3);
    try std.testing.expectApproxEqAbs(@as(f32, -999.0), clean.pitch_rate_dps, 1e-3);
    try std.testing.expectApproxEqAbs(@as(f32, 999.0), clean.yaw_rate_dps, 1e-3);
    try std.testing.expectApproxEqAbs(@as(f32, 1200.0), clean.ias_kt, 1e-3);
    try std.testing.expectApproxEqAbs(@as(f32, 100000.0), clean.alt_ft, 1e-3);
    try std.testing.expectApproxEqAbs(@as(f32, 59000.0), clean.vsi_fpm, 1e-3);
    try std.testing.expectApproxEqAbs(@as(f32, 90.0), clean.lat_deg, 1e-3);
    try std.testing.expectApproxEqAbs(@as(f32, -180.0), clean.lon_deg, 1e-3);

    // At 70 deg bank, corrupt_spike must be +90 deg relative (160 deg), not hardcoded 90 deg.
    var st_spike = st;
    st_spike.roll_rate_dps = 10.0;
    const spiked = buildImuSample(st_spike, true, false);
    try std.testing.expectApproxEqAbs(@as(f32, 160.0), spiked.roll_deg, 1e-3);
    try std.testing.expectApproxEqAbs(@as(f32, 130.0), spiked.roll_rate_dps, 1e-3);

    // CRC corruption flips exactly 1 bit relative to clean CRC.
    const bad_crc = buildImuSample(st, false, true);
    try std.testing.expectEqual(clean.crc32 ^ 1, bad_crc.crc32);
}

test "rrefIsUnhealthy ignores missing crash datarefs when core flight telemetry is live" {
    var st: xplane.FlightState = .{
        .seen_mask = xplane.CORE_FLIGHT_SEEN_MASK,
        .crash_seen_mask = 0,
    };
    try std.testing.expect(!rrefIsUnhealthy(st, false));
    try std.testing.expect(rrefIsUnhealthy(st, true));

    st.seen_mask = 0;
    try std.testing.expect(rrefIsUnhealthy(st, false));

    try std.testing.expect(cooldownElapsed(2_000, 0, 10_000));
    try std.testing.expect(!cooldownElapsed(8_000, 2_000, 10_000));
    try std.testing.expect(cooldownElapsed(12_000, 2_000, 10_000));
}

test "crash reset helpers hold actuator writes and extend failsafe grace window" {
    try std.testing.expect(!shouldApplyActuator(true, 1_000, 0));
    try std.testing.expect(!shouldApplyActuator(false, 1_299, 1_300));
    try std.testing.expect(shouldApplyActuator(false, 1_300, 1_300));

    try std.testing.expectEqual(@as(u64, 1_500), postCrashGraceUntil(1_000, 0));
    try std.testing.expectEqual(@as(u64, 1_900), postCrashGraceUntil(1_000, 1_900));

    try std.testing.expect(!shouldClearPausedCrashState(true, 0));
    try std.testing.expect(!shouldClearPausedCrashState(false, 12_000));
    try std.testing.expect(shouldClearPausedCrashState(false, 0));
}
