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
    director_addr: sys.SockAddrV4 = .{ .ip = .{ 127, 0, 0, 1 }, .port = 49300 },
    xt_addrs: [3]sys.SockAddrV4 = .{
        .{ .ip = .{ 127, 0, 0, 1 }, .port = 49101 },
        .{ .ip = .{ 127, 0, 0, 1 }, .port = 49102 },
        .{ .ip = .{ 127, 0, 0, 1 }, .port = 49103 },
    },
};

fn nodeIndex(id: []const u8) usize {
    if (std.mem.eql(u8, id, "1")) return 0;
    if (std.mem.eql(u8, id, "2")) return 1;
    return 2;
}

fn parseAddrMap(spec: []const u8, out: *[3]sys.SockAddrV4) !void {
    var it = std.mem.splitScalar(u8, spec, ',');
    while (it.next()) |entry| {
        const eq = std.mem.indexOfScalar(u8, entry, '=') orelse return error.InvalidAddrMap;
        const id = entry[0..eq];
        const addr = try sys.SockAddrV4.parse(entry[eq + 1 ..]);
        out[nodeIndex(id)] = addr;
    }
}

fn sendJson(fd: sys.fd_t, dest: sys.SockAddrV4, comptime fmt_str: []const u8, args: anytype) void {
    var buf: [2048]u8 = undefined;
    const msg = std.fmt.bufPrint(&buf, fmt_str, args) catch return;
    sys.udpSendTo(fd, msg, dest);
}

fn sendImu(fd: sys.fd_t, dest: sys.SockAddrV4, tick: u64, dt_s: f32, st: xplane.FlightState, corrupt_spike: bool, corrupt_crc: bool) void {
    const roll: f32 = if (corrupt_spike) 90.0 else st.roll_deg;
    const roll_rate: f32 = if (corrupt_spike) 120.0 else st.roll_rate_dps;
    const alt_ft = st.altFt();
    var crc = voter_mod.imuSampleCrc32(
        roll,
        st.pitch_deg,
        st.heading_deg,
        roll_rate,
        st.pitch_rate_dps,
        st.yaw_rate_dps,
        st.ias_kt,
        alt_ft,
        st.vsi_fpm,
        st.lat_deg,
        st.lon_deg,
    );
    if (corrupt_crc) crc ^= 0x0000_0001;
    sendJson(
        fd,
        dest,
        "{{\"type\":\"imu\",\"tick\":{d},\"dt_s\":{d},\"sample\":{{\"roll_deg\":{d},\"pitch_deg\":{d},\"heading_deg\":{d},\"roll_rate_dps\":{d},\"pitch_rate_dps\":{d},\"yaw_rate_dps\":{d},\"ias_kt\":{d},\"alt_ft\":{d},\"vsi_fpm\":{d},\"lat_deg\":{d},\"lon_deg\":{d},\"crc32\":{d}}}}}",
        .{ tick, dt_s, roll, st.pitch_deg, st.heading_deg, roll_rate, st.pitch_rate_dps, st.yaw_rate_dps, st.ias_kt, alt_ft, st.vsi_fpm, st.lat_deg, st.lon_deg, crc },
    );
}

fn usage() noreturn {
    std.debug.print(
        \\Usage: flight-bridge [options]
        \\  --addr HOST:PORT        X-Plane 12 UDP address (default 127.0.0.1:49000)
        \\  --hz N                  RREF sim dataref frequency in Hz (default 30)
        \\  --xt-bind IP:PORT       UDP bind for Xt super-node events (default 0.0.0.0:49100)
        \\  --ctrl-bind IP:PORT     UDP bind for demo commands like corrupt_imu (default 127.0.0.1:49301)
        \\  --director-addr IP:PORT UDP target of demo director for mirrored events (default 127.0.0.1:49300)
        \\  --xt SPEC               Xt super-node UDP map (default 1=127.0.0.1:49101,...)
        \\  --no-teleport           Skip initial SF Bay PREL teleport
        \\  --resume                Mid-flight respawn: skip teleport, env reset, and boot pause
        \\  --time SPEC             Time of day: daylight|morning|noon|afternoon|sunset|night|keep|HH:MM (UTC, default daylight)
        \\  --weather PRESET        Weather: clear|fair|cloudy|storm|keep (default fair)
        \\  --physics-visual N      X-Plane 3D aero force overlay level (0=off, 1=forces, 2=streamlines, ...)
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
    const alloc = init.gpa;
    const args = try init.minimal.args.toSlice(init.arena.allocator());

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
        } else if (std.mem.eql(u8, a, "--xt-bind")) {
            cfg.xt_bind = try sys.SockAddrV4.parse(next(args, &i));
        } else if (std.mem.eql(u8, a, "--ctrl-bind")) {
            cfg.ctrl_bind = try sys.SockAddrV4.parse(next(args, &i));
        } else if (std.mem.eql(u8, a, "--director-addr")) {
            cfg.director_addr = try sys.SockAddrV4.parse(next(args, &i));
        } else if (std.mem.eql(u8, a, "--xt")) {
            try parseAddrMap(next(args, &i), &cfg.xt_addrs);
        } else if (std.mem.eql(u8, a, "--no-teleport")) {
            cfg.teleport = false;
        } else if (std.mem.eql(u8, a, "--resume")) {
            cfg.resume_live = true;
            cfg.teleport = false;
        } else if (std.mem.eql(u8, a, "--time")) {
            cfg.time_mode = try xplane.parseTimeMode(next(args, &i));
        } else if (std.mem.eql(u8, a, "--weather")) {
            cfg.weather = try xplane.WeatherPreset.parse(next(args, &i));
        } else if (std.mem.eql(u8, a, "--physics-visual")) {
            cfg.physics_visual = try std.fmt.parseInt(u32, next(args, &i), 10);
        } else if (std.mem.eql(u8, a, "-h") or std.mem.eql(u8, a, "--help")) {
            usage();
        } else {
            std.debug.print("unknown flag: {s}\n", .{a});
            usage();
        }
    }

    const xt_udp = try sys.udpBind(cfg.xt_bind);
    defer sys.closeFd(xt_udp);

    const ctrl_udp = try sys.udpBind(cfg.ctrl_bind);
    defer sys.closeFd(ctrl_udp);

    var state: xplane.FlightState = .{};
    var xp = try xplane.XPlaneUdp.open(cfg.xplane_addr);
    defer {
        if (state.hasPauseState() and !state.paused) {
            xp.togglePause();
        }
        xp.setJoystickOverride(false);
        xp.unsubscribeDatarefs();
        xp.close();
    }
    xp.subscribeDatarefs(cfg.hz);
    xp.setJoystickOverride(true);

    var actuator_voter: voter_mod.ActuatorVoter = .{};
    var last_step_ms: ?u64 = null;
    var last_control_ms: ?u64 = null;
    var neutral_sent = false;
    var gear_retracted = false;
    var target_fuel_kg: [xplane.FUEL_TANK_COUNT]f32 = @splat(0);
    var last_refuel_ms: u64 = sys.nowMs();
    var last_daylight_wrap_ms: u64 = 0;
    var tick: u64 = 0;

    var env_applied = cfg.resume_live;
    var teleport_done = !cfg.teleport or cfg.resume_live;
    var teleport_at_ms: u64 = 0;
    var boot_pause_sent = cfg.resume_live;
    var ready_to_fly = cfg.resume_live;
    var auto_unpaused = cfg.resume_live;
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
    var pollfds: [3]posix.pollfd = undefined;
    var last_loop_ms: u64 = sys.nowMs();

    while (!sys.stop_requested.load(.acquire)) {
        pollfds[0] = .{ .fd = xt_udp, .events = posix.POLL.IN, .revents = 0 };
        pollfds[1] = .{ .fd = ctrl_udp, .events = posix.POLL.IN, .revents = 0 };
        pollfds[2] = .{ .fd = xp.fd, .events = posix.POLL.IN, .revents = 0 };
        _ = posix.poll(&pollfds, 10) catch 0;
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
            const CtrlMsg = struct {
                type: []const u8,
                node: ?[]const u8 = null,
                duration_ms: u64 = 4000,
            };
            const parsed = std.json.parseFromSlice(CtrlMsg, alloc, pkt, .{ .ignore_unknown_fields = true }) catch continue;
            defer parsed.deinit();
            if (std.mem.eql(u8, parsed.value.type, "corrupt_imu")) {
                if (parsed.value.node) |n| {
                    const len = @min(n.len, corrupt_node_buf.len);
                    @memcpy(corrupt_node_buf[0..len], n[0..len]);
                    corrupt_node_len = len;
                    corrupt_until_ms = t +| parsed.value.duration_ms;
                }
            } else if (std.mem.eql(u8, parsed.value.type, "corrupt_imu_crc")) {
                if (parsed.value.node) |n| {
                    const len = @min(n.len, corrupt_crc_node_buf.len);
                    @memcpy(corrupt_crc_node_buf[0..len], n[0..len]);
                    corrupt_crc_node_len = len;
                    corrupt_crc_until_ms = t +| parsed.value.duration_ms;
                }
            } else if (std.mem.eql(u8, parsed.value.type, "ready_to_fly")) {
                ready_to_fly = true;
            }
        }

        // 2. Receive Xt super-node messages: 2-of-3 actuator vote before moving X-Plane surfaces + mirror to `demo`.
        while (sys.udpRecv(xt_udp, &udp_buf)) |pkt| {
            sys.udpSendTo(xt_udp, pkt, cfg.director_addr);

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
            const parsed = std.json.parseFromSlice(XtCtrl, alloc, pkt, .{ .ignore_unknown_fields = true }) catch continue;
            defer parsed.deinit();
            const m = parsed.value;
            if (std.mem.eql(u8, m.type, "control")) {
                if (m.output) |out| {
                    const from = m.from orelse continue;
                    const run = m.run orelse continue;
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
                        continue;
                    }
                    if (vote.disagreed and (t -| last_disagree_warn_ms) >= 2000) {
                        last_disagree_warn_ms = t;
                        std.debug.print(
                            "[BRIDGE] ACTUATOR DISAGREE from=xt-{s} :{d} voters={d}/3 — rejected\n",
                            .{ from, m.seq, vote.voters },
                        );
                    }
                    if (vote.apply_now) {
                        last_control_ms = t;
                        neutral_sent = false;
                        if (!state.paused) {
                            xp.setYoke(vote.cmd.roll, vote.cmd.pitch, vote.cmd.yaw);
                            xp.setThrottle(vote.cmd.throttle);
                        }
                    }
                    if (vote.voters >= 2) {
                        sendJson(
                            xt_udp,
                            cfg.director_addr,
                            "{{\"type\":\"actuator_voted\",\"run\":\"{s}\",\"seq\":{d},\"voters\":{d},\"applied\":{s}}}",
                            .{ run, m.seq, vote.voters, if (vote.apply_now) "true" else "false" },
                        );
                    }
                }
            }
        }

        // 3. Fail-safe stick centering if no fresh Xt control arrives for >500ms while flying.
        const control_fresh = if (last_control_ms) |at| (t -| at) < 500 else false;
        if (!state.paused and !control_fresh and last_control_ms != null and !neutral_sent) {
            neutral_sent = true;
            xp.setYoke(0.0, 0.0, 0.0);
            xp.setThrottle(0.60);
        }

        // 4. Drain X-Plane RREF datarefs, fan out 3 IMU streams, and send sim_state snapshot to `demo`.
        const prev_att = state.attitude_updates;
        var fields: usize = 0;
        while (true) {
            const n = xp.recvInto(&state);
            if (n == 0) break;
            fields += n;
        }
        if (fields == 0) continue;

        // Boot sequence once X-Plane is live:
        // 1. If X-Plane started unpaused before clusters are ready, pause it briefly.
        // 2. Teleport to San Francisco Bay at 9,000 ft / 350 kt (unless --no-teleport).
        // 3. Once teleport has settled and clusters report ready_to_fly, unpause automatically.
        if (state.hasPauseState()) {
            if (!ready_to_fly and !state.paused and !boot_pause_sent) {
                boot_pause_sent = true;
                xp.togglePause();
            }
            if (!env_applied) {
                env_applied = true;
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
            if (!teleport_done) {
                teleport_done = true;
                teleport_at_ms = t;
                xp.sendPrel(SF_LAT_DEG, SF_LON_DEG, SF_ELE_MTR, SF_PSI_TRU, SF_SPD_MSC);
                xp.retractLandingGear();
                xp.setCircleView();
            }
            if (teleport_done and ready_to_fly and !auto_unpaused and (t -| teleport_at_ms) >= 1500) {
                if (!state.paused) {
                    auto_unpaused = true;
                } else {
                    const retry_ok = if (unpause_sent_ms) |at| (t -| at) >= 1500 else true;
                    if (retry_ok) {
                        unpause_sent_ms = t;
                        xp.setCircleView();
                        xp.togglePause();
                    }
                }
            }
        }

        sendJson(
            xt_udp,
            cfg.director_addr,
            "{{\"type\":\"sim_state\",\"paused\":{s},\"alt_ft\":{d:.2},\"ias_kt\":{d:.2},\"roll_deg\":{d:.2},\"pitch_deg\":{d:.2},\"heading_deg\":{d:.2},\"lat_deg\":{d:.5},\"lon_deg\":{d:.5}}}",
            .{ if (state.paused) "true" else "false", state.altFt(), state.ias_kt, state.roll_deg, state.pitch_deg, state.heading_deg, state.lat_deg, state.lon_deg },
        );

        if (state.paused) {
            last_step_ms = null;
            gear_retracted = false;
            continue;
        }

        if (!gear_retracted) {
            gear_retracted = true;
            xp.retractLandingGear();
        }

        // One-time closed-loop startup adjustment of Circle-view camera distance to match live framing.
        if (auto_unpaused and !camera_dist_done) {
            if (!camera_rref_subscribed) {
                camera_rref_subscribed = true;
                camera_adjust_start_ms = t;
                xp.subscribeCameraDatarefs(15);
            } else if (camera_adjust_start_ms) |start_ms| {
                if ((t -| start_ms) >= 15_000) {
                    camera_dist_done = true;
                    xp.subscribeCameraDatarefs(0);
                    if (state.cameraDistanceM()) |dist_m| {
                        std.debug.print(
                            "[BRIDGE] Circle camera distance timed out at {d:.1}m (target {d:.1}m, steps={d})\n",
                            .{ dist_m, xplane.TARGET_CIRCLE_DIST_M, camera_steps_sent },
                        );
                    }
                } else if ((t -| start_ms) >= 500 and state.camera_updates != last_camera_updates) {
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
            if (state.fuel_kg[ti] > target_fuel_kg[ti]) {
                target_fuel_kg[ti] = state.fuel_kg[ti];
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
                if (xplane.isOutsideSfDaylight(zulu_sec) and (t -| last_daylight_wrap_ms) >= 5_000) {
                    last_daylight_wrap_ms = t;
                    xp.setTimeOfDay(xplane.SF_DAYLIGHT_START_UTC_SEC, xplane.SF_DAYLIGHT_DATE_DAYS);
                    std.debug.print("[BRIDGE] Daylight cycle wrap: 8:20 PM PDT -> 7:00 AM PDT (June 21)\n", .{});
                }
            }
        }

        // Ignore 1 Hz fuel/clock-only packets; step Xt only on 30 Hz flight-model packets.
        if (state.attitude_updates == prev_att) continue;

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
