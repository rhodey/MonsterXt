const std = @import("std");
const sys = @import("sys.zig");

pub const DEFAULT_ADDR = sys.SockAddrV4{ .ip = .{ 127, 0, 0, 1 }, .port = 49000 };
pub const DEFAULT_LOCAL_BIND = sys.SockAddrV4{ .ip = .{ 0, 0, 0, 0 }, .port = 49302 };

pub const WeatherPreset = enum {
    keep,
    clear,
    fair,
    cloudy,
    storm,

    pub fn parse(s: []const u8) !WeatherPreset {
        if (std.mem.eql(u8, s, "keep")) return .keep;
        if (std.mem.eql(u8, s, "clear")) return .clear;
        if (std.mem.eql(u8, s, "fair")) return .fair;
        if (std.mem.eql(u8, s, "cloudy")) return .cloudy;
        if (std.mem.eql(u8, s, "storm")) return .storm;
        return error.InvalidWeatherPreset;
    }

    pub fn name(self: WeatherPreset) []const u8 {
        return switch (self) {
            .keep => "keep",
            .clear => "clear",
            .fair => "fair",
            .cloudy => "cloudy",
            .storm => "storm",
        };
    }
};

/// June 21 (summer solstice) in San Francisco (PDT = UTC-7):
///   Sunrise ~5:48 AM PDT (12:48 UTC), Sunset ~8:35 PM PDT (03:35 UTC next day).
/// Daylight loop runs naturally from 7:00 AM PDT (~13° morning sun) to 8:20 PM PDT
/// (~2° golden sunset) — 13h 20m of real-time daylight — then jumps straight back
/// to 7:00 AM PDT without pausing or reloading scenery.
pub const SF_DAYLIGHT_DATE_DAYS: i32 = 172;
pub const SF_DAYLIGHT_START_UTC_SEC: f32 = 14.0 * 3600.0; // 14:00 UTC = 7:00 AM PDT
pub const SF_DAYLIGHT_END_UTC_SEC: f32 = 3.0 * 3600.0 + 20.0 * 60.0; // 03:20 UTC = 8:20 PM PDT

pub const TimeMode = union(enum) {
    keep,
    daylight,
    fixed: f32,
};

pub fn isOutsideSfDaylight(zulu_sec: f32) bool {
    return zulu_sec >= SF_DAYLIGHT_END_UTC_SEC and zulu_sec < SF_DAYLIGHT_START_UTC_SEC;
}

/// Parse a time-of-day preset (tuned for June 21 SF Bay PDT = UTC-7) or "HH:MM" UTC.
pub fn parseTimeMode(s: []const u8) !TimeMode {
    if (std.mem.eql(u8, s, "keep")) return .keep;
    if (std.mem.eql(u8, s, "daylight")) return .daylight;
    if (std.mem.eql(u8, s, "morning")) return .{ .fixed = 16.0 * 3600.0 }; // ~09:00 PDT
    if (std.mem.eql(u8, s, "noon")) return .{ .fixed = 20.0 * 3600.0 }; // ~13:00 PDT
    if (std.mem.eql(u8, s, "afternoon")) return .{ .fixed = 23.5 * 3600.0 }; // ~16:30 PDT
    if (std.mem.eql(u8, s, "sunset")) return .{ .fixed = 3.0 * 3600.0 }; // ~20:00 PDT
    if (std.mem.eql(u8, s, "night")) return .{ .fixed = 6.0 * 3600.0 }; // ~23:00 PDT
    const colon = std.mem.indexOfScalar(u8, s, ':') orelse return error.InvalidTimeSpec;
    const hh = try std.fmt.parseInt(u32, s[0..colon], 10);
    const mm = try std.fmt.parseInt(u32, s[colon + 1 ..], 10);
    if (hh >= 24 or mm >= 60) return error.InvalidTimeSpec;
    return .{ .fixed = @floatFromInt(hh * 3600 + mm * 60) };
}

/// Ordered X-Plane 12 dataref subscriptions used by the flight bridge.
pub const SIM_DATAREFS = [_][]const u8{
    "sim/flightmodel/position/phi", // 0: roll (deg, + right)
    "sim/flightmodel/position/theta", // 1: pitch (deg, + up)
    "sim/flightmodel/position/psi", // 2: true heading (deg)
    "sim/flightmodel/position/P", // 3: roll rate (deg/s)
    "sim/flightmodel/position/Q", // 4: pitch rate (deg/s)
    "sim/flightmodel/position/R", // 5: yaw rate (deg/s)
    "sim/flightmodel/position/indicated_airspeed", // 6: IAS (knots)
    "sim/flightmodel/position/elevation", // 7: altitude MSL (meters)
    "sim/flightmodel/position/vh_ind_fpm", // 8: vertical speed (fpm)
    "sim/time/paused", // 9: 1.0 when paused
    "sim/cockpit2/controls/yoke_roll_ratio", // 10: roll yoke (-1..1)
    "sim/cockpit2/controls/yoke_pitch_ratio", // 11: pitch yoke (-1..1)
    "sim/cockpit2/controls/yoke_heading_ratio", // 12: rudder (-1..1)
    "sim/cockpit2/engine/actuators/throttle_ratio_all", // 13: throttle (0..1)
    "sim/time/sim_speed_actual_ogl", // 14: actual sim-time/wall-time ratio (accounts for FPS < 19 dilation)
    "sim/flightmodel/position/latitude", // 15: latitude (deg, + North)
    "sim/flightmodel/position/longitude", // 16: longitude (deg, + East)
};

/// Slow (1 Hz) fuel-tank & sim-clock datarefs used to keep tanks topped up and daylight wrapped.
pub const FUEL_TANK_COUNT: usize = 9;
pub const FUEL_BASE_INDEX: i32 = 17;
pub const ZULU_TIME_INDEX: i32 = FUEL_BASE_INDEX + @as(i32, @intCast(FUEL_TANK_COUNT));
pub const FUEL_DATAREFS = [FUEL_TANK_COUNT][]const u8{
    "sim/flightmodel/weight/m_fuel[0]",
    "sim/flightmodel/weight/m_fuel[1]",
    "sim/flightmodel/weight/m_fuel[2]",
    "sim/flightmodel/weight/m_fuel[3]",
    "sim/flightmodel/weight/m_fuel[4]",
    "sim/flightmodel/weight/m_fuel[5]",
    "sim/flightmodel/weight/m_fuel[6]",
    "sim/flightmodel/weight/m_fuel[7]",
    "sim/flightmodel/weight/m_fuel[8]",
};

/// Startup Circle-view camera distance target (meters) matching live demo framing.
pub const TARGET_CIRCLE_DIST_M: f32 = 34.0;
pub const CAMERA_DIST_TOLERANCE_M: f32 = 0.4;

pub const VIEW_TYPE_CIRCLE: i32 = 1018;

pub const CAMERA_DATAREF_COUNT: usize = 7;
pub const CAMERA_BASE_INDEX: i32 = ZULU_TIME_INDEX + 1;
pub const CAMERA_DATAREFS = [CAMERA_DATAREF_COUNT][]const u8{
    "sim/graphics/view/view_x",
    "sim/graphics/view/view_y",
    "sim/graphics/view/view_z",
    "sim/flightmodel/position/local_x",
    "sim/flightmodel/position/local_y",
    "sim/flightmodel/position/local_z",
    "sim/graphics/view/view_type",
};

pub const CRASH_DATAREF_COUNT: usize = 2;
pub const CRASH_BASE_INDEX: i32 = CAMERA_BASE_INDEX + @as(i32, @intCast(CAMERA_DATAREF_COUNT));
pub const CRASH_DATAREFS = [CRASH_DATAREF_COUNT][]const u8{
    "sim/flightmodel2/misc/has_crashed",
    "sim/flightmodel/failures/onground_any",
};

pub const CORE_FLIGHT_SEEN_MASK: u32 = 0x1c3ff;

pub const FlightState = struct {
    roll_deg: f32 = 0,
    pitch_deg: f32 = 0,
    heading_deg: f32 = 0,
    roll_rate_dps: f32 = 0,
    pitch_rate_dps: f32 = 0,
    yaw_rate_dps: f32 = 0,
    ias_kt: f32 = 0,
    alt_m: f32 = 0,
    vsi_fpm: f32 = 0,
    paused: bool = false,
    yoke_roll: f32 = 0,
    yoke_pitch: f32 = 0,
    yoke_yaw: f32 = 0,
    throttle: f32 = 0,
    sim_speed_actual: f32 = 1.0,
    lat_deg: f32 = 0,
    lon_deg: f32 = 0,
    zulu_time_sec: ?f32 = null,
    fuel_kg: [FUEL_TANK_COUNT]f32 = @splat(0),
    camera_pos: [3]f32 = @splat(0),
    aircraft_pos: [3]f32 = @splat(0),
    view_type: ?i32 = null,
    camera_updates: u64 = 0,
    camera_seen_mask: u8 = 0,
    has_crashed: bool = false,
    onground_any: bool = false,
    crash_seen_mask: u8 = 0,
    seen_mask: u32 = 0,
    attitude_updates: u64 = 0,

    pub fn altFt(self: FlightState) f32 {
        return self.alt_m * 3.28084;
    }

    pub fn isCircleView(self: FlightState) bool {
        return (self.view_type orelse -1) == VIEW_TYPE_CIRCLE;
    }

    pub fn cameraDistanceM(self: FlightState) ?f32 {
        if ((self.camera_seen_mask & 0x3f) != 0x3f) return null;
        const dx = self.camera_pos[0] - self.aircraft_pos[0];
        const dy = self.camera_pos[1] - self.aircraft_pos[1];
        const dz = self.camera_pos[2] - self.aircraft_pos[2];
        return @sqrt(dx * dx + dy * dy + dz * dz);
    }

    pub fn hasPauseState(self: FlightState) bool {
        return (self.seen_mask & (@as(u32, 1) << 9)) != 0;
    }

    pub fn hasCoreFlightState(self: FlightState) bool {
        return (self.seen_mask & CORE_FLIGHT_SEEN_MASK) == CORE_FLIGHT_SEEN_MASK;
    }

    pub fn apply(self: *FlightState, index: i32, value: f32) void {
        if (!std.math.isFinite(value)) return;
        if (index >= CRASH_BASE_INDEX and index < CRASH_BASE_INDEX + @as(i32, @intCast(CRASH_DATAREF_COUNT))) {
            const slot: usize = @intCast(index - CRASH_BASE_INDEX);
            self.crash_seen_mask |= (@as(u8, 1) << @as(u3, @intCast(slot)));
            if (slot == 0) {
                self.has_crashed = (value != 0.0);
            } else {
                self.onground_any = (value != 0.0);
            }
            return;
        }
        if (index >= CAMERA_BASE_INDEX and index < CAMERA_BASE_INDEX + @as(i32, @intCast(CAMERA_DATAREF_COUNT))) {
            const slot: usize = @intCast(index - CAMERA_BASE_INDEX);
            self.camera_seen_mask |= (@as(u8, 1) << @as(u3, @intCast(slot)));
            if (slot == 0) {
                self.camera_updates += 1;
            }
            if (slot < 3) {
                self.camera_pos[slot] = value;
            } else if (slot < 6) {
                self.aircraft_pos[slot - 3] = value;
            } else {
                const r64: f64 = @floatCast(@round(value));
                if (r64 >= @as(f64, @floatFromInt(std.math.minInt(i32))) and
                    r64 <= @as(f64, @floatFromInt(std.math.maxInt(i32))))
                {
                    self.view_type = @intFromFloat(r64);
                }
            }
            return;
        }
        if (index == ZULU_TIME_INDEX) {
            self.zulu_time_sec = value;
            return;
        }
        if (index >= FUEL_BASE_INDEX and index < FUEL_BASE_INDEX + @as(i32, @intCast(FUEL_TANK_COUNT))) {
            const tank: usize = @intCast(index - FUEL_BASE_INDEX);
            self.fuel_kg[tank] = value;
            return;
        }
        if (index < 0 or index >= SIM_DATAREFS.len) return;
        const u: u5 = @intCast(index);
        self.seen_mask |= (@as(u32, 1) << u);
        switch (index) {
            0 => {
                self.roll_deg = value;
                self.attitude_updates += 1;
            },
            1 => self.pitch_deg = value,
            2 => self.heading_deg = value,
            3 => self.roll_rate_dps = value,
            4 => self.pitch_rate_dps = value,
            5 => self.yaw_rate_dps = value,
            6 => self.ias_kt = value,
            7 => self.alt_m = value,
            8 => self.vsi_fpm = value,
            9 => self.paused = (value != 0.0),
            10 => self.yoke_roll = value,
            11 => self.yoke_pitch = value,
            12 => self.yoke_yaw = value,
            13 => self.throttle = value,
            14 => self.sim_speed_actual = value,
            15 => self.lat_deg = value,
            16 => self.lon_deg = value,
            else => {},
        }
    }
};

pub const XPlaneUdp = struct {
    fd: sys.fd_t,
    target: sys.SockAddrV4,

    pub fn open(target: sys.SockAddrV4, local_bind: sys.SockAddrV4) !XPlaneUdp {
        const fd = try sys.udpBind(local_bind);
        return .{ .fd = fd, .target = target };
    }

    pub fn close(self: *XPlaneUdp) void {
        sys.closeFd(self.fd);
    }

    /// Subscribe (freq_hz > 0) or unsubscribe (freq_hz == 0) one dataref via RREF.
    pub fn sendRref(self: XPlaneUdp, index: i32, freq_hz: i32, dataref: []const u8) void {
        var buf: [413]u8 = @splat(0);
        @memcpy(buf[0..5], "RREF\x00");
        std.mem.writeInt(i32, buf[5..9], freq_hz, .little);
        std.mem.writeInt(i32, buf[9..13], index, .little);
        const len = @min(dataref.len, 399);
        @memcpy(buf[13 .. 13 + len], dataref[0..len]);
        sys.udpSendTo(self.fd, &buf, self.target);
    }

    pub fn subscribeDatarefs(self: XPlaneUdp, freq_hz: i32) void {
        for (SIM_DATAREFS, 0..) |dref, i| {
            self.sendRref(@intCast(i), freq_hz, dref);
        }
        const slow_hz: i32 = if (freq_hz > 0) 1 else 0;
        for (FUEL_DATAREFS, 0..) |dref, i| {
            self.sendRref(FUEL_BASE_INDEX + @as(i32, @intCast(i)), slow_hz, dref);
        }
        self.sendRref(ZULU_TIME_INDEX, slow_hz, "sim/time/zulu_time_sec");
        self.subscribeCrashDatarefs(freq_hz);
    }

    pub fn subscribeCrashDatarefs(self: XPlaneUdp, freq_hz: i32) void {
        const crash_hz: i32 = if (freq_hz > 0) @min(freq_hz, 4) else 0;
        for (CRASH_DATAREFS, 0..) |dref, i| {
            self.sendRref(CRASH_BASE_INDEX + @as(i32, @intCast(i)), crash_hz, dref);
        }
    }

    pub fn subscribeCameraDatarefs(self: XPlaneUdp, freq_hz: i32) void {
        for (CAMERA_DATAREFS, 0..) |dref, i| {
            self.sendRref(CAMERA_BASE_INDEX + @as(i32, @intCast(i)), freq_hz, dref);
        }
    }

    pub fn unsubscribeDatarefs(self: XPlaneUdp) void {
        self.subscribeDatarefs(0);
        self.subscribeCameraDatarefs(0);
    }

    pub fn topUpFuel(self: XPlaneUdp, target_kg: [FUEL_TANK_COUNT]f32) void {
        for (FUEL_DATAREFS, 0..) |dref, i| {
            if (target_kg[i] > 1.0) {
                self.sendDref(dref, target_kg[i]);
            }
        }
    }

    /// Write a writable finite float dataref via DREF.
    pub fn sendDref(self: XPlaneUdp, dataref: []const u8, value: f32) void {
        if (!std.math.isFinite(value)) return;
        var buf: [509]u8 = @splat(0);
        @memcpy(buf[0..5], "DREF\x00");
        std.mem.writeInt(u32, buf[5..9], @bitCast(value), .little);
        const len = @min(dataref.len, 499);
        @memcpy(buf[9 .. 9 + len], dataref[0..len]);
        sys.udpSendTo(self.fd, &buf, self.target);
    }

    pub fn setJoystickOverride(self: XPlaneUdp, enabled: bool) void {
        self.sendDref("sim/operation/override/override_joystick", if (enabled) 1.0 else 0.0);
    }

    fn clampFinite(v: f32, lo: f32, hi: f32, fallback: f32) f32 {
        if (!std.math.isFinite(v)) return fallback;
        return std.math.clamp(v, lo, hi);
    }

    pub fn setYoke(self: XPlaneUdp, roll: f32, pitch: f32, yaw: f32) void {
        self.sendDref("sim/joystick/yoke_roll_ratio", clampFinite(roll, -1.0, 1.0, 0.0));
        self.sendDref("sim/joystick/yoke_pitch_ratio", clampFinite(pitch, -1.0, 1.0, 0.0));
        self.sendDref("sim/joystick/yoke_heading_ratio", clampFinite(yaw, -1.0, 1.0, 0.0));
    }

    pub fn setThrottle(self: XPlaneUdp, throttle: f32) void {
        if (!std.math.isFinite(throttle)) return;
        self.sendDref("sim/cockpit2/engine/actuators/throttle_ratio_all", std.math.clamp(throttle, 0.0, 1.0));
    }

    /// Trigger a built-in X-Plane command via UDP CMND (e.g. "sim/flight_controls/landing_gear_up").
    pub fn sendCommand(self: XPlaneUdp, cmd: []const u8) void {
        var buf: [256]u8 = @splat(0);
        @memcpy(buf[0..5], "CMND\x00");
        const len = @min(cmd.len, buf.len - 6);
        @memcpy(buf[5 .. 5 + len], cmd[0..len]);
        sys.udpSendTo(self.fd, buf[0 .. 5 + len + 1], self.target);
    }

    pub fn retractLandingGear(self: XPlaneUdp) void {
        self.sendDref("sim/cockpit2/controls/gear_handle_down", 0.0);
        self.sendDref("sim/cockpit/switches/gear_handle_status", 0.0);
        self.sendCommand("sim/flight_controls/landing_gear_up");
    }

    pub fn togglePause(self: XPlaneUdp) void {
        self.sendCommand("sim/operation/pause_toggle");
    }

    pub fn fixAllSystems(self: XPlaneUdp) void {
        self.sendCommand("sim/operation/fix_all_systems");
    }

    /// Set X-Plane's UTC time of day and day of year (disables tracking host clock).
    pub fn setTimeOfDay(self: XPlaneUdp, zulu_sec: f32, local_date_days: i32) void {
        self.sendDref("sim/time/use_system_time", 0.0);
        self.sendDref("sim/time/local_date_days", @floatFromInt(local_date_days));
        self.sendDref("sim/time/zulu_time_sec", zulu_sec);
    }

    /// Set X-Plane 12 regional weather preset (static mode + immediate regen).
    pub fn setWeather(self: XPlaneUdp, preset: WeatherPreset) void {
        if (preset == .keep) return;

        const vis_sm: f32 = switch (preset) {
            .clear => 50.0,
            .fair => 40.0,
            .cloudy => 20.0,
            .storm => 6.0,
            .keep => unreachable,
        };
        const rain: f32 = switch (preset) {
            .storm => 0.6,
            else => 0.0,
        };
        const wind_msc: f32 = switch (preset) {
            .cloudy => 5.0,
            .storm => 12.0,
            else => 0.0,
        };
        const turb: f32 = switch (preset) {
            .cloudy => 0.5,
            .storm => 3.0,
            else => 0.0,
        };
        const c0_type: f32 = switch (preset) {
            .fair => 2.0, // Cumulus
            .cloudy => 2.0,
            .storm => 3.0, // Cumulonimbus
            else => 0.0,
        };
        const c0_cov: f32 = switch (preset) {
            .clear => 0.0,
            .fair => 0.25,
            .cloudy => 0.65,
            .storm => 0.95,
            .keep => unreachable,
        };
        // Keep fair/cloudy bases well above the 8k-14k ft stunt box; storm lowers clouds into it.
        const c0_base_m: f32 = if (preset == .storm) 1800.0 else 6700.0;
        const c0_tops_m: f32 = if (preset == .storm) 9000.0 else 7900.0;

        self.sendDref("sim/weather/region/change_mode", 3.0); // Static
        self.sendDref("sim/weather/region/update_immediately", 1.0);
        self.sendDref("sim/weather/region/visibility_reported_sm", vis_sm);
        self.sendDref("sim/weather/region/rain_percent", rain);

        self.sendDref("sim/weather/region/cloud_type[0]", c0_type);
        self.sendDref("sim/weather/region/cloud_coverage_percent[0]", c0_cov);
        self.sendDref("sim/weather/region/cloud_base_msl_m[0]", c0_base_m);
        self.sendDref("sim/weather/region/cloud_tops_msl_m[0]", c0_tops_m);
        self.sendDref("sim/weather/region/cloud_coverage_percent[1]", 0.0);
        self.sendDref("sim/weather/region/cloud_coverage_percent[2]", 0.0);

        var name_buf: [64]u8 = undefined;
        for (0..13) |i| {
            const w = std.fmt.bufPrint(&name_buf, "sim/weather/region/wind_speed_msc[{d}]", .{i}) catch continue;
            self.sendDref(w, wind_msc);
            const tb = std.fmt.bufPrint(&name_buf, "sim/weather/region/turbulence[{d}]", .{i}) catch continue;
            self.sendDref(tb, turb);
        }
        self.sendCommand("sim/operation/regen_weather");
    }

    /// Set X-Plane's 3D physics/aerodynamic force visualization level (Ctrl+M overlay).
    /// 0 = off, 1 = element forces, 2 = streamlines, 3+ = wake/other views.
    pub fn setPhysicsVisual(self: XPlaneUdp, level: u32) void {
        self.sendDref("sim/graphics/view/visibility_math_level", @floatFromInt(level));
    }

    /// Switch camera to 3rd-person external Circle view (Shift+4).
    pub fn setCircleView(self: XPlaneUdp) void {
        self.sendCommand("sim/view/circle");
    }

    /// Move external Circle camera farther from (backward) or closer to (forward) aircraft.
    pub fn dollyCameraBack(self: XPlaneUdp, fast: bool) void {
        self.sendCommand(if (fast) "sim/general/backward_fast" else "sim/general/backward");
    }

    pub fn dollyCameraForward(self: XPlaneUdp, fast: bool) void {
        self.sendCommand(if (fast) "sim/general/forward_fast" else "sim/general/forward");
    }

    /// Relocate user aircraft (p_idx=0) via X-Plane 12 PREL (loc_specify_lle = 6),
    /// keeping X-Plane's flight physics active.
    pub fn sendPrel(
        self: XPlaneUdp,
        lat_deg: f64,
        lon_deg: f64,
        ele_mtr: f64,
        psi_tru: f64,
        spd_msc: f64,
    ) void {
        const pkt = encodePrelPacket(lat_deg, lon_deg, ele_mtr, psi_tru, spd_msc);
        sys.udpSendTo(self.fd, &pkt, self.target);
    }

    /// Non-blocking receive of one UDP packet.
    /// Returns null when the socket queue is empty, or decoded field count (0 for non-RREF packets).
    pub fn recvInto(self: XPlaneUdp, state: *FlightState) ?usize {
        var buf: [4096]u8 = undefined;
        const pkt = sys.udpRecv(self.fd, &buf) orelse return null;
        return decodeRrefPacket(pkt, state);
    }
};

pub fn decodeRrefPacket(pkt: []const u8, state: *FlightState) usize {
    if (pkt.len < 5 or !std.mem.eql(u8, pkt[0..4], "RREF")) return 0;
    var count: usize = 0;
    var off: usize = 5;
    while (off + 8 <= pkt.len) : (off += 8) {
        const index = std.mem.readInt(i32, pkt[off..][0..4], .little);
        const bits = std.mem.readInt(u32, pkt[off + 4 ..][0..4], .little);
        const value: f32 = @bitCast(bits);
        state.apply(index, value);
        count += 1;
    }
    return count;
}

pub fn encodePrelPacket(
    lat_deg: f64,
    lon_deg: f64,
    ele_mtr: f64,
    psi_tru: f64,
    spd_msc: f64,
) [69]u8 {
    var buf: [69]u8 = @splat(0);
    @memcpy(buf[0..5], "PREL\x00");
    std.mem.writeInt(i32, buf[5..9], 6, .little); // loc_specify_lle
    std.mem.writeInt(i32, buf[9..13], 0, .little); // p_idx = 0 (user aircraft)
    // buf[13..21]: apt_id[8] = zeros
    // buf[21..25]: apt_rwy_idx = 0
    // buf[25..29]: apt_rwy_dir = 0
    std.mem.writeInt(u64, buf[29..37], @bitCast(lat_deg), .little);
    std.mem.writeInt(u64, buf[37..45], @bitCast(lon_deg), .little);
    std.mem.writeInt(u64, buf[45..53], @bitCast(ele_mtr), .little);
    std.mem.writeInt(u64, buf[53..61], @bitCast(psi_tru), .little);
    std.mem.writeInt(u64, buf[61..69], @bitCast(spd_msc), .little);
    return buf;
}

test "parse time and weather presets" {
    try std.testing.expectEqual(TimeMode.keep, try parseTimeMode("keep"));
    try std.testing.expectEqual(TimeMode.daylight, try parseTimeMode("daylight"));
    switch (try parseTimeMode("afternoon")) {
        .fixed => |z| try std.testing.expectApproxEqAbs(@as(f32, 84600.0), z, 1e-3),
        else => return error.TestUnexpectedResult,
    }
    switch (try parseTimeMode("14:30")) {
        .fixed => |z| try std.testing.expectApproxEqAbs(@as(f32, 14 * 3600 + 30 * 60), z, 1e-3),
        else => return error.TestUnexpectedResult,
    }
    try std.testing.expectError(error.InvalidTimeSpec, parseTimeMode("25:00"));
    try std.testing.expect(!isOutsideSfDaylight(SF_DAYLIGHT_START_UTC_SEC)); // 7:00 AM PDT
    try std.testing.expect(!isOutsideSfDaylight(20.0 * 3600.0)); // 1:00 PM PDT
    try std.testing.expect(!isOutsideSfDaylight(0.0)); // 5:00 PM PDT (midnight UTC)
    try std.testing.expect(!isOutsideSfDaylight(SF_DAYLIGHT_END_UTC_SEC - 60.0)); // 8:19 PM PDT
    try std.testing.expect(isOutsideSfDaylight(SF_DAYLIGHT_END_UTC_SEC)); // 8:20 PM PDT -> wrap
    try std.testing.expect(isOutsideSfDaylight(9.0 * 3600.0)); // 2:00 AM PDT -> wrap
    try std.testing.expectEqual(WeatherPreset.fair, try WeatherPreset.parse("fair"));
    try std.testing.expectEqual(WeatherPreset.storm, try WeatherPreset.parse("storm"));
    try std.testing.expectError(error.InvalidWeatherPreset, WeatherPreset.parse("tornado"));
}

test "encode PREL packet layout" {
    const pkt = encodePrelPacket(37.8199, -122.4783, 2743.2, 90.0, 180.0);
    try std.testing.expectEqualStrings("PREL\x00", pkt[0..5]);
    try std.testing.expectEqual(@as(i32, 6), std.mem.readInt(i32, pkt[5..9], .little));
    try std.testing.expectEqual(@as(i32, 0), std.mem.readInt(i32, pkt[9..13], .little));
    const lat: f64 = @bitCast(std.mem.readInt(u64, pkt[29..37], .little));
    const lon: f64 = @bitCast(std.mem.readInt(u64, pkt[37..45], .little));
    const ele: f64 = @bitCast(std.mem.readInt(u64, pkt[45..53], .little));
    const psi: f64 = @bitCast(std.mem.readInt(u64, pkt[53..61], .little));
    const spd: f64 = @bitCast(std.mem.readInt(u64, pkt[61..69], .little));
    try std.testing.expectApproxEqAbs(@as(f64, 37.8199), lat, 1e-6);
    try std.testing.expectApproxEqAbs(@as(f64, -122.4783), lon, 1e-6);
    try std.testing.expectApproxEqAbs(@as(f64, 2743.2), ele, 1e-6);
    try std.testing.expectApproxEqAbs(@as(f64, 90.0), psi, 1e-6);
    try std.testing.expectApproxEqAbs(@as(f64, 180.0), spd, 1e-6);
}

test "decode RREF packet updates roll and altitude" {
    var pkt: [5 + 16]u8 = undefined;
    @memcpy(pkt[0..5], "RREF,");
    std.mem.writeInt(i32, pkt[5..9], 0, .little);
    std.mem.writeInt(u32, pkt[9..13], @bitCast(@as(f32, 22.5)), .little);
    std.mem.writeInt(i32, pkt[13..17], 7, .little);
    std.mem.writeInt(u32, pkt[17..21], @bitCast(@as(f32, 3048.0)), .little);

    var st: FlightState = .{};
    try std.testing.expectEqual(@as(usize, 2), decodeRrefPacket(&pkt, &st));
    try std.testing.expectApproxEqAbs(@as(f32, 22.5), st.roll_deg, 0.001);
    try std.testing.expectApproxEqAbs(@as(f32, 10000.0), st.altFt(), 1.0);
}

test "decode RREF packet computes cameraDistanceM once all 6 camera datarefs arrive" {
    var st: FlightState = .{};
    try std.testing.expectEqual(@as(?f32, null), st.cameraDistanceM());
    try std.testing.expect(!st.isCircleView());
    try std.testing.expectEqual(@as(u64, 0), st.camera_updates);

    var pkt_partial: [5 + 3 * 8]u8 = undefined;
    @memcpy(pkt_partial[0..5], "RREF,");
    const cam_vals = [3]f32{ 100.0, 200.0, 335.8 };
    for (cam_vals, 0..) |v, idx| {
        const off = 5 + idx * 8;
        std.mem.writeInt(i32, pkt_partial[off..][0..4], CAMERA_BASE_INDEX + @as(i32, @intCast(idx)), .little);
        std.mem.writeInt(u32, pkt_partial[off + 4 ..][0..4], @bitCast(v), .little);
    }
    try std.testing.expectEqual(@as(usize, 3), decodeRrefPacket(&pkt_partial, &st));
    try std.testing.expectEqual(@as(u64, 1), st.camera_updates);
    try std.testing.expectEqual(@as(?f32, null), st.cameraDistanceM());

    var pkt_acf: [5 + 3 * 8]u8 = undefined;
    @memcpy(pkt_acf[0..5], "RREF,");
    const acf_vals = [3]f32{ 100.0, 200.0, 300.0 };
    for (acf_vals, 0..) |v, idx| {
        const off = 5 + idx * 8;
        std.mem.writeInt(i32, pkt_acf[off..][0..4], CAMERA_BASE_INDEX + 3 + @as(i32, @intCast(idx)), .little);
        std.mem.writeInt(u32, pkt_acf[off + 4 ..][0..4], @bitCast(v), .little);
    }
    try std.testing.expectEqual(@as(usize, 3), decodeRrefPacket(&pkt_acf, &st));
    try std.testing.expectApproxEqAbs(@as(f32, 35.8), st.cameraDistanceM().?, 0.01);

    var pkt_view: [5 + 8]u8 = undefined;
    @memcpy(pkt_view[0..5], "RREF,");
    std.mem.writeInt(i32, pkt_view[5..9], CAMERA_BASE_INDEX + 6, .little);
    std.mem.writeInt(u32, pkt_view[9..13], @bitCast(@as(f32, 1018.0)), .little);
    try std.testing.expectEqual(@as(usize, 1), decodeRrefPacket(&pkt_view, &st));
    try std.testing.expect(st.isCircleView());
}

test "FlightState rejects NaN/Inf and out-of-range view_type, and decodes crash datarefs" {
    var st: FlightState = .{};
    st.apply(0, std.math.nan(f32));
    st.apply(6, std.math.inf(f32));
    st.apply(CAMERA_BASE_INDEX + 6, 1.0e20);
    st.apply(CAMERA_BASE_INDEX + 6, @as(f32, @floatFromInt(std.math.maxInt(i32))));
    try std.testing.expectEqual(@as(u32, 0), st.seen_mask);
    try std.testing.expectEqual(@as(?i32, null), st.view_type);

    st.apply(CAMERA_BASE_INDEX + 6, @as(f32, @floatFromInt(std.math.minInt(i32))));
    try std.testing.expectEqual(@as(?i32, std.math.minInt(i32)), st.view_type);
    st.apply(CAMERA_BASE_INDEX + 6, 1018.0);
    try std.testing.expectEqual(@as(?i32, 1018), st.view_type);

    st.apply(CRASH_BASE_INDEX, 1.0);
    st.apply(CRASH_BASE_INDEX + 1, 1.0);
    try std.testing.expect(st.has_crashed);
    try std.testing.expect(st.onground_any);
    try std.testing.expectEqual(@as(u8, 0x3), st.crash_seen_mask);
}

test "FlightState.hasCoreFlightState requires all core 30 Hz datarefs" {
    var st: FlightState = .{};
    try std.testing.expect(!st.hasPauseState());
    try std.testing.expect(!st.hasCoreFlightState());

    // Partial arrival (only phi and paused) must not count as core flight state.
    st.apply(0, 1.0);
    st.apply(9, 0.0);
    try std.testing.expect(st.hasPauseState());
    try std.testing.expect(!st.hasCoreFlightState());

    // Apply remaining core datarefs (0..9 and 14..16).
    for ([_]i32{ 1, 2, 3, 4, 5, 6, 7, 8, 14, 15, 16 }) |idx| {
        st.apply(idx, 1.0);
    }
    try std.testing.expect(st.hasCoreFlightState());
}

test "recvInto returns null when empty and 0 on non-RREF packet before decoding next RREF" {
    const rx_fd = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    defer sys.closeFd(rx_fd);
    var sa: std.posix.sockaddr.in = undefined;
    var slen: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.in);
    try std.testing.expectEqual(@as(c_int, 0), std.c.getsockname(rx_fd, @ptrCast(&sa), &slen));
    const port = std.mem.bigToNative(u16, sa.port);

    const tx_fd = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    defer sys.closeFd(tx_fd);
    const dest: sys.SockAddrV4 = .{ .ip = .{ 127, 0, 0, 1 }, .port = port };

    var pkt_rref: [5 + 8]u8 = undefined;
    @memcpy(pkt_rref[0..5], "RREF,");
    std.mem.writeInt(i32, pkt_rref[5..9], 6, .little);
    std.mem.writeInt(u32, pkt_rref[9..13], @bitCast(@as(f32, 355.0)), .little);

    sys.udpSendTo(tx_fd, "NOOP!", dest);
    sys.udpSendTo(tx_fd, &pkt_rref, dest);
    sys.sleepMs(2);

    const xp: XPlaneUdp = .{ .fd = rx_fd, .target = dest };
    var st: FlightState = .{};
    try std.testing.expectEqual(@as(?usize, 0), xp.recvInto(&st));
    try std.testing.expectEqual(@as(?usize, 1), xp.recvInto(&st));
    try std.testing.expectEqual(@as(?usize, null), xp.recvInto(&st));
    try std.testing.expectApproxEqAbs(@as(f32, 355.0), st.ias_kt, 0.01);
}

test "XPlaneUdp.open binds explicit local port and ephemeral port" {
    var xp_eph = try XPlaneUdp.open(DEFAULT_ADDR, .{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    defer xp_eph.close();

    var sa: std.posix.sockaddr.in = undefined;
    var slen: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.in);
    try std.testing.expectEqual(@as(c_int, 0), std.c.getsockname(xp_eph.fd, @ptrCast(&sa), &slen));
    const port = std.mem.bigToNative(u16, sa.port);
    try std.testing.expect(port > 0);
    xp_eph.close();
    xp_eph.fd = -1;

    var xp_fixed = try XPlaneUdp.open(DEFAULT_ADDR, .{ .ip = .{ 127, 0, 0, 1 }, .port = port });
    defer xp_fixed.close();
    var sa2: std.posix.sockaddr.in = undefined;
    var slen2: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.in);
    try std.testing.expectEqual(@as(c_int, 0), std.c.getsockname(xp_fixed.fd, @ptrCast(&sa2), &slen2));
    try std.testing.expectEqual(port, std.mem.bigToNative(u16, sa2.port));
}
