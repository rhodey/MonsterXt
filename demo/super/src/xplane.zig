const std = @import("std");
const sys = @import("sys.zig");

pub const DEFAULT_ADDR = sys.SockAddrV4{ .ip = .{ 127, 0, 0, 1 }, .port = 49000 };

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
    "sim/time/total_flight_time_sec", // 14: simulation flight time (seconds, slows with FPS)
};

/// Slow (1 Hz) fuel-tank datarefs used to snapshot initial fuel distribution and keep tanks topped up.
pub const FUEL_TANK_COUNT: usize = 9;
pub const FUEL_BASE_INDEX: i32 = 15;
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
    flight_time_s: f32 = 0,
    fuel_kg: [FUEL_TANK_COUNT]f32 = @splat(0),
    seen_mask: u32 = 0,

    pub fn altFt(self: FlightState) f32 {
        return self.alt_m * 3.28084;
    }

    pub fn apply(self: *FlightState, index: i32, value: f32) void {
        if (index >= FUEL_BASE_INDEX and index < FUEL_BASE_INDEX + @as(i32, @intCast(FUEL_TANK_COUNT))) {
            const tank: usize = @intCast(index - FUEL_BASE_INDEX);
            self.fuel_kg[tank] = value;
            return;
        }
        if (index < 0 or index >= SIM_DATAREFS.len) return;
        const u: u5 = @intCast(index);
        self.seen_mask |= (@as(u32, 1) << u);
        switch (index) {
            0 => self.roll_deg = value,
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
            14 => self.flight_time_s = value,
            else => {},
        }
    }
};

pub const XPlaneUdp = struct {
    fd: sys.fd_t,
    target: sys.SockAddrV4,

    pub fn open(target: sys.SockAddrV4) !XPlaneUdp {
        const fd = try sys.udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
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
        const fuel_hz: i32 = if (freq_hz > 0) 1 else 0;
        for (FUEL_DATAREFS, 0..) |dref, i| {
            self.sendRref(FUEL_BASE_INDEX + @as(i32, @intCast(i)), fuel_hz, dref);
        }
    }

    pub fn unsubscribeDatarefs(self: XPlaneUdp) void {
        self.subscribeDatarefs(0);
    }

    pub fn topUpFuel(self: XPlaneUdp, target_kg: [FUEL_TANK_COUNT]f32) void {
        for (FUEL_DATAREFS, 0..) |dref, i| {
            if (target_kg[i] > 1.0) {
                self.sendDref(dref, target_kg[i]);
            }
        }
    }

    /// Write a writable float dataref via DREF.
    pub fn sendDref(self: XPlaneUdp, dataref: []const u8, value: f32) void {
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

    pub fn setYoke(self: XPlaneUdp, roll: f32, pitch: f32, yaw: f32) void {
        self.sendDref("sim/joystick/yoke_roll_ratio", std.math.clamp(roll, -1.0, 1.0));
        self.sendDref("sim/joystick/yoke_pitch_ratio", std.math.clamp(pitch, -1.0, 1.0));
        self.sendDref("sim/joystick/yoke_heading_ratio", std.math.clamp(yaw, -1.0, 1.0));
    }

    pub fn setThrottle(self: XPlaneUdp, throttle: f32) void {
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

    /// Non-blocking receive of one RREF packet. Returns decoded field count (0 if none waiting).
    pub fn recvInto(self: XPlaneUdp, state: *FlightState) usize {
        var buf: [4096]u8 = undefined;
        const pkt = sys.udpRecv(self.fd, &buf) orelse return 0;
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
