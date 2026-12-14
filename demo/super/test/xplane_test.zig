const std = @import("std");
const super = @import("super");
const xplane = super.xplane;
const sys = super.sys;

const TimeMode = xplane.TimeMode;
const parseTimeMode = xplane.parseTimeMode;
const isOutsideSfDaylight = xplane.isOutsideSfDaylight;
const SF_DAYLIGHT_START_UTC_SEC = xplane.SF_DAYLIGHT_START_UTC_SEC;
const SF_DAYLIGHT_END_UTC_SEC = xplane.SF_DAYLIGHT_END_UTC_SEC;
const WeatherPreset = xplane.WeatherPreset;
const encodePrelPacket = xplane.encodePrelPacket;
const FlightState = xplane.FlightState;
const decodeRrefPacket = xplane.decodeRrefPacket;
const CAMERA_BASE_INDEX = xplane.CAMERA_BASE_INDEX;
const CRASH_BASE_INDEX = xplane.CRASH_BASE_INDEX;
const XPlaneUdp = xplane.XPlaneUdp;
const DEFAULT_ADDR = xplane.DEFAULT_ADDR;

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
