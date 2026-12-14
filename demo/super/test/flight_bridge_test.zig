const std = @import("std");
const super = @import("super");
const flight_bridge = super.flight_bridge;
const xplane = super.xplane;

const buildImuSample = flight_bridge.buildImuSample;
const rrefIsUnhealthy = flight_bridge.rrefIsUnhealthy;
const cooldownElapsed = flight_bridge.cooldownElapsed;
const shouldApplyActuator = flight_bridge.shouldApplyActuator;
const postCrashGraceUntil = flight_bridge.postCrashGraceUntil;
const shouldClearPausedCrashState = flight_bridge.shouldClearPausedCrashState;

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
