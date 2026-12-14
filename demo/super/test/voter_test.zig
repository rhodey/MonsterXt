const std = @import("std");
const super = @import("super");
const voter = super.voter;

const ActuatorCmd = voter.ActuatorCmd;
const ActuatorVoter = voter.ActuatorVoter;
const firstNodeFromMask = voter.firstNodeFromMask;

fn stamped(base: ActuatorCmd) ActuatorCmd {
    var c = base;
    c.crc32 = c.computeCrc32();
    return c;
}

test "2-of-3 voter rejects bad CRC32, rejects rogue outlier, and handles run change" {
    var v: ActuatorVoter = .{};
    const good = stamped(.{ .roll = 0.25, .pitch = -0.10, .yaw = 0.0, .throttle = 0.75, .mode = 1, .phase = 0, .mission_seq = 1 });
    const rogue = stamped(.{ .roll = -1.0, .pitch = -0.10, .yaw = 0.0, .throttle = 0.75, .mode = 1, .phase = 0, .mission_seq = 1 });
    var corrupt = good;
    corrupt.crc32 ^= 0x01;

    // Corrupted CRC32 is rejected outright without entering a bucket.
    const r_bad = v.submit("1", "runA", 10, corrupt);
    try std.testing.expect(r_bad.crc_bad);
    try std.testing.expect(!r_bad.apply_now);

    // 1st valid vote alone (rogue node 1) does NOT apply.
    const r1 = v.submit("1", "runA", 10, rogue);
    try std.testing.expect(!r1.apply_now);
    try std.testing.expectEqual(@as(u8, 1), r1.voters);

    // 2nd vote (honest node 2) disagrees with rogue -> still no quorum.
    const r2 = v.submit("2", "runA", 10, good);
    try std.testing.expect(!r2.apply_now);
    try std.testing.expect(r2.disagreed);
    try std.testing.expectEqual(@as(u8, 1), r2.voters);

    // 3rd vote (honest node 3) matches node 2 -> 2-of-3 quorum reached, applies `good`!
    const r3 = v.submit("3", "runA", 10, good);
    try std.testing.expect(r3.apply_now);
    try std.testing.expect(r3.disagreed);
    try std.testing.expectEqual(@as(u8, 2), r3.voters);
    try std.testing.expectApproxEqAbs(@as(f32, 0.25), r3.cmd.roll, 1e-5);

    // Older seq in same run is ignored even with 2 votes.
    _ = v.submit("2", "runA", 9, good);
    const r_old = v.submit("3", "runA", 9, good);
    try std.testing.expect(!r_old.apply_now);

    // Single rogue node sending future seq 100 cannot block seq 11.
    _ = v.submit("1", "runA", 100, rogue);
    _ = v.submit("2", "runA", 11, good);
    const r11 = v.submit("3", "runA", 11, good);
    try std.testing.expect(r11.apply_now);

    // New run after failover resets seq and applies cleanly at seq 1.
    _ = v.submit("1", "runB", 1, good);
    const r_new = v.submit("3", "runB", 1, good);
    try std.testing.expect(r_new.apply_now);
    try std.testing.expectEqual(@as(u8, 2), r_new.voters);

    // 3rd honest vote on same seq reports 3/3 without re-applying.
    const r_third = v.submit("2", "runB", 1, good);
    try std.testing.expect(!r_third.apply_now);
    try std.testing.expectEqual(@as(u8, 3), r_third.voters);
}

test "voter rejects NaN/Inf, ignores retired runs, and survives >8-slot burst" {
    var v: ActuatorVoter = .{};
    const base = ActuatorCmd{ .roll = 0.1, .pitch = -0.05, .yaw = 0.0, .throttle = 0.7, .mode = 1, .phase = 0, .mission_seq = 1 };
    const good = stamped(base);

    // NaN command with matching CRC is rejected before entering a bucket.
    const nan_cmd = stamped(.{ .roll = std.math.nan(f32), .pitch = 0, .yaw = 0, .throttle = 0.5, .mode = 1, .phase = 0, .mission_seq = 1 });
    const r_nan1 = v.submit("1", "runA", 1, nan_cmd);
    const r_nan2 = v.submit("2", "runA", 1, nan_cmd);
    try std.testing.expect(r_nan1.crc_bad);
    try std.testing.expect(!r_nan2.apply_now);

    // Advance runA -> runB, then verify delayed runA votes are ignored and do not roll back last_run.
    _ = v.submit("1", "runA", 5, good);
    try std.testing.expect(v.submit("2", "runA", 5, good).apply_now);
    _ = v.submit("1", "runB", 1, good);
    try std.testing.expect(v.submit("2", "runB", 1, good).apply_now);
    _ = v.submit("1", "runA", 6, good);
    try std.testing.expect(!v.submit("2", "runA", 6, good).apply_now);

    // Burst of 32 distinct unapplied seqs from node 1 does not evict seq 2..31 when nodes 2 & 3 catch up.
    var s: i64 = 10;
    while (s < 42) : (s += 1) {
        _ = v.submit("1", "runB", s, good);
    }
    const r_apply = v.submit("2", "runB", 10, good);
    try std.testing.expect(r_apply.apply_now);
}

test "voter distinguishes mode/phase/mission_seq and evicts older runs by order" {
    var v: ActuatorVoter = .{};
    const cmd_a = stamped(.{ .roll = 0.1, .pitch = -0.05, .yaw = 0.0, .throttle = 0.7, .mode = 1, .phase = 0, .mission_seq = 1 });
    const cmd_b = stamped(.{ .roll = 0.1, .pitch = -0.05, .yaw = 0.0, .throttle = 0.7, .mode = 2, .phase = 1, .mission_seq = 1 });
    try std.testing.expect(!cmd_a.matches(cmd_b));
    _ = v.submit("1", "runA", 1, cmd_a);
    const r_mismatch = v.submit("2", "runA", 1, cmd_b);
    try std.testing.expect(!r_mismatch.apply_now);
    try std.testing.expectEqual(@as(u8, 1), r_mismatch.voters);

    // Fill rank-2 slots across runB (older order, higher seq=100) and runC (newer order, seq=1).
    var s: i64 = 100;
    while (s < 100 + v.slots.len) : (s += 1) {
        _ = v.submit("1", "runB", s, cmd_a);
    }
    // New runC seq=1 evicts oldest runB entry despite having lower numeric seq (1 < 100).
    _ = v.submit("1", "runC", 1, cmd_a);
    try std.testing.expect(v.submit("2", "runC", 1, cmd_a).apply_now);
}

test "voter accurately attributes outlier regardless of arrival order and rejects out-of-range outputs" {
    var v: ActuatorVoter = .{};
    const good = stamped(.{ .roll = 0.2, .pitch = -0.1, .yaw = 0.0, .throttle = 0.65, .mode = 0, .phase = 0, .mission_seq = 1 });
    const rogue = stamped(.{ .roll = -1.0, .pitch = -0.8, .yaw = 0.0, .throttle = 0.65, .mode = 0, .phase = 0, .mission_seq = 1 });

    // Out-of-range values with valid CRC32 are rejected before entering a bucket.
    const bad_roll = stamped(.{ .roll = 1.5, .pitch = 0.0, .yaw = 0.0, .throttle = 0.5, .mode = 0, .phase = 0, .mission_seq = 1 });
    try std.testing.expect(v.submit("1", "runA", 1, bad_roll).crc_bad);
    const bad_mode = stamped(.{ .roll = 0.0, .pitch = 0.0, .yaw = 0.0, .throttle = 0.5, .mode = 99, .phase = 0, .mission_seq = 1 });
    try std.testing.expect(v.submit("1", "runA", 1, bad_mode).crc_bad);

    // Order 1: Rogue node "1" arrives FIRST, honest "2" second, honest "3" third.
    const o1 = v.submit("1", "runA", 10, rogue);
    try std.testing.expectEqual(@as(u8, 0), o1.outlier_mask);
    try std.testing.expect(!o1.is_outlier);

    const o2 = v.submit("2", "runA", 10, good);
    try std.testing.expect(o2.disagreed);
    try std.testing.expect(!o2.is_outlier);
    try std.testing.expectEqual(@as(u8, 0), o2.outlier_mask);

    const o3 = v.submit("3", "runA", 10, good);
    try std.testing.expect(o3.apply_now);
    try std.testing.expect(!o3.is_outlier);
    try std.testing.expectEqualStrings("1", firstNodeFromMask(o3.outlier_mask).?);

    // Order 2: Honest "2" & "3" form majority FIRST, rogue "1" arrives LAST.
    _ = v.submit("2", "runA", 11, good);
    const m2 = v.submit("3", "runA", 11, good);
    try std.testing.expect(m2.apply_now);
    try std.testing.expectEqual(@as(u8, 0), m2.outlier_mask);

    const m3 = v.submit("1", "runA", 11, rogue);
    try std.testing.expect(!m3.apply_now);
    try std.testing.expect(m3.is_outlier);
    try std.testing.expectEqualStrings("1", firstNodeFromMask(m3.outlier_mask).?);

    // observeAppliedRun retires old run without needing duplicate votes.
    v.observeAppliedRun("runB", 1);
    try std.testing.expect(v.isRetiredRun("runA"));
    try std.testing.expect(!v.isRetiredRun("runB"));

    // retireRun retires a run idempotently without consuming duplicate ring slots and blocks late votes.
    v.retireRun("runB");
    const head_after_first = v.retired_head;
    v.retireRun("runB");
    try std.testing.expectEqual(head_after_first, v.retired_head);
    try std.testing.expect(v.isRetiredRun("runB"));
    _ = v.submit("1", "runB", 5, good);
    try std.testing.expect(!v.submit("2", "runB", 5, good).apply_now);
}
