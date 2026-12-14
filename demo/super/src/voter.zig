const std = @import("std");

pub const ActuatorCmd = struct {
    roll: f32 = 0,
    pitch: f32 = 0,
    yaw: f32 = 0,
    throttle: f32 = 0.6,
    mode: u32 = 0,
    phase: u32 = 0,
    mission_seq: u64 = 0,
    crc32: u32 = 0,

    /// Compute IEEE 802.3 CRC32 over the canonical 32-byte little-endian `struct control_output`
    /// prefix produced by `demo/autopilot/step.c`.
    pub fn computeCrc32(self: ActuatorCmd) u32 {
        var buf: [32]u8 = undefined;
        std.mem.writeInt(u32, buf[0..4], @bitCast(self.roll), .little);
        std.mem.writeInt(u32, buf[4..8], @bitCast(self.pitch), .little);
        std.mem.writeInt(u32, buf[8..12], @bitCast(self.yaw), .little);
        std.mem.writeInt(u32, buf[12..16], @bitCast(self.throttle), .little);
        std.mem.writeInt(u32, buf[16..20], self.mode, .little);
        std.mem.writeInt(u32, buf[20..24], self.phase, .little);
        std.mem.writeInt(u64, buf[24..32], self.mission_seq, .little);
        return std.hash.Crc32.hash(&buf);
    }

    pub fn verifyCrc32(self: ActuatorCmd) bool {
        return self.crc32 == self.computeCrc32();
    }

    pub fn isFinite(self: ActuatorCmd) bool {
        return std.math.isFinite(self.roll) and
            std.math.isFinite(self.pitch) and
            std.math.isFinite(self.yaw) and
            std.math.isFinite(self.throttle);
    }

    pub fn isValid(self: ActuatorCmd) bool {
        return self.isFinite() and
            self.roll >= -1.0 and self.roll <= 1.0 and
            self.pitch >= -1.0 and self.pitch <= 1.0 and
            self.yaw >= -1.0 and self.yaw <= 1.0 and
            self.throttle >= 0.0 and self.throttle <= 1.0 and
            self.mode <= 5 and
            self.phase <= 3;
    }

    pub fn matches(self: ActuatorCmd, other: ActuatorCmd) bool {
        const eps: f32 = 1e-4;
        return self.mode == other.mode and
            self.phase == other.phase and
            self.mission_seq == other.mission_seq and
            @abs(self.roll - other.roll) <= eps and
            @abs(self.pitch - other.pitch) <= eps and
            @abs(self.yaw - other.yaw) <= eps and
            @abs(self.throttle - other.throttle) <= eps;
    }
};

/// Compute IEEE 802.3 CRC32 over the canonical 44-byte little-endian `struct imu_sample`
/// payload expected by `demo/autopilot/step.c`.
pub fn imuSampleCrc32(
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
) u32 {
    var buf: [44]u8 = undefined;
    std.mem.writeInt(u32, buf[0..4], @bitCast(roll_deg), .little);
    std.mem.writeInt(u32, buf[4..8], @bitCast(pitch_deg), .little);
    std.mem.writeInt(u32, buf[8..12], @bitCast(heading_deg), .little);
    std.mem.writeInt(u32, buf[12..16], @bitCast(roll_rate_dps), .little);
    std.mem.writeInt(u32, buf[16..20], @bitCast(pitch_rate_dps), .little);
    std.mem.writeInt(u32, buf[20..24], @bitCast(yaw_rate_dps), .little);
    std.mem.writeInt(u32, buf[24..28], @bitCast(ias_kt), .little);
    std.mem.writeInt(u32, buf[28..32], @bitCast(alt_ft), .little);
    std.mem.writeInt(u32, buf[32..36], @bitCast(vsi_fpm), .little);
    std.mem.writeInt(u32, buf[36..40], @bitCast(lat_deg), .little);
    std.mem.writeInt(u32, buf[40..44], @bitCast(lon_deg), .little);
    return std.hash.Crc32.hash(&buf);
}

/// Compute IEEE 802.3 CRC32 over the canonical 28-byte little-endian `struct command_input`
/// prefix expected by `demo/autopilot/step.c` (`INPUT_KIND_COMMAND = 2`).
pub fn rfCommandCrc32(
    mode: u32,
    mission_seq: u64,
    target_alt_ft: f32,
    target_ias_kt: f32,
    param_deg: f32,
) u32 {
    var buf: [28]u8 = undefined;
    std.mem.writeInt(u32, buf[0..4], 2, .little); // INPUT_KIND_COMMAND = 2
    std.mem.writeInt(u32, buf[4..8], mode, .little);
    std.mem.writeInt(u64, buf[8..16], mission_seq, .little);
    std.mem.writeInt(u32, buf[16..20], @bitCast(target_alt_ft), .little);
    std.mem.writeInt(u32, buf[20..24], @bitCast(target_ias_kt), .little);
    std.mem.writeInt(u32, buf[24..28], @bitCast(param_deg), .little);
    return std.hash.Crc32.hash(&buf);
}

pub const VoteOutcome = struct {
    /// True if the packet failed range/finiteness or step.c output CRC32 check and was rejected outright.
    crc_bad: bool = false,
    /// True only once per (run, seq) when 2 distinct nodes agree AND (run, seq) is newer
    /// than the last applied actuator command.
    apply_now: bool = false,
    /// Current number of agreeing nodes in the submitting node's bucket (1, 2, or 3).
    voters: u8 = 0,
    /// Bitmask of agreeing node indices (bit 0 = node "1", bit 1 = "2", bit 2 = "3").
    voter_mask: u8 = 0,
    /// True if a node sent a conflicting output for this (run, seq).
    disagreed: bool = false,
    /// True if a 2-of-3 majority exists in this slot and the submitting node is NOT in it.
    is_outlier: bool = false,
    /// Bitmask of known dissenting node(s) once a 2-of-3 majority exists in this slot (0 until majority forms).
    outlier_mask: u8 = 0,
    /// Agreed actuator output (valid when `apply_now` is true).
    cmd: ActuatorCmd = .{},
};

pub fn firstNodeFromMask(mask: u8) ?[]const u8 {
    if ((mask & (1 << 0)) != 0) return "1";
    if ((mask & (1 << 1)) != 0) return "2";
    if ((mask & (1 << 2)) != 0) return "3";
    return null;
}

const VoteBucket = struct {
    from_mask: u8 = 0,
    cmd: ActuatorCmd = .{},
};

const SeqSlot = struct {
    used: bool = false,
    applied: bool = false,
    order: u64 = 0,
    run_buf: [32]u8 = undefined,
    run_len: usize = 0,
    seq: i64 = -1,
    seen_mask: u8 = 0,
    buckets: [3]VoteBucket = undefined,
    bucket_count: usize = 0,

    fn matchesKey(self: *const SeqSlot, run: []const u8, seq: i64) bool {
        return self.used and self.seq == seq and std.mem.eql(u8, self.run_buf[0..self.run_len], run);
    }
};

fn nodeBit(from: []const u8) u8 {
    if (std.mem.eql(u8, from, "1")) return 1 << 0;
    if (std.mem.eql(u8, from, "2")) return 1 << 1;
    if (std.mem.eql(u8, from, "3")) return 1 << 2;
    return 0;
}

/// 2-of-3 actuator output voter with end-to-end step.c CRC32 verification.
/// Buffers verified Control messages from all 3 Xt nodes keyed by (run, seq)
/// and releases a command to the flight surfaces only once 2 distinct nodes agree.
pub const ActuatorVoter = struct {
    slots: [64]SeqSlot = @splat(.{}),
    next_order: u64 = 1,
    last_run_buf: [32]u8 = @splat(0),
    last_run_len: usize = 0,
    last_seq: i64 = -1,
    retired_runs: [16][32]u8 = @splat(@splat(0)),
    retired_run_lens: [16]u8 = @splat(0),
    retired_head: usize = 0,

    pub fn isRetiredRun(self: *const ActuatorVoter, run: []const u8) bool {
        for (self.retired_run_lens, 0..) |len, idx| {
            if (len == run.len and std.mem.eql(u8, self.retired_runs[idx][0..len], run)) {
                return true;
            }
        }
        return false;
    }

    pub fn retireRun(self: *ActuatorVoter, run: []const u8) void {
        if (run.len == 0 or run.len > 32 or self.isRetiredRun(run)) return;
        const idx = self.retired_head;
        @memcpy(self.retired_runs[idx][0..run.len], run);
        self.retired_run_lens[idx] = @intCast(run.len);
        self.retired_head = (self.retired_head + 1) % self.retired_runs.len;
    }

    fn retireCurrentRun(self: *ActuatorVoter) void {
        self.retireRun(self.last_run_buf[0..self.last_run_len]);
    }

    /// Record an authoritative applied `(run, seq)` observed from `flight-bridge` so
    /// `isRetiredRun()` stays aligned without running a duplicate voter in `demo`.
    pub fn observeAppliedRun(self: *ActuatorVoter, run: []const u8, seq: i64) void {
        if (run.len == 0 or run.len > 32 or seq < 0) return;
        if (self.isRetiredRun(run)) return;
        const same_run = self.last_run_len > 0 and std.mem.eql(u8, self.last_run_buf[0..self.last_run_len], run);
        if (!same_run) {
            self.retireCurrentRun();
            @memcpy(self.last_run_buf[0..run.len], run);
            self.last_run_len = run.len;
            self.last_seq = seq;
        } else if (seq > self.last_seq) {
            self.last_seq = seq;
        }
    }

    pub fn submit(self: *ActuatorVoter, from: []const u8, run: []const u8, seq: i64, cmd: ActuatorCmd) VoteOutcome {
        const bit = nodeBit(from);
        if (bit == 0 or run.len == 0 or run.len > 32 or seq < 0) return .{};

        if (!cmd.isValid()) return .{ .crc_bad = true };

        // End-to-end CRC32 check generated inside step.c before accepting any vote.
        if (!cmd.verifyCrc32()) {
            return .{ .crc_bad = true };
        }

        if (self.isRetiredRun(run)) {
            return .{};
        }
        const same_run = self.last_run_len > 0 and std.mem.eql(u8, self.last_run_buf[0..self.last_run_len], run);
        if (same_run and seq < self.last_seq) {
            return .{};
        }

        const allow_alloc = !(same_run and seq == self.last_seq);
        const slot = self.findOrAllocSlot(run, seq, allow_alloc) orelse return .{};

        // Ignore duplicate vote from the same node on the same (run, seq).
        if ((slot.seen_mask & bit) != 0) {
            return .{};
        }
        slot.seen_mask |= bit;

        // Place vote into a matching bucket or create a new bucket (disagreement!).
        var chosen: usize = 0;
        var found = false;
        for (slot.buckets[0..slot.bucket_count], 0..) |*b, idx| {
            if (b.cmd.matches(cmd)) {
                b.from_mask |= bit;
                chosen = idx;
                found = true;
                break;
            }
        }
        if (!found and slot.bucket_count < slot.buckets.len) {
            chosen = slot.bucket_count;
            slot.buckets[chosen] = .{ .from_mask = bit, .cmd = cmd };
            slot.bucket_count += 1;
        }

        const bucket = slot.buckets[chosen];
        const voters: u8 = @popCount(bucket.from_mask);
        const disagreed = slot.bucket_count > 1;
        var majority_idx: ?usize = null;
        for (slot.buckets[0..slot.bucket_count], 0..) |b, idx| {
            if (@popCount(b.from_mask) >= 2) {
                majority_idx = idx;
                break;
            }
        }
        var outlier_mask: u8 = 0;
        var is_outlier = false;
        if (majority_idx) |maj| {
            for (slot.buckets[0..slot.bucket_count], 0..) |b, idx| {
                if (idx != maj) outlier_mask |= b.from_mask;
            }
            is_outlier = (chosen != maj);
        }

        var out = VoteOutcome{
            .voters = voters,
            .voter_mask = bucket.from_mask,
            .disagreed = disagreed,
            .is_outlier = is_outlier,
            .outlier_mask = outlier_mask,
            .cmd = bucket.cmd,
        };

        if (voters >= 2 and !slot.applied) {
            if (!same_run or seq > self.last_seq) {
                if (!same_run) self.retireCurrentRun();
                slot.applied = true;
                @memcpy(self.last_run_buf[0..run.len], run);
                self.last_run_len = run.len;
                self.last_seq = seq;
                out.apply_now = true;
            }
        }
        return out;
    }

    fn slotPriorityRank(self: *const ActuatorVoter, s: *const SeqSlot) u8 {
        if (s.applied) return 0; // Evict already-applied slots first.
        const is_stale_same = self.last_run_len > 0 and
            s.run_len == self.last_run_len and
            std.mem.eql(u8, s.run_buf[0..s.run_len], self.last_run_buf[0..self.last_run_len]) and
            s.seq <= self.last_seq;
        if (is_stale_same) return 1;
        if (self.isRetiredRun(s.run_buf[0..s.run_len])) return 1;
        return 2; // Active unapplied slot: evict oldest seq, then oldest arrival order.
    }

    fn findOrAllocSlot(self: *ActuatorVoter, run: []const u8, seq: i64, allow_alloc: bool) ?*SeqSlot {
        for (&self.slots) |*s| {
            if (s.matchesKey(run, seq)) return s;
        }
        if (!allow_alloc) return null;

        // Pick first unused slot, or evict applied/stale/oldest-seq slot.
        var victim: usize = 0;
        for (&self.slots, 0..) |*s, idx| {
            if (!s.used) {
                victim = idx;
                break;
            }
            if (idx == 0) continue;
            const cur = &self.slots[victim];
            const s_rank = self.slotPriorityRank(s);
            const cur_rank = self.slotPriorityRank(cur);
            if (s_rank < cur_rank) {
                victim = idx;
            } else if (s_rank == cur_rank) {
                if (s_rank == 2) {
                    const same_run = s.run_len == cur.run_len and
                        std.mem.eql(u8, s.run_buf[0..s.run_len], cur.run_buf[0..cur.run_len]);
                    if (same_run) {
                        if (s.seq < cur.seq or (s.seq == cur.seq and s.order < cur.order)) {
                            victim = idx;
                        }
                    } else if (s.order < cur.order) {
                        victim = idx;
                    }
                } else if (s.order < cur.order) {
                    victim = idx;
                }
            }
        }
        const s = &self.slots[victim];
        s.* = .{
            .used = true,
            .applied = false,
            .order = self.next_order,
            .run_len = run.len,
            .seq = seq,
            .seen_mask = 0,
            .bucket_count = 0,
        };
        @memcpy(s.run_buf[0..run.len], run);
        self.next_order += 1;
        return s;
    }
};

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
