const std = @import("std");

pub const ActuatorCmd = struct {
    roll: f32 = 0,
    pitch: f32 = 0,
    yaw: f32 = 0,
    throttle: f32 = 0.6,

    pub fn matches(self: ActuatorCmd, other: ActuatorCmd) bool {
        const eps: f32 = 1e-4;
        return @abs(self.roll - other.roll) <= eps and
            @abs(self.pitch - other.pitch) <= eps and
            @abs(self.yaw - other.yaw) <= eps and
            @abs(self.throttle - other.throttle) <= eps;
    }
};

pub const VoteOutcome = struct {
    /// True only once per (run, seq) when 2 distinct nodes agree AND (run, seq) is newer
    /// than the last applied actuator command.
    apply_now: bool = false,
    /// Current number of agreeing nodes for this (run, seq) (1, 2, or 3).
    voters: u8 = 0,
    /// Bitmask of agreeing node indices (bit 0 = node "1", bit 1 = "2", bit 2 = "3").
    voter_mask: u8 = 0,
    /// True if a node sent a conflicting output for this (run, seq).
    disagreed: bool = false,
    /// Agreed actuator output (valid when `apply_now` is true).
    cmd: ActuatorCmd = .{},
};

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

/// 2-of-3 actuator output voter.
/// Buffers verified Control messages from all 3 Xt nodes keyed by (run, seq)
/// and releases a command to the flight surfaces only once 2 distinct nodes agree.
pub const ActuatorVoter = struct {
    slots: [8]SeqSlot = @splat(.{}),
    next_order: u64 = 1,
    last_run_buf: [32]u8 = undefined,
    last_run_len: usize = 0,
    last_seq: i64 = -1,

    pub fn submit(self: *ActuatorVoter, from: []const u8, run: []const u8, seq: i64, cmd: ActuatorCmd) VoteOutcome {
        const bit = nodeBit(from);
        if (bit == 0 or run.len == 0 or run.len > 32 or seq < 0) return .{};

        const slot = self.findOrAllocSlot(run, seq);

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

        var out = VoteOutcome{
            .voters = voters,
            .voter_mask = bucket.from_mask,
            .disagreed = disagreed,
            .cmd = bucket.cmd,
        };

        if (voters >= 2 and !slot.applied) {
            const same_run = std.mem.eql(u8, self.last_run_buf[0..self.last_run_len], run);
            if (!same_run or seq > self.last_seq) {
                slot.applied = true;
                @memcpy(self.last_run_buf[0..run.len], run);
                self.last_run_len = run.len;
                self.last_seq = seq;
                out.apply_now = true;
            }
        }
        return out;
    }

    fn findOrAllocSlot(self: *ActuatorVoter, run: []const u8, seq: i64) *SeqSlot {
        for (&self.slots) |*s| {
            if (s.matchesKey(run, seq)) return s;
        }
        // Pick first unused slot, or evict the oldest slot.
        var victim: usize = 0;
        for (&self.slots, 0..) |*s, idx| {
            if (!s.used) {
                victim = idx;
                break;
            }
            if (s.order < self.slots[victim].order) {
                victim = idx;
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

test "2-of-3 voter requires quorum, rejects rogue outlier, and handles run change" {
    var v: ActuatorVoter = .{};
    const good = ActuatorCmd{ .roll = 0.25, .pitch = -0.10, .yaw = 0.0, .throttle = 0.75 };
    const rogue = ActuatorCmd{ .roll = -1.0, .pitch = -0.10, .yaw = 0.0, .throttle = 0.75 };

    // 1st vote alone (rogue node 1) does NOT apply.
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
