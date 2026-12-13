const std = @import("std");
const sys = @import("sys.zig");

/// Local Unix socketpair protocol between Rust `xt-node` / `ft-node` and its Zig `super-node`.
/// Frame format: [4-byte big-endian length][1-byte tag][payload...]
pub const TAG_PEER_SEND: u8 = 0x01; // payload: [to_len: u8][to: bytes][cluster_frame...]
pub const TAG_PEER_RECV: u8 = 0x02; // payload: [cluster_frame...]
pub const TAG_POLL_REQ: u8 = 0x03; // payload: empty
pub const TAG_POLL_RES: u8 = 0x04; // payload: JSON (PollXtReply or PollFtReply)
pub const TAG_OUT_SEND: u8 = 0x05; // payload: JSON forwarded to --out-addr over UDP
pub const TAG_FAULT_INJECT: u8 = 0x06; // payload: JSON (FaultInject, super-node -> child)
pub const TAG_PING: u8 = 0x07; // payload: [gate_open: u8] (1s child keepalive)
pub const TAG_PONG: u8 = 0x08; // payload: empty (super-node keepalive reply)

pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024; // 16 MiB (matches superlink.rs; room for multi-hour SQLite DB1/DB2 repair snapshots)

/// UART links use COBS (Consistent Overhead Byte Stuffing) with 0x00 as the
/// sole packet delimiter. No extra CRC32 is added because MonsterXt and MonsterFt
/// already attach an 8-byte XXH3 checksum to every cluster frame before send().
pub const UART_DELIM: u8 = 0x00;
pub const MAX_UART_FRAME_BYTES: usize = 65536;

/// Encode `src` using COBS and append a trailing `0x00` packet delimiter into `out`.
/// Encoded bytes never contain `0x00` except for the final delimiter.
pub fn cobsEncodeAppend(alloc: std.mem.Allocator, out: *std.ArrayList(u8), src: []const u8) !void {
    if (src.len > MAX_UART_FRAME_BYTES) return error.FrameTooLarge;

    const start_len = out.items.len;
    errdefer out.items.len = start_len;
    try out.ensureUnusedCapacity(alloc, src.len + (src.len / 254) + 3);

    // Reserve space for the first code byte.
    var code_idx = out.items.len;
    try out.append(alloc, 0);
    var code: u8 = 1;

    for (src) |b| {
        if (b == 0) {
            out.items[code_idx] = code;
            code_idx = out.items.len;
            try out.append(alloc, 0);
            code = 1;
        } else {
            try out.append(alloc, b);
            code += 1;
            if (code == 0xFF) {
                out.items[code_idx] = code;
                code_idx = out.items.len;
                try out.append(alloc, 0);
                code = 1;
            }
        }
    }
    out.items[code_idx] = code;
    try out.append(alloc, UART_DELIM);
}

/// Decode one COBS-encoded slice (excluding the trailing `0x00` delimiter) into `out`.
/// Returns `error.InvalidCobs` if the frame is truncated or contains a zero byte.
pub fn cobsDecode(alloc: std.mem.Allocator, encoded: []const u8, out: *std.ArrayList(u8)) !void {
    out.clearRetainingCapacity();
    if (encoded.len == 0) return error.InvalidCobs;

    var i: usize = 0;
    while (i < encoded.len) {
        const code = encoded[i];
        if (code == 0) return error.InvalidCobs;
        i += 1;

        const data_len: usize = code - 1;
        if (i + data_len > encoded.len) return error.InvalidCobs;
        for (encoded[i .. i + data_len]) |b| {
            if (b == 0) return error.InvalidCobs;
        }
        try out.appendSlice(alloc, encoded[i .. i + data_len]);
        i += data_len;

        // Every block with code < 0xFF implies a trailing 0x00 unless it ends the packet.
        if (code < 0xFF and i < encoded.len) {
            try out.append(alloc, 0);
        }
    }
}

/// Growable non-blocking stream read/write buffer used for local TCP, peer TCP, and UART.
pub const StreamBuf = struct {
    rx: std.ArrayList(u8) = .empty,
    tx: std.ArrayList(u8) = .empty,

    pub fn deinit(self: *StreamBuf, alloc: std.mem.Allocator) void {
        self.rx.deinit(alloc);
        self.tx.deinit(alloc);
    }

    pub const SHRINK_THRESHOLD_BYTES: usize = 256 * 1024;
    pub const SHRINK_TAIL_LIMIT_BYTES: usize = 4096;

    pub fn clear(self: *StreamBuf) void {
        self.rx.clearRetainingCapacity();
        self.tx.clearRetainingCapacity();
    }

    pub fn maybeShrink(self: *StreamBuf, alloc: std.mem.Allocator) void {
        if (self.rx.items.len <= SHRINK_TAIL_LIMIT_BYTES and self.rx.capacity > SHRINK_THRESHOLD_BYTES) {
            self.rx.shrinkAndFree(alloc, self.rx.items.len);
        }
        if (self.tx.items.len <= SHRINK_TAIL_LIMIT_BYTES and self.tx.capacity > SHRINK_THRESHOLD_BYTES) {
            self.tx.shrinkAndFree(alloc, self.tx.items.len);
        }
    }

    pub const ReadStatus = enum {
        ok,
        eof,
        err,
    };

    /// Drain available bytes from a non-blocking stream fd into `rx`.
    /// Returns `.eof` if the peer closed cleanly (after appending any available bytes to `rx`),
    /// or `.err` on read/overflow error.
    pub fn readFromFd(self: *StreamBuf, alloc: std.mem.Allocator, fd: sys.fd_t) ReadStatus {
        return self.readFromFdOpts(alloc, fd, false);
    }

    /// Drain available bytes from a non-blocking UART tty fd into `rx`.
    /// On Linux with VMIN=0/VTIME=0, read() returns 0 when idle rather than EAGAIN.
    pub fn readFromUartFd(self: *StreamBuf, alloc: std.mem.Allocator, fd: sys.fd_t) ReadStatus {
        return self.readFromFdOpts(alloc, fd, true);
    }

    fn readFromFdOpts(self: *StreamBuf, alloc: std.mem.Allocator, fd: sys.fd_t, eof_is_empty: bool) ReadStatus {
        var tmp: [8192]u8 = undefined;
        while (true) {
            switch (sys.fdRead(fd, &tmp)) {
                .bytes => |n| {
                    if (self.rx.items.len + n > MAX_FRAME_BYTES * 2) return .err;
                    self.rx.appendSlice(alloc, tmp[0..n]) catch return .err;
                },
                .would_block => return .ok,
                .eof => return if (eof_is_empty) .ok else .eof,
                .err => return .err,
            }
        }
    }

    /// Flush queued bytes from `tx` to a non-blocking fd.
    /// Returns false on fatal write error.
    pub fn flushToFd(self: *StreamBuf, fd: sys.fd_t) bool {
        while (self.tx.items.len > 0) {
            switch (sys.fdWrite(fd, self.tx.items)) {
                .bytes => |n| {
                    if (n == 0) return true;
                    const rem = self.tx.items.len - n;
                    if (rem > 0) {
                        std.mem.copyForwards(u8, self.tx.items[0..rem], self.tx.items[n..]);
                    }
                    self.tx.items.len = rem;
                },
                .would_block => return true,
                .err => return false,
            }
        }
        return true;
    }

    /// Append a SuperLink frame: [u32 BE (1 + payload.len)][tag][payload].
    pub fn pushSuperFrame(self: *StreamBuf, alloc: std.mem.Allocator, tag: u8, payload: []const u8) !void {
        if (payload.len > MAX_FRAME_BYTES - 1) return error.FrameTooLarge;
        try self.tx.ensureUnusedCapacity(alloc, 5 + payload.len);
        const body_len: u32 = @intCast(1 + payload.len);
        var hdr: [5]u8 = undefined;
        std.mem.writeInt(u32, hdr[0..4], body_len, .big);
        hdr[4] = tag;
        self.tx.appendSliceAssumeCapacity(&hdr);
        self.tx.appendSliceAssumeCapacity(payload);
    }

    /// Append a length-prefixed TCP peer frame: [u32 BE payload.len][payload].
    pub fn pushLenFrame(self: *StreamBuf, alloc: std.mem.Allocator, payload: []const u8) !void {
        if (payload.len > MAX_FRAME_BYTES) return error.FrameTooLarge;
        try self.tx.ensureUnusedCapacity(alloc, 4 + payload.len);
        var hdr: [4]u8 = undefined;
        std.mem.writeInt(u32, &hdr, @intCast(payload.len), .big);
        self.tx.appendSliceAssumeCapacity(&hdr);
        self.tx.appendSliceAssumeCapacity(payload);
    }

    /// Append a COBS-encoded UART frame terminated by `0x00`.
    pub fn pushUartFrame(self: *StreamBuf, alloc: std.mem.Allocator, payload: []const u8) !void {
        try cobsEncodeAppend(alloc, &self.tx, payload);
    }

    /// Pop one `[u32 BE len][body]` frame from `rx` into `out`.
    pub fn popLenFrame(self: *StreamBuf, alloc: std.mem.Allocator, out: *std.ArrayList(u8)) !bool {
        if (self.rx.items.len < 4) return false;
        const body_len: usize = std.mem.readInt(u32, self.rx.items[0..4], .big);
        if (body_len > MAX_FRAME_BYTES) return error.FrameTooLarge;
        if (self.rx.items.len < 4 + body_len) return false;

        out.clearRetainingCapacity();
        try out.appendSlice(alloc, self.rx.items[4 .. 4 + body_len]);
        self.consumeRx(4 + body_len);
        return true;
    }

    /// Pop one COBS-encoded, `0x00`-delimited UART frame from `rx` into `out`.
    /// Empty delimiters or invalid COBS blocks are dropped cleanly, automatically
    /// resynchronizing on the next `0x00` boundary.
    pub fn popUartFrame(self: *StreamBuf, alloc: std.mem.Allocator, out: *std.ArrayList(u8)) !bool {
        while (true) {
            const delim_idx = std.mem.indexOfScalar(u8, self.rx.items, UART_DELIM) orelse {
                // Guard against unbounded garbage if a line floats high without 0x00.
                if (self.rx.items.len > MAX_UART_FRAME_BYTES + 1024) {
                    self.rx.clearRetainingCapacity();
                }
                return false;
            };
            const encoded = self.rx.items[0..delim_idx];
            if (encoded.len == 0) {
                self.consumeRx(1);
                continue;
            }
            const ok = blk: {
                cobsDecode(alloc, encoded, out) catch break :blk false;
                break :blk true;
            };
            self.consumeRx(delim_idx + 1);
            if (ok) return true;
        }
    }

    fn consumeRx(self: *StreamBuf, count: usize) void {
        const rem = self.rx.items.len - count;
        if (rem > 0) {
            std.mem.copyForwards(u8, self.rx.items[0..rem], self.rx.items[count..]);
        }
        self.rx.items.len = rem;
    }
};

test "super frame roundtrip" {
    const gpa = std.testing.allocator;
    var buf: StreamBuf = .{};
    defer buf.deinit(gpa);

    try buf.pushSuperFrame(gpa, TAG_POLL_RES, "{\"imu\":null}");
    try buf.rx.appendSlice(gpa, buf.tx.items);

    var frame: std.ArrayList(u8) = .empty;
    defer frame.deinit(gpa);
    try std.testing.expect(try buf.popLenFrame(gpa, &frame));
    try std.testing.expectEqual(TAG_POLL_RES, frame.items[0]);
    try std.testing.expectEqualStrings("{\"imu\":null}", frame.items[1..]);
}

test "cobs uart roundtrip with zeros and long non-zero runs" {
    const gpa = std.testing.allocator;
    var buf: StreamBuf = .{};
    defer buf.deinit(gpa);

    const cases = [_][]const u8{
        &.{0x00},
        &.{ 0x00, 0x00, 0x00 },
        &.{ 0x11, 0x00, 0x22, 0x33, 0x00 },
        "hello-monsterxt-uart",
    };

    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(gpa);

    for (cases) |payload| {
        buf.clear();
        try buf.pushUartFrame(gpa, payload);
        // Delimiter 0x00 must appear ONLY as the final byte.
        try std.testing.expectEqual(UART_DELIM, buf.tx.items[buf.tx.items.len - 1]);
        try std.testing.expectEqual(@as(?usize, null), std.mem.indexOfScalar(u8, buf.tx.items[0 .. buf.tx.items.len - 1], 0));

        try buf.rx.appendSlice(gpa, buf.tx.items);
        try std.testing.expect(try buf.popUartFrame(gpa, &out));
        try std.testing.expectEqualSlices(u8, payload, out.items);
    }

    // 300-byte run with no zero bytes tests the 0xFF block boundary.
    var long_msg: [300]u8 = undefined;
    for (&long_msg, 0..) |*b, i| {
        b.* = @intCast((i % 250) + 1);
    }
    buf.clear();
    try buf.pushUartFrame(gpa, &long_msg);
    try buf.rx.appendSlice(gpa, buf.tx.items);
    try std.testing.expect(try buf.popUartFrame(gpa, &out));
    try std.testing.expectEqualSlices(u8, &long_msg, out.items);
}

test "cobs uart resyncs cleanly past truncated noise" {
    const gpa = std.testing.allocator;
    var buf: StreamBuf = .{};
    defer buf.deinit(gpa);

    // Truncated invalid COBS chunk (code=99 with only 2 bytes) + 0x00 + valid frame.
    try buf.rx.appendSlice(gpa, &.{ 99, 0xAA, 0xBB, 0x00, 0x00 });
    try buf.pushUartFrame(gpa, "clean-frame-after-noise");
    try buf.rx.appendSlice(gpa, buf.tx.items);

    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(gpa);
    try std.testing.expect(try buf.popUartFrame(gpa, &out));
    try std.testing.expectEqualStrings("clean-frame-after-noise", out.items);
}

test "pushSuperFrame and pushLenFrame reject oversized frames atomically" {
    const gpa = std.testing.allocator;
    var buf: StreamBuf = .{};
    defer buf.deinit(gpa);

    try buf.pushLenFrame(gpa, "ok");
    const saved_len = buf.tx.items.len;

    const fake_big = @as([*]const u8, @ptrFromInt(0x1000))[0..MAX_FRAME_BYTES];
    try std.testing.expectError(error.FrameTooLarge, buf.pushSuperFrame(gpa, TAG_POLL_REQ, fake_big));
    try std.testing.expectEqual(saved_len, buf.tx.items.len);

    const fake_too_big = @as([*]const u8, @ptrFromInt(0x1000))[0 .. MAX_FRAME_BYTES + 1];
    try std.testing.expectError(error.FrameTooLarge, buf.pushLenFrame(gpa, fake_too_big));
    try std.testing.expectEqual(saved_len, buf.tx.items.len);
}

test "pushSuperFrame, pushLenFrame, and cobsEncodeAppend are atomic on OOM" {
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    const fa = failing.allocator();

    var buf: StreamBuf = .{};
    defer buf.deinit(fa);

    try buf.pushLenFrame(fa, "seed");
    const initial_len = buf.tx.items.len;

    // Force the very next allocation/resize to fail so OutOfMemory leaves tx intact.
    failing.fail_index = failing.alloc_index;
    var payload: [8192]u8 = @splat(0x41);
    try std.testing.expectError(error.OutOfMemory, buf.pushSuperFrame(fa, TAG_POLL_REQ, &payload));
    try std.testing.expectEqual(initial_len, buf.tx.items.len);

    failing.fail_index = failing.alloc_index;
    try std.testing.expectError(error.OutOfMemory, buf.pushUartFrame(fa, &payload));
    try std.testing.expectEqual(initial_len, buf.tx.items.len);
}

test "maybeShrink releases oversized empty or small-tail buffers and retains large active ones" {
    const gpa = std.testing.allocator;
    var buf: StreamBuf = .{};
    defer buf.deinit(gpa);

    try buf.rx.ensureTotalCapacity(gpa, StreamBuf.SHRINK_THRESHOLD_BYTES + 4096);
    try buf.tx.ensureTotalCapacity(gpa, StreamBuf.SHRINK_THRESHOLD_BYTES + 4096);
    try buf.rx.appendSlice(gpa, "keep");

    // Small tail (<= 4096 bytes) shrinks capacity while preserving data.
    buf.maybeShrink(gpa);
    try std.testing.expect(buf.rx.capacity <= StreamBuf.SHRINK_TAIL_LIMIT_BYTES);
    try std.testing.expectEqualStrings("keep", buf.rx.items);
    try std.testing.expectEqual(@as(usize, 0), buf.tx.capacity);

    // Large active buffer (> 4096 bytes) retains capacity until drained.
    try buf.rx.ensureTotalCapacity(gpa, StreamBuf.SHRINK_THRESHOLD_BYTES + 8192);
    try buf.rx.appendNTimes(gpa, 'A', StreamBuf.SHRINK_TAIL_LIMIT_BYTES + 16);
    buf.maybeShrink(gpa);
    try std.testing.expect(buf.rx.capacity > StreamBuf.SHRINK_THRESHOLD_BYTES);

    buf.rx.clearRetainingCapacity();
    buf.maybeShrink(gpa);
    try std.testing.expectEqual(@as(usize, 0), buf.rx.capacity);
}

test "readFromFd returns .eof while preserving trailing frames for popLenFrame" {
    const gpa = std.testing.allocator;
    var sp = try sys.SocketPair.open();
    defer sp.close();

    var writer_buf: StreamBuf = .{};
    defer writer_buf.deinit(gpa);
    try writer_buf.pushSuperFrame(gpa, TAG_OUT_SEND, "{\"kind\":\"supervisor_fatal\"}");
    try std.testing.expect(writer_buf.flushToFd(sp.child));
    sys.closeFd(sp.child);
    sp.child = -1;

    var reader_buf: StreamBuf = .{};
    defer reader_buf.deinit(gpa);
    try std.testing.expectEqual(StreamBuf.ReadStatus.eof, reader_buf.readFromFd(gpa, sp.parent));

    var frame: std.ArrayList(u8) = .empty;
    defer frame.deinit(gpa);
    try std.testing.expect(try reader_buf.popLenFrame(gpa, &frame));
    try std.testing.expectEqual(TAG_OUT_SEND, frame.items[0]);
    try std.testing.expectEqualStrings("{\"kind\":\"supervisor_fatal\"}", frame.items[1..]);
    try std.testing.expect(!try reader_buf.popLenFrame(gpa, &frame));
}
