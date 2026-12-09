const std = @import("std");
const sys = @import("sys.zig");

/// Local TCP protocol between Rust `xt-node` / `ft-node` and its Zig `super-node`.
/// Frame format: [4-byte big-endian length][1-byte tag][payload...]
pub const TAG_PEER_SEND: u8 = 0x01; // payload: [to_len: u8][to: bytes][cluster_frame...]
pub const TAG_PEER_RECV: u8 = 0x02; // payload: [cluster_frame...]
pub const TAG_POLL_REQ: u8 = 0x03; // payload: empty
pub const TAG_POLL_RES: u8 = 0x04; // payload: JSON (PollXtReply or PollFtReply)
pub const TAG_EVENT_PUSH: u8 = 0x05; // payload: JSON (NodeToSim or FtToSim)
pub const TAG_WORKER_PIDS: u8 = 0x06; // payload: JSON (WorkerPids)

pub const MAX_FRAME_BYTES: usize = 512 * 1024; // 512 KiB (room for SQLite page snapshots)

/// UART frame sync header for SC16IS752 /dev/ttySC0 & /dev/ttySC1 links.
/// Format: [0xAA][0x55][2-byte LE length][payload...][4-byte LE CRC32(payload)]
pub const UART_MAGIC_0: u8 = 0xAA;
pub const UART_MAGIC_1: u8 = 0x55;
pub const MAX_UART_FRAME_BYTES: usize = 65535;

/// Growable non-blocking stream read/write buffer used for local TCP, peer TCP, and UART.
pub const StreamBuf = struct {
    rx: std.ArrayList(u8) = .empty,
    tx: std.ArrayList(u8) = .empty,

    pub fn deinit(self: *StreamBuf, alloc: std.mem.Allocator) void {
        self.rx.deinit(alloc);
        self.tx.deinit(alloc);
    }

    pub fn clear(self: *StreamBuf) void {
        self.rx.clearRetainingCapacity();
        self.tx.clearRetainingCapacity();
    }

    /// Drain available bytes from a non-blocking fd into `rx`.
    /// Returns false if the peer closed or errored.
    pub fn readFromFd(self: *StreamBuf, alloc: std.mem.Allocator, fd: sys.fd_t) bool {
        var tmp: [8192]u8 = undefined;
        while (true) {
            switch (sys.fdRead(fd, &tmp)) {
                .bytes => |n| {
                    if (self.rx.items.len + n > MAX_FRAME_BYTES * 2) return false;
                    self.rx.appendSlice(alloc, tmp[0..n]) catch return false;
                },
                .would_block => return true,
                .eof, .err => return false,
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
        const body_len: u32 = @intCast(1 + payload.len);
        var hdr: [5]u8 = undefined;
        std.mem.writeInt(u32, hdr[0..4], body_len, .big);
        hdr[4] = tag;
        try self.tx.appendSlice(alloc, &hdr);
        try self.tx.appendSlice(alloc, payload);
    }

    /// Append a length-prefixed TCP peer frame: [u32 BE payload.len][payload].
    pub fn pushLenFrame(self: *StreamBuf, alloc: std.mem.Allocator, payload: []const u8) !void {
        var hdr: [4]u8 = undefined;
        std.mem.writeInt(u32, &hdr, @intCast(payload.len), .big);
        try self.tx.appendSlice(alloc, &hdr);
        try self.tx.appendSlice(alloc, payload);
    }

    /// Append a CRC32-protected UART frame: [0xAA][0x55][u16 LE len][payload][u32 LE crc32].
    pub fn pushUartFrame(self: *StreamBuf, alloc: std.mem.Allocator, payload: []const u8) !void {
        if (payload.len > MAX_UART_FRAME_BYTES) return error.FrameTooLarge;
        var hdr: [4]u8 = .{ UART_MAGIC_0, UART_MAGIC_1, 0, 0 };
        std.mem.writeInt(u16, hdr[2..4], @intCast(payload.len), .little);
        var crc_bytes: [4]u8 = undefined;
        std.mem.writeInt(u32, &crc_bytes, std.hash.Crc32.hash(payload), .little);

        try self.tx.appendSlice(alloc, &hdr);
        try self.tx.appendSlice(alloc, payload);
        try self.tx.appendSlice(alloc, &crc_bytes);
    }

    /// Pop one `[u32 BE len][body]` frame from `rx` into `out_buf`.
    /// Returns null if incomplete, or error.FrameTooLarge if corrupt.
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

    /// Pop one `[0xAA][0x55][u16 LE len][payload][u32 LE crc32]` frame from `rx`.
    /// Automatically resynchronizes past line noise or CRC mismatches!
    pub fn popUartFrame(self: *StreamBuf, alloc: std.mem.Allocator, out: *std.ArrayList(u8)) !bool {
        while (true) {
            // Find 0xAA 0x55 sync header.
            var start: usize = 0;
            while (start + 1 < self.rx.items.len) : (start += 1) {
                if (self.rx.items[start] == UART_MAGIC_0 and self.rx.items[start + 1] == UART_MAGIC_1) {
                    break;
                }
            }
            if (start > 0) {
                self.consumeRx(start);
            }
            if (self.rx.items.len < 4) return false;
            if (self.rx.items[0] != UART_MAGIC_0 or self.rx.items[1] != UART_MAGIC_1) {
                // Keep trailing 0xAA in case 0x55 arrives in the next read.
                if (self.rx.items[self.rx.items.len - 1] == UART_MAGIC_0) {
                    self.consumeRx(self.rx.items.len - 1);
                } else {
                    self.rx.clearRetainingCapacity();
                }
                return false;
            }

            const payload_len: usize = std.mem.readInt(u16, self.rx.items[2..4], .little);
            const total_len = 4 + payload_len + 4;
            if (self.rx.items.len < total_len) return false;

            const payload = self.rx.items[4 .. 4 + payload_len];
            const got_crc = std.mem.readInt(u32, self.rx.items[4 + payload_len .. total_len][0..4], .little);
            const want_crc = std.hash.Crc32.hash(payload);
            if (got_crc != want_crc) {
                // Corrupt frame (or false sync inside noise): skip 2 bytes and keep hunting.
                self.consumeRx(2);
                continue;
            }

            out.clearRetainingCapacity();
            try out.appendSlice(alloc, payload);
            self.consumeRx(total_len);
            return true;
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

test "uart frame resyncs past noise and verifies crc32" {
    const gpa = std.testing.allocator;
    var buf: StreamBuf = .{};
    defer buf.deinit(gpa);

    // Leading garbage + false sync + valid frame.
    try buf.rx.appendSlice(gpa, &.{ 0x00, 0xFF, 0xAA, 0x12, 0x34 });
    try buf.pushUartFrame(gpa, "hello-monsterxt");
    try buf.rx.appendSlice(gpa, buf.tx.items);

    var frame: std.ArrayList(u8) = .empty;
    defer frame.deinit(gpa);
    try std.testing.expect(try buf.popUartFrame(gpa, &frame));
    try std.testing.expectEqualStrings("hello-monsterxt", frame.items);
}
