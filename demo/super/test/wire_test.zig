const std = @import("std");
const super = @import("super");
const wire = super.wire;
const sys = super.sys;

const StreamBuf = wire.StreamBuf;
const TAG_POLL_RES = wire.TAG_POLL_RES;
const TAG_POLL_REQ = wire.TAG_POLL_REQ;
const TAG_OUT_SEND = wire.TAG_OUT_SEND;
const UART_DELIM = wire.UART_DELIM;
const MAX_FRAME_BYTES = wire.MAX_FRAME_BYTES;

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

test "StreamBuf sliding cursors handle multi-frame bursts, partial writes, and UART RX cap" {
    const gpa = std.testing.allocator;
    var buf: StreamBuf = .{};
    defer buf.deinit(gpa);

    // Push 3 frames into rx and pop sequentially using rx_head cursor without losing tail bytes.
    try buf.pushLenFrame(gpa, "alpha");
    try buf.pushLenFrame(gpa, "beta");
    try buf.pushLenFrame(gpa, "gamma");
    try buf.rx.appendSlice(gpa, buf.txSlice());
    buf.tx.clearRetainingCapacity();
    buf.tx_head = 0;

    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(gpa);
    try std.testing.expect(try buf.popLenFrame(gpa, &out));
    try std.testing.expectEqualStrings("alpha", out.items);
    try std.testing.expect(buf.rx_head > 0);
    try std.testing.expect(try buf.popLenFrame(gpa, &out));
    try std.testing.expectEqualStrings("beta", out.items);
    try std.testing.expect(try buf.popLenFrame(gpa, &out));
    try std.testing.expectEqualStrings("gamma", out.items);
    try std.testing.expectEqual(@as(usize, 0), buf.rxLen());
    try std.testing.expectEqual(@as(usize, 0), buf.rx_head);

    // Partial non-blocking writes advance tx_head and flush completely once peer drains.
    var sp = try sys.SocketPair.open();
    defer sp.close();
    const big = try gpa.alloc(u8, 300 * 1024);
    defer gpa.free(big);
    @memset(big, 0x5A);
    try buf.pushLenFrame(gpa, big);

    var received: usize = 0;
    var scratch: [16384]u8 = undefined;
    var guard: usize = 0;
    while (buf.txLen() > 0 or received < 4 + big.len) : (guard += 1) {
        try std.testing.expect(guard < 5000);
        try std.testing.expect(buf.flushToFd(sp.parent));
        switch (sys.fdRead(sp.child, &scratch)) {
            .bytes => |n| received += n,
            .would_block => sys.sleepMs(1),
            .eof, .err => return error.UnexpectedEof,
        }
    }
    try std.testing.expectEqual(@as(usize, 0), buf.txLen());
    buf.maybeShrink(gpa);
    try std.testing.expectEqual(@as(usize, 0), buf.tx.capacity);

    // UART read enforces per-poll budget (64 KiB) and UART_RX_MAX_BYTES (128 KiB) cap.
    var uart_sp = try sys.SocketPair.open();
    defer uart_sp.close();
    var noise: [8192]u8 = @splat(0x7F); // non-zero noise with no 0x00 delimiter
    var written: usize = 0;
    while (written < StreamBuf.UART_RX_MAX_BYTES + 16384) {
        switch (sys.fdWrite(uart_sp.parent, &noise)) {
            .bytes => |n| {
                if (n == 0) break;
                written += n;
            },
            .would_block => break,
            .err => return error.WriteFailed,
        }
    }
    var uart_buf: StreamBuf = .{};
    defer uart_buf.deinit(gpa);
    const st1 = uart_buf.readFromUartFd(gpa, uart_sp.child);
    try std.testing.expectEqual(StreamBuf.ReadStatus.ok, st1);
    try std.testing.expect(uart_buf.rxLen() <= StreamBuf.UART_READ_BUDGET_BYTES);
}

test "readFromFd enforces per-call budget and streams frames cleanly without overflowing rx" {
    const gpa = std.testing.allocator;
    try std.testing.expectEqual(@as(usize, 512 * 1024), StreamBuf.STREAM_READ_BUDGET_BYTES);

    // 1. Small explicit budget on a pre-filled SocketPair stops at the budget and still yields all frames.
    var sp = try sys.SocketPair.open();
    defer sp.close();

    var tx_buf: StreamBuf = .{};
    defer tx_buf.deinit(gpa);
    var payload: [508]u8 = undefined;
    for (0..8) |i| {
        @memset(&payload, @as(u8, @intCast('A' + i)));
        try tx_buf.pushLenFrame(gpa, &payload);
    }
    try std.testing.expectEqual(@as(usize, 4096), tx_buf.txLen());
    try std.testing.expect(tx_buf.flushToFd(sp.parent));
    try std.testing.expectEqual(@as(usize, 0), tx_buf.txLen());
    sys.closeFd(sp.parent);
    sp.parent = -1;

    var rx_buf: StreamBuf = .{};
    defer rx_buf.deinit(gpa);
    try std.testing.expectEqual(
        StreamBuf.ReadStatus.ok,
        rx_buf.readFromFdOpts(gpa, sp.child, false, MAX_FRAME_BYTES * 2, 1024),
    );
    try std.testing.expectEqual(@as(usize, 1024), rx_buf.rxLen());

    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(gpa);
    var popped: usize = 0;
    while (true) {
        const st = rx_buf.readFromFdOpts(gpa, sp.child, false, MAX_FRAME_BYTES * 2, 1024);
        while (try rx_buf.popLenFrame(gpa, &out)) {
            try std.testing.expectEqual(@as(usize, 508), out.items.len);
            try std.testing.expectEqual(@as(u8, @intCast('A' + popped)), out.items[0]);
            popped += 1;
        }
        rx_buf.maybeShrink(gpa);
        if (st == .eof) break;
        try std.testing.expectEqual(StreamBuf.ReadStatus.ok, st);
    }
    try std.testing.expectEqual(@as(usize, 8), popped);
    try std.testing.expectEqual(@as(usize, 0), rx_buf.rxLen());

    // 2. Interleaved multi-frame streaming through production readFromFd() drains and shrinks cleanly.
    var sp2 = try sys.SocketPair.open();
    defer sp2.close();
    var rx2: StreamBuf = .{};
    defer rx2.deinit(gpa);
    var big_payload: [4092]u8 = @splat(0x3C);
    var streamed_out: usize = 0;
    for (0..12) |i| {
        big_payload[0] = @intCast(i);
        try tx_buf.pushLenFrame(gpa, &big_payload);
        try std.testing.expect(tx_buf.flushToFd(sp2.parent));
        try std.testing.expectEqual(StreamBuf.ReadStatus.ok, rx2.readFromFd(gpa, sp2.child));
        while (try rx2.popLenFrame(gpa, &out)) {
            try std.testing.expectEqual(@as(usize, 4092), out.items.len);
            try std.testing.expectEqual(@as(u8, @intCast(streamed_out)), out.items[0]);
            streamed_out += 1;
        }
        rx2.maybeShrink(gpa);
    }
    sys.closeFd(sp2.parent);
    sp2.parent = -1;
    const eof_st = rx2.readFromFd(gpa, sp2.child);
    try std.testing.expectEqual(StreamBuf.ReadStatus.eof, eof_st);
    while (try rx2.popLenFrame(gpa, &out)) {
        streamed_out += 1;
    }
    rx2.maybeShrink(gpa);
    try std.testing.expectEqual(@as(usize, 12), streamed_out);
    try std.testing.expectEqual(@as(usize, 0), rx2.rxLen());
}
