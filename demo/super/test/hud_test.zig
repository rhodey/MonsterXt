const std = @import("std");
const super = @import("super");
const hud = super.hud;
const sys = super.sys;

const LogRing = hud.LogRing;
const HudServer = hud.HudServer;
const ClientMode = hud.ClientMode;
const CLIENT_IDLE_TIMEOUT_MS = hud.CLIENT_IDLE_TIMEOUT_MS;
const utf8TruncatePrefix = hud.utf8TruncatePrefix;
const MAX_CLIENTS = hud.MAX_CLIENTS;

test "json escaping and log ring" {
    var ring: LogRing = .{};
    ring.push("Z[19:00:00] first \"line\"\n");
    ring.push("Z[19:00:01] second \\ line");
    var buf: [512]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try ring.writeJsonArray(&w);
    try std.testing.expectEqualStrings(
        "[\"Z[19:00:00] first \\\"line\\\"\",\"Z[19:00:01] second \\\\ line\"]",
        w.buffered(),
    );
}

test "hud server accepts large headers and closes idle half-open clients" {
    var srv = HudServer.init(0);
    // Ephemeral loopback listener directly via sys.tcpListen so we control the port.
    const lfd = try sys.tcpListen(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    srv.listen_fd = lfd;
    defer srv.deinit();

    var sa: std.posix.sockaddr.in = undefined;
    var len: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.in);
    try std.testing.expectEqual(@as(c_int, 0), std.c.getsockname(lfd, @ptrCast(&sa), &len));
    const port = std.mem.bigToNative(u16, sa.port);

    // 1. Half-open idle client is evicted once last_io_ms exceeds CLIENT_IDLE_TIMEOUT_MS.
    const c_idle = sys.tcpConnectNonBlock(.{ .ip = .{ 127, 0, 0, 1 }, .port = port }) orelse return error.ConnectFailed;
    defer sys.closeFd(c_idle.fd);
    for (0..20) |_| {
        srv.tick();
        if (srv.clients[0].mode == .reading_req) break;
        sys.sleepMs(1);
    }
    try std.testing.expectEqual(ClientMode.reading_req, srv.clients[0].mode);
    srv.clients[0].last_io_ms = sys.nowMs() -| (CLIENT_IDLE_TIMEOUT_MS + 100);
    srv.tick();
    try std.testing.expectEqual(ClientMode.free, srv.clients[0].mode);

    // 2. Large (>2 KiB) HTTP header request to /state succeeds and streams a full 200 JSON response.
    const c_big = sys.tcpConnectNonBlock(.{ .ip = .{ 127, 0, 0, 1 }, .port = port }) orelse return error.ConnectFailed;
    defer sys.closeFd(c_big.fd);
    for (0..50) |_| {
        srv.tick();
        if (srv.clients[0].mode == .reading_req) break;
        sys.sleepMs(1);
    }
    try std.testing.expectEqual(ClientMode.reading_req, srv.clients[0].mode);
    srv.broadcast("{\"ok\":true}");

    var req_buf: [2500]u8 = @splat('X');
    const head = "GET /state HTTP/1.1\r\nHost: localhost\r\nX-Pad: ";
    const tail = "\r\n\r\n";
    @memcpy(req_buf[0..head.len], head);
    @memcpy(req_buf[2200 .. 2200 + tail.len], tail);
    const req = req_buf[0 .. 2200 + tail.len];

    var sent: usize = 0;
    while (sent < req.len) {
        switch (sys.fdWrite(c_big.fd, req[sent..])) {
            .bytes => |n| sent += n,
            .would_block => sys.sleepMs(1),
            .err => return error.WriteFailed,
        }
    }

    var resp_buf: [1024]u8 = undefined;
    var resp_len: usize = 0;
    for (0..50) |_| {
        srv.tick();
        switch (sys.fdRead(c_big.fd, resp_buf[resp_len..])) {
            .bytes => |n| resp_len += n,
            .would_block => sys.sleepMs(1),
            .eof => break,
            .err => break,
        }
        if (std.mem.indexOf(u8, resp_buf[0..resp_len], "{\"ok\":true}") != null) break;
    }
    try std.testing.expect(std.mem.startsWith(u8, resp_buf[0..resp_len], "HTTP/1.1 200 OK\r\n"));
    try std.testing.expect(std.mem.indexOf(u8, resp_buf[0..resp_len], "{\"ok\":true}") != null);
}

test "hud server evicts stalled sse client with pending out_buf and keeps idle drained sse client" {
    var srv = HudServer.init(0);
    const lfd = try sys.tcpListen(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    srv.listen_fd = lfd;
    defer srv.deinit();

    var sa: std.posix.sockaddr.in = undefined;
    var len: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.in);
    try std.testing.expectEqual(@as(c_int, 0), std.c.getsockname(lfd, @ptrCast(&sa), &len));
    const port = std.mem.bigToNative(u16, sa.port);

    const c_sse = sys.tcpConnectNonBlock(.{ .ip = .{ 127, 0, 0, 1 }, .port = port }) orelse return error.ConnectFailed;
    defer sys.closeFd(c_sse.fd);
    for (0..50) |_| {
        srv.tick();
        if (srv.clients[0].mode == .reading_req) break;
        sys.sleepMs(1);
    }
    const req = "GET /events HTTP/1.1\r\nHost: localhost\r\n\r\n";
    var sent: usize = 0;
    while (sent < req.len) {
        switch (sys.fdWrite(c_sse.fd, req[sent..])) {
            .bytes => |n| sent += n,
            .would_block => sys.sleepMs(1),
            .err => return error.WriteFailed,
        }
    }
    for (0..50) |_| {
        srv.tick();
        if (srv.clients[0].mode == .sse and srv.clients[0].out_len == 0) break;
        sys.sleepMs(1);
    }
    try std.testing.expectEqual(ClientMode.sse, srv.clients[0].mode);
    try std.testing.expectEqual(@as(usize, 0), srv.clients[0].out_len);

    // Idle drained SSE client stays connected even when last_io_ms is old.
    srv.clients[0].last_io_ms = sys.nowMs() -| (CLIENT_IDLE_TIMEOUT_MS + 100);
    srv.tick();
    try std.testing.expectEqual(ClientMode.sse, srv.clients[0].mode);

    // Stalled SSE client with unsent out_buf past CLIENT_IDLE_TIMEOUT_MS is closed cleanly.
    srv.clients[0].out_buf[0] = 'x';
    srv.clients[0].out_len = 1;
    srv.clients[0].out_off = 0;
    srv.clients[0].last_io_ms = sys.nowMs() -| (CLIENT_IDLE_TIMEOUT_MS + 100);
    srv.tick();
    try std.testing.expectEqual(ClientMode.free, srv.clients[0].mode);
}

test "utf8TruncatePrefix never splits multibyte codepoints and LogRing keeps 4 lines" {
    // 2-byte degree sign: 'a' (1) + '°' (2) + 'b' (1) = 4 bytes
    try std.testing.expectEqualStrings("a", utf8TruncatePrefix("a°b", 2));
    try std.testing.expectEqualStrings("a°", utf8TruncatePrefix("a°b", 3));
    // 3-byte em dash: 'a' (1) + '—' (3) + 'b' (1) = 5 bytes
    try std.testing.expectEqualStrings("a", utf8TruncatePrefix("a—b", 2));
    try std.testing.expectEqualStrings("a", utf8TruncatePrefix("a—b", 3));
    try std.testing.expectEqualStrings("a—", utf8TruncatePrefix("a—b", 4));
    // 4-byte emoji: 'a' (1) + '🚀' (4) + 'b' (1) = 6 bytes
    try std.testing.expectEqualStrings("a", utf8TruncatePrefix("a🚀b", 4));
    try std.testing.expectEqualStrings("a🚀", utf8TruncatePrefix("a🚀b", 5));
    try std.testing.expectEqualStrings("", utf8TruncatePrefix("°a", 1));
    try std.testing.expectEqualStrings("", utf8TruncatePrefix("abc", 0));

    var ring: LogRing = .{};
    ring.push("L1");
    ring.push("L2");
    ring.push("L3");
    ring.push("L4");
    ring.push("L5");
    try std.testing.expectEqual(@as(usize, 4), ring.count);

    var buf: [256]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try ring.writeJsonArray(&w);
    try std.testing.expectEqualStrings("[\"L2\",\"L3\",\"L4\",\"L5\"]", w.buffered());

    w = .fixed(&buf);
    try ring.writeJsonArrayMax(&w, 2);
    try std.testing.expectEqualStrings("[\"L4\",\"L5\"]", w.buffered());

    w = .fixed(&buf);
    try ring.writeJsonArrayMax(&w, 0);
    try std.testing.expectEqualStrings("[]", w.buffered());
}

test "hud server evicts oldest sse client when MAX_CLIENTS is full" {
    var srv = HudServer.init(0);
    const lfd = try sys.tcpListen(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    srv.listen_fd = lfd;
    defer srv.deinit();

    var sa: std.posix.sockaddr.in = undefined;
    var len: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.in);
    try std.testing.expectEqual(@as(c_int, 0), std.c.getsockname(lfd, @ptrCast(&sa), &len));
    const port = std.mem.bigToNative(u16, sa.port);

    // Fill all MAX_CLIENTS slots with active SSE connections; make slot 3 the oldest.
    var fds: [MAX_CLIENTS]sys.fd_t = @splat(-1);
    defer for (fds) |fd| {
        if (fd >= 0) sys.closeFd(fd);
    };
    for (0..MAX_CLIENTS) |i| {
        const c = sys.tcpConnectNonBlock(.{ .ip = .{ 127, 0, 0, 1 }, .port = port }) orelse return error.ConnectFailed;
        fds[i] = c.fd;
        for (0..50) |_| {
            srv.tick();
            if (srv.clients[i].mode == .reading_req) break;
            sys.sleepMs(1);
        }
        const req = "GET /events HTTP/1.1\r\nHost: localhost\r\n\r\n";
        var sent: usize = 0;
        while (sent < req.len) {
            switch (sys.fdWrite(c.fd, req[sent..])) {
                .bytes => |n| sent += n,
                .would_block => sys.sleepMs(1),
                .err => return error.WriteFailed,
            }
        }
        for (0..50) |_| {
            srv.tick();
            if (srv.clients[i].mode == .sse) break;
            sys.sleepMs(1);
        }
        try std.testing.expectEqual(ClientMode.sse, srv.clients[i].mode);
        srv.clients[i].created_ms = 1000 + @as(u64, i) * 10;
    }
    srv.clients[3].created_ms = 500; // Oldest SSE slot.

    // A 17th connection must evict slot 3 instead of being dropped.
    srv.broadcast("{\"fresh\":true}");
    const fresh = sys.tcpConnectNonBlock(.{ .ip = .{ 127, 0, 0, 1 }, .port = port }) orelse return error.ConnectFailed;
    defer sys.closeFd(fresh.fd);
    for (0..50) |_| {
        srv.tick();
        if (srv.clients[3].mode == .reading_req) break;
        sys.sleepMs(1);
    }
    try std.testing.expectEqual(ClientMode.reading_req, srv.clients[3].mode);

    const state_req = "GET /state HTTP/1.1\r\nHost: localhost\r\n\r\n";
    var sent: usize = 0;
    while (sent < state_req.len) {
        switch (sys.fdWrite(fresh.fd, state_req[sent..])) {
            .bytes => |n| sent += n,
            .would_block => sys.sleepMs(1),
            .err => return error.WriteFailed,
        }
    }
    var resp_buf: [512]u8 = undefined;
    var resp_len: usize = 0;
    for (0..50) |_| {
        srv.tick();
        switch (sys.fdRead(fresh.fd, resp_buf[resp_len..])) {
            .bytes => |n| resp_len += n,
            .would_block => sys.sleepMs(1),
            .eof, .err => break,
        }
        if (std.mem.indexOf(u8, resp_buf[0..resp_len], "{\"fresh\":true}") != null) break;
    }
    try std.testing.expect(std.mem.indexOf(u8, resp_buf[0..resp_len], "{\"fresh\":true}") != null);
}

test "hud server evicts idle reading_req before live sse client when MAX_CLIENTS is full" {
    var srv = HudServer.init(0);
    const lfd = try sys.tcpListen(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    srv.listen_fd = lfd;
    defer srv.deinit();

    var sa: std.posix.sockaddr.in = undefined;
    var len: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.in);
    try std.testing.expectEqual(@as(c_int, 0), std.c.getsockname(lfd, @ptrCast(&sa), &len));
    const port = std.mem.bigToNative(u16, sa.port);

    // Slot 0: established live SSE client with the oldest created_ms.
    const c_sse = sys.tcpConnectNonBlock(.{ .ip = .{ 127, 0, 0, 1 }, .port = port }) orelse return error.ConnectFailed;
    defer sys.closeFd(c_sse.fd);
    for (0..50) |_| {
        srv.tick();
        if (srv.clients[0].mode == .reading_req) break;
        sys.sleepMs(1);
    }
    const sse_req = "GET /events HTTP/1.1\r\nHost: localhost\r\n\r\n";
    var sent: usize = 0;
    while (sent < sse_req.len) {
        switch (sys.fdWrite(c_sse.fd, sse_req[sent..])) {
            .bytes => |n| sent += n,
            .would_block => sys.sleepMs(1),
            .err => return error.WriteFailed,
        }
    }
    for (0..50) |_| {
        srv.tick();
        if (srv.clients[0].mode == .sse) break;
        sys.sleepMs(1);
    }
    try std.testing.expectEqual(ClientMode.sse, srv.clients[0].mode);

    // Slots 1..MAX_CLIENTS-1: idle reading_req sockets (accepted within timeout window).
    var idle_fds: [MAX_CLIENTS - 1]sys.fd_t = @splat(-1);
    defer for (idle_fds) |fd| {
        if (fd >= 0) sys.closeFd(fd);
    };
    for (1..MAX_CLIENTS) |i| {
        const c = sys.tcpConnectNonBlock(.{ .ip = .{ 127, 0, 0, 1 }, .port = port }) orelse return error.ConnectFailed;
        idle_fds[i - 1] = c.fd;
        for (0..50) |_| {
            srv.tick();
            if (srv.clients[i].mode == .reading_req) break;
            sys.sleepMs(1);
        }
        try std.testing.expectEqual(ClientMode.reading_req, srv.clients[i].mode);
    }

    // Make slot 0 (.sse) older than slot 5 (.reading_req), both within CLIENT_IDLE_TIMEOUT_MS.
    const base_ms = sys.nowMs();
    srv.clients[0].created_ms = base_ms -| 2000;
    for (1..MAX_CLIENTS) |i| {
        srv.clients[i].created_ms = base_ms -| @as(u64, @intCast(MAX_CLIENTS - i));
        srv.clients[i].last_io_ms = base_ms;
    }
    const old_slot5_created = base_ms -| 1000;
    srv.clients[5].created_ms = old_slot5_created;

    // New connection must evict slot 5 (.reading_req), NOT slot 0 (.sse).
    const fresh = sys.tcpConnectNonBlock(.{ .ip = .{ 127, 0, 0, 1 }, .port = port }) orelse return error.ConnectFailed;
    defer sys.closeFd(fresh.fd);
    for (0..50) |_| {
        srv.tick();
        if (srv.clients[5].created_ms != old_slot5_created) break;
        sys.sleepMs(1);
    }
    try std.testing.expectEqual(ClientMode.sse, srv.clients[0].mode);
    try std.testing.expectEqual(ClientMode.reading_req, srv.clients[5].mode);
    try std.testing.expect(srv.clients[5].created_ms > old_slot5_created);
}
