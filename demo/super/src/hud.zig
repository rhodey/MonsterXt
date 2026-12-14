const std = @import("std");
const sys = @import("sys.zig");

pub const HUD_HTML: []const u8 = @embedFile("hud.html");
pub const DEFAULT_PORT: u16 = 49400;

const MAX_CLIENTS: usize = 16;
const SSE_BUF_CAP: usize = 16384;
const STATE_BUF_CAP: usize = 8192;

pub fn writeJsonEscaped(w: *std.Io.Writer, s: []const u8) std.Io.Writer.Error!void {
    try w.writeByte('"');
    for (s) |ch| {
        switch (ch) {
            '"' => try w.writeAll("\\\""),
            '\\' => try w.writeAll("\\\\"),
            '\n' => try w.writeAll("\\n"),
            '\r' => try w.writeAll("\\r"),
            '\t' => try w.writeAll("\\t"),
            else => {
                if (ch < 0x20) {
                    try w.print("\\u{x:0>4}", .{ch});
                } else {
                    try w.writeByte(ch);
                }
            },
        }
    }
    try w.writeByte('"');
}

pub fn utf8TruncatePrefix(s: []const u8, max_bytes: usize) []const u8 {
    if (s.len <= max_bytes) return s;
    var end = max_bytes;
    var back: usize = 0;
    while (end > 0 and back < 3 and (s[end - 1] & 0xC0) == 0x80) : (back += 1) {
        end -= 1;
    }
    if (end > 0) {
        const lead = s[end - 1];
        const seq_len: usize = if (lead < 0x80)
            1
        else if ((lead & 0xE0) == 0xC0)
            2
        else if ((lead & 0xF0) == 0xE0)
            3
        else if ((lead & 0xF8) == 0xF0)
            4
        else
            1;
        if ((end - 1) + seq_len <= max_bytes) {
            return s[0 .. (end - 1) + seq_len];
        }
        return s[0 .. end - 1];
    }
    return s[0..0];
}

pub const LogRing = struct {
    pub const CAP: usize = 4;
    pub const LINE_CAP: usize = 256;

    lines: [CAP][LINE_CAP]u8 = undefined,
    lens: [CAP]usize = @splat(0),
    head: usize = 0, // next write slot
    count: usize = 0,

    pub fn push(self: *LogRing, raw: []const u8) void {
        const trimmed = std.mem.trim(u8, raw, " \t\r\n");
        if (trimmed.len == 0) return;
        const cut = utf8TruncatePrefix(trimmed, LINE_CAP);
        @memcpy(self.lines[self.head][0..cut.len], cut);
        self.lens[self.head] = cut.len;
        self.head = (self.head + 1) % CAP;
        if (self.count < CAP) self.count += 1;
    }

    pub fn writeJsonArrayMax(self: *const LogRing, w: *std.Io.Writer, max_lines: usize) std.Io.Writer.Error!void {
        try w.writeByte('[');
        const emit_count = @min(self.count, max_lines);
        const oldest = if (self.count < CAP) 0 else self.head;
        const skip = self.count - emit_count;
        var i: usize = 0;
        while (i < emit_count) : (i += 1) {
            if (i > 0) try w.writeByte(',');
            const idx = (oldest + skip + i) % CAP;
            try writeJsonEscaped(w, self.lines[idx][0..self.lens[idx]]);
        }
        try w.writeByte(']');
    }

    pub fn writeJsonArray(self: *const LogRing, w: *std.Io.Writer) std.Io.Writer.Error!void {
        return self.writeJsonArrayMax(w, CAP);
    }
};

pub const NodeNote = struct {
    buf: [32]u8 = undefined,
    len: usize = 0,
    until_ms: u64 = 0,

    pub fn set(self: *NodeNote, text: []const u8, now_ms: u64, ttl_ms: u64) void {
        const cut = utf8TruncatePrefix(text, self.buf.len);
        @memcpy(self.buf[0..cut.len], cut);
        self.len = cut.len;
        self.until_ms = now_ms + ttl_ms;
    }

    pub fn clear(self: *NodeNote) void {
        self.len = 0;
        self.until_ms = 0;
    }

    pub fn slice(self: *const NodeNote, now_ms: u64) []const u8 {
        if (self.len == 0 or now_ms >= self.until_ms) return "";
        return self.buf[0..self.len];
    }
};

pub const ToastKind = enum {
    warn,
    ok,
    down,

    pub fn str(self: ToastKind) []const u8 {
        return switch (self) {
            .warn => "warn",
            .ok => "ok",
            .down => "down",
        };
    }
};

pub const Toast = struct {
    kind: ToastKind = .warn,
    title: [128]u8 = undefined,
    title_len: usize = 0,
    detail: [160]u8 = undefined,
    detail_len: usize = 0,
    until_ms: u64 = 0,

    pub fn show(self: *Toast, kind: ToastKind, title: []const u8, detail: []const u8, now_ms: u64, ttl_ms: u64) void {
        self.kind = kind;
        const tcut = utf8TruncatePrefix(title, self.title.len);
        @memcpy(self.title[0..tcut.len], tcut);
        self.title_len = tcut.len;
        const dcut = utf8TruncatePrefix(detail, self.detail.len);
        @memcpy(self.detail[0..dcut.len], dcut);
        self.detail_len = dcut.len;
        self.until_ms = now_ms + ttl_ms;
    }

    pub fn updateDetail(self: *Toast, kind: ?ToastKind, detail: []const u8, now_ms: u64, ttl_ms: u64) void {
        if (kind) |k| self.kind = k;
        const dcut = utf8TruncatePrefix(detail, self.detail.len);
        @memcpy(self.detail[0..dcut.len], dcut);
        self.detail_len = dcut.len;
        self.until_ms = @max(self.until_ms, now_ms + ttl_ms);
    }

    pub fn isActive(self: *const Toast, now_ms: u64) bool {
        return self.title_len > 0 and now_ms < self.until_ms;
    }
};

const ClientMode = enum {
    free,
    reading_req,
    sending_html,
    sending_small,
    sse,
};

const CLIENT_IDLE_TIMEOUT_MS: u64 = 5000;

const Client = struct {
    fd: sys.fd_t = -1,
    mode: ClientMode = .free,
    req_buf: [8192]u8 = undefined,
    req_len: usize = 0,
    // For HTTP headers / small responses (/state, 404) / SSE stream frames
    out_buf: [SSE_BUF_CAP]u8 = undefined,
    out_len: usize = 0,
    out_off: usize = 0,
    // For streaming HUD_HTML after out_buf header completes
    html_off: usize = 0,
    created_ms: u64 = 0,
    last_io_ms: u64 = 0,

    fn close(self: *Client) void {
        if (self.fd >= 0) {
            sys.closeFd(self.fd);
        }
        self.fd = -1;
        self.mode = .free;
        self.req_len = 0;
        self.out_len = 0;
        self.out_off = 0;
        self.html_off = 0;
        self.created_ms = 0;
        self.last_io_ms = 0;
    }
};

pub const HudServer = struct {
    listen_fd: ?sys.fd_t = null,
    clients: [MAX_CLIENTS]Client = @splat(.{}),
    latest_json: [STATE_BUF_CAP]u8 = undefined,
    latest_len: usize = 0,

    pub fn init(port: u16) HudServer {
        if (port == 0) return .{};
        const fd = sys.tcpListen(.{ .ip = .{ 0, 0, 0, 0 }, .port = port }) catch |err| {
            std.debug.print("[hud] Failed to bind port {d}: {s} (HUD disabled)\n", .{ port, @errorName(err) });
            return .{};
        };
        return .{ .listen_fd = fd };
    }

    pub fn deinit(self: *HudServer) void {
        for (&self.clients) |*cl| {
            if (cl.mode != .free) cl.close();
        }
        if (self.listen_fd) |fd| {
            sys.closeFd(fd);
            self.listen_fd = null;
        }
    }

    pub fn isEnabled(self: *const HudServer) bool {
        return self.listen_fd != null;
    }

    pub fn tick(self: *HudServer) void {
        const lfd = self.listen_fd orelse return;
        const now = sys.nowMs();

        // 1. Service existing client reads/writes and evict expired/EOF/stalled clients first
        // so freed slots are immediately available for new connections.
        for (&self.clients) |*cl| {
            switch (cl.mode) {
                .free => {},
                .reading_req => {
                    if (now -| cl.last_io_ms >= CLIENT_IDLE_TIMEOUT_MS or now -| cl.created_ms >= CLIENT_IDLE_TIMEOUT_MS) {
                        cl.close();
                        continue;
                    }
                    self.serviceRead(cl);
                },
                .sending_html => {
                    if (now -| cl.last_io_ms >= CLIENT_IDLE_TIMEOUT_MS or now -| cl.created_ms >= CLIENT_IDLE_TIMEOUT_MS) {
                        cl.close();
                        continue;
                    }
                    self.serviceWriteHtml(cl);
                },
                .sending_small => {
                    if (now -| cl.last_io_ms >= CLIENT_IDLE_TIMEOUT_MS or now -| cl.created_ms >= CLIENT_IDLE_TIMEOUT_MS) {
                        cl.close();
                        continue;
                    }
                    self.serviceWriteSmall(cl);
                },
                .sse => {
                    if (cl.out_len > 0 and (now -| cl.last_io_ms) >= CLIENT_IDLE_TIMEOUT_MS) {
                        cl.close();
                        continue;
                    }
                    self.serviceSse(cl);
                },
            }
        }

        // 2. Accept pending connections; if all slots are full, evict an idle/incomplete
        // `.reading_req` socket before touching a live OBS `.sse` stream, and only fall
        // back to evicting the oldest `.sse` slot when no `.reading_req` slots exist.
        while (sys.tcpAccept(lfd)) |cfd| {
            var target: ?*Client = null;
            for (&self.clients) |*cl| {
                if (cl.mode == .free) {
                    target = cl;
                    break;
                }
            }
            if (target == null) {
                var oldest_empty_req: ?*Client = null;
                var oldest_req: ?*Client = null;
                var oldest_sse: ?*Client = null;
                for (&self.clients) |*cl| {
                    switch (cl.mode) {
                        .reading_req => {
                            if (cl.req_len == 0) {
                                if (oldest_empty_req == null or cl.created_ms < oldest_empty_req.?.created_ms) {
                                    oldest_empty_req = cl;
                                }
                            }
                            if (oldest_req == null or cl.created_ms < oldest_req.?.created_ms) {
                                oldest_req = cl;
                            }
                        },
                        .sse => {
                            if (oldest_sse == null or cl.created_ms < oldest_sse.?.created_ms) {
                                oldest_sse = cl;
                            }
                        },
                        .free, .sending_html, .sending_small => {},
                    }
                }
                if (oldest_empty_req orelse oldest_req orelse oldest_sse) |victim| {
                    victim.close();
                    target = victim;
                }
            }
            if (target) |cl| {
                cl.* = .{};
                cl.fd = cfd;
                cl.mode = .reading_req;
                cl.created_ms = now;
                cl.last_io_ms = now;
            } else {
                sys.closeFd(cfd);
            }
        }
    }

    pub fn broadcast(self: *HudServer, json: []const u8) void {
        if (self.listen_fd == null) return;
        const n = @min(json.len, STATE_BUF_CAP);
        @memcpy(self.latest_json[0..n], json[0..n]);
        self.latest_len = n;

        for (&self.clients) |*cl| {
            if (cl.mode != .sse) continue;
            self.queueSseFrame(cl, json[0..n]);
            self.flushOutBuf(cl);
        }
    }

    fn serviceRead(self: *HudServer, cl: *Client) void {
        if (cl.req_len >= cl.req_buf.len) {
            cl.close();
            return;
        }
        switch (sys.fdRead(cl.fd, cl.req_buf[cl.req_len..])) {
            .bytes => |n| {
                cl.req_len += n;
                if (n > 0) cl.last_io_ms = sys.nowMs();
                const req = cl.req_buf[0..cl.req_len];
                if (std.mem.indexOf(u8, req, "\r\n\r\n") != null or std.mem.indexOf(u8, req, "\n\n") != null) {
                    self.dispatchHttp(cl, req);
                }
            },
            .would_block => {},
            .eof, .err => cl.close(),
        }
    }

    fn dispatchHttp(self: *HudServer, cl: *Client, req: []const u8) void {
        // Parse request line: "GET /path?query HTTP/1.1\r\n"
        const line_end = std.mem.indexOf(u8, req, "\r\n") orelse std.mem.indexOf(u8, req, "\n") orelse req.len;
        const line = req[0..line_end];
        var parts = std.mem.splitScalar(u8, line, ' ');
        const method = parts.next() orelse "";
        const raw_target = parts.next() orelse "/";
        const path = if (std.mem.indexOfScalar(u8, raw_target, '?')) |q| raw_target[0..q] else raw_target;

        if (!std.mem.eql(u8, method, "GET")) {
            const resp = "HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            @memcpy(cl.out_buf[0..resp.len], resp);
            cl.out_len = resp.len;
            cl.out_off = 0;
            cl.mode = .sending_small;
            self.serviceWriteSmall(cl);
            return;
        }

        if (std.mem.eql(u8, path, "/events")) {
            const hud_hash: u64 = std.hash.Wyhash.hash(0, HUD_HTML);
            const hdr = std.fmt.bufPrint(
                &cl.out_buf,
                "HTTP/1.1 200 OK\r\n" ++
                    "Content-Type: text/event-stream\r\n" ++
                    "Cache-Control: no-store, no-cache\r\n" ++
                    "Connection: keep-alive\r\n" ++
                    "Access-Control-Allow-Origin: *\r\n" ++
                    "\r\n" ++
                    "event: version\ndata: {x}\n\n",
                .{hud_hash},
            ) catch {
                cl.close();
                return;
            };
            cl.out_len = hdr.len;
            cl.out_off = 0;
            cl.mode = .sse;
            if (self.latest_len > 0) {
                self.queueSseFrame(cl, self.latest_json[0..self.latest_len]);
            }
            self.flushOutBuf(cl);
            return;
        }

        if (std.mem.eql(u8, path, "/state")) {
            const body = if (self.latest_len > 0) self.latest_json[0..self.latest_len] else "{}";
            const msg = std.fmt.bufPrint(
                &cl.out_buf,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nCache-Control: no-cache\r\nAccess-Control-Allow-Origin: *\r\nContent-Length: {d}\r\nConnection: close\r\n\r\n{s}",
                .{ body.len, body },
            ) catch {
                cl.close();
                return;
            };
            cl.out_len = msg.len;
            cl.out_off = 0;
            cl.mode = .sending_small;
            self.serviceWriteSmall(cl);
            return;
        }

        if (std.mem.eql(u8, path, "/") or std.mem.eql(u8, path, "/index.html") or std.mem.eql(u8, path, "/hud")) {
            const hdr = std.fmt.bufPrint(
                &cl.out_buf,
                "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nCache-Control: no-store, no-cache, must-revalidate\r\nContent-Length: {d}\r\nConnection: close\r\n\r\n",
                .{HUD_HTML.len},
            ) catch {
                cl.close();
                return;
            };
            cl.out_len = hdr.len;
            cl.out_off = 0;
            cl.html_off = 0;
            cl.mode = .sending_html;
            self.serviceWriteHtml(cl);
            return;
        }

        const resp = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        @memcpy(cl.out_buf[0..resp.len], resp);
        cl.out_len = resp.len;
        cl.out_off = 0;
        cl.mode = .sending_small;
        self.serviceWriteSmall(cl);
    }

    fn flushOutBuf(self: *HudServer, cl: *Client) void {
        _ = self;
        while (cl.out_off < cl.out_len) {
            switch (sys.fdWrite(cl.fd, cl.out_buf[cl.out_off..cl.out_len])) {
                .bytes => |n| {
                    cl.out_off += n;
                    if (n == 0) break;
                    cl.last_io_ms = sys.nowMs();
                },
                .would_block => break,
                .err => {
                    cl.close();
                    return;
                },
            }
        }
        if (cl.out_off >= cl.out_len) {
            cl.out_off = 0;
            cl.out_len = 0;
        }
    }

    fn serviceWriteSmall(self: *HudServer, cl: *Client) void {
        self.flushOutBuf(cl);
        if (cl.mode != .free and cl.out_len == 0) {
            cl.close();
        }
    }

    fn serviceWriteHtml(self: *HudServer, cl: *Client) void {
        if (cl.out_len > 0) {
            self.flushOutBuf(cl);
            if (cl.mode == .free or cl.out_len > 0) return;
        }
        while (cl.html_off < HUD_HTML.len) {
            switch (sys.fdWrite(cl.fd, HUD_HTML[cl.html_off..])) {
                .bytes => |n| {
                    cl.html_off += n;
                    if (n == 0) return;
                    cl.last_io_ms = sys.nowMs();
                },
                .would_block => return,
                .err => {
                    cl.close();
                    return;
                },
            }
        }
        cl.close();
    }

    fn serviceSse(self: *HudServer, cl: *Client) void {
        // Detect peer disconnect via non-blocking read.
        var discard: [64]u8 = undefined;
        switch (sys.fdRead(cl.fd, &discard)) {
            .eof, .err => {
                cl.close();
                return;
            },
            .bytes, .would_block => {},
        }
        self.flushOutBuf(cl);
    }

    fn queueSseFrame(self: *HudServer, cl: *Client, json: []const u8) void {
        _ = self;
        const needed = 6 + json.len + 2; // "data: " + json + "\n\n"
        if (needed > cl.out_buf.len) return;

        // Compact unsent data to the front if needed.
        if (cl.out_off > 0 and cl.out_len > cl.out_off) {
            const rem = cl.out_len - cl.out_off;
            std.mem.copyForwards(u8, cl.out_buf[0..rem], cl.out_buf[cl.out_off..cl.out_len]);
            cl.out_len = rem;
            cl.out_off = 0;
        } else if (cl.out_off == cl.out_len) {
            cl.out_len = 0;
            cl.out_off = 0;
        }
        const was_empty = cl.out_len == 0;
        // If buffer is completely full on a stalled socket, close cleanly.
        if (cl.out_len + needed > cl.out_buf.len) {
            cl.close();
            return;
        }
        @memcpy(cl.out_buf[cl.out_len .. cl.out_len + 6], "data: ");
        cl.out_len += 6;
        @memcpy(cl.out_buf[cl.out_len .. cl.out_len + json.len], json);
        cl.out_len += json.len;
        @memcpy(cl.out_buf[cl.out_len .. cl.out_len + 2], "\n\n");
        cl.out_len += 2;
        if (was_empty) {
            cl.last_io_ms = sys.nowMs();
        }
    }
};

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
