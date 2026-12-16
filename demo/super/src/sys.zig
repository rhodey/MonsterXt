const std = @import("std");
const builtin = @import("builtin");
const posix = std.posix;
const c = std.c;

pub const fd_t = posix.fd_t;
pub const pid_t = posix.pid_t;

/// Returns `c_allocator` in release modes (`.safe`/`.fast`/`.small`) to avoid Zig 0.17's
/// non-reusing `SafeAllocator` bump-bucket churn over multi-week 24/7 runs, while keeping
/// `fallback` (`init.gpa`) in `.debug` builds. Unit tests continue using `std.testing.allocator`.
pub fn prodAllocator(fallback: std.mem.Allocator) std.mem.Allocator {
    return if (builtin.mode == .debug) fallback else std.heap.c_allocator;
}

/// Global stop flag flipped by SIGINT or SIGTERM.
pub var stop_requested = std.atomic.Value(bool).init(false);

fn handleStopSignal(_: posix.SIG) callconv(.c) void {
    stop_requested.store(true, .release);
}

pub fn installStopSignals() void {
    const act = posix.Sigaction{
        .handler = .{ .handler = handleStopSignal },
        .mask = posix.sigemptyset(),
        .flags = 0,
    };
    posix.sigaction(.INT, &act, null);
    posix.sigaction(.TERM, &act, null);

    // Ignore SIGPIPE (dead sockets return EPIPE) and SIGHUP (detached runs survive TTY close).
    const ign = posix.Sigaction{
        .handler = .{ .handler = posix.SIG.IGN },
        .mask = posix.sigemptyset(),
        .flags = 0,
    };
    posix.sigaction(.PIPE, &ign, null);
    posix.sigaction(.HUP, &ign, null);
}

var last_monotonic_ms = std.atomic.Value(u64).init(0);

/// Strictly non-decreasing monotonic milliseconds (never jumps backward or returns 0 on error).
pub fn nowMs() u64 {
    const clock_id = if (@hasField(c.CLOCK, "MONOTONIC_RAW"))
        c.CLOCK.MONOTONIC_RAW
    else
        c.CLOCK.MONOTONIC;
    var ts: c.timespec = .{ .sec = 0, .nsec = 0 };
    const prev = last_monotonic_ms.load(.monotonic);
    if (c.clock_gettime(clock_id, &ts) != 0) return prev;
    const sec: u64 = @intCast(@max(ts.sec, 0));
    const nsec: u64 = @intCast(@max(ts.nsec, 0));
    const sample = sec *| 1000 +| nsec / 1_000_000;
    if (sample <= prev) return prev;
    var cur = prev;
    while (sample > cur) {
        if (last_monotonic_ms.cmpxchgWeak(cur, sample, .monotonic, .monotonic)) |observed| {
            cur = observed;
        } else {
            return sample;
        }
    }
    return cur;
}

/// Wall-clock UTC epoch seconds.
pub fn nowUtcSec() u64 {
    var ts: c.timespec = .{ .sec = 0, .nsec = 0 };
    if (c.clock_gettime(c.CLOCK.REALTIME, &ts) != 0) return 0;
    return @intCast(@max(ts.sec, 0));
}

/// Format current UTC time as "Z[HH:MM:SS]".
pub fn formatUtcTime(buf: *[11]u8) []const u8 {
    const day_secs = std.time.epoch.EpochSeconds.getDaySeconds(.{ .secs = nowUtcSec() });
    return std.fmt.bufPrint(buf, "Z[{d:0>2}:{d:0>2}:{d:0>2}]", .{
        day_secs.getHoursIntoDay(),
        day_secs.getMinutesIntoHour(),
        day_secs.getSecondsIntoMinute(),
    }) catch "Z[00:00:00]";
}

/// Format current UTC date as "YYYY-MM-DD".
pub fn formatUtcDate(buf: *[10]u8) []const u8 {
    const epoch_day = std.time.epoch.EpochSeconds.getEpochDay(.{ .secs = nowUtcSec() });
    const yd = epoch_day.calculateYearDay();
    const md = yd.calculateMonthDay();
    return std.fmt.bufPrint(buf, "{d:0>4}-{d:0>2}-{d:0>2}", .{
        yd.year,
        md.month.numeric(),
        md.day_index + 1,
    }) catch "0000-00-00";
}

pub fn sleepMs(ms: u32) void {
    const req = c.timespec{
        .sec = @intCast(ms / 1000),
        .nsec = @intCast(@as(u64, ms % 1000) * 1_000_000),
    };
    _ = c.nanosleep(&req, null);
}

/// IPv4 socket address ("a.b.c.d:port").
pub const SockAddrV4 = struct {
    ip: [4]u8,
    port: u16,

    pub fn parse(text: []const u8) !SockAddrV4 {
        const colon = std.mem.lastIndexOfScalar(u8, text, ':') orelse return error.InvalidAddress;
        const host = text[0..colon];
        const port_str = text[colon + 1 ..];
        const port = try std.fmt.parseInt(u16, port_str, 10);

        if (std.mem.eql(u8, host, "localhost")) {
            return .{ .ip = .{ 127, 0, 0, 1 }, .port = port };
        }
        var ip: [4]u8 = undefined;
        var it = std.mem.splitScalar(u8, host, '.');
        var i: usize = 0;
        while (it.next()) |part| {
            if (i >= 4) return error.InvalidAddress;
            ip[i] = try std.fmt.parseInt(u8, part, 10);
            i += 1;
        }
        if (i != 4) return error.InvalidAddress;
        return .{ .ip = ip, .port = port };
    }

    pub fn toPosix(self: SockAddrV4) posix.sockaddr.in {
        return .{
            .family = posix.AF.INET,
            .port = std.mem.nativeToBig(u16, self.port),
            .addr = @bitCast(self.ip),
            .zero = .{ 0, 0, 0, 0, 0, 0, 0, 0 },
        };
    }

    pub fn format(self: SockAddrV4, writer: *std.Io.Writer) std.Io.Writer.Error!void {
        try writer.print("{d}.{d}.{d}.{d}:{d}", .{
            self.ip[0], self.ip[1], self.ip[2], self.ip[3], self.port,
        });
    }
};

pub fn setNonBlock(fd: fd_t) !void {
    const flags = c.fcntl(fd, posix.F.GETFL);
    if (flags < 0) return error.FcntlFailed;
    const nonblock: c_int = @bitCast(posix.O{ .NONBLOCK = true });
    if (c.fcntl(fd, posix.F.SETFL, flags | nonblock) < 0) return error.FcntlFailed;
}

pub fn setCloExec(fd: fd_t) !void {
    const flags = c.fcntl(fd, posix.F.GETFD);
    if (flags < 0) return error.FcntlFailed;
    if (c.fcntl(fd, posix.F.SETFD, flags | @as(c_int, posix.FD_CLOEXEC)) < 0) return error.FcntlFailed;
}

pub fn setReuseAddr(fd: fd_t) void {
    const one: c_int = 1;
    posix.setsockopt(fd, posix.SOL.SOCKET, posix.SO.REUSEADDR, std.mem.asBytes(&one)) catch {};
}

pub fn setTcpNoDelay(fd: fd_t) void {
    const one: c_int = 1;
    posix.setsockopt(fd, posix.IPPROTO.TCP, posix.TCP.NODELAY, std.mem.asBytes(&one)) catch {};
}

pub fn setTcpKeepAlive(fd: fd_t) void {
    const one: c_int = 1;
    posix.setsockopt(fd, posix.SOL.SOCKET, posix.SO.KEEPALIVE, std.mem.asBytes(&one)) catch {};
    const idle_sec: c_int = 10;
    const intvl_sec: c_int = 3;
    const cnt: c_int = 3;
    if (builtin.os.tag == .macos) {
        const TCP_KEEPALIVE: u32 = 0x10;
        const TCP_KEEPINTVL: u32 = 0x101;
        const TCP_KEEPCNT: u32 = 0x102;
        posix.setsockopt(fd, posix.IPPROTO.TCP, TCP_KEEPALIVE, std.mem.asBytes(&idle_sec)) catch {};
        posix.setsockopt(fd, posix.IPPROTO.TCP, TCP_KEEPINTVL, std.mem.asBytes(&intvl_sec)) catch {};
        posix.setsockopt(fd, posix.IPPROTO.TCP, TCP_KEEPCNT, std.mem.asBytes(&cnt)) catch {};
    } else if (builtin.os.tag == .linux) {
        posix.setsockopt(fd, posix.IPPROTO.TCP, posix.TCP.KEEPIDLE, std.mem.asBytes(&idle_sec)) catch {};
        posix.setsockopt(fd, posix.IPPROTO.TCP, posix.TCP.KEEPINTVL, std.mem.asBytes(&intvl_sec)) catch {};
        posix.setsockopt(fd, posix.IPPROTO.TCP, posix.TCP.KEEPCNT, std.mem.asBytes(&cnt)) catch {};
    }
}

pub fn closeFd(fd: fd_t) void {
    _ = c.close(fd);
}

pub fn udpBind(addr: SockAddrV4) !fd_t {
    const fd = c.socket(posix.AF.INET, posix.SOCK.DGRAM, 0);
    if (fd < 0) return error.SocketFailed;
    errdefer closeFd(fd);

    try setCloExec(fd);
    setReuseAddr(fd);
    try setNonBlock(fd);

    var sa = addr.toPosix();
    if (c.bind(fd, @ptrCast(&sa), @sizeOf(posix.sockaddr.in)) < 0) {
        return error.BindFailed;
    }
    return fd;
}

var last_udp_send_err_ms = std.atomic.Value(u64).init(0);

pub fn udpSendTo(fd: fd_t, data: []const u8, dest: SockAddrV4) void {
    var sa = dest.toPosix();
    const rc = c.sendto(fd, data.ptr, data.len, 0, @ptrCast(&sa), @sizeOf(posix.sockaddr.in));
    if (rc < 0) {
        const err = c.errno(rc);
        if (err == .AGAIN or err == .INTR) return;
        const now = nowMs();
        const prev = last_udp_send_err_ms.load(.monotonic);
        if ((prev == 0 or (now -| prev) >= 5_000) and
            last_udp_send_err_ms.cmpxchgStrong(prev, now, .monotonic, .monotonic) == null)
        {
            const hint: []const u8 = if (builtin.os.tag == .macos and err == .HOSTUNREACH)
                " (macOS Local Network Privacy?)"
            else
                "";
            std.debug.print("[sys] udpSendTo({d}.{d}.{d}.{d}:{d}) failed: {s}{s}\n", .{
                dest.ip[0], dest.ip[1], dest.ip[2], dest.ip[3], dest.port, @tagName(err), hint,
            });
        }
    }
}

/// Non-blocking UDP receive. Returns null when no packet is waiting.
pub fn udpRecv(fd: fd_t, buf: []u8) ?[]const u8 {
    const n = c.recvfrom(fd, buf.ptr, buf.len, 0, null, null);
    if (n <= 0) return null;
    return buf[0..@intCast(n)];
}

pub fn tcpListen(addr: SockAddrV4) !fd_t {
    const fd = c.socket(posix.AF.INET, posix.SOCK.STREAM, 0);
    if (fd < 0) return error.SocketFailed;
    errdefer closeFd(fd);

    try setCloExec(fd);
    setReuseAddr(fd);
    try setNonBlock(fd);

    var sa = addr.toPosix();
    if (c.bind(fd, @ptrCast(&sa), @sizeOf(posix.sockaddr.in)) < 0) {
        return error.BindFailed;
    }
    if (c.listen(fd, 16) < 0) {
        return error.ListenFailed;
    }
    return fd;
}

/// Non-blocking accept. Returns null on EAGAIN/EWOULDBLOCK.
pub fn tcpAccept(listen_fd: fd_t) ?fd_t {
    const fd = c.accept(listen_fd, null, null);
    if (fd < 0) return null;
    setCloExec(fd) catch {
        closeFd(fd);
        return null;
    };
    setNonBlock(fd) catch {
        closeFd(fd);
        return null;
    };
    setTcpNoDelay(fd);
    setTcpKeepAlive(fd);
    return fd;
}

pub const ConnectResult = struct {
    fd: fd_t,
    connected: bool,
};

/// Start a non-blocking TCP connect. Returns null if socket creation or immediate connect fails.
pub fn tcpConnectNonBlock(dest: SockAddrV4) ?ConnectResult {
    const fd = c.socket(posix.AF.INET, posix.SOCK.STREAM, 0);
    if (fd < 0) return null;
    setCloExec(fd) catch {
        closeFd(fd);
        return null;
    };
    setNonBlock(fd) catch {
        closeFd(fd);
        return null;
    };
    setTcpNoDelay(fd);
    setTcpKeepAlive(fd);

    var sa = dest.toPosix();
    const rc = c.connect(fd, @ptrCast(&sa), @sizeOf(posix.sockaddr.in));
    if (rc == 0) {
        return .{ .fd = fd, .connected = true };
    }
    const err = c.errno(rc);
    if (err == .INPROGRESS or err == .AGAIN) {
        return .{ .fd = fd, .connected = false };
    }
    closeFd(fd);
    return null;
}

/// Check if an in-progress non-blocking TCP connect succeeded once POLLOUT fires.
pub fn tcpConnectOk(fd: fd_t) bool {
    var so_err: c_int = 0;
    var len: posix.socklen_t = @sizeOf(c_int);
    const rc = c.getsockopt(fd, posix.SOL.SOCKET, posix.SO.ERROR, &so_err, &len);
    return rc == 0 and so_err == 0;
}

pub const ReadResult = union(enum) {
    bytes: usize,
    would_block,
    eof,
    err,
};

pub fn fdRead(fd: fd_t, buf: []u8) ReadResult {
    const n = c.read(fd, buf.ptr, buf.len);
    if (n > 0) return .{ .bytes = @intCast(n) };
    if (n == 0) return .eof;
    const e = c.errno(n);
    if (e == .AGAIN or e == .INTR) return .would_block;
    return .err;
}

pub const WriteResult = union(enum) {
    bytes: usize,
    would_block,
    err,
};

pub fn fdWrite(fd: fd_t, data: []const u8) WriteResult {
    const n = c.write(fd, data.ptr, data.len);
    if (n >= 0) return .{ .bytes = @intCast(n) };
    const e = c.errno(n);
    if (e == .AGAIN or e == .INTR) return .would_block;
    return .err;
}

pub const LifelinePipe = struct {
    rd: fd_t,
    wr: fd_t,

    pub fn open() !LifelinePipe {
        var fds: [2]fd_t = .{ -1, -1 };
        if (c.pipe(&fds) != 0) return error.PipeFailed;
        errdefer {
            if (fds[0] >= 0) closeFd(fds[0]);
            if (fds[1] >= 0) closeFd(fds[1]);
        }
        try setCloExec(fds[0]);
        try setCloExec(fds[1]);
        try setNonBlock(fds[0]);
        return .{ .rd = fds[0], .wr = fds[1] };
    }

    pub fn close(self: *LifelinePipe) void {
        if (self.rd >= 0) closeFd(self.rd);
        if (self.wr >= 0) closeFd(self.wr);
        self.rd = -1;
        self.wr = -1;
    }
};

extern "c" fn socketpair(domain: c_int, sock_type: c_int, protocol: c_int, sv: *[2]fd_t) c_int;

pub const SocketPair = struct {
    parent: fd_t,
    child: fd_t,

    pub fn open() !SocketPair {
        var fds: [2]fd_t = .{ -1, -1 };
        if (socketpair(posix.AF.UNIX, posix.SOCK.STREAM, 0, &fds) != 0) {
            return error.SocketPairFailed;
        }
        errdefer {
            if (fds[0] >= 0) closeFd(fds[0]);
            if (fds[1] >= 0) closeFd(fds[1]);
        }
        try setCloExec(fds[0]);
        try setCloExec(fds[1]);
        try setNonBlock(fds[0]);
        try setNonBlock(fds[1]);
        return .{ .parent = fds[0], .child = fds[1] };
    }

    pub fn close(self: *SocketPair) void {
        if (self.parent >= 0) closeFd(self.parent);
        if (self.child >= 0) closeFd(self.child);
        self.parent = -1;
        self.child = -1;
    }
};

pub fn parentPipeClosed(fd: fd_t, revents: i16) bool {
    if ((revents & (posix.POLL.HUP | posix.POLL.ERR | posix.POLL.NVAL)) != 0) return true;
    if ((revents & posix.POLL.IN) != 0) {
        var buf: [64]u8 = undefined;
        while (true) {
            switch (fdRead(fd, &buf)) {
                .bytes => continue,
                .would_block => return false,
                .eof, .err => return true,
            }
        }
    }
    return false;
}

pub fn isParentPipeClosedNow(fd: fd_t) bool {
    if (fd < 0) return true;
    var pfd: [1]posix.pollfd = .{.{ .fd = fd, .events = posix.POLL.IN, .revents = 0 }};
    const ready = posix.poll(&pfd, 0) catch return true;
    if (ready == 0 and (pfd[0].revents & (posix.POLL.HUP | posix.POLL.ERR | posix.POLL.NVAL)) == 0) {
        return false;
    }
    return parentPipeClosed(fd, pfd[0].revents);
}

extern "c" fn getpgid(pid: pid_t) pid_t;
extern "c" fn waitid(idtype: c_int, id: u32, infop: *c.siginfo_t, options: c_int) c_int;
pub extern "c" fn flock(fd: fd_t, operation: c_int) c_int;

/// Non-blocking probe: returns true if an existing file at `path` currently has an active flock
/// held by another open file description (returns false if the file does not exist or is unlocked).
pub fn isFileFlocked(path: [:0]const u8) bool {
    const fd = posix.openat(posix.AT.FDCWD, path, .{
        .ACCMODE = .RDONLY,
        .CLOEXEC = true,
    }, 0) catch |err| {
        if (err == error.FileNotFound or err == error.NotDir) return false;
        return true;
    };
    defer closeFd(fd);

    const LOCK_SH: c_int = 1;
    const LOCK_NB: c_int = 4;
    const LOCK_UN: c_int = 8;
    while (true) {
        const rc = flock(fd, LOCK_SH | LOCK_NB);
        if (rc == 0) {
            _ = flock(fd, LOCK_UN);
            return false;
        }
        const err = c.errno(rc);
        if (err == .INTR) continue;
        return true;
    }
}

pub fn killPid(pid: pid_t, sig: posix.SIG) void {
    if (pid <= 0) return;
    posix.kill(pid, sig) catch {};
}

pub fn pidAlive(pid: pid_t) bool {
    if (pid <= 0) return false;
    const rc = c.kill(pid, @enumFromInt(0));
    if (rc == 0) return true;
    return c.errno(rc) == .PERM;
}

pub fn pidInProcessGroup(pid: pid_t, pgid: pid_t) bool {
    if (pid <= 0 or pgid <= 0) return false;
    return getpgid(pid) == pgid;
}

pub fn processGroupAlive(pgid: pid_t) bool {
    if (pgid <= 0) return false;
    return c.kill(-pgid, @enumFromInt(0)) == 0;
}

pub fn waitProcessGroupGone(pgid: pid_t, max_ms: u32) bool {
    if (pgid <= 0) return true;
    const deadline = nowMs() + @as(u64, max_ms);
    while (true) {
        if (!processGroupAlive(pgid)) return true;
        if (nowMs() >= deadline) return false;
        sleepMs(5);
    }
}

pub fn isProcessGroupLeaderAlive(pid: pid_t) bool {
    if (pid <= 0) return false;
    const pgid = getpgid(pid);
    return pgid == pid and pidAlive(pid);
}

/// Peek whether `pid` has exited without reaping it (leaving the zombie waitable via WNOWAIT).
/// Returns true if the child has exited (or ECHILD), false if it is still running.
pub fn childExitedPeek(pid: pid_t) bool {
    if (pid <= 0) return true;
    const P_PID: c_int = 1;
    const WEXITED: c_int = 4;
    const WNOHANG: c_int = 1;
    const WNOWAIT: c_int = switch (builtin.os.tag) {
        .linux => 0x1000000,
        .macos => 0x00000020,
        else => @compileError("unsupported OS"),
    };
    while (true) {
        var info: c.siginfo_t = std.mem.zeroes(c.siginfo_t);
        const rc = waitid(P_PID, @intCast(pid), &info, WEXITED | WNOHANG | WNOWAIT);
        if (rc == 0) return @intFromEnum(info.signo) != 0;
        const err = c.errno(rc);
        if (err == .INTR) continue;
        return err == .CHILD;
    }
}

pub const ReapStatus = union(enum) {
    exited: u8,
    signaled: u8,
    unknown,
};

pub fn decodeWaitStatus(status: c_int) ReapStatus {
    const u: u32 = @bitCast(status);
    const sig: u8 = @truncate(u & 0x7f);
    if (sig == 0) {
        return .{ .exited = @truncate((u >> 8) & 0xff) };
    }
    if (sig != 0x7f) {
        return .{ .signaled = sig };
    }
    return .unknown;
}

pub fn formatReapStatus(st: ReapStatus, buf: *[32]u8) []const u8 {
    return switch (st) {
        .exited => |code| std.fmt.bufPrint(buf, "exit={d}", .{code}) catch "exit=?",
        .signaled => |sig| std.fmt.bufPrint(buf, "sig={d}", .{sig}) catch "sig=?",
        .unknown => "reaped",
    };
}

/// Non-blocking waitpid(pid, WNOHANG). Returns exit/signal status once reaped (or .unknown on ECHILD),
/// or null if the child is still running.
pub fn reapNonBlockStatus(pid: pid_t) ?ReapStatus {
    if (pid <= 0) return .unknown;
    var status: c_int = 0;
    while (true) {
        const rc = c.waitpid(pid, &status, posix.W.NOHANG);
        if (rc == pid) return decodeWaitStatus(status);
        if (rc == 0) return null;
        const err = c.errno(rc);
        if (err == .INTR) continue;
        if (err == .CHILD) return .unknown;
        return null;
    }
}

/// Non-blocking waitpid(pid, WNOHANG). Returns true if the child has exited and been reaped.
pub fn reapNonBlock(pid: pid_t) bool {
    return reapNonBlockStatus(pid) != null;
}

/// Poll non-blocking waitpid until the child is reaped or `max_ms` elapses.
pub fn reapBlockingBounded(pid: pid_t, max_ms: u32) bool {
    if (pid <= 0) return true;
    const deadline = nowMs() + @as(u64, max_ms);
    while (true) {
        if (reapNonBlock(pid)) return true;
        if (nowMs() >= deadline) return false;
        sleepMs(5);
    }
}

extern "c" fn clonefile(src: [*:0]const u8, dst: [*:0]const u8, flags: u32) c_int;

pub fn getFileSize(path: [:0]const u8) ?u64 {
    if (builtin.os.tag == .linux) {
        const linux = std.os.linux;
        var stx: linux.Statx = undefined;
        if (c.statx(posix.AT.FDCWD, path.ptr, 0, .{ .SIZE = true }, &stx) != 0) return null;
        return stx.size;
    }
    var st: c.Stat = undefined;
    if (c.stat(path.ptr, &st) != 0 or st.size < 0) return null;
    return @intCast(st.size);
}

fn fsyncFd(fd: fd_t) bool {
    while (true) {
        const rc = c.fsync(fd);
        if (rc == 0) return true;
        const e = c.errno(rc);
        if (e == .INTR) continue;
        if (e == .INVAL or e == .ROFS) return true;
        return false;
    }
}

fn fsyncParentDir(path: [:0]const u8) void {
    var dir_buf: [4096]u8 = undefined;
    const dir_path: [:0]const u8 = blk: {
        const slash = std.mem.lastIndexOfScalar(u8, path, '/') orelse break :blk ".";
        if (slash == 0) break :blk "/";
        if (slash >= dir_buf.len) return;
        @memcpy(dir_buf[0..slash], path[0..slash]);
        dir_buf[slash] = 0;
        break :blk dir_buf[0..slash :0];
    };
    const dir_fd = posix.openat(posix.AT.FDCWD, dir_path, .{
        .ACCMODE = .RDONLY,
        .DIRECTORY = true,
        .CLOEXEC = true,
    }, 0) catch return;
    defer closeFd(dir_fd);
    _ = fsyncFd(dir_fd);
}

pub fn copyFileFallback(src_path: [:0]const u8, dst_path: [:0]const u8, max_copy_bytes: u64) bool {
    if (stop_requested.load(.acquire)) return false;
    const src_fd = posix.openat(posix.AT.FDCWD, src_path, .{
        .ACCMODE = .RDONLY,
        .CLOEXEC = true,
    }, 0) catch return false;
    defer closeFd(src_fd);

    const dst_fd = posix.openat(posix.AT.FDCWD, dst_path, .{
        .ACCMODE = .WRONLY,
        .CREAT = true,
        .TRUNC = true,
        .CLOEXEC = true,
    }, 0o644) catch return false;
    defer closeFd(dst_fd);

    if (builtin.os.tag == .linux) {
        const FICLONE: u32 = 0x40049409;
        if (std.os.linux.ioctl(dst_fd, FICLONE, @as(usize, @intCast(src_fd))) == 0) {
            if (stop_requested.load(.acquire)) return false;
            return fsyncFd(dst_fd);
        }
    }

    var buf: [65536]u8 = undefined;
    var remaining: u64 = max_copy_bytes;
    while (remaining > 0) {
        if (stop_requested.load(.acquire)) return false;
        const to_read: usize = @intCast(@min(remaining, buf.len));
        const n = c.read(src_fd, &buf, to_read);
        if (n == 0) break;
        if (n < 0) {
            if (c.errno(n) == .INTR) continue;
            return false;
        }
        var off: usize = 0;
        const limit: usize = @intCast(n);
        while (off < limit) {
            if (stop_requested.load(.acquire)) return false;
            const w = c.write(dst_fd, buf[off..limit].ptr, limit - off);
            if (w < 0) {
                if (c.errno(w) == .INTR) continue;
                return false;
            }
            if (w == 0) return false;
            off += @intCast(w);
        }
        remaining -= @as(u64, @intCast(limit));
    }
    if (stop_requested.load(.acquire)) return false;
    return fsyncFd(dst_fd);
}

pub fn fdMatchesPath(fd: fd_t, path: [:0]const u8) bool {
    if (builtin.os.tag == .linux) {
        const linux = std.os.linux;
        var st_fd: linux.Statx = undefined;
        var st_path: linux.Statx = undefined;
        if (c.statx(fd, "", linux.AT.EMPTY_PATH, .{ .INO = true }, &st_fd) != 0) return false;
        if (c.statx(posix.AT.FDCWD, path.ptr, 0, .{ .INO = true }, &st_path) != 0) return false;
        return st_fd.dev_major == st_path.dev_major and
            st_fd.dev_minor == st_path.dev_minor and
            st_fd.ino == st_path.ino;
    }
    var st_fd: c.Stat = undefined;
    var st_path: c.Stat = undefined;
    if (c.fstat(fd, &st_fd) != 0) return false;
    if (c.stat(path.ptr, &st_path) != 0) return false;
    return st_fd.dev == st_path.dev and st_fd.ino == st_path.ino;
}

pub fn ensureAppendMode(fd: fd_t) void {
    const flags = c.fcntl(fd, posix.F.GETFL);
    if (flags < 0) return;
    const append_bit: c_int = @bitCast(posix.O{ .APPEND = true });
    if ((flags & append_bit) == 0) {
        _ = c.fcntl(fd, posix.F.SETFL, flags | append_bit);
    }
}

pub const RotateStatus = enum {
    skipped,
    rotated,
    failed,
};

/// Rotate `path` to `backup_path` in place when size >= `max_bytes`, keeping inherited O_APPEND fds valid.
pub fn rotateFileInPlace(
    path: [:0]const u8,
    backup_path: [:0]const u8,
    max_bytes: u64,
) RotateStatus {
    if (stop_requested.load(.acquire)) return .skipped;
    const size = getFileSize(path) orelse return .skipped;
    if (size < max_bytes) return .skipped;

    var tmp_buf: [4104]u8 = undefined;
    if (backup_path.len + 5 > tmp_buf.len) return .failed;
    @memcpy(tmp_buf[0..backup_path.len], backup_path);
    @memcpy(tmp_buf[backup_path.len .. backup_path.len + 4], ".tmp");
    tmp_buf[backup_path.len + 4] = 0;
    const tmp_path: [:0]const u8 = tmp_buf[0 .. backup_path.len + 4 :0];

    _ = c.unlink(tmp_path.ptr);
    const cloned = if (builtin.os.tag == .macos) clonefile(path.ptr, tmp_path.ptr, 0) == 0 else false;
    if (cloned) {
        const tmp_fd = posix.openat(posix.AT.FDCWD, tmp_path, .{
            .ACCMODE = .RDONLY,
            .CLOEXEC = true,
        }, 0) catch {
            _ = c.unlink(tmp_path.ptr);
            return .failed;
        };
        const synced = fsyncFd(tmp_fd);
        closeFd(tmp_fd);
        if (!synced) {
            _ = c.unlink(tmp_path.ptr);
            return .failed;
        }
    } else if (!copyFileFallback(path, tmp_path, size)) {
        _ = c.unlink(tmp_path.ptr);
        return if (stop_requested.load(.acquire)) .skipped else .failed;
    }
    if (stop_requested.load(.acquire)) {
        _ = c.unlink(tmp_path.ptr);
        return .skipped;
    }
    if (c.rename(tmp_path.ptr, backup_path.ptr) != 0) {
        _ = c.unlink(tmp_path.ptr);
        return .failed;
    }
    fsyncParentDir(backup_path);

    const fd = posix.openat(posix.AT.FDCWD, path, .{
        .ACCMODE = .WRONLY,
        .TRUNC = true,
        .CLOEXEC = true,
    }, 0) catch return .failed;
    closeFd(fd);
    return .rotated;
}

/// Open a POSIX UART serial device (e.g. /dev/ttyUSB0) in raw 8N1 non-blocking mode.
/// Supports standard rates up to 4 Mbaud plus arbitrary rates (e.g. 6M) via Linux termios2.
pub fn uartOpen(path: []const u8, baud: u32) !fd_t {
    if (baud == 0) return error.UnsupportedBaudRate;
    const fd = try posix.openat(posix.AT.FDCWD, path, .{
        .ACCMODE = .RDWR,
        .NOCTTY = true,
        .NONBLOCK = true,
        .CLOEXEC = true,
    }, 0);
    errdefer closeFd(fd);

    if (builtin.os.tag == .linux) {
        const linux = std.os.linux;
        const CFlag = @FieldType(linux.termios, "cflag");
        const base_cflag: CFlag = .{
            .CSIZE = .CS8,
            .CREAD = true,
            .CLOCAL = true,
            .PARENB = false,
            .CSTOPB = false,
            .CRTSCTS = false,
        };
        const std_speed: ?linux.speed_t = switch (baud) {
            115200 => .B115200,
            230400 => .B230400,
            460800 => .B460800,
            921600 => .B921600,
            1000000 => .B1000000,
            2000000 => .B2000000,
            3000000 => .B3000000,
            4000000 => .B4000000,
            else => null,
        };
        if (std_speed) |speed| {
            var tio: linux.termios = undefined;
            if (linux.errno(linux.tcgetattr(fd, &tio)) != .SUCCESS) return error.NotATerminal;
            // Raw 8N1, no flow control, no echo, no canonical line buffering.
            tio.iflag = .{};
            tio.oflag = .{};
            tio.lflag = .{};
            tio.cflag = base_cflag;
            tio.cc[@intFromEnum(linux.V.MIN)] = 0;
            tio.cc[@intFromEnum(linux.V.TIME)] = 0;

            const cbaud_mask: u32 = 0o010017;
            var cflag_bits: u32 = @bitCast(tio.cflag);
            cflag_bits = (cflag_bits & ~cbaud_mask) | @intFromEnum(speed);
            tio.cflag = @bitCast(cflag_bits);
            tio.ispeed = speed;
            tio.ospeed = speed;

            if (linux.errno(linux.tcsetattr(fd, .NOW, &tio)) != .SUCCESS) {
                return error.UnsupportedBaudRate;
            }
            return fd;
        } else {
            const Termios2 = extern struct {
                c_iflag: u32,
                c_oflag: u32,
                c_cflag: u32,
                c_lflag: u32,
                c_line: u8,
                c_cc: [19]u8,
                c_ispeed: u32,
                c_ospeed: u32,
            };
            comptime {
                std.debug.assert(@sizeOf(Termios2) == 44);
            }
            const TCGETS2: u32 = 0x802C542A;
            const TCSETS2: u32 = 0x402C542B;
            const BOTHER: u32 = 0o010000;

            var tio2: Termios2 = undefined;
            if (linux.errno(linux.ioctl(fd, TCGETS2, @intFromPtr(&tio2))) != .SUCCESS) {
                return error.NotATerminal;
            }
            tio2.c_iflag = 0;
            tio2.c_oflag = 0;
            tio2.c_lflag = 0;
            tio2.c_cflag = @as(u32, @bitCast(base_cflag)) | BOTHER;
            @memset(&tio2.c_cc, 0);
            tio2.c_ispeed = baud;
            tio2.c_ospeed = baud;
            if (linux.errno(linux.ioctl(fd, TCSETS2, @intFromPtr(&tio2))) != .SUCCESS) {
                return error.UnsupportedBaudRate;
            }
            return fd;
        }
    } else if (builtin.os.tag == .macos) {
        var tio = try posix.tcgetattr(fd);
        // Raw 8N1, no flow control, no echo, no canonical line buffering.
        tio.iflag = .{};
        tio.oflag = .{};
        tio.lflag = .{};
        tio.cflag.CSIZE = .CS8;
        tio.cflag.CREAD = true;
        tio.cflag.CLOCAL = true;
        tio.cflag.PARENB = false;
        tio.cflag.CSTOPB = false;
        if (@hasField(@TypeOf(tio.cflag), "CRTSCTS")) {
            tio.cflag.CRTSCTS = false;
        }
        tio.cc[@intFromEnum(posix.V.MIN)] = 0;
        tio.cc[@intFromEnum(posix.V.TIME)] = 0;
        // On macOS, speed_t is the literal integer baud rate in termios.
        tio.ispeed = @enumFromInt(baud);
        tio.ospeed = @enumFromInt(baud);
        try posix.tcsetattr(fd, .NOW, tio);
        return fd;
    } else {
        return error.UnsupportedOs;
    }
}

extern "c" fn shm_unlink(name: [*:0]const u8) c_int;
pub extern "c" fn shm_open(name: [*:0]const u8, oflag: c_int, ...) c_int;

/// Fixed stack buffer collecting directory entry names during a single read-only `Dir.iterate()`
/// pass so `/tmp` is never mutated while `getdirentries`/`readdir` is advancing.
pub const DirNameBatch = struct {
    names_buf: [8192]u8 = undefined,
    offsets: [128]u16 = undefined,
    lens: [128]u16 = undefined,
    count: usize = 0,
    used: usize = 0,
    truncated: bool = false,

    pub fn reset(self: *DirNameBatch) void {
        self.count = 0;
        self.used = 0;
        self.truncated = false;
    }

    pub fn push(self: *DirNameBatch, name: []const u8) bool {
        if (name.len == 0 or name.len > self.names_buf.len or name.len > std.math.maxInt(u16)) {
            return false;
        }
        if (self.count >= self.offsets.len or self.used + name.len > self.names_buf.len) {
            self.truncated = true;
            return false;
        }
        @memcpy(self.names_buf[self.used .. self.used + name.len], name);
        self.offsets[self.count] = @intCast(self.used);
        self.lens[self.count] = @intCast(name.len);
        self.used += name.len;
        self.count += 1;
        return true;
    }

    pub fn slice(self: *const DirNameBatch, idx: usize) []const u8 {
        const off: usize = self.offsets[idx];
        const len: usize = self.lens[idx];
        return self.names_buf[off .. off + len];
    }
};

/// On macOS, sweep iceoryx2 `/tmp/<prefix>*.shm_state` trampolines and unlink
/// their underlying POSIX shared-memory objects. No-op on non-macOS platforms.
pub fn cleanupShmPrefix(io: std.Io, prefix: []const u8) void {
    if (builtin.os.tag != .macos) return;
    if (prefix.len == 0) return;

    var tmp = std.Io.Dir.openDirAbsolute(io, "/tmp", .{ .iterate = true }) catch return;
    defer tmp.close(io);

    var batch: DirNameBatch = .{};
    for (0..32) |_| {
        batch.reset();
        var it = tmp.iterate();
        while (it.next(io) catch null) |entry| {
            if (!std.mem.startsWith(u8, entry.name, prefix) or
                !std.mem.endsWith(u8, entry.name, ".shm_state"))
            {
                continue;
            }
            if (!batch.push(entry.name)) {
                if (batch.truncated) break;
            }
        }
        if (batch.count == 0) break;

        var deleted_in_pass: usize = 0;
        for (0..batch.count) |idx| {
            const name = batch.slice(idx);
            var should_delete = false;
            if (tmp.openFile(io, name, .{})) |file| {
                defer file.close(io);
                var buf: [33]u8 = @splat(0);
                var n: usize = 0;
                var read_ok = true;
                while (n < buf.len) {
                    const n_raw = c.read(file.handle, buf[n..].ptr, buf.len - n);
                    if (n_raw > 0) {
                        n += @intCast(n_raw);
                        continue;
                    }
                    if (n_raw == 0) break;
                    if (c.errno(n_raw) == .INTR) continue;
                    read_ok = false;
                    break;
                }
                if (read_ok) {
                    var unlinked_ok = true;
                    if (n > 0) {
                        const nul = std.mem.indexOfScalar(u8, buf[0..n], 0) orelse @min(n, 32);
                        if (nul > 0) {
                            buf[nul] = 0;
                            while (true) {
                                const rc = shm_unlink(@ptrCast(&buf));
                                if (rc == 0) break;
                                const err = c.errno(rc);
                                if (err == .INTR) continue;
                                if (err == .NOENT) break;
                                unlinked_ok = false;
                                break;
                            }
                        }
                    }
                    should_delete = unlinked_ok;
                }
            } else |err| {
                if (err == error.FileNotFound) should_delete = false;
            }
            if (should_delete) {
                if (tmp.deleteFile(io, name)) |_| {
                    deleted_in_pass += 1;
                } else |_| {}
            }
        }
        if (deleted_in_pass == 0) break;
    }
}
