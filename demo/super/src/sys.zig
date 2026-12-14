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

pub fn udpSendTo(fd: fd_t, data: []const u8, dest: SockAddrV4) void {
    var sa = dest.toPosix();
    _ = c.sendto(fd, data.ptr, data.len, 0, @ptrCast(&sa), @sizeOf(posix.sockaddr.in));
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
extern "c" fn flock(fd: fd_t, operation: c_int) c_int;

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

fn copyFileFallback(src_path: [:0]const u8, dst_path: [:0]const u8, max_copy_bytes: u64) bool {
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

/// Open a POSIX UART serial device (e.g. /dev/ttySC0) in raw 8N1 non-blocking mode.
/// Supports SC16IS752 SPI-UART speeds up to 921600 / 1000000 baud on Raspberry Pi OS.
pub fn uartOpen(path: []const u8, baud: u32) !fd_t {
    const fd = try posix.openat(posix.AT.FDCWD, path, .{
        .ACCMODE = .RDWR,
        .NOCTTY = true,
        .NONBLOCK = true,
        .CLOEXEC = true,
    }, 0);
    errdefer closeFd(fd);

    if (builtin.os.tag == .linux) {
        const linux = std.os.linux;
        var tio: linux.termios = undefined;
        if (linux.errno(linux.tcgetattr(fd, &tio)) != .SUCCESS) return error.NotATerminal;
        // Raw 8N1, no flow control, no echo, no canonical line buffering.
        tio.iflag = .{};
        tio.oflag = .{};
        tio.lflag = .{};
        tio.cflag = .{
            .CSIZE = .CS8,
            .CREAD = true,
            .CLOCAL = true,
            .PARENB = false,
            .CSTOPB = false,
            .CRTSCTS = false,
        };
        tio.cc[@intFromEnum(linux.V.MIN)] = 0;
        tio.cc[@intFromEnum(linux.V.TIME)] = 0;

        const speed: linux.speed_t = switch (baud) {
            115200 => .B115200,
            230400 => .B230400,
            460800 => .B460800,
            921600 => .B921600,
            1000000 => .B1000000,
            else => return error.UnsupportedBaudRate,
        };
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
extern "c" fn shm_open(name: [*:0]const u8, oflag: c_int, ...) c_int;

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

test "nowMs is strictly non-decreasing" {
    var prev = nowMs();
    try std.testing.expect(prev > 0);
    for (0..1000) |_| {
        const cur = nowMs();
        try std.testing.expect(cur >= prev);
        prev = cur;
    }
}

test "cleanupShmPrefix unlinks matching macOS shm_state without touching other prefixes" {
    if (builtin.os.tag != .macos) return;
    const io = std.testing.io;
    const pid = c.getpid();

    var shm_name_buf: [32]u8 = @splat(0);
    const shm_name = try std.fmt.bufPrint(shm_name_buf[0..31], "mxt_ztest_{d}", .{pid});
    const shm_name_z: [*:0]const u8 = @ptrCast(shm_name_buf[0..shm_name.len :0]);

    const oflag_create: c_int = @bitCast(posix.O{ .ACCMODE = .RDWR, .CREAT = true, .EXCL = true });
    const fd = shm_open(shm_name_z, oflag_create, @as(c_uint, 0o600));
    try std.testing.expect(fd >= 0);
    closeFd(fd);

    var target_pfx_buf: [32]u8 = undefined;
    const target_pfx = try std.fmt.bufPrint(&target_pfx_buf, "mxtzt{d}_", .{pid});
    var other_pfx_buf: [32]u8 = undefined;
    const other_pfx = try std.fmt.bufPrint(&other_pfx_buf, "mxtzo{d}_", .{pid});

    var target_file_buf: [64]u8 = undefined;
    const target_file = try std.fmt.bufPrint(&target_file_buf, "{s}seg.shm_state", .{target_pfx});
    var other_file_buf: [64]u8 = undefined;
    const other_file = try std.fmt.bufPrint(&other_file_buf, "{s}keep.shm_state", .{other_pfx});

    var tmp = try std.Io.Dir.openDirAbsolute(io, "/tmp", .{});
    defer tmp.close(io);
    defer tmp.deleteFile(io, target_file) catch {};
    defer tmp.deleteFile(io, other_file) catch {};

    var payload: [37]u8 = @splat(0);
    @memcpy(payload[0..shm_name.len], shm_name);
    {
        const f = try tmp.createFile(io, target_file, .{});
        defer f.close(io);
        _ = c.write(f.handle, &payload, payload.len);
    }
    {
        const f = try tmp.createFile(io, other_file, .{});
        defer f.close(io);
        _ = c.write(f.handle, "keep", 4);
    }

    cleanupShmPrefix(io, target_pfx);

    // Matching .shm_state file and its kernel POSIX shm object must both be gone.
    try std.testing.expectError(error.FileNotFound, tmp.openFile(io, target_file, .{}));
    const oflag_rdonly: c_int = @bitCast(posix.O{ .ACCMODE = .RDONLY });
    const reopen = shm_open(shm_name_z, oflag_rdonly, @as(c_uint, 0));
    try std.testing.expectEqual(@as(c_int, -1), reopen);

    // Unrelated prefix must remain untouched.
    const kept = try tmp.openFile(io, other_file, .{});
    kept.close(io);
}

test "udpBind, tcpListen, tcpAccept, tcpConnectNonBlock set FD_CLOEXEC" {
    const udp_fd = try udpBind(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    defer closeFd(udp_fd);
    try std.testing.expect((c.fcntl(udp_fd, posix.F.GETFD) & @as(c_int, posix.FD_CLOEXEC)) != 0);

    const listen_fd = try tcpListen(.{ .ip = .{ 127, 0, 0, 1 }, .port = 0 });
    defer closeFd(listen_fd);
    try std.testing.expect((c.fcntl(listen_fd, posix.F.GETFD) & @as(c_int, posix.FD_CLOEXEC)) != 0);

    var sa: posix.sockaddr.in = undefined;
    var len: posix.socklen_t = @sizeOf(posix.sockaddr.in);
    try std.testing.expectEqual(@as(c_int, 0), c.getsockname(listen_fd, @ptrCast(&sa), &len));
    const port = std.mem.bigToNative(u16, sa.port);

    const conn = tcpConnectNonBlock(.{ .ip = .{ 127, 0, 0, 1 }, .port = port }) orelse return error.ConnectFailed;
    defer closeFd(conn.fd);
    try std.testing.expect((c.fcntl(conn.fd, posix.F.GETFD) & @as(c_int, posix.FD_CLOEXEC)) != 0);

    var accepted_fd: ?fd_t = null;
    var tries: usize = 0;
    while (accepted_fd == null and tries < 50) : (tries += 1) {
        accepted_fd = tcpAccept(listen_fd);
        if (accepted_fd == null) sleepMs(1);
    }
    const acc = accepted_fd orelse return error.AcceptFailed;
    defer closeFd(acc);
    try std.testing.expect((c.fcntl(acc, posix.F.GETFD) & @as(c_int, posix.FD_CLOEXEC)) != 0);

    var ka: c_int = 0;
    var ka_len: posix.socklen_t = @sizeOf(c_int);
    try std.testing.expectEqual(@as(c_int, 0), c.getsockopt(acc, posix.SOL.SOCKET, posix.SO.KEEPALIVE, &ka, &ka_len));
    try std.testing.expect(ka != 0);
    if (builtin.os.tag == .macos) {
        var idle: c_int = 0;
        var idle_len: posix.socklen_t = @sizeOf(c_int);
        try std.testing.expectEqual(@as(c_int, 0), c.getsockopt(acc, posix.IPPROTO.TCP, 0x10, &idle, &idle_len));
        try std.testing.expectEqual(@as(c_int, 10), idle);
    }
}

test "reapNonBlock handles invalid pid and ECHILD safely" {
    try std.testing.expect(reapNonBlock(0));
    try std.testing.expect(reapNonBlock(-1));
    // Non-existent child pid yields ECHILD -> reaped=true.
    try std.testing.expect(reapNonBlock(99999999));
}

test "pidAlive, isProcessGroupLeaderAlive, and childExitedPeek WNOWAIT" {
    try std.testing.expect(!pidAlive(0));
    try std.testing.expect(!pidAlive(-1));
    try std.testing.expect(!pidAlive(99999999));
    try std.testing.expect(!isProcessGroupLeaderAlive(0));
    try std.testing.expect(!isProcessGroupLeaderAlive(99999999));
    try std.testing.expect(pidAlive(c.getpid()));

    const child = try std.process.spawn(std.testing.io, .{
        .argv = &.{ "/bin/sh", "-c", "exit 0" },
        .stdin = .ignore,
        .stdout = .ignore,
        .stderr = .ignore,
    });
    const pid = child.id orelse return error.SpawnNoPid;

    var exited = false;
    var tries: usize = 0;
    while (tries < 200) : (tries += 1) {
        if (childExitedPeek(pid)) {
            exited = true;
            break;
        }
        sleepMs(5);
    }
    try std.testing.expect(exited);
    // WNOWAIT leaves the child waitable so a second peek and reapNonBlock both observe it.
    try std.testing.expect(childExitedPeek(pid));
    try std.testing.expect(reapNonBlock(pid));
}

test "rotateFileInPlace clones backup, truncates in place, and keeps O_APPEND writes hole-free" {
    const pid = c.getpid();
    var p_buf: [96]u8 = @splat(0);
    var b_buf: [96]u8 = @splat(0);
    const p_s = try std.fmt.bufPrint(p_buf[0 .. p_buf.len - 1], "/tmp/mxt_rot_{d}.log", .{pid});
    p_buf[p_s.len] = 0;
    const path: [:0]const u8 = p_buf[0..p_s.len :0];
    const b_s = try std.fmt.bufPrint(b_buf[0 .. b_buf.len - 1], "/tmp/mxt_rot_{d}.log.1", .{pid});
    b_buf[b_s.len] = 0;
    const backup: [:0]const u8 = b_buf[0..b_s.len :0];
    defer _ = c.unlink(path.ptr);
    defer _ = c.unlink(backup.ptr);

    // Open WITHOUT O_APPEND (simulates shell `> log.txt`) then enforce O_APPEND.
    const fd = try posix.openat(posix.AT.FDCWD, path, .{
        .ACCMODE = .RDWR,
        .CREAT = true,
        .TRUNC = true,
        .CLOEXEC = true,
    }, 0o644);
    defer closeFd(fd);
    ensureAppendMode(fd);

    const payload = "0123456789abcdef";
    try std.testing.expectEqual(@as(isize, payload.len), c.write(fd, payload.ptr, payload.len));
    try std.testing.expectEqual(RotateStatus.skipped, rotateFileInPlace(path, backup, payload.len + 1));
    try std.testing.expectEqual(RotateStatus.rotated, rotateFileInPlace(path, backup, payload.len));
    try std.testing.expectEqual(@as(?u64, 0), getFileSize(path));
    try std.testing.expectEqual(@as(?u64, payload.len), getFileSize(backup));

    // Subsequent write through the original fd must start at 0 (no sparse hole).
    try std.testing.expectEqual(@as(isize, 3), c.write(fd, "xyz", 3));
    try std.testing.expectEqual(@as(?u64, 3), getFileSize(path));
}

test "copyFileFallback caps bytes copied to snapshot limit" {
    const pid = c.getpid();
    var s_buf: [96]u8 = @splat(0);
    var d_buf: [96]u8 = @splat(0);
    const s_s = try std.fmt.bufPrint(s_buf[0 .. s_buf.len - 1], "/tmp/mxt_copy_src_{d}.log", .{pid});
    s_buf[s_s.len] = 0;
    const src: [:0]const u8 = s_buf[0..s_s.len :0];
    const d_s = try std.fmt.bufPrint(d_buf[0 .. d_buf.len - 1], "/tmp/mxt_copy_dst_{d}.log", .{pid});
    d_buf[d_s.len] = 0;
    const dst: [:0]const u8 = d_buf[0..d_s.len :0];
    defer _ = c.unlink(src.ptr);
    defer _ = c.unlink(dst.ptr);

    const fd = try posix.openat(posix.AT.FDCWD, src, .{
        .ACCMODE = .WRONLY,
        .CREAT = true,
        .TRUNC = true,
        .CLOEXEC = true,
    }, 0o644);
    var data: [100]u8 = undefined;
    @memset(&data, 'A');
    try std.testing.expectEqual(@as(isize, 100), c.write(fd, &data, data.len));
    closeFd(fd);

    try std.testing.expect(copyFileFallback(src, dst, 40));
    try std.testing.expectEqual(@as(?u64, 40), getFileSize(dst));
}

test "rotateFileInPlace skips missing file without clobbering existing backup" {
    const pid = c.getpid();
    var m_buf: [96]u8 = @splat(0);
    var b_buf: [96]u8 = @splat(0);

    const m_s = try std.fmt.bufPrint(m_buf[0 .. m_buf.len - 1], "/tmp/mxt_rot2_{d}_missing.log", .{pid});
    m_buf[m_s.len] = 0;
    const missing_path: [:0]const u8 = m_buf[0..m_s.len :0];

    const b_s = try std.fmt.bufPrint(b_buf[0 .. b_buf.len - 1], "/tmp/mxt_rot2_{d}.log.1", .{pid});
    b_buf[b_s.len] = 0;
    const backup: [:0]const u8 = b_buf[0..b_s.len :0];

    _ = c.unlink(missing_path.ptr);
    defer _ = c.unlink(backup.ptr);

    const b_fd = try posix.openat(posix.AT.FDCWD, backup, .{
        .ACCMODE = .RDWR,
        .CREAT = true,
        .TRUNC = true,
        .CLOEXEC = true,
    }, 0o644);
    try std.testing.expectEqual(@as(isize, 7), c.write(b_fd, "keep-me", 7));
    closeFd(b_fd);

    try std.testing.expectEqual(RotateStatus.skipped, rotateFileInPlace(missing_path, backup, 1));
    try std.testing.expectEqual(@as(?u64, 7), getFileSize(backup));
}

test "decodeWaitStatus formats exit/signal and fdMatchesPath matches open fd" {
    var buf: [32]u8 = undefined;
    try std.testing.expectEqualStrings("exit=42", formatReapStatus(decodeWaitStatus(42 << 8), &buf));
    try std.testing.expectEqualStrings("sig=9", formatReapStatus(decodeWaitStatus(9), &buf));
    try std.testing.expectEqualStrings("reaped", formatReapStatus(decodeWaitStatus((5 << 8) | 0x7f), &buf));

    const pid = c.getpid();
    var p_buf: [96]u8 = @splat(0);
    const p_s = try std.fmt.bufPrint(p_buf[0 .. p_buf.len - 1], "/tmp/mxt_fdmatch_{d}.log", .{pid});
    p_buf[p_s.len] = 0;
    const path: [:0]const u8 = p_buf[0..p_s.len :0];
    _ = c.unlink(path.ptr);
    defer _ = c.unlink(path.ptr);

    const fd1 = try posix.openat(posix.AT.FDCWD, path, .{
        .ACCMODE = .WRONLY,
        .CREAT = true,
        .TRUNC = true,
        .CLOEXEC = true,
    }, 0o644);
    defer closeFd(fd1);
    try std.testing.expect(fdMatchesPath(fd1, path));
}

test "LifelinePipe inherit_files, pgid=0, pidInProcessGroup, and waitProcessGroupGone" {
    var pipe = try LifelinePipe.open();
    errdefer pipe.close();

    var pfd: [1]posix.pollfd = .{.{ .fd = pipe.rd, .events = posix.POLL.IN, .revents = 0 }};
    try std.testing.expectEqual(@as(usize, 0), try posix.poll(&pfd, 0));
    try std.testing.expect(!parentPipeClosed(pipe.rd, pfd[0].revents));
    try std.testing.expect(!isParentPipeClosedNow(pipe.rd));
    try std.testing.expect(isParentPipeClosedNow(-1));

    var fd_arg_buf: [16]u8 = undefined;
    const fd_arg = try std.fmt.bufPrint(&fd_arg_buf, "{d}", .{pipe.rd});

    const child = try std.process.spawn(std.testing.io, .{
        .argv = &.{
            "/bin/sh",
            "-c",
            "exec 0<&- ; read dummy <&\"$1\" ; exit 0",
            "sh",
            fd_arg,
        },
        .stdin = .ignore,
        .stdout = .ignore,
        .stderr = .ignore,
        .pgid = 0,
        .inherit_files = &.{.{ .handle = pipe.rd, .flags = .{ .nonblocking = true } } },
    });
    const pid = child.id orelse return error.SpawnNoPid;

    try std.testing.expect(pidInProcessGroup(pid, pid));
    try std.testing.expect(processGroupAlive(pid));

    // Closing the parent write end wakes the child via EOF and lets it exit.
    closeFd(pipe.wr);
    pipe.wr = -1;
    try std.testing.expect(isParentPipeClosedNow(pipe.rd));

    try std.testing.expect(reapBlockingBounded(pid, 2000));
    try std.testing.expect(waitProcessGroupGone(pid, 500));
    try std.testing.expect(!processGroupAlive(pid));

    closeFd(pipe.rd);
    pipe.rd = -1;
}

test "SocketPair supports bidirectional I/O, inherit_files, and EOF on parent close" {
    var sp = try SocketPair.open();
    defer sp.close();

    try std.testing.expect((c.fcntl(sp.parent, posix.F.GETFD) & @as(c_int, posix.FD_CLOEXEC)) != 0);
    try std.testing.expect((c.fcntl(sp.child, posix.F.GETFD) & @as(c_int, posix.FD_CLOEXEC)) != 0);

    // Bidirectional transfer across the raw socketpair before closing parent end.
    try std.testing.expectEqual(WriteResult{ .bytes = 4 }, fdWrite(sp.parent, "ping"));
    var rbuf: [16]u8 = undefined;
    try std.testing.expectEqual(ReadResult{ .bytes = 4 }, fdRead(sp.child, &rbuf));
    try std.testing.expectEqualStrings("ping", rbuf[0..4]);

    // Clear O_NONBLOCK on child fd for blocking shell `read` in this test.
    const child_fl = c.fcntl(sp.child, posix.F.GETFL);
    try std.testing.expect(child_fl >= 0);
    const nb_bit: c_int = @bitCast(posix.O{ .NONBLOCK = true });
    try std.testing.expect(c.fcntl(sp.child, posix.F.SETFL, child_fl & ~nb_bit) >= 0);

    var fd_arg_buf: [16]u8 = undefined;
    const fd_arg = try std.fmt.bufPrint(&fd_arg_buf, "{d}", .{sp.child});

    const child = try std.process.spawn(std.testing.io, .{
        .argv = &.{
            "/bin/sh",
            "-c",
            "exec 0<&- ; printf 'ok' >&\"$1\" ; read dummy <&\"$1\" ; exit 0",
            "sh",
            fd_arg,
        },
        .stdin = .ignore,
        .stdout = .ignore,
        .stderr = .ignore,
        .pgid = 0,
        .inherit_files = &.{.{ .handle = sp.child, .flags = .{ .nonblocking = false } }},
    });
    const pid = child.id orelse return error.SpawnNoPid;

    // Close child end in parent so parent's close of sp.parent delivers EOF to the child.
    closeFd(sp.child);
    sp.child = -1;

    var pfd: [1]posix.pollfd = .{.{ .fd = sp.parent, .events = posix.POLL.IN, .revents = 0 }};
    _ = try posix.poll(&pfd, 2000);
    var reply: [8]u8 = undefined;
    try std.testing.expectEqual(ReadResult{ .bytes = 2 }, fdRead(sp.parent, &reply));
    try std.testing.expectEqualStrings("ok", reply[0..2]);
    try std.testing.expect(!childExitedPeek(pid));

    closeFd(sp.parent);
    sp.parent = -1;

    try std.testing.expect(reapBlockingBounded(pid, 2000));
    try std.testing.expect(waitProcessGroupGone(pid, 500));
}

test "isFileFlocked detects active flock without creating or unlinking lock file" {
    const pid = c.getpid();
    var p_buf: [96]u8 = @splat(0);
    const p_s = try std.fmt.bufPrint(p_buf[0 .. p_buf.len - 1], "/tmp/mxt_flock_test_{d}.lock", .{pid});
    p_buf[p_s.len] = 0;
    const path: [:0]const u8 = p_buf[0..p_s.len :0];
    _ = c.unlink(path.ptr);
    defer _ = c.unlink(path.ptr);

    // Missing file is not flocked and must not be created by probe.
    try std.testing.expect(!isFileFlocked(path));
    try std.testing.expectEqual(@as(?u64, null), getFileSize(path));

    const fd = try posix.openat(posix.AT.FDCWD, path, .{
        .ACCMODE = .RDWR,
        .CREAT = true,
        .CLOEXEC = true,
    }, 0o644);
    var closed = false;
    defer if (!closed) closeFd(fd);

    // Unlocked existing file -> false.
    try std.testing.expect(!isFileFlocked(path));

    // Hold exclusive flock on `fd` -> separate open file description in probe sees it locked.
    const LOCK_EX: c_int = 2;
    const LOCK_NB: c_int = 4;
    try std.testing.expectEqual(@as(c_int, 0), flock(fd, LOCK_EX | LOCK_NB));
    try std.testing.expect(isFileFlocked(path));

    // Releasing fd releases flock -> false.
    closeFd(fd);
    closed = true;
    try std.testing.expect(!isFileFlocked(path));
}

test "rotateFileInPlace aborts cleanly without tmp file or clobber when stop_requested is set" {
    const pid = c.getpid();
    var p_buf: [96]u8 = @splat(0);
    var b_buf: [96]u8 = @splat(0);
    var t_buf: [100]u8 = @splat(0);
    const p_s = try std.fmt.bufPrint(p_buf[0 .. p_buf.len - 1], "/tmp/mxt_rot_stop_{d}.log", .{pid});
    p_buf[p_s.len] = 0;
    const path: [:0]const u8 = p_buf[0..p_s.len :0];
    const b_s = try std.fmt.bufPrint(b_buf[0 .. b_buf.len - 1], "/tmp/mxt_rot_stop_{d}.log.1", .{pid});
    b_buf[b_s.len] = 0;
    const backup: [:0]const u8 = b_buf[0..b_s.len :0];
    const t_s = try std.fmt.bufPrint(t_buf[0 .. t_buf.len - 1], "/tmp/mxt_rot_stop_{d}.log.1.tmp", .{pid});
    t_buf[t_s.len] = 0;
    const tmp_path: [:0]const u8 = t_buf[0..t_s.len :0];

    _ = c.unlink(path.ptr);
    _ = c.unlink(backup.ptr);
    _ = c.unlink(tmp_path.ptr);
    defer _ = c.unlink(path.ptr);
    defer _ = c.unlink(backup.ptr);
    defer _ = c.unlink(tmp_path.ptr);

    const p_fd = try posix.openat(posix.AT.FDCWD, path, .{
        .ACCMODE = .WRONLY,
        .CREAT = true,
        .TRUNC = true,
        .CLOEXEC = true,
    }, 0o644);
    try std.testing.expectEqual(@as(isize, 10), c.write(p_fd, "0123456789", 10));
    closeFd(p_fd);

    const b_fd = try posix.openat(posix.AT.FDCWD, backup, .{
        .ACCMODE = .WRONLY,
        .CREAT = true,
        .TRUNC = true,
        .CLOEXEC = true,
    }, 0o644);
    try std.testing.expectEqual(@as(isize, 4), c.write(b_fd, "prev", 4));
    closeFd(b_fd);

    const prev_stop = stop_requested.swap(true, .acq_rel);
    defer stop_requested.store(prev_stop, .release);

    try std.testing.expectEqual(RotateStatus.skipped, rotateFileInPlace(path, backup, 5));
    try std.testing.expectEqual(@as(?u64, 10), getFileSize(path));
    try std.testing.expectEqual(@as(?u64, 4), getFileSize(backup));
    try std.testing.expectEqual(@as(?u64, null), getFileSize(tmp_path));
}

test "DirNameBatch collects slices, signals truncation at capacity, and resets cleanly" {
    var batch: DirNameBatch = .{};
    try std.testing.expectEqual(@as(usize, 0), batch.count);
    try std.testing.expect(!batch.truncated);

    // Fill all 128 slots.
    var name_buf: [24]u8 = undefined;
    for (0..batch.offsets.len) |idx| {
        const s = try std.fmt.bufPrint(&name_buf, "entry-{d:0>3}", .{idx});
        try std.testing.expect(batch.push(s));
    }
    try std.testing.expectEqual(@as(usize, 128), batch.count);
    try std.testing.expect(!batch.truncated);
    try std.testing.expectEqualStrings("entry-000", batch.slice(0));
    try std.testing.expectEqualStrings("entry-127", batch.slice(127));

    // Next valid name triggers truncation without corrupting existing slices.
    try std.testing.expect(!batch.push("entry-128"));
    try std.testing.expect(batch.truncated);
    try std.testing.expectEqual(@as(usize, 128), batch.count);
    try std.testing.expectEqualStrings("entry-127", batch.slice(127));

    batch.reset();
    try std.testing.expectEqual(@as(usize, 0), batch.count);
    try std.testing.expectEqual(@as(usize, 0), batch.used);
    try std.testing.expect(!batch.truncated);
    try std.testing.expect(batch.push("fresh"));
    try std.testing.expectEqualStrings("fresh", batch.slice(0));
}

test "cleanupShmPrefix removes >128 macOS shm_state files across multiple batches" {
    if (builtin.os.tag != .macos) return;
    const io = std.testing.io;
    const pid = c.getpid();

    var tmp = try std.Io.Dir.openDirAbsolute(io, "/tmp", .{});
    defer tmp.close(io);

    var target_pfx_buf: [32]u8 = undefined;
    const target_pfx = try std.fmt.bufPrint(&target_pfx_buf, "mxtbm{d}_", .{pid});
    var other_pfx_buf: [32]u8 = undefined;
    const other_pfx = try std.fmt.bufPrint(&other_pfx_buf, "mxtbo{d}_", .{pid});

    const total_files: usize = 160;
    var f_buf: [64]u8 = undefined;
    for (0..total_files) |idx| {
        const fname = try std.fmt.bufPrint(&f_buf, "{s}{d:0>3}.shm_state", .{ target_pfx, idx });
        const f = try tmp.createFile(io, fname, .{});
        f.close(io);
    }
    defer {
        for (0..total_files) |idx| {
            const fname = std.fmt.bufPrint(&f_buf, "{s}{d:0>3}.shm_state", .{ target_pfx, idx }) catch break;
            tmp.deleteFile(io, fname) catch {};
        }
    }

    var other_buf: [64]u8 = undefined;
    const other_file = try std.fmt.bufPrint(&other_buf, "{s}keep.shm_state", .{other_pfx});
    {
        const f = try tmp.createFile(io, other_file, .{});
        f.close(io);
    }
    defer tmp.deleteFile(io, other_file) catch {};

    cleanupShmPrefix(io, target_pfx);

    for (0..total_files) |idx| {
        const fname = try std.fmt.bufPrint(&f_buf, "{s}{d:0>3}.shm_state", .{ target_pfx, idx });
        try std.testing.expectError(error.FileNotFound, tmp.openFile(io, fname, .{}));
    }
    const kept = try tmp.openFile(io, other_file, .{});
    kept.close(io);
}
