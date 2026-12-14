const std = @import("std");
const builtin = @import("builtin");
const super = @import("super");
const sys = super.sys;

const posix = std.posix;
const c = std.c;

const fd_t = sys.fd_t;
const nowMs = sys.nowMs;
const cleanupShmPrefix = sys.cleanupShmPrefix;
const shm_open = sys.shm_open;
const closeFd = sys.closeFd;
const udpBind = sys.udpBind;
const tcpListen = sys.tcpListen;
const tcpConnectNonBlock = sys.tcpConnectNonBlock;
const tcpAccept = sys.tcpAccept;
const sleepMs = sys.sleepMs;
const reapNonBlock = sys.reapNonBlock;
const pidAlive = sys.pidAlive;
const isProcessGroupLeaderAlive = sys.isProcessGroupLeaderAlive;
const childExitedPeek = sys.childExitedPeek;
const ensureAppendMode = sys.ensureAppendMode;
const RotateStatus = sys.RotateStatus;
const rotateFileInPlace = sys.rotateFileInPlace;
const getFileSize = sys.getFileSize;
const copyFileFallback = sys.copyFileFallback;
const formatReapStatus = sys.formatReapStatus;
const decodeWaitStatus = sys.decodeWaitStatus;
const fdMatchesPath = sys.fdMatchesPath;
const LifelinePipe = sys.LifelinePipe;
const parentPipeClosed = sys.parentPipeClosed;
const isParentPipeClosedNow = sys.isParentPipeClosedNow;
const pidInProcessGroup = sys.pidInProcessGroup;
const processGroupAlive = sys.processGroupAlive;
const reapBlockingBounded = sys.reapBlockingBounded;
const waitProcessGroupGone = sys.waitProcessGroupGone;
const SocketPair = sys.SocketPair;
const fdWrite = sys.fdWrite;
const fdRead = sys.fdRead;
const WriteResult = sys.WriteResult;
const ReadResult = sys.ReadResult;
const isFileFlocked = sys.isFileFlocked;
const stop_requested = &sys.stop_requested;
const DirNameBatch = sys.DirNameBatch;
const flock = sys.flock;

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
