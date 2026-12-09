const std = @import("std");
const sys = @import("sys.zig");

const NODE_IDS = [_][]const u8{ "1", "2", "3" };
const BRIDGE_XT_PORT: u16 = 49100;
const BRIDGE_FT_PORT: u16 = 49200;

fn spawnSuperNode(
    alloc: std.mem.Allocator,
    io: std.Io,
    super_bin: []const u8,
    kind: []const u8,
    id: []const u8,
    idx: usize,
    child_bin: []const u8,
    extra_flag: []const u8,
    extra_val: []const u8,
    local_port: u16,
    bridge_bind_port: u16,
    bridge_target_port: u16,
    tcp_base_port: u16,
    laptop_timeouts: bool,
) !sys.pid_t {
    var local_port_s: [16]u8 = undefined;
    var bridge_bind_s: [32]u8 = undefined;
    var bridge_addr_s: [32]u8 = undefined;
    var listen_tcp_s: [32]u8 = undefined;
    var peer_s: [2][48]u8 = undefined;

    const lp = try std.fmt.bufPrint(&local_port_s, "{d}", .{local_port});
    const bb = try std.fmt.bufPrint(&bridge_bind_s, "127.0.0.1:{d}", .{bridge_bind_port});
    const ba = try std.fmt.bufPrint(&bridge_addr_s, "127.0.0.1:{d}", .{bridge_target_port});
    const lt = try std.fmt.bufPrint(&listen_tcp_s, "127.0.0.1:{d}", .{tcp_base_port + idx});

    var argv: std.ArrayList([]const u8) = .empty;
    defer argv.deinit(alloc);

    try argv.appendSlice(alloc, &.{
        super_bin,
        "--kind",        kind,
        "--id",          id,
        "--child-bin",   child_bin,
        extra_flag,      extra_val,
        "--local-port",  lp,
        "--bridge-bind", bb,
        "--bridge-addr", ba,
        "--listen-tcp",  lt,
    });

    var p_count: usize = 0;
    for (NODE_IDS, 0..) |peer_id, p_idx| {
        if (p_idx == idx) continue;
        const spec = try std.fmt.bufPrint(
            &peer_s[p_count],
            "{s}=tcp://127.0.0.1:{d}",
            .{ peer_id, tcp_base_port + p_idx },
        );
        try argv.append(alloc, "--peer");
        try argv.append(alloc, spec);
        p_count += 1;
    }

    if (laptop_timeouts) {
        try argv.append(alloc, "--laptop-timeouts");
    }

    const child = try std.process.spawn(io, .{
        .argv = argv.items,
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    });
    return child.id orelse return error.SpawnNoPid;
}

fn stopAll(pids: []sys.pid_t) void {
    for (pids) |pid| {
        if (pid > 0) sys.killPid(pid, .TERM);
    }
    const deadline = sys.nowMs() + 2500;
    while (sys.nowMs() < deadline) {
        var alive: usize = 0;
        for (pids) |*pid| {
            if (pid.* <= 0) continue;
            if (sys.reapNonBlock(pid.*)) {
                pid.* = 0;
            } else {
                alive += 1;
            }
        }
        if (alive == 0) return;
        sys.sleepMs(25);
    }
    for (pids) |*pid| {
        if (pid.* > 0) {
            sys.killPid(pid.*, .KILL);
            _ = sys.reapNonBlock(pid.*);
            pid.* = 0;
        }
    }
}

fn usage() noreturn {
    std.debug.print(
        \\Usage: demo [options]
        \\
        \\Topology options (handled by demo):
        \\  --external-xt SPEC      Use remote Raspberry Pi Xt super-nodes
        \\                          (e.g. 1=192.168.1.51:49101,2=...,3=...)
        \\  --no-gcs                Do not spawn MonsterFt Ground Control super-nodes
        \\  --strict-timeouts       Use tight Pi timeouts instead of laptop timeouts
        \\  --wasm PATH             Path to autopilot step.wasm
        \\  --cluster-bin-dir PATH  Directory containing xt-node and ft-node
        \\
        \\Flight & chaos options (forwarded to flight-bridge):
        \\  --addr HOST:PORT        X-Plane 12 UDP address (default 127.0.0.1:49000)
        \\  --hz N                  RREF telemetry frequency in Hz (default 30)
        \\  --seconds N             Run duration in seconds (default 0 = Ctrl+C)
        \\  --aircraft c172|f14     Aircraft profile (default f14)
        \\  --mode orbit|level|roll|barrel|loop|show  (default show)
        \\  --alt FT                Target altitude in feet (default 0 = box center)
        \\  --ias KT                Target IAS in knots
        \\  --bank DEG              Orbit bank angle in degrees
        \\  --hdg DEG               Target heading for --mode level
        \\  --chaos                 Enable automated 9-fault Chaos Director
        \\  --no-xplane             Headless synthetic IMU smoke-test mode
        \\
    , .{});
    std.process.exit(2);
}

pub fn main(init: std.process.Init) !void {
    sys.installStopSignals();
    const alloc = init.gpa;
    const arena = init.arena.allocator();
    const io = init.io;
    const args = try init.minimal.args.toSlice(arena);

    var external_xt: ?[]const u8 = null;
    var use_gcs = true;
    var laptop_timeouts = true;
    var wasm_opt: ?[]const u8 = null;
    var cluster_dir_opt: ?[]const u8 = null;

    var bridge_args: std.ArrayList([]const u8) = .empty;
    defer bridge_args.deinit(alloc);

    const exe_path = try std.process.executablePathAlloc(io, arena);
    const exe_dir = std.fs.path.dirname(exe_path) orelse ".";
    const super_bin = try std.fs.path.join(arena, &.{ exe_dir, "super-node" });
    const bridge_bin = try std.fs.path.join(arena, &.{ exe_dir, "flight-bridge" });
    try bridge_args.append(alloc, bridge_bin);

    var i: usize = 1;
    while (i < args.len) : (i += 1) {
        const a = args[i];
        const next = struct {
            fn f(argv: []const []const u8, idx: *usize) []const u8 {
                idx.* += 1;
                if (idx.* >= argv.len) usage();
                return argv[idx.*];
            }
        }.f;

        if (std.mem.eql(u8, a, "-h") or std.mem.eql(u8, a, "--help")) {
            usage();
        } else if (std.mem.eql(u8, a, "--external-xt")) {
            external_xt = next(args, &i);
            try bridge_args.append(alloc, "--xt");
            try bridge_args.append(alloc, external_xt.?);
        } else if (std.mem.eql(u8, a, "--no-gcs")) {
            use_gcs = false;
            try bridge_args.append(alloc, "--no-gcs");
        } else if (std.mem.eql(u8, a, "--strict-timeouts")) {
            laptop_timeouts = false;
        } else if (std.mem.eql(u8, a, "--wasm")) {
            wasm_opt = next(args, &i);
        } else if (std.mem.eql(u8, a, "--cluster-bin-dir")) {
            cluster_dir_opt = next(args, &i);
        } else {
            // Forward all flight-bridge flags untouched.
            try bridge_args.append(alloc, a);
        }
    }

    const cluster_dir = cluster_dir_opt orelse try std.fs.path.join(arena, &.{ exe_dir, "../../../cluster/target/release" });
    const wasm_path = wasm_opt orelse try std.fs.path.join(arena, &.{ exe_dir, "../../../autopilot/target/step.wasm" });
    const xt_bin = try std.fs.path.join(arena, &.{ cluster_dir, "xt-node" });
    const ft_bin = try std.fs.path.join(arena, &.{ cluster_dir, "ft-node" });

    var spawned: std.ArrayList(sys.pid_t) = .empty;
    defer {
        stopAll(spawned.items);
        spawned.deinit(alloc);
    }

    // 1. Spawn 3 local Xt super-nodes unless talking to external Raspberry Pis.
    if (external_xt == null) {
        std.debug.print(
            "[demo] Spawning 3 local Xt super-nodes (4-proc xt-node, timeouts={s})...\n",
            .{if (laptop_timeouts) "laptop" else "strict"},
        );
        for (NODE_IDS, 0..) |id, idx| {
            const pid = try spawnSuperNode(
                alloc,
                io,
                super_bin,
                "xt",
                id,
                idx,
                xt_bin,
                "--wasm",
                wasm_path,
                @intCast(34101 + idx),
                @intCast(49101 + idx),
                BRIDGE_XT_PORT,
                32401,
                laptop_timeouts,
            );
            try spawned.append(alloc, pid);
        }
    } else {
        std.debug.print("[demo] Using external Xt super-nodes ({s})\n", .{external_xt.?});
    }

    // 2. Spawn 3 local Ft Ground Control super-nodes (5-proc SQLite cluster).
    if (use_gcs) {
        var gcs_root_buf: [64]u8 = undefined;
        const gcs_root = try std.fmt.bufPrint(&gcs_root_buf, "/tmp/mxt-gcs-{d}", .{sys.nowMs() % 1_000_000});
        std.debug.print("[demo] Spawning 3 local Ft super-nodes (5-proc ft-node, SQLite at {s})...\n", .{gcs_root});
        for (NODE_IDS, 0..) |id, idx| {
            var dir_buf: [96]u8 = undefined;
            const data_dir = try std.fmt.bufPrint(&dir_buf, "{s}/{s}", .{ gcs_root, id });
            const pid = try spawnSuperNode(
                alloc,
                io,
                super_bin,
                "ft",
                id,
                idx,
                ft_bin,
                "--data-dir",
                data_dir,
                @intCast(34201 + idx),
                @intCast(49201 + idx),
                BRIDGE_FT_PORT,
                33401,
                false,
            );
            try spawned.append(alloc, pid);
        }
    }

    // 3. Spawn flight-bridge and supervise until it exits or Ctrl+C arrives.
    const bridge_child = try std.process.spawn(io, .{
        .argv = bridge_args.items,
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    });
    const bridge_pid = bridge_child.id orelse return error.SpawnNoPid;
    try spawned.append(alloc, bridge_pid);

    while (!sys.stop_requested.load(.acquire)) {
        if (sys.reapNonBlock(bridge_pid)) {
            spawned.items[spawned.items.len - 1] = 0;
            break;
        }
        sys.sleepMs(50);
    }

    std.debug.print("[demo] Shutting down super-nodes and flight-bridge...\n", .{});
}
