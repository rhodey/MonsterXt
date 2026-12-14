const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    // 1. demo — root launcher that spawns the chosen topology
    //    (3 local Xt super-nodes or --external-xt Pis + 3 local Ft super-nodes + flight-bridge).
    const demo_exe = b.addExecutable(.{
        .name = "demo",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/demo.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });
    b.installArtifact(demo_exe);

    // 2. super-node — supervises 1 xt-node or ft-node, proxies TCP/COBS-UART cluster
    //    frames, serves embedded-style peripheral polling, and runs the fault switchboard.
    const super_node = b.addExecutable(.{
        .name = "super-node",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/super_node.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });
    b.installArtifact(super_node);

    // 3. flight-bridge — pure UDP bridge (spawns no processes): X-Plane 12 RREF/DREF,
    //    3x IMU fan-out, simulated 1-radio RF bus, Ft airshow scheduler, and Chaos Director.
    const flight_bridge = b.addExecutable(.{
        .name = "flight-bridge",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/flight_bridge.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });
    b.installArtifact(flight_bridge);

    // Shared module exposing src/ files to the combined test runner.
    const super_mod = b.createModule(.{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });

    const all_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/all_tests.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "super", .module = super_mod },
            },
        }),
    });

    const test_step = b.step("test", "Run unit tests");
    test_step.dependOn(&b.addRunArtifact(all_tests).step);
}
