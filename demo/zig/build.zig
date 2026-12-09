const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    // Executable 1: super-node (runs on mac2 or each Raspberry Pi Zero 2 W).
    // Supervises 1 xt-node or ft-node, proxies TCP/UART cluster frames, serves
    // embedded-style peripheral polling, and runs the fault switchboard.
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

    // Executable 2: flight-bridge (runs on mac2 alongside X-Plane 12).
    // Bridges X-Plane UDP RREF/DREF, 3x IMU streams, 1-radio RF bus,
    // Ft-driven airshow scheduler, and the Chaos Director.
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

    // Unit tests for shared wire framing, CRC32 UART codec, and X-Plane UDP codec.
    const wire_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/wire.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });
    const xplane_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/xplane.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });

    const test_step = b.step("test", "Run unit tests");
    test_step.dependOn(&b.addRunArtifact(wire_tests).step);
    test_step.dependOn(&b.addRunArtifact(xplane_tests).step);
}
