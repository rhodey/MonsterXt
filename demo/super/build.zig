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

    // Unit tests for COBS/SuperLink wire framing and X-Plane UDP codec.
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
    const voter_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/voter.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });
    const hud_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/hud.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });
    const sys_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/sys.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });
    const super_node_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/super_node.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });
    const demo_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/demo.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });
    const flight_bridge_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/flight_bridge.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });

    const test_step = b.step("test", "Run unit tests");
    test_step.dependOn(&b.addRunArtifact(wire_tests).step);
    test_step.dependOn(&b.addRunArtifact(xplane_tests).step);
    test_step.dependOn(&b.addRunArtifact(voter_tests).step);
    test_step.dependOn(&b.addRunArtifact(hud_tests).step);
    test_step.dependOn(&b.addRunArtifact(sys_tests).step);
    test_step.dependOn(&b.addRunArtifact(super_node_tests).step);
    test_step.dependOn(&b.addRunArtifact(demo_tests).step);
    test_step.dependOn(&b.addRunArtifact(flight_bridge_tests).step);
}
