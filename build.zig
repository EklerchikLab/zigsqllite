const std = @import("std");

pub fn build(b: *std.Build) void {
    const sqlite = b.addModule("sqlite", .{
        .root_source_file = b.path("src/sqlite.zig"),
        .target = b.standardTargetOptions(.{}),
        .optimize = b.standardOptimizeOption(.{}),
        .link_libc = true,
    });
    sqlite.addCSourceFile(.{
        .file = b.path("vendor/sqlite/3.54.1/sqlite3.c"),
        .flags = &.{"-DSQLITE_OMIT_LOAD_EXTENSION"},
    });

    b.installArtifact(b.addLibrary(.{ .name = "sqlite", .root_module = sqlite }));

    const tests = b.addTest(.{ .root_module = sqlite });
    b.step("test", "Run the SQLite wrapper tests").dependOn(&b.addRunArtifact(tests).step);
}
