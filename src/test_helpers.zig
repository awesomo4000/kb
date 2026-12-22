const std = @import("std");
const lmdb = @import("lmdb");

pub fn createTempLmdbEnv(allocator: std.mem.Allocator) !struct { env: lmdb.Environment, path: [:0]const u8 } {
    const random = blk: {
        var value: u64 = undefined;
        std.testing.io.random(std.mem.asBytes(&value));
        break :blk value;
    };
    const path = try std.fmt.allocPrint(allocator, "/tmp/kb-bitmap-test-{x}", .{random});
    const path_z = try allocator.realloc(path, path.len + 1);
    path_z[path.len] = 0;
    const path_sentinel = path_z[0..path.len :0];

    std.Io.Dir.createDirAbsolute(std.testing.io, path_sentinel, .default_dir) catch |err| switch (err) {
        error.PathAlreadyExists => {},
        else => return err,
    };

    const env = try lmdb.Environment.init(path_sentinel, .{ .max_dbs = 8 });
    return .{ .env = env, .path = path_sentinel };
}

pub fn destroyTempLmdbEnv(state: anytype, allocator: std.mem.Allocator) void {
    state.env.deinit();
    std.Io.Dir.cwd().deleteTree(std.testing.io, state.path) catch {};
    allocator.free(state.path);
}
