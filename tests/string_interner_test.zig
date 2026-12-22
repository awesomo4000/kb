const std = @import("std");
const lmdb = @import("lmdb");
const kb = @import("kb");
const StringInterner = kb.StringInterner;

fn getTempPath(allocator: std.mem.Allocator) ![:0]const u8 {
    const random = blk: {
        var value: u64 = undefined;
        std.testing.io.random(std.mem.asBytes(&value));
        break :blk value;
    };
    return std.fmt.allocPrintSentinel(allocator, "/tmp/kb-interner-test-{x}", .{random}, 0);
}

fn createTempLmdbEnv(path: [:0]const u8) !lmdb.Environment {
    std.Io.Dir.createDirAbsolute(std.testing.io, path, .default_dir) catch |err| switch (err) {
        error.PathAlreadyExists => {},
        else => return err,
    };
    return try lmdb.Environment.init(path, .{
        .max_dbs = 8,
    });
}

test "persist and load roundtrip" {
    const allocator = std.testing.allocator;
    const path = try getTempPath(allocator);
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(std.testing.io, path) catch {};

    var env = try createTempLmdbEnv(path);
    defer env.deinit();

    // Populate and persist
    {
        var si = StringInterner.init(allocator);
        defer si.deinit();

        _ = try si.intern("homer");
        _ = try si.intern("virgil");
        _ = try si.intern("dante");

        try si.persist(env);
    }

    // Load into fresh interner
    {
        var si = try StringInterner.load(allocator, env);
        defer si.deinit();

        // Same IDs as before
        try std.testing.expectEqual(@as(u32, 3), si.count());
        try std.testing.expectEqualStrings("homer", si.resolve(0));
        try std.testing.expectEqualStrings("virgil", si.resolve(1));
        try std.testing.expectEqualStrings("dante", si.resolve(2));

        // Lookup works
        try std.testing.expectEqual(@as(?u32, 0), si.lookup("homer"));

        // New interns continue from where we left off
        const id = try si.intern("new_entity");
        try std.testing.expectEqual(@as(u32, 3), id);
    }
}

test "persist and load empty interner" {
    const allocator = std.testing.allocator;
    const path = try getTempPath(allocator);
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(std.testing.io, path) catch {};

    var env = try createTempLmdbEnv(path);
    defer env.deinit();

    {
        var si = StringInterner.init(allocator);
        defer si.deinit();
        try si.persist(env);
    }

    {
        var si = try StringInterner.load(allocator, env);
        defer si.deinit();
        try std.testing.expectEqual(@as(u32, 0), si.count());
    }
}

test "load from fresh database returns empty interner" {
    const allocator = std.testing.allocator;
    const path = try getTempPath(allocator);
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(std.testing.io, path) catch {};

    var env = try createTempLmdbEnv(path);
    defer env.deinit();

    // Don't persist anything - load from fresh DB
    var si = try StringInterner.load(allocator, env);
    defer si.deinit();

    try std.testing.expectEqual(@as(u32, 0), si.count());

    // Can still intern new strings
    const id = try si.intern("first");
    try std.testing.expectEqual(@as(u32, 0), id);
}

test "load rejects malformed or noncontiguous persistent IDs and duplicate strings" {
    const allocator = std.testing.allocator;
    const Entry = struct { key: []const u8, value: []const u8 };
    const cases = [_][]const Entry{
        &.{.{ .key = "\x00", .value = "short ID" }},
        &.{.{ .key = "\x00\x00\x00\x00\x00", .value = "long ID" }},
        &.{.{ .key = "\x00\x00\x00\x01", .value = "missing zero" }},
        &.{
            .{ .key = "\x00\x00\x00\x00", .value = "first" },
            .{ .key = "\x00\x00\x00\x02", .value = "gap" },
        },
        &.{
            .{ .key = "\x00\x00\x00\x00", .value = "duplicate" },
            .{ .key = "\x00\x00\x00\x01", .value = "duplicate" },
        },
    };
    for (cases) |entries| {
        const path = try getTempPath(allocator);
        defer allocator.free(path);
        defer std.Io.Dir.cwd().deleteTree(std.testing.io, path) catch {};
        var env = try createTempLmdbEnv(path);
        defer env.deinit();
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        {
            errdefer txn.abort();
            const db = try txn.database("intern_rev", .{ .create = true });
            for (entries) |entry| try db.set(entry.key, entry.value);
        }
        try txn.commit();
        try std.testing.expectError(error.InvalidInternerData, StringInterner.load(allocator, env));
    }
}

fn loadWithFailingAllocator(allocator: std.mem.Allocator, env: lmdb.Environment) !void {
    var loaded = try StringInterner.load(allocator, env);
    defer loaded.deinit();
    try std.testing.expectEqual(@as(u32, 3), loaded.count());
    try std.testing.expectEqualStrings("homer", loaded.resolve(0));
    try std.testing.expectEqualStrings("virgil", loaded.resolve(1));
    try std.testing.expectEqualStrings("dante", loaded.resolve(2));
}

test "load cleans up after allocation failure" {
    const allocator = std.testing.allocator;
    const path = try getTempPath(allocator);
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(std.testing.io, path) catch {};
    var env = try createTempLmdbEnv(path);
    defer env.deinit();
    var original = StringInterner.init(allocator);
    defer original.deinit();
    _ = try original.intern("homer");
    _ = try original.intern("virgil");
    _ = try original.intern("dante");
    try original.persist(env);
    try std.testing.checkAllAllocationFailures(allocator, loadWithFailingAllocator, .{env});
}
