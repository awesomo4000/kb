const std = @import("std");
const lmdb = @import("lmdb");

pub fn main(init: std.process.Init) !void {
    const allocator = init.gpa;
    const io = init.io;

    var random: [16]u8 = undefined;
    io.random(&random);
    const path = try std.fmt.allocPrintSentinel(allocator, "/tmp/kb-bench-raw-{s}", .{std.fmt.bytesToHex(random, .lower)}, 0);
    defer allocator.free(path);
    std.Io.Dir.cwd().deleteTree(io, path) catch {};
    std.Io.Dir.createDirAbsolute(io, path, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, path) catch {};

    const env = try lmdb.Environment.init(path, .{
        .map_size = 1024 * 1024 * 1024,
        .max_dbs = 4,
        // no_sync = false means fsync on each commit (default, safe)
    });
    defer env.deinit();

    const count: usize = 1000; // Fewer ops since fsync is slow

    // Test 1: Regular DB (single value per key)
    {
        std.debug.print("\n=== Regular DB (1 value per key) ===\n", .{});
        const started = std.Io.Timestamp.now(io, .awake);

        for (0..count) |i| {
            const txn = try env.transaction(.{ .mode = .ReadWrite });
            var txn_live = true;
            defer if (txn_live) txn.abort();

            const db = try txn.database("regular", .{ .create = true });

            var key_buf: [32]u8 = undefined;
            const key = std.fmt.bufPrint(&key_buf, "key-{}", .{i}) catch unreachable;

            try db.set(key, "value");
            txn_live = false;
            try txn.commit();
        }

        const elapsed_ns = started.untilNow(io, .awake).toNanoseconds();
        const per_op_us = @as(f64, @floatFromInt(elapsed_ns)) / @as(f64, @floatFromInt(count)) / 1000.0;
        std.debug.print("{} ops: {d:.1} µs/op\n", .{ count, per_op_us });
    }

    // Test 2: DUPSORT DB (multiple values per key)
    {
        std.debug.print("\n=== DUPSORT DB (multiple values per key) ===\n", .{});
        const started = std.Io.Timestamp.now(io, .awake);

        for (0..count) |i| {
            const txn = try env.transaction(.{ .mode = .ReadWrite });
            var txn_live = true;
            defer if (txn_live) txn.abort();

            const db = try txn.database("dupsort", .{ .dup_sort = true, .create = true });

            var val_buf: [32]u8 = undefined;
            const val = std.fmt.bufPrint(&val_buf, "val-{}", .{i}) catch unreachable;

            // All same key, different values
            try db.set("shared-key", val);
            txn_live = false;
            try txn.commit();
        }

        const elapsed_ns = started.untilNow(io, .awake).toNanoseconds();
        const per_op_us = @as(f64, @floatFromInt(elapsed_ns)) / @as(f64, @floatFromInt(count)) / 1000.0;
        std.debug.print("{} ops: {d:.1} µs/op\n", .{ count, per_op_us });
    }

    // Test 3: DUPSORT DB with unique keys
    {
        std.debug.print("\n=== DUPSORT DB (unique keys) ===\n", .{});
        const started = std.Io.Timestamp.now(io, .awake);

        for (0..count) |i| {
            const txn = try env.transaction(.{ .mode = .ReadWrite });
            var txn_live = true;
            defer if (txn_live) txn.abort();

            const db = try txn.database("dupsort2", .{ .dup_sort = true, .create = true });

            var key_buf: [32]u8 = undefined;
            const key = std.fmt.bufPrint(&key_buf, "key-{}", .{i}) catch unreachable;

            try db.set(key, "value");
            txn_live = false;
            try txn.commit();
        }

        const elapsed_ns = started.untilNow(io, .awake).toNanoseconds();
        const per_op_us = @as(f64, @floatFromInt(elapsed_ns)) / @as(f64, @floatFromInt(count)) / 1000.0;
        std.debug.print("{} ops: {d:.1} µs/op\n", .{ count, per_op_us });
    }
}
