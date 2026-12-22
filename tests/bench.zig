const std = @import("std");
const kb = @import("kb");
const FactStore = kb.FactStore;
const FactInput = kb.FactInput;
const Entity = kb.Entity;

fn getTempPath(allocator: std.mem.Allocator, io: std.Io) ![:0]const u8 {
    const random = blk: {
        var value: u64 = undefined;
        io.random(std.mem.asBytes(&value));
        break :blk value;
    };
    const path = try std.fmt.allocPrint(allocator, "/tmp/kb-bench-{x}", .{random});
    const path_z = try allocator.realloc(path, path.len + 1);
    path_z[path.len] = 0;
    return path_z[0..path.len :0];
}

pub fn main(init: std.process.Init) !void {
    const allocator = init.gpa;
    const io = init.io;

    const path = try getTempPath(allocator, io);
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(io, path) catch {};

    var store = try FactStore.open(allocator, io, .{ .path = path, .no_sync = true });
    defer store.close();

    // Test with unique entities (no hot keys) vs shared entities (hot keys)
    std.debug.print("\n=== Unique entities (no key contention) ===\n", .{});
    try benchUnique(&store, allocator, io, path);

    std.debug.print("\n=== Shared entities (hot keys) ===\n", .{});
    try benchShared(&store, allocator, io, path);

    std.debug.print("\n=== BATCHED: Shared entities (1000 facts per txn) ===\n", .{});
    try benchBatched(&store, allocator, io, path);
}

fn benchUnique(store: *FactStore, allocator: std.mem.Allocator, io: std.Io, path: [:0]const u8) !void {
    const counts = [_]usize{ 1000, 10000, 100000 };

    for (counts) |count| {
        store.close();
        std.Io.Dir.cwd().deleteTree(io, path) catch {};
        store.* = try FactStore.open(allocator, io, .{ .path = path, .no_sync = true });

        const started = std.Io.Timestamp.now(io, .awake);

        var i: usize = 0;
        while (i < count) : (i += 1) {
            var item_buf: [32]u8 = undefined;
            var cat_buf: [8]u8 = undefined;
            var tag_buf: [16]u8 = undefined;

            // ALL UNIQUE - each entity appears in only one fact
            const item_id = std.fmt.bufPrint(&item_buf, "item-{}-{}-{}", .{
                (i / 65536) % 256,
                (i / 256) % 256,
                i % 256,
            }) catch unreachable;

            const cat_id = std.fmt.bufPrint(&cat_buf, "{}", .{i}) catch unreachable;
            const tag_id = std.fmt.bufPrint(&tag_buf, "tag-{}", .{i}) catch unreachable;

            const entities = [_]Entity{
                .{ .type = "item", .value = .{ .string = item_id } },
                .{ .type = "category", .value = .{ .string = cat_id } },
                .{ .type = "tag", .value = .{ .string = tag_id } },
            };

            _ = try store.addFact(&entities, "bench");
        }

        const elapsed_ns = started.untilNow(io, .awake).toNanoseconds();
        const elapsed_ms = @as(f64, @floatFromInt(elapsed_ns)) / 1_000_000.0;
        const per_fact_us = @as(f64, @floatFromInt(elapsed_ns)) / @as(f64, @floatFromInt(count)) / 1000.0;

        std.debug.print("{} facts: {d:.1} ms ({d:.1} µs/fact)\n", .{
            count,
            elapsed_ms,
            per_fact_us,
        });
    }
}

fn benchShared(store: *FactStore, allocator: std.mem.Allocator, io: std.Io, path: [:0]const u8) !void {
    const counts = [_]usize{ 1000, 10000, 100000 };

    for (counts) |count| {
        store.close();
        std.Io.Dir.cwd().deleteTree(io, path) catch {};
        store.* = try FactStore.open(allocator, io, .{ .path = path, .no_sync = true });

        const started = std.Io.Timestamp.now(io, .awake);

        var i: usize = 0;
        while (i < count) : (i += 1) {
            var item_buf: [32]u8 = undefined;
            var cat_buf: [8]u8 = undefined;

            // SHARED - same 100 categories, same tag across all facts
            const item_id = std.fmt.bufPrint(&item_buf, "item-{}-{}", .{
                (i / 256) % 256,
                i % 256,
            }) catch unreachable;

            const cat_id = std.fmt.bufPrint(&cat_buf, "{}", .{
                1000 + (i % 100),
            }) catch unreachable;

            const entities = [_]Entity{
                .{ .type = "item", .value = .{ .string = item_id } },
                .{ .type = "category", .value = .{ .string = cat_id } },
                .{ .type = "tag", .value = .{ .string = "common" } }, // HOT KEY
            };

            _ = try store.addFact(&entities, "bench");
        }

        const elapsed_ns = started.untilNow(io, .awake).toNanoseconds();
        const elapsed_ms = @as(f64, @floatFromInt(elapsed_ns)) / 1_000_000.0;
        const per_fact_us = @as(f64, @floatFromInt(elapsed_ns)) / @as(f64, @floatFromInt(count)) / 1000.0;

        std.debug.print("{} facts: {d:.1} ms ({d:.1} µs/fact)\n", .{
            count,
            elapsed_ms,
            per_fact_us,
        });
    }
}

fn benchBatched(store: *FactStore, allocator: std.mem.Allocator, io: std.Io, path: [:0]const u8) !void {
    const counts = [_]usize{ 1000, 10000, 100000 };
    const batch_size: usize = 1000;

    for (counts) |count| {
        store.close();
        std.Io.Dir.cwd().deleteTree(io, path) catch {};
        store.* = try FactStore.open(allocator, io, .{ .path = path, .no_sync = true });

        // Pre-allocate batch buffer
        var batch: [batch_size]FactInput = undefined;
        var entity_storage: [batch_size][3]Entity = undefined;

        const started = std.Io.Timestamp.now(io, .awake);

        var i: usize = 0;
        while (i < count) {
            const this_batch = @min(batch_size, count - i);

            // Fill batch
            for (0..this_batch) |j| {
                var item_buf: [32]u8 = undefined;
                var cat_buf: [8]u8 = undefined;

                const idx = i + j;
                const item_id = std.fmt.bufPrint(&item_buf, "item-{}-{}", .{
                    (idx / 256) % 256,
                    idx % 256,
                }) catch unreachable;

                const cat_id = std.fmt.bufPrint(&cat_buf, "{}", .{
                    1000 + (idx % 100),
                }) catch unreachable;

                entity_storage[j] = .{
                    .{ .type = "item", .value = .{ .string = item_id } },
                    .{ .type = "category", .value = .{ .string = cat_id } },
                    .{ .type = "tag", .value = .{ .string = "common" } },
                };
                batch[j] = .{ .entities = &entity_storage[j], .source = "bench" };
            }

            const ids = try store.addFacts(batch[0..this_batch]);
            allocator.free(ids);

            i += this_batch;
        }

        const elapsed_ns = started.untilNow(io, .awake).toNanoseconds();
        const elapsed_ms = @as(f64, @floatFromInt(elapsed_ns)) / 1_000_000.0;
        const per_fact_us = @as(f64, @floatFromInt(elapsed_ns)) / @as(f64, @floatFromInt(count)) / 1000.0;

        std.debug.print("{} facts: {d:.1} ms ({d:.1} µs/fact)\n", .{
            count,
            elapsed_ms,
            per_fact_us,
        });
    }
}
