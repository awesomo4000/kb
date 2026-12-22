const std = @import("std");
const kb = @import("kb_store");
const lmdb = @import("lmdb");
const allocator = std.testing.allocator;
const io = std.testing.io;

fn tempPath() ![:0]u8 {
    return std.fmt.allocPrintSentinel(allocator, "/tmp/kb-storage-{x}", .{blk: {
        var value: u64 = undefined;
        io.random(std.mem.asBytes(&value));
        break :blk value;
    }}, 0);
}

const homer = [_]kb.Entity{.{ .type = "author", .value = .{ .string = "Homer" } }};
const virgil = [_]kb.Entity{.{ .type = "author", .value = .{ .string = "Virgil" } }};

test "reopen and append preserves facts and indexes" {
    const path = try tempPath();
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
    const first = blk: {
        var store = try kb.FactStore.open(allocator, io, .{ .path = path });
        defer store.close();
        break :blk try store.addFact(&homer, "first");
    };
    var store = try kb.FactStore.open(allocator, io, .{ .path = path });
    defer store.close();
    const second = try store.addFact(&virgil, "second");
    try std.testing.expect(second > first);
    const original = (try store.getFact(first, allocator)).?;
    defer original.deinit(allocator);
    try std.testing.expectEqualStrings("Homer", original.entities[0].value.string);
    try std.testing.expectEqualStrings("first", original.source.?);
    const ids = try store.getFactsByEntity(homer[0], allocator);
    defer allocator.free(ids);
    try std.testing.expectEqualSlices(u64, &.{first}, ids);
    const new_ids = try store.getFactsByEntity(virgil[0], allocator);
    defer allocator.free(new_ids);
    try std.testing.expectEqualSlices(u64, &.{second}, new_ids);
}

test "failed batch rolls back facts indexes and ID allocation" {
    const path = try tempPath();
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
    var store = try kb.FactStore.open(allocator, io, .{ .path = path, .max_fact_bytes = 4096 });
    defer store.close();
    const first = try store.addFact(&homer, null);
    const oversized = try allocator.alloc(u8, 5000);
    defer allocator.free(oversized);
    @memset(oversized, 'x');
    const batch = [_]kb.FactInput{
        .{ .entities = &virgil, .source = null },
        .{ .entities = &homer, .source = oversized },
    };
    try std.testing.expectError(error.FactTooLarge, store.addFacts(&batch));
    try std.testing.expectEqual(@as(?kb.Fact, null), try store.getFact(first + 1, allocator));
    const ids = try store.getFactsByEntity(virgil[0], allocator);
    defer allocator.free(ids);
    try std.testing.expectEqual(@as(usize, 0), ids.len);
    try std.testing.expectEqual(first + 1, try store.addFact(&virgil, null));
}

test "truncated serialized facts fail without leaking allocations" {
    const fact = kb.Fact{ .id = 1, .entities = &.{ homer[0], virgil[0] }, .source = "library" };
    var buffer: [256]u8 = undefined;
    const bytes = try fact.serialize(&buffer);
    for (0..bytes.len) |len| {
        if (kb.Fact.deserialize(bytes[0..len], allocator)) |decoded| {
            decoded.deinit(allocator);
            return error.TruncatedFactAccepted;
        } else |_| {}
    }
    const decoded = try kb.Fact.deserialize(bytes, allocator);
    defer decoded.deinit(allocator);
    try std.testing.expectEqualStrings("Virgil", decoded.entities[1].value.string);
}

test "empty store reads return empty results" {
    const path = try tempPath();
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
    var store = try kb.FactStore.open(allocator, io, .{ .path = path });
    defer store.close();
    try std.testing.expectEqual(@as(?kb.Fact, null), try store.getFact(1, allocator));
    const ids = try store.getFactsByEntity(homer[0], allocator);
    defer allocator.free(ids);
    try std.testing.expectEqual(@as(usize, 0), ids.len);
    const entities = try store.listEntities("author", allocator);
    defer allocator.free(entities);
    try std.testing.expectEqual(@as(usize, 0), entities.len);
    const types = try store.listEntityTypes(allocator);
    defer allocator.free(types);
    try std.testing.expectEqual(@as(usize, 0), types.len);
}

fn deserializeWithAllocator(test_allocator: std.mem.Allocator, bytes: []const u8) !void {
    const fact = try kb.Fact.deserialize(bytes, test_allocator);
    defer fact.deinit(test_allocator);
}

test "deserialization cleans up after each allocation failure" {
    const fact = kb.Fact{ .id = 1, .entities = &.{ homer[0], virgil[0] }, .source = "library" };
    var buffer: [256]u8 = undefined;
    const bytes = try fact.serialize(&buffer);
    try std.testing.checkAllAllocationFailures(allocator, deserializeWithAllocator, .{bytes});
}

fn listEntitiesWithAllocator(test_allocator: std.mem.Allocator, store: *kb.FactStore) !void {
    const entities = try store.listEntities("author", test_allocator);
    defer {
        for (entities) |value| value.deinit(test_allocator);
        test_allocator.free(entities);
    }
    try std.testing.expectEqual(@as(usize, 2), entities.len);
}

fn listTypesWithAllocator(test_allocator: std.mem.Allocator, store: *kb.FactStore) !void {
    const types = try store.listEntityTypes(test_allocator);
    defer {
        for (types) |entity_type| test_allocator.free(entity_type);
        test_allocator.free(types);
    }
    try std.testing.expectEqual(@as(usize, 2), types.len);
}

test "entity listings clean up after each allocation failure" {
    const path = try tempPath();
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
    var store = try kb.FactStore.open(allocator, io, .{ .path = path });
    defer store.close();
    _ = try store.addFact(&.{ homer[0], virgil[0], .{ .type = "book", .value = .{ .string = "Odyssey" } } }, null);
    try std.testing.checkAllAllocationFailures(allocator, listEntitiesWithAllocator, .{&store});
    try std.testing.checkAllAllocationFailures(allocator, listTypesWithAllocator, .{&store});
}

const typed_values = [_]kb.Value{
    .{ .boolean = false },                .{ .boolean = true },
    .{ .integer = std.math.minInt(i64) }, .{ .integer = 1 },
    .{ .integer = std.math.maxInt(i64) }, .{ .float = -2.5 },
    .{ .float = -0.0 },                   .{ .float = 1.0 },
    .{ .string = "" },                    .{ .string = "1" },
    .{ .string = "caf\xc3\xa9\x00" },     .{ .bytes = "" },
    .{ .bytes = "1" },                    .{ .bytes = "\x00\xff" },
};

test "all primitives retain type identity and ownership after reopen" {
    const path = try tempPath();
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
    {
        var store = try kb.FactStore.open(allocator, io, .{ .path = path });
        defer store.close();
        for (typed_values) |value| {
            _ = try store.addFact(&.{.{ .type = "value", .value = value }}, "");
        }
        _ = try store.addFact(&.{.{ .type = "other", .value = .{ .integer = 1 } }}, null);
    }
    var store = try kb.FactStore.open(allocator, io, .{ .path = path });
    defer store.close();
    for (typed_values, 0..) |value, i| {
        const entity = kb.Entity{ .type = "value", .value = value };
        const ids = try store.getFactsByEntity(entity, allocator);
        defer allocator.free(ids);
        try std.testing.expectEqualSlices(u64, &.{@intCast(i + 1)}, ids);
        const fact = (try store.getFact(ids[0], allocator)).?;
        defer fact.deinit(allocator);
        try std.testing.expect(fact.entities[0].eql(entity));
        try std.testing.expect(fact.source != null);
        try std.testing.expectEqualStrings("", fact.source.?);
        if (i == 6) try std.testing.expectEqual(@as(u64, 0), @as(u64, @bitCast(fact.entities[0].value.float)));
    }
    const listed = try store.listEntities("value", allocator);
    defer {
        for (listed) |value| value.deinit(allocator);
        allocator.free(listed);
    }
    try std.testing.expectEqual(typed_values.len, listed.len);
    for (typed_values) |expected| {
        var matches: usize = 0;
        for (listed) |actual| if (actual.eql(expected)) {
            matches += 1;
        };
        try std.testing.expectEqual(@as(usize, 1), matches);
    }
    // Duplicate +0/-0 identities collapse in indexes, while records retain occurrences.
    const repeated = [_]kb.Entity{
        .{ .type = "value", .value = .{ .float = 0.0 } },
        .{ .type = "value", .value = .{ .float = -0.0 } },
        kb.Entity.string("author", "Homer"),
    };
    const id = try store.addFact(&repeated, null);
    const fact = (try store.getFact(id, allocator)).?;
    defer fact.deinit(allocator);
    try std.testing.expectEqual(@as(usize, 3), fact.entities.len);
    for (repeated, fact.entities) |expected, actual| try std.testing.expect(expected.eql(actual));
}

test "entity key limits are explicit and records may exceed four KiB" {
    const path = try tempPath();
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
    var store = try kb.FactStore.open(allocator, io, .{ .path = path });
    defer store.close();
    const limit = store.maxEntityKeySize();
    const bytes = try allocator.alloc(u8, limit);
    defer allocator.free(bytes);
    @memset(bytes, 'a');
    const largest = kb.Entity{ .type = "x", .value = .{ .bytes = bytes[0 .. limit - 3] } };
    const id = try store.addFact(&.{largest}, null);
    const ids = try store.getFactsByEntity(largest, allocator);
    defer allocator.free(ids);
    try std.testing.expectEqualSlices(u64, &.{id}, ids);
    const oversized = kb.Entity{ .type = "x", .value = .{ .bytes = bytes[0 .. limit - 2] } };
    try std.testing.expectError(error.EntityKeyTooLarge, store.addFact(&.{oversized}, null));
    try std.testing.expectError(error.EntityKeyTooLarge, store.getFactsByEntity(oversized, allocator));
    const source = try allocator.alloc(u8, 8192);
    defer allocator.free(source);
    @memset(source, 's');
    const large_id = try store.addFact(&homer, source);
    const fact = (try store.getFact(large_id, allocator)).?;
    defer fact.deinit(allocator);
    try std.testing.expectEqualStrings(source, fact.source.?);
}

test "invalid typed values roll back the entire batch" {
    const path = try tempPath();
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
    var store = try kb.FactStore.open(allocator, io, .{ .path = path });
    defer store.close();
    const invalid = [_]kb.Entity{.{ .type = "score", .value = .{ .float = std.math.nan(f64) } }};
    try std.testing.expectError(error.NonFiniteFloat, store.addFacts(&.{
        .{ .entities = &homer, .source = null },
        .{ .entities = &invalid, .source = null },
    }));
    try std.testing.expectEqual(@as(?kb.Fact, null), try store.getFact(1, allocator));
    try std.testing.expectEqual(@as(u64, 1), try store.addFact(&virgil, null));
}

test "legacy and unknown storage versions are rejected without changing contents" {
    for ([_]bool{ false, true }) |unknown_version| {
        const path = try tempPath();
        defer allocator.free(path);
        defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
        try std.Io.Dir.createDirAbsolute(io, path, .default_dir);
        {
            const env = try lmdb.Environment.init(path, .{ .max_dbs = 8 });
            defer env.deinit();
            const txn = try env.transaction(.{ .mode = .ReadWrite });
            {
                errdefer txn.abort();
                if (unknown_version) {
                    try txn.set(kb.FactStore.format_key, "KB\x00\xff");
                } else {
                    const db = try txn.database("facts", .{ .create = true });
                    try db.set("old-fact", "preserve me");
                }
            }
            try txn.commit();
        }
        try std.testing.expectError(error.UnsupportedStorageVersion, kb.FactStore.open(allocator, io, .{ .path = path }));
        const env = try lmdb.Environment.init(path, .{ .max_dbs = 8 });
        defer env.deinit();
        const txn = try env.transaction(.{ .mode = .ReadOnly });
        defer txn.abort();
        if (unknown_version) {
            try std.testing.expectEqualStrings("KB\x00\xff", (try txn.get(kb.FactStore.format_key)).?);
        } else {
            try std.testing.expectEqual(@as(?[]const u8, null), try txn.get(kb.FactStore.format_key));
            const db = try txn.database("facts", .{});
            try std.testing.expectEqualStrings("preserve me", (try db.get("old-fact")).?);
        }
    }
}

fn cloneWithAllocator(test_allocator: std.mem.Allocator, fact: kb.Fact) !void {
    const copy = try fact.clone(test_allocator);
    defer copy.deinit(test_allocator);
    for (fact.entities, copy.entities) |expected, actual| try std.testing.expect(expected.eql(actual));
}

test "typed fact clone and decode clean up every allocation failure" {
    var entities: [typed_values.len]kb.Entity = undefined;
    for (typed_values, &entities) |value, *entity| entity.* = .{ .type = "v", .value = value };
    const fact = kb.Fact{ .id = 42, .entities = &entities, .source = "" };
    try std.testing.checkAllAllocationFailures(allocator, cloneWithAllocator, .{fact});
    var buffer: [1024]u8 = undefined;
    const bytes = try fact.serialize(&buffer);
    try std.testing.checkAllAllocationFailures(allocator, deserializeWithAllocator, .{bytes});
}

test "stored records must agree with their index IDs" {
    const path = try tempPath();
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
    var store = try kb.FactStore.open(allocator, io, .{ .path = path });
    defer store.close();
    const id = try store.addFact(&homer, null);
    const wrong = kb.Fact{ .id = id + 1, .entities = &homer, .source = null };
    var buf: [256]u8 = undefined;
    const bytes = try wrong.serialize(&buf);
    const txn = try store.env.transaction(.{ .mode = .ReadWrite });
    {
        errdefer txn.abort();
        const db = try txn.database("facts", .{});
        try db.set(&std.mem.toBytes(std.mem.nativeToBig(u64, id)), bytes);
    }
    try txn.commit();
    try std.testing.expectError(error.InvalidFactId, store.getFact(id, allocator));
}

test "fact record rejects unknown versions trailing data and invalid source flags" {
    const fact = kb.Fact{ .id = 42, .entities = &.{}, .source = null };
    var buf: [128]u8 = undefined;
    const bytes = try fact.serialize(&buf);
    buf[3] = 2;
    try std.testing.expectError(error.UnsupportedFactVersion, kb.Fact.deserialize(bytes, allocator));
    buf[3] = 1;
    buf[bytes.len - 1] = 2;
    try std.testing.expectError(error.InvalidData, kb.Fact.deserialize(bytes, allocator));
    buf[bytes.len - 1] = 0;
    buf[bytes.len] = 0;
    try std.testing.expectError(error.InvalidData, kb.Fact.deserialize(buf[0 .. bytes.len + 1], allocator));
}
