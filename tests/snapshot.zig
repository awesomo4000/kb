const std = @import("std");
const kb = @import("kb_store");
const lmdb = @import("lmdb");
const allocator = std.testing.allocator;
const io = std.testing.io;

fn tempPath() ![:0]u8 {
    var random: [16]u8 = undefined;
    io.random(&random);
    return std.fmt.allocPrintSentinel(allocator, "/tmp/kb-snapshot-{s}", .{std.fmt.bytesToHex(random, .lower)}, 0);
}

const author = kb.Entity.string("author", "Homer");
const later_author = kb.Entity.string("author", "Virgil");

fn encodeId(id: u64) [8]u8 {
    var bytes: [8]u8 = undefined;
    std.mem.writeInt(u64, &bytes, id, .big);
    return bytes;
}

test "multiple snapshots on one thread retain a consistent view across a write" {
    const path = try tempPath();
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
    var store = try kb.FactStore.open(allocator, io, .{ .path = path });
    defer store.close();
    const first_id = try store.addFact(&.{author}, null);
    var before = try store.snapshot();
    defer before.deinit();
    var also_before = try store.snapshot();
    defer also_before.deinit();
    const second_id = try store.addFact(&.{ author, later_author, kb.Entity.string("book", "Aeneid") }, null);
    try std.testing.expectEqual(@as(?kb.Fact, null), try before.getFact(second_id, allocator));
    try std.testing.expectEqual(@as(?kb.Fact, null), try also_before.getFact(second_id, allocator));
    var before_facts = try before.facts();
    defer before_facts.deinit();
    const first = (try before_facts.next(allocator)).?;
    defer first.deinit(allocator);
    try std.testing.expectEqual(first_id, first.id);
    try std.testing.expectEqual(@as(?kb.Fact, null), try before_facts.next(allocator));
    var before_ids = try before.factsByEntity(author, allocator);
    defer before_ids.deinit();
    try std.testing.expectEqual(@as(?u64, first_id), try before_ids.next());
    try std.testing.expectEqual(@as(?u64, null), try before_ids.next());
    var before_values = try before.entities("author", allocator);
    defer before_values.deinit();
    const first_value = (try before_values.next(allocator)).?;
    defer first_value.deinit(allocator);
    try std.testing.expect(first_value.eql(author.value));
    try std.testing.expectEqual(@as(?kb.Value, null), try before_values.next(allocator));
    var before_types = try before.entityTypes();
    defer before_types.deinit();
    const first_type = (try before_types.next(allocator)).?;
    defer allocator.free(first_type);
    try std.testing.expectEqualStrings("author", first_type);
    try std.testing.expectEqual(@as(?[]u8, null), try before_types.next(allocator));

    var after = try store.snapshot();
    defer after.deinit();
    const second = (try after.getFact(second_id, allocator)).?;
    defer second.deinit(allocator);
    try std.testing.expectEqual(second_id, second.id);
    var after_ids = try after.factsByEntity(author, allocator);
    defer after_ids.deinit();
    try std.testing.expectEqual(@as(?u64, first_id), try after_ids.next());
    try std.testing.expectEqual(@as(?u64, second_id), try after_ids.next());
    try std.testing.expectEqual(@as(?u64, null), try after_ids.next());
}

test "typed iteration is ordered and returned data outlives all handles" {
    const path = try tempPath();
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
    const values = [_]kb.Value{
        .{ .boolean = false },  .{ .integer = -1 },       .{ .float = 1.5 },
        .{ .string = "hello" }, .{ .bytes = "\x00\xff" },
    };
    var owned_fact: kb.Fact = undefined;
    var owned_values: [values.len]kb.Value = undefined;
    var initialized: usize = 0;
    defer for (owned_values[0..initialized]) |value| value.deinit(allocator);
    var owned_type: []u8 = undefined;
    {
        var store = try kb.FactStore.open(allocator, io, .{ .path = path });
        defer store.close();
        var entities: [values.len]kb.Entity = undefined;
        for (values, &entities) |value, *entity| entity.* = .{ .type = "v", .value = value };
        _ = try store.addFact(&entities, "source");
        var view = try store.snapshot();
        defer view.deinit();
        var facts = try view.facts();
        defer facts.deinit();
        owned_fact = (try facts.next(allocator)).?;
        errdefer owned_fact.deinit(allocator);
        try std.testing.expectEqual(@as(?kb.Fact, null), try facts.next(allocator));
        var iter = try view.entities("v", allocator);
        defer iter.deinit();
        for (&owned_values) |*value| {
            value.* = (try iter.next(allocator)).?;
            initialized += 1;
        }
        try std.testing.expectEqual(@as(?kb.Value, null), try iter.next(allocator));
        var domains = try view.entityTypes();
        defer domains.deinit();
        owned_type = (try domains.next(allocator)).?;
    }
    defer owned_fact.deinit(allocator);
    defer allocator.free(owned_type);
    try std.testing.expectEqualStrings("source", owned_fact.source.?);
    try std.testing.expectEqualStrings("v", owned_type);
    for (values, owned_values, owned_fact.entities) |expected, actual, entity| {
        try std.testing.expect(expected.eql(actual));
        try std.testing.expect(expected.eql(entity.value));
    }
}

test "empty iterators and early cursor cleanup permit further operations" {
    const path = try tempPath();
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
    var store = try kb.FactStore.open(allocator, io, .{ .path = path });
    defer store.close();
    {
        var empty = try store.snapshot();
        defer empty.deinit();
        var facts = try empty.facts();
        defer facts.deinit();
        var ids = try empty.factsByEntity(author, allocator);
        defer ids.deinit();
        var values = try empty.entities("author", allocator);
        defer values.deinit();
        var types = try empty.entityTypes();
        defer types.deinit();
        for (0..2) |_| {
            try std.testing.expectEqual(@as(?kb.Fact, null), try facts.next(allocator));
            try std.testing.expectEqual(@as(?u64, null), try ids.next());
            try std.testing.expectEqual(@as(?kb.Value, null), try values.next(allocator));
            try std.testing.expectEqual(@as(?[]u8, null), try types.next(allocator));
        }
    }
    _ = try store.addFact(&.{author}, null);
    var view = try store.snapshot();
    var facts = try view.facts();
    var ids = try view.factsByEntity(author, allocator);
    var values = try view.entities("author", allocator);
    var types = try view.entityTypes();
    facts.deinit();
    ids.deinit();
    values.deinit();
    types.deinit();
    try std.testing.expectError(error.IteratorClosed, facts.next(allocator));
    try std.testing.expectError(error.IteratorClosed, ids.next());
    try std.testing.expectError(error.IteratorClosed, values.next(allocator));
    try std.testing.expectError(error.IteratorClosed, types.next(allocator));
    view.deinit();
    try std.testing.expectError(error.SnapshotClosed, view.getFact(1, allocator));
    try std.testing.expectError(error.SnapshotClosed, view.facts());
    try std.testing.expectEqual(@as(u64, 2), try store.addFact(&.{later_author}, null));
}

fn readWithAllocator(test_allocator: std.mem.Allocator, view: *kb.ReadSnapshot) !void {
    const fact = (try view.getFact(1, test_allocator)).?;
    defer fact.deinit(test_allocator);
    var facts = try view.facts();
    defer facts.deinit();
    while (try facts.next(test_allocator)) |next| next.deinit(test_allocator);
    var ids = try view.factsByEntity(author, test_allocator);
    defer ids.deinit();
    while (try ids.next()) |_| {}
    var values = try view.entities("author", test_allocator);
    defer values.deinit();
    while (try values.next(test_allocator)) |value| value.deinit(test_allocator);
    var types = try view.entityTypes();
    defer types.deinit();
    while (try types.next(test_allocator)) |domain| test_allocator.free(domain);
}

test "snapshot reads and iterator constructors clean up allocation failures" {
    const path = try tempPath();
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
    var store = try kb.FactStore.open(allocator, io, .{ .path = path });
    defer store.close();
    _ = try store.addFact(&.{ author, later_author }, "library");
    var view = try store.snapshot();
    defer view.deinit();
    try std.testing.checkAllAllocationFailures(allocator, readWithAllocator, .{&view});
}

test "malformed records and indexes terminate iteration without leaking" {
    const path = try tempPath();
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
    var store = try kb.FactStore.open(allocator, io, .{ .path = path });
    defer store.close();
    const wrong_id = kb.Fact{ .id = 2, .entities = &.{author}, .source = null };
    var buf: [256]u8 = undefined;
    const encoded = try wrong_id.serialize(&buf);
    const txn = try store.env.transaction(.{ .mode = .ReadWrite });
    {
        errdefer txn.abort();
        const facts = lmdb.Database{ .txn = txn, .dbi = store.databases.facts };
        try facts.set(&encodeId(1), encoded);
        const index = lmdb.Database{ .txn = txn, .dbi = store.databases.by_entity };
        const key = try author.toKey(allocator);
        defer allocator.free(key);
        try index.set(key, "bad");
        const entities = lmdb.Database{ .txn = txn, .dbi = store.databases.entity_list };
        try entities.set("author", "invalid-encoded-value");
    }
    try txn.commit();
    var view = try store.snapshot();
    defer view.deinit();
    try std.testing.expectError(error.InvalidFactId, view.getFact(1, allocator));
    var facts = try view.facts();
    defer facts.deinit();
    try std.testing.expectError(error.InvalidFactId, facts.next(allocator));
    try std.testing.expectEqual(@as(?kb.Fact, null), try facts.next(allocator));
    var ids = try view.factsByEntity(author, allocator);
    defer ids.deinit();
    try std.testing.expectError(error.InvalidFactId, ids.next());
    try std.testing.expectEqual(@as(?u64, null), try ids.next());
    var values = try view.entities("author", allocator);
    defer values.deinit();
    try std.testing.expectError(error.InvalidKey, values.next(allocator));
    try std.testing.expectEqual(@as(?kb.Value, null), try values.next(allocator));
}
