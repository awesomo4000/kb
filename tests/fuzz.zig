const std = @import("std");
const kb = @import("kb");
const Fact = kb.Fact;
const Entity = kb.Entity;
const FactStore = kb.FactStore;
const entity_key = kb.entity_key;

// =============================================================================
// Fuzz target 1: Fact deserialization
// =============================================================================

test "fuzz deserialize" {
    var buffer1: [1024]u8 = undefined;
    var buffer2: [1024]u8 = undefined;
    const entities = [_]Entity{
        .{ .type = "flag", .value = .{ .boolean = true } },
        .{ .type = "count", .value = .{ .integer = std.math.minInt(i64) } },
        .{ .type = "score", .value = .{ .float = -0.5 } },
        .{ .type = "name", .value = .{ .string = "Homer" } },
        .{ .type = "blob", .value = .{ .bytes = "\x00\xff" } },
    };
    const first = Fact{ .id = 42, .entities = &entities, .source = "library" };
    const second = Fact{ .id = 43, .entities = &.{}, .source = null };
    const corpus = [_][]const u8{
        try first.serialize(&buffer1),
        try second.serialize(&buffer2),
        "invalid record",
    };

    try std.testing.fuzz({}, fuzzDeserialize, .{ .corpus = &corpus });
}

fn fuzzDeserialize(_: void, smith: *std.testing.Smith) !void {
    var input_buffer: [65536]u8 = undefined;
    const input = if (smith.in) |corpus_input| corpus_input else input_buffer[0..smith.slice(&input_buffer)];
    var buf: [1024 * 1024]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const allocator = fba.allocator();

    const fact = Fact.deserialize(input, allocator) catch return;

    // Round-trip test
    var ser_buf: [65536]u8 = undefined;
    const serialized = fact.serialize(&ser_buf) catch return;

    const roundtrip = Fact.deserialize(serialized, allocator) catch return error.RoundtripDecodeFailure;

    if (fact.id != roundtrip.id) return error.IdMismatch;
    if (fact.entities.len != roundtrip.entities.len) return error.EntityCountMismatch;
    for (fact.entities, roundtrip.entities) |original, restored| {
        if (!original.eql(restored)) return error.EntityMismatch;
    }
    if ((fact.source == null) != (roundtrip.source == null)) return error.SourceMismatch;
    if (fact.source) |source| {
        if (!std.mem.eql(u8, source, roundtrip.source.?)) return error.SourceMismatch;
    }
}

// =============================================================================
// Fuzz target 2: Entity key generation
// =============================================================================

test "fuzz entity toKey" {
    const corpus = [_][]const u8{
        "type\x00id",
        "a\x00b",
        "\x00\x00",
        "long_type_name\x00long_id_value_here",
    };

    try std.testing.fuzz({}, fuzzEntityKey, .{ .corpus = &corpus });
}

fn fuzzEntityKey(_: void, smith: *std.testing.Smith) !void {
    var input_buffer: [65536]u8 = undefined;
    const input = if (smith.in) |corpus_input| corpus_input else input_buffer[0..smith.slice(&input_buffer)];
    // Split input at first null byte to get type and id
    const sep = std.mem.indexOfScalar(u8, input, 0) orelse return;
    if (sep == 0 or sep >= input.len - 1) return;

    const entity_type = input[0..sep];
    const entity_id = input[sep + 1 ..];

    var buf: [4096]u8 = undefined;
    const ek = entity_key.encodeString(&buf, entity_type, entity_id) catch return;

    // Verify key format: type + \x00 + type_tag + id
    const key = ek.asBytes();
    if (key.len != entity_type.len + 1 + 1 + entity_id.len) return error.KeyLengthMismatch;
    if (!std.mem.startsWith(u8, key, entity_type)) return error.KeyTypeMismatch;
    if (key[entity_type.len] != 0) return error.KeySeparatorMismatch;
    if (key[entity_type.len + 1] != @backingInt(entity_key.ValueType.string)) return error.KeyTypeByteMismatch;
    if (!std.mem.endsWith(u8, key, entity_id)) return error.KeyIdMismatch;

    // Verify roundtrip through fromBytes
    const decoded = entity_key.fromBytes(key) catch return error.DecodeFailure;
    if (!std.mem.eql(u8, decoded.entityType(), entity_type)) return error.EntityTypeMismatch;
    if (!std.mem.eql(u8, decoded.value().string, entity_id)) return error.ValueMismatch;
}

// =============================================================================
// Fuzz target 3: Typed entity key roundtrip
// =============================================================================

test "fuzz entity key typed" {
    const corpus = [_][]const u8{
        "flag\x00\x00\x01",
        "count\x00\x01\x00\x00\x00\x00\x00\x00\x00\x80",
        "score\x00\x02\x00\x00\x00\x00\x00\x00\xe0\xbf",
        "name\x00\x03Homer",
        "blob\x00\x04\x00\xff",
    };

    try std.testing.fuzz({}, fuzzEntityKeyTyped, .{ .corpus = &corpus });
}

fn fuzzEntityKeyTyped(_: void, smith: *std.testing.Smith) !void {
    var input_buffer: [65536]u8 = undefined;
    const input = if (smith.in) |corpus_input| corpus_input else input_buffer[0..smith.slice(&input_buffer)];
    if (input.len < 3) return;
    const sep = std.mem.indexOfScalar(u8, input, 0) orelse return;
    if (sep == 0 or sep >= input.len - 2) return;

    const entity_type = input[0..sep];
    const type_byte = input[sep + 1];
    const value_data = input[sep + 2 ..];

    var buf: [4096]u8 = undefined;
    const val: entity_key.Value = switch (type_byte % 5) {
        0 => if (value_data.len > 0) .{ .boolean = value_data[0] != 0 } else return,
        1 => if (value_data.len >= 8)
            .{ .integer = @bitCast(std.mem.bytesToValue(u64, value_data[0..8])) }
        else
            return,
        2 => if (value_data.len >= 8)
            .{ .float = @bitCast(std.mem.bytesToValue(u64, value_data[0..8])) }
        else
            return,
        3 => .{ .string = value_data },
        4 => .{ .bytes = value_data },
        else => unreachable,
    };

    const ek_result = entity_key.encode(&buf, entity_type, val) catch return;
    const decoded = entity_key.fromBytes(ek_result.asBytes()) catch return error.DecodeFailure;

    // Verify entity type roundtrips
    if (!std.mem.eql(u8, decoded.entityType(), entity_type)) return error.EntityTypeMismatch;

    // Verify value type roundtrips
    if (decoded.valueType() != val.valueType()) return error.ValueTypeMismatch;

    // Equality includes the primitive tag and canonical float zero semantics.
    if (!decoded.value().eql(val)) return error.ValueMismatch;
}

// =============================================================================
// Fuzz target 4: FactStore operations with arbitrary entities
// NOTE: Disabled for continuous fuzzing - LMDB doesn't play well with fuzzer's
// process model. Run corpus test only: zig build test-fuzz
// =============================================================================

test "fuzz factstore add (corpus only)" {
    // This test only runs corpus, not continuous fuzzing
    // The FactStore requires disk I/O which is problematic for the fuzzer
    const corpus = [_][]const u8{
        "book\x00odyssey\x00author\x00homer",
        "a\x00b\x00c\x00d",
        "type\x00id",
    };

    var gpa = std.heap.DebugAllocator(.{}){};
    defer _ = gpa.deinit();
    const allocator = gpa.allocator();

    var random: [16]u8 = undefined;
    std.testing.io.random(&random);
    const path = try std.fmt.allocPrintSentinel(allocator, "/tmp/kb-fuzz-{s}", .{std.fmt.bytesToHex(random, .lower)}, 0);
    defer allocator.free(path);
    std.Io.Dir.cwd().deleteTree(std.testing.io, path) catch {};
    defer std.Io.Dir.cwd().deleteTree(std.testing.io, path) catch {};

    var store = try FactStore.open(allocator, std.testing.io, .{ .path = path, .no_sync = true });
    defer store.close();

    for (corpus) |input| {
        // Parse input as null-separated type/id pairs
        var entities_buf: [16]Entity = undefined;
        var entity_count: usize = 0;

        var iter = std.mem.splitScalar(u8, input, 0);
        while (iter.next()) |part| {
            if (entity_count >= 15) break;
            if (part.len == 0) continue;

            const next = iter.next() orelse break;
            if (next.len == 0) continue;

            entities_buf[entity_count] = .{ .type = part, .value = .{ .string = next } };
            entity_count += 1;
        }

        if (entity_count == 0) continue;

        const entities = entities_buf[0..entity_count];
        const id = try store.addFact(entities, "fuzz");
        const fact = (try store.getFact(id, allocator)) orelse return error.MissingStoredFact;
        defer fact.deinit(allocator);
        try std.testing.expectEqual(entities.len, fact.entities.len);
        for (entities, fact.entities) |original, restored| {
            try std.testing.expect(original.eql(restored));
        }
    }
}
