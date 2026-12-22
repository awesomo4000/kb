const std = @import("std");
const entity_key_mod = @import("entity_key.zig");
pub const Value = entity_key_mod.Value;

/// Domain-aware identity. Slices are borrowed unless returned by clone/deserialization.
pub const Entity = struct {
    type: []const u8,
    value: Value,

    pub fn string(domain: []const u8, text: []const u8) Entity {
        return .{ .type = domain, .value = .{ .string = text } };
    }

    pub fn eql(self: Entity, other: Entity) bool {
        return std.mem.eql(u8, self.type, other.type) and self.value.eql(other.value);
    }

    pub fn toKey(self: Entity, allocator: std.mem.Allocator) ![]u8 {
        const buf = try allocator.alloc(u8, try entity_key_mod.encodedLen(self.type, self.value));
        errdefer allocator.free(buf);
        _ = try self.toKeyBuf(buf);
        return buf;
    }

    pub fn toKeyBuf(self: Entity, buf: []u8) !entity_key_mod.EntityKey {
        return entity_key_mod.encode(buf, self.type, self.value);
    }

    pub fn clone(self: Entity, allocator: std.mem.Allocator) !Entity {
        _ = try entity_key_mod.encodedLen(self.type, self.value);
        const domain = try allocator.dupe(u8, self.type);
        errdefer allocator.free(domain);
        return .{ .type = domain, .value = try self.value.clone(allocator) };
    }

    /// Only for owned entities returned by clone/deserialization.
    pub fn deinit(self: Entity, allocator: std.mem.Allocator) void {
        allocator.free(self.type);
        self.value.deinit(allocator);
    }
};

/// An immutable, ordered hyperedge. Repeated participants are preserved.
pub const Fact = struct {
    id: u64,
    entities: []const Entity,
    source: ?[]const u8,

    const Self = @This();
    pub const record_magic = "KBF\x01";

    pub fn serializedSize(self: Self) !usize {
        if (self.entities.len > std.math.maxInt(u32)) return error.FactTooLarge;
        var size: usize = record_magic.len + 8 + 4 + 1;
        for (self.entities) |entity| {
            const len = try entity_key_mod.encodedLen(entity.type, entity.value);
            if (len > std.math.maxInt(u32)) return error.FactTooLarge;
            size = std.math.add(usize, size, 4) catch return error.FactTooLarge;
            size = std.math.add(usize, size, len) catch return error.FactTooLarge;
        }
        if (self.source) |source| {
            if (source.len > std.math.maxInt(u32)) return error.FactTooLarge;
            size = std.math.add(usize, size, 4) catch return error.FactTooLarge;
            size = std.math.add(usize, size, source.len) catch return error.FactTooLarge;
        }
        return size;
    }

    pub fn serialize(self: Self, buf: []u8) ![]u8 {
        const size = try self.serializedSize();
        if (size > buf.len) return error.BufferTooSmall;
        var writer = std.Io.Writer.fixed(buf);
        try writer.writeAll(record_magic);
        try writer.writeInt(u64, self.id, .big);
        try writer.writeInt(u32, @intCast(self.entities.len), .big);
        for (self.entities) |entity| {
            const len = try entity_key_mod.encodedLen(entity.type, entity.value);
            try writer.writeInt(u32, @intCast(len), .big);
            _ = try entity.toKeyBuf(try writer.writableSlice(len));
        }
        try writer.writeByte(if (self.source != null) 1 else 0);
        if (self.source) |source| {
            try writer.writeInt(u32, @intCast(source.len), .big);
            try writer.writeAll(source);
        }
        return writer.buffered();
    }

    pub fn deserialize(data: []const u8, allocator: std.mem.Allocator) !Self {
        var reader = std.Io.Reader.fixed(data);
        if (!std.mem.eql(u8, try reader.take(record_magic.len), record_magic)) return error.UnsupportedFactVersion;
        const id = try reader.takeInt(u64, .big);
        const entity_count = try reader.takeInt(u32, .big);
        if (entity_count > reader.bufferedLen() / 7) return error.InvalidData;
        const entities = try allocator.alloc(Entity, entity_count);
        var initialized: usize = 0;
        errdefer {
            for (entities[0..initialized]) |entity| entity.deinit(allocator);
            allocator.free(entities);
        }
        for (entities) |*entity| {
            const encoded = try reader.take(try reader.takeInt(u32, .big));
            const key = try entity_key_mod.fromBytes(encoded);
            entity.* = try (Entity{ .type = key.entityType(), .value = key.value() }).clone(allocator);
            initialized += 1;
        }
        const source_present = try reader.takeByte();
        const source_bytes: ?[]const u8 = switch (source_present) {
            0 => null,
            1 => try reader.take(try reader.takeInt(u32, .big)),
            else => return error.InvalidData,
        };
        if (reader.bufferedLen() != 0) return error.InvalidData;
        return .{
            .id = id,
            .entities = entities,
            .source = if (source_bytes) |bytes| try allocator.dupe(u8, bytes) else null,
        };
    }

    pub fn clone(self: Self, allocator: std.mem.Allocator) !Self {
        const entities = try allocator.alloc(Entity, self.entities.len);
        var initialized: usize = 0;
        errdefer {
            for (entities[0..initialized]) |entity| entity.deinit(allocator);
            allocator.free(entities);
        }
        for (self.entities, 0..) |entity, i| {
            entities[i] = try entity.clone(allocator);
            initialized += 1;
        }
        return .{ .id = self.id, .entities = entities, .source = if (self.source) |source| try allocator.dupe(u8, source) else null };
    }

    pub fn deinit(self: Self, allocator: std.mem.Allocator) void {
        for (self.entities) |entity| entity.deinit(allocator);
        allocator.free(self.entities);
        if (self.source) |source| allocator.free(source);
    }
};

test "entity equality" {
    const a = Entity{ .type = "book", .value = .{ .string = "odyssey" } };
    const b = Entity{ .type = "book", .value = .{ .string = "odyssey" } };
    const c = Entity{ .type = "book", .value = .{ .string = "iliad" } };
    try std.testing.expect(a.eql(b));
    try std.testing.expect(!a.eql(c));
}

test "entity toKey" {
    const allocator = std.testing.allocator;
    const entity = Entity{ .type = "author", .value = .{ .string = "homer" } };
    const key = try entity.toKey(allocator);
    defer allocator.free(key);
    const decoded = try entity_key_mod.fromBytes(key);
    try std.testing.expectEqualStrings("author", decoded.entityType());
    try std.testing.expectEqualStrings("homer", decoded.value().string);
}

test "fact serialize/deserialize roundtrip" {
    const allocator = std.testing.allocator;

    const original = Fact{
        .id = 42,
        .entities = &.{
            .{ .type = "book", .value = .{ .string = "odyssey" } },
            .{ .type = "author", .value = .{ .string = "homer" } },
        },
        .source = "test-source",
    };

    var buf: [4096]u8 = undefined;
    const serialized = try original.serialize(&buf);

    const restored = try Fact.deserialize(serialized, allocator);
    defer restored.deinit(allocator);

    try std.testing.expectEqual(original.id, restored.id);
    try std.testing.expectEqual(original.entities.len, restored.entities.len);
    try std.testing.expectEqualStrings(original.entities[0].type, restored.entities[0].type);
    try std.testing.expectEqualStrings(original.entities[0].value.string, restored.entities[0].value.string);
    try std.testing.expectEqualStrings(original.entities[1].type, restored.entities[1].type);
    try std.testing.expectEqualStrings(original.entities[1].value.string, restored.entities[1].value.string);
    try std.testing.expectEqualStrings(original.source.?, restored.source.?);
}

test "fact serialize/deserialize with null source" {
    const allocator = std.testing.allocator;

    const original = Fact{
        .id = 1,
        .entities = &.{
            .{ .type = "rel", .value = .{ .string = "test" } },
        },
        .source = null,
    };

    var buf: [4096]u8 = undefined;
    const serialized = try original.serialize(&buf);

    const restored = try Fact.deserialize(serialized, allocator);
    defer restored.deinit(allocator);

    try std.testing.expectEqual(original.id, restored.id);
    try std.testing.expect(restored.source == null);
}
