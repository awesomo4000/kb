//! Lossless tagged JSON for CLI values. Parsed values own their slice storage.
const std = @import("std");
const ek = @import("entity_key.zig");
const Entity = @import("fact.zig").Entity;
pub const Value = ek.Value;

pub fn parse(allocator: std.mem.Allocator, input: std.json.Value) !Value {
    if (input == .string) return (Value{ .string = input.string }).clone(allocator);
    if (input != .object or input.object.count() != 1) return error.InvalidTypedValue;
    var entries = input.object.iterator();
    const entry = entries.next().?;
    const tag = entry.key_ptr.*;
    const payload = entry.value_ptr.*;
    if (std.mem.eql(u8, tag, "string")) {
        if (payload != .string) return error.InvalidString;
        return (Value{ .string = payload.string }).clone(allocator);
    }
    if (std.mem.eql(u8, tag, "boolean")) {
        if (payload != .bool) return error.InvalidBoolean;
        return .{ .boolean = payload.bool };
    }
    if (std.mem.eql(u8, tag, "integer")) {
        const integer = switch (payload) {
            .integer => |v| v,
            .number_string, .string => |text| blk: {
                const n = std.fmt.parseInt(i64, text, 10) catch return error.InvalidInteger;
                var buffer: [32]u8 = undefined;
                const canonical = try std.fmt.bufPrint(&buffer, "{d}", .{n});
                if (!std.mem.eql(u8, text, canonical)) return error.InvalidInteger;
                break :blk n;
            },
            else => return error.InvalidInteger,
        };
        return .{ .integer = integer };
    }
    if (std.mem.eql(u8, tag, "float")) {
        const float = switch (payload) {
            .float => |v| v,
            .integer => |v| @as(f64, @floatFromInt(v)),
            .number_string => |v| std.fmt.parseFloat(f64, v) catch return error.InvalidFloat,
            else => return error.InvalidFloat,
        };
        return (Value{ .float = float }).normalized();
    }
    if (std.mem.eql(u8, tag, "bytes")) {
        if (payload != .string or payload.string.len % 2 != 0) return error.InvalidBytes;
        const bytes = try allocator.alloc(u8, payload.string.len / 2);
        errdefer allocator.free(bytes);
        _ = std.fmt.hexToBytes(bytes, payload.string) catch return error.InvalidBytes;
        return .{ .bytes = bytes };
    }
    return error.UnknownValueType;
}

pub fn parseText(allocator: std.mem.Allocator, text: []const u8) !Value {
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, text, .{ .parse_numbers = false });
    defer parsed.deinit();
    return parse(allocator, parsed.value);
}

pub fn write(value: Value, writer: *std.Io.Writer) !void {
    const canonical = try value.normalized();
    switch (canonical) {
        .boolean => |v| try writer.print("{{\"boolean\":{s}}}", .{if (v) "true" else "false"}),
        .integer => |v| try writer.print("{{\"integer\":\"{d}\"}}", .{v}),
        .float => |v| {
            try writer.writeAll("{\"float\":");
            try std.json.Stringify.value(v, .{}, writer);
            try writer.writeByte('}');
        },
        .string => |v| {
            try writer.writeAll("{\"string\":");
            try std.json.Stringify.value(v, .{}, writer);
            try writer.writeByte('}');
        },
        .bytes => |v| {
            try writer.writeAll("{\"bytes\":\"");
            for (v) |byte| try writer.print("{x:0>2}", .{byte});
            try writer.writeAll("\"}");
        },
    }
}

pub fn formatAlloc(allocator: std.mem.Allocator, value: Value) ![]u8 {
    var writer: std.Io.Writer.Allocating = .init(allocator);
    defer writer.deinit();
    try write(value, &writer.writer);
    return writer.toOwnedSlice();
}

/// The returned entity and its value own their memory.
pub fn parseEntity(allocator: std.mem.Allocator, input: std.json.Value) !Entity {
    if (input != .array or input.array.items.len != 2) return error.InvalidEntity;
    const domain = input.array.items[0];
    if (domain != .string) return error.InvalidEntityType;
    const value = try parse(allocator, input.array.items[1]);
    errdefer value.deinit(allocator);
    _ = try ek.encodedLen(domain.string, value);
    return .{ .type = try allocator.dupe(u8, domain.string), .value = value };
}

test "tagged JSON roundtrips every primitive without losing integer precision" {
    const allocator = std.testing.allocator;
    const values = [_]Value{
        .{ .boolean = true },                 .{ .boolean = false },
        .{ .integer = std.math.minInt(i64) }, .{ .integer = std.math.maxInt(i64) },
        .{ .float = -0.0 },                   .{ .float = -1.25 },
        .{ .float = 1.2345678901234567 },     .{ .float = std.math.floatMax(f64) },
        .{ .float = std.math.floatMin(f64) }, .{ .string = "hello\n\"world\"\x00" },
        .{ .string = "" },                    .{ .bytes = &.{ 0, 255, 128, 34 } },
        .{ .bytes = "" },
    };
    for (values) |value| {
        const text = try formatAlloc(allocator, value);
        defer allocator.free(text);
        const restored = try parseText(allocator, text);
        defer restored.deinit(allocator);
        try std.testing.expect(value.eql(restored));
    }
}

test "string shorthand and integer forms preserve identity" {
    const allocator = std.testing.allocator;
    const string = try parseText(allocator, "\"1\"");
    defer string.deinit(allocator);
    const integer = try parseText(allocator, "{\"integer\":9223372036854775807}");
    defer integer.deinit(allocator);
    try std.testing.expectEqual(std.math.maxInt(i64), integer.integer);
    try std.testing.expect(!string.eql(.{ .integer = 1 }));
    try std.testing.expectEqualStrings("1", string.string);
}

test "malformed or lossy JSON values are rejected" {
    const allocator = std.testing.allocator;
    const cases = [_][]const u8{
        "null",                              "1",                                "true",                          "{}",                   "{\"integer\":1.0}",
        "{\"integer\":9223372036854775808}", "{\"integer\":\"01\"}",             "{\"integer\":\"+1\"}",          "{\"integer\":\"-0\"}", "{\"float\":1e9999}",
        "{\"float\":\"NaN\"}",               "{\"boolean\":1}",                  "{\"bytes\":\"0\"}",             "{\"bytes\":\"gg\"}",   "{\"string\":1}",
        "{\"uuid\":\"x\"}",                  "{\"integer\":1,\"string\":\"1\"}", "{\"integer\":1,\"integer\":2}",
    };
    for (cases) |text| {
        if (parseText(allocator, text)) |value| {
            value.deinit(allocator);
            return error.InvalidValueAccepted;
        } else |_| {}
    }
}

test "entity parser requires exactly a domain and a value" {
    const allocator = std.testing.allocator;
    const cases = [_][]const u8{ "[]", "[\"author\"]", "[\"author\",\"Homer\",1]", "[1,\"Homer\"]", "[\"\",\"Homer\"]", "[\"a\\u0000b\",\"x\"]" };
    for (cases) |text| {
        const parsed = try std.json.parseFromSlice(std.json.Value, allocator, text, .{});
        defer parsed.deinit();
        if (parseEntity(allocator, parsed.value)) |entity| {
            entity.deinit(allocator);
            return error.InvalidEntityAccepted;
        } else |_| {}
    }
}

test "float JSON preserves bit patterns and never becomes an integer value" {
    const allocator = std.testing.allocator;
    const patterns = [_]u64{
        0,                     1,                     0x000f_ffff_ffff_ffff,
        0x0010_0000_0000_0000, 0x3fef_ffff_ffff_ffff, 0x3ff0_0000_0000_0000,
        0x3ff0_0000_0000_0001, 0x7fef_ffff_ffff_ffff, 0x8000_0000_0000_0000,
        0x8000_0000_0000_0001, 0xbff0_0000_0000_0001, 0xffef_ffff_ffff_ffff,
    };
    for (patterns) |bits| {
        const value = Value{ .float = @bitCast(bits) };
        const text = try formatAlloc(allocator, value);
        defer allocator.free(text);
        const restored = try parseText(allocator, text);
        defer restored.deinit(allocator);
        try std.testing.expect(restored == .float);
        const expected_bits = if (value.float == 0) @as(u64, 0) else bits;
        try std.testing.expectEqual(expected_bits, @as(u64, @bitCast(restored.float)));
        try std.testing.expect(!restored.eql(.{ .integer = 1 }));
    }
}
