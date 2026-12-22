const std = @import("std");

/// Primitive tags in the versioned storage format. Their order defines the
/// ordering between otherwise incomparable primitive types.
pub const ValueType = enum(u8) {
    boolean = 1,
    integer = 2,
    float = 3,
    string = 4,
    bytes = 5,

    pub fn fixedLen(self: ValueType) ?usize {
        return switch (self) {
            .boolean => 1,
            .integer, .float => 8,
            .string, .bytes => null,
        };
    }
};

/// Primitive values supplied by an application. Slices are borrowed unless
/// obtained from clone(). Domain labels and primitive types are independent.
/// Equality never coerces between types. Floats must be finite; both signs of
/// zero denote the same value and are stored as positive zero.
pub const Value = union(ValueType) {
    boolean: bool,
    integer: i64,
    float: f64,
    string: []const u8,
    bytes: []const u8,

    pub fn valueType(self: Value) ValueType {
        return switch (self) {
            .boolean => .boolean,
            .integer => .integer,
            .float => .float,
            .string => .string,
            .bytes => .bytes,
        };
    }

    pub fn validate(self: Value) !void {
        switch (self) {
            .float => |v| if (!std.math.isFinite(v)) return error.NonFiniteFloat,
            .string => |v| if (!std.unicode.utf8ValidateSlice(v)) return error.InvalidUtf8,
            .boolean, .integer, .bytes => {},
        }
    }

    /// Validate and canonicalize without allocating; slice values stay borrowed.
    pub fn normalized(self: Value) !Value {
        try self.validate();
        return switch (self) {
            .float => |v| .{ .float = if (v == 0) 0 else v },
            else => self,
        };
    }

    pub fn eql(self: Value, other: Value) bool {
        if (self.valueType() != other.valueType()) return false;
        return switch (self) {
            .boolean => |v| v == other.boolean,
            .integer => |v| v == other.integer,
            .float => |v| std.math.isFinite(v) and v == other.float,
            .string => |v| std.mem.eql(u8, v, other.string),
            .bytes => |v| std.mem.eql(u8, v, other.bytes),
        };
    }

    /// Return an owned, validated copy. Caller must call deinit().
    pub fn clone(self: Value, allocator: std.mem.Allocator) !Value {
        const canonical = try self.normalized();
        return switch (canonical) {
            .string => |v| .{ .string = try allocator.dupe(u8, v) },
            .bytes => |v| .{ .bytes = try allocator.dupe(u8, v) },
            else => canonical,
        };
    }

    /// Release a value obtained from clone(); never call on a borrowed value.
    pub fn deinit(self: Value, allocator: std.mem.Allocator) void {
        switch (self) {
            .string => |v| allocator.free(v),
            .bytes => |v| allocator.free(v),
            .boolean, .integer, .float => {},
        }
    }
};

/// Validated encoded entity identity: UTF-8 domain, NUL, primitive tag, value.
/// All bytes are borrowed. Construct via encode() or fromBytes(), not a struct
/// literal. Within one domain/type, byte ordering is value ordering.
pub const EntityKey = struct {
    raw: []const u8,

    pub fn entityType(self: EntityKey) []const u8 {
        return self.raw[0..separator(self.raw)];
    }

    pub fn valueType(self: EntityKey) ValueType {
        return @fromBackingInt(@intCast(self.raw[separator(self.raw) + 1]));
    }

    /// Decode without allocation; string and byte slices borrow the key.
    pub fn value(self: EntityKey) Value {
        const payload = self.raw[separator(self.raw) + 2 ..];
        return switch (self.valueType()) {
            .boolean => .{ .boolean = payload[0] == 1 },
            .integer => .{ .integer = @bitCast(readU64(payload) ^ sign_bit) },
            .float => .{ .float = decodeFloat(readU64(payload)) },
            .string => .{ .string = payload },
            .bytes => .{ .bytes = payload },
        };
    }

    pub fn asBytes(self: EntityKey) []const u8 {
        return self.raw;
    }
};

/// Validate an entity domain and value and return the required buffer length.
/// This function does not impose a database-specific index size limit.
pub fn encodedLen(entity_type: []const u8, val: Value) !usize {
    try validateEntityType(entity_type);
    try val.validate();
    const payload_len: usize = switch (val) {
        .boolean => 1,
        .integer, .float => 8,
        .string => |v| v.len,
        .bytes => |v| v.len,
    };
    const prefix_len = std.math.add(usize, entity_type.len, 2) catch return error.ValueTooLarge;
    return std.math.add(usize, prefix_len, payload_len) catch return error.ValueTooLarge;
}

/// Encode and canonicalize a value in caller-owned memory. No allocation.
pub fn encode(buf: []u8, entity_type: []const u8, val: Value) !EntityKey {
    const total_len = try encodedLen(entity_type, val);
    if (total_len > buf.len) return error.BufferTooSmall;
    const canonical = try val.normalized();
    @memcpy(buf[0..entity_type.len], entity_type);
    buf[entity_type.len] = 0;
    buf[entity_type.len + 1] = @backingInt(canonical.valueType());
    const payload = buf[entity_type.len + 2 .. total_len];
    switch (canonical) {
        .boolean => |v| payload[0] = @intFromBool(v),
        .integer => |v| writeU64(payload, @as(u64, @bitCast(v)) ^ sign_bit),
        .float => |v| {
            const bits: u64 = @bitCast(v);
            writeU64(payload, if (bits & sign_bit != 0) ~bits else bits ^ sign_bit);
        },
        .string => |v| @memcpy(payload, v),
        .bytes => |v| @memcpy(payload, v),
    }
    return .{ .raw = buf[0..total_len] };
}

pub fn encodeString(buf: []u8, entity_type: []const u8, value: []const u8) !EntityKey {
    return encode(buf, entity_type, .{ .string = value });
}

/// Validate an encoded identity, including canonical float and Boolean forms.
/// Unknown tags, invalid UTF-8, non-finite floats, and negative zero are rejected.
pub fn fromBytes(raw: []const u8) !EntityKey {
    const sep = std.mem.indexOfScalar(u8, raw, 0) orelse return error.InvalidKey;
    if (sep + 1 >= raw.len) return error.InvalidKey;
    validateEntityType(raw[0..sep]) catch return error.InvalidKey;
    const tag = std.enums.fromInt(ValueType, raw[sep + 1]) orelse return error.InvalidKey;
    const payload = raw[sep + 2 ..];
    if (tag.fixedLen()) |expected| {
        if (payload.len != expected) return error.InvalidKey;
    }
    switch (tag) {
        .boolean => if (payload[0] > 1) return error.InvalidKey,
        .float => {
            const v = decodeFloat(readU64(payload));
            if (!std.math.isFinite(v) or @as(u64, @bitCast(v)) == sign_bit) return error.InvalidKey;
        },
        .string => if (!std.unicode.utf8ValidateSlice(payload)) return error.InvalidKey,
        .integer, .bytes => {},
    }
    return .{ .raw = raw };
}

/// Compare only primitive values; domain labels are deliberately ignored.
/// Same-type values use natural order; different types use primitive tag order.
/// Compare complete asBytes() slices when ordering full entity identities.
pub fn compareValues(a: EntityKey, b: EntityKey) std.math.Order {
    return std.mem.order(u8, a.raw[separator(a.raw) + 1 ..], b.raw[separator(b.raw) + 1 ..]);
}

const sign_bit: u64 = @as(u64, 1) << 63;

fn validateEntityType(entity_type: []const u8) !void {
    if (entity_type.len == 0 or std.mem.indexOfScalar(u8, entity_type, 0) != null or
        !std.unicode.utf8ValidateSlice(entity_type)) return error.InvalidEntityType;
}

fn separator(raw: []const u8) usize {
    return std.mem.indexOfScalar(u8, raw, 0).?;
}

fn readU64(bytes: []const u8) u64 {
    return std.mem.readInt(u64, bytes[0..8], .big);
}

fn writeU64(bytes: []u8, value: u64) void {
    std.mem.writeInt(u64, bytes[0..8], value, .big);
}

fn decodeFloat(ordered: u64) f64 {
    return @bitCast(if (ordered & sign_bit != 0) ordered ^ sign_bit else ~ordered);
}

const expect = std.testing.expect;
const expectEqual = std.testing.expectEqual;
const expectEqualStrings = std.testing.expectEqualStrings;
const expectEqualSlices = std.testing.expectEqualSlices;
const expectError = std.testing.expectError;

fn expectRoundtrip(value: Value) !void {
    var buf: [256]u8 = undefined;
    const encoded = try encode(&buf, "value", value);
    try expectEqual(try encodedLen("value", value), encoded.raw.len);
    const decoded = try fromBytes(encoded.raw);
    try expectEqualStrings("value", decoded.entityType());
    try expectEqual(value.valueType(), decoded.valueType());
    try expect(value.eql(decoded.value()));
}

test "five primitives round-trip including empty and embedded-zero slices" {
    for ([_]Value{
        .{ .boolean = false },                .{ .boolean = true },
        .{ .integer = std.math.minInt(i64) }, .{ .integer = std.math.maxInt(i64) },
        .{ .integer = -1 },                   .{ .integer = 0 },
        .{ .integer = 1 },                    .{ .float = -1.5 },
        .{ .float = 0 },                      .{ .float = 1.5 },
        .{ .string = "" },                    .{ .string = "Homer" },
        .{ .string = "α\x00β" },
        .{ .bytes = "" },                     .{ .bytes = "\x00\xff\x80" },
    }) |value| try expectRoundtrip(value);
}

test "integer encoding preserves signed numeric order at boundaries" {
    const values = [_]i64{ std.math.minInt(i64), -256, -1, 0, 1, 255, 256, std.math.maxInt(i64) };
    var bufs: [values.len][32]u8 = undefined;
    var keys: [values.len]EntityKey = undefined;
    for (values, 0..) |v, i| keys[i] = try encode(&bufs[i], "number", .{ .integer = v });
    for (1..values.len) |i| {
        try expectEqual(std.math.Order.lt, std.mem.order(u8, keys[i - 1].raw, keys[i].raw));
        try expectEqual(std.math.Order.lt, compareValues(keys[i - 1], keys[i]));
    }
}

test "float encoding preserves order including subnormals and finite extremes" {
    const largest: f64 = @bitCast(@as(u64, 0x7fefffffffffffff));
    const smallest: f64 = @bitCast(@as(u64, 1));
    const values = [_]f64{ -largest, -1000.5, -1, -smallest, 0, smallest, 1, 1000.5, largest };
    var bufs: [values.len][32]u8 = undefined;
    var keys: [values.len]EntityKey = undefined;
    for (values, 0..) |v, i| {
        try expectRoundtrip(.{ .float = v });
        keys[i] = try encode(&bufs[i], "number", .{ .float = v });
    }
    for (1..values.len) |i| try expectEqual(std.math.Order.lt, std.mem.order(u8, keys[i - 1].raw, keys[i].raw));
}

test "negative zero normalizes in values clones and keys" {
    const negative_zero = Value{ .float = @bitCast(sign_bit) };
    const normalized = try negative_zero.normalized();
    try expectEqual(@as(u64, 0), @as(u64, @bitCast(normalized.float)));
    try expect(negative_zero.eql(.{ .float = 0 }));
    const cloned = try negative_zero.clone(std.testing.allocator);
    defer cloned.deinit(std.testing.allocator);
    try expectEqual(@as(u64, 0), @as(u64, @bitCast(cloned.float)));
    var negative_buf: [32]u8 = undefined;
    var positive_buf: [32]u8 = undefined;
    const negative = try encode(&negative_buf, "v", negative_zero);
    const positive = try encode(&positive_buf, "v", .{ .float = 0 });
    try expectEqualSlices(u8, positive.raw, negative.raw);
}

test "non-finite values are rejected before encoding or cloning" {
    var buf: [32]u8 = undefined;
    for ([_]f64{ std.math.inf(f64), -std.math.inf(f64), std.math.nan(f64) }) |v| {
        const value = Value{ .float = v };
        try expectError(error.NonFiniteFloat, value.validate());
        try expectError(error.NonFiniteFloat, value.normalized());
        try expectError(error.NonFiniteFloat, encodedLen("v", value));
        try expectError(error.NonFiniteFloat, encode(&buf, "v", value));
        try expectError(error.NonFiniteFloat, value.clone(std.testing.allocator));
        try expect(!value.eql(value));
    }
}

test "UTF-8 strings validate while bytes remain arbitrary" {
    var buf: [32]u8 = undefined;
    try expectError(error.InvalidUtf8, encodeString(&buf, "v", "\xff"));
    try expectError(error.InvalidUtf8, Value.normalized(.{ .string = "\xc0\x80" }));
    try expectError(error.InvalidUtf8, Value.clone(.{ .string = "\xed\xa0\x80" }, std.testing.allocator));
    try expectRoundtrip(.{ .bytes = "\xc0\x80\xff" });
    try expectRoundtrip(.{ .string = "\xf0\x9f\x90\x88" });
}

test "domain labels must be nonempty UTF-8 without NUL" {
    var buf: [64]u8 = undefined;
    for ([_][]const u8{ "", "a\x00b", "\xff" }) |domain| {
        try expectError(error.InvalidEntityType, encodedLen(domain, .{ .integer = 1 }));
        try expectError(error.InvalidEntityType, encodeString(&buf, domain, "x"));
    }
    const key = try encodeString(&buf, "著者", "Homer");
    try expectEqualStrings("著者", (try fromBytes(key.raw)).entityType());
}

test "primitive types and entity domains do not alias" {
    const values = [_]Value{ .{ .boolean = true }, .{ .integer = 1 }, .{ .float = 1 }, .{ .string = "1" }, .{ .bytes = "1" } };
    var bufs: [values.len][32]u8 = undefined;
    var keys: [values.len]EntityKey = undefined;
    for (values, 0..) |v, i| keys[i] = try encode(&bufs[i], "v", v);
    for (values, 0..) |v, i| {
        for (values, 0..) |other, j| {
            try expectEqual(i == j, v.eql(other));
            try expectEqual(i == j, std.mem.eql(u8, keys[i].raw, keys[j].raw));
        }
        if (i > 0) try expectEqual(std.math.Order.lt, compareValues(keys[i - 1], keys[i]));
    }
    var other_buf: [32]u8 = undefined;
    const other = try encode(&other_buf, "other", values[0]);
    try expect(!std.mem.eql(u8, keys[0].raw, other.raw));
    try expectEqual(std.math.Order.eq, compareValues(keys[0], other));
}

test "slice encodings use byte ordering without normalization" {
    var a_buf: [64]u8 = undefined;
    var b_buf: [64]u8 = undefined;
    const a = try encodeString(&a_buf, "x", "Amy");
    const b = try encodeString(&b_buf, "x", "Homer");
    try expectEqual(std.math.Order.lt, std.mem.order(u8, a.raw, b.raw));
    try expect(!Value.eql(.{ .string = "é" }, .{ .string = "e\xcc\x81" }));
    const byte_a = try encode(&a_buf, "x", .{ .bytes = "\x00" });
    const byte_b = try encode(&b_buf, "x", .{ .bytes = "\x00\xff" });
    try expectEqual(std.math.Order.lt, compareValues(byte_a, byte_b));
}

test "decoder rejects missing delimiters tags and malformed payloads" {
    for ([_][]const u8{
        "",                  "domain",    "domain\x00",                            "\x00\x04x",                                     "\xff\x00\x04x",
        "x\x00\x00",         "x\x00\x06", "x\x00\xff",                             "x\x00\x01",                                     "x\x00\x01\x02",
        "x\x00\x01\x00\x00", "x\x00\x02", "x\x00\x02\x00\x00\x00\x00\x00\x00\x00", "x\x00\x02\x00\x00\x00\x00\x00\x00\x00\x00\x00", "x\x00\x03",
        "x\x00\x04\xff",
    }) |raw| try expectError(error.InvalidKey, fromBytes(raw));
}

test "decoder rejects noncanonical zero and non-finite float encodings" {
    var buf: [11]u8 = undefined;
    @memcpy(buf[0..3], "x\x00\x03");
    for ([_]u64{ sign_bit, 0x7ff0000000000000, 0xfff0000000000000, 0x7ff8000000000001, 0x7ff0000000000001 }) |bits| {
        writeU64(buf[3..], if (bits & sign_bit != 0) ~bits else bits ^ sign_bit);
        try expectError(error.InvalidKey, fromBytes(&buf));
    }
}

test "encode respects exact buffer capacity" {
    var buf: [16]u8 = undefined;
    const required = try encodedLen("author", .{ .string = "Homer" });
    try expectError(error.BufferTooSmall, encodeString(buf[0 .. required - 1], "author", "Homer"));
    const key = try encodeString(buf[0..required], "author", "Homer");
    try expectEqual(required, key.raw.len);
}

fn cloneWithAllocator(allocator: std.mem.Allocator, value: Value) !void {
    const owned = try value.clone(allocator);
    defer owned.deinit(allocator);
    try expect(value.eql(owned));
}

test "clones own slices and clean up through allocation failures" {
    var input = [_]u8{ 'a', 0, 'b' };
    const owned = try Value.clone(.{ .string = &input }, std.testing.allocator);
    defer owned.deinit(std.testing.allocator);
    input[0] = 'z';
    try expectEqualSlices(u8, "a\x00b", owned.string);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, cloneWithAllocator, .{Value{ .string = "Homer" }});
    try std.testing.checkAllAllocationFailures(std.testing.allocator, cloneWithAllocator, .{Value{ .bytes = "\x00\xff" }});
}
