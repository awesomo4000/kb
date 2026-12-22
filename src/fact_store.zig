const std = @import("std");
const lmdb = @import("lmdb");
const Fact = @import("fact.zig").Fact;
const Entity = @import("fact.zig").Entity;
const ek = @import("entity_key.zig");
const Value = ek.Value;

/// Hypergraph fact store backed by LMDB.
///
/// LMDB databases (all indices use DUPSORT for O(log n) insert):
/// - facts: fact_id -> packed fact record
/// - by_entity: entity_key -> fact_id (DUPSORT)
/// - fact_edges: fact_id -> entity_key (DUPSORT)
/// - entity_list: domain -> encoded entity key (DUPSORT)
pub const FactStore = struct {
    env: lmdb.Environment,
    allocator: std.mem.Allocator,
    max_fact_bytes: usize,

    const Self = @This();
    pub const format_key = "\x00kb-format";
    pub const format_version = "KB\x00\x01";

    pub const Options = struct {
        path: [:0]const u8,
        map_size: usize = 10 * 1024 * 1024 * 1024, // 10 GB default
        /// Skip fsync on commit. Faster but risks data loss on power failure.
        /// Safe to use for ingest-heavy workloads where data can be re-ingested.
        no_sync: bool = false,
        /// Maximum serialized record size accepted on reads/writes; indexes have a separate LMDB limit.
        max_fact_bytes: usize = 16 * 1024 * 1024,
    };

    pub fn open(allocator: std.mem.Allocator, io: std.Io, options: Options) !Self {
        // Create directory if it doesn't exist
        std.Io.Dir.createDirAbsolute(io, options.path, .default_dir) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => return err,
        };

        const env = try lmdb.Environment.init(options.path, .{
            .map_size = options.map_size,
            .max_dbs = 8,
            .no_sync = options.no_sync,
        });

        errdefer env.deinit();
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        {
            errdefer txn.abort();
            const is_new = if (try txn.get(format_key)) |version| blk: {
                if (!std.mem.eql(u8, version, format_version)) return error.UnsupportedStorageVersion;
                break :blk false;
            } else blk: {
                // An unversioned nonempty environment is legacy or foreign data.
                var cursor = try txn.cursor();
                defer cursor.deinit();
                if (try cursor.goToFirst() != null) return error.UnsupportedStorageVersion;
                try txn.set(format_key, format_version);
                break :blk true;
            };
            _ = try txn.database("facts", .{ .create = is_new });
            _ = try txn.database("by_entity", .{ .dup_sort = true, .create = is_new });
            _ = try txn.database("fact_edges", .{ .dup_sort = true, .create = is_new });
            _ = try txn.database("entity_list", .{ .dup_sort = true, .create = is_new });
        }
        try txn.commit();

        return Self{
            .env = env,
            .allocator = allocator,
            .max_fact_bytes = options.max_fact_bytes,
        };
    }

    pub fn close(self: *Self) void {
        self.env.deinit();
    }

    /// Maximum encoded domain + tag + value size supported by the indexes.
    pub fn maxEntityKeySize(self: *const Self) usize {
        return self.env.maxKeySize();
    }

    fn validateEntity(self: *const Self, entity: Entity) !void {
        if (try ek.encodedLen(entity.type, entity.value) > self.maxEntityKeySize()) return error.EntityKeyTooLarge;
    }

    /// A fact to be added (for batch operations).
    pub const FactInput = struct {
        entities: []const Entity,
        source: ?[]const u8,
    };

    /// Add a fact to the store. Returns the assigned fact ID.
    pub fn addFact(self: *Self, entities: []const Entity, source: ?[]const u8) !u64 {
        const ids = try self.addFacts(&.{FactInput{ .entities = entities, .source = source }});
        defer self.allocator.free(ids);
        return ids[0];
    }

    /// Add multiple facts in a single transaction. Returns assigned fact IDs.
    /// Much faster than calling addFact repeatedly due to amortized transaction overhead.
    pub fn addFacts(self: *Self, facts: []const FactInput) ![]u64 {
        if (facts.len == 0) return &[_]u64{};

        const txn = try self.env.transaction(.{ .mode = .ReadWrite });
        var txn_live = true;
        defer if (txn_live) txn.abort();

        // Open databases - indices use DUPSORT for efficient multi-value storage
        const facts_db = try txn.database("facts", .{ .create = true });
        const by_entity_db = try txn.database("by_entity", .{ .dup_sort = true, .create = true });
        const fact_edges_db = try txn.database("fact_edges", .{ .dup_sort = true, .create = true });
        const entity_list_db = try txn.database("entity_list", .{ .dup_sort = true, .create = true });

        // Allocate IDs under the LMDB writer lock, including after reopen.
        // Big-endian keys sort numerically, so the last key is the highest ID.
        const first_id = blk: {
            var cursor = try facts_db.cursor();
            defer cursor.deinit();
            const last_key = try cursor.goToLast() orelse break :blk @as(u64, 1);
            if (last_key.len != 8) return error.InvalidFactId;
            break :blk std.math.add(u64, decodeU64(last_key), 1) catch return error.FactIdExhausted;
        };
        _ = std.math.add(u64, first_id, facts.len - 1) catch return error.FactIdExhausted;

        // Allocate result array
        const ids = try self.allocator.alloc(u64, facts.len);
        errdefer self.allocator.free(ids);

        for (facts, 0..) |input, i| {
            const fact_id = first_id + i;
            ids[i] = fact_id;

            // Create and serialize the fact
            const fact = Fact{
                .id = fact_id,
                .entities = input.entities,
                .source = input.source,
            };
            const fact_size = try fact.serializedSize();
            if (fact_size > self.max_fact_bytes) return error.FactTooLarge;
            for (input.entities) |entity| try self.validateEntity(entity);
            const fact_buf = try self.allocator.alloc(u8, fact_size);
            defer self.allocator.free(fact_buf);
            const fact_data = try fact.serialize(fact_buf);

            // Store the fact record
            try facts_db.set(&encodeU64(fact_id), fact_data);

            const fact_id_bytes = encodeU64(fact_id);

            // Index by each entity - DUPSORT means set() adds a value, doesn't replace
            for (input.entities) |entity| {
                const key = try entity.toKey(self.allocator);
                defer self.allocator.free(key);

                // Add fact_id to by_entity index (DUPSORT: adds to existing key)
                try by_entity_db.set(key, &fact_id_bytes);

                // Add entity_key to fact_edges (DUPSORT: adds to existing key)
                try fact_edges_db.set(&fact_id_bytes, key);

                // Add entity id to entity_list (DUPSORT: adds to existing key)
                try entity_list_db.set(entity.type, key);
            }
        }

        txn_live = false; // LMDB consumes the transaction even if commit fails.
        try txn.commit();
        return ids;
    }

    /// Get a fact by ID. Caller owns the returned Fact and must call deinit.
    pub fn getFact(self: *Self, fact_id: u64, allocator: std.mem.Allocator) !?Fact {
        const txn = try self.env.transaction(.{ .mode = .ReadOnly });
        defer txn.abort();

        const facts_db = try txn.database("facts", .{});
        const data = try facts_db.get(&encodeU64(fact_id)) orelse return null;

        if (data.len > self.max_fact_bytes) return error.FactTooLarge;
        const fact = try Fact.deserialize(data, allocator);
        errdefer fact.deinit(allocator);
        if (fact.id != fact_id) return error.InvalidFactId;
        return fact;
    }

    /// Query facts by entity. Returns array of fact IDs.
    pub fn getFactsByEntity(self: *Self, entity: Entity, allocator: std.mem.Allocator) ![]u64 {
        const txn = try self.env.transaction(.{ .mode = .ReadOnly });
        defer txn.abort();

        const by_entity_db = try txn.database("by_entity", .{ .dup_sort = true });

        // Build entity key
        try self.validateEntity(entity);
        const key = try entity.toKey(allocator);
        defer allocator.free(key);

        // Use cursor to iterate all values for this key
        var cursor = try by_entity_db.cursor();
        defer cursor.deinit();

        var ids: std.ArrayList(u64) = .empty;
        errdefer ids.deinit(allocator);

        // Seek to key, get first value
        var value = try cursor.goToKeyValue(key);
        while (value) |v| {
            if (v.len != 8) return error.InvalidFactId;
            try ids.append(allocator, decodeU64(v));
            value = try cursor.goToNextDup();
        }

        return ids.toOwnedSlice(allocator);
    }

    /// List owned typed values for a domain. Deinit each value, then free the slice.
    pub fn listEntities(self: *Self, entity_type: []const u8, allocator: std.mem.Allocator) ![]Value {
        const txn = try self.env.transaction(.{ .mode = .ReadOnly });
        defer txn.abort();

        const entity_list_db = try txn.database("entity_list", .{ .dup_sort = true });

        var cursor = try entity_list_db.cursor();
        defer cursor.deinit();

        var entities: std.ArrayList(Value) = .empty;
        errdefer {
            for (entities.items) |value| value.deinit(allocator);
            entities.deinit(allocator);
        }

        // Seek to entity type, iterate all values (entity IDs)
        var value = try cursor.goToKeyValue(entity_type);
        while (value) |v| {
            const key = try ek.fromBytes(v);
            if (!std.mem.eql(u8, entity_type, key.entityType())) return error.InvalidData;
            try appendOwnedValue(&entities, allocator, key.value());
            value = try cursor.goToNextDup();
        }

        return entities.toOwnedSlice(allocator);
    }

    /// List all entity types.
    pub fn listEntityTypes(self: *Self, allocator: std.mem.Allocator) ![][]const u8 {
        const txn = try self.env.transaction(.{ .mode = .ReadOnly });
        defer txn.abort();

        const entity_list_db = try txn.database("entity_list", .{ .dup_sort = true });

        var types: std.ArrayList([]const u8) = .empty;
        errdefer {
            for (types.items) |t| allocator.free(t);
            types.deinit(allocator);
        }

        var cursor = try entity_list_db.cursor();
        defer cursor.deinit();

        // Get first entry
        _ = try cursor.goToFirst() orelse return types.toOwnedSlice(allocator);
        const first_entry = try cursor.getCurrentEntry();
        try appendOwnedString(&types, allocator, first_entry.key);

        // Iterate unique keys only (skip duplicates)
        while (try cursor.goToNextNoDup()) |entry| {
            try appendOwnedString(&types, allocator, entry.key);
        }

        return types.toOwnedSlice(allocator);
    }
};

fn appendOwnedValue(list: *std.ArrayList(Value), allocator: std.mem.Allocator, value: Value) !void {
    const copy = try value.clone(allocator);
    errdefer copy.deinit(allocator);
    try list.append(allocator, copy);
}

fn appendOwnedString(list: *std.ArrayList([]const u8), allocator: std.mem.Allocator, value: []const u8) !void {
    const copy = try allocator.dupe(u8, value);
    errdefer allocator.free(copy);
    try list.append(allocator, copy);
}

fn encodeU64(val: u64) [8]u8 {
    return std.mem.toBytes(std.mem.nativeToBig(u64, val));
}

fn decodeU64(bytes: []const u8) u64 {
    if (bytes.len < 8) return 0;
    return std.mem.bigToNative(u64, std.mem.bytesToValue(u64, bytes[0..8]));
}

test "entity key encoding" {
    const allocator = std.testing.allocator;
    const entity = Entity.string("author", "homer");
    const key = try entity.toKey(allocator);
    defer allocator.free(key);
    const decoded = try ek.fromBytes(key);
    try std.testing.expectEqualStrings("author", decoded.entityType());
    try std.testing.expectEqualStrings("homer", decoded.value().string);
}

test "u64 encoding roundtrip" {
    const val: u64 = 12345678901234;
    const encoded = encodeU64(val);
    const decoded = decodeU64(&encoded);
    try std.testing.expectEqual(val, decoded);
}
