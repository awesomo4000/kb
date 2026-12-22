const std = @import("std");
const lmdb = @import("lmdb");
const Fact = @import("fact.zig").Fact;
const Entity = @import("fact.zig").Entity;
const ek = @import("entity_key.zig");
const Value = ek.Value;
const snapshots = @import("read_snapshot.zig");
pub const ReadSnapshot = snapshots.ReadSnapshot;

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
    databases: snapshots.DatabaseIds,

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
            .no_tls = true,
        });

        errdefer env.deinit();
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        var databases: snapshots.DatabaseIds = undefined;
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
            databases = .{
                .facts = (try txn.database("facts", .{ .create = is_new })).dbi,
                .by_entity = (try txn.database("by_entity", .{ .dup_sort = true, .create = is_new })).dbi,
                .fact_edges = (try txn.database("fact_edges", .{ .dup_sort = true, .create = is_new })).dbi,
                .entity_list = (try txn.database("entity_list", .{ .dup_sort = true, .create = is_new })).dbi,
            };
        }
        try txn.commit();

        return Self{
            .env = env,
            .allocator = allocator,
            .max_fact_bytes = options.max_fact_bytes,
            .databases = databases,
        };
    }

    /// Close after all snapshots and their iterators have been deinitialized.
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

        // Bind committed handles to this transaction without reopening DBIs.
        const facts_db = lmdb.Database{ .txn = txn, .dbi = self.databases.facts };
        const by_entity_db = lmdb.Database{ .txn = txn, .dbi = self.databases.by_entity };
        const fact_edges_db = lmdb.Database{ .txn = txn, .dbi = self.databases.fact_edges };
        const entity_list_db = lmdb.Database{ .txn = txn, .dbi = self.databases.entity_list };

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

    /// Open a consistent read view. The store must outlive the snapshot.
    /// Separate snapshots and writes may run concurrently with a thread-safe
    /// allocator. Never share one snapshot/iterator between simultaneous calls.
    pub fn snapshot(self: *const Self) !ReadSnapshot {
        return .{
            .txn = try self.env.transaction(.{ .mode = .ReadOnly }),
            .databases = self.databases,
            .max_fact_bytes = self.max_fact_bytes,
            .max_entity_key_size = self.maxEntityKeySize(),
        };
    }

    /// One-call snapshot convenience. Returned facts own their data.
    pub fn getFact(self: *Self, fact_id: u64, allocator: std.mem.Allocator) !?Fact {
        var view = try self.snapshot();
        defer view.deinit();
        return view.getFact(fact_id, allocator);
    }

    /// Materialize matching IDs from one snapshot. Caller frees the slice.
    pub fn getFactsByEntity(self: *Self, entity: Entity, allocator: std.mem.Allocator) ![]u64 {
        var view = try self.snapshot();
        defer view.deinit();
        return view.getFactsByEntity(entity, allocator);
    }

    /// Materialize typed values from one snapshot. Deinit each, then free slice.
    pub fn listEntities(self: *Self, entity_type: []const u8, allocator: std.mem.Allocator) ![]Value {
        var view = try self.snapshot();
        defer view.deinit();
        return view.listEntities(entity_type, allocator);
    }

    /// Materialize domain labels from one snapshot. Free each string and slice.
    pub fn listEntityTypes(self: *Self, allocator: std.mem.Allocator) ![][]const u8 {
        var view = try self.snapshot();
        defer view.deinit();
        return view.listEntityTypes(allocator);
    }
};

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
