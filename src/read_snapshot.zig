const std = @import("std");
const lmdb = @import("lmdb");
const Fact = @import("fact.zig").Fact;
const Entity = @import("fact.zig").Entity;
const ek = @import("entity_key.zig");
const Value = ek.Value;

/// Named database handles initialized and committed once by FactStore.open().
/// Handles belong to the environment; constructing Database with a transaction
/// does not reopen a named database or mutate LMDB's handle registry.
pub const DatabaseIds = struct {
    facts: lmdb.Database.DBI,
    by_entity: lmdb.Database.DBI,
    fact_edges: lmdb.Database.DBI,
    entity_list: lmdb.Database.DBI,
};

/// A consistent read view of all facts and indexes at snapshot creation.
/// The store must outlive this snapshot, and all iterators must be deinitialized
/// before the snapshot. This is an owning handle: do not copy it or use it
/// concurrently. Separate snapshots may be used on the same or different
/// threads while the store accepts writes. Returned facts/values are owned.
pub const ReadSnapshot = struct {
    txn: ?lmdb.Transaction,
    databases: DatabaseIds,
    max_fact_bytes: usize,
    max_entity_key_size: usize,

    pub fn deinit(self: *ReadSnapshot) void {
        if (self.txn) |txn| txn.abort();
        self.txn = null;
    }

    fn database(self: *const ReadSnapshot, dbi: lmdb.Database.DBI) !lmdb.Database {
        return .{ .txn = self.txn orelse return error.SnapshotClosed, .dbi = dbi };
    }

    pub fn getFact(self: *const ReadSnapshot, id: u64, allocator: std.mem.Allocator) !?Fact {
        const db = try self.database(self.databases.facts);
        var key: [8]u8 = undefined;
        std.mem.writeInt(u64, &key, id, .big);
        const data = try db.get(&key) orelse return null;
        return try decodeFact(id, data, self.max_fact_bytes, allocator);
    }

    /// Stream records in increasing fact-ID order. No facts are materialized
    /// until next() is called. The iterator borrows this snapshot transaction.
    pub fn facts(self: *const ReadSnapshot) !FactIterator {
        const db = try self.database(self.databases.facts);
        return .{ .cursor = try db.cursor(), .max_fact_bytes = self.max_fact_bytes };
    }

    /// Stream IDs of facts containing an exact domain/type/value identity.
    /// The temporary encoded lookup key is released before this method returns.
    pub fn factsByEntity(self: *const ReadSnapshot, entity: Entity, allocator: std.mem.Allocator) !FactIdIterator {
        const db = try self.database(self.databases.by_entity);
        if (try ek.encodedLen(entity.type, entity.value) > self.max_entity_key_size) return error.EntityKeyTooLarge;
        const key = try entity.toKey(allocator);
        defer allocator.free(key);
        var cursor = try db.cursor();
        errdefer cursor.deinit();
        const first = try cursor.goToKeyValue(key);
        return .{ .cursor = cursor, .done = first == null };
    }

    /// Stream the distinct typed values in a domain, ordered by primitive tag
    /// then value. The iterator owns a copy of the domain for validation.
    pub fn entities(self: *const ReadSnapshot, domain: []const u8, allocator: std.mem.Allocator) !ValueIterator {
        const db = try self.database(self.databases.entity_list);
        if (try ek.encodedLen(domain, .{ .bytes = "" }) > self.max_entity_key_size) return error.EntityKeyTooLarge;
        const owned_domain = try allocator.dupe(u8, domain);
        errdefer allocator.free(owned_domain);
        var cursor = try db.cursor();
        errdefer cursor.deinit();
        const first = try cursor.goToKeyValue(domain);
        return .{ .cursor = cursor, .domain = owned_domain, .allocator = allocator, .done = first == null };
    }

    /// Stream domain labels in byte order. Each next() result is owned.
    pub fn entityTypes(self: *const ReadSnapshot) !EntityTypeIterator {
        const db = try self.database(self.databases.entity_list);
        return .{ .cursor = try db.cursor() };
    }

    /// Materialize matching IDs from this snapshot. Caller frees the slice.
    pub fn getFactsByEntity(self: *const ReadSnapshot, entity: Entity, allocator: std.mem.Allocator) ![]u64 {
        var iter = try self.factsByEntity(entity, allocator);
        defer iter.deinit();
        var ids: std.ArrayList(u64) = .empty;
        errdefer ids.deinit(allocator);
        while (try iter.next()) |id| try ids.append(allocator, id);
        return ids.toOwnedSlice(allocator);
    }

    /// Materialize typed values. Deinit each value and free the returned slice.
    pub fn listEntities(self: *const ReadSnapshot, domain: []const u8, allocator: std.mem.Allocator) ![]Value {
        var iter = try self.entities(domain, allocator);
        defer iter.deinit();
        var values: std.ArrayList(Value) = .empty;
        errdefer {
            for (values.items) |value| value.deinit(allocator);
            values.deinit(allocator);
        }
        while (try iter.next(allocator)) |value| {
            errdefer value.deinit(allocator);
            try values.append(allocator, value);
        }
        return values.toOwnedSlice(allocator);
    }

    /// Materialize domain labels. Free each string and the returned slice.
    pub fn listEntityTypes(self: *const ReadSnapshot, allocator: std.mem.Allocator) ![][]const u8 {
        var iter = try self.entityTypes();
        defer iter.deinit();
        var domains: std.ArrayList([]const u8) = .empty;
        errdefer {
            for (domains.items) |domain| allocator.free(domain);
            domains.deinit(allocator);
        }
        while (try iter.next(allocator)) |domain| {
            errdefer allocator.free(domain);
            try domains.append(allocator, domain);
        }
        return domains.toOwnedSlice(allocator);
    }
};

/// Owning cursor borrowing its snapshot transaction. Close before the snapshot;
/// do not copy or use concurrently. An error terminates iteration. Results own
/// their data and remain valid after iterator, snapshot, and store close.
pub const FactIterator = struct {
    cursor: ?lmdb.Cursor,
    max_fact_bytes: usize,
    started: bool = false,
    done: bool = false,

    pub fn deinit(self: *FactIterator) void {
        if (self.cursor) |cursor| cursor.deinit();
        self.cursor = null;
    }

    pub fn next(self: *FactIterator, allocator: std.mem.Allocator) !?Fact {
        const cursor = self.cursor orelse return error.IteratorClosed;
        if (self.done) return null;
        errdefer self.done = true;
        const key = if (self.started) try cursor.goToNext() else try cursor.goToFirst();
        self.started = true;
        if (key == null) {
            self.done = true;
            return null;
        }
        const entry = try cursor.getCurrentEntry();
        return try decodeFact(try decodeId(entry.key), entry.value, self.max_fact_bytes, allocator);
    }
};

/// Owning cursor borrowing its snapshot. Errors terminate iteration; close it
/// before the snapshot. IDs are scalars and require no cleanup.
pub const FactIdIterator = struct {
    cursor: ?lmdb.Cursor,
    started: bool = false,
    done: bool = false,

    pub fn deinit(self: *FactIdIterator) void {
        if (self.cursor) |cursor| cursor.deinit();
        self.cursor = null;
    }

    pub fn next(self: *FactIdIterator) !?u64 {
        const cursor = self.cursor orelse return error.IteratorClosed;
        if (self.done) return null;
        errdefer self.done = true;
        const value = if (self.started) try cursor.goToNextDup() else try cursor.getCurrentValue();
        self.started = true;
        if (value) |bytes| return try decodeId(bytes);
        self.done = true;
        return null;
    }
};

/// Owning cursor and domain copy borrowing its snapshot. Close before snapshot;
/// no concurrent use or copying. Errors terminate iteration. Each value returned
/// by next() is owned and must be deinitialized by the caller.
pub const ValueIterator = struct {
    cursor: ?lmdb.Cursor,
    domain: []u8,
    allocator: std.mem.Allocator,
    started: bool = false,
    done: bool = false,

    pub fn deinit(self: *ValueIterator) void {
        if (self.cursor) |cursor| {
            cursor.deinit();
            self.allocator.free(self.domain);
        }
        self.cursor = null;
    }

    pub fn next(self: *ValueIterator, allocator: std.mem.Allocator) !?Value {
        const cursor = self.cursor orelse return error.IteratorClosed;
        if (self.done) return null;
        errdefer self.done = true;
        const value = if (self.started) try cursor.goToNextDup() else try cursor.getCurrentValue();
        self.started = true;
        if (value) |bytes| {
            const key = try ek.fromBytes(bytes);
            if (!std.mem.eql(u8, key.entityType(), self.domain)) return error.InvalidData;
            return try key.value().clone(allocator);
        }
        self.done = true;
        return null;
    }
};

/// Owning cursor borrowing its snapshot. Each next() result is an owned string;
/// free it with the allocator passed to next(). Errors terminate iteration.
pub const EntityTypeIterator = struct {
    cursor: ?lmdb.Cursor,
    started: bool = false,
    done: bool = false,

    pub fn deinit(self: *EntityTypeIterator) void {
        if (self.cursor) |cursor| cursor.deinit();
        self.cursor = null;
    }

    pub fn next(self: *EntityTypeIterator, allocator: std.mem.Allocator) !?[]u8 {
        const cursor = self.cursor orelse return error.IteratorClosed;
        if (self.done) return null;
        errdefer self.done = true;
        const key: ?[]const u8 = if (self.started) blk: {
            const entry = try cursor.goToNextNoDup() orelse break :blk null;
            break :blk entry.key;
        } else try cursor.goToFirst();
        self.started = true;
        if (key) |domain| {
            _ = try ek.encodedLen(domain, .{ .bytes = "" });
            return try allocator.dupe(u8, domain);
        }
        self.done = true;
        return null;
    }
};

fn decodeId(bytes: []const u8) !u64 {
    if (bytes.len != 8) return error.InvalidFactId;
    return std.mem.readInt(u64, bytes[0..8], .big);
}

fn decodeFact(id: u64, data: []const u8, max_bytes: usize, allocator: std.mem.Allocator) !Fact {
    if (data.len > max_bytes) return error.FactTooLarge;
    const fact = try Fact.deserialize(data, allocator);
    errdefer fact.deinit(allocator);
    if (fact.id != id) return error.InvalidFactId;
    return fact;
}
