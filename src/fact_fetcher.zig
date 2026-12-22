const std = @import("std");
const Fact = @import("fact.zig").Fact;
const Entity = @import("fact.zig").Entity;
const Mapping = @import("datalog.zig").Mapping;
const FactStore = @import("fact_store.zig").FactStore;

/// Interface for fetching raw facts for a mapping.
/// Used by bitmap ingest to pull facts from storage.
pub const FactFetcher = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        fetchFacts: *const fn (
            ptr: *anyopaque,
            mapping: Mapping,
            allocator: std.mem.Allocator,
        ) anyerror![]const Fact,
    };

    pub fn fetchFacts(
        self: FactFetcher,
        mapping: Mapping,
        allocator: std.mem.Allocator,
    ) ![]const Fact {
        return self.vtable.fetchFacts(self.ptr, mapping, allocator);
    }
};

/// LMDB-backed implementation of FactFetcher. All mappings read the same
/// snapshot, including when other threads commit facts during a load.
/// Close this fetcher before its store. Returned facts are caller-owned.
pub const HypergraphFetcher = struct {
    snapshot: @import("read_snapshot.zig").ReadSnapshot,

    pub fn init(store: *FactStore) !HypergraphFetcher {
        return .{ .snapshot = try store.snapshot() };
    }

    pub fn deinit(self: *HypergraphFetcher) void {
        self.snapshot.deinit();
    }

    pub fn fetcher(self: *HypergraphFetcher) FactFetcher {
        return .{
            .ptr = self,
            .vtable = &.{ .fetchFacts = fetchFactsImpl },
        };
    }

    fn fetchFactsImpl(
        ptr: *anyopaque,
        mapping: Mapping,
        allocator: std.mem.Allocator,
    ) anyerror![]const Fact {
        const self: *HypergraphFetcher = @ptrCast(@alignCast(ptr));
        return self.fetchFacts(mapping, allocator);
    }

    pub fn fetchFacts(
        self: *HypergraphFetcher,
        mapping: Mapping,
        allocator: std.mem.Allocator,
    ) ![]const Fact {
        // 1. Find anchor: first constant in the mapping pattern
        const anchor = findAnchor(mapping) orelse return error.MappingRequiresConstantAnchor;

        // 2. Query LMDB for fact IDs containing this entity
        var fact_ids = try self.snapshot.factsByEntity(anchor, allocator);
        defer fact_ids.deinit();

        // 3. Fetch each fact, filter by mapping pattern match
        var results: std.ArrayList(Fact) = .empty;
        errdefer {
            for (results.items) |*f| f.deinit(allocator);
            results.deinit(allocator);
        }

        while (try fact_ids.next()) |fact_id| {
            const fact = try self.snapshot.getFact(fact_id, allocator) orelse return error.InvalidFactId;
            errdefer fact.deinit(allocator);

            if (matchesMappingPattern(fact, mapping)) {
                try results.append(allocator, fact);
            } else {
                fact.deinit(allocator);
            }
        }

        return results.toOwnedSlice(allocator);
    }
};

/// Extract the first constant entity from the mapping pattern.
/// Returns null if the pattern has no constants (all variables).
pub fn findAnchor(mapping: Mapping) ?Entity {
    for (mapping.pattern) |elem| {
        switch (elem.value) {
            .constant => |c| return Entity{ .type = elem.entity_type, .value = .{ .string = c } },
            .variable => continue,
        }
    }
    return null;
}

/// Check that a fact's entity structure matches the mapping pattern.
/// Filters out unrelated facts that happen to share the same anchor entity.
pub fn matchesMappingPattern(fact: Fact, mapping: Mapping) bool {
    // Arity must match
    if (fact.entities.len != mapping.pattern.len) return false;

    // Every pattern element must match positionally
    for (mapping.pattern, fact.entities, 0..) |elem, entity, i| {
        // Entity type must match
        if (!std.mem.eql(u8, elem.entity_type, entity.type)) return false;

        // Constants must match exactly
        switch (elem.value) {
            .constant => |c| {
                switch (entity.value) {
                    .string => |text| if (!std.mem.eql(u8, c, text)) return false,
                    else => return false,
                }
            },
            .variable => |name| {
                for (mapping.pattern[0..i], fact.entities[0..i]) |prior, prior_entity| {
                    switch (prior.value) {
                        .variable => |prior_name| {
                            if (std.mem.eql(u8, name, prior_name) and !entity.eql(prior_entity)) return false;
                        },
                        .constant => {},
                    }
                }
            },
        }
    }

    return true;
}

// =============================================================================
// Tests
// =============================================================================

const MockFetcher = struct {
    facts_by_predicate: std.StringHashMapUnmanaged([]const Fact),
    allocator: std.mem.Allocator,

    fn init(allocator: std.mem.Allocator) MockFetcher {
        return .{
            .facts_by_predicate = .{},
            .allocator = allocator,
        };
    }

    fn deinit(self: *MockFetcher) void {
        self.facts_by_predicate.deinit(self.allocator);
    }

    fn addFacts(
        self: *MockFetcher,
        predicate: []const u8,
        facts: []const Fact,
    ) !void {
        try self.facts_by_predicate.put(self.allocator, predicate, facts);
    }

    fn fetcher(self: *MockFetcher) FactFetcher {
        return .{
            .ptr = self,
            .vtable = &.{ .fetchFacts = mockFetchImpl },
        };
    }

    fn mockFetchImpl(
        ptr: *anyopaque,
        mapping: Mapping,
        allocator: std.mem.Allocator,
    ) anyerror![]const Fact {
        const self: *MockFetcher = @ptrCast(@alignCast(ptr));
        const stored = self.facts_by_predicate.get(mapping.predicate) orelse
            return &[_]Fact{};

        // Clone facts for caller ownership
        const result = try allocator.alloc(Fact, stored.len);
        for (stored, 0..) |fact, i| {
            result[i] = try fact.clone(allocator);
        }
        return result;
    }
};

test "findAnchor returns first constant entity" {
    // @map influenced(A, B) [rel:influenced-by, author:$A, author:$B]
    const pattern = [_]Mapping.PatternElement{
        .{ .entity_type = "rel", .value = .{ .constant = "influenced-by" } },
        .{ .entity_type = "author", .value = .{ .variable = "A" } },
        .{ .entity_type = "author", .value = .{ .variable = "B" } },
    };
    const args = [_][]const u8{ "A", "B" };
    const mapping = Mapping{
        .predicate = "influenced",
        .args = &args,
        .pattern = &pattern,
    };

    const anchor = findAnchor(mapping).?;
    try std.testing.expectEqualStrings("rel", anchor.type);
    try std.testing.expectEqualStrings("influenced-by", anchor.value.string);
}

test "findAnchor returns null for all-variable pattern" {
    const pattern = [_]Mapping.PatternElement{
        .{ .entity_type = "rel", .value = .{ .variable = "R" } },
        .{ .entity_type = "thing", .value = .{ .variable = "X" } },
    };
    const args = [_][]const u8{ "R", "X" };
    const mapping = Mapping{
        .predicate = "any",
        .args = &args,
        .pattern = &pattern,
    };

    try std.testing.expectEqual(@as(?Entity, null), findAnchor(mapping));
}

test "matchesMappingPattern accepts matching fact" {
    const pattern = [_]Mapping.PatternElement{
        .{ .entity_type = "rel", .value = .{ .constant = "wrote" } },
        .{ .entity_type = "author", .value = .{ .variable = "A" } },
        .{ .entity_type = "book", .value = .{ .variable = "B" } },
    };
    const args = [_][]const u8{ "A", "B" };
    const mapping = Mapping{
        .predicate = "wrote",
        .args = &args,
        .pattern = &pattern,
    };

    const entities = [_]Entity{
        .{ .type = "rel", .value = .{ .string = "wrote" } },
        .{ .type = "author", .value = .{ .string = "Homer" } },
        .{ .type = "book", .value = .{ .string = "Iliad" } },
    };
    const fact = Fact{ .id = 1, .entities = &entities, .source = null };

    try std.testing.expect(matchesMappingPattern(fact, mapping));
}

test "matchesMappingPattern rejects wrong arity" {
    const pattern = [_]Mapping.PatternElement{
        .{ .entity_type = "rel", .value = .{ .constant = "wrote" } },
        .{ .entity_type = "author", .value = .{ .variable = "A" } },
    };
    const args = [_][]const u8{"A"};
    const mapping = Mapping{
        .predicate = "wrote",
        .args = &args,
        .pattern = &pattern,
    };

    // Fact has 3 entities, mapping expects 2
    const entities = [_]Entity{
        .{ .type = "rel", .value = .{ .string = "wrote" } },
        .{ .type = "author", .value = .{ .string = "Homer" } },
        .{ .type = "book", .value = .{ .string = "Iliad" } },
    };
    const fact = Fact{ .id = 1, .entities = &entities, .source = null };

    try std.testing.expect(!matchesMappingPattern(fact, mapping));
}

test "matchesMappingPattern rejects wrong constant" {
    const pattern = [_]Mapping.PatternElement{
        .{ .entity_type = "rel", .value = .{ .constant = "wrote" } },
        .{ .entity_type = "author", .value = .{ .variable = "A" } },
        .{ .entity_type = "book", .value = .{ .variable = "B" } },
    };
    const args = [_][]const u8{ "A", "B" };
    const mapping = Mapping{
        .predicate = "wrote",
        .args = &args,
        .pattern = &pattern,
    };

    // Fact has "translated" instead of "wrote"
    const entities = [_]Entity{
        .{ .type = "rel", .value = .{ .string = "translated" } },
        .{ .type = "author", .value = .{ .string = "Lattimore" } },
        .{ .type = "book", .value = .{ .string = "Iliad" } },
    };
    const fact = Fact{ .id = 1, .entities = &entities, .source = null };

    try std.testing.expect(!matchesMappingPattern(fact, mapping));
}

test "matchesMappingPattern rejects wrong entity type" {
    const pattern = [_]Mapping.PatternElement{
        .{ .entity_type = "rel", .value = .{ .constant = "wrote" } },
        .{ .entity_type = "author", .value = .{ .variable = "A" } },
        .{ .entity_type = "book", .value = .{ .variable = "B" } },
    };
    const args = [_][]const u8{ "A", "B" };
    const mapping = Mapping{
        .predicate = "wrote",
        .args = &args,
        .pattern = &pattern,
    };

    // Second entity is "editor" not "author"
    const entities = [_]Entity{
        .{ .type = "rel", .value = .{ .string = "wrote" } },
        .{ .type = "editor", .value = .{ .string = "Homer" } },
        .{ .type = "book", .value = .{ .string = "Iliad" } },
    };
    const fact = Fact{ .id = 1, .entities = &entities, .source = null };

    try std.testing.expect(!matchesMappingPattern(fact, mapping));
}

test "FactFetcher interface with mock" {
    const allocator = std.testing.allocator;

    // Build some mock facts
    var mock_entities = [_]Entity{
        .{ .type = "rel", .value = .{ .string = "wrote" } },
        .{ .type = "author", .value = .{ .string = "Homer" } },
        .{ .type = "book", .value = .{ .string = "Iliad" } },
    };
    var mock_facts = [_]Fact{
        .{ .id = 1, .entities = &mock_entities, .source = null },
    };

    var mock = MockFetcher.init(allocator);
    defer mock.deinit();
    try mock.addFacts("wrote", &mock_facts);

    var f = mock.fetcher();

    const args = [_][]const u8{ "A", "B" };
    const pattern = [_]Mapping.PatternElement{
        .{ .entity_type = "rel", .value = .{ .constant = "wrote" } },
        .{ .entity_type = "author", .value = .{ .variable = "A" } },
        .{ .entity_type = "book", .value = .{ .variable = "B" } },
    };
    const mapping = Mapping{
        .predicate = "wrote",
        .args = &args,
        .pattern = &pattern,
    };

    const facts = try f.fetchFacts(mapping, allocator);
    defer {
        for (facts) |fact| {
            fact.deinit(allocator);
        }
        allocator.free(facts);
    }

    try std.testing.expectEqual(@as(usize, 1), facts.len);
    try std.testing.expectEqualStrings("Homer", facts[0].entities[1].value.string);
}

test "mapping constants do not coerce primitive values" {
    const mapping = Mapping{
        .predicate = "one",
        .args = &.{},
        .pattern = &.{.{ .entity_type = "number", .value = .{ .constant = "1" } }},
    };
    const text = Fact{ .id = 1, .entities = &.{.{ .type = "number", .value = .{ .string = "1" } }}, .source = null };
    const integer = Fact{ .id = 2, .entities = &.{.{ .type = "number", .value = .{ .integer = 1 } }}, .source = null };
    try std.testing.expect(matchesMappingPattern(text, mapping));
    try std.testing.expect(!matchesMappingPattern(integer, mapping));
}

test "repeated mapping variables require complete entity identity" {
    const mapping = Mapping{
        .predicate = "same",
        .args = &.{"X"},
        .pattern = &.{
            .{ .entity_type = "value", .value = .{ .variable = "X" } },
            .{ .entity_type = "value", .value = .{ .variable = "X" } },
        },
    };
    const repeated = Fact{ .id = 1, .entities = &.{
        .{ .type = "value", .value = .{ .integer = 1 } },
        .{ .type = "value", .value = .{ .integer = 1 } },
    }, .source = null };
    const different_tags = Fact{ .id = 2, .entities = &.{
        .{ .type = "value", .value = .{ .integer = 1 } },
        .{ .type = "value", .value = .{ .float = 1.0 } },
    }, .source = null };
    try std.testing.expect(matchesMappingPattern(repeated, mapping));
    try std.testing.expect(!matchesMappingPattern(different_tags, mapping));
    const different_domains = Fact{ .id = 3, .entities = &.{
        .{ .type = "person", .value = .{ .string = "Homer" } },
        .{ .type = "book", .value = .{ .string = "Homer" } },
    }, .source = null };
    const domain_mapping = Mapping{
        .predicate = "same",
        .args = &.{"X"},
        .pattern = &.{
            .{ .entity_type = "person", .value = .{ .variable = "X" } },
            .{ .entity_type = "book", .value = .{ .variable = "X" } },
        },
    };
    try std.testing.expect(!matchesMappingPattern(different_domains, domain_mapping));
}
