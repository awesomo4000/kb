const std = @import("std");
const kb = @import("kb");
const FactStore = kb.FactStore;
const Entity = kb.Entity;
const datalog = kb.datalog;
const BitmapEvaluator = kb.bitmap_evaluator.BitmapEvaluator;
const HypergraphFetcher = kb.fact_fetcher.HypergraphFetcher;

fn getTempPath(allocator: std.mem.Allocator) ![:0]const u8 {
    const random = blk: {
        var value: u64 = undefined;
        std.testing.io.random(std.mem.asBytes(&value));
        break :blk value;
    };
    const path = try std.fmt.allocPrint(allocator, "/tmp/kb-test-{x}", .{random});
    // Convert to null-terminated
    const path_z = try allocator.realloc(path, path.len + 1);
    path_z[path.len] = 0;
    return path_z[0..path.len :0];
}

test "mapping fetcher keeps one read view across committed writes" {
    const allocator = std.testing.allocator;
    const path = try getTempPath(allocator);
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(std.testing.io, path) catch {};
    var store = try FactStore.open(allocator, std.testing.io, .{ .path = path });
    defer store.close();
    const first_id = try store.addFact(&.{ Entity.string("rel", "member"), Entity.string("person", "Alice") }, null);
    var parser = datalog.Parser.init(allocator, "@map member(P) = [rel:member, person:P].");
    defer parser.deinit();
    const parsed = try parser.parseProgram();
    var pinned = try HypergraphFetcher.init(&store);
    defer pinned.deinit();
    _ = try store.addFact(&.{ Entity.string("rel", "member"), Entity.string("person", "Bob") }, null);
    const old_facts = try pinned.fetchFacts(parsed.mappings[0], allocator);
    defer {
        for (old_facts) |fact| fact.deinit(allocator);
        allocator.free(old_facts);
    }
    try std.testing.expectEqual(@as(usize, 1), old_facts.len);
    try std.testing.expectEqual(first_id, old_facts[0].id);
    var fresh = try HypergraphFetcher.init(&store);
    defer fresh.deinit();
    const new_facts = try fresh.fetchFacts(parsed.mappings[0], allocator);
    defer {
        for (new_facts) |fact| fact.deinit(allocator);
        allocator.free(new_facts);
    }
    try std.testing.expectEqual(@as(usize, 2), new_facts.len);
}

test "fact store open and close" {
    const allocator = std.testing.allocator;
    const path = try getTempPath(allocator);
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(std.testing.io, path) catch {};

    var store = try FactStore.open(allocator, std.testing.io, .{ .path = path });
    defer store.close();
}

test "add and query facts" {
    const allocator = std.testing.allocator;
    const path = try getTempPath(allocator);
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(std.testing.io, path) catch {};

    var store = try FactStore.open(allocator, std.testing.io, .{ .path = path });
    defer store.close();

    // Add a fact with two entities
    const entities = [_]Entity{
        .{ .type = "book", .value = .{ .string = "odyssey" } },
        .{ .type = "author", .value = .{ .string = "homer" } },
    };
    const fact_id = try store.addFact(&entities, "test");

    try std.testing.expectEqual(@as(u64, 1), fact_id);

    // Query by book
    const book_facts = try store.getFactsByEntity(.{ .type = "book", .value = .{ .string = "odyssey" } }, allocator);
    defer allocator.free(book_facts);
    try std.testing.expectEqual(@as(usize, 1), book_facts.len);
    try std.testing.expectEqual(fact_id, book_facts[0]);

    // Query by author
    const author_facts = try store.getFactsByEntity(.{ .type = "author", .value = .{ .string = "homer" } }, allocator);
    defer allocator.free(author_facts);
    try std.testing.expectEqual(@as(usize, 1), author_facts.len);
    try std.testing.expectEqual(fact_id, author_facts[0]);
}

test "batch insert stress test" {
    const allocator = std.testing.allocator;
    const path = try getTempPath(allocator);
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(std.testing.io, path) catch {};

    var store = try FactStore.open(allocator, std.testing.io, .{ .path = path, .no_sync = true });
    defer store.close();

    const batch_size: usize = 100;
    const num_batches: usize = 10;

    // Insert batches
    for (0..num_batches) |batch_num| {
        var batch: [batch_size]FactStore.FactInput = undefined;
        var entity_storage: [batch_size][3]Entity = undefined;

        for (0..batch_size) |j| {
            const idx = batch_num * batch_size + j;
            entity_storage[j] = .{
                .{ .type = "person", .value = .{ .string = "alice" } },
                .{ .type = "color", .value = .{ .string = if (idx % 2 == 0) "blue" else "green" } },
                .{ .type = "fruit", .value = .{ .string = "apple" } },
            };
            batch[j] = .{ .entities = &entity_storage[j], .source = "stress" };
        }

        const ids = try store.addFacts(&batch);
        defer allocator.free(ids);

        // Verify IDs are sequential
        for (ids, 0..) |id, i| {
            try std.testing.expectEqual(batch_num * batch_size + i + 1, id);
        }
    }

    // Query and verify counts
    const person_facts = try store.getFactsByEntity(.{ .type = "person", .value = .{ .string = "alice" } }, allocator);
    defer allocator.free(person_facts);
    try std.testing.expectEqual(batch_size * num_batches, person_facts.len);

    const blue_facts = try store.getFactsByEntity(.{ .type = "color", .value = .{ .string = "blue" } }, allocator);
    defer allocator.free(blue_facts);
    try std.testing.expectEqual(batch_size * num_batches / 2, blue_facts.len);
}

test "list entities" {
    const allocator = std.testing.allocator;
    const path = try getTempPath(allocator);
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(std.testing.io, path) catch {};

    var store = try FactStore.open(allocator, std.testing.io, .{ .path = path });
    defer store.close();

    // Add facts with various entities
    _ = try store.addFact(&.{
        .{ .type = "person", .value = .{ .string = "alice" } },
        .{ .type = "city", .value = .{ .string = "paris" } },
    }, "test");
    _ = try store.addFact(&.{
        .{ .type = "person", .value = .{ .string = "bob" } },
        .{ .type = "city", .value = .{ .string = "tokyo" } },
    }, "test");
    _ = try store.addFact(&.{
        .{ .type = "person", .value = .{ .string = "alice" } },
        .{ .type = "food", .value = .{ .string = "pizza" } },
    }, "test");

    // List entity types
    const types = try store.listEntityTypes(allocator);
    defer {
        for (types) |t| allocator.free(t);
        allocator.free(types);
    }
    try std.testing.expectEqual(@as(usize, 3), types.len);

    // List people
    const people = try store.listEntities("person", allocator);
    defer {
        for (people) |p| p.deinit(allocator);
        allocator.free(people);
    }
    try std.testing.expectEqual(@as(usize, 2), people.len);
}

test "get fact by id" {
    const allocator = std.testing.allocator;
    const path = try getTempPath(allocator);
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(std.testing.io, path) catch {};

    var store = try FactStore.open(allocator, std.testing.io, .{ .path = path });
    defer store.close();

    const entities = [_]Entity{
        .{ .type = "book", .value = .{ .string = "the-odyssey" } },
        .{ .type = "author", .value = .{ .string = "homer" } },
    };
    const fact_id = try store.addFact(&entities, "library");

    // Retrieve the fact
    const fact = try store.getFact(fact_id, allocator) orelse return error.FactNotFound;
    defer fact.deinit(allocator);

    try std.testing.expectEqual(fact_id, fact.id);
    try std.testing.expectEqual(@as(usize, 2), fact.entities.len);
    try std.testing.expectEqualStrings("book", fact.entities[0].type);
    try std.testing.expectEqualStrings("the-odyssey", fact.entities[0].value.string);
    try std.testing.expectEqualStrings("library", fact.source.?);

    // Non-existent fact
    const missing = try store.getFact(9999, allocator);
    try std.testing.expect(missing == null);
}

test "datalog with hypergraph source" {
    const allocator = std.testing.allocator;
    const path = try getTempPath(allocator);
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(std.testing.io, path) catch {};

    // Create hypergraph with literary influence data
    var store = try FactStore.open(allocator, std.testing.io, .{ .path = path });
    defer store.close();

    // Add facts: [rel:influenced, author:X, author:Y]
    _ = try store.addFact(&.{
        .{ .type = "rel", .value = .{ .string = "influenced" } },
        .{ .type = "author", .value = .{ .string = "Homer" } },
        .{ .type = "author", .value = .{ .string = "Virgil" } },
    }, "test");
    _ = try store.addFact(&.{
        .{ .type = "rel", .value = .{ .string = "influenced" } },
        .{ .type = "author", .value = .{ .string = "Virgil" } },
        .{ .type = "author", .value = .{ .string = "Dante" } },
    }, "test");
    _ = try store.addFact(&.{
        .{ .type = "rel", .value = .{ .string = "influenced" } },
        .{ .type = "author", .value = .{ .string = "Virgil" } },
        .{ .type = "author", .value = .{ .string = "Milton" } },
    }, "test");

    // Parse Datalog rules with @map
    var parser = datalog.Parser.init(allocator,
        \\@map influenced(A, B) = [rel:influenced, author:A, author:B].
        \\
        \\% Transitive influence
        \\influenced_t(A, B) :- influenced(A, B).
        \\influenced_t(A, C) :- influenced(A, B), influenced_t(B, C).
    );
    defer parser.deinit();

    const parsed = try parser.parseProgram();

    // Create bitmap evaluator and load mapped facts
    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();

    var hg_fetcher = try HypergraphFetcher.init(&store);
    defer hg_fetcher.deinit();
    try eval.loadMappedFacts(hg_fetcher.fetcher(), parsed.mappings);
    try eval.addGroundFacts(parsed.rules);
    try eval.evaluate();

    // Query: Who did Homer influence transitively?
    var q1_terms = [_]datalog.Term{ .{ .constant = "Homer" }, .{ .variable = "Who" } };
    const results = try eval.query(.{ .predicate = "influenced_t", .terms = &q1_terms });
    defer eval.freeQueryResults(results);

    // Homer -> Virgil -> Dante, Milton
    // So Homer influenced: Virgil, Dante, Milton (3 total)
    try std.testing.expectEqual(@as(usize, 3), results.len);

    // Verify we got the right people
    var found_virgil = false;
    var found_dante = false;
    var found_milton = false;
    for (results) |binding| {
        const who = binding.get("Who").?;
        if (std.mem.eql(u8, who, "Virgil")) found_virgil = true;
        if (std.mem.eql(u8, who, "Dante")) found_dante = true;
        if (std.mem.eql(u8, who, "Milton")) found_milton = true;
    }
    try std.testing.expect(found_virgil);
    try std.testing.expect(found_dante);
    try std.testing.expect(found_milton);
}

test "datalog negation with hypergraph source" {
    const allocator = std.testing.allocator;
    const path = try getTempPath(allocator);
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(std.testing.io, path) catch {};

    var store = try FactStore.open(allocator, std.testing.io, .{ .path = path });
    defer store.close();

    // Add influence facts: [rel:influenced, author:X, author:Y]
    _ = try store.addFact(&.{
        .{ .type = "rel", .value = .{ .string = "influenced" } },
        .{ .type = "author", .value = .{ .string = "Homer" } },
        .{ .type = "author", .value = .{ .string = "Virgil" } },
    }, "test");
    _ = try store.addFact(&.{
        .{ .type = "rel", .value = .{ .string = "influenced" } },
        .{ .type = "author", .value = .{ .string = "Virgil" } },
        .{ .type = "author", .value = .{ .string = "Dante" } },
    }, "test");
    _ = try store.addFact(&.{
        .{ .type = "rel", .value = .{ .string = "influenced" } },
        .{ .type = "author", .value = .{ .string = "Virgil" } },
        .{ .type = "author", .value = .{ .string = "Milton" } },
    }, "test");

    // Parse rules: transitive influence + negation
    var parser = datalog.Parser.init(allocator,
        \\@map influenced(A, B) = [rel:influenced, author:A, author:B].
        \\
        \\author("Homer"). author("Virgil"). author("Dante").
        \\author("Milton"). author("Plato").
        \\influenced_t(A, B) :- influenced(A, B).
        \\influenced_t(A, C) :- influenced(A, B), influenced_t(B, C).
        \\not_in_homeric_tradition(A) :- author(A), not influenced_t("Homer", A).
    );
    defer parser.deinit();

    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();

    var hg_fetcher = try HypergraphFetcher.init(&store);
    defer hg_fetcher.deinit();
    try eval.loadMappedFacts(hg_fetcher.fetcher(), parsed.mappings);
    try eval.addGroundFacts(parsed.rules);
    try eval.evaluate();

    // Query: who is not in the Homeric tradition?
    var q_terms = [_]datalog.Term{.{ .variable = "X" }};
    const results = try eval.query(.{ .predicate = "not_in_homeric_tradition", .terms = &q_terms });
    defer eval.freeQueryResults(results);

    // Homer (not influenced by himself) and Plato (no influence edge)
    try std.testing.expectEqual(@as(usize, 2), results.len);

    var found_homer = false;
    var found_plato = false;
    for (results) |binding| {
        const x = binding.get("X").?;
        if (std.mem.eql(u8, x, "Homer")) found_homer = true;
        if (std.mem.eql(u8, x, "Plato")) found_plato = true;
    }
    try std.testing.expect(found_homer);
    try std.testing.expect(found_plato);
}

test "mapped evaluator explicitly rejects non-string arguments" {
    const allocator = std.testing.allocator;
    const path = try getTempPath(allocator);
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(std.testing.io, path) catch {};
    var store = try FactStore.open(allocator, std.testing.io, .{ .path = path });
    defer store.close();
    _ = try store.addFact(&.{
        .{ .type = "rel", .value = .{ .string = "score" } },
        .{ .type = "value", .value = .{ .integer = 1 } },
    }, null);
    var parser = datalog.Parser.init(allocator, "@map score(V) = [rel:score, value:V].");
    defer parser.deinit();
    const program = try parser.parseProgram();
    var fetcher = try HypergraphFetcher.init(&store);
    defer fetcher.deinit();
    var evaluator = BitmapEvaluator.init(allocator, program.rules);
    defer evaluator.deinit();
    try std.testing.expectError(error.UnsupportedMappedValue, evaluator.loadMappedFacts(fetcher.fetcher(), program.mappings));
}

test "mapped evaluator rejects string identity collisions across loading calls" {
    const allocator = std.testing.allocator;
    const path = try getTempPath(allocator);
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(std.testing.io, path) catch {};
    var store = try FactStore.open(allocator, std.testing.io, .{ .path = path });
    defer store.close();
    _ = try store.addFact(&.{
        .{ .type = "rel", .value = .{ .string = "person" } },
        .{ .type = "person", .value = .{ .string = "Homer" } },
    }, null);
    _ = try store.addFact(&.{
        .{ .type = "rel", .value = .{ .string = "book" } },
        .{ .type = "book", .value = .{ .string = "Homer" } },
    }, null);
    var parser = datalog.Parser.init(allocator,
        \\@map person(V) = [rel:person, person:V].
        \\@map book(V) = [rel:book, book:V].
    );
    defer parser.deinit();
    const program = try parser.parseProgram();
    var fetcher = try HypergraphFetcher.init(&store);
    defer fetcher.deinit();
    var evaluator = BitmapEvaluator.init(allocator, program.rules);
    defer evaluator.deinit();
    try evaluator.loadMappedFacts(fetcher.fetcher(), program.mappings[0..1]);
    try std.testing.expectError(error.AmbiguousMappedIdentity, evaluator.loadMappedFacts(fetcher.fetcher(), program.mappings[1..]));
}

test "bitmap ingest preserves typed tuples from persistent storage" {
    const allocator = std.testing.allocator;
    const path = try getTempPath(allocator);
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(std.testing.io, path) catch {};
    var store = try FactStore.open(allocator, std.testing.io, .{ .path = path });
    defer store.close();
    const integer = Entity{ .type = "value", .value = .{ .integer = 1 } };
    const text = Entity{ .type = "value", .value = .{ .string = "1" } };
    _ = try store.addFact(&.{ .{ .type = "rel", .value = .{ .string = "pair" } }, integer, text }, null);
    var parser = datalog.Parser.init(allocator, "@map pair(A, B) = [rel:pair, value:A, value:B].");
    defer parser.deinit();
    const program = try parser.parseProgram();
    var fetcher = try HypergraphFetcher.init(&store);
    defer fetcher.deinit();
    var interner = kb.StringInterner.init(allocator);
    defer interner.deinit();
    var relations: kb.relation.RelationMap = .{};
    defer kb.relation.deinitRelations(&relations, allocator);
    try kb.bitmap_ingest.ingest(fetcher.fetcher(), program.mappings, &interner, &relations, allocator);
    const integer_key = try integer.toKey(allocator);
    defer allocator.free(integer_key);
    const text_key = try text.toKey(allocator);
    defer allocator.free(text_key);
    const integer_id = interner.lookup(integer_key).?;
    const text_id = interner.lookup(text_key).?;
    try std.testing.expect(integer_id != text_id);
    try std.testing.expect(relations.get("pair").?.binary.contains(integer_id, text_id));
}

test "unsupported mapping shapes report errors instead of empty results" {
    const allocator = std.testing.allocator;
    const path = try getTempPath(allocator);
    defer allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(std.testing.io, path) catch {};
    var store = try FactStore.open(allocator, std.testing.io, .{ .path = path });
    defer store.close();
    var fetcher = try HypergraphFetcher.init(&store);
    defer fetcher.deinit();
    var parser = datalog.Parser.init(allocator,
        \\@map triple(A, B, C) = [rel:triple, value:A, value:B, value:C].
        \\@map unanchored(V) = [value:V].
    );
    defer parser.deinit();
    const program = try parser.parseProgram();
    var evaluator = BitmapEvaluator.init(allocator, program.rules);
    defer evaluator.deinit();
    try std.testing.expectError(error.UnsupportedMappingArity, evaluator.loadMappedFacts(fetcher.fetcher(), program.mappings[0..1]));
    try std.testing.expectError(error.MappingRequiresConstantAnchor, evaluator.loadMappedFacts(fetcher.fetcher(), program.mappings[1..]));
    var interner = kb.StringInterner.init(allocator);
    defer interner.deinit();
    var relations: kb.relation.RelationMap = .{};
    defer kb.relation.deinitRelations(&relations, allocator);
    try std.testing.expectError(error.UnsupportedMappingArity, kb.bitmap_ingest.ingest(fetcher.fetcher(), program.mappings[0..1], &interner, &relations, allocator));
}
