const std = @import("std");
const kb = @import("kb");
const FactStore = kb.FactStore;
const Entity = kb.Entity;
const value_json = kb.value_json;

const default_store_name = ".kb";

pub fn main(init: std.process.Init) !void {
    const allocator = init.gpa;
    const io = init.io;
    const args = try init.minimal.args.toSlice(init.arena.allocator());

    if (args.len < 2) {
        try printUsage(io);
        return;
    }

    const command = args[1];

    runCommand(allocator, io, command, args[2..]) catch |err| {
        reportError(err);
        std.process.exit(1);
    };
}

fn runCommand(allocator: std.mem.Allocator, io: std.Io, command: []const u8, args: []const []const u8) !void {
    if (std.mem.eql(u8, command, "get")) {
        try cmdGet(allocator, io, args);
    } else if (std.mem.eql(u8, command, "ingest")) {
        try cmdIngest(allocator, io, args);
    } else if (std.mem.eql(u8, command, "datalog")) {
        try cmdDatalog(allocator, io, args);
    } else if (std.mem.eql(u8, command, "help")) {
        try printUsage(io);
    } else {
        try printUsage(io);
        return error.UnknownCommand;
    }
}

fn reportError(err: anyerror) void {
    switch (err) {
        error.UnsupportedStorageVersion => std.debug.print("error: incompatible database format. Re-ingest the source data into a new .kb directory; the existing database has not been migrated.\n", .{}),
        error.UnsupportedMappedValue => std.debug.print("error: this Datalog adapter supports string values only; typed values require the upcoming typed query interface.\n", .{}),
        else => std.debug.print("error: {}\n", .{err}),
    }
}

fn printUsage(io: std.Io) !void {
    var stdout_buffer: [4096]u8 = undefined;
    var stdout_writer = std.Io.File.stdout().writer(io, &stdout_buffer);
    const stdout = &stdout_writer.interface;
    try stdout.writeAll(
        \\kb - hypergraph knowledge base
        \\
        \\Usage: kb <command> [args]
        \\
        \\Commands:
        \\  get [path]         Query string entities or list a domain
        \\  get --value <domain> <JSON>  Query a tagged value
        \\  ingest <file>      Read JSON facts from file
        \\  datalog <file>     Run Datalog rules against hypergraph
        \\  help               Show this message
        \\
    );
    try stdout.flush();
}

fn cmdGet(allocator: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    // Build absolute path to store
    var cwd_buf: [std.fs.max_path_bytes]u8 = undefined;
    const cwd_len = try std.process.currentPath(io, &cwd_buf);
    const cwd = cwd_buf[0..cwd_len];
    const store_path = try std.fs.path.joinZ(allocator, &.{ cwd, default_store_name });
    defer allocator.free(store_path);

    // Open the store
    var store = try FactStore.open(allocator, io, .{ .path = store_path });
    defer store.close();
    var snapshot = try store.snapshot();
    defer snapshot.deinit();

    var stdout_buf: [4096]u8 = undefined;
    var stdout_writer = std.Io.File.stdout().writer(io, &stdout_buf);
    const stdout = &stdout_writer.interface;

    // No path: list entity types
    if (args.len == 0) {
        try listEntityTypes(&snapshot, allocator, stdout);
        try stdout.flush();
        return;
    }

    if (std.mem.eql(u8, args[0], "--value")) {
        if (args.len != 3) return error.InvalidArguments;
        const value = try value_json.parseText(allocator, args[2]);
        defer value.deinit(allocator);
        try listCooccurring(&snapshot, allocator, stdout, &.{.{ .type = args[1], .value = value }}, null);
        try stdout.flush();
        return;
    }
    if (args.len != 1) return error.InvalidArguments;

    // Parse path into entity filters
    const path = args[0];
    var filters: std.ArrayList(Entity) = .empty;
    defer filters.deinit(allocator);

    // Check if path ends with / (list entities of a type)
    if (path.len > 0 and path[path.len - 1] == '/') {
        const entity_type = path[0 .. path.len - 1];
        try listEntitiesOfType(&snapshot, allocator, stdout, entity_type);
        try stdout.flush();
        return;
    }

    // Parse type/id pairs from path
    var iter = std.mem.splitScalar(u8, path, '/');
    var project_type: ?[]const u8 = null; // Type to project results to

    while (iter.next()) |part| {
        if (part.len == 0) continue;

        // Expect type/id pairs
        const entity_type = part;
        const entity_id = iter.next() orelse {
            // Just a type with no id at the end
            if (filters.items.len == 0) {
                // No filters yet - just list entities of this type
                try listEntitiesOfType(&snapshot, allocator, stdout, entity_type);
                try stdout.flush();
                return;
            } else {
                // Have filters - project to this type
                project_type = entity_type;
                break;
            }
        };
        if (entity_id.len == 0) {
            if (filters.items.len == 0) {
                try listEntitiesOfType(&snapshot, allocator, stdout, entity_type);
                try stdout.flush();
                return;
            } else {
                project_type = entity_type;
                break;
            }
        }

        try filters.append(allocator, .{ .type = entity_type, .value = .{ .string = entity_id } });
    }

    if (filters.items.len == 0) {
        try listEntityTypes(&snapshot, allocator, stdout);
        try stdout.flush();
        return;
    }

    // Get facts matching all filters (intersection)
    try listCooccurring(&snapshot, allocator, stdout, filters.items, project_type);
    try stdout.flush();
}

fn listEntityTypes(snapshot: *const kb.ReadSnapshot, allocator: std.mem.Allocator, writer: anytype) !void {
    const types = snapshot.listEntityTypes(allocator) catch |err| switch (err) {
        error.MDB_NOTFOUND => {
            try writer.print("(empty store)\n", .{});
            return;
        },
        else => return err,
    };
    defer {
        for (types) |t| allocator.free(t);
        allocator.free(types);
    }

    if (types.len == 0) {
        try writer.print("(empty store)\n", .{});
        return;
    }

    for (types) |entity_type| {
        // Count entities of this type
        const entities = try snapshot.listEntities(entity_type, allocator);
        defer {
            for (entities) |e| e.deinit(allocator);
            allocator.free(entities);
        }

        try writer.print("{s}/\t\t{} entities\n", .{ entity_type, entities.len });
    }
}

fn listEntitiesOfType(snapshot: *const kb.ReadSnapshot, allocator: std.mem.Allocator, writer: anytype, entity_type: []const u8) !void {
    const entities = try snapshot.listEntities(entity_type, allocator);
    defer {
        for (entities) |e| e.deinit(allocator);
        allocator.free(entities);
    }

    for (entities) |value| {
        try value_json.write(value, writer);
        try writer.writeByte('\n');
    }
}

fn listCooccurring(snapshot: *const kb.ReadSnapshot, allocator: std.mem.Allocator, writer: anytype, filters: []const Entity, project_type: ?[]const u8) !void {
    if (filters.len == 0) return;

    // Get fact IDs for first filter
    var fact_ids = try snapshot.getFactsByEntity(filters[0], allocator);
    defer allocator.free(fact_ids);

    // Intersect with remaining filters
    for (filters[1..]) |filter| {
        const other_ids = try snapshot.getFactsByEntity(filter, allocator);
        defer allocator.free(other_ids);

        // Indexed IDs are already in increasing numeric order.
        var intersected: std.ArrayList(u64) = .empty;
        defer intersected.deinit(allocator);
        var i: usize = 0;
        var j: usize = 0;
        while (i < fact_ids.len and j < other_ids.len) {
            if (fact_ids[i] == other_ids[j]) {
                try intersected.append(allocator, fact_ids[i]);
                i += 1;
                j += 1;
            } else if (fact_ids[i] < other_ids[j]) {
                i += 1;
            } else {
                j += 1;
            }
        }

        const next_ids = try intersected.toOwnedSlice(allocator);
        allocator.free(fact_ids);
        fact_ids = next_ids;
    }

    if (fact_ids.len == 0) {
        try writer.print("(no matching facts)\n", .{});
        return;
    }

    // Collect all entities from matching facts, grouped by type
    var by_type = std.StringHashMap(std.StringHashMap(void)).init(allocator);
    defer {
        var type_iter = by_type.iterator();
        while (type_iter.next()) |entry| {
            // Free all id keys in the inner map
            var id_iter = entry.value_ptr.keyIterator();
            while (id_iter.next()) |id_key| {
                allocator.free(id_key.*);
            }
            entry.value_ptr.deinit();
            // Free the type key
            allocator.free(entry.key_ptr.*);
        }
        by_type.deinit();
    }

    for (fact_ids) |fact_id| {
        const fact = try snapshot.getFact(fact_id, allocator) orelse continue;
        defer fact.deinit(allocator);

        for (fact.entities) |entity| {
            // Skip entities that are in our filter (don't show what we searched for)
            var is_filter = false;
            for (filters) |f| {
                if (f.eql(entity)) {
                    is_filter = true;
                    break;
                }
            }
            if (is_filter) continue;

            // If projecting, only include matching type
            if (project_type) |pt| {
                if (!std.mem.eql(u8, entity.type, pt)) continue;
            }

            // Add to grouped results
            const type_key = try allocator.dupe(u8, entity.type);
            const gop = by_type.getOrPut(type_key) catch |err| {
                allocator.free(type_key);
                return err;
            };
            if (!gop.found_existing) {
                gop.value_ptr.* = std.StringHashMap(void).init(allocator);
            } else {
                allocator.free(type_key);
            }

            const id_key = try entity.toKey(allocator);
            const id_gop = gop.value_ptr.getOrPut(id_key) catch |err| {
                allocator.free(id_key);
                return err;
            };
            if (id_gop.found_existing) {
                allocator.free(id_key);
            }
        }
    }

    // Print grouped results
    var type_iter = by_type.iterator();
    while (type_iter.next()) |entry| {
        const entity_type = entry.key_ptr.*;
        const id_set = entry.value_ptr.*;

        // Collect IDs into a list for display
        var ids: std.ArrayList([]const u8) = .empty;
        defer ids.deinit(allocator);

        var id_iter = id_set.keyIterator();
        while (id_iter.next()) |id| {
            try ids.append(allocator, id.*);
        }

        // Sort for consistent output
        std.mem.sort([]const u8, ids.items, {}, struct {
            fn lessThan(_: void, a: []const u8, b: []const u8) bool {
                return std.mem.order(u8, a, b) == .lt;
            }
        }.lessThan);

        // If projecting, just list values (no type prefix)
        if (project_type != null) {
            for (ids.items) |id| {
                const key = try kb.entity_key.fromBytes(id);
                try value_json.write(key.value(), writer);
                try writer.writeByte('\n');
            }
        } else {
            // Print: type/    id1, id2, id3
            try writer.print("{s}/\t\t", .{entity_type});
            for (ids.items, 0..) |id, i| {
                if (i > 0) try writer.print(", ", .{});
                const key = try kb.entity_key.fromBytes(id);
                try value_json.write(key.value(), writer);
            }
            try writer.print("\n", .{});
        }
    }

    if (project_type == null) {
        try writer.print("\n{} facts\n", .{fact_ids.len});
    }
}

fn cmdIngest(allocator: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    const batch_size: usize = 50_000;
    if (args.len != 1) return error.InvalidArguments;

    var cwd_buf: [std.fs.max_path_bytes]u8 = undefined;
    const cwd_len = try std.process.currentPath(io, &cwd_buf);
    const cwd = cwd_buf[0..cwd_len];
    const store_path = try std.fs.path.joinZ(allocator, &.{ cwd, default_store_name });
    defer allocator.free(store_path);

    // Use no_sync for bulk ingest - much faster, safe since data can be re-ingested
    var store = try FactStore.open(allocator, io, .{ .path = store_path, .no_sync = true });
    defer store.close();

    // Read entire file - memory mapped by OS, efficient for large files
    const content = try std.Io.Dir.cwd().readFileAlloc(io, args[0], allocator, .unlimited);
    defer allocator.free(content);

    // Arena for current batch - reset after each flush
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();

    var batch: std.ArrayList(FactStore.FactInput) = .empty;
    var total: usize = 0;
    var line_num: usize = 0;

    var lines = std.mem.splitScalar(u8, content, '\n');
    while (lines.next()) |line| {
        line_num += 1;
        if (std.mem.trim(u8, line, " \t\r").len == 0) continue;

        const arena_alloc = arena.allocator();

        // Preserve numeric tokens so i64 values never pass through f64.
        const parsed = std.json.parseFromSlice(std.json.Value, arena_alloc, line, .{ .parse_numbers = false }) catch |err| {
            std.debug.print("JSON parse error on line {}: {}\n", .{ line_num, err });
            return err;
        };
        const input = parseFactInput(arena_alloc, parsed.value) catch |err| {
            std.debug.print("Invalid fact on line {}: {}\n", .{ line_num, err });
            return err;
        };

        try batch.append(arena_alloc, input);

        // Flush batch when full
        if (batch.items.len >= batch_size) {
            const ids = try store.addFacts(batch.items);
            allocator.free(ids);
            total += batch.items.len;
            std.debug.print("Ingested {} facts...\n", .{total});

            // Reset arena and batch for next chunk
            _ = arena.reset(.retain_capacity);
            batch = .empty;
        }
    }

    // Flush remaining
    if (batch.items.len > 0) {
        const ids = try store.addFacts(batch.items);
        allocator.free(ids);
        total += batch.items.len;
    }

    std.debug.print("Ingested {} facts\n", .{total});
}

/// The batch arena owns the parsed JSON and every returned entity.
fn parseFactInput(allocator: std.mem.Allocator, root: std.json.Value) !FactStore.FactInput {
    if (root != .object) return error.InvalidFact;
    const edges = root.object.get("edges") orelse return error.MissingEdges;
    if (edges != .array or edges.array.items.len == 0) return error.InvalidEdges;
    var entities: std.ArrayList(Entity) = .empty;
    errdefer {
        for (entities.items) |entity| entity.deinit(allocator);
        entities.deinit(allocator);
    }
    for (edges.array.items) |edge| {
        const entity = try value_json.parseEntity(allocator, edge);
        errdefer entity.deinit(allocator);
        try entities.append(allocator, entity);
    }
    const source: ?[]const u8 = if (root.object.get("source")) |source| switch (source) {
        .string => |text| text,
        .null => null,
        else => return error.InvalidSource,
    } else null;
    return .{ .entities = try entities.toOwnedSlice(allocator), .source = source };
}

/// Accumulated parse results from a file and all its includes
const AccumulatedParse = struct {
    rules: std.ArrayList(kb.datalog.Rule),
    queries: std.ArrayList([]kb.datalog.Atom),
    mappings: std.ArrayList(kb.datalog.Mapping),
    parsers: std.ArrayList(kb.datalog.Parser), // Keep parsers alive (they own the memory)
    file_contents: std.ArrayList([]const u8), // Keep file contents alive
    allocator: std.mem.Allocator,

    fn init(allocator: std.mem.Allocator) AccumulatedParse {
        return .{
            .rules = .empty,
            .queries = .empty,
            .mappings = .empty,
            .parsers = .empty,
            .file_contents = .empty,
            .allocator = allocator,
        };
    }

    fn deinit(self: *AccumulatedParse) void {
        // Deinit parsers (which frees the memory for rules/queries/mappings)
        for (self.parsers.items) |*p| {
            p.deinit();
        }
        self.parsers.deinit(self.allocator);
        // Free file contents
        for (self.file_contents.items) |content| {
            self.allocator.free(content);
        }
        self.file_contents.deinit(self.allocator);
        self.rules.deinit(self.allocator);
        self.queries.deinit(self.allocator);
        self.mappings.deinit(self.allocator);
    }
};

/// Parse a Datalog file and recursively process @include directives
fn parseDatalogWithIncludes(
    allocator: std.mem.Allocator,
    io: std.Io,
    file_path: []const u8,
    visited: *std.StringHashMap(void),
    result: *AccumulatedParse,
) !void {
    // Resolve to absolute path for cycle detection
    const abs_path = try std.Io.Dir.cwd().realPathFileAlloc(io, file_path, allocator);
    defer allocator.free(abs_path);

    // Check for cycles
    if (visited.contains(abs_path)) {
        return; // Already included, skip
    }
    try visited.put(try allocator.dupe(u8, abs_path), {});

    // Read file content (keep it alive - parser references it)
    const content = std.Io.Dir.cwd().readFileAlloc(io, file_path, allocator, .limited(1024 * 1024)) catch |err| {
        std.debug.print("Error reading {s}: {}\n", .{ file_path, err });
        return err;
    };
    // Don't defer free - content is owned by parser arena

    // Parse - keep parser alive, it owns the memory for rules/mappings/queries
    var parser = kb.datalog.Parser.init(allocator, content);

    const parsed = parser.parseProgram() catch |err| {
        std.debug.print("Parse error in {s}: {}\n", .{ file_path, err });
        var stderr_buf: [4096]u8 = undefined;
        var stderr_writer = std.Io.File.stderr().writer(io, &stderr_buf);
        parser.formatError(&stderr_writer.interface) catch {};
        stderr_writer.interface.flush() catch {};
        parser.deinit();
        allocator.free(content);
        return err;
    };

    // Store parser and content so they stay alive
    try result.parsers.append(allocator, parser);
    try result.file_contents.append(allocator, content);

    // Get directory of current file for resolving relative includes
    const dir = std.fs.path.dirname(file_path) orelse ".";

    // Process includes first (depth-first)
    for (parsed.includes) |include_path| {
        const resolved = try std.fs.path.join(allocator, &.{ dir, include_path });
        defer allocator.free(resolved);
        try parseDatalogWithIncludes(allocator, io, resolved, visited, result);
    }

    // Add rules, queries, mappings from this file
    try result.rules.appendSlice(allocator, parsed.rules);
    try result.queries.appendSlice(allocator, parsed.queries);
    try result.mappings.appendSlice(allocator, parsed.mappings);
}

fn cmdDatalog(allocator: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    const BitmapEvaluator = kb.bitmap_evaluator.BitmapEvaluator;
    const HypergraphFetcher = kb.fact_fetcher.HypergraphFetcher;

    if (args.len == 0) {
        std.debug.print("Usage: kb datalog [--profile] <rules.dl>\n", .{});
        return;
    }

    // Parse flags
    var profile_enabled = false;
    var file_idx: usize = 0;
    for (args, 0..) |arg, i| {
        if (std.mem.eql(u8, arg, "--profile")) {
            profile_enabled = true;
        } else {
            file_idx = i;
            break;
        }
    }

    if (file_idx >= args.len) {
        std.debug.print("Usage: kb datalog [--profile] <rules.dl>\n", .{});
        return;
    }

    // Parse rules file with include handling
    var visited = std.StringHashMap(void).init(allocator);
    defer {
        var it = visited.keyIterator();
        while (it.next()) |key| {
            allocator.free(key.*);
        }
        visited.deinit();
    }

    var accumulated = AccumulatedParse.init(allocator);
    defer accumulated.deinit();

    parseDatalogWithIncludes(allocator, io, args[file_idx], &visited, &accumulated) catch |err| {
        std.debug.print("Failed to parse: {}\n", .{err});
        return err;
    };

    for (accumulated.queries.items) |query_atoms| {
        if (query_atoms.len != 1) return error.UnsupportedQueryShape;
    }

    std.debug.print("Parsed {} rules, {} mappings, {} queries\n", .{
        accumulated.rules.items.len,
        accumulated.mappings.items.len,
        accumulated.queries.items.len,
    });

    // Create bitmap evaluator
    var eval = BitmapEvaluator.init(allocator, accumulated.rules.items);
    defer eval.deinit();

    // Load @map facts from LMDB if mappings exist
    if (accumulated.mappings.items.len > 0) {
        // Build absolute path to store
        var cwd_buf: [std.fs.max_path_bytes]u8 = undefined;
        const cwd_len = try std.process.currentPath(io, &cwd_buf);
        const cwd = cwd_buf[0..cwd_len];
        const store_path = try std.fs.path.joinZ(allocator, &.{ cwd, default_store_name });
        defer allocator.free(store_path);

        var store = try FactStore.open(allocator, io, .{ .path = store_path });
        defer store.close();

        var hg_fetcher = try HypergraphFetcher.init(&store);
        defer hg_fetcher.deinit();
        try eval.loadMappedFacts(
            hg_fetcher.fetcher(),
            accumulated.mappings.items,
        );
    }

    // Add ground facts from .dl
    try eval.addGroundFacts(accumulated.rules.items);

    // Run evaluation
    const started = std.Io.Timestamp.now(io, .awake);
    eval.evaluate() catch |err| {
        if (err == error.UnstratifiableProgram or err == error.UnsafeNegation) {
            // Error message already printed by stratify module
            std.process.exit(1);
        }
        return err;
    };
    const elapsed_ns = started.untilNow(io, .awake).toNanoseconds();

    if (profile_enabled) {
        std.debug.print("Relations: {}\n", .{eval.relations.count()});
    }

    std.debug.print("Evaluation complete in {d:.3}ms\n", .{
        @as(f64, @floatFromInt(elapsed_ns)) / 1_000_000.0,
    });

    // Run queries from the file
    for (accumulated.queries.items) |query_atoms| {
        const pattern = query_atoms[0]; // Validated before evaluation.
        std.debug.print("\n?- {s}(", .{pattern.predicate});
        for (pattern.terms, 0..) |term, i| {
            if (i > 0) std.debug.print(", ", .{});
            switch (term) {
                .constant => |c| std.debug.print("\"{s}\"", .{c}),
                .variable => |v| std.debug.print("{s}", .{v}),
            }
        }
        std.debug.print(")\n", .{});

        const results = try eval.query(pattern);
        defer eval.freeQueryResults(results);

        if (results.len == 0) {
            std.debug.print("  (no results)\n", .{});
        } else {
            for (results) |binding| {
                std.debug.print("  ", .{});
                var first = true;
                var iter = binding.iterator();
                while (iter.next()) |entry| {
                    if (!first) std.debug.print(", ", .{});
                    std.debug.print("{s} = {s}", .{ entry.key_ptr.*, entry.value_ptr.* });
                    first = false;
                }
                std.debug.print("\n", .{});
            }
            std.debug.print("  ({} results)\n", .{results.len});
        }
    }
}
