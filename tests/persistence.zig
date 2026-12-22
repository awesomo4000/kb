const std = @import("std");
const builtin = @import("builtin");
const kb = @import("kb_store");
const options = @import("persistence_options");
const t = std.testing;
const io = t.io;
// A single store is shared by threads. Its allocator must support that usage.
const shared_allocator = std.heap.smp_allocator;

fn tempPath() ![:0]u8 {
    var random: [16]u8 = undefined;
    io.random(&random);
    return std.fmt.allocPrintSentinel(t.allocator, "/tmp/kb-persistence-{s}", .{std.fmt.bytesToHex(random, .lower)}, 0);
}

fn sequenceEntity(sequence: usize) kb.Entity {
    return .{ .type = "sequence", .value = .{ .integer = @intCast(sequence) } };
}

/// A writer commits pairs; every observed snapshot must be a whole committed
/// prefix, never half a batch or a mixture of states from several transactions.
fn expectPrefix(store: *kb.FactStore, exact_count: ?usize) !usize {
    var snapshot = try store.snapshot();
    defer snapshot.deinit();
    var facts = try snapshot.facts();
    defer facts.deinit();
    var count: usize = 0;
    while (try facts.next(shared_allocator)) |fact| {
        defer fact.deinit(shared_allocator);
        try t.expectEqual(@as(u64, @intCast(count + 1)), fact.id);
        try t.expectEqual(@as(usize, 1), fact.entities.len);
        try t.expect(fact.entities[0].eql(sequenceEntity(count)));
        count += 1;
    }
    try t.expectEqual(@as(usize, 0), count % 2);
    if (exact_count) |expected| try t.expectEqual(expected, count);
    return count;
}

const Reader = struct {
    store: *kb.FactStore,
    ready: *std.atomic.Value(usize),
    done: *std.atomic.Value(bool),
    failed: *std.atomic.Value(bool),
    reads: *std.atomic.Value(usize),

    fn run(self: Reader) void {
        self.readLoop() catch |err| {
            std.debug.print("snapshot reader failed: {s}\n", .{@errorName(err)});
            self.failed.store(true, .release);
        };
    }

    fn readLoop(self: Reader) !void {
        // Keep one transaction alive through every write while also opening
        // short-lived snapshots on the same thread/store (MDB_NOTLS contract).
        var pinned = try self.store.snapshot();
        defer pinned.deinit();
        _ = self.ready.fetchAdd(1, .release);
        while (!self.done.load(.acquire)) {
            _ = try expectPrefix(self.store, null);
            const first = (try pinned.getFact(1, shared_allocator)).?;
            defer first.deinit(shared_allocator);
            try t.expect(first.entities[0].eql(sequenceEntity(0)));
            try t.expectEqual(@as(?kb.Fact, null), try pinned.getFact(3, shared_allocator));
            _ = self.reads.fetchAdd(1, .release);
            std.Thread.yield() catch {};
        }
    }
};

test "same-store concurrent readers see atomic batches and stable snapshots" {
    if (builtin.single_threaded) return error.SkipZigTest;
    const path = try tempPath();
    defer t.allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
    var store = try kb.FactStore.open(shared_allocator, io, .{ .path = path, .map_size = 64 * 1024 * 1024, .no_sync = true });
    defer store.close();
    const initial = try store.addFacts(&.{
        .{ .entities = &.{sequenceEntity(0)}, .source = "batch" },
        .{ .entities = &.{sequenceEntity(1)}, .source = "batch" },
    });
    shared_allocator.free(initial);
    var ready = std.atomic.Value(usize).init(0);
    var done = std.atomic.Value(bool).init(false);
    var failed = std.atomic.Value(bool).init(false);
    var reads = std.atomic.Value(usize).init(0);
    var threads: [3]std.Thread = undefined;
    var spawned: usize = 0;
    defer {
        done.store(true, .release);
        for (threads[0..spawned]) |thread| thread.join();
    }
    for (&threads) |*thread| {
        thread.* = try std.Thread.spawn(.{}, Reader.run, .{Reader{ .store = &store, .ready = &ready, .done = &done, .failed = &failed, .reads = &reads }});
        spawned += 1;
    }
    while (ready.load(.acquire) != threads.len and !failed.load(.acquire)) std.Thread.yield() catch {};
    try t.expect(!failed.load(.acquire));
    const rounds = 32;
    for (0..rounds) |round| {
        const offset = 2 + round * 2;
        const ids = try store.addFacts(&.{
            .{ .entities = &.{sequenceEntity(offset)}, .source = "batch" },
            .{ .entities = &.{sequenceEntity(offset + 1)}, .source = "batch" },
        });
        defer shared_allocator.free(ids);
        try t.expectEqualSlices(u64, &.{ @intCast(offset + 1), @intCast(offset + 2) }, ids);
        const before = reads.load(.acquire);
        while (reads.load(.acquire) == before and !failed.load(.acquire)) std.Thread.yield() catch {};
        try t.expect(!failed.load(.acquire));
    }
    done.store(true, .release);
    for (threads[0..spawned]) |thread| thread.join();
    spawned = 0;
    try t.expect(!failed.load(.acquire));
    try t.expect(reads.load(.acquire) >= rounds);
    _ = try expectPrefix(&store, 2 + rounds * 2);
}

const writer_count = 4;
const batches_per_writer = 16;
const batch_size = 3;
const facts_per_writer = batches_per_writer * batch_size;

const Writer = struct {
    store: *kb.FactStore,
    index: usize,
    start: *std.atomic.Value(bool),
    ready: *std.atomic.Value(usize),
    ids: [facts_per_writer]u64 = undefined,
    failure: ?anyerror = null,

    fn run(self: *Writer) void {
        _ = self.ready.fetchAdd(1, .release);
        while (!self.start.load(.acquire)) std.Thread.yield() catch {};
        self.writeBatches() catch |err| {
            self.failure = err;
        };
    }

    fn writeBatches(self: *Writer) !void {
        for (0..batches_per_writer) |batch| {
            var entities: [batch_size]kb.Entity = undefined;
            var inputs: [batch_size]kb.FactInput = undefined;
            for (0..batch_size) |item| {
                entities[item] = sequenceEntity(self.index * facts_per_writer + batch * batch_size + item);
                inputs[item] = .{ .entities = entities[item .. item + 1], .source = "parallel writer" };
            }
            const ids = try self.store.addFacts(&inputs);
            defer shared_allocator.free(ids);
            @memcpy(self.ids[batch * batch_size ..][0..batch_size], ids);
            for (ids[1..], ids[0 .. ids.len - 1]) |after, before| try t.expectEqual(before + 1, after);
            if (batch > 0) try t.expect(self.ids[batch * batch_size] > self.ids[batch * batch_size - 1]);
        }
    }
};

test "same-store writers serialize IDs without lost or extra facts" {
    if (builtin.single_threaded) return error.SkipZigTest;
    const path = try tempPath();
    defer t.allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
    var store = try kb.FactStore.open(shared_allocator, io, .{ .path = path, .map_size = 64 * 1024 * 1024, .no_sync = true });
    defer store.close();
    var start = std.atomic.Value(bool).init(false);
    var ready = std.atomic.Value(usize).init(0);
    var writers: [writer_count]Writer = undefined;
    var threads: [writer_count]std.Thread = undefined;
    var spawned: usize = 0;
    defer {
        start.store(true, .release);
        for (threads[0..spawned]) |thread| thread.join();
    }
    for (&writers, &threads, 0..) |*writer, *thread, index| {
        writer.* = .{ .store = &store, .index = index, .start = &start, .ready = &ready };
        thread.* = try std.Thread.spawn(.{}, Writer.run, .{writer});
        spawned += 1;
    }
    while (ready.load(.acquire) != threads.len) std.Thread.yield() catch {};
    start.store(true, .release);
    for (threads[0..spawned]) |thread| thread.join();
    spawned = 0;
    var all_ids: [writer_count * facts_per_writer]u64 = undefined;
    for (&writers, 0..) |*writer, writer_index| {
        if (writer.failure) |err| return err;
        @memcpy(all_ids[writer_index * facts_per_writer ..][0..facts_per_writer], &writer.ids);
        for (writer.ids, 0..) |id, item| {
            const entity = sequenceEntity(writer_index * facts_per_writer + item);
            const fact = (try store.getFact(id, t.allocator)).?;
            defer fact.deinit(t.allocator);
            try t.expectEqual(@as(usize, 1), fact.entities.len);
            try t.expect(fact.entities[0].eql(entity));
            const indexed = try store.getFactsByEntity(entity, t.allocator);
            defer t.allocator.free(indexed);
            try t.expectEqualSlices(u64, &.{id}, indexed);
        }
    }
    std.mem.sort(u64, &all_ids, {}, std.sort.asc(u64));
    for (all_ids, 1..) |id, expected| try t.expectEqual(@as(u64, @intCast(expected)), id);
    var snapshot = try store.snapshot();
    defer snapshot.deinit();
    var iterator = try snapshot.facts();
    defer iterator.deinit();
    var seen: usize = 0;
    while (try iterator.next(t.allocator)) |fact| {
        defer fact.deinit(t.allocator);
        try t.expectEqual(@as(u64, @intCast(seen + 1)), fact.id);
        seen += 1;
    }
    try t.expectEqual(all_ids.len, seen);
}

fn expectCommitted(store: *kb.FactStore) !void {
    const committed = kb.Entity.string("marker", "committed");
    const first = (try store.getFact(1, t.allocator)).?;
    defer first.deinit(t.allocator);
    try t.expectEqual(@as(usize, 1), first.entities.len);
    try t.expect(first.entities[0].eql(committed));
    try t.expectEqualStrings("before interruption", first.source.?);
    const second = (try store.getFact(2, t.allocator)).?;
    defer second.deinit(t.allocator);
    try t.expect(second.entities[0].eql(sequenceEntity(2)));
    const existing_ids = try store.getFactsByEntity(committed, t.allocator);
    defer t.allocator.free(existing_ids);
    try t.expectEqualSlices(u64, &.{1}, existing_ids);
    const absent_ids = try store.getFactsByEntity(kb.Entity.string("marker", "uncommitted"), t.allocator);
    defer t.allocator.free(absent_ids);
    try t.expectEqual(@as(usize, 0), absent_ids.len);
    const markers = try store.listEntities("marker", t.allocator);
    defer {
        for (markers) |value| value.deinit(t.allocator);
        t.allocator.free(markers);
    }
    try t.expectEqual(@as(usize, 1), markers.len);
    try t.expect(markers[0].eql(committed.value));

    // Check the reverse index as well as the public entity lookup indexes.
    const txn = try store.env.transaction(.{ .mode = .ReadOnly });
    defer txn.abort();
    const edges = try txn.database("fact_edges", .{ .dup_sort = true });
    var cursor = try edges.cursor();
    defer cursor.deinit();
    const encoded_id = std.mem.toBytes(std.mem.nativeToBig(u64, 1));
    const expected_key = try committed.toKey(t.allocator);
    defer t.allocator.free(expected_key);
    try t.expectEqualSlices(u8, expected_key, (try cursor.goToKeyValue(&encoded_id)).?);
    try t.expectEqual(@as(?[]const u8, null), try cursor.goToNextDup());
}

fn addCommitted(store: *kb.FactStore) !void {
    try t.expectEqual(@as(u64, 1), try store.addFact(&.{kb.Entity.string("marker", "committed")}, "before interruption"));
    try t.expectEqual(@as(u64, 2), try store.addFact(&.{sequenceEntity(2)}, null));
}

test "map-full rolls back the batch and leaves the store writable" {
    const path = try tempPath();
    defer t.allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
    {
        var store = try kb.FactStore.open(t.allocator, io, .{ .path = path, .map_size = 1024 * 1024 });
        defer store.close();
        try addCommitted(&store);
        const large = try t.allocator.alloc(u8, 2 * 1024 * 1024);
        defer t.allocator.free(large);
        @memset(large, 'x');
        const pending = kb.Entity.string("marker", "uncommitted");
        try t.expectError(error.MDB_MAP_FULL, store.addFacts(&.{
            .{ .entities = &.{pending}, .source = null },
            .{ .entities = &.{sequenceEntity(4)}, .source = large },
        }));
        try expectCommitted(&store);
        try t.expectEqual(@as(?kb.Fact, null), try store.getFact(3, t.allocator));
        try t.expectEqual(@as(u64, 3), try store.addFact(&.{sequenceEntity(3)}, "after rollback"));
    }
    var reopened = try kb.FactStore.open(t.allocator, io, .{ .path = path, .map_size = 1024 * 1024 });
    defer reopened.close();
    try expectCommitted(&reopened);
    const third = (try reopened.getFact(3, t.allocator)).?;
    defer third.deinit(t.allocator);
    try t.expect(third.entities[0].eql(sequenceEntity(3)));
    try t.expectEqualStrings("after rollback", third.source.?);
    try t.expectEqual(@as(?kb.Fact, null), try reopened.getFact(4, t.allocator));
}

fn readReady(file: std.Io.File) anyerror!void {
    var buffer: [16]u8 = undefined;
    var reader = file.readerStreaming(io, &buffer);
    const message = try reader.interface.take(6);
    try t.expectEqualStrings("READY\n", message);
}

fn deadline() anyerror!void {
    try std.Io.sleep(io, .fromSeconds(30), .awake);
}

test "reopen after terminating an acknowledged uncommitted writer" {
    if (builtin.single_threaded or (builtin.os.tag != .linux and builtin.os.tag != .macos)) return error.SkipZigTest;
    const path = try tempPath();
    defer t.allocator.free(path);
    defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
    {
        var store = try kb.FactStore.open(t.allocator, io, .{ .path = path, .map_size = 16 * 1024 * 1024 });
        defer store.close();
        try addCommitted(&store);
    }
    // Parent environment is closed before the child opens this database.
    var child = try std.process.spawn(io, .{ .argv = &.{ options.worker_path, path }, .stdin = .pipe, .stdout = .pipe, .stderr = .inherit });
    defer child.kill(io);
    const Result = union(enum) { ready: anyerror!void, timeout: anyerror!void };
    var results: [2]Result = undefined;
    var select: std.Io.Select(Result) = .init(io, &results);
    {
        defer select.cancelDiscard();
        // On timeout/startup failure, close the pipe before canceling the read.
        errdefer child.kill(io);
        try select.concurrent(.ready, readReady, .{child.stdout.?});
        try select.concurrent(.timeout, deadline, .{});
        switch (try select.await()) {
            .ready => |result| try result,
            .timeout => |result| {
                try result;
                return error.WorkerReadyTimeout;
            },
        }
    }
    child.kill(io);
    var reopened = try kb.FactStore.open(t.allocator, io, .{ .path = path, .map_size = 16 * 1024 * 1024 });
    defer reopened.close();
    try expectCommitted(&reopened);
    try t.expectEqual(@as(?kb.Fact, null), try reopened.getFact(3, t.allocator));
    try t.expectEqual(@as(u64, 3), try reopened.addFact(&.{sequenceEntity(3)}, "after process termination"));
    const recovered = (try reopened.getFact(3, t.allocator)).?;
    defer recovered.deinit(t.allocator);
    try t.expectEqualStrings("after process termination", recovered.source.?);
}
