//! Test-only child terminated while an explicit LMDB write transaction is active.
const std = @import("std");
const kb = @import("kb_store");
const lmdb = @import("lmdb");

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len != 2) return error.InvalidArguments;
    const env = try lmdb.Environment.init(args[1], .{ .max_dbs = 8, .no_tls = true });
    defer env.deinit();
    const txn = try env.transaction(.{ .mode = .ReadWrite });
    defer txn.abort();
    const facts = try txn.database("facts", .{});
    const by_entity = try txn.database("by_entity", .{ .dup_sort = true });
    const fact_edges = try txn.database("fact_edges", .{ .dup_sort = true });
    const entity_list = try txn.database("entity_list", .{ .dup_sort = true });
    const pending = kb.Entity.string("marker", "uncommitted");
    const key = try pending.toKey(init.gpa);
    defer init.gpa.free(key);
    for ([_]u64{ 1, 3 }) |id| {
        const fact = kb.Fact{ .id = id, .entities = &.{pending}, .source = "must not commit" };
        var buf: [512]u8 = undefined;
        const bytes = try fact.serialize(&buf);
        const encoded_id = std.mem.toBytes(std.mem.nativeToBig(u64, id));
        try facts.set(&encoded_id, bytes);
        try by_entity.set(key, &encoded_id);
        try fact_edges.set(&encoded_id, key);
    }
    try entity_list.set("marker", key);
    const committed = kb.Entity.string("marker", "committed");
    const committed_key = try committed.toKey(init.gpa);
    defer init.gpa.free(committed_key);
    try by_entity.delete(committed_key);

    // Announce only after all pending mutations have succeeded. No commit occurs.
    try std.Io.File.stdout().writeStreamingAll(init.io, "READY\n");
    var input_buffer: [1]u8 = undefined;
    _ = try std.Io.File.stdin().readStreaming(init.io, &.{&input_buffer});
    return error.ParentDidNotTerminateWorker;
}
