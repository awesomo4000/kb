//! Run with: zig build example-storage -Dstorage-only=true -- /tmp/my-kb
const std = @import("std");
const kb = @import("kb_store");

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len != 2) {
        std.debug.print("Usage: typed-store <absolute database directory>\n", .{});
        return error.MissingDatabasePath;
    }
    const allocator = init.gpa;
    var store = try kb.FactStore.open(allocator, init.io, .{ .path = args[1] });
    defer store.close();
    const author = kb.Entity.string("author", "Homer");
    const id = try store.addFact(&.{
        author,
        .{ .type = "edition", .value = .{ .integer = 2 } },
        .{ .type = "rating", .value = .{ .float = 4.5 } },
        .{ .type = "verified", .value = .{ .boolean = true } },
        .{ .type = "external-id", .value = .{ .bytes = &.{ 0, 255, 7 } } },
    }, "example");
    const fact = (try store.getFact(id, allocator)).?;
    defer fact.deinit(allocator);
    std.debug.print("Stored fact {d} with {d} typed participants\n", .{ fact.id, fact.entities.len });
    const ids = try store.getFactsByEntity(author, allocator);
    defer allocator.free(ids);
    std.debug.print("Homer participates in {d} fact(s)\n", .{ids.len});
    const editions = try store.listEntities("edition", allocator);
    defer {
        for (editions) |value| value.deinit(allocator);
        allocator.free(editions);
    }
    for (editions) |value| std.debug.print("Edition: {d}\n", .{value.integer});
}
