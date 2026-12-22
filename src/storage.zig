//! Standalone persistent hypergraph storage. No query engine is required.
pub const FactStore = @import("fact_store.zig").FactStore;
pub const FactInput = FactStore.FactInput;
pub const Fact = @import("fact.zig").Fact;
pub const Entity = @import("fact.zig").Entity;
pub const Value = @import("entity_key.zig").Value;
pub const ValueType = @import("entity_key.zig").ValueType;
pub const entity_key = @import("entity_key.zig");

pub const ReadSnapshot = @import("read_snapshot.zig").ReadSnapshot;
pub const FactIterator = @import("read_snapshot.zig").FactIterator;
pub const FactIdIterator = @import("read_snapshot.zig").FactIdIterator;
pub const ValueIterator = @import("read_snapshot.zig").ValueIterator;
pub const EntityTypeIterator = @import("read_snapshot.zig").EntityTypeIterator;

test {
    @import("std").testing.refAllDecls(@This());
}
