//! Standalone persistent hypergraph storage. No query engine is required.
pub const FactStore = @import("fact_store.zig").FactStore;
pub const FactInput = FactStore.FactInput;
pub const Fact = @import("fact.zig").Fact;
pub const Entity = @import("fact.zig").Entity;
pub const Value = @import("entity_key.zig").Value;
pub const ValueType = @import("entity_key.zig").ValueType;
pub const entity_key = @import("entity_key.zig");

test {
    @import("std").testing.refAllDecls(@This());
}
