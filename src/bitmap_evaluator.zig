const std = @import("std");
const rawr = @import("rawr");
const RoaringBitmap = rawr.RoaringBitmap;
const StringInterner = @import("string_interner.zig").StringInterner;
const relation_mod = @import("relation.zig");
const BinaryRelation = relation_mod.BinaryRelation;
const UnaryRelation = relation_mod.UnaryRelation;
const Relation = relation_mod.Relation;
const RelationMap = relation_mod.RelationMap;
const deinitRelations = relation_mod.deinitRelations;
const datalog = @import("datalog.zig");
const Rule = datalog.Rule;
const Atom = datalog.Atom;
const Term = datalog.Term;
const Binding = datalog.Binding;
const Mapping = datalog.Mapping;
const FactFetcher = @import("fact_fetcher.zig").FactFetcher;
const Fact = @import("fact.zig").Fact;
const Entity = @import("fact.zig").Entity;
const bitmap_ingest = @import("bitmap_ingest.zig");
const buildArgPositions = bitmap_ingest.buildArgPositions;
const stratify_mod = @import("stratify.zig");
const BodyElement = datalog.BodyElement;
const CompOp = datalog.CompOp;
const Comparison = datalog.Comparison;

const VarRef = struct {
    atom_idx: u8,
    term_pos: u8,
};

const JoinAnalysis = struct {
    join_var: []const u8,
    left_pos: u8,
    right_pos: u8,
    head_map: [2]VarRef,
};

pub const BitmapEvaluator = struct {
    interner: StringInterner,
    relations: RelationMap,
    rules: []const Rule,
    mapped_domains: std.AutoHashMapUnmanaged(u32, []const u8),
    allocator: std.mem.Allocator,

    pub fn init(allocator: std.mem.Allocator, rules: []const Rule) BitmapEvaluator {
        return .{
            .interner = StringInterner.init(allocator),
            .relations = .{},
            .rules = rules,
            .mapped_domains = .{},
            .allocator = allocator,
        };
    }

    pub fn deinit(self: *BitmapEvaluator) void {
        deinitRelations(&self.relations, self.allocator);
        var domains = self.mapped_domains.valueIterator();
        while (domains.next()) |domain| self.allocator.free(domain.*);
        self.mapped_domains.deinit(self.allocator);
        self.interner.deinit();
    }

    /// Insert ground facts (rules with empty body) into relations.
    pub fn addGroundFacts(self: *BitmapEvaluator, rules: []const Rule) !void {
        for (rules) |rule| {
            if (rule.body.len != 0) continue;
            const arity = rule.head.terms.len;
            if (arity == 0 or arity > 2) continue;

            switch (arity) {
                1 => {
                    const id0 = try self.internTerm(rule.head.terms[0]) orelse continue;
                    const rel = try self.ensureRelation(rule.head.predicate, 1);
                    try rel.unary.insert(id0);
                },
                2 => {
                    const id0 = try self.internTerm(rule.head.terms[0]) orelse continue;
                    const id1 = try self.internTerm(rule.head.terms[1]) orelse continue;
                    const rel = try self.ensureRelation(rule.head.predicate, 2);
                    try rel.binary.insert(id0, id1);
                },
                else => unreachable,
            }
        }
    }

    /// Load facts from an external store via @map directives.
    /// This legacy engine accepts only string-valued arguments. It rejects
    /// ambiguous names shared by different entity domains instead of erasing identity.
    pub fn loadMappedFacts(
        self: *BitmapEvaluator,
        ff: FactFetcher,
        mappings: []const Mapping,
    ) !void {
        for (mappings) |mapping| {
            const arity = mapping.args.len;
            if (arity == 0 or arity > 2) return error.UnsupportedMappingArity;

            const arg_positions = try buildArgPositions(mapping, self.allocator);
            defer self.allocator.free(arg_positions);

            const facts = try ff.fetchFacts(mapping, self.allocator);
            defer {
                for (facts) |f| f.deinit(self.allocator);
                self.allocator.free(facts);
            }

            for (facts) |fact| {
                switch (arity) {
                    1 => {
                        const id = try self.internMappedEntity(fact.entities[arg_positions[0]]);
                        const rel = try self.ensureRelation(mapping.predicate, 1);
                        try rel.unary.insert(id);
                    },
                    2 => {
                        const a = try self.internMappedEntity(fact.entities[arg_positions[0]]);
                        const b = try self.internMappedEntity(fact.entities[arg_positions[1]]);
                        const rel = try self.ensureRelation(mapping.predicate, 2);
                        try rel.binary.insert(a, b);
                    },
                    else => unreachable,
                }
            }
        }
    }

    fn internMappedEntity(self: *BitmapEvaluator, entity: Entity) !u32 {
        const text = switch (entity.value) {
            .string => |value| value,
            else => return error.UnsupportedMappedValue,
        };
        const id = try self.interner.intern(text);
        if (self.mapped_domains.get(id)) |domain| {
            if (!std.mem.eql(u8, domain, entity.type)) return error.AmbiguousMappedIdentity;
        } else {
            const domain = try self.allocator.dupe(u8, entity.type);
            errdefer self.allocator.free(domain);
            try self.mapped_domains.put(self.allocator, id, domain);
        }
        return id;
    }

    /// Run stratified semi-naive fixpoint evaluation.
    pub fn evaluate(self: *BitmapEvaluator) !void {
        // Pre-create all head relations to prevent RelationMap resize during execution
        for (self.rules) |rule| {
            if (rule.body.len == 0) continue;
            _ = try self.ensureRelation(rule.head.predicate, rule.head.terms.len);
        }

        // Stratify rules
        const strata = try stratify_mod.stratify(self.rules, self.allocator);
        defer stratify_mod.freeStrata(strata, self.allocator);

        // Evaluate each stratum to fixpoint before moving to the next
        for (strata) |stratum| {
            try self.evaluateStratum(stratum.rules);
        }
    }

    /// Evaluate a single stratum to fixpoint using semi-naive iteration.
    fn evaluateStratum(self: *BitmapEvaluator, rules: []const Rule) !void {
        // Phase 1: Initial naive pass
        var deltas: RelationMap = .{};
        defer deinitRelations(&deltas, self.allocator);

        for (rules) |rule| {
            const pos_count = countPositiveAtoms(rule.body);
            if (pos_count == 1) {
                _ = try self.executeSingleAtomRule(rule, &self.relations, &deltas);
            } else if (pos_count == 2) {
                _ = try self.executeTwoAtomRule(rule, &self.relations, &self.relations, &deltas);
            }
        }

        // Phase 2: Semi-naive loop
        const max_iterations: usize = 10000;
        var iteration: usize = 0;

        while (iteration < max_iterations) {
            if (!hasNonEmptyRelation(&deltas)) break;
            iteration += 1;

            var prev_deltas = deltas;
            deltas = .{};
            defer deinitRelations(&prev_deltas, self.allocator);

            for (rules) |rule| {
                const pos_count = countPositiveAtoms(rule.body);
                if (pos_count == 1) {
                    const pos_atom = getPositiveAtom(rule.body, 0);
                    if (prev_deltas.get(pos_atom.predicate) != null) {
                        _ = try self.executeSingleAtomRule(rule, &prev_deltas, &deltas);
                    }
                } else if (pos_count == 2) {
                    const pos0 = getPositiveAtom(rule.body, 0);
                    const pos1 = getPositiveAtom(rule.body, 1);
                    if (prev_deltas.get(pos0.predicate) != null) {
                        _ = try self.executeTwoAtomRule(rule, &prev_deltas, &self.relations, &deltas);
                    }
                    if (prev_deltas.get(pos1.predicate) != null) {
                        _ = try self.executeTwoAtomRule(rule, &self.relations, &prev_deltas, &deltas);
                    }
                }
            }
        }
    }

    /// Query a pattern against materialized relations.
    pub fn query(self: *BitmapEvaluator, pattern: Atom) ![]Binding {
        const rel_ptr = self.relations.getPtr(pattern.predicate) orelse
            return try self.allocEmptyResults();

        if (pattern.terms.len == 2) {
            return switch (rel_ptr.*) {
                .binary => |*b| self.queryBinary(pattern, b),
                .unary => self.allocEmptyResults(),
            };
        } else if (pattern.terms.len == 1) {
            return switch (rel_ptr.*) {
                .unary => |*u| self.queryUnary(pattern, u),
                .binary => self.allocEmptyResults(),
            };
        }
        return try self.allocEmptyResults();
    }

    /// Free query results returned by query().
    pub fn freeQueryResults(self: *BitmapEvaluator, results: []Binding) void {
        for (results) |*b| {
            b.deinit();
        }
        self.allocator.free(results);
    }

    // =========================================================================
    // Negation helpers
    // =========================================================================

    /// Count positive atoms in a rule body.
    fn countPositiveAtoms(body: []const BodyElement) usize {
        var count: usize = 0;
        for (body) |elem| {
            switch (elem) {
                .atom => count += 1,
                .negated_atom, .comparison => {},
            }
        }
        return count;
    }

    /// Get the nth positive atom from a rule body.
    fn getPositiveAtom(body: []const BodyElement, n: usize) Atom {
        var count: usize = 0;
        for (body) |elem| {
            switch (elem) {
                .atom => |a| {
                    if (count == n) return a;
                    count += 1;
                },
                .negated_atom, .comparison => {},
            }
        }
        unreachable;
    }

    /// Collect negated atoms from a rule body.
    fn collectNegatedAtoms(body: []const BodyElement) []const BodyElement {
        // Return the full body slice - callers filter by .negated_atom
        return body;
    }

    /// Check if a negated atom passes (i.e., the atom is NOT in the relations).
    /// Returns true if the negation holds (atom not found), false if it fails (atom found).
    fn checkNegation(
        self: *BitmapEvaluator,
        negated_atom: Atom,
        var_bindings: *const std.StringHashMapUnmanaged(u32),
    ) bool {
        const rel_ptr = self.relations.getPtr(negated_atom.predicate) orelse return true;

        // Resolve all terms of the negated atom
        var resolved: [2]?u32 = .{ null, null };
        for (negated_atom.terms, 0..) |term, i| {
            if (i >= 2) break;
            resolved[i] = switch (term) {
                .constant => |c| self.interner.lookup(c),
                .variable => |v| var_bindings.get(v),
            };
            // If a variable is unbound, we cannot check - treat as passing
            if (resolved[i] == null) return true;
        }

        // Check if the tuple exists in the relation
        return switch (rel_ptr.*) {
            .unary => |u| !u.contains(resolved[0].?),
            .binary => |b| !b.contains(resolved[0].?, resolved[1].?),
        };
    }

    /// Check all negated atoms and comparisons in a rule body against current variable bindings.
    /// Returns true if ALL filters pass (negations hold and comparisons are satisfied).
    fn checkAllFilters(
        self: *BitmapEvaluator,
        body: []const BodyElement,
        var_bindings: *const std.StringHashMapUnmanaged(u32),
    ) bool {
        for (body) |elem| {
            switch (elem) {
                .negated_atom => |na| {
                    if (!self.checkNegation(na, var_bindings)) {
                        return false;
                    }
                },
                .comparison => |cmp| {
                    if (!self.checkComparison(cmp, var_bindings)) {
                        return false;
                    }
                },
                .atom => {},
            }
        }
        return true;
    }

    /// Check if a rule body has any negated atoms or comparisons.
    fn hasFilters(body: []const BodyElement) bool {
        for (body) |elem| {
            switch (elem) {
                .negated_atom, .comparison => return true,
                .atom => {},
            }
        }
        return false;
    }

    /// Resolve a term to its string value given variable bindings.
    fn resolveTermToString(
        self: *BitmapEvaluator,
        term: Term,
        var_bindings: *const std.StringHashMapUnmanaged(u32),
    ) ?[]const u8 {
        return switch (term) {
            .constant => |c| c,
            .variable => |v| blk: {
                const id = var_bindings.get(v) orelse return null;
                break :blk self.interner.resolve(id);
            },
        };
    }

    /// Compare two string values using the given comparison operator.
    /// If both parse as i64, compare numerically; otherwise compare lexicographically.
    fn numericOrStringCompare(left: []const u8, right: []const u8, op: CompOp) bool {
        const left_int = std.fmt.parseInt(i64, left, 10) catch null;
        const right_int = std.fmt.parseInt(i64, right, 10) catch null;

        if (left_int != null and right_int != null) {
            const l = left_int.?;
            const r = right_int.?;
            return switch (op) {
                .eq => l == r,
                .neq => l != r,
                .lt => l < r,
                .gt => l > r,
                .le => l <= r,
                .ge => l >= r,
            };
        }

        const order = std.mem.order(u8, left, right);
        return switch (op) {
            .eq => order == .eq,
            .neq => order != .eq,
            .lt => order == .lt,
            .gt => order == .gt,
            .le => order != .gt,
            .ge => order != .lt,
        };
    }

    /// Check a comparison against current variable bindings.
    fn checkComparison(
        self: *BitmapEvaluator,
        cmp: Comparison,
        var_bindings: *const std.StringHashMapUnmanaged(u32),
    ) bool {
        const left_str = self.resolveTermToString(cmp.left, var_bindings) orelse return false;
        const right_str = self.resolveTermToString(cmp.right, var_bindings) orelse return false;
        return numericOrStringCompare(left_str, right_str, cmp.op);
    }

    // =========================================================================
    // Private helpers
    // =========================================================================

    fn internTerm(self: *BitmapEvaluator, term: Term) !?u32 {
        return switch (term) {
            .constant => |c| try self.interner.intern(c),
            .variable => null,
        };
    }

    fn ensureRelation(self: *BitmapEvaluator, predicate: []const u8, arity: usize) !*Relation {
        return self.ensureRelationIn(&self.relations, predicate, arity);
    }

    fn ensureRelationIn(
        self: *BitmapEvaluator,
        map: *RelationMap,
        predicate: []const u8,
        arity: usize,
    ) !*Relation {
        const gop = try map.getOrPut(self.allocator, predicate);
        if (!gop.found_existing) {
            const owned = try self.allocator.dupe(u8, predicate);
            gop.key_ptr.* = owned;
            gop.value_ptr.* = switch (arity) {
                1 => .{ .unary = try UnaryRelation.init(self.allocator) },
                2 => .{ .binary = try BinaryRelation.init(self.allocator) },
                else => unreachable,
            };
        }
        return gop.value_ptr;
    }

    fn allocEmptyResults(self: *BitmapEvaluator) ![]Binding {
        return try self.allocator.alloc(Binding, 0);
    }

    fn hasNonEmptyRelation(relations: *RelationMap) bool {
        var iter = relations.iterator();
        while (iter.next()) |entry| {
            switch (entry.value_ptr.*) {
                .binary => |b| {
                    if (!b.isEmpty()) return true;
                },
                .unary => |u| {
                    if (!u.isEmpty()) return true;
                },
            }
        }
        return false;
    }

    // =========================================================================
    // Single-atom rule execution
    // =========================================================================

    fn executeSingleAtomRule(
        self: *BitmapEvaluator,
        rule: Rule,
        source_rels: *RelationMap,
        deltas: *RelationMap,
    ) !bool {
        const body_atom = getPositiveAtom(rule.body, 0);
        const head = rule.head;
        const head_arity = head.terms.len;
        const has_filters = hasFilters(rule.body);

        const source_ptr = source_rels.getPtr(body_atom.predicate) orelse return false;

        // Resolve constants in body
        var body_bound: [2]?u32 = .{ null, null };
        for (body_atom.terms, 0..) |term, i| {
            if (i >= 2) break;
            switch (term) {
                .constant => |c| {
                    body_bound[i] = self.interner.lookup(c) orelse return false;
                },
                .variable => {},
            }
        }

        // Build head variable → body position mapping
        var head_from_body: [2]?u8 = .{ null, null };
        for (head.terms, 0..) |ht, hi| {
            if (hi >= 2) break;
            switch (ht) {
                .variable => |hv| {
                    for (body_atom.terms, 0..) |bt, bi| {
                        switch (bt) {
                            .variable => |bv| {
                                if (std.mem.eql(u8, hv, bv)) {
                                    head_from_body[hi] = @intCast(bi);
                                    break;
                                }
                            },
                            .constant => {},
                        }
                    }
                },
                .constant => {},
            }
        }

        // Same variable in both body positions (e.g., edge(X, X))
        const same_var = if (body_atom.terms.len == 2)
            switch (body_atom.terms[0]) {
                .variable => |v0| switch (body_atom.terms[1]) {
                    .variable => |v1| std.mem.eql(u8, v0, v1),
                    .constant => false,
                },
                .constant => false,
            }
        else
            false;

        // Buffer results to avoid pointer invalidation during insertion
        var new_tuples = std.ArrayListUnmanaged([2]u32).empty;
        defer new_tuples.deinit(self.allocator);

        // Temporary variable bindings for negation checking
        var var_bindings: std.StringHashMapUnmanaged(u32) = .{};
        defer var_bindings.deinit(self.allocator);

        switch (source_ptr.*) {
            .binary => |*source| {
                if (body_bound[0] != null and body_bound[1] != null) {
                    if (source.contains(body_bound[0].?, body_bound[1].?)) {
                        if (has_filters) {
                            self.buildVarBindingsFromAtom(body_atom, .{ body_bound[0].?, body_bound[1].? }, &var_bindings);
                            if (!self.checkAllFilters(rule.body, &var_bindings)) return false;
                        }
                        const hv = self.computeHeadVals(head, head_from_body, .{ body_bound[0].?, body_bound[1].? }) catch return false;
                        if (!self.targetContains(head.predicate, head_arity, hv)) {
                            try new_tuples.append(self.allocator, hv);
                        }
                    }
                } else if (body_bound[0]) |c0| {
                    const fwd = source.getForward(c0) orelse return false;
                    var iter = fwd.iterator();
                    while (iter.next()) |b_val| {
                        if (same_var and c0 != b_val) continue;
                        if (has_filters) {
                            self.buildVarBindingsFromAtom(body_atom, .{ c0, b_val }, &var_bindings);
                            if (!self.checkAllFilters(rule.body, &var_bindings)) continue;
                        }
                        const hv = self.computeHeadVals(head, head_from_body, .{ c0, b_val }) catch continue;
                        if (!self.targetContains(head.predicate, head_arity, hv)) {
                            try new_tuples.append(self.allocator, hv);
                        }
                    }
                } else if (body_bound[1]) |c1| {
                    const rev = source.getReverse(c1) orelse return false;
                    var iter = rev.iterator();
                    while (iter.next()) |a_val| {
                        if (same_var and a_val != c1) continue;
                        if (has_filters) {
                            self.buildVarBindingsFromAtom(body_atom, .{ a_val, c1 }, &var_bindings);
                            if (!self.checkAllFilters(rule.body, &var_bindings)) continue;
                        }
                        const hv = self.computeHeadVals(head, head_from_body, .{ a_val, c1 }) catch continue;
                        if (!self.targetContains(head.predicate, head_arity, hv)) {
                            try new_tuples.append(self.allocator, hv);
                        }
                    }
                } else {
                    var domain_iter = source.domain.iterator();
                    while (domain_iter.next()) |a_val| {
                        const fwd = source.getForward(a_val) orelse continue;
                        var b_iter = fwd.iterator();
                        while (b_iter.next()) |b_val| {
                            if (same_var and a_val != b_val) continue;
                            if (has_filters) {
                                self.buildVarBindingsFromAtom(body_atom, .{ a_val, b_val }, &var_bindings);
                                if (!self.checkAllFilters(rule.body, &var_bindings)) continue;
                            }
                            const hv = self.computeHeadVals(head, head_from_body, .{ a_val, b_val }) catch continue;
                            if (!self.targetContains(head.predicate, head_arity, hv)) {
                                try new_tuples.append(self.allocator, hv);
                            }
                        }
                    }
                }
            },
            .unary => |*source| {
                switch (body_atom.terms[0]) {
                    .constant => return false,
                    .variable => {
                        var iter = source.members.iterator();
                        while (iter.next()) |val| {
                            if (has_filters) {
                                self.buildVarBindingsFromAtom(body_atom, .{ val, 0 }, &var_bindings);
                                if (!self.checkAllFilters(rule.body, &var_bindings)) continue;
                            }
                            const hv = self.computeHeadVals(head, head_from_body, .{ val, 0 }) catch continue;
                            if (!self.targetContains(head.predicate, head_arity, hv)) {
                                try new_tuples.append(self.allocator, hv);
                            }
                        }
                    },
                }
            },
        }

        var changed = false;
        for (new_tuples.items) |hv| {
            if (try self.insertDerived(head.predicate, head_arity, hv, deltas)) {
                changed = true;
            }
        }
        return changed;
    }

    /// Build variable bindings from a single atom and its resolved values.
    fn buildVarBindingsFromAtom(
        self: *BitmapEvaluator,
        atom: Atom,
        vals: [2]u32,
        bindings: *std.StringHashMapUnmanaged(u32),
    ) void {
        bindings.clearRetainingCapacity();
        for (atom.terms, 0..) |term, i| {
            if (i >= 2) break;
            switch (term) {
                .variable => |v| bindings.put(self.allocator, v, vals[i]) catch {},
                .constant => {},
            }
        }
    }

    // =========================================================================
    // Two-atom join rule execution
    // =========================================================================

    fn executeTwoAtomRule(
        self: *BitmapEvaluator,
        rule: Rule,
        left_source: *RelationMap,
        right_source: *RelationMap,
        deltas: *RelationMap,
    ) !bool {
        const pos0 = getPositiveAtom(rule.body, 0);
        const pos1 = getPositiveAtom(rule.body, 1);
        const analysis = analyzeJoinAtoms(pos0, pos1, rule.head) catch return false;
        const has_filters = hasFilters(rule.body);

        const left_ptr = left_source.getPtr(pos0.predicate) orelse return false;
        const right_ptr = right_source.getPtr(pos1.predicate) orelse return false;

        var left = switch (left_ptr.*) {
            .binary => |*b| b,
            .unary => return false,
        };
        var right = switch (right_ptr.*) {
            .binary => |*b| b,
            .unary => return false,
        };

        // Resolve constants in body atoms
        var left_bound: [2]?u32 = .{ null, null };
        var right_bound: [2]?u32 = .{ null, null };
        for (pos0.terms, 0..) |term, i| {
            if (i >= 2) break;
            switch (term) {
                .constant => |c| {
                    left_bound[i] = self.interner.lookup(c) orelse return false;
                },
                .variable => {},
            }
        }
        for (pos1.terms, 0..) |term, i| {
            if (i >= 2) break;
            switch (term) {
                .constant => |c| {
                    right_bound[i] = self.interner.lookup(c) orelse return false;
                },
                .variable => {},
            }
        }

        // Get join candidate bitmaps
        const left_join_bm: *RoaringBitmap = switch (analysis.left_pos) {
            0 => &left.domain,
            1 => &left.range,
            else => unreachable,
        };
        const right_join_bm: *RoaringBitmap = switch (analysis.right_pos) {
            0 => &right.domain,
            1 => &right.range,
            else => unreachable,
        };

        // Compute candidates, handling constants at join position
        const left_join_const = left_bound[analysis.left_pos];
        const right_join_const = right_bound[analysis.right_pos];

        var candidates = if (left_join_const != null and right_join_const != null) blk: {
            if (left_join_const.? != right_join_const.?) return false;
            var bm = try RoaringBitmap.init(self.allocator);
            _ = try bm.add(left_join_const.?);
            break :blk bm;
        } else if (left_join_const) |lc| blk: {
            if (!right_join_bm.contains(lc)) return false;
            var bm = try RoaringBitmap.init(self.allocator);
            _ = try bm.add(lc);
            break :blk bm;
        } else if (right_join_const) |rc| blk: {
            if (!left_join_bm.contains(rc)) return false;
            var bm = try RoaringBitmap.init(self.allocator);
            _ = try bm.add(rc);
            break :blk bm;
        } else blk: {
            break :blk try left_join_bm.bitwiseAnd(self.allocator, right_join_bm);
        };
        defer candidates.deinit();

        // Non-join position constants for filtering
        const left_non_join_pos: u8 = 1 - analysis.left_pos;
        const right_non_join_pos: u8 = 1 - analysis.right_pos;
        const left_non_join_bound = left_bound[left_non_join_pos];
        const right_non_join_bound = right_bound[right_non_join_pos];

        const head_arity = rule.head.terms.len;

        // Buffer results to avoid pointer invalidation
        var new_tuples = std.ArrayListUnmanaged([2]u32).empty;
        defer new_tuples.deinit(self.allocator);

        // Temporary variable bindings for negation checking
        var var_bindings: std.StringHashMapUnmanaged(u32) = .{};
        defer var_bindings.deinit(self.allocator);

        var cand_iter = candidates.iterator();
        while (cand_iter.next()) |join_val| {
            const left_others = getOtherSide(left, analysis.left_pos, join_val) orelse continue;
            const right_others = getOtherSide(right, analysis.right_pos, join_val) orelse continue;

            var left_iter = left_others.iterator();
            while (left_iter.next()) |left_val| {
                if (left_non_join_bound) |lb| {
                    if (left_val != lb) continue;
                }

                var right_iter = right_others.iterator();
                while (right_iter.next()) |right_val| {
                    if (right_non_join_bound) |rb| {
                        if (right_val != rb) continue;
                    }

                    // Check negations if present
                    if (has_filters) {
                        // Build var bindings from both positive atoms
                        var left_vals: [2]u32 = undefined;
                        var right_vals: [2]u32 = undefined;
                        left_vals[analysis.left_pos] = join_val;
                        left_vals[1 - analysis.left_pos] = left_val;
                        right_vals[analysis.right_pos] = join_val;
                        right_vals[1 - analysis.right_pos] = right_val;

                        var_bindings.clearRetainingCapacity();
                        for (pos0.terms, 0..) |term, ti| {
                            if (ti >= 2) break;
                            switch (term) {
                                .variable => |v| var_bindings.put(self.allocator, v, left_vals[ti]) catch {},
                                .constant => {},
                            }
                        }
                        for (pos1.terms, 0..) |term, ti| {
                            if (ti >= 2) break;
                            switch (term) {
                                .variable => |v| var_bindings.put(self.allocator, v, right_vals[ti]) catch {},
                                .constant => {},
                            }
                        }
                        if (!self.checkAllFilters(rule.body, &var_bindings)) continue;
                    }

                    var head_vals: [2]u32 = .{ 0, 0 };
                    for (0..head_arity) |hi| {
                        head_vals[hi] = resolveHeadValue(
                            analysis.head_map[hi],
                            join_val,
                            left_val,
                            right_val,
                            analysis,
                        );
                    }

                    if (!self.targetContains(rule.head.predicate, head_arity, head_vals)) {
                        try new_tuples.append(self.allocator, head_vals);
                    }
                }
            }
        }

        var changed = false;
        for (new_tuples.items) |hv| {
            if (try self.insertDerived(rule.head.predicate, head_arity, hv, deltas)) {
                changed = true;
            }
        }
        return changed;
    }

    // =========================================================================
    // Shared helpers
    // =========================================================================

    fn computeHeadVals(
        self: *BitmapEvaluator,
        head: Atom,
        head_from_body: [2]?u8,
        body_vals: [2]u32,
    ) ![2]u32 {
        var result: [2]u32 = .{ 0, 0 };
        for (head.terms, 0..) |ht, hi| {
            if (hi >= 2) break;
            result[hi] = switch (ht) {
                .variable => body_vals[head_from_body[hi] orelse return error.HeadVariableNotInBody],
                .constant => |c| try self.interner.intern(c),
            };
        }
        return result;
    }

    fn targetContains(self: *BitmapEvaluator, predicate: []const u8, arity: usize, vals: [2]u32) bool {
        const target = self.relations.getPtr(predicate) orelse return false;
        return switch (arity) {
            1 => target.unary.contains(vals[0]),
            2 => target.binary.contains(vals[0], vals[1]),
            else => false,
        };
    }

    fn insertDerived(
        self: *BitmapEvaluator,
        predicate: []const u8,
        arity: usize,
        vals: [2]u32,
        deltas: *RelationMap,
    ) !bool {
        const target = try self.ensureRelation(predicate, arity);
        switch (arity) {
            1 => {
                if (!target.unary.contains(vals[0])) {
                    try target.unary.insert(vals[0]);
                    const delta = try self.ensureRelationIn(deltas, predicate, 1);
                    try delta.unary.insert(vals[0]);
                    return true;
                }
            },
            2 => {
                if (!target.binary.contains(vals[0], vals[1])) {
                    try target.binary.insert(vals[0], vals[1]);
                    const delta = try self.ensureRelationIn(deltas, predicate, 2);
                    try delta.binary.insert(vals[0], vals[1]);
                    return true;
                }
            },
            else => {},
        }
        return false;
    }

    fn analyzeJoinAtoms(left: Atom, right: Atom, head: Atom) !JoinAnalysis {
        var join_var: ?[]const u8 = null;
        var left_pos: u8 = 0;
        var right_pos: u8 = 0;

        for (left.terms, 0..) |lt, li| {
            switch (lt) {
                .variable => |lv| {
                    for (right.terms, 0..) |rt, ri| {
                        switch (rt) {
                            .variable => |rv| {
                                if (std.mem.eql(u8, lv, rv)) {
                                    join_var = lv;
                                    left_pos = @intCast(li);
                                    right_pos = @intCast(ri);
                                }
                            },
                            .constant => {},
                        }
                        if (join_var != null) break;
                    }
                },
                .constant => {},
            }
            if (join_var != null) break;
        }

        const jv = join_var orelse return error.NoJoinVariable;

        var head_map: [2]VarRef = .{
            .{ .atom_idx = 0, .term_pos = 0 },
            .{ .atom_idx = 0, .term_pos = 0 },
        };

        for (head.terms, 0..) |ht, hi| {
            if (hi >= 2) break;
            switch (ht) {
                .variable => |hv| {
                    var found = false;
                    for (left.terms, 0..) |lt, li| {
                        switch (lt) {
                            .variable => |lv| {
                                if (std.mem.eql(u8, hv, lv)) {
                                    head_map[hi] = .{ .atom_idx = 0, .term_pos = @intCast(li) };
                                    found = true;
                                    break;
                                }
                            },
                            .constant => {},
                        }
                    }
                    if (!found) {
                        for (right.terms, 0..) |rt, ri| {
                            switch (rt) {
                                .variable => |rv| {
                                    if (std.mem.eql(u8, hv, rv)) {
                                        head_map[hi] = .{ .atom_idx = 1, .term_pos = @intCast(ri) };
                                        found = true;
                                        break;
                                    }
                                },
                                .constant => {},
                            }
                        }
                    }
                    if (!found) return error.HeadVariableNotInBody;
                },
                .constant => {},
            }
        }

        return .{
            .join_var = jv,
            .left_pos = left_pos,
            .right_pos = right_pos,
            .head_map = head_map,
        };
    }

    fn getOtherSide(rel: *BinaryRelation, join_pos: u8, join_val: u32) ?*RoaringBitmap {
        return switch (join_pos) {
            0 => rel.getForward(join_val),
            1 => rel.getReverse(join_val),
            else => null,
        };
    }

    fn resolveHeadValue(
        head_ref: VarRef,
        join_val: u32,
        left_other: u32,
        right_other: u32,
        analysis: JoinAnalysis,
    ) u32 {
        if (head_ref.atom_idx == 0) {
            if (head_ref.term_pos == analysis.left_pos) return join_val;
            return left_other;
        } else {
            if (head_ref.term_pos == analysis.right_pos) return join_val;
            return right_other;
        }
    }

    // =========================================================================
    // Query resolution
    // =========================================================================

    fn queryBinary(self: *BitmapEvaluator, pattern: Atom, rel: *BinaryRelation) ![]Binding {
        var results = std.ArrayListUnmanaged(Binding).empty;
        errdefer {
            for (results.items) |*b| b.deinit();
            results.deinit(self.allocator);
        }

        const t0 = pattern.terms[0];
        const t1 = pattern.terms[1];

        const c0: ?u32 = switch (t0) {
            .constant => |c| self.interner.lookup(c),
            .variable => null,
        };
        const c1: ?u32 = switch (t1) {
            .constant => |c| self.interner.lookup(c),
            .variable => null,
        };

        // Constant not in interner means no results
        switch (t0) {
            .constant => if (c0 == null) return try self.allocEmptyResults(),
            .variable => {},
        }
        switch (t1) {
            .constant => if (c1 == null) return try self.allocEmptyResults(),
            .variable => {},
        }

        if (c0 != null and c1 != null) {
            if (rel.contains(c0.?, c1.?)) {
                const b = Binding.init(self.allocator);
                try results.append(self.allocator, b);
            }
        } else if (c0 != null) {
            const fwd = rel.getForward(c0.?) orelse return try self.allocEmptyResults();
            var iter = fwd.iterator();
            while (iter.next()) |val| {
                var b = Binding.init(self.allocator);
                try b.put(t1.variable, self.interner.resolve(val));
                try results.append(self.allocator, b);
            }
        } else if (c1 != null) {
            const rev = rel.getReverse(c1.?) orelse return try self.allocEmptyResults();
            var iter = rev.iterator();
            while (iter.next()) |val| {
                var b = Binding.init(self.allocator);
                try b.put(t0.variable, self.interner.resolve(val));
                try results.append(self.allocator, b);
            }
        } else {
            // Both variables
            var domain_iter = rel.domain.iterator();
            while (domain_iter.next()) |a| {
                const fwd = rel.getForward(a) orelse continue;
                const a_str = self.interner.resolve(a);
                var b_iter = fwd.iterator();
                while (b_iter.next()) |b| {
                    var binding = Binding.init(self.allocator);
                    try binding.put(t0.variable, a_str);
                    try binding.put(t1.variable, self.interner.resolve(b));
                    try results.append(self.allocator, binding);
                }
            }
        }

        return results.toOwnedSlice(self.allocator);
    }

    fn queryUnary(self: *BitmapEvaluator, pattern: Atom, rel: *UnaryRelation) ![]Binding {
        var results = std.ArrayListUnmanaged(Binding).empty;
        errdefer {
            for (results.items) |*b| b.deinit();
            results.deinit(self.allocator);
        }

        const t0 = pattern.terms[0];

        switch (t0) {
            .constant => |c| {
                const cid = self.interner.lookup(c) orelse return try self.allocEmptyResults();
                if (rel.contains(cid)) {
                    const b = Binding.init(self.allocator);
                    try results.append(self.allocator, b);
                }
            },
            .variable => |v| {
                var iter = rel.members.iterator();
                while (iter.next()) |val| {
                    var b = Binding.init(self.allocator);
                    try b.put(v, self.interner.resolve(val));
                    try results.append(self.allocator, b);
                }
            },
        }

        return results.toOwnedSlice(self.allocator);
    }
};

// =============================================================================
// Tests
// =============================================================================

test "bitmap eval: simple query" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\parent("tom", "bob").
        \\parent("bob", "jim").
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);

    var q_terms = [_]Term{ .{ .variable = "X" }, .{ .constant = "bob" } };
    const results = try eval.query(.{ .predicate = "parent", .terms = &q_terms });
    defer eval.freeQueryResults(results);

    try std.testing.expectEqual(@as(usize, 1), results.len);
    try std.testing.expectEqualStrings("tom", results[0].get("X").?);
}

test "bitmap eval: transitive closure" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\edge("a", "b").
        \\edge("b", "c").
        \\edge("c", "d").
        \\reachable(X, Y) :- edge(X, Y).
        \\reachable(X, Z) :- edge(X, Y), reachable(Y, Z).
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);
    try eval.evaluate();

    var q_terms = [_]Term{ .{ .constant = "a" }, .{ .variable = "X" } };
    const results = try eval.query(.{ .predicate = "reachable", .terms = &q_terms });
    defer eval.freeQueryResults(results);

    try std.testing.expectEqual(@as(usize, 3), results.len);
}

test "bitmap eval: member_of transitive" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\member_of("alice", "developers").
        \\member_of("developers", "employees").
        \\member_of("employees", "domain_users").
        \\member_of_t(X, G) :- member_of(X, G).
        \\member_of_t(X, G) :- member_of(X, M), member_of_t(M, G).
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);
    try eval.evaluate();

    var q_terms = [_]Term{ .{ .constant = "alice" }, .{ .variable = "G" } };
    const results = try eval.query(.{ .predicate = "member_of_t", .terms = &q_terms });
    defer eval.freeQueryResults(results);

    try std.testing.expectEqual(@as(usize, 3), results.len);
}

test "bitmap eval: books and literary influence" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\wrote("Homer", "The Odyssey").
        \\wrote("Homer", "The Iliad").
        \\wrote("Virgil", "The Aeneid").
        \\wrote("Dante", "Divine Comedy").
        \\wrote("Milton", "Paradise Lost").
        \\wrote("Plato", "The Republic").
        \\genre("The Odyssey", "epic").
        \\genre("The Iliad", "epic").
        \\genre("The Aeneid", "epic").
        \\genre("Divine Comedy", "epic").
        \\genre("Paradise Lost", "epic").
        \\genre("The Republic", "philosophy").
        \\influenced("Homer", "Virgil").
        \\influenced("Virgil", "Dante").
        \\influenced("Virgil", "Milton").
        \\influenced("Dante", "Milton").
        \\influenced_t(A, B) :- influenced(A, B).
        \\influenced_t(A, C) :- influenced(A, B), influenced_t(B, C).
        \\books_in_tradition(Book, Root) :-
        \\    influenced_t(Root, Author), wrote(Author, Book).
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);
    try eval.evaluate();

    // Homer influenced Virgil, Dante, Milton (transitively)
    var q1_terms = [_]Term{ .{ .constant = "Homer" }, .{ .variable = "Who" } };
    const q1 = try eval.query(.{ .predicate = "influenced_t", .terms = &q1_terms });
    defer eval.freeQueryResults(q1);
    try std.testing.expectEqual(@as(usize, 3), q1.len);

    // Books in Homer's tradition: Aeneid, Divine Comedy, Paradise Lost
    var q2_terms = [_]Term{ .{ .variable = "Book" }, .{ .constant = "Homer" } };
    const q2 = try eval.query(.{ .predicate = "books_in_tradition", .terms = &q2_terms });
    defer eval.freeQueryResults(q2);
    try std.testing.expectEqual(@as(usize, 3), q2.len);

    // Who influenced Milton: Homer, Virgil, Dante
    var q3_terms = [_]Term{ .{ .variable = "Who" }, .{ .constant = "Milton" } };
    const q3 = try eval.query(.{ .predicate = "influenced_t", .terms = &q3_terms });
    defer eval.freeQueryResults(q3);
    try std.testing.expectEqual(@as(usize, 3), q3.len);
}

test "bitmap eval: ground facts only, no evaluation needed" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\color("red").
        \\color("blue").
        \\color("green").
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);

    var q_terms = [_]Term{.{ .variable = "C" }};
    const results = try eval.query(.{ .predicate = "color", .terms = &q_terms });
    defer eval.freeQueryResults(results);

    try std.testing.expectEqual(@as(usize, 3), results.len);
}

test "bitmap eval: query with no results" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\edge("a", "b").
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);

    var q_terms = [_]Term{ .{ .constant = "z" }, .{ .variable = "X" } };
    const results = try eval.query(.{ .predicate = "edge", .terms = &q_terms });
    defer eval.freeQueryResults(results);
    try std.testing.expectEqual(@as(usize, 0), results.len);

    var q2_terms = [_]Term{.{ .variable = "X" }};
    const results2 = try eval.query(.{ .predicate = "nonexistent", .terms = &q2_terms });
    defer eval.freeQueryResults(results2);
    try std.testing.expectEqual(@as(usize, 0), results2.len);
}

test "bitmap eval: loadMappedFacts from mock fetcher" {
    const allocator = std.testing.allocator;

    // MockFetcher inline for this test
    const MockFetcher = struct {
        facts_by_predicate: std.StringHashMapUnmanaged([]const Fact),
        alloc: std.mem.Allocator,

        fn init(a: std.mem.Allocator) @This() {
            return .{ .facts_by_predicate = .{}, .alloc = a };
        }
        fn deinit(self: *@This()) void {
            self.facts_by_predicate.deinit(self.alloc);
        }
        fn addFacts(self: *@This(), predicate: []const u8, facts: []const Fact) !void {
            try self.facts_by_predicate.put(self.alloc, predicate, facts);
        }
        fn fetcher(self: *@This()) FactFetcher {
            return .{ .ptr = self, .vtable = &.{ .fetchFacts = fetchImpl } };
        }
        fn fetchImpl(ptr: *anyopaque, mapping: Mapping, a: std.mem.Allocator) anyerror![]const Fact {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const stored = self.facts_by_predicate.get(mapping.predicate) orelse
                return &[_]Fact{};
            const result = try a.alloc(Fact, stored.len);
            for (stored, 0..) |fact, i| {
                result[i] = try fact.clone(a);
            }
            return result;
        }
    };

    // Set up mock: wrote(Author, Book) = [rel:wrote, author:$A, book:$B]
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

    const args = [_][]const u8{ "A", "B" };
    const pattern = [_]Mapping.PatternElement{
        .{ .entity_type = "rel", .value = .{ .constant = "wrote" } },
        .{ .entity_type = "author", .value = .{ .variable = "A" } },
        .{ .entity_type = "book", .value = .{ .variable = "B" } },
    };
    const mappings = [_]Mapping{.{
        .predicate = "wrote",
        .args = &args,
        .pattern = &pattern,
    }};

    // No rules needed -- just loading mapped facts
    var eval = BitmapEvaluator.init(allocator, &[_]Rule{});
    defer eval.deinit();
    try eval.loadMappedFacts(mock.fetcher(), &mappings);

    // Query: wrote("Homer", Book) should return Iliad
    // Key: bare "Homer" from entity.value.string matches bare "Homer" in query constant
    var q_terms = [_]Term{ .{ .constant = "Homer" }, .{ .variable = "Book" } };
    const results = try eval.query(.{ .predicate = "wrote", .terms = &q_terms });
    defer eval.freeQueryResults(results);

    try std.testing.expectEqual(@as(usize, 1), results.len);
    try std.testing.expectEqualStrings("Iliad", results[0].get("Book").?);
}

test "bitmap eval: fixpoint converges" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\edge("a", "b").
        \\edge("b", "c").
        \\edge("c", "a").
        \\reach(X, Y) :- edge(X, Y).
        \\reach(X, Z) :- edge(X, Y), reach(Y, Z).
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);
    try eval.evaluate();

    var q_terms = [_]Term{ .{ .variable = "X" }, .{ .variable = "Y" } };
    const results = try eval.query(.{ .predicate = "reach", .terms = &q_terms });
    defer eval.freeQueryResults(results);

    try std.testing.expectEqual(@as(usize, 9), results.len);
}

test "bitmap eval: basic negation" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\author("Homer"). author("Virgil"). author("Plato").
        \\epic_author("Homer"). epic_author("Virgil").
        \\non_epic_author(A) :- author(A), not epic_author(A).
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);
    try eval.evaluate();

    var q_terms = [_]Term{.{ .variable = "X" }};
    const results = try eval.query(.{ .predicate = "non_epic_author", .terms = &q_terms });
    defer eval.freeQueryResults(results);

    try std.testing.expectEqual(@as(usize, 1), results.len);
    try std.testing.expectEqualStrings("Plato", results[0].get("X").?);
}

test "bitmap eval: negation against empty relation" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\author("Homer"). author("Virgil"). author("Plato").
        \\not_excluded(A) :- author(A), not excluded(A).
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);
    try eval.evaluate();

    // excluded is empty, so all authors should pass negation
    var q_terms = [_]Term{.{ .variable = "X" }};
    const results = try eval.query(.{ .predicate = "not_excluded", .terms = &q_terms });
    defer eval.freeQueryResults(results);

    try std.testing.expectEqual(@as(usize, 3), results.len);
}

test "bitmap eval: multi-stratum negation" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\influenced("Homer", "Virgil").
        \\influenced("Virgil", "Dante").
        \\influenced("Virgil", "Milton").
        \\influenced_t(A, B) :- influenced(A, B).
        \\influenced_t(A, C) :- influenced(A, B), influenced_t(B, C).
        \\author("Homer"). author("Virgil"). author("Dante").
        \\author("Milton"). author("Plato").
        \\not_in_homeric_tradition(A) :- author(A), not influenced_t("Homer", A).
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);
    try eval.evaluate();

    var q_terms = [_]Term{.{ .variable = "X" }};
    const results = try eval.query(.{ .predicate = "not_in_homeric_tradition", .terms = &q_terms });
    defer eval.freeQueryResults(results);

    // Homer influences Virgil, Dante, Milton (transitively)
    // So not_in_homeric_tradition should be: Homer (not influenced by himself) and Plato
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

test "bitmap eval: unstratifiable program rejected" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\book("The Iliad").
        \\popular(B) :- book(B), not obscure(B).
        \\obscure(B) :- book(B), not popular(B).
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);

    const result = eval.evaluate();
    try std.testing.expectError(error.UnstratifiableProgram, result);
}

test "bitmap eval: binary relation negation" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\wrote("Homer", "The Iliad"). wrote("Homer", "The Odyssey").
        \\wrote("Virgil", "The Aeneid"). wrote("Plato", "The Republic").
        \\genre("The Iliad", "epic"). genre("The Odyssey", "epic").
        \\genre("The Aeneid", "epic"). genre("The Republic", "philosophy").
        \\non_epic_work(A, B) :- wrote(A, B), not genre(B, "epic").
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);
    try eval.evaluate();

    var q_terms = [_]Term{ .{ .variable = "X" }, .{ .variable = "Y" } };
    const results = try eval.query(.{ .predicate = "non_epic_work", .terms = &q_terms });
    defer eval.freeQueryResults(results);

    try std.testing.expectEqual(@as(usize, 1), results.len);
    try std.testing.expectEqualStrings("Plato", results[0].get("X").?);
    try std.testing.expectEqualStrings("The Republic", results[0].get("Y").?);
}

test "bitmap eval: wildcard in rule body" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\member_of("alice", "developers").
        \\member_of("bob", "admins").
        \\member_of("charlie", "developers").
        \\is_member(U) :- member_of(U, _).
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);
    try eval.evaluate();

    var q_terms = [_]datalog.Term{.{ .variable = "X" }};
    const results = try eval.query(.{ .predicate = "is_member", .terms = &q_terms });
    defer eval.freeQueryResults(results);

    try std.testing.expectEqual(@as(usize, 3), results.len);
}

test "bitmap eval: multiple independent wildcards" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\edge("a", "b"). edge("b", "c"). edge("c", "a").
        \\has_both(X) :- edge(X, _), edge(_, X).
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);
    try eval.evaluate();

    var q_terms = [_]datalog.Term{.{ .variable = "X" }};
    const results = try eval.query(.{ .predicate = "has_both", .terms = &q_terms });
    defer eval.freeQueryResults(results);

    // a->b and c->a, b->c and a->b, c->a and b->c -- all three nodes qualify
    try std.testing.expectEqual(@as(usize, 3), results.len);
}

// =============================================================================
// Comparison operator evaluator tests
// =============================================================================

test "bitmap eval: numeric greater-than comparison" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\score("alice", "90"). score("bob", "40"). score("carol", "75").
        \\high_score(X) :- score(X, S), S > "50".
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);
    try eval.evaluate();

    var q_terms = [_]Term{.{ .variable = "X" }};
    const results = try eval.query(.{ .predicate = "high_score", .terms = &q_terms });
    defer eval.freeQueryResults(results);

    try std.testing.expectEqual(@as(usize, 2), results.len);
    var found_alice = false;
    var found_carol = false;
    for (results) |r| {
        const x = r.get("X").?;
        if (std.mem.eql(u8, x, "alice")) found_alice = true;
        if (std.mem.eql(u8, x, "carol")) found_carol = true;
    }
    try std.testing.expect(found_alice);
    try std.testing.expect(found_carol);
}

test "bitmap eval: equality comparison" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\color("red"). color("blue"). color("green").
        \\is_blue(X) :- color(X), X = "blue".
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);
    try eval.evaluate();

    var q_terms = [_]Term{.{ .variable = "X" }};
    const results = try eval.query(.{ .predicate = "is_blue", .terms = &q_terms });
    defer eval.freeQueryResults(results);

    try std.testing.expectEqual(@as(usize, 1), results.len);
    try std.testing.expectEqualStrings("blue", results[0].get("X").?);
}

test "bitmap eval: not-equal comparison" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\color("red"). color("blue"). color("green").
        \\not_blue(X) :- color(X), X != "blue".
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);
    try eval.evaluate();

    var q_terms = [_]Term{.{ .variable = "X" }};
    const results = try eval.query(.{ .predicate = "not_blue", .terms = &q_terms });
    defer eval.freeQueryResults(results);

    try std.testing.expectEqual(@as(usize, 2), results.len);
}

test "bitmap eval: chained range comparison" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\val("5"). val("10"). val("15"). val("20"). val("25").
        \\in_range(X) :- val(X), X >= "10", X < "25".
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);
    try eval.evaluate();

    var q_terms = [_]Term{.{ .variable = "X" }};
    const results = try eval.query(.{ .predicate = "in_range", .terms = &q_terms });
    defer eval.freeQueryResults(results);

    // 10, 15, 20 are in range [10, 25)
    try std.testing.expectEqual(@as(usize, 3), results.len);
}

test "bitmap eval: comparison combined with negation" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\score("alice", "90"). score("bob", "40"). score("carol", "75").
        \\banned("carol").
        \\eligible(X) :- score(X, S), S > "50", not banned(X).
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);
    try eval.evaluate();

    var q_terms = [_]Term{.{ .variable = "X" }};
    const results = try eval.query(.{ .predicate = "eligible", .terms = &q_terms });
    defer eval.freeQueryResults(results);

    // alice scores > 50 and is not banned; carol scores > 50 but is banned
    try std.testing.expectEqual(@as(usize, 1), results.len);
    try std.testing.expectEqualStrings("alice", results[0].get("X").?);
}

test "bitmap eval: string fallback comparison" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\word("apple"). word("banana"). word("cherry").
        \\before_c(X) :- word(X), X < "cherry".
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);
    try eval.evaluate();

    var q_terms = [_]Term{.{ .variable = "X" }};
    const results = try eval.query(.{ .predicate = "before_c", .terms = &q_terms });
    defer eval.freeQueryResults(results);

    // "apple" and "banana" are lexicographically before "cherry"
    try std.testing.expectEqual(@as(usize, 2), results.len);
}

test "bitmap eval: bare number in comparison" {
    const allocator = std.testing.allocator;

    var parser = datalog.Parser.init(allocator,
        \\points("Alice", 28). points("Bob", 12). points("Carol", 75).
        \\high(X) :- points(X, S), S > 20.
    );
    defer parser.deinit();
    const parsed = try parser.parseProgram();

    var eval = BitmapEvaluator.init(allocator, parsed.rules);
    defer eval.deinit();
    try eval.addGroundFacts(parsed.rules);
    try eval.evaluate();

    var q_terms = [_]Term{.{ .variable = "X" }};
    const results = try eval.query(.{ .predicate = "high", .terms = &q_terms });
    defer eval.freeQueryResults(results);

    try std.testing.expectEqual(@as(usize, 2), results.len);
    var found_alice = false;
    var found_carol = false;
    for (results) |r| {
        const x = r.get("X").?;
        if (std.mem.eql(u8, x, "Alice")) found_alice = true;
        if (std.mem.eql(u8, x, "Carol")) found_carol = true;
    }
    try std.testing.expect(found_alice);
    try std.testing.expect(found_carol);
}
