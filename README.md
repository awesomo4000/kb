# kb

A hypergraph fact store with Datalog queries, backed by LMDB and roaring bitmaps.

## Core Idea

Everything is stored as **facts** — hyperedges connecting typed entities:

```json
{"edges": [["rel", "plays_for"], ["player", "Alice"], ["team", "Rockets"]], "source": "league"}
```

Query from any angle:
```bash
kb get player/Alice          # What team is Alice on?
kb get team/Rockets          # Who plays for the Rockets?
kb get rel/plays_for         # All player-team relationships
```

## Install

Dependencies are pinned to zig-lmdb 0.3.1 and rawr 0.17.1.


```bash
zig build   # Requires Zig 0.17.1
```

## Embedding storage without Datalog

The `kb_store` module exports `FactStore`, `FactInput`, `Fact`, `Entity`,
`Value`, `ValueType`, `ReadSnapshot`, streaming iterators, and entity-key utilities.
It depends on zig-lmdb 0.3.1 (LMDB 1.0.4); it does not
import the Datalog engine or roaring bitmaps. Select the storage-only build
when adding the package:

```zig
const dep = b.dependency("kb", .{
    .target = target,
    .optimize = optimize,
    .@"storage-only" = true,
});
app.root_module.addImport("kb_store", dep.module("kb_store"));
```

```zig
const kb = @import("kb_store");

var store = try kb.FactStore.open(allocator, io, .{ .path = "/tmp/my-kb" });
defer store.close();
const id = try store.addFact(&.{
    kb.Entity.string("rel", "wrote"),
    kb.Entity.string("author", "Homer"),
    kb.Entity.string("book", "Odyssey"),
}, "library");
const fact = (try store.getFact(id, allocator)).?;
defer fact.deinit(allocator);
```

The application supplies its allocator and `std.Io` (for example, `init.io`
in a Zig executable). Returned facts own their data. Free returned ID slices with the supplied
allocator. `listEntities` returns `[]Value`: call `deinit(allocator)` on each
value before freeing the slice. `listEntityTypes` returns owned strings. `addFacts` commits an entire batch atomically.
Fact IDs are allocated within the write transaction and survive reopening.
Facts are append-only; the API does not yet expose deletion.

Use a snapshot for reads that must see the same committed state:

```zig
var snapshot = try store.snapshot();
defer snapshot.deinit();
var ids = try snapshot.factsByEntity(kb.Entity.string("author", "Homer"), allocator);
defer ids.deinit();
while (try ids.next()) |fact_id| {
    const fact = (try snapshot.getFact(fact_id, allocator)).?;
    defer fact.deinit(allocator);
    // Use this fact. Later writes are invisible to this snapshot.
}
```

Snapshots also expose `facts()`, `entities(domain, allocator)`, and `entityTypes()`
iterators. Each `next(allocator)` returns an owned fact, value, or domain string;
ID iterators return scalar IDs. Snapshot collectors provide the same
`getFactsByEntity`, `listEntities`, and `listEntityTypes` methods as the store.
Store convenience methods each open their own short-lived snapshot. The CLI
and `HypergraphFetcher` use a single snapshot across a complete read operation;
fetcher initialization is fallible and requires `deinit()` before closing its store.

Close iterators before their snapshot, and snapshots before their store. These
handles own resources and must not be copied or used concurrently. Separate
snapshots may coexist on one thread or across threads while writes continue;
sharing a store across threads requires a thread-safe allocator. Keep snapshots
short-lived because their old pages remain pinned until they close. An iterator
error ends that iteration; discard it or create a new iterator to retry.

The legacy interner and bitmap persistence helpers open additional named
databases through `store.env`. Serialize those helper calls externally;
the concurrency contract above applies to the `FactStore` storage API.

Run storage tests independently with:

```sh
zig build test-storage -Dstorage-only=true
```

This includes snapshot, concurrent-access, full-map rollback, and interrupted
writer tests. The latter kills a child with an uncommitted transaction on
Linux/macOS; it tests process interruption, not power-failure durability.

## Primitive values and format compatibility

KB supports five primitives: `boolean` (`bool`), `integer` (`i64`), `float`
(finite `f64`), `string` (UTF-8), and `bytes` (arbitrary binary). Entity identity
includes its domain, primitive tag, and value. Integer `1`, float `1.0`, and
string `"1"` are distinct. Float negative zero is normalized to positive zero;
NaN and infinities are rejected. Strings use exact UTF-8 bytes with no implicit
normalization or case folding. IP addresses, UUIDs, dates, and similar domain
concepts are application conventions, not built-in scalar types.

```zig
.{ .type = "edition", .value = .{ .integer = 2 } }
.{ .type = "rating", .value = .{ .float = 4.5 } }
.{ .type = "verified", .value = .{ .boolean = true } }
.{ .type = "external-id", .value = .{ .bytes = &.{ 0, 255 } } }
```

Records preserve participant order and repetition. Entity listings deduplicate
identities and sort by primitive tag, then value (numeric order within integer
and float types; byte order for strings and bytes).

**This is a new storage format.** Legacy or unknown-version environments fail
with `UnsupportedStorageVersion`; KB does not migrate or erase them. Use a new
directory and re-ingest your source data. Standalone record decoding also
checks its format version. The old string `.id` field is replaced by `.value`;
`Entity.string(domain, text)` is a convenience constructor.

Indexed entities must fit `store.maxEntityKeySize()` including the domain and
tag. This is LMDB's actual environment limit. Oversized identities fail with
`EntityKeyTooLarge`. Records are dynamically sized, with a configurable
`Options.max_fact_bytes` read/write limit (16 MiB by default). Bytes are indexed
identities, not unlimited blob columns. Keep large payloads outside these keys.

An embedding example uses only `kb_store`:

```sh
zig build example-storage -Dstorage-only=true -- /tmp/my-kb
```

See [examples/typed_store.zig](examples/typed_store.zig).

## Usage

```bash
kb ingest data.jsonl          # Load facts from JSONL
kb get team/                  # Browse entities
kb datalog rules.dl           # Run Datalog rules and queries
```

## Fact Format

Each fact connects multiple typed entities as a hyperedge. The store indexes every entity for fast lookups from any direction.

```json
{"edges": [["rel", "won"], ["team", "Wolves"], ["team", "Rockets"]], "source": "league"}
```

String values retain the JSON shorthand shown above. Other primitives use an
explicit one-key object. Integer strings preserve the full signed 64-bit range;
exact integer JSON tokens are also accepted. Bytes use hexadecimal:

```json
{"edges":[["author","Homer"],["edition",{"integer":"2"}],["rating",{"float":4.5}],["verified",{"boolean":true}],["external-id",{"bytes":"00ff"}]],"source":"library"}
```

Listings print tagged values so types stay visible. String path lookups remain
available; use `--value` for typed lookups:

```sh
kb get --value edition '{"integer":"2"}'
kb get --value external-id '{"bytes":"00ff"}'
```

Malformed records fail with a line number. Ingest commits batches of up to
50,000 facts; an error on a later batch does not undo previously committed batches.

Use `@map` directives in `.dl` files to bridge hypergraph facts into Datalog predicates:
```prolog
@map plays_for(P, T) = [rel:plays_for, player:P, team:T].
@map won(W, L) = [rel:won, team:W, team:L].
```

Mappings currently require the same entity order and count as the stored fact,
and at least one constant entity to anchor the lookup.

The bundled Datalog evaluator still accepts only string-valued mapped
arguments. It returns `UnsupportedMappedValue` for typed arguments and
`AmbiguousMappedIdentity` when the same bare string occurs in different mapped
entity domains. Typed bitmap ingestion preserves complete identities, but full
typed Datalog evaluation belongs in the upcoming zetalog integration. `kb` still
contains its original engine; this change does not complete that extraction.

## Language Features

kb uses Datalog — a declarative language where you define rules that derive new facts from existing ones. The engine applies rules repeatedly until no new facts are derived (fixpoint).

The bundled evaluator supports unary and binary predicates, one positive body
atom, or two binary body atoms sharing exactly one variable. Two-atom joins with
repeated variables inside an atom are also unsupported. Other join/body shapes
return explicit errors. Predicate arities must agree, facts must be ground, and
head/filter variables must be bound by positive body atoms. CLI queries accept
one atom; expose a supported conjunction through a rule before querying it.

`BitmapEvaluator.max_iterations` defaults to 10,000 delta rounds per stratum.
Exhaustion returns `IterationLimitExceeded`. A failed evaluation can leave
partial in-memory state; discard the evaluator instead of using it as a complete
result. General rule evaluation and atomic engine sessions belong to zetalog.

### Rules and recursion

```prolog
won("Wolves", "Rockets").
won("Bears", "Wolves").

% Direct rule
dominates(A, B) :- won(A, B).

% Recursive — finds the full chain no matter how deep
dominates(A, C) :- won(A, B), dominates(B, C).

?- dominates("Bears", X).   % X = Wolves, X = Rockets
```

### Wildcards

Use `_` to ignore a position. Each `_` is independent.

```prolog
has_roster(T) :- plays_for(_, T).   % any team with at least one player
```

### Stratified negation

`not` filters out bindings where a fact exists. Variables in negated atoms must appear in a positive atom in the same rule (safety requirement). Rules with negation are automatically stratified.

```prolog
loser(T) :- won(_, T).
unbeaten(T) :- team(T), not loser(T).
```

### Comparison operators

`=`, `!=`, `<`, `>`, `<=`, `>=` filter bindings without generating new facts. Both sides must be bound by a positive atom. Numeric when both values parse as integers, lexicographic otherwise.

```prolog
high_scorer(P) :- points(P, Pts), Pts >= "20".
mid_range(P)   :- points(P, Pts), Pts >= "10", Pts < "20".
rivals(A, B)   :- won(A, B), A != B.
```

### Putting it together

A complete example combining all features — see `tests/fixtures/demo.dl`:

```prolog
% Facts
plays_for("Alice", "Rockets").  plays_for("Carol", "Wolves").
points("Alice", "28").          points("Carol", "35").
won("Wolves", "Rockets").       won("Bears", "Wolves").

% Recursive dominance
dominates(A, B) :- won(A, B).
dominates(A, C) :- won(A, B), dominates(B, C).

% Negation: teams with no losses
loser(T) :- won(_, T).
unbeaten(T) :- team(T), not loser(T).

% Comparisons + recursion: high scorers on dominant teams
high_on_team(P, T) :- points(P, Pts), Pts >= "20", plays_for(P, T).
top_threat(P) :- high_on_team(P, T), dominates(T, "Rockets").

?- top_threat(P).   % Carol (Wolves dominate Rockets, Carol scored 35)
```

## Evaluation

Rules are evaluated using a bitmap-based semi-naive engine. Relations are stored as roaring bitmap sets, and joins are computed via bitmap intersection. Stratification handles negation by partitioning rules into layers evaluated in dependency order.

## Storage

LMDB provides memory-mapped, concurrent-read storage. Data persists in the `.kb/` directory.

## License

MIT
