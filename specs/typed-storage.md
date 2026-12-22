# Typed hypergraph storage and the zetalog boundary

Status: implemented for storage and CLI. Five primitive types and a new format
were approved; legacy databases require re-ingestion. Zetalog integration and
full typed rule evaluation remain future work.

## Public model

`kb_store` exports `Entity { type, value }`, `Value`, `ValueType`, `Fact`,
`FactInput`, `FactStore`, and key utilities independently of a Datalog engine.
`Entity.string(domain, text)` constructs a borrowed string identity. Entity
and Value clones own their data; explicit deinit methods release owned data.
Returned facts and entity listings are owned, never borrowed LMDB page slices.

Primitive tags are boolean=1, integer=2, float=3, string=4, bytes=5. Integer
means signed i64; float means finite f64. Negative zero canonicalizes to positive
zero. Strings are valid UTF-8 with exact byte identity and no normalization.
Bytes are arbitrary binary. Domains are nonempty UTF-8 with no NUL. Identity
includes domain, tag, and canonical value; no implicit cross-type conversions
occur. Application concepts such as IPs and UUIDs are not primitive tags.

## Format version 1

The LMDB main database holds key `\x00kb-format` with value `KB\x00\x01`.
An empty environment is initialized atomically; any nonempty unversioned or
unknown-version environment is rejected without committing changes. There is
no format sniffing, automatic migration, or destructive reset.

Entity keys are `[domain UTF-8] 00 [primitive tag] [payload]`. Boolean payloads
are one byte, 0 or 1. Signed integers use sign-bit-flipped big-endian encoding.
Floats use the standard sign-dependent sortable IEEE bit transform. Strings
and bytes use their remaining bytes verbatim. Decoding validates canonical
forms, including finite floats and positive zero.

Fact records are `KBF\x01`, big-endian u64 fact ID, big-endian u32 participant
count, followed by each participant as a u32 key length and an encoded entity
key. A one-byte source-present flag follows; if set, a u32 length and source
bytes follow it. Null and empty source values remain distinct. Trailing bytes,
unknown versions, invalid flags, and malformed identities are rejected.
Records preserve participant order and repetition. Index membership is a set.

The four named indexes retain their names. `entity_list` now maps domain to
complete encoded entity keys rather than untyped strings; `listEntities` returns
owned `[]Value` sorted by tag then value. IDs are allocated from the highest
committed fact key inside the LMDB writer transaction, and decoded fact IDs
must agree with their database keys.

## Limits and transaction behavior

Indexed entity keys must fit `FactStore.maxEntityKeySize()`, obtained from the
actual LMDB environment. Record buffers are dynamically allocated; the default
read/write record size limit is 16 MiB and can be configured through
`Options.max_fact_bytes`. Fact field lengths are bounded by u32 encodings.
Large payload storage or indirection is separate future work.

`addFacts` is atomic. The CLI commits batches of 50,000 facts; errors discard
the pending batch but cannot undo earlier commits. The public API supplies its
allocator and std.Io. Named roles, deletion, user-controlled read snapshots,
and a change stream are not part of this increment.

## CLI representation

A string entity retains `["domain", "text"]` shorthand. Tagged values are
`{"boolean":true}`, `{"integer":"443"}`, `{"float":1.25}`,
`{"string":"text"}`, and `{"bytes":"00ff"}`. Exact JSON integer tokens are
also accepted, but floats are never coerced to integer. Integer output uses
decimal strings to preserve all i64 values through JSON consumers. Bytes use
hex. `get --value <domain> <tagged JSON>` supports typed lookup. Listings retain
tags; malformed JSON and unsupported values fail explicitly.

See `examples/typed_store.zig` for a storage-only embedding example.

## Boundary with zetalog

| Concern | kb responsibility | zetalog responsibility |
| --- | --- | --- |
| Identity and values | Domain-aware entity identity, stable fact IDs, typed persistence | Explicit value semantics and lossless input/output |
| Joins | Indexed reads, eventually a consistent read snapshot | Relation indexes, join planning and rule evaluation |
| Recursion and negation | Supply a stable set of base facts | Semi-naive fixpoint evaluation and stratification |
| Provenance | Preserve source fact IDs and metadata | Track derivation/rule evidence; storage can persist it later |
| Aggregation | Deliver typed values and defined iteration | Aggregate semantics and execution |
| Incremental updates | Eventually expose committed changes with stable ordering | Maintain derived relations and invalidate stale derivations |
| Scheme/other hosts | Stable ownership and error contracts for storage operations | Language bindings for interrogation and evaluation |

The adapter must not erase entity domains or stringify typed values to make
an engine accept them. The current loader rejects non-string mapped arguments
and cross-domain bare-name collisions; repeated pattern variables match complete
entity identities. Full typed query semantics and replacing the bundled engine
remain zetalog integration work. Do not add a second general engine to kb.

## Acceptance checks for typed storage

- Round-trip every supported type through insert, close/reopen, and query.
- Distinguish identical-looking values with different domains or value tags.
- Cover numeric extremes, float canonicalization, invalid UTF-8, embedded zero bytes, and empty byte strings.
- List entities without losing tags; verify order within each type.
- Preserve order, multiplicity, source metadata, and fact IDs in records.
- Validate transaction rollback and allocator failure paths for owned values.
- Reject truncated/unknown formats and test the selected compatibility policy.
- Exercise the same operations through a small embedding example and the CLI.

## Zetalog assessment

The local checkout is still the initial extraction at `6eae2d9`, targeting
Zig 0.16.0 with an older rawr pin. Recursion, bitmap indexes, semi-naive
iteration, and stratified negation exist. This is a restricted evaluator:
predicates have arity one or two; rule evaluation handles at most two positive
atoms; two-atom joins currently require binary relations and a shared variable.
Some unsupported forms are silently skipped, and fixpoint iteration has a
10,000-iteration cap without a completion error. Those correctness contracts
should be addressed before adding provenance, aggregation, or incremental
maintenance. Semi-naive evaluation within one run does not itself provide
incremental maintenance across committed database changes.

No derivation-provenance, aggregate, update-maintenance, or Scheme interface
was found in the public API. First align its toolchain and dependency pins,
then make unsupported cases explicit, establish typed tuple input/output, and
replace kb's duplicate engine through the adapter.

The unchanged zetalog checkout passed 72 tests under its declared Zig 0.16.0
toolchain in a disposable copy. That verifies its existing suite, not general
Datalog coverage or the proposed typed-value interface.
