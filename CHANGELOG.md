# Changelog

## Unreleased - 12/22/2026

- Pin Zig 0.17.1, zig-lmdb 0.3.1 (LMDB 1.0.4), and rawr 0.17.1.
- Migrate library, CLI, tests, and benchmark I/O and container APIs.
- Export a standalone `kb_store` module and storage-only build option.
- Allocate fact IDs within the LMDB write transaction to preserve existing facts after reopening and roll back failed batches.
- Initialize indexes when opening a store so empty-store reads return empty results.
- Avoid aborting LMDB transactions after commit has consumed them.
- Reject truncated fact records and clean up partial allocations on decode failures.
- Validate serialization length fields before narrowing integer conversions.
- Add persistence, rollback, empty-store, truncation, and allocation-failure regression tests.
- Restore full CLI/Datalog builds with the published rawr release; storage-only builds do not fetch or build rawr.
- Fix entity and entity-type listing leaks when allocating the result list fails.
- Replace domain-specific scalar tags with boolean, i64, finite f64, UTF-8 string, and bytes throughout the public entity API, records, and indexes.
- Introduce explicit environment and record versions; reject legacy databases for re-ingestion without overwriting them.
- Preserve domain/type identity, canonicalize floating-point zero, and retain ordered/repeated fact participants and null versus empty source metadata.
- Replace fixed record/key buffers with sized allocations and explicit LMDB index and configurable record limits.
- Add tagged JSON ingestion, typed CLI lookup/display, and a standalone embedding example.
- Reject unsupported typed Datalog mappings and ambiguous domain projections; enforce repeated mapping variable identity.
- Add typed round-trip, boundary, malformed-format, ownership, rollback, and legacy-format regression coverage.
- Update CI to Zig 0.17.1 and run end-to-end tests in isolated temporary databases.
- Add explicit read snapshots and streaming fact, entity, domain, and matching-ID iterators with owned results.
- Reuse committed database handles and support independent snapshots on the same thread or across threads.
- Keep CLI lookups and complete Datalog mapping loads on one consistent snapshot.
- Test concurrent readers/writers, full-map batch rollback, and recovery after terminating an uncommitted child writer.
- Reject unsupported evaluator rule/query shapes, inconsistent arities, and unsafe heads instead of returning incomplete answers.
- Report fixpoint iteration exhaustion and propagate allocation errors during rule matching.
- Correct grounded unary rules, constant join heads, and repeated-variable query matching.
- Preserve interned IDs through allocation failure and reject malformed or duplicate persisted IDs.
- Make legacy relation construction, insertion, and bitmap loading safe to clean up after allocation failures; discard relations after a failed insert.
