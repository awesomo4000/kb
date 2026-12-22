const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    // Sanitizer options
    const sanitize_thread = b.option(bool, "sanitize-thread", "Enable ThreadSanitizer") orelse false;

    // LMDB dependency
    const lmdb_dep = b.dependency("lmdb", .{
        .target = target,
        .optimize = optimize,
    });
    const lmdb_mod = lmdb_dep.module("lmdb");

    // Standalone hypergraph storage: no Datalog or bitmap dependency.
    const storage_mod = b.addModule("kb_store", .{
        .root_source_file = b.path("src/storage.zig"),
        .target = target,
        .optimize = optimize,
    });
    storage_mod.addImport("lmdb", lmdb_mod);
    const storage_tests_mod = b.createModule(.{
        .root_source_file = b.path("tests/storage.zig"),
        .target = target,
        .optimize = optimize,
    });
    storage_tests_mod.addImport("kb_store", storage_mod);
    storage_tests_mod.addImport("lmdb", lmdb_mod);
    const storage_tests = b.addTest(.{ .root_module = storage_tests_mod });
    const run_storage_tests = b.addRunArtifact(storage_tests);
    const storage_unit_tests = b.addTest(.{ .root_module = storage_mod });
    const run_storage_unit_tests = b.addRunArtifact(storage_unit_tests);
    const storage_step = b.step("test-storage", "Test standalone hypergraph storage");
    storage_step.dependOn(&run_storage_tests.step);
    storage_step.dependOn(&run_storage_unit_tests.step);

    const snapshot_mod = b.createModule(.{
        .root_source_file = b.path("tests/snapshot.zig"),
        .target = target,
        .optimize = optimize,
    });
    snapshot_mod.addImport("kb_store", storage_mod);
    snapshot_mod.addImport("lmdb", lmdb_mod);
    const snapshot_tests = b.addTest(.{ .root_module = snapshot_mod });
    const run_snapshot_tests = b.addRunArtifact(snapshot_tests);
    b.step("test-snapshot", "Test consistent snapshots and streaming reads").dependOn(&run_snapshot_tests.step);
    storage_step.dependOn(&run_snapshot_tests.step);

    const worker_mod = b.createModule(.{
        .root_source_file = b.path("tests/persistence_worker.zig"),
        .target = target,
        .optimize = optimize,
    });
    worker_mod.addImport("kb_store", storage_mod);
    worker_mod.addImport("lmdb", lmdb_mod);
    const persistence_worker = b.addExecutable(.{ .name = "persistence-worker", .root_module = worker_mod });
    const persistence_options = b.addOptions();
    persistence_options.addOptionPath("worker_path", persistence_worker.getEmittedBin());
    const persistence_mod = b.createModule(.{
        .root_source_file = b.path("tests/persistence.zig"),
        .target = target,
        .optimize = optimize,
    });
    persistence_mod.addImport("kb_store", storage_mod);
    persistence_mod.addImport("lmdb", lmdb_mod);
    persistence_mod.addOptions("persistence_options", persistence_options);
    const persistence_tests = b.addTest(.{ .root_module = persistence_mod });
    const run_persistence_tests = b.addRunArtifact(persistence_tests);
    b.step("test-persistence", "Test concurrent access and transaction recovery").dependOn(&run_persistence_tests.step);
    storage_step.dependOn(&run_persistence_tests.step);

    const example_mod = b.createModule(.{
        .root_source_file = b.path("examples/typed_store.zig"),
        .target = target,
        .optimize = optimize,
    });
    example_mod.addImport("kb_store", storage_mod);
    const example = b.addExecutable(.{ .name = "typed-store", .root_module = example_mod });
    const run_example = b.addRunArtifact(example);
    run_example.addPassthruArgs();
    b.step("example-storage", "Run the standalone typed storage example").dependOn(&run_example.step);

    if (b.option(bool, "storage-only", "Build only the standalone storage module") orelse false) return;

    // Rawr (roaring bitmap) dependency
    const rawr_dep = b.lazyDependency("rawr", .{
        .target = target,
        .optimize = optimize,
    }) orelse return;
    const rawr_mod = rawr_dep.module("rawr");

    // Main library module
    const lib_mod = b.addModule("kb", .{
        .root_source_file = b.path("src/lib.zig"),
        .target = target,
        .optimize = optimize,
    });
    lib_mod.addImport("lmdb", lmdb_mod);
    lib_mod.addImport("rawr", rawr_mod);

    // Main executable
    const exe_mod = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
    });
    exe_mod.addImport("lmdb", lmdb_mod);
    exe_mod.addImport("kb", lib_mod);

    const exe = b.addExecutable(.{
        .name = "kb",
        .root_module = exe_mod,
    });
    b.installArtifact(exe);

    // Run command
    const run_cmd = b.addRunArtifact(exe);
    run_cmd.step.dependOn(b.getInstallStep());
    run_cmd.addPassthruArgs();
    const run_step = b.step("run", "Run kb");
    run_step.dependOn(&run_cmd.step);

    // Unit tests
    const lib_test_mod = b.createModule(.{
        .root_source_file = b.path("src/lib.zig"),
        .target = target,
        .optimize = optimize,
        .sanitize_thread = sanitize_thread,
    });
    lib_test_mod.addImport("lmdb", lmdb_mod);
    lib_test_mod.addImport("rawr", rawr_mod);

    const lib_tests = b.addTest(.{
        .root_module = lib_test_mod,
    });

    const run_lib_tests = b.addRunArtifact(lib_tests);
    const test_step = b.step("test", "Run unit tests");
    test_step.dependOn(&run_lib_tests.step);

    // Integration tests
    const integration_mod = b.createModule(.{
        .root_source_file = b.path("tests/integration.zig"),
        .target = target,
        .optimize = optimize,
        .sanitize_thread = sanitize_thread,
    });
    integration_mod.addImport("lmdb", lmdb_mod);
    integration_mod.addImport("kb", lib_mod);

    const integration_tests = b.addTest(.{
        .root_module = integration_mod,
    });

    const run_integration_tests = b.addRunArtifact(integration_tests);
    const integration_step = b.step("test-integration", "Run integration tests");
    integration_step.dependOn(&run_integration_tests.step);

    // String interner tests (LMDB persistence)
    const interner_test_mod = b.createModule(.{
        .root_source_file = b.path("tests/string_interner_test.zig"),
        .target = target,
        .optimize = optimize,
        .sanitize_thread = sanitize_thread,
    });
    interner_test_mod.addImport("lmdb", lmdb_mod);
    interner_test_mod.addImport("kb", lib_mod);

    const interner_tests = b.addTest(.{
        .root_module = interner_test_mod,
    });

    const run_interner_tests = b.addRunArtifact(interner_tests);
    const interner_step = b.step("test-interner", "Run string interner tests");
    interner_step.dependOn(&run_interner_tests.step);

    // All tests
    const all_tests_step = b.step("test-all", "Run all tests");
    all_tests_step.dependOn(&run_storage_tests.step);
    all_tests_step.dependOn(&run_snapshot_tests.step);
    all_tests_step.dependOn(&run_persistence_tests.step);
    all_tests_step.dependOn(&run_storage_unit_tests.step);
    all_tests_step.dependOn(&run_lib_tests.step);
    all_tests_step.dependOn(&run_integration_tests.step);
    all_tests_step.dependOn(&run_interner_tests.step);

    // Benchmark
    const bench_mod = b.createModule(.{
        .root_source_file = b.path("tests/bench.zig"),
        .target = target,
        .optimize = .fast,
    });
    bench_mod.addImport("lmdb", lmdb_mod);
    bench_mod.addImport("kb", lib_mod);

    const bench_exe = b.addExecutable(.{
        .name = "bench",
        .root_module = bench_mod,
    });

    const run_bench = b.addRunArtifact(bench_exe);
    const bench_step = b.step("bench", "Run benchmark");
    bench_step.dependOn(&run_bench.step);

    // Fuzz corpus tests
    const fuzz_test = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/fuzz.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    fuzz_test.root_module.addImport("lmdb", lmdb_mod);
    fuzz_test.root_module.addImport("kb", lib_mod);

    const run_fuzz_test = b.addRunArtifact(fuzz_test);
    const fuzz_step = b.step("test-fuzz", "Run fuzz corpus tests");
    fuzz_step.dependOn(&run_fuzz_test.step);

    // Raw LMDB benchmark
    const bench_raw_mod = b.createModule(.{
        .root_source_file = b.path("tests/bench_raw.zig"),
        .target = target,
        .optimize = .fast,
    });
    bench_raw_mod.addImport("lmdb", lmdb_mod);

    const bench_raw_exe = b.addExecutable(.{
        .name = "bench-raw",
        .root_module = bench_raw_mod,
    });

    const run_bench_raw = b.addRunArtifact(bench_raw_exe);
    const bench_raw_step = b.step("bench-raw", "Run raw LMDB benchmark");
    bench_raw_step.dependOn(&run_bench_raw.step);
    const check_step = b.step("check", "Compile CLI and benchmarks without running them");
    check_step.dependOn(&exe.step);
    check_step.dependOn(&example.step);
    check_step.dependOn(&bench_exe.step);
    check_step.dependOn(&bench_raw_exe.step);
}
