# Stability and release gates

## Rust API

Before 1.0, patch releases on the same `0.x` line preserve source compatibility. CI compares each of the five public libraries with its latest non-yanked stable release on crates.io using `cargo-semver-checks` under patch rules. A breaking change fails the same-minor check. A new `0.(x+1).0` line, including development builds, runs the same comparison for review. Intentional changes require migration notes in the [changelog](../CHANGELOG.md).

## Files

For the supported SQL and storage subset, SQLite Format 3 databases written by released versions remain readable by newer `sqlite-rs` versions and SQLite 3.54.1. Rust API changes do not require a file migration. Retain committed WAL frames or checkpoint before copying a file. Register equivalent functions and collations on each reader. Use the [compatibility matrix](compatibility-matrix.md) for feature limits and the [storage guide](storage-format.md) for locking, recovery and platform-specific guarantees.

Starting in v0.12.0, sqlite-rs syncs the parent directory after rollback journal deletion under both FULL and EXTRA on Unix. A power loss before this barrier can restore the journal. A post-unlink sync error cannot undo an already visible commit. The simulator tests lost directory updates with successful barriers and separately reports I/O faults. Windows directory sync is a no-op.

## Release certification

- Keep unsafe Rust forbidden. Run formatting, Clippy, docs, the wasm library build and both workspace test configurations.
- Require SQLite 3.54.1 with zero skipped oracle suites. Run the full 150,000-case differential workflow before tagging.
- Run the release fault sweeps and require zero `live_unusable` findings. Check application databases and exported snapshots in both engines.

## SQL logic tests

Set `SQLITE3_BIN` to the pinned executable and `SQLITE_RS_REQUIRE_ORACLE=1`. Run `cargo test --locked --offline -p sqlite-rs-core --test sqllogictest_runner -- --nocapture`. The runner compares the same expected records against SQLite and fresh DELETE and WAL databases. Set `SQLITE_RS_SLT_DIR` to add a trusted external directory of `.test` files recursively. Files execute SQL locally. Engine conditionals and `halt` delimit applicable records. Unsupported directives and result mismatches fail the run.
