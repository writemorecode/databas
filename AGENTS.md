# Databas contributor guide

Databas is an educational relational database in a Rust 2024 workspace. Use the toolchain pinned in `rust-toolchain.toml` and run Cargo commands from the repository root unless noted otherwise.

## Where changes belong

| Path | Responsibility |
| --- | --- |
| `crates/sql-parser/` | SQL lexer, parser, and AST. Does not depend on the engine. |
| `crates/query/` | Binding, planning, access-path selection, `EXPLAIN`, and execution of parsed statements. Depends on the parser and relational layers. |
| `crates/relational/` | SQL-independent types, schemas, catalog, tuples, tables, indexes, constraints, logical locks, and statement/transaction scopes. Depends on storage. |
| `crates/storage/` | Byte-oriented B+-trees, page layout and I/O, allocation, WAL, checkpointing, recovery, and physical transactions. Does not depend on SQL or relational types. |
| `src/` | SQL sessions and transaction commands, request-level parameter validation, TCP protocol, client, and server. `src/core/` is a compatibility re-export facade, not an implementation layer. |

Binaries live in `src/bin/`, including the `tpc-c` stress runner. See the [benchmark instructions](README.md#tpc-c-derived-stress-benchmark) for reproducible runs.

## Documentation

Do not modify `README.md` or create new Markdown files for documentation.

## Development checks

```sh
cargo test --workspace --locked
cargo fmt --all --check
cargo clippy --workspace --locked --no-deps --all-targets --all-features
```

For a focused Rust test, use `cargo test --locked -p <package> <filter>` (for example, `-p databas-relational`). CI runs `cargo nextest run --workspace --locked`, then `cargo test --workspace --locked --doc`, and also builds docs with `cargo doc --workspace --locked --no-deps --all-features`. To try the TCP interface locally, start `cargo run --bin server`, then run `cargo run --bin client` in another terminal.

## Testing changes

- **SQL behavior:** Add or extend `.test` fixtures under `tests/query/cases/` using the [fixture DSL](README.md#query-execution-tests). Each case gets a fresh database. Use `ORDER BY` when asserting the order of multiple rows. Use `expect plan` for access-path regressions and assert results too when correctness is at stake.
- **Rust behavior outside storage:** Keep unit tests near the implementation and put cross-module or API coverage in the relevant crate's `tests/` or the root `tests/`. Use `tempfile` for database files. Prefer deterministic tests that run by default.
- **Storage behavior:** Add coverage to the deterministic simulator in `crates/storage/src/simulation/`, not to standalone storage tests. A standalone regression test is an exception for a real bug found by the simulator; record the failing seed and event count. Prefer engine invariant checks exercised by the simulator, with debug assertions enabled.

```sh
# Run all SQL fixtures, or select a case by file and name.
cargo test --locked --test query
cargo test --locked --test query -- --file tests/query/cases/session.test rollback_leaves_table_empty

# Exercise storage with injected I/O faults and restarts.
CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=true cargo run --release --locked \
  -p databas-storage --features simulation --bin storage-sim -- --seed 42 --duration 15m
```

For a quick deterministic simulator run, use `--events N` instead of `--duration 15m`. To replay a failure, use the same build and the reported seed and event count. A workspace test run is not a substitute for running the simulator on a storage change.

## Implementation conventions

- Follow `rustfmt.toml` and the workspace Clippy lints in `Cargo.toml`. Use typed errors and propagate `Result` rather than introducing `unwrap`, `expect`, or panics in production paths. Use checked conversions rather than lossy casts.
- Keep SQL semantics out of storage and transport concerns out of the query crate. When adding SQL syntax, cover parsing and end-to-end behavior; put constraint enforcement in the relational layer so it applies to non-SQL callers too.
- Treat page, WAL, doublewrite, catalog, and protocol layouts as compatibility surfaces. For changes that affect them, describe compatibility and recovery implications in your change summary. See the [database file format guidance](README.md#database-file-format) for context.
