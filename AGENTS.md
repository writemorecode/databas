# Repository Guidelines

## Project Structure & Module Organization
`databas` is a Rust 2024 workspace for a SQLite-inspired embedded relational database.
- `crates/storage/` owns byte-oriented B+-trees, pages, disk I/O, page caching, WAL, recovery, and physical transactions. It has no SQL or relational dependencies.
- `crates/relational/` builds SQL-independent schemas, tuples, catalog, tables, indexes, locking, and scoped transactions on storage.
- `crates/sql-parser/` owns the lexer, parser, AST, and parser property tests, with no engine dependencies.
- `crates/query/` owns logical and physical planning, optimization, and query execution over the relational crate.
- The root `src/` owns sessions, the TCP protocol, client, server, and error mapping. `src/core/` is a compatibility re-export facade, not an implementation layer. Binaries live in `src/bin/`.
Outside the storage crate, unit tests are colocated with their modules and integration tests live in each crate's `tests/`.

## Build, Test, and Development Commands
- `cargo test --workspace`: runs unit, integration, and doc tests. Slow fsync-heavy tests are ignored by default.
- `cargo test --workspace -- --ignored`: runs ignored stress tests.
- `cargo fmt --all --check`: verifies formatting using `rustfmt.toml`.
- `cargo clippy --workspace --all-targets --all-features`: runs lint checks across library, binary, tests, and examples.
- `cargo run --bin client`: starts the TCP database client; `cargo run --bin server` starts the server.

## Coding Style & Naming Conventions
Use standard Rust formatting with the repository rustfmt settings. Keep modules small and domain-oriented. Use `snake_case` for functions, modules, and variables; `CamelCase` for types and traits; `SCREAMING_SNAKE_CASE` for constants. Prefer explicit error types and `Result` propagation over panics outside tests.

## Testing Guidelines
Write query execution tests as `.test` fixtures in `tests/query/cases/` using the [query fixture DSL](README.md#query-execution-tests). Use separate Rust tests for lower-level behavior the DSL cannot exercise.

For `crates/storage/`, use the deterministic storage simulator as the testing strategy. Do not add separate unit tests or other standalone storage tests for new behavior or assertions. The only permitted exception is a regression test for a real bug discovered by the simulator; record the failing seed and event count so the failure can be replayed. Prefer assertions in storage code paths and exercise them with the simulator, with debug assertions enabled:

```sh
CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=true cargo run --release -p databas-storage --features simulation --bin storage-sim -- --seed 42 --duration 15m
```

To replay a simulator failure, replace `--duration 15m` with the reported `--events N` and use the same seed and build.

For other crates, add unit tests near the behavior they cover and integration tests under `tests/` for cross-module behavior. Name tests after the expected behavior, for example `insert_values_rejects_null_for_non_nullable_columns`. Use `tempfile` for database files and keep deterministic tests in the default `cargo test` set; mark expensive stress tests as ignored.

## Commit & Pull Request Guidelines
Recent commits use imperative, concise subjects such as `Split executor module` and `Route table scans through database`. Follow that style. Pull requests should describe the behavioral change, mention relevant tests run, and call out storage-format, recovery, or public API impacts when applicable.

## Agent skills

### Issue tracker

Issues and specs live in GitHub Issues for `writemorecode/databas`. Before issue-tracker operations, read `docs/agents/issue-tracker.md`.

### Triage labels

Use the five canonical triage labels. Before triaging, read `docs/agents/triage-labels.md`.

### Domain docs

Single-context: root `GLOSSARY.md` and `docs/adr/`. Before exploring the codebase, read `docs/agents/domain.md`.
