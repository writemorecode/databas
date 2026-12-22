# Databas

A relational database system built in Rust for educational
purposes. Still a work in progress.

See also:
[mkdb](https://github.com/antoniosarosi/mkdb),
[simpledb](https://github.com/redixhumayun/simpledb), and
[Turso](https://github.com/tursodatabase/turso).

The workspace is split into storage, relational, SQL parser, and query crates.
`crates/query/` owns planning, optimization, and execution; root `src/` owns
sessions, the TCP protocol, client, and server. See `AGENTS.md` for crate
boundaries and development commands.

```sh
cargo test --workspace
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features
```

### Storage interface

`databas_storage::Storage` opens a database file and manages byte-oriented
B+-trees. Use `Storage::write` for one atomic operation or `Storage::begin` to
control savepoints and completion explicitly. The relational layer provides
logical locking. Storage latches each tree operation, including a single scan
step or a logical undo. Direct storage callers still serialize conflicting
keys and predicates and exclude other users of created or destroyed trees
through transaction completion.

```rust
use databas_storage::{Direction, KeyBounds, Storage};

fn main() -> databas_storage::error::StorageResult<()> {
    let storage = Storage::open_or_create("example.db")?;
    let root = storage.write(|tx| {
        let root = tx.create_tree()?;
        tx.insert(root, b"key", b"value")?;
        Ok(root)
    })?;

    let mut scan = storage.tree(root)?.scan(KeyBounds::all(), Direction::Forward);
    while let Some(record) = scan.next_record()? {
        println!("{:?} => {:?}", record.key(), record.value());
    }
    Ok(())
}
```

A transaction-scoped scan borrows the transaction, and each returned record
owns its bytes. A scan resumes strictly past its last key when the tree
changes. A savepoint is reusable while its undo prefix survives. If syncing
an outcome fails after it was appended, retry the same outcome through the
transaction handle.

### Transaction locking

The relational layer uses pessimistic shared/exclusive locks. Statements
declare table permissions, then lock the primary or secondary keys and ranges
they actually access, including misses and empty ranges. A full scan protects
the entire scanned key space. Secondary lookups also lock the primary row;
foreign keys synchronize on referenced values. Access paths matter: a filter
applied after a full scan does not narrow its locks. Direct relational callers
can use `Statement::lock_table` to reserve a whole primary key space explicitly.

Locks survive statement rollback and are released only after physical commit
or full rollback. Deadlocks abort the requesting transaction; retry the whole
transaction. DDL still requires exclusive admission. Locks and tree latches
are in memory and aren't restored at restart. The TPC-C runner's `--lock-stats`
reports waits by table, resource kind, mode and upgrade status.

### Query interface

Use `databas_query::execute(&database, &statement)` for a parsed SQL statement
in its own transaction, or `databas_query::execute_in(&mut transaction,
&statement)` for a statement inside an existing transaction. Both return owned
`QueryOutput` values. A `Rows` result includes column names even when empty, and
individual rows can report execution errors. Use `EXPLAIN` to inspect access
paths without running the statement. For SQL text and transaction commands,
use the root crate's `Session` instead.

`SELECT` supports `JOIN` and `INNER JOIN` with `ON` predicates, including
chained joins and self-joins with `AS` aliases. For example:

```sql
SELECT o.id, c.name
FROM orders AS o JOIN customers AS c ON o.customer_id = c.id
ORDER BY o.id;
```

Joins use nested loops. The inner scan can use a primary or secondary key for
safe comparisons in `ON`; otherwise it scans the table. The first pair can
swap scan order to use an index on the first table without changing the column
order.

A table can declare an ordered composite primary key with `PRIMARY KEY (a, b)`
or omit the declaration entirely. With no declared key, the engine allocates a
hidden row ID, so identical visible rows can coexist. IDs need not be consecutive:
rollback, DDL and restart can leave gaps. `CREATE UNIQUE INDEX`
enforces uniqueness for key tuples without NULL components.

`SELECT`, join probes, `UPDATE`, and `DELETE` can use equality on leading key
columns followed by a range on the next column. Forward or reverse scans can
also supply compatible `ORDER BY` terms. `EXPLAIN` shows the key, bounds, and
scan direction. Use `ORDER BY` when result order matters.

### Typed SQL parameters

Use `databas::session::Session::execute_sql_with_params(sql, params)` for an
embedded session, or `databas::client::Client::execute_with_params(sql, params)`
over TCP. Both take `&[databas::relational::Value]`; values are bound as data,
not interpolated into SQL. For example, with either API:

```rust,ignore
use databas::relational::Value;

let sql = "UPDATE items SET label = $2 WHERE id = $1;";
let params = [Value::Integer(42), Value::Null];
session.execute_sql_with_params(sql, &params)?;
// Or, over TCP: client.execute_with_params(sql, &params)?;
```

Parameter positions are one-based and shared across the whole SQL request.
`$1` can be reused; `?` takes the next position after the highest one seen so
far. Numbered positions can appear out of order, but cannot leave gaps.
Placeholders work in SELECT expressions, JOIN and WHERE predicates, INSERT
values, and UPDATE assignments, not in identifiers or LIMIT/OFFSET. `Value::Null`
uses the engine's existing NULL and column constraint behavior. Both `=` and
`==` are accepted in equality predicates.

The session checks the entire request's parameter count and positions before
executing any item, including transaction commands. Other errors still follow
the ordinary statement transaction policy. The native protocol adds a separate
parameterized request frame without changing the startup, plain-query, or
result frame layouts. A request with a nonempty parameter list requires a
server that supports that frame.

### SQL values

- **`DECIMAL(p,s)`**: `1 ≤ p ≤ 18` and `0 ≤ s ≤ p`. A value is a signed
  `coefficient × 10^-s`, where `abs(coefficient) < 10^p`. For example, `DECIMAL(12,2)` runs from
  −9999999999.99 to 9999999999.99, and `DECIMAL(4,4)` from −0.9999 to 0.9999.
  Bare fractional literals (such as `.10` or `2.00`) and integer literals outside
  `INT` default to exact decimals, with no exponent syntax. Assignment from
  `INT` or `DECIMAL` rounds to the column scale, with ties away from zero, then
  checks precision. Comparisons with `INT` or `DECIMAL` use the exact values,
  without rounding. In mixed arithmetic `INT` is promoted exactly. Addition and
  subtraction use the larger operand scale; multiplication adds the scales;
  division rounds to `max(6, lhs scale, rhs scale)` digits, ties away from zero.
  A result with a coefficient of 18 digits or fewer and scale at most 18 is
  representable; other results and division by zero are errors. There is no
  implicit conversion between typed `FLOAT` and `DECIMAL` values. Numeric
  literals that default to `DECIMAL` can still be parsed as `FLOAT` in a `FLOAT`
  assignment or next to a `FLOAT` operand. Use `FLOAT '1.5'` to explicitly
  request a float result.
- **`TIMESTAMP`**: a client-supplied Gregorian date and time, at whole-second
  precision, without a time zone. Use `TIMESTAMP '2000-02-29 12:34:56'` or a
  quoted string of the same form in a timestamp assignment or comparison.
  Years 0001 through 9999 are supported; impossible dates, leap seconds, offsets,
  and fractional seconds are rejected. There is no clock-generated default.
- **`CHAR(n)`**: counts Unicode scalar values (not bytes or grapheme clusters),
  with `1 ≤ n ≤ 65535` subject to ordinary row and index size limits. Text longer
  than `n` is rejected; shorter text is right-padded with ASCII spaces. Results
  return the padding. Comparisons involving `CHAR` ignore trailing ASCII spaces
  in both operands and compare the remaining UTF-8 bytes case-sensitively.
  `TEXT` compared with `TEXT` retains its existing significant trailing spaces.
  Assigning a `CHAR` value to a different `CHAR` width removes the old padding
  before applying the new width; assigning it to `TEXT` retains the padding.
- **`NULL`**: may be supplied in `INSERT` or `UPDATE` for `NULLABLE` columns.
  Comparisons and arithmetic with NULL return NULL, and `IS NULL` / `IS NOT NULL`
  return booleans. `NOT NULL` as an expression is unknown; `AND` and `OR` use
  three-valued logic. Only true predicates pass `WHERE` or `ON`.

The Rust relational and TCP client APIs return `Value::Decimal(Decimal)`,
`Value::Timestamp(Timestamp)`, `Value::Char(String)`, and `Value::Null`.
`Decimal` exposes the coefficient and scale, and `Timestamp` exposes signed
seconds relative to `1970-01-01 00:00:00` on the same calendar.

Compatibility: storage pages, WAL, catalog row layout, and existing tuple/key
encodings are unchanged. Existing databases do not need migration. Older
engines cannot read the new catalog or value tags. TCP framing remains v1 and
old row tags are unchanged; reading results with new value tags requires a
client that understands them. Older clients can still query results containing
only the original value types. The existing integer primary-key rules are
unchanged.

### Foreign keys

Use a table-level declaration such as `FOREIGN KEY (customer_id) REFERENCES
customers (id)` inside `CREATE TABLE`. A non-NULL child key must reference a
parent visible in the same transaction. A NULL in any component exempts the
row; omitting a `NULLABLE` column on insert stores NULL. Checks are immediate
and row ordered: self-references and references to
rows already inserted by the transaction work, but forward references within
one multi-row insert do not. Failed statements roll back their row and index
changes. A referenced parent key cannot be removed, and a parent table cannot
be dropped while another table declares a reference to it. There are no
cascades or deferred constraints.

The referenced columns must match the complete declared primary key or a
unique secondary index, in key order. A self-reference declared by `CREATE
TABLE` must use its primary key because no secondary indexes exist yet. An
update to a referenced unique key is restricted like a delete; an unchanged
key does not need a child check. `DROP INDEX` is blocked if a foreign key would
lose its last matching parent key, even when the child table is empty.
Parent checks use exact key lookups. Child checks use the leading columns of
a primary key or secondary index when those columns cover the foreign-key
tuple in any order; otherwise they scan the child table.

Foreign-key metadata adds a read-only `sys_foreign_keys` catalog on first use,
without changing the page or WAL format. Files without foreign keys need no
migration unless a user table already uses that name; it must be moved or
removed before creating foreign keys. **Do not write to an FK-enabled file
with an older binary.** Older versions do not enforce these constraints
fully, or at all. The new engine writes a catalog marker on first use (or on
opening an unmarked FK catalog from the initial implementation). Earlier
catalog readers reject the marker rather than silently ignoring constraints.
The marker remains after the last foreign key is dropped. `FOREIGN` and
`REFERENCES` are SQL keywords.

### Query execution tests

Use the query fixtures for SQL execution coverage. Run them with
`cargo test --test query`. Each named case gets a fresh in-memory database,
including its WAL and doublewrite file. Use `cargo test --test query -- --disk`
to run the same cases against temporary database files instead.
The runner reports elapsed time per
case and prints a unified diff with the fixture location and SQL on a mismatch.
Case timing includes database creation and cleanup. The workspace test suite
also runs these cases, and `cargo nextest run -p databas --test query` runs them
in parallel.

```sh
cargo test --test query -- --list
cargo test --test query -- --file tests/query/cases/session.test multi_statement_setup rollback_leaves_table_empty
```

Add `.test` files under `tests/query/cases/`. A file can contain multiple
`case NAME` declarations. Use letters, digits, underscores, and hyphens for
names. Lines starting with `#` are fixture comments.

```text
case sorted_items
# One SQL block may contain several statements, each ending in a semicolon.
sql
  CREATE TABLE items (id INT PRIMARY KEY, label TEXT);
  INSERT INTO items (id, label) VALUES (2, 'two'), (1, 'one');
expect affected 2

sql
  SELECT id, label FROM items ORDER BY id;
expect rows
  ["id", "label"]
  [1, "one"]
  [2, "two"]
```

Indent SQL and expected result lines by two spaces. A block runs through the
same SQL session, shares its transaction state, and checks its final result.
Use separate blocks when you want to check intermediate results. An earlier
statement error ends the block. The available expectations are:

- `expect ok` accepts a successful result with zero row errors.
- `expect schema`, `expect affected N`, and `expect command` check a schema
  change, an affected-row count, and a transaction command respectively.
- `expect rows` compares the column names followed by one line per row, in
  order. Use double quotes and Rust-style escapes for strings, `null` for NULL,
  `true` or `false` for booleans, a `u` suffix for unsigned integers, and a
  `d` suffix for exact decimals. Use `TIMESTAMP 'YYYY-MM-DD HH:MM:SS'` for
  timestamps and `CHAR "text "` for padded fixed-width text.
  A row error appears as `error: MESSAGE` in place of its row.
- `expect plan` compares the plan returned by `EXPLAIN`.
- `expect parse error`, `expect planning error`, `expect execution error`,
  `expect transaction error`, `expect session error`, `expect parameter error`,
  and `expect io error` compare the error message in an indented block.

Use `sql SESSION` to run a block in another session on the same database.
The `stop` directive stops new lock requests for the case. A SQL block can
end with `save NAME` to hold its successful output for a later `check NAME`
followed by an `expect` block.

For concurrent transactions, end a SQL block with `wait` instead of `expect`.
The runner starts the block on a worker and continues only after that worker
queues for a logical lock. Finishing without blocking fails the case. Other
sessions can now execute SQL, for example to commit the holder. Use
`resume SESSION` followed by an expectation to collect the result before
reusing that session (`main` for unnamed SQL). The worker continues as soon
as its lock is granted, not when `resume` is reached. Timeouts guard against
hangs; elapsed time never proves blocking. See
[`row_locking.test`](tests/query/cases/row_locking.test) for examples.

To bind typed SQL parameters, put `params` after the indented `sql` or
`sql SESSION` block and before `expect` or `save`. Indent each supplied value
by two spaces on its own line, in parameter position order. Values are passed
as data, not interpolated into SQL. An empty `params` block supplies no values.
The session, not the fixture parser, checks the count and positions, so
fixtures can assert `expect parameter error` for a malformed request.

```text
case parameter_values
sql
  SELECT $2, $1, ?;
params
  "hello\0\u{1F980}"
  -2.5e1
  42u
expect rows
  ["$2", "$1", "$3"]
  [-25.0, "hello\0🦀", 42u]
```

Parameter values are lowercase `null`, `true`, or `false`; decimal `i32`
(e.g. `-12`); finite `f32` with a decimal point or exponent (e.g. `2.0`, `1e3`);
decimal `u64` with a lowercase `u` suffix; exact DECIMAL with a lowercase
`d` suffix (e.g. `0.10d`); `TIMESTAMP '2000-02-29 12:34:56'`; or double-quoted
TEXT. Use `CHAR "text"` for a CHAR value. Both string types support literal
Unicode and Rust-style escapes: `\0`, `\n`, `\r`, `\t`, `\\`,
`\"`, `\'`, `\xNN` (ASCII), and `\u{...}` (Unicode scalar value).

Invalid fixture values are runner errors, not SQL errors. To reproduce one,
run `cargo test --test query -- --file tests/query/invalid/parameters.test`.
It must fail at `tests/query/invalid/parameters.test:6` because the Unicode
escape is not a scalar value.

### TPC-C-derived stress benchmark

Build the in-process runner in release mode. Load a fresh database for each
comparison; `run` changes it during warm-up as well as measurement.

```sh
cargo build --locked --release --bin tpc-c
bench=$(mktemp -d)
target/release/tpc-c load "$bench/stress.db" --warehouses 1 --seed 42
target/release/tpc-c run "$bench/stress.db" --threads 4 --warmup-seconds 5 --seconds 30 --seed 42
```

`load` creates the nine tables, fills them with seeded data, and checkpoints
before returning. Larger loads can take a while and use substantial space for
both the database and WAL. Add `--smoke` to `load` for a much smaller dataset
that exercises the runner quickly, not for estimating full-size throughput.
`run` infers the load scale and gives each thread its own in-process SQL session
and seeded stream. Threads are assigned home warehouses round-robin; use at
least as many threads as warehouses to exercise all of them as home warehouses.
The seed reproduces each thread's inputs, not its scheduling or the outcomes of
concurrent transactions.

The report shows completed and committed New-Orders per minute, the attempted
mix, approximate p50/p95/p99 latency for completed requests by profile,
intentional rollbacks, deadlocks, and skipped Delivery districts. Warm-up and
attempts finishing after the measurement window are excluded. Deadlocks are
counted, not retried. Other errors abort the run rather than produce a rate for
an incomplete window. Delivery runs synchronously so it measures the database
work, not queue acknowledgement. There is no terminal pacing or periodic
checkpoint during `run`; the WAL can grow with the run length.

For bottleneck hunting, compare one worker against increasing thread counts
with the same load seed and on the same filesystem. Rising latency and deadlocks
while committed throughput falls are a signal to investigate lock contention.
To sample CPU or inspect I/O, profile the `run` process directly, not the loader
or `cargo`. Set `CARGO_PROFILE_RELEASE_DEBUG=1` when building if profiling needs
symbols. These are local stress measurements, not official TPC-C scores.

### Database file format

Format version 15 reserves a common recovery trailer on each 4,096-byte
page. It contains the page incarnation and page LSN, followed by a
little-endian CRC32 over the physical page ID and the preceding 4,092 bytes.
A required `.doublewrite` sidecar stages protected page writes. Both its
bootstrap and each `.wal` file header (including checkpoint replacements)
bind to the open database file's filesystem identity (device and inode on
Unix), not just its pathname. WAL header version 9 includes this 16-byte
identity in the header CRC32. This is not a persistent database UUID. Do not
delete or copy sidecars as if they were portable backups. Restart checks the
database format, doublewrite bootstrap, and WAL compatibility before applying
staged writes or replaying records. A verified staged header can identify the
format if page zero tore. An existing WAL with an incomplete file header is
rejected, not reinitialized. Creating a database requires unoccupied sidecar
paths. Older formats are rejected without migration.

Restart recovery analyzes WAL transaction chains, repeats history, and logs
compensation for incomplete transactions. `PageInit` derives a typed empty
page from its WAL record. The allocator reserves pages at initialization but
publishes frees only at a durable transaction outcome. Neither commit nor
rollback reasserts an earlier reservation: another transaction may already
have merged away the page. Replay follows the same rule. Redo uses verified
page LSNs and incarnations to skip effects already reflected on disk. Data-page
updates append a page-local operation before installing the edited bytes.
Ordinary leaf edits redo by slot. Structural and overflow writes use byte runs.
A checkpoint records how far data-page redo can skip independently of the WAL
kept for undo. Current database, WAL, and doublewrite images remain readable.

For tables without a primary key the existing eight-byte counter is a high-water
mark. Ordinary inserts reserve blocks in an independent WAL-backed transaction
before issuing IDs; recovery skips unused IDs. Under exclusive DDL the counter
advances within the owning transaction, including for newly created trees.
The counter encoding and database, WAL and doublewrite formats are unchanged.

On existing trees, completed row edits undo by tree incarnation and key. A
split can complete before a row is inserted, and a merge can complete after a
deletion has left a searchable tree. These completed structural actions can
survive transaction or savepoint rollback. An interrupted action is undone
physically; a tree created by an aborted transaction is reclaimed in full.

### Storage simulation

Run the seeded storage workload with engine assertions enabled.

```sh
CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=true cargo run --release -p databas-storage --features simulation --bin storage-sim -- --seed 42 --duration 15m
```

The simulator runs until the time limit or the first unexpected failure. Its
clients share the storage engine and keep operating across injected I/O errors
and power losses. Recovery checks the B+-trees against the client transaction
history and checks exact separators, sibling links, and allocation ownership.
Focused scenarios cover interrupted structural changes, pending page
compensation, checkpoint capture, and recovery of frozen pre-refactor images.
To replay a randomized failure, use the same build and seed and replace
`--duration 15m` with the reported `--events N`.

`DROP TABLE name;` removes a user table and all of its secondary indexes.
`DROP INDEX name;` removes a secondary index while preserving its table.
Both statements support explicit transactions: `ROLLBACK;` restores the catalog
entries and all tree pages, including overflow data. Committed drops make those
pages available for reuse. Missing names and attempts to drop a system table
return errors. Like other DDL, drops require exclusive database access.
