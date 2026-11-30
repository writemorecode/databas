#![allow(
    clippy::panic,
    clippy::unwrap_used,
    reason = "fail the test on invalid fixtures or output"
)]

use databas_query::{self as query, ExecutorError, PlannerError, QueryError, QueryOutput};
use databas_relational::{
    ActiveTransaction, Database, LockError, RelationalError, StatementTransactionMode, Value,
};
use databas_sql_parser::parser::{Parser, stmt::Statement};
use tempfile::TempDir;

struct TestDb {
    db: Database,
    _dir: TempDir,
}

impl TestDb {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::create(dir.path().join("query.db")).unwrap();
        Self { db, _dir: dir }
    }

    fn execute(&self, sql: &str) -> Result<QueryOutput, QueryError> {
        self.run(sql, None)
    }

    fn run(
        &self,
        sql: &str,
        tx: Option<&mut ActiveTransaction<'_>>,
    ) -> Result<QueryOutput, QueryError> {
        let statement = parse(sql);
        match tx {
            Some(tx) => query::execute_in(tx, &statement),
            None => query::execute(&self.db, &statement),
        }
    }

    fn setup(&self, statements: &[&str]) {
        for sql in statements {
            self.execute(sql).unwrap();
        }
    }

    fn explain(&self, sql: &str) -> String {
        match self.execute(&format!("EXPLAIN {sql}")).unwrap() {
            QueryOutput::Explain(plan) => plan,
            other => panic!("expected a plan, got {other:?}"),
        }
    }
}

fn parse(sql: &str) -> Statement<'_> {
    Parser::new(sql).stmt().unwrap()
}

fn rows(output: QueryOutput) -> (Vec<String>, Vec<Result<Vec<Value>, ExecutorError>>) {
    match output {
        QueryOutput::Rows { columns, rows } => (columns, rows),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn transcript(output: QueryOutput) -> String {
    match output {
        QueryOutput::Rows { .. } => {
            let (columns, rows) = rows(output);
            let mut lines = vec![columns.join(" | ")];
            lines.extend(rows.into_iter().map(|row| format!("{:?}", row.unwrap())));
            lines.join("\n")
        }
        other => other.to_string(),
    }
}

#[test]
fn selects_named_and_computed_columns_in_sql_evaluation_order() {
    let db = TestDb::new();
    db.setup(&[
        "CREATE TABLE items (id INT PRIMARY KEY, category INT, label TEXT NULLABLE);",
        "INSERT INTO items (label, category, id) VALUES ('a', 1, 1), ('z', 2, 2), ('z', 1, 3), ('z', 1, 4), ('a', 2, 5);",
        "INSERT INTO items (id, category) VALUES (6, 1);",
        "CREATE INDEX items_category ON items (category);",
        "CREATE INDEX items_label ON items (label);",
    ]);
    let queries = [
        "SELECT i.id, i.id + 10 FROM items AS i WHERE i.id > 0 ORDER BY i.category, i.label, i.id DESC LIMIT 3 OFFSET 1;",
        "SELECT * FROM items AS i WHERE i.id == 6;",
        "SELECT 1 + 2 * 3, 5 < 9, 'text', 1.5 + 2.5;",
        "SELECT id, label FROM items WHERE id >= 3 AND id < 3;",
        "SELECT 1 / 0 FROM items ORDER BY label LIMIT 0;",
        "SELECT id FROM items OFFSET 20;",
    ];
    let actual = queries.map(|sql| format!("{sql}\n{}", transcript(db.execute(sql).unwrap())));
    insta::assert_snapshot!(actual.join("\n\n"));
}

#[test]
fn ddl_and_mutations_preserve_rows_and_secondary_indexes() {
    let db = TestDb::new();
    let statements = [
        "CREATE TABLE items (id INT PRIMARY KEY, label TEXT, a INT, b INT);",
        "INSERT INTO items (label, b, a, id) VALUES ('old', 20, 10, 1), ('old', 40, 30, 2), ('keep', 60, 50, 3);",
        "CREATE INDEX items_label ON items (label);",
        "SELECT id FROM items WHERE label == 'old' ORDER BY id;",
        "UPDATE items SET label = 'new', a = b, b = a WHERE label == 'old';",
        "SELECT * FROM items WHERE label == 'new' ORDER BY id;",
        "SELECT id FROM items WHERE label == 'old';",
        "DELETE FROM items WHERE label == 'new' AND id < 2;",
        "SELECT id FROM items WHERE label == 'new';",
        "DROP INDEX items_label;",
        "SELECT * FROM items ORDER BY id DESC;",
        "DROP TABLE items;",
    ];
    let actual = statements.map(|sql| format!("{sql}\n{}", transcript(db.execute(sql).unwrap())));
    insta::assert_snapshot!(actual.join("\n\n"));
    assert!(matches!(
        db.execute("SELECT * FROM items;"),
        Err(QueryError::Planning(PlannerError::TableNotFound { .. }))
    ));
}

#[test]
fn explain_shows_access_order_and_does_not_execute_mutations() {
    let db = TestDb::new();
    db.setup(&[
        "CREATE TABLE items (id INT PRIMARY KEY, label TEXT, score INT, note TEXT NULLABLE);",
        "INSERT INTO items (id, label, score) VALUES (1, 'a', 7);",
        "CREATE INDEX items_label ON items (label);",
        "CREATE INDEX items_score ON items (score);",
        "CREATE INDEX items_note ON items (note);",
    ]);
    let queries = [
        "SELECT i.label FROM items AS i WHERE 1 <= i.id AND i.id < 9 AND i.score == 7 ORDER BY i.id DESC LIMIT 3;",
        "SELECT id FROM items WHERE score == 7 AND label >= 'a' ORDER BY label DESC;",
        "SELECT id FROM items WHERE score >= 7 ORDER BY label DESC;",
        "SELECT id FROM items ORDER BY label DESC;",
        "SELECT id FROM items ORDER BY note;",
        "SELECT id FROM items WHERE note == 'a' ORDER BY note;",
        "SELECT id FROM items WHERE id == 1 ORDER BY label;",
        "UPDATE items SET score = score + 1 WHERE label == 'a';",
        "DELETE FROM items WHERE id == 1;",
    ];
    let actual = queries.map(|sql| format!("{sql}\n{}", db.explain(sql)));
    insta::assert_snapshot!(actual.join("\n\n"));
    assert_eq!(transcript(db.execute("SELECT score FROM items;").unwrap()), "score\n[Integer(7)]");
}

#[test]
fn index_bounds_do_not_skip_failing_predicates() {
    let db = TestDb::new();
    db.setup(&[
        "CREATE TABLE items (id INT PRIMARY KEY, score INT, label TEXT NULLABLE);",
        "INSERT INTO items (id, score) VALUES (1, 8), (2, 7);",
    ]);
    let verify = || {
        for sql in [
            "SELECT id FROM items WHERE 10 / (id - 1) > 0 AND id == 2;",
            "SELECT id FROM items WHERE 10 / (id - 1) > 0 AND score == 7;",
            "SELECT id FROM items WHERE score >= 7 AND 10 / (id - 1) > 0 AND score <= 7;",
        ] {
            let (_, result) = rows(db.execute(sql).unwrap());
            assert!(
                result.iter().any(|row| matches!(row, Err(ExecutorError::DivisionByZero))),
                "{sql}"
            );
        }
        let (_, result) =
            rows(db.execute("SELECT id FROM items WHERE label == 'a' AND id == 2;").unwrap());
        assert!(matches!(
            &result[..],
            [
                Err(ExecutorError::ComparisonTypeMismatch { .. }),
                Err(ExecutorError::ComparisonTypeMismatch { .. })
            ]
        ));
        for guard in ["id == 2", "score == 7"] {
            let sql = format!("SELECT id FROM items WHERE {guard} AND 10 / (id - 1) > 0;");
            assert_eq!(transcript(db.execute(&sql).unwrap()), "id\n[Integer(2)]");
        }
    };
    verify();
    db.setup(&[
        "CREATE INDEX items_score ON items (score);",
        "CREATE INDEX items_label ON items (label);",
    ]);
    verify();
}

#[test]
fn bounded_index_results_match_table_scans_at_edges_and_with_duplicates() {
    let db = TestDb::new();
    db.setup(&[
        "CREATE TABLE items (id INT PRIMARY KEY, label TEXT, score FLOAT);",
        "INSERT INTO items (id, label, score) VALUES (1, '', 1.5), (2, 'a', 0.0), (3, 'a', 0.0), (4, 'ab', 1.5), (5, 'é', 3.0);",
        "UPDATE items SET score = -1.5 WHERE id == 1;",
        "UPDATE items SET score = -0.0 WHERE id == 3;",
    ]);
    let queries = [
        "SELECT id FROM items WHERE '' <= label AND label < 'ab' ORDER BY id DESC;",
        "SELECT id FROM items WHERE label >= 'a' AND label < 'é' AND 'a' >= label ORDER BY id;",
        "SELECT id FROM items WHERE label > 'a' AND label <= 'a' ORDER BY id;",
        "SELECT id FROM items WHERE score == 0.0 ORDER BY id;",
        "SELECT id FROM items WHERE -0.0 < score AND 3.0 >= score ORDER BY score DESC LIMIT 1 OFFSET 1;",
    ];
    let expected = [
        "id\n[Integer(3)]\n[Integer(2)]\n[Integer(1)]",
        "id\n[Integer(2)]\n[Integer(3)]",
        "id",
        "id\n[Integer(2)]\n[Integer(3)]",
        "id\n[Integer(4)]",
    ];
    let verify = || {
        for (sql, expected) in queries.into_iter().zip(expected) {
            assert_eq!(transcript(db.execute(sql).unwrap()), expected, "{sql}");
        }
    };
    verify();
    db.setup(&[
        "CREATE INDEX items_label ON items (label);",
        "CREATE INDEX items_score ON items (score);",
    ]);
    verify();
}

#[test]
fn explain_and_empty_selects_are_admitted_without_table_locks() {
    let db = TestDb::new();
    db.setup(&["CREATE TABLE items (id INT PRIMARY KEY, score INT);"]);
    let mut tx = db.db.begin(StatementTransactionMode::Ordinary).unwrap();
    // Stop rejects new lock requests, but doesn't close existing transactions.
    db.db.stop().unwrap();
    assert!(matches!(
        db.run("EXPLAIN UPDATE items SET score = 1;", Some(&mut tx)),
        Ok(QueryOutput::Explain(_))
    ));
    for sql in [
        "SELECT id FROM items LIMIT 0;",
        "SELECT id FROM items WHERE FALSE;",
        "SELECT id FROM items WHERE id >= 2 AND id < 2;",
    ] {
        assert_eq!(transcript(db.run(sql, Some(&mut tx)).unwrap()), "id");
    }
    assert!(matches!(
        db.run("SELECT id FROM items;", Some(&mut tx)),
        Err(QueryError::Transaction(RelationalError::Lock(LockError::Canceled { .. })))
    ));
    assert!(!tx.is_active());
}

#[test]
fn ddl_requires_exclusive_admission_and_query_results_outlive_their_transaction() {
    let db = TestDb::new();
    db.setup(&["CREATE TABLE items (id INT PRIMARY KEY);", "INSERT INTO items (id) VALUES (1);"]);
    let mut reader = db.db.begin(StatementTransactionMode::Ordinary).unwrap();
    let result = db.run("SELECT * FROM items;", Some(&mut reader)).unwrap();
    assert!(matches!(
        db.execute("DROP TABLE items;"),
        Err(QueryError::Transaction(RelationalError::Lock(LockError::DdlBusy { .. })))
    ));
    reader.commit().unwrap();
    db.execute("DROP TABLE items;").unwrap();
    assert_eq!(transcript(result), "id\n[Integer(1)]");
}

#[test]
fn window_observes_skipped_errors_but_does_not_read_past_the_limit() {
    let db = TestDb::new();
    db.setup(&[
        "CREATE TABLE items (id INT PRIMARY KEY, score INT);",
        "INSERT INTO items (id, score) VALUES (1, 10), (2, 20), (3, 30), (4, 40);",
    ]);
    let sql = "SELECT id FROM items WHERE 10 / (id - 1) > 0 ORDER BY id DESC LIMIT 1 OFFSET 2;";
    assert_eq!(transcript(db.execute(sql).unwrap()), "id\n[Integer(2)]");
    let (_, result) =
        rows(db.execute("SELECT 10 / (id - 1) FROM items ORDER BY id LIMIT 2 OFFSET 1;").unwrap());
    assert!(
        matches!(&result[..], [Err(ExecutorError::DivisionByZero), Ok(two)] if two == &[Value::Integer(10)])
    );
    assert!(matches!(
        db.execute("SELECT id FROM items WHERE 10 / (id - 1) > 0 ORDER BY score DESC LIMIT 1;"),
        Err(QueryError::Execution(ExecutorError::DivisionByZero))
    ));
}

#[test]
fn scalar_failures_keep_their_types_and_short_circuit() {
    let db = TestDb::new();
    let (_, result) = rows(db.execute("SELECT FALSE AND (1 / 0), TRUE OR (1 / 0), -1.5;").unwrap());
    assert!(
        matches!(&result[..], [Ok(values)] if values == &[Value::Boolean(false), Value::Boolean(true), Value::Float(-1.5)])
    );
    for (sql, accept) in [
        (
            "SELECT 1000000000 * 1000000000 * 10;",
            (|e| matches!(e, ExecutorError::IntegerOverflow { .. })) as fn(&ExecutorError) -> bool,
        ),
        ("SELECT 1 WHERE 5;", |e| matches!(e, ExecutorError::NonBooleanPredicate { .. })),
        ("SELECT TRUE AND 1;", |e| matches!(e, ExecutorError::NonBooleanLogicalOperand { .. })),
        ("SELECT 1 < 2.0;", |e| matches!(e, ExecutorError::ComparisonTypeMismatch { .. })),
        ("SELECT 1.0 / 0.0;", |e| matches!(e, ExecutorError::DivisionByZero)),
    ] {
        let (_, result) = rows(db.execute(sql).unwrap());
        assert!(matches!(&result[..], [Err(error)] if accept(error)), "{sql}: {result:?}");
    }
}

#[test]
fn rejected_statements_report_binding_errors_even_when_no_rows_would_run() {
    let db = TestDb::new();
    db.setup(&["CREATE TABLE items (id INT PRIMARY KEY, label TEXT);"]);
    let queries = [
        "SELECT id FROM missing LIMIT 0;",
        "SELECT items.id FROM items AS i WHERE FALSE;",
        "SELECT id FROM items ORDER BY missing LIMIT 0;",
        "SELECT *;",
        "SELECT id FROM items WHERE * == id;",
        "SELECT COUNT(*) FROM items;",
        "SELECT id FROM items AS i JOIN items AS j ON i.id == j.id;",
        "SELECT i.id FROM items AS i JOIN items AS i ON i.id == i.id;",
        "SELECT i.id FROM items AS i JOIN items AS j ON i.id == k.id JOIN items AS k ON j.id == k.id;",
        "SELECT i.id FROM items AS i JOIN items AS j ON i.id == j.id;",
        "INSERT INTO items (id, id) VALUES (1, 2);",
        "INSERT INTO items (id, label) VALUES (1);",
        "INSERT INTO items (id) VALUES (1 + 2);",
        "UPDATE items SET id = 2 WHERE FALSE;",
        "UPDATE items SET label = 'a', label = 'b';",
        "CREATE INDEX bad ON items (missing);",
        "CREATE INDEX bad ON items (label, label);",
        "EXPLAIN INSERT INTO items (id) VALUES (1);",
    ];
    let actual = queries.map(|sql| match db.execute(sql) {
        Err(QueryError::Planning(error)) => format!("{sql}\n{error}"),
        other => panic!("wanted planning error for {sql}, got {other:?}"),
    });
    insta::assert_snapshot!(actual.join("\n\n"));
    for sql in [
        "SELECT i.id, j.label FROM items AS i JOIN items AS j ON FALSE;",
        "SELECT i.id, j.label FROM items AS i JOIN items AS j ON i.id == j.id LIMIT 0;",
        "SELECT i.id, j.label FROM items AS i JOIN items AS j ON i.id == j.id WHERE FALSE;",
    ] {
        assert_eq!(transcript(db.execute(sql).unwrap()), "id | label");
    }
}

#[test]
fn failed_mutations_rollback_only_the_statement_in_an_explicit_transaction() {
    let db = TestDb::new();
    db.setup(&[
        "CREATE TABLE items (id INT PRIMARY KEY, score INT);",
        "CREATE INDEX items_score ON items (score);",
    ]);
    let mut tx = db.db.begin(StatementTransactionMode::Ordinary).unwrap();
    db.run("INSERT INTO items (id, score) VALUES (1, 10), (2, 20);", Some(&mut tx)).unwrap();
    for sql in [
        "INSERT INTO items (id, score) VALUES (3, 30), (4, 'bad');",
        "INSERT INTO items (id) VALUES (4);",
        "UPDATE items SET score = 10 / (2 - id);",
        "DELETE FROM items WHERE 10 / (2 - id) > 0;",
    ] {
        assert!(matches!(db.run(sql, Some(&mut tx)), Err(QueryError::Execution(_))), "{sql}");
        assert!(tx.is_active());
    }
    assert_eq!(
        transcript(
            db.run("SELECT score FROM items WHERE score > 0 ORDER BY score;", Some(&mut tx))
                .unwrap()
        ),
        "score\n[Integer(10)]\n[Integer(20)]"
    );
    tx.commit().unwrap();
    assert_eq!(
        transcript(db.execute("SELECT * FROM items ORDER BY id;").unwrap()),
        "id | score\n[Integer(1), Integer(10)]\n[Integer(2), Integer(20)]"
    );
}
