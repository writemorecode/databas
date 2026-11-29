use super::*;
use crate::planner::{ExecExpr, PhysicalPlan, PhysicalPlanNode, Planner};
use crate::relational::{
    ConstraintError, DataType, Database, RelationalError, StatementTransactionMode as Mode,
};
use crate::sql_parser::parser::Parser;
use crate::sql_parser::parser::op::Op;

#[derive(Debug)]
enum TestDatabaseError {
    Parser,
    Planner,
    Executor(ExecutorError),
}

impl<'sql> From<crate::sql_parser::error::SQLError<'sql>> for TestDatabaseError {
    fn from(_: crate::sql_parser::error::SQLError<'sql>) -> Self {
        Self::Parser
    }
}

impl From<crate::planner::PlannerError> for TestDatabaseError {
    fn from(_: crate::planner::PlannerError) -> Self {
        Self::Planner
    }
}

impl From<ExecutorError> for TestDatabaseError {
    fn from(error: ExecutorError) -> Self {
        Self::Executor(error)
    }
}

struct TestDatabase {
    db: Database,
    _dir: tempfile::TempDir,
}

impl TestDatabase {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::create(dir.path().join("test.db")).unwrap();
        Self { db, _dir: dir }
    }
}

fn execute(database: &TestDatabase, sql: &str) -> Result<ExecutionOutput, TestDatabaseError> {
    let statement = Parser::new(sql).stmt()?;
    let plan = Planner::new(&database.db).plan_physical_statement(&statement)?;
    Ok(execute_plan(database, plan)?)
}

fn execute_plan(database: &TestDatabase, plan: PhysicalPlan) -> ExecutorResult<ExecutionOutput> {
    database.db.transact(plan.transaction_mode(), &plan.table_locks(), |statement| {
        Executor::in_transaction(statement).execute(plan)
    })
}

fn row_values(row: &ExecutorRow) -> Vec<Value> {
    row.values().to_vec()
}

fn try_rows(output: ExecutionOutput) -> ExecutorResult<Vec<Vec<Value>>> {
    output.into_rows("TEST")?.map(|row| row.map(|row| row.values)).collect()
}

fn query(database: &TestDatabase, sql: &str) -> Vec<Vec<Value>> {
    try_rows(execute(database, sql).unwrap()).unwrap()
}

#[test]
fn values_evaluates_each_literal_row() {
    let database = TestDatabase::new();
    let plan = PhysicalPlan::new(PhysicalPlanNode::Values {
        rows: vec![
            vec![ExecExpr::Literal(Value::Integer(10))],
            vec![ExecExpr::Literal(Value::Integer(20))],
        ],
    });

    let rows = execute_plan(&database, plan)
        .unwrap()
        .into_rows("TEST")
        .unwrap()
        .collect::<ExecutorResult<Vec<_>>>()
        .unwrap();

    assert_eq!(
        rows.iter().map(row_values).collect::<Vec<_>>(),
        vec![vec![Value::Integer(10)], vec![Value::Integer(20)],]
    );
}

#[test]
fn select_without_from_evaluates_arithmetic() {
    let database = TestDatabase::new();

    assert_eq!(
        query(&database, "SELECT 7 + 5, 7 - 5, 7 * 5, 10 / 5, -5, 1.5 + 0.5;"),
        vec![vec![
            Value::Integer(12),
            Value::Integer(2),
            Value::Integer(35),
            Value::Integer(2),
            Value::Integer(-5),
            Value::Float(2.0),
        ]]
    );
}

#[test]
fn select_without_from_evaluates_boolean_expressions() {
    let database = TestDatabase::new();

    assert_eq!(
        query(
            &database,
            "SELECT NOT FALSE, 1 < 2, 2 <= 2, 3 > 2, 3 >= 3, \
                 1 == 1, 1 != 2, TRUE AND TRUE, FALSE OR TRUE;",
        ),
        vec![vec![Value::Boolean(true); 9]]
    );
}

#[test]
fn boolean_expressions_short_circuit() {
    let database = TestDatabase::new();

    assert_eq!(
        query(&database, "SELECT FALSE AND 1 / 0 == 0, TRUE OR 1 / 0 == 0;"),
        vec![vec![Value::Boolean(false), Value::Boolean(true)]]
    );
}

#[test]
fn invalid_expressions_return_precise_errors() {
    let database = TestDatabase::new();

    assert!(matches!(
        try_rows(execute(&database, "SELECT 1 / 0;").unwrap()),
        Err(ExecutorError::DivisionByZero)
    ));
    assert!(matches!(
        try_rows(execute(&database, "SELECT 2147483647 + 1;").unwrap()),
        Err(ExecutorError::IntegerOverflow { op: Op::Add })
    ));
    assert!(matches!(
        try_rows(execute(&database, "SELECT 1 + 1.0;").unwrap()),
        Err(ExecutorError::UnsupportedBinary { .. })
    ));
    assert!(matches!(
        try_rows(execute(&database, "SELECT 1 == 1.0;").unwrap()),
        Err(ExecutorError::ComparisonTypeMismatch { .. })
    ));
    assert!(matches!(
        try_rows(execute(&database, "SELECT TRUE AND 1;").unwrap()),
        Err(ExecutorError::NonBooleanLogicalOperand { .. })
    ));
}

#[test]
fn folded_and_row_expressions_agree_on_results_and_errors() {
    let database = TestDatabase::new();
    execute(&database, "CREATE TABLE numbers (id INT PRIMARY KEY, n INT, x FLOAT, z FLOAT);")
        .unwrap();
    execute(&database, "INSERT INTO numbers (id, n, x, z) VALUES (1, 2147483647, 1.5, 0.0);")
        .unwrap();

    assert_eq!(
        query(&database, "SELECT 1.5 > 0.0, NOT (1.5 <= 0.0), 0.0 == -0.0;"),
        query(&database, "SELECT x > z, NOT (x <= z), z == -z FROM numbers;")
    );
    for (constant, row) in [
        ("2147483647 + 1", "n + 1"),
        ("1.5 / -0.0", "x / -z"),
        ("2147483647 == 1.5", "n == x"),
        ("TRUE AND 2147483647", "TRUE AND n"),
    ] {
        let folded_error =
            try_rows(execute(&database, &format!("SELECT {constant};")).unwrap()).unwrap_err();
        let row_error =
            try_rows(execute(&database, &format!("SELECT {row} FROM numbers;")).unwrap())
                .unwrap_err();
        assert_eq!(folded_error.to_string(), row_error.to_string());
    }
}

#[test]
fn select_scans_filters_and_projects_rows() {
    let database = TestDatabase::new();
    execute(&database, "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, score INT);").unwrap();
    execute(
        &database,
        "INSERT INTO users (id, name, score) VALUES \
             (1, 'Ada', 20), (2, 'Grace', 10), (3, 'Linus', 30);",
    )
    .unwrap();

    assert_eq!(
        query(&database, "SELECT name, score + 1 FROM users WHERE score > 10 AND name != 'Linus';"),
        vec![vec![Value::String("Ada".into()), Value::Integer(21)]]
    );
}

#[test]
fn select_supports_table_aliases_in_projection_and_filter() {
    let database = TestDatabase::new();
    execute(&database, "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, score INT);").unwrap();
    execute(
        &database,
        "INSERT INTO users (id, name, score) VALUES \
             (1, 'Ada', 20), (2, 'Grace', 10), (3, 'Linus', 30);",
    )
    .unwrap();

    assert_eq!(
        query(&database, "SELECT u.name, u.score + 1 FROM users AS u WHERE u.score >= 20;"),
        vec![
            vec![Value::String("Ada".into()), Value::Integer(21)],
            vec![Value::String("Linus".into()), Value::Integer(31)],
        ]
    );
}

#[test]
fn filter_rejects_non_boolean_predicates() {
    let database = TestDatabase::new();
    execute(&database, "CREATE TABLE users (id INT PRIMARY KEY);").unwrap();
    execute(&database, "INSERT INTO users (id) VALUES (1);").unwrap();

    assert!(matches!(
        try_rows(execute(&database, "SELECT id FROM users WHERE id;").unwrap()),
        Err(ExecutorError::NonBooleanPredicate { value: Value::Integer(1) })
    ));
}

#[test]
fn primary_and_secondary_index_scans_return_matching_rows() {
    let database = TestDatabase::new();
    execute(&database, "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, score INT);").unwrap();
    execute(
        &database,
        "INSERT INTO users (id, name, score) VALUES \
             (1, 'Ada', 10), (2, 'Grace', 20), (3, 'Linus', 20), (4, 'Margaret', 30);",
    )
    .unwrap();
    execute(&database, "CREATE INDEX users_score ON users (score);").unwrap();
    execute(&database, "INSERT INTO users (id, name, score) VALUES (5, 'Ken', 20);").unwrap();

    assert_eq!(
        query(&database, "SELECT id FROM users WHERE id >= 2 AND id < 4;"),
        vec![vec![Value::Integer(2)], vec![Value::Integer(3)]]
    );
    assert_eq!(
        query(&database, "SELECT id FROM users WHERE score == 20 AND id > 2;"),
        vec![vec![Value::Integer(3)], vec![Value::Integer(5)]]
    );
    assert_eq!(
        query(&database, "SELECT id FROM users WHERE score >= 20 AND score < 30;"),
        vec![vec![Value::Integer(2)], vec![Value::Integer(3)], vec![Value::Integer(5)],]
    );
}

#[test]
fn secondary_index_respects_where_short_circuit_order() {
    let database = TestDatabase::new();
    execute(&database, "CREATE TABLE numbers (id INT PRIMARY KEY, score INT);").unwrap();
    execute(&database, "INSERT INTO numbers (id, score) VALUES (1, 8), (2, 7);").unwrap();

    let failing = [
        "SELECT id FROM numbers WHERE 10 / (id - 1) > 0 AND score == 7;",
        "SELECT id FROM numbers WHERE score >= 7 AND 10 / (id - 1) > 0 AND score <= 7;",
    ];
    let guarded = "SELECT id FROM numbers WHERE score == 7 AND 10 / (id - 1) > 0;";
    for sql in failing {
        assert!(matches!(
            try_rows(execute(&database, sql).unwrap()),
            Err(ExecutorError::DivisionByZero)
        ));
    }
    assert_eq!(query(&database, guarded), [vec![Value::Integer(2)]]);

    execute(&database, "CREATE INDEX numbers_score ON numbers (score);").unwrap();
    for sql in failing {
        assert!(matches!(
            try_rows(execute(&database, sql).unwrap()),
            Err(ExecutorError::DivisionByZero)
        ));
    }
    assert_eq!(query(&database, guarded), [vec![Value::Integer(2)]]);
}

#[test]
fn secondary_indexes_preserve_errors_from_nullable_comparisons() {
    let database = TestDatabase::new();
    execute(
        &database,
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT NULLABLE, score INT NULLABLE, amount FLOAT NULLABLE);",
    )
    .unwrap();
    execute(&database, "INSERT INTO items (id) VALUES (1);").unwrap();

    let queries = [
        "SELECT id FROM items WHERE name == 'a';",
        "SELECT id FROM items WHERE score == 7;",
        "SELECT id FROM items WHERE amount < 1.5;",
        "SELECT id FROM items WHERE score == 7 AND id == 2;",
    ];
    for sql in queries {
        assert!(matches!(
            try_rows(execute(&database, sql).unwrap()),
            Err(ExecutorError::ComparisonTypeMismatch { .. })
        ));
    }
    execute(&database, "CREATE INDEX items_name ON items (name);").unwrap();
    execute(&database, "CREATE INDEX items_score ON items (score);").unwrap();
    execute(&database, "CREATE INDEX items_amount ON items (amount);").unwrap();
    for sql in queries {
        assert!(matches!(
            try_rows(execute(&database, sql).unwrap()),
            Err(ExecutorError::ComparisonTypeMismatch { .. })
        ));
    }
}

#[test]
fn limit_and_offset_select_the_requested_window() {
    let database = TestDatabase::new();
    execute(&database, "CREATE TABLE numbers (id INT PRIMARY KEY);").unwrap();
    execute(&database, "INSERT INTO numbers (id) VALUES (1), (2), (3), (4);").unwrap();

    assert_eq!(
        query(&database, "SELECT id FROM numbers LIMIT 2 OFFSET 1;"),
        vec![vec![Value::Integer(2)], vec![Value::Integer(3)]]
    );
    assert!(query(&database, "SELECT id FROM numbers OFFSET 10;").is_empty());
    assert!(query(&database, "SELECT id FROM numbers LIMIT 0;").is_empty());
}

#[test]
fn ordered_limit_only_reads_the_rows_needed_after_filtering_and_offset() {
    let database = TestDatabase::new();
    execute(&database, "CREATE TABLE numbers (id INT PRIMARY KEY, score INT);").unwrap();
    execute(
        &database,
        "INSERT INTO numbers (id, score) VALUES (1, 0), (2, 2), (3, 0), (4, 2), (5, 2);",
    )
    .unwrap();

    assert_eq!(
        query(
            &database,
            "SELECT id FROM numbers WHERE score == 2 OR 10 / (id - 1) < 0 \
             ORDER BY id DESC LIMIT 1 OFFSET 2;"
        ),
        vec![vec![Value::Integer(2)]]
    );
}

#[test]
fn limit_zero_never_opens_its_input_scan() {
    let database = TestDatabase::new();
    execute(&database, "CREATE TABLE numbers (id INT PRIMARY KEY);").unwrap();
    let statement = Parser::new("SELECT id FROM numbers;").stmt().unwrap();
    let plan = Planner::new(&database.db).plan_physical_statement(&statement).unwrap();
    let (mut nodes, input, schema) = plan.into_parts();
    let root = NodeId::new(nodes.len());
    nodes.push(PhysicalPlanNode::Limit { input, limit: 0 });

    // The callback has no table lock. Opening the input would fail authorization.
    let output = database
        .db
        .transact(Mode::Ordinary, &[], |statement| {
            Executor::in_transaction(statement)
                .execute(PhysicalPlan::from_parts(nodes, root, schema))
        })
        .unwrap();
    assert!(try_rows(output).unwrap().is_empty());
}

#[test]
fn offset_reports_errors_from_the_rows_it_consumes() {
    let database = TestDatabase::new();
    execute(&database, "CREATE TABLE numbers (id INT PRIMARY KEY);").unwrap();
    execute(&database, "INSERT INTO numbers (id) VALUES (1), (2), (3);").unwrap();

    assert!(matches!(
        try_rows(
            execute(&database, "SELECT id FROM numbers WHERE 10 / (2 - id) > 0 OFFSET 2;").unwrap()
        ),
        Err(ExecutorError::DivisionByZero)
    ));
}

#[test]
fn fallback_sort_orders_an_unprojected_nullable_text_key_and_keeps_duplicates() {
    let database = TestDatabase::new();
    execute(&database, "CREATE TABLE items (id INT PRIMARY KEY, name TEXT NULLABLE, score INT);")
        .unwrap();
    execute(
        &database,
        "INSERT INTO items (id, name, score) VALUES              (1, 'é', 40), (2, 'ab', 30), (3, 'a', 20), (4, 'a', 20);",
    )
    .unwrap();
    execute(&database, "INSERT INTO items (id, score) VALUES (5, 10);").unwrap();

    assert_eq!(
        query(&database, "SELECT score FROM items ORDER BY name;"),
        [10, 20, 20, 30, 40].map(|score| vec![Value::Integer(score)])
    );
    assert_eq!(
        query(&database, "SELECT score FROM items ORDER BY name DESC LIMIT 3 OFFSET 1;"),
        [30, 20, 20].map(|score| vec![Value::Integer(score)])
    );
}

#[test]
fn order_by_compares_unprojected_terms_lexicographically_before_pagination() {
    let database = TestDatabase::new();
    execute(
        &database,
        "CREATE TABLE items (id INT PRIMARY KEY, category INT, label TEXT NULLABLE);",
    )
    .unwrap();
    execute(
        &database,
        "INSERT INTO items (id, category, label) VALUES
             (1, 1, 'a'), (2, 2, 'z'), (3, 1, 'z'), (4, 1, 'z'), (5, 2, 'a');",
    )
    .unwrap();
    execute(&database, "INSERT INTO items (id, category) VALUES (6, 1);").unwrap();
    execute(&database, "CREATE INDEX items_category ON items (category);").unwrap();

    let sql = "SELECT i.id FROM items AS i ORDER BY i.category, i.label DESC, i.id DESC;";
    assert_eq!(query(&database, sql), [4, 3, 1, 6, 2, 5].map(|id| vec![Value::Integer(id)]));
    let paginated = "SELECT i.id FROM items AS i
                     ORDER BY i.category, i.label ASC, i.id DESC LIMIT 3 OFFSET 1;";
    assert_eq!(query(&database, paginated), [1, 4, 3].map(|id| vec![Value::Integer(id)]));
}

#[test]
fn fallback_sort_surfaces_an_input_failure_before_returning_a_window() {
    let database = TestDatabase::new();
    execute(&database, "CREATE TABLE numbers (id INT PRIMARY KEY, score INT);").unwrap();
    execute(&database, "INSERT INTO numbers (id, score) VALUES (1, 10), (2, 20), (3, 30);")
        .unwrap();

    assert!(matches!(
        execute(
            &database,
            "SELECT id FROM numbers WHERE 10 / (3 - id) > 0 ORDER BY score LIMIT 1 OFFSET 1;"
        ),
        Err(TestDatabaseError::Executor(ExecutorError::DivisionByZero))
    ));
}

#[test]
fn insert_maps_columns_to_the_table_schema() {
    let database = TestDatabase::new();
    execute(&database, "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, score INT NULLABLE);")
        .unwrap();

    assert!(matches!(
        execute(&database, "INSERT INTO users (name, id) VALUES ('Ada', 1);").unwrap(),
        ExecutionOutput::RowsAffected(1)
    ));
    assert_eq!(
        query(&database, "SELECT id, name, score FROM users;"),
        vec![vec![Value::Integer(1), Value::String("Ada".into()), Value::Null]]
    );
}

#[test]
fn insert_enforces_nullability_and_column_types() {
    let database = TestDatabase::new();
    execute(&database, "CREATE TABLE users (id INT PRIMARY KEY, name TEXT);").unwrap();

    assert!(matches!(
        execute(&database, "INSERT INTO users (id) VALUES (1);"),
        Err(TestDatabaseError::Executor(ExecutorError::Storage(RelationalError::Constraint(
            ConstraintError::NullValue { column }
        )))) if column == "name"
    ));
    assert!(matches!(
        execute(&database, "INSERT INTO users (id, name) VALUES ('two', 'Grace');"),
        Err(TestDatabaseError::Executor(ExecutorError::Storage(RelationalError::Constraint(
            ConstraintError::ColumnTypeMismatch {
                column,
                expected: DataType::Integer,
                actual: "text",
            }
        )))) if column == "id"
    ));
    assert!(query(&database, "SELECT id FROM users;").is_empty());
}

#[test]
fn failed_multi_row_insert_is_atomic() {
    let database = TestDatabase::new();
    execute(&database, "CREATE TABLE users (id INT PRIMARY KEY, name TEXT);").unwrap();

    assert!(
        execute(&database, "INSERT INTO users (id, name) VALUES (1, 'Ada'), (2, 99);").is_err()
    );
    assert!(query(&database, "SELECT id FROM users;").is_empty());
}

#[test]
fn update_evaluates_assignments_and_refreshes_indexes() {
    let database = TestDatabase::new();
    execute(&database, "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, score INT);").unwrap();
    execute(&database, "CREATE INDEX users_name ON users (name);").unwrap();
    execute(
        &database,
        "INSERT INTO users (id, name, score) VALUES (1, 'Ada', 10), (2, 'Grace', 20);",
    )
    .unwrap();

    assert!(matches!(
        execute(
            &database,
            "UPDATE users SET name = 'Linus', score = score + 1 WHERE name == 'Ada';",
        )
        .unwrap(),
        ExecutionOutput::RowsAffected(1)
    ));
    assert!(query(&database, "SELECT id FROM users WHERE name == 'Ada';").is_empty());
    assert_eq!(
        query(&database, "SELECT id, score FROM users WHERE name == 'Linus';"),
        vec![vec![Value::Integer(1), Value::Integer(11)]]
    );
}

#[test]
fn failed_multi_row_update_is_atomic() {
    let database = TestDatabase::new();
    execute(&database, "CREATE TABLE users (id INT PRIMARY KEY, score INT);").unwrap();
    execute(&database, "INSERT INTO users (id, score) VALUES (1, 10), (2, 20);").unwrap();

    assert!(matches!(
        execute(&database, "UPDATE users SET score = 10 / (2 - id);"),
        Err(TestDatabaseError::Executor(ExecutorError::DivisionByZero))
    ));
    assert_eq!(
        query(&database, "SELECT score FROM users;"),
        vec![vec![Value::Integer(10)], vec![Value::Integer(20)]]
    );
}

#[test]
fn delete_removes_matching_rows_and_index_entries() {
    let database = TestDatabase::new();
    execute(&database, "CREATE TABLE users (id INT PRIMARY KEY, name TEXT);").unwrap();
    execute(&database, "CREATE INDEX users_name ON users (name);").unwrap();
    execute(&database, "INSERT INTO users (id, name) VALUES (1, 'Ada'), (2, 'Ada'), (3, 'Grace');")
        .unwrap();

    assert!(matches!(
        execute(&database, "DELETE FROM users WHERE name == 'Ada';").unwrap(),
        ExecutionOutput::RowsAffected(2)
    ));
    assert!(query(&database, "SELECT id FROM users WHERE name == 'Ada';").is_empty());
    assert_eq!(
        query(&database, "SELECT id FROM users WHERE name == 'Grace';"),
        vec![vec![Value::Integer(3)]]
    );
}
