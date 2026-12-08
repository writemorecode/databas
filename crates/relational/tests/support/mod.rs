#![allow(dead_code, clippy::unwrap_used)]

use databas_relational::{
    ColumnSchema, DataType, Database, LockMode, RelationalResult, Row, ScanDirection::Forward,
    StatementTransactionMode as Mode, TableId, TableKey, TableSchema, TupleSchema, Value,
};

pub struct Fixture {
    pub db: Database,
    dir: tempfile::TempDir,
}

impl Fixture {
    pub fn new() -> RelationalResult<Self> {
        let dir = tempfile::tempdir()?;
        let db = Database::create(dir.path().join("test.db"))?;
        Ok(Self { db, dir })
    }

    pub fn reopen(self) -> RelationalResult<Self> {
        let Self { db, dir } = self;
        drop(db);
        let db = Database::open(dir.path().join("test.db"))?;
        Ok(Self { db, dir })
    }

    pub fn create_table(&self, name: &str) -> RelationalResult<TableSchema> {
        self.db.transact(Mode::Ddl, &[], |s| s.create_table(name, schema()))
    }

    pub fn keys(&self, table: &TableSchema) -> RelationalResult<Vec<TableKey>> {
        self.db.transact(Mode::Ordinary, &locks(table, LockMode::Shared), |s| {
            s.table_scan(table, Default::default(), Forward)?
                .map(|r| r.map(|r| integer_id(&r)))
                .collect()
        })
    }
}

pub fn column(name: &str, data_type: DataType, nullable: bool, primary_key: bool) -> ColumnSchema {
    ColumnSchema { name: name.into(), data_type, nullable, primary_key }
}

pub fn schema() -> TupleSchema {
    TupleSchema {
        columns: vec![
            column("id", DataType::Integer, false, true),
            column("label", DataType::Text, true, false),
        ],
    }
}

pub fn locks(table: &TableSchema, mode: LockMode) -> [(TableId, LockMode); 1] {
    [(table.table_id.into(), mode)]
}

pub fn text(value: &str) -> Value {
    Value::String(value.into())
}

#[allow(clippy::panic)]
pub fn integer_id(row: &Row) -> TableKey {
    let Value::Integer(id) = row.values[0] else {
        panic!("expected a test row with an integer ID")
    };
    id
}

pub fn row(id: TableKey, label: &str) -> [Value; 2] {
    [Value::Integer(id), text(label)]
}
