//! Row identity and logical keys through the public relational interface.
#![allow(clippy::panic_in_result_fn)]

use databas_relational::{
    ConstraintError, DataType as Type, IndexValueBound, IndexValueRange, InvalidArgumentError,
    LockMode, RelationalError, RelationalResult, Row,
    ScanDirection::{Forward, Reverse},
    StatementTransactionMode as Mode, TupleSchema, Value,
};

mod support;
use support::{Fixture, column, locks, text};

#[test]
fn composite_primary_keys_compare_coerced_assignments() -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let table = fixture.db.transact(Mode::Ddl, &[], |s| {
        s.create_table_with_primary_key(
            "prices",
            TupleSchema {
                columns: vec![
                    column("amount", Type::Decimal { precision: 5, scale: 2 }, false, false),
                    column("code", Type::Char(3), false, false),
                    column("label", Type::Text, false, false),
                ],
            },
            &["code", "amount"],
        )
    })?;
    let write = locks(&table, LockMode::Exclusive);
    let amount = |value: &str| Value::Decimal(value.parse().unwrap());
    fixture.db.transact(Mode::Ordinary, &write, |s| {
        s.insert(&table, &[amount("2.005"), text("é"), text("original")])
    })?;
    assert!(matches!(
        fixture.db.transact(Mode::Ordinary, &write, |s| {
            s.insert(&table, &[amount("2.014"), text("é  "), text("duplicate")])
        }),
        Err(RelationalError::Constraint(ConstraintError::DuplicateKey))
    ));

    let index = fixture
        .db
        .transact(Mode::Ddl, &[], |s| s.create_index("by_label", "prices", &["label"]))?;
    let fixture = fixture.reopen()?;
    let scan = |s: &databas_relational::Statement<'_>| {
        s.index_scan(&table, &index, &IndexValueRange::default(), Forward)?
            .collect::<RelationalResult<Vec<_>>>()
    };
    fixture.db.transact(Mode::Ordinary, &write, |s| {
        let rows = scan(s)?;
        assert_eq!(rows.len(), 1);
        let locator = &rows[0].locator;
        s.update_row(&table, locator, &[amount("2.014"), text("é "), text("updated")])?;
        assert!(matches!(
            s.update_row(&table, locator, &[amount("2.015"), text("é"), text("invalid")]),
            Err(RelationalError::InvalidArgument(InvalidArgumentError::PrimaryKeyUpdate {
                column, ..
            })) if column == "amount"
        ));
        let rows = scan(s)?;
        assert_eq!(rows.len(), 1);
        assert_eq!(&rows[0].locator, locator);
        assert_eq!(rows[0].values, [amount("2.01"), Value::Char("é  ".into()), text("updated")]);
        Ok(())
    })
}

#[test]
fn hidden_row_ids_distinguish_duplicates_and_survive_updates_and_reopen() -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let table = fixture.db.transact(Mode::Ddl, &[], |s| {
        s.create_table(
            "messages",
            TupleSchema { columns: vec![column("body", Type::Text, false, false)] },
        )
    })?;
    assert!(table.primary_key.is_empty());
    let write = locks(&table, LockMode::Exclusive);
    fixture.db.transact(Mode::Ordinary, &write, |s| {
        s.insert(&table, &[text("same")])?;
        s.insert(&table, &[text("same")])
    })?;
    let index = fixture
        .db
        .transact(Mode::Ddl, &[], |s| s.create_index("by_body", "messages", &["body"]))?;
    let range = IndexValueRange {
        lower: Some(IndexValueBound::Inclusive(text("same"))),
        upper: Some(IndexValueBound::Inclusive(text("same"))),
    };
    let duplicates = fixture.db.transact(Mode::Ordinary, &write, |s| {
        s.index_scan(&table, &index, &range, Forward)?.collect::<RelationalResult<Vec<_>>>()
    })?;
    assert_eq!(duplicates.len(), 2);
    assert_eq!(duplicates[0].values, [text("same")]);
    assert_eq!(duplicates[0].values, duplicates[1].values);
    assert_ne!(duplicates[0].locator, duplicates[1].locator);

    let mut tx = fixture.db.begin(Mode::Ordinary)?;
    tx.statement(Mode::Ordinary, &write, |s| {
        s.insert(&table, &[text("rolled back")])?;
        s.delete_row(&table, &duplicates[0].locator)
    })?;
    tx.rollback()?;
    drop(tx);
    fixture.db.transact(Mode::Ordinary, &write, |s| {
        s.update_row(&table, &duplicates[1].locator, &[text("updated")])
    })?;

    let fixture = fixture.reopen()?;
    fixture.db.transact(Mode::Ordinary, &write, |s| {
        let rows: Vec<Row> =
            s.table_scan(&table, Default::default(), Reverse)?.collect::<RelationalResult<_>>()?;
        assert_eq!(
            rows,
            [
                Row { locator: duplicates[1].locator.clone(), values: vec![text("updated")] },
                duplicates[0].clone()
            ]
        );
        assert_eq!(
            s.index_scan(&table, &index, &range, Forward)?.collect::<RelationalResult<Vec<_>>>()?,
            [duplicates[0].clone()]
        );
        s.delete_row(&table, &duplicates[1].locator)?;
        s.insert(&table, &[text("same")])?;
        let hits =
            s.index_scan(&table, &index, &range, Forward)?.collect::<RelationalResult<Vec<_>>>()?;
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0], duplicates[0]);
        assert_ne!(hits[1].locator, duplicates[1].locator);
        assert!(matches!(
            s.delete_row(&table, &duplicates[1].locator),
            Err(RelationalError::InvalidArgument(InvalidArgumentError::KeyNotFound))
        ));
        Ok(())
    })
}

#[test]
fn composite_primary_keys_remain_ordered_and_clustered_across_reopen() -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let table = fixture.db.transact(Mode::Ddl, &[], |s| {
        s.create_table_with_primary_key(
            "shipments",
            TupleSchema {
                columns: vec![
                    column("item", Type::Integer, false, false),
                    column("depot", Type::Text, false, false),
                    column("in_stock", Type::Boolean, false, false),
                ],
            },
            &["depot", "item"],
        )
    })?;
    let write = locks(&table, LockMode::Exclusive);
    let item = |n, depot, in_stock| [Value::Integer(n), text(depot), Value::Boolean(in_stock)];
    let expected = [item(9, "a", false), item(-2, "ab", false), item(1, "ab", false)];
    fixture.db.transact(Mode::Ordinary, &write, |s| {
        for row in expected.iter().rev() {
            s.insert(&table, row)?;
        }
        Ok::<_, RelationalError>(())
    })?;
    let index = fixture
        .db
        .transact(Mode::Ddl, &[], |s| s.create_index("stock", "shipments", &["in_stock"]))?;
    let fixture = fixture.reopen()?;
    assert!(matches!(
        fixture.db.transact(Mode::Ordinary, &write, |s| s.insert(&table, &item(-2, "ab", true))),
        Err(RelationalError::Constraint(ConstraintError::DuplicateKey))
    ));
    let current = fixture.db.table_schema_by_name("shipments")?;
    assert_eq!(current.primary_key, [1, 0]);
    fixture.db.transact(Mode::Ordinary, &write, |s| {
        let rows = s
            .index_scan(&current, &index, &Default::default(), Forward)?
            .collect::<RelationalResult<Vec<_>>>()?;
        assert_eq!(rows.iter().map(|row| row.values.as_slice()).collect::<Vec<_>>(), expected);
        s.update_row(&current, &rows[1].locator, &item(-2, "ab", true))?;
        s.delete_row(&current, &rows[2].locator)?;
        let rows = s
            .index_scan(&current, &index, &Default::default(), Reverse)?
            .map(|row| row.map(|r| r.values))
            .collect::<RelationalResult<Vec<_>>>()?;
        assert_eq!(rows, [item(-2, "ab", true), item(9, "a", false)]);
        Ok(())
    })
}

#[test]
fn unique_composite_index_keeps_null_tuples_distinct_and_rolls_back_conflicts()
-> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let table = fixture.db.transact(Mode::Ddl, &[], |s| {
        s.create_table(
            "items",
            TupleSchema {
                columns: vec![
                    column("id", Type::Integer, false, true),
                    column("warehouse", Type::Text, false, false),
                    column("code", Type::Integer, true, false),
                ],
            },
        )
    })?;
    let item = |n, warehouse, code| [Value::Integer(n), text(warehouse), code];
    let original = [
        item(1, "north", Value::Null),
        item(2, "north", Value::Null),
        item(3, "north", Value::Integer(3)),
        item(4, "south", Value::Integer(3)),
    ];
    let write = locks(&table, LockMode::Exclusive);
    fixture.db.transact(Mode::Ordinary, &write, |s| {
        for row in &original {
            s.insert(&table, row)?;
        }
        Ok::<_, RelationalError>(())
    })?;
    let index = fixture.db.transact(Mode::Ddl, &[], |s| {
        s.create_unique_index("warehouse_code", "items", &["warehouse", "code"])
    })?;
    let mut tx = fixture.db.begin(Mode::Ordinary)?;
    tx.statement(Mode::Ordinary, &write, |s| s.update(&table, 3, &original[2]))?;
    assert!(matches!(
        tx.statement(Mode::Ordinary, &write, |s| {
            s.insert(&table, &item(5, "east", Value::Integer(3)))?;
            s.update(&table, 4, &item(4, "north", Value::Integer(3)))
        }),
        Err(RelationalError::Constraint(ConstraintError::DuplicateKey))
    ));
    tx.statement(Mode::Ordinary, &write, |s| {
        let rows = s
            .table_scan(&table, Default::default(), Forward)?
            .map(|r| r.map(|r| r.values))
            .collect::<RelationalResult<Vec<_>>>()?;
        assert_eq!(rows, original);
        s.delete(&table, 3)?;
        s.update(&table, 4, &item(4, "north", Value::Integer(3)))
    })?;
    tx.rollback()?;
    drop(tx);
    let fixture = fixture.reopen()?;
    assert_eq!(fixture.db.index_schemas_for_table(&table)?, std::slice::from_ref(&index));
    assert!(index.unique);
    fixture.db.transact(Mode::Ordinary, &write, |s| {
        let rows = s
            .index_scan(&table, &index, &Default::default(), Forward)?
            .map(|r| r.map(|r| r.values))
            .collect::<RelationalResult<Vec<_>>>()?;
        assert_eq!(
            rows,
            [original[2].clone(), original[0].clone(), original[1].clone(), original[3].clone()]
        );
        Ok(())
    })
}
