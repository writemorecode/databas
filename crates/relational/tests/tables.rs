//! Table, index, and catalog behavior through public statements.
#![allow(clippy::panic_in_result_fn)]

use databas_relational::{
    ConstraintError, DataType as Type, IndexTupleRange, IndexValueBound as IndexBound,
    IndexValueRange, InvalidArgumentError, LockMode, RelationalError, RelationalResult,
    ScanDirection::{Forward, Reverse},
    StatementTransactionMode as Mode, TableKey, TableKeyBound, TableKeyRange, TupleSchema, Value,
};
use futures::{StreamExt, TryStreamExt};

mod support;
use support::{Fixture, column, integer_id, locks, row, schema, text};

#[test]
fn rows_keep_their_types_and_contents_after_reopen() -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let columns = vec![
        column("id", Type::Integer, false, true),
        column("label", Type::Text, true, false),
        column("available", Type::Boolean, false, false),
        column("temperature", Type::Float, false, false),
        column("revision", Type::UnsignedInteger, false, false),
    ];
    let table = futures::executor::block_on(fixture.db.transact(Mode::Ddl, &[], async |s| {
        s.create_table("items", TupleSchema { columns: columns.clone() }).await
    }))?;
    let first = [
        Value::Integer(-17),
        text(&"é\0🌱".repeat(2000)),
        Value::Boolean(false),
        Value::Float(-12.5),
        Value::UnsignedInteger(u64::MAX),
    ];
    let second = [
        Value::Integer(5),
        Value::Null,
        Value::Boolean(true),
        Value::Float(0.0),
        Value::UnsignedInteger(0),
    ];
    futures::executor::block_on(fixture.db.transact(
        Mode::Ordinary,
        &locks(&table, LockMode::Exclusive),
        async |s| {
            s.insert(&table, &second).await?;
            s.insert(&table, &first).await
        },
    ))?;
    let fixture = fixture.reopen()?;
    let (current, rows) = futures::executor::block_on(fixture.db.transact(
        Mode::Ordinary,
        &locks(&table, LockMode::Shared),
        async |s| {
            let current = s.table_schema_by_name("items").await?;
            let rows = s
                .table_scan(&current, Default::default(), Forward)
                .await?
                .try_collect::<Vec<_>>()
                .await?;
            Ok::<_, RelationalError>((current, rows))
        },
    ))?;
    assert_eq!(current.row.columns, columns);
    assert_eq!(rows[0].values, first);
    assert_eq!(rows[1].values, second);
    assert_eq!(rows.len(), 2);
    Ok(())
}

#[test]
fn decimal_timestamp_and_char_rows_and_index_keys_survive_reopen() -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let db = &fixture.db;
    let columns = vec![
        column("id", Type::Integer, false, true),
        column("money", Type::Decimal { precision: 12, scale: 2 }, false, false),
        column("code", Type::Char(3), false, false),
        column("placed_at", Type::Timestamp, false, false),
    ];
    let table = futures::executor::block_on(db.transact(Mode::Ddl, &[], async |s| {
        s.create_table("sales", TupleSchema { columns: columns.clone() }).await
    }))?;
    let amount = |value: &str| Value::Decimal(value.parse().unwrap());
    let at = |value: &str| Value::Timestamp(value.parse().unwrap());
    futures::executor::block_on(db.transact(
        Mode::Ordinary,
        &locks(&table, LockMode::Exclusive),
        async |s| {
            s.insert(
                &table,
                &[Value::Integer(1), amount("2.005"), text("é"), at("2100-12-31 23:59:59")],
            )
            .await?;
            s.insert(
                &table,
                &[
                    Value::Integer(2),
                    amount("-9999999999.99"),
                    text("áb"),
                    text("1900-01-01 00:00:00"),
                ],
            )
            .await
        },
    ))?;
    let indexes = futures::executor::block_on(db.transact(Mode::Ddl, &[], async |s| {
        let mut indexes = Vec::new();
        for name in ["money", "code", "placed_at"] {
            indexes.push(s.create_index(name, "sales", &[name]).await?);
        }
        Ok::<_, RelationalError>(indexes)
    }))?;
    let fixture = fixture.reopen()?;
    assert_eq!(
        futures::executor::block_on(fixture.db.table_schema_by_name("sales"))?.row.columns,
        columns
    );
    assert_eq!(futures::executor::block_on(fixture.db.index_schemas_for_table(&table))?, indexes);
    futures::executor::block_on(fixture.db.transact(
        Mode::Ordinary,
        &locks(&table, LockMode::Shared),
        async |s| {
            for index in &indexes {
                let rows = s
                    .index_scan(&table, index, &IndexValueRange::default(), Forward)
                    .await?
                    .try_collect::<Vec<_>>()
                    .await?;
                assert_eq!(rows.iter().map(integer_id).collect::<Vec<_>>(), [2, 1]);
                assert_eq!(
                    rows[1].values,
                    [
                        Value::Integer(1),
                        amount("2.01"),
                        Value::Char("é  ".to_owned()),
                        at("2100-12-31 23:59:59")
                    ]
                );
                assert!(matches!(rows[1].values[1], Value::Decimal(value) if value.scale() == 2));
            }
            let exact_bound = amount("2.005");
            let range =
                IndexValueRange { lower: Some(IndexBound::Exclusive(exact_bound)), upper: None };
            let keys = s
                .index_scan(&table, &indexes[0], &range, Forward)
                .await?
                .map(|row| row.map(|row| integer_id(&row)))
                .try_collect::<Vec<_>>()
                .await?;
            assert_eq!(keys, [1]);
            Ok(())
        },
    ))
}

#[test]
fn invalid_schemas_and_rows_do_not_change_existing_data() -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let db = &fixture.db;
    let columns = vec![column("id", Type::Integer, true, true)];
    assert!(matches!(
        futures::executor::block_on(db.transact(Mode::Ddl, &[], async |s| {
            s.create_table("items", TupleSchema { columns }).await
        })),
        Err(RelationalError::InvalidArgument(InvalidArgumentError::InvalidPrimaryKey { .. }))
    ));
    for data_type in [Type::Char(0), Type::Decimal { precision: 2, scale: 3 }] {
        let columns = vec![column("id", data_type, false, false)];
        assert!(matches!(
            futures::executor::block_on(db.transact(Mode::Ddl, &[], async |s| {
                s.create_table_with_primary_key("items", TupleSchema { columns }, &["id"]).await
            })),
            Err(RelationalError::InvalidArgument(InvalidArgumentError::InvalidColumnType { .. }))
        ));
    }
    let table = fixture.create_table("items")?;
    assert!(matches!(
        fixture.create_table("items"),
        Err(RelationalError::Constraint(ConstraintError::DuplicateTableName { .. }))
    ));
    let write = locks(&table, LockMode::Exclusive);
    futures::executor::block_on(
        db.transact(Mode::Ordinary, &write, async |s| s.insert(&table, &row(1, "original")).await),
    )?;
    assert!(matches!(
        futures::executor::block_on(db.transact(Mode::Ordinary, &write, async |s| {
            s.insert(&table, &[Value::Null, text("bad")]).await
        })),
        Err(RelationalError::Constraint(ConstraintError::NullValue { .. }))
    ));
    assert!(matches!(
        futures::executor::block_on(db.transact(Mode::Ordinary, &write, async |s| {
            s.insert(&table, &[Value::Integer(2), Value::Boolean(false)]).await
        })),
        Err(RelationalError::Constraint(ConstraintError::ColumnTypeMismatch { .. }))
    ));
    assert!(matches!(
        futures::executor::block_on(db.transact(Mode::Ordinary, &write, async |s| {
            s.insert(&table, &[Value::Integer(2)]).await
        })),
        Err(RelationalError::InvalidArgument(InvalidArgumentError::TableRowValueCount { .. }))
    ));
    assert!(matches!(
        futures::executor::block_on(
            db.transact(Mode::Ordinary, &write, async |s| s
                .update(&table, 1, &row(2, "bad"))
                .await)
        ),
        Err(RelationalError::InvalidArgument(InvalidArgumentError::PrimaryKeyUpdate { .. }))
    ));
    assert!(matches!(
        futures::executor::block_on(
            db.transact(Mode::Ordinary, &write, async |s| s.delete(&table, 2).await)
        ),
        Err(RelationalError::InvalidArgument(InvalidArgumentError::KeyNotFound))
    ));
    assert_eq!(fixture.keys(&table)?, [1]);
    Ok(())
}

#[test]
fn index_backfill_and_mutations_keep_duplicate_values_addressable_by_primary_key()
-> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let table = fixture.create_table("items")?;
    let write = locks(&table, LockMode::Exclusive);
    futures::executor::block_on(fixture.db.transact(Mode::Ordinary, &write, async |s| {
        for (id, label) in [(3, "a\0"), (-7, "a"), (4, "ab"), (1, "a")] {
            s.insert(&table, &row(id, label)).await?;
        }
        Ok::<_, RelationalError>(())
    }))?;
    let index =
        futures::executor::block_on(fixture.db.transact(Mode::Ddl, &[], async |s| {
            s.create_index("labels", "items", &["label"]).await
        }))?;
    assert!(!index.unique);
    assert_eq!(index.columns[0].column.name, "label");
    let db = &fixture.db;
    assert!(matches!(
        futures::executor::block_on(
            db.transact(Mode::Ddl, &[], async |s| s.create_index("labels", "items", &["id"]).await)
        ),
        Err(RelationalError::Constraint(ConstraintError::DuplicateIndexName { .. }))
    ));
    assert!(matches!(
        futures::executor::block_on(db.transact(Mode::Ddl, &[], async |s| {
            s.create_index("invalid", "items", &["missing"]).await
        })),
        Err(RelationalError::InvalidArgument(InvalidArgumentError::ColumnNotFound { .. }))
    ));
    assert_eq!(
        futures::executor::block_on(db.index_schemas_for_table(&table))?,
        std::slice::from_ref(&index)
    );
    futures::executor::block_on(fixture.db.transact(Mode::Ordinary, &write, async |s| {
        let keys = s
            .index_scan(&table, &index, &IndexValueRange::default(), Forward)
            .await?
            .map(|row| row.map(|r| integer_id(&r)))
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(keys, [-7, 1, 3, 4]);
        s.update(&table, -7, &row(-7, "ab")).await?;
        s.update(&table, -7, &row(-7, "ab")).await?;
        s.delete(&table, 1).await?;
        s.insert(&table, &row(-9, "ab")).await
    }))?;
    let fixture = fixture.reopen()?;
    let range = IndexValueRange {
        lower: Some(IndexBound::Inclusive(text("ab"))),
        upper: Some(IndexBound::Inclusive(text("ab"))),
    };
    let rows = futures::executor::block_on(fixture.db.transact(
        Mode::Ordinary,
        &locks(&table, LockMode::Shared),
        async |s| {
            s.index_scan(&table, &index, &range, Reverse)
                .await?
                .map(|r| r.map(|r| r.values))
                .try_collect::<Vec<_>>()
                .await
        },
    ))?;
    assert_eq!(rows, [row(4, "ab"), row(-7, "ab"), row(-9, "ab")]);
    assert_eq!(fixture.keys(&table)?, [-9, -7, 3, 4]);
    Ok(())
}

#[test]
fn ranges_apply_both_bounds_in_either_direction_and_include_extreme_duplicate_keys()
-> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let table = fixture.create_table("items")?;
    let db = &fixture.db;
    let (index, composite) = futures::executor::block_on(db.transact(Mode::Ddl, &[], async |s| {
        Ok::<_, RelationalError>((
            s.create_index("labels", "items", &["label"]).await?,
            s.create_index("label_id", "items", &["label", "id"]).await?,
        ))
    }))?;
    let long = "m".repeat(300);
    futures::executor::block_on(db.transact(
        Mode::Ordinary,
        &locks(&table, LockMode::Exclusive),
        async |s| {
            s.insert(&table, &row(0, "a")).await?;
            s.insert(&table, &row(65, "z")).await?;
            for key in std::iter::once(TableKey::MIN).chain(1..=64).chain([TableKey::MAX]) {
                s.insert(&table, &row(key, &long)).await?;
            }
            Ok::<_, RelationalError>(())
        },
    ))?;
    futures::executor::block_on(db.transact(
        Mode::Ordinary,
        &locks(&table, LockMode::Shared),
        async |s| {
            let range = TableKeyRange {
                lower: Some(TableKeyBound::Exclusive(3)),
                upper: Some(TableKeyBound::Inclusive(6)),
            };
            let index_range = IndexValueRange {
                lower: Some(IndexBound::Exclusive(text("a"))),
                upper: Some(IndexBound::Inclusive(text(&long))),
            };
            let exclude_middle =
                IndexValueRange { lower: None, upper: Some(IndexBound::Exclusive(text(&long))) };
            let mut expected = [TableKey::MIN]
                .into_iter()
                .chain(1..=64)
                .chain([TableKey::MAX])
                .collect::<Vec<_>>();
            for (direction, table_keys) in [(Forward, [4, 5, 6]), (Reverse, [6, 5, 4])] {
                let keys = s
                    .table_scan(&table, range, direction)
                    .await?
                    .map(|r| r.map(|r| integer_id(&r)))
                    .try_collect::<Vec<_>>()
                    .await?;
                assert_eq!(keys, table_keys);
                let keys = s
                    .index_scan(&table, &index, &index_range, direction)
                    .await?
                    .map(|r| r.map(|r| integer_id(&r)))
                    .try_collect::<Vec<_>>()
                    .await?;
                assert_eq!(keys, expected);
                expected.reverse();
                let keys = s
                    .index_scan(&table, &index, &exclude_middle, direction)
                    .await?
                    .map(|r| r.map(|r| integer_id(&r)))
                    .try_collect::<Vec<_>>()
                    .await?;
                assert_eq!(keys, [0]);
            }
            let composite_range = IndexTupleRange {
                equality: vec![text(&long)],
                next: IndexValueRange {
                    lower: Some(IndexBound::Exclusive(Value::Integer(3))),
                    upper: Some(IndexBound::Inclusive(Value::Integer(6))),
                },
            };
            let keys = s
                .index_tuple_scan(&table, &composite, &composite_range, Reverse)
                .await?
                .map(|r| r.map(|r| integer_id(&r)))
                .try_collect::<Vec<_>>()
                .await?;
            assert_eq!(keys, [6, 5, 4]);
            let mut expected = vec![0];
            expected.extend([TableKey::MIN].into_iter().chain(1..=64).chain([TableKey::MAX, 65]));
            let keys = s
                .index_scan(&table, &composite, &IndexValueRange::default(), Forward)
                .await?
                .map(|r| r.map(|r| integer_id(&r)))
                .try_collect::<Vec<_>>()
                .await?;
            assert_eq!(keys, expected);
            let impossible =
                TableKeyRange { lower: Some(TableKeyBound::Exclusive(TableKey::MAX)), upper: None };
            assert!(s.table_scan(&table, impossible, Forward).await?.next().await.is_none());
            Ok(())
        },
    ))
}

#[test]
fn a_primary_key_scan_can_delete_its_current_row_without_skipping_survivors() -> RelationalResult<()>
{
    let fixture = Fixture::new()?;
    let table = fixture.create_table("items")?;
    for direction in [Forward, Reverse] {
        futures::executor::block_on(fixture.db.transact(
            Mode::Ordinary,
            &locks(&table, LockMode::Exclusive),
            async |s| {
                for key in 1..=50 {
                    s.insert(&table, &row(key, &"row".repeat(160))).await?;
                }
                let mut scan = s.table_scan(&table, Default::default(), direction).await?;
                let mut deleted = Vec::new();
                while let Some(row) = scan.next().await {
                    let row = row?;
                    s.delete_row(&table, &row.locator).await?;
                    deleted.push(integer_id(&row));
                }
                if direction == Reverse {
                    deleted.reverse();
                }
                assert_eq!(deleted, (1..=50).collect::<Vec<_>>());
                Ok::<_, RelationalError>(())
            },
        ))?;
        assert!(fixture.keys(&table)?.is_empty());
    }
    Ok(())
}

#[test]
fn a_primary_key_scan_survives_growing_its_rows() -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let table = fixture.create_table("items")?;
    let payload = "grow".repeat(240);
    futures::executor::block_on(fixture.db.transact(
        Mode::Ordinary,
        &locks(&table, LockMode::Exclusive),
        async |s| {
            for key in 1..=40 {
                s.insert(&table, &row(key, "initial")).await?;
            }
            let mut scan = s.table_scan(&table, Default::default(), Forward).await?;
            while let Some(current) = scan.next().await {
                let current = current?;
                assert_eq!(current.values[1], text("initial"));
                s.update_row(&table, &current.locator, &row(integer_id(&current), &payload))
                    .await?;
            }
            Ok::<_, RelationalError>(())
        },
    ))?;
    assert_eq!(fixture.keys(&table)?, (1..=40).collect::<Vec<_>>());
    futures::executor::block_on(fixture.db.transact(
        Mode::Ordinary,
        &locks(&table, LockMode::Shared),
        async |s| {
            let mut scan = s.table_scan(&table, Default::default(), Forward).await?;
            while let Some(current) = scan.next().await {
                assert_eq!(current?.values[1], text(&payload));
            }
            Ok(())
        },
    ))
}

#[test]
fn system_catalogs_are_readable_but_cannot_be_changed_by_user_operations() -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let table = fixture.create_table("items")?;
    let db = &fixture.db;
    let sys_tables = futures::executor::block_on(db.table_schema_by_name("sys_tables"))?;
    let sys_columns = futures::executor::block_on(db.table_schema_by_name("sys_columns"))?;
    let sys_indexes = futures::executor::block_on(db.table_schema_by_name("sys_indexes"))?;
    let index =
        futures::executor::block_on(db.transact(Mode::Ddl, &[], async |s| {
            s.create_index("labels", "items", &["label"]).await
        }))?;
    futures::executor::block_on(db.transact(Mode::Ddl, &[], async |s| {
        let tables = s
            .table_scan(&sys_tables, Default::default(), Forward)
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        let indexes = s
            .table_scan(&sys_indexes, Default::default(), Forward)
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        let columns = s
            .table_scan(&sys_columns, Default::default(), Forward)
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        assert!(
            tables.iter().any(|r| integer_id(r) == table.table_id && r.values[1] == text("items"))
        );
        assert!(
            indexes
                .iter()
                .any(|r| integer_id(r) == index.index_id && r.values[1] == text("labels"))
        );
        assert!(columns.iter().any(|r| r.values[2] == Value::Integer(index.index_id)
            && r.values[4] == text("label")
            && r.values[8] == Value::Integer(table.table_id)
            && r.values[9] == Value::UnsignedInteger(1)));
        Ok::<_, RelationalError>(())
    }))?;
    for error in
        [
            futures::executor::block_on(
                db.transact(Mode::Ddl, &[], async |s| s.insert(&sys_tables, &[]).await),
            ),
            futures::executor::block_on(db.transact(Mode::Ddl, &[], async |s| {
                s.update(&sys_indexes, index.index_id, &[]).await
            })),
            futures::executor::block_on(
                db.transact(Mode::Ddl, &[], async |s| s.delete(&sys_columns, 1).await),
            ),
        ]
    {
        assert!(matches!(
            error,
            Err(RelationalError::InvalidArgument(InvalidArgumentError::SystemTableWrite { .. }))
        ));
    }
    assert!(matches!(
        futures::executor::block_on(
            db.transact(Mode::Ddl, &[], async |s| s.drop_table("sys_indexes").await)
        ),
        Err(RelationalError::InvalidArgument(InvalidArgumentError::SystemTableDrop { .. }))
    ));
    assert!(matches!(
        futures::executor::block_on(db.transact(Mode::Ddl, &[], async |s| {
            s.create_index("bad", "sys_tables", &["name"]).await
        })),
        Err(RelationalError::InvalidArgument(InvalidArgumentError::SystemTableIndex { .. }))
    ));
    Ok(())
}

#[test]
fn dropping_and_recreating_schema_objects_does_not_reuse_their_data() -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let table = fixture.create_table("items")?;
    let db = &fixture.db;
    futures::executor::block_on(db.transact(Mode::Ddl, &[], async |s| {
        s.create_index("labels", "items", &["label"]).await?;
        s.create_index("ids", "items", &["id"]).await?;
        s.insert(&table, &row(3, "old")).await
    }))?;
    let mut tx = futures::executor::block_on(db.begin(Mode::Ddl))?;
    futures::executor::block_on(
        tx.statement(Mode::Ddl, &[], async |s| s.drop_table("items").await),
    )?;
    futures::executor::block_on(tx.rollback())?;
    assert_eq!(fixture.keys(&table)?, [3]);
    assert_eq!(futures::executor::block_on(db.index_schemas_for_table(&table))?.len(), 2);
    futures::executor::block_on(db.transact(Mode::Ddl, &[], async |s| s.drop_index("ids").await))?;
    assert_eq!(
        futures::executor::block_on(db.index_schemas_for_table(&table))?
            .iter()
            .map(|i| i.name.as_str())
            .collect::<Vec<_>>(),
        ["labels"]
    );
    let replacement = futures::executor::block_on(db.transact(Mode::Ddl, &[], async |s| {
        s.drop_table("items").await?;
        let table = s.create_table("items", schema()).await?;
        assert!(s.index_schemas_for_table(&table).await?.is_empty());
        s.create_index("labels", "items", &["label"]).await?;
        s.insert(&table, &row(3, "new")).await?;
        Ok::<_, RelationalError>(table)
    }))?;
    drop(tx);
    let fixture = fixture.reopen()?;
    let indexes = futures::executor::block_on(fixture.db.index_schemas_for_table(&replacement))?;
    assert_eq!(indexes.len(), 1);
    let rows = futures::executor::block_on(fixture.db.transact(
        Mode::Ordinary,
        &locks(&replacement, LockMode::Shared),
        async |s| {
            s.index_scan(&replacement, &indexes[0], &IndexValueRange::default(), Forward)
                .await?
                .map(|r| r.map(|r| r.values))
                .try_collect::<Vec<_>>()
                .await
        },
    ))?;
    assert_eq!(rows, [row(3, "new")]);
    Ok(())
}
