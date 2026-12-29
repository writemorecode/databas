//! Composite index bounds through scoped statements.
#![allow(clippy::panic_in_result_fn)]

use databas_relational::{
    DataType, IndexTupleRange,
    IndexValueBound::{Exclusive, Inclusive},
    IndexValueRange, LockMode, RelationalError, RelationalResult,
    ScanDirection::{Forward, Reverse},
    StatementTransactionMode as Mode, TupleSchema, Value,
};
use futures::{StreamExt, TryStreamExt};

mod support;
use support::{Fixture, column, locks, text};

// cargo test --release -p databas-relational benchmark_index_range_probes -- --ignored --nocapture
#[test]
#[ignore = "release benchmark: distinct non-unique index probes"]
fn benchmark_index_range_probes() -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let db = &fixture.db;
    let (table, index) = futures::executor::block_on(db.transact(Mode::Ddl, &[], async |s| {
        let table = s
            .create_table(
                "items",
                TupleSchema {
                    columns: vec![
                        column("id", DataType::Integer, false, true),
                        column("revision", DataType::Integer, false, false),
                    ],
                },
            )
            .await?;
        let index = s.create_index("revisions", "items", &["revision"]).await?;
        Ok::<_, RelationalError>((table, index))
    }))?;
    for count in [8_000, 16_000, 32_000] {
        let start = std::time::Instant::now();
        futures::executor::block_on(db.transact(
            Mode::Ordinary,
            &locks(&table, LockMode::Shared),
            async |s| {
                for i in 0..count {
                    // Leave gaps so coalescing cannot hide a linear lookup.
                    let range = IndexTupleRange {
                        equality: vec![Value::Integer(i * 2)],
                        next: Default::default(),
                    };
                    assert!(
                        s.index_tuple_scan(&table, &index, &range, Forward)
                            .await?
                            .next()
                            .await
                            .transpose()?
                            .is_none()
                    );
                }
                Ok::<_, RelationalError>(())
            },
        ))?;
        eprintln!("{count} probes: {:?}", start.elapsed());
    }
    Ok(())
}

#[test]
fn tuple_intervals_include_duplicate_extremes_but_not_adjacent_components() -> RelationalResult<()>
{
    let fixture = Fixture::new()?;
    let db = &fixture.db;
    let (table, index) = futures::executor::block_on(db.transact(Mode::Ddl, &[], async |s| {
        let table = s
            .create_table(
                "items",
                TupleSchema {
                    columns: vec![
                        column("id", DataType::Integer, false, true),
                        column("label", DataType::Text, false, false),
                        column("revision", DataType::UnsignedInteger, false, false),
                    ],
                },
            )
            .await?;
        let index = s.create_index("revisions", "items", &["label", "revision"]).await?;
        Ok::<_, RelationalError>((table, index))
    }))?;
    futures::executor::block_on(db.transact(
        Mode::Ordinary,
        &locks(&table, LockMode::Exclusive),
        async |s| {
            for (id, label, revision) in [
                (i32::MIN, "a", u64::MAX),
                (i32::MAX, "a", u64::MAX),
                (1, "a", u64::MAX - 1),
                (2, "a\0", 0),
                (3, "ab", 0),
                (4, "", u64::MAX),
                (5, "a", 0),
            ] {
                s.insert(
                    &table,
                    &[Value::Integer(id), text(label), Value::UnsignedInteger(revision)],
                )
                .await?;
            }
            Ok::<_, RelationalError>(())
        },
    ))?;
    futures::executor::block_on(db.transact(
        Mode::Ordinary,
        &locks(&table, LockMode::Shared),
        async |s| {
            let ids = async |range: IndexTupleRange, direction| -> RelationalResult<Vec<_>> {
                // Observe the table value, not the current representation of its locator.
                s.index_tuple_scan(&table, &index, &range, direction)
                    .await?
                    .map(|r| r.map(|r| r.values[0].clone()))
                    .try_collect()
                    .await
            };
            let unsigned = Value::UnsignedInteger;
            let equal = IndexTupleRange {
                equality: vec![text("a"), unsigned(u64::MAX)],
                next: Default::default(),
            };
            let prefix = IndexTupleRange { equality: vec![text("a")], next: Default::default() };
            let range = |lower, upper| IndexTupleRange {
                equality: prefix.equality.clone(),
                next: IndexValueRange { lower, upper },
            };
            let int = Value::Integer;
            assert_eq!(ids(equal.clone(), Forward).await?, [int(i32::MIN), int(i32::MAX)]);
            assert_eq!(ids(equal, Reverse).await?, [int(i32::MAX), int(i32::MIN)]);
            assert_eq!(
                ids(prefix.clone(), Reverse).await?,
                [int(i32::MAX), int(i32::MIN), int(1), int(5)]
            );
            assert_eq!(
                ids(
                    range(
                        Some(Exclusive(unsigned(u64::MAX - 1))),
                        Some(Inclusive(unsigned(u64::MAX)))
                    ),
                    Reverse
                )
                .await?,
                [int(i32::MAX), int(i32::MIN)]
            );
            assert_eq!(
                ids(range(None, Some(Exclusive(unsigned(u64::MAX)))), Forward).await?,
                [int(5), int(1)]
            );
            assert!(
                ids(range(Some(Exclusive(unsigned(u64::MAX))), None), Reverse).await?.is_empty()
            );
            let after_a = IndexTupleRange {
                equality: vec![],
                next: IndexValueRange { lower: Some(Exclusive(text("a"))), upper: None },
            };
            assert_eq!(ids(after_a, Forward).await?, [int(2), int(3)]);
            Ok(())
        },
    ))
}
