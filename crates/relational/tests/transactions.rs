//! Transaction guarantees exercised through the same interface as the executor.
#![allow(clippy::panic_in_result_fn, clippy::unwrap_used)]

use databas_relational::{
    ConstraintError, Database, IndexValueRange, InvalidArgumentError, LockError, LockMode,
    RelationalError, RelationalResult, ScanDirection::Forward, StatementTransactionMode as Mode,
    TableSchema,
};
use futures::{StreamExt, TryStreamExt};

mod support;
use support::{Fixture, locks, row, schema};

#[test]
fn failed_statement_restores_rows_and_all_indexes_without_undoing_prior_work()
-> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let db = &fixture.db;
    let table = fixture.create_table("items")?;
    let (by_label, by_id) = futures::executor::block_on(db.transact(Mode::Ddl, &[], async |s| {
        Ok::<_, RelationalError>((
            s.create_index("labels", "items", &["label"]).await?,
            s.create_index("ids", "items", &["id"]).await?,
        ))
    }))?;
    let mut tx = futures::executor::block_on(db.begin(Mode::Ordinary))?;
    let write = locks(&table, LockMode::Exclusive);
    futures::executor::block_on(
        tx.statement(Mode::Ordinary, &write, async |s| s.insert(&table, &row(1, "original")).await),
    )?;
    let failed = futures::executor::block_on(tx.statement(Mode::Ordinary, &write, async |s| {
        s.update(&table, 1, &row(1, "updated")).await?;
        s.insert(&table, &row(2, "new")).await?;
        s.delete(&table, 1).await?;
        s.insert(&table, &row(2, "duplicate")).await
    }));
    assert!(matches!(failed, Err(RelationalError::Constraint(ConstraintError::DuplicateKey))));
    futures::executor::block_on(tx.commit())?;

    futures::executor::block_on(db.transact(
        Mode::Ordinary,
        &locks(&table, LockMode::Shared),
        async |s| {
            for index in [&by_label, &by_id] {
                let rows = s
                    .index_scan(&table, index, &IndexValueRange::default(), Forward)
                    .await?
                    .map(|r| r.map(|r| r.values))
                    .try_collect::<Vec<_>>()
                    .await?;
                assert_eq!(rows, [row(1, "original")]);
            }
            let rows = s
                .table_scan(&table, Default::default(), Forward)
                .await?
                .map(|r| r.map(|r| r.values))
                .try_collect::<Vec<_>>()
                .await?;
            assert_eq!(rows, [row(1, "original")]);
            Ok(())
        },
    ))
}

#[test]
#[cfg(panic = "unwind")]
#[allow(clippy::panic)]
fn an_unwinding_statement_leaves_the_transaction_usable() -> RelationalResult<()> {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    let fixture = Fixture::new()?;
    let table = fixture.create_table("items")?;
    let mut tx = futures::executor::block_on(fixture.db.begin(Mode::Ordinary))?;
    let write = locks(&table, LockMode::Exclusive);
    futures::executor::block_on(
        tx.statement(Mode::Ordinary, &write, async |s| s.insert(&table, &row(1, "before")).await),
    )?;
    let panic = catch_unwind(AssertUnwindSafe(|| {
        futures::executor::block_on(tx.statement::<(), RelationalError>(
            Mode::Ordinary,
            &write,
            async |s| {
                s.delete(&table, 1).await?;
                panic!("application failure");
            },
        ))
    }))
    .unwrap_err();
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"application failure"));
    futures::executor::block_on(
        tx.statement(Mode::Ordinary, &write, async |s| s.insert(&table, &row(2, "after")).await),
    )?;
    futures::executor::block_on(tx.commit())?;
    assert_eq!(fixture.keys(&table)?, [1, 2]);
    Ok(())
}

#[test]
fn dropping_an_unfinished_transaction_restores_ddl_and_rows_even_across_checkpoint()
-> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let table = fixture.create_table("items")?;
    futures::executor::block_on(fixture.db.transact(
        Mode::Ordinary,
        &locks(&table, LockMode::Exclusive),
        async |s| s.insert(&table, &row(1, "committed")).await,
    ))?;
    {
        let mut tx = futures::executor::block_on(fixture.db.begin(Mode::Ddl))?;
        futures::executor::block_on(tx.statement(Mode::Ddl, &[], async |s| {
            s.create_index("labels", "items", &["label"]).await?;
            s.insert(&table, &row(2, "uncommitted")).await?;
            s.create_table("scratch", schema()).await?;
            Ok::<_, RelationalError>(())
        }))?;
        futures::executor::block_on(fixture.db.checkpoint())?;
    }
    let fixture = fixture.reopen()?;
    assert_eq!(fixture.keys(&table)?, [1]);
    assert!(futures::executor::block_on(fixture.db.index_schemas_for_table(&table))?.is_empty());
    assert!(matches!(
        futures::executor::block_on(fixture.db.table_schema_by_name("scratch")),
        Err(RelationalError::InvalidArgument(InvalidArgumentError::TableNotFound { .. }))
    ));
    Ok(())
}

#[test]
fn exclusive_catalog_access_can_be_retried_after_other_transactions_leave() -> RelationalResult<()>
{
    let fixture = Fixture::new()?;
    let db = &fixture.db;
    let mut first = futures::executor::block_on(db.begin(Mode::Ordinary))?;
    let mut other = futures::executor::block_on(db.begin(Mode::Ordinary))?;
    assert!(matches!(
        futures::executor::block_on(db.begin(Mode::Ddl)),
        Err(RelationalError::Lock(LockError::DdlBusy { .. }))
    ));
    let create =
        async |s: &mut databas_relational::Statement<'_>| s.create_table("items", schema()).await;
    assert!(matches!(
        futures::executor::block_on(first.statement(Mode::Ddl, &[], create)),
        Err(RelationalError::Lock(LockError::DdlBusy { .. }))
    ));
    assert!(first.is_active());
    futures::executor::block_on(other.rollback())?;
    let table = futures::executor::block_on(first.statement(Mode::Ddl, &[], create))?;
    assert!(matches!(
        futures::executor::block_on(db.begin(Mode::Ordinary)),
        Err(RelationalError::Lock(LockError::DdlBusy { .. }))
    ));
    futures::executor::block_on(first.commit())?;
    assert_eq!(futures::executor::block_on(db.table_schema_by_name("items"))?, table);
    assert!(fixture.keys(&table)?.is_empty());
    Ok(())
}

#[test]
fn ordinary_work_requires_declared_access_and_checks_catalog_identity() -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let first = fixture.create_table("first")?;
    let second = fixture.create_table("second")?;
    let mut forged = first.clone();
    forged.name = second.name.clone();
    let db = &fixture.db;
    let failure = futures::executor::block_on(db.transact(
        Mode::Ordinary,
        &locks(&first, LockMode::Exclusive),
        async |s| s.insert(&forged, &row(1, "wrong table")).await,
    ));
    assert!(matches!(
        failure,
        Err(RelationalError::InvalidArgument(InvalidArgumentError::SchemaMismatch { .. }))
    ));
    assert!(matches!(
        futures::executor::block_on(db.transact(
            Mode::Ordinary,
            &locks(&first, LockMode::Shared),
            async |s| s.insert(&first, &row(1, "read only")).await
        )),
        Err(RelationalError::Lock(LockError::AccessNotDeclared { .. }))
    ));
    assert!(matches!(
        futures::executor::block_on(
            db.transact(Mode::Ordinary, &[], async |s| s.create_table("illegal", schema()).await)
        ),
        Err(RelationalError::InvalidArgument(InvalidArgumentError::DdlRequired))
    ));
    for table in [&first, &second] {
        assert!(fixture.keys(table)?.is_empty());
    }
    Ok(())
}

#[test]
fn competing_shared_lock_upgrades_abort_one_transaction_and_allow_the_other_to_finish()
-> RelationalResult<()> {
    use std::sync::{Barrier, mpsc};
    use std::time::Duration;

    let fixture = Fixture::new()?;
    let table = fixture.create_table("items")?;
    let ready = Barrier::new(2);
    let (send, receive) = mpsc::channel();
    let read = locks(&table, LockMode::Shared);
    let write = locks(&table, LockMode::Exclusive);
    let run = |id| -> RelationalResult<bool> {
        let prepared = (|| {
            let mut tx = futures::executor::block_on(fixture.db.begin(Mode::Ordinary))?;
            futures::executor::block_on(tx.statement(Mode::Ordinary, &read, async |s| {
                s.table_scan(&table, Default::default(), Forward).await?.next().await.transpose()
            }))?;
            Ok::<_, RelationalError>(tx)
        })();
        ready.wait(); // Leave the barrier even if preparation failed.
        let mut tx = prepared?;
        match futures::executor::block_on(tx.statement(Mode::Ordinary, &write, async |s| {
            s.insert(&table, &row(id, "winner")).await
        })) {
            Ok(()) => {
                futures::executor::block_on(tx.commit())?;
                Ok(true)
            }
            Err(RelationalError::Lock(LockError::Deadlock { txn_id })) => {
                assert_eq!(txn_id, tx.id());
                assert!(!tx.is_active());
                Ok(false)
            }
            Err(error) => Err(error),
        }
    };
    let winner = std::thread::scope(|scope| {
        for id in [1, 2] {
            let send = send.clone();
            let run = &run;
            scope.spawn(move || {
                let _ = send.send((id, run(id)));
            });
        }
        // Bound the wait even if deadlock detection regresses.
        let results: Vec<_> =
            (0..2).map(|_| receive.recv_timeout(Duration::from_secs(5))).collect();
        if results.iter().any(Result::is_err) {
            fixture.db.stop()?;
        }
        let mut winners = Vec::new();
        for result in results {
            let (id, won) = result.unwrap();
            if won? {
                winners.push(id);
            }
        }
        assert_eq!(winners.len(), 1);
        Ok::<_, RelationalError>(winners[0])
    })?;
    assert_eq!(fixture.keys(&table)?, [winner]);
    Ok(())
}

#[test]
fn a_writer_keeps_other_transactions_from_reading_until_full_rollback() -> RelationalResult<()> {
    verify_waiting_reader(false)
}

#[test]
fn stopping_the_database_cancels_waits_and_rejects_new_transactions() -> RelationalResult<()> {
    verify_waiting_reader(true)
}

fn verify_waiting_reader(stop: bool) -> RelationalResult<()> {
    use std::sync::mpsc;
    use std::time::Duration;

    let fixture = Fixture::new()?;
    let table: TableSchema = fixture.create_table("items")?;
    let db: &Database = &fixture.db;
    let mut writer = futures::executor::block_on(db.begin(Mode::Ordinary))?;
    futures::executor::block_on(writer.statement(
        Mode::Ordinary,
        &locks(&table, LockMode::Exclusive),
        async |s| s.insert(&table, &row(7, "uncommitted")).await,
    ))?;
    let (ready, start) = mpsc::channel();
    let (send, results) = mpsc::channel();
    std::thread::scope(|scope| {
        let table = &table;
        scope.spawn(move || {
            let result = (|| {
                let mut reader = futures::executor::block_on(db.begin(Mode::Ordinary))?;
                ready.send(()).unwrap();
                let result = futures::executor::block_on(reader.statement(
                    Mode::Ordinary,
                    &locks(table, LockMode::Shared),
                    async |s| {
                        s.table_scan(table, Default::default(), Forward)
                            .await?
                            .try_collect::<Vec<_>>()
                            .await
                    },
                ));
                futures::executor::block_on(reader.close())?;
                result
            })();
            let _ = send.send(result);
        });
        let started = start.recv_timeout(Duration::from_secs(5));
        let while_locked = results.recv_timeout(Duration::from_millis(60));
        if stop || started.is_err() {
            db.stop()?;
        } else if let Err(error) = futures::executor::block_on(writer.rollback()) {
            db.stop()?;
            return Err(error);
        }
        started.unwrap();
        assert!(matches!(while_locked, Err(mpsc::RecvTimeoutError::Timeout)), "{while_locked:?}");
        let result = results.recv_timeout(Duration::from_secs(5));
        if result.is_err() {
            db.stop()?;
        }
        let result = result.unwrap();
        if stop {
            assert!(matches!(result, Err(RelationalError::Lock(LockError::Canceled { .. }))));
            assert!(matches!(
                futures::executor::block_on(db.begin(Mode::Ordinary)),
                Err(RelationalError::Lock(LockError::Canceled { .. }))
            ));
            futures::executor::block_on(writer.rollback())?;
        } else {
            assert_eq!(result?, []);
        }
        Ok(())
    })
}

#[test]
fn cancelled_statement_cannot_commit_a_partial_callback() -> RelationalResult<()> {
    use futures::{channel::oneshot, executor::block_on};
    let fixture = Fixture::new()?;
    let table = fixture.create_table("items")?;
    block_on(async {
        let mut tx = fixture.db.begin(Mode::Ordinary).await?;
        let write = locks(&table, LockMode::Exclusive);
        let (inserted, mut ready) = oneshot::channel();
        {
            let mut statement =
                Box::pin(tx.statement::<(), RelationalError>(Mode::Ordinary, &write, async |s| {
                    s.insert(&table, &row(1, "partial")).await?;
                    inserted.send(()).unwrap();
                    std::future::pending().await
                }));
            futures::select! {
                result = futures::FutureExt::fuse(&mut statement) => panic!("statement completed: {result:?}"),
                signal = ready => signal.unwrap(),
            }
        }
        assert!(tx.commit().await.is_err());
        tx.rollback().await
    })?;
    assert!(fixture.keys(&table)?.is_empty());
    Ok(())
}
