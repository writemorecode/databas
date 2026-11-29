//! Transaction guarantees exercised through the same interface as the executor.
#![allow(clippy::panic_in_result_fn, clippy::unwrap_used)]

use databas_relational::{
    ConstraintError, Database, IndexValueRange, InvalidArgumentError, LockError, LockMode,
    RelationalError, RelationalResult, ScanDirection::Forward, StatementTransactionMode as Mode,
    TableSchema,
};

mod support;
use support::{Fixture, locks, row, schema};

#[test]
fn failed_statement_restores_rows_and_all_indexes_without_undoing_prior_work()
-> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let db = &fixture.db;
    let table = fixture.create_table("items")?;
    let (by_label, by_id) = db.transact(Mode::Ddl, &[], |s| {
        Ok::<_, RelationalError>((
            s.create_index("labels", "items", &["label"])?,
            s.create_index("ids", "items", &["id"])?,
        ))
    })?;
    let mut tx = db.begin(Mode::Ordinary)?;
    let write = locks(&table, LockMode::Exclusive);
    tx.statement(Mode::Ordinary, &write, |s| s.insert(&table, &row(1, "original")))?;
    let failed = tx.statement(Mode::Ordinary, &write, |s| {
        s.update(&table, 1, &row(1, "updated"))?;
        s.insert(&table, &row(2, "new"))?;
        s.delete(&table, 1)?;
        s.insert(&table, &row(2, "duplicate"))
    });
    assert!(matches!(failed, Err(RelationalError::Constraint(ConstraintError::DuplicateKey))));
    tx.commit()?;

    db.transact(Mode::Ordinary, &locks(&table, LockMode::Shared), |s| {
        for index in [&by_label, &by_id] {
            let rows = s
                .index_scan(&table, index, &IndexValueRange::default(), Forward)?
                .map(|r| r.map(|r| r.values))
                .collect::<RelationalResult<Vec<_>>>()?;
            assert_eq!(rows, [row(1, "original")]);
        }
        let rows = s
            .table_scan(&table, Default::default(), Forward)?
            .map(|r| r.map(|r| r.values))
            .collect::<RelationalResult<Vec<_>>>()?;
        assert_eq!(rows, [row(1, "original")]);
        Ok(())
    })
}

#[test]
#[cfg(panic = "unwind")]
#[allow(clippy::panic)]
fn an_unwinding_statement_leaves_the_transaction_usable() -> RelationalResult<()> {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    let fixture = Fixture::new()?;
    let table = fixture.create_table("items")?;
    let mut tx = fixture.db.begin(Mode::Ordinary)?;
    let write = locks(&table, LockMode::Exclusive);
    tx.statement(Mode::Ordinary, &write, |s| s.insert(&table, &row(1, "before")))?;
    let panic = catch_unwind(AssertUnwindSafe(|| {
        tx.statement::<(), RelationalError>(Mode::Ordinary, &write, |s| {
            s.delete(&table, 1)?;
            panic!("application failure");
        })
    }))
    .unwrap_err();
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"application failure"));
    tx.statement(Mode::Ordinary, &write, |s| s.insert(&table, &row(2, "after")))?;
    tx.commit()?;
    assert_eq!(fixture.keys(&table)?, [1, 2]);
    Ok(())
}

#[test]
fn dropping_an_unfinished_transaction_restores_ddl_and_rows_even_across_checkpoint()
-> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let table = fixture.create_table("items")?;
    fixture.db.transact(Mode::Ordinary, &locks(&table, LockMode::Exclusive), |s| {
        s.insert(&table, &row(1, "committed"))
    })?;
    {
        let mut tx = fixture.db.begin(Mode::Ddl)?;
        tx.statement(Mode::Ddl, &[], |s| {
            s.create_index("labels", "items", &["label"])?;
            s.insert(&table, &row(2, "uncommitted"))?;
            s.create_table("scratch", schema())?;
            Ok::<_, RelationalError>(())
        })?;
        fixture.db.checkpoint()?;
    }
    let fixture = fixture.reopen()?;
    assert_eq!(fixture.keys(&table)?, [1]);
    assert!(fixture.db.index_schemas_for_table(&table)?.is_empty());
    assert!(matches!(
        fixture.db.table_schema_by_name("scratch"),
        Err(RelationalError::InvalidArgument(InvalidArgumentError::TableNotFound { .. }))
    ));
    Ok(())
}

#[test]
fn exclusive_catalog_access_can_be_retried_after_other_transactions_leave() -> RelationalResult<()>
{
    let fixture = Fixture::new()?;
    let db = &fixture.db;
    let mut first = db.begin(Mode::Ordinary)?;
    let mut other = db.begin(Mode::Ordinary)?;
    assert!(matches!(db.begin(Mode::Ddl), Err(RelationalError::Lock(LockError::DdlBusy { .. }))));
    let create = |s: &mut databas_relational::Statement<'_>| s.create_table("items", schema());
    assert!(matches!(
        first.statement(Mode::Ddl, &[], create),
        Err(RelationalError::Lock(LockError::DdlBusy { .. }))
    ));
    assert!(first.is_active());
    other.rollback()?;
    let table = first.statement(Mode::Ddl, &[], create)?;
    assert!(matches!(
        db.begin(Mode::Ordinary),
        Err(RelationalError::Lock(LockError::DdlBusy { .. }))
    ));
    first.commit()?;
    assert_eq!(db.table_schema_by_name("items")?, table);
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
    let failure = db.transact(Mode::Ordinary, &locks(&first, LockMode::Exclusive), |s| {
        s.insert(&forged, &row(1, "wrong table"))
    });
    assert!(matches!(
        failure,
        Err(RelationalError::InvalidArgument(InvalidArgumentError::SchemaMismatch { .. }))
    ));
    assert!(matches!(
        db.transact(Mode::Ordinary, &locks(&first, LockMode::Shared), |s| s
            .insert(&first, &row(1, "read only"))),
        Err(RelationalError::Lock(LockError::AccessNotDeclared { .. }))
    ));
    assert!(matches!(
        db.transact(Mode::Ordinary, &[], |s| s.create_table("illegal", schema())),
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
            let mut tx = fixture.db.begin(Mode::Ordinary)?;
            tx.statement(Mode::Ordinary, &read, |s| {
                s.table_scan(&table, Default::default(), Forward)?.next().transpose()
            })?;
            Ok::<_, RelationalError>(tx)
        })();
        ready.wait(); // Leave the barrier even if preparation failed.
        let mut tx = prepared?;
        match tx.statement(Mode::Ordinary, &write, |s| s.insert(&table, &row(id, "winner"))) {
            Ok(()) => {
                tx.commit()?;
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
    let mut writer = db.begin(Mode::Ordinary)?;
    writer.statement(Mode::Ordinary, &locks(&table, LockMode::Exclusive), |s| {
        s.insert(&table, &row(7, "uncommitted"))
    })?;
    let (ready, start) = mpsc::channel();
    let (send, results) = mpsc::channel();
    std::thread::scope(|scope| {
        let table = &table;
        scope.spawn(move || {
            let result = (|| {
                let mut reader = db.begin(Mode::Ordinary)?;
                ready.send(()).unwrap();
                let result =
                    reader.statement(Mode::Ordinary, &locks(table, LockMode::Shared), |s| {
                        s.table_scan(table, Default::default(), Forward)?
                            .collect::<RelationalResult<Vec<_>>>()
                    });
                reader.close()?;
                result
            })();
            let _ = send.send(result);
        });
        let started = start.recv_timeout(Duration::from_secs(5));
        let while_locked = results.recv_timeout(Duration::from_millis(60));
        if stop || started.is_err() {
            db.stop()?;
        } else if let Err(error) = writer.rollback() {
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
                db.begin(Mode::Ordinary),
                Err(RelationalError::Lock(LockError::Canceled { .. }))
            ));
            writer.rollback()?;
        } else {
            assert_eq!(result?, []);
        }
        Ok(())
    })
}
