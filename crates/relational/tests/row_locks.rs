#![allow(clippy::panic_in_result_fn, clippy::unwrap_used)]

mod support;

use std::sync::{Barrier, mpsc};
use std::thread;
use std::time::Duration;

use databas_relational::{
    LockError,
    LockMode::{Exclusive, Shared},
    RelationalError, RelationalResult,
    ScanDirection::Forward,
    StatementTransactionMode as Mode,
    TableKeyBound::Inclusive,
    TableKeyRange,
};
use support::{Fixture, locks, row};

const TIMEOUT: Duration = Duration::from_secs(5);

#[test]
fn uncommitted_row_does_not_exclude_a_different_key_on_the_same_leaf() -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let table = fixture.create_table("items")?;
    let db = &fixture.db;
    let write = locks(&table, Exclusive);
    let mut first = db.begin(Mode::Ordinary)?;
    first.statement(Mode::Ordinary, &write, |s| s.insert(&table, &row(1, "abort")))?;
    thread::scope(|scope| {
        let (send, receive) = mpsc::channel();
        let table = &table;
        scope.spawn(move || {
            let result = db.transact(Mode::Ordinary, &write, |s| {
                s.insert(table, &row(2, "keep"))?;
                let point = TableKeyRange { lower: Some(Inclusive(2)), upper: Some(Inclusive(2)) };
                let found = s.table_scan(table, point, Forward)?.next().transpose()?;
                assert_eq!(found.unwrap().values, row(2, "keep"));
                Ok::<_, RelationalError>(())
            });
            let _ = send.send(result);
        });
        let finished = receive.recv_timeout(TIMEOUT);
        first.rollback()?;
        finished.unwrap()
    })?;
    assert_eq!(fixture.keys(&table)?, [2]);
    Ok(())
}

#[test]
fn swallowed_mid_statement_deadlock_rolls_back_even_prior_work() -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let table = fixture.create_table("items")?;
    let db = &fixture.db;
    let write = locks(&table, Exclusive);
    let ready = Barrier::new(2);
    let run = |id| -> RelationalResult<()> {
        let prepared = (|| {
            let mut tx = db.begin(Mode::Ordinary)?;
            tx.statement(Mode::Ordinary, &write, |s| s.insert(&table, &row(id, "first")))?;
            Ok::<_, RelationalError>(tx)
        })();
        ready.wait(); // Reach the barrier even if preparation failed or was canceled.
        let mut tx = prepared?;
        let result = tx.statement::<_, RelationalError>(Mode::Ordinary, &write, |s| {
            s.insert(&table, &row(id + 10, "second"))?;
            let point =
                TableKeyRange { lower: Some(Inclusive(3 - id)), upper: Some(Inclusive(3 - id)) };
            if let Ok(mut scan) = s.table_scan(&table, point, Forward) {
                assert!(scan.next().is_none());
            }
            Ok(())
        });
        if result.is_err() {
            assert!(!tx.is_active());
        }
        result?;
        tx.commit()
    };
    thread::scope(|scope| {
        let (send, receive) = mpsc::channel();
        for id in [1, 2] {
            let send = send.clone();
            let run = &run;
            scope.spawn(move || {
                let _ = send.send(run(id));
            });
        }
        let mut victims = 0;
        for _ in 0..2 {
            let result = receive.recv_timeout(TIMEOUT);
            if result.is_err() {
                db.stop()?;
            }
            match result.unwrap() {
                Err(RelationalError::Lock(LockError::Deadlock { .. })) => victims += 1,
                other => other?,
            }
        }
        assert_eq!(victims, 1);
        Ok::<_, RelationalError>(())
    })?;
    let keys = fixture.keys(&table)?;
    assert!(matches!(keys.as_slice(), [1, 11] | [2, 12]));
    Ok(())
}

#[test]
fn hidden_id_refill_survives_concurrent_rollback_and_reopen() -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let db = &fixture.db;
    let table = db.transact(Mode::Ddl, &[], |s| {
        let mut schema = support::schema();
        schema.columns[0].primary_key = false;
        s.create_table("items", schema)
    })?;
    let write = locks(&table, Exclusive);
    let mut writer = db.begin(Mode::Ordinary)?;
    writer.statement(Mode::Ordinary, &write, |s| s.insert(&table, &row(0, "abort")))?;
    thread::scope(|scope| {
        let (send, receive) = mpsc::channel();
        let table = &table;
        scope.spawn(move || {
            let result = db.transact(Mode::Ordinary, &write, |s| {
                for id in 1..=260 {
                    s.insert(table, &row(id, "keep"))?;
                }
                Ok::<_, RelationalError>(())
            });
            let _ = send.send(result);
        });
        let result = receive.recv_timeout(TIMEOUT);
        writer.rollback()?;
        result.unwrap()
    })?;
    drop(writer);
    let fixture = fixture.reopen()?;
    fixture.db.transact(Mode::Ordinary, &write, |s| s.insert(&table, &row(261, "new")))?;
    assert_eq!(fixture.keys(&table)?, (1..=261).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn unique_key_waits_for_rollback_but_other_values_can_commit() -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let table = fixture.create_table("items")?;
    let db = &fixture.db;
    db.transact(Mode::Ddl, &[], |s| s.create_unique_index("labels", "items", &["label"]))?;
    let write = locks(&table, Exclusive);
    let mut writer = db.begin(Mode::Ordinary)?;
    writer.statement(Mode::Ordinary, &write, |s| s.insert(&table, &row(1, "same")))?;
    thread::scope(|scope| {
        let (send, receive) = mpsc::channel();
        let table = &table;
        scope.spawn(move || {
            for (id, value) in [(2, "other"), (3, "same")] {
                let result =
                    db.transact(Mode::Ordinary, &write, |s| s.insert(table, &row(id, value)));
                let _ = send.send(result);
            }
        });
        let first = receive.recv_timeout(TIMEOUT);
        let waiting = receive.recv_timeout(Duration::from_millis(60));
        writer.rollback()?;
        first.unwrap()?;
        assert!(matches!(waiting, Err(mpsc::RecvTimeoutError::Timeout)));
        receive.recv_timeout(TIMEOUT).unwrap()
    })?;
    assert_eq!(fixture.keys(&table)?, [2, 3]);
    Ok(())
}

#[test]
fn empty_reverse_ranges_block_phantoms_but_not_adjacent_inserts() -> RelationalResult<()> {
    use databas_relational::{
        IndexValueBound, IndexValueRange, ScanDirection::Reverse, TableKeyBound,
    };
    for secondary in [false, true] {
        let fixture = Fixture::new()?;
        let table = fixture.create_table("items")?;
        let db = &fixture.db;
        let index =
            db.transact(Mode::Ddl, &[], |s| s.create_index("labels", "items", &["label"]))?;
        let mut reader = db.begin(Mode::Ordinary)?;
        let empty = reader.statement(Mode::Ordinary, &locks(&table, Shared), |s| {
            if secondary {
                let range = IndexValueRange {
                    lower: Some(IndexValueBound::Inclusive(support::text("m"))),
                    upper: Some(IndexValueBound::Exclusive(support::text("z"))),
                };
                s.index_scan(&table, &index, &range, Reverse)?.next().transpose()
            } else {
                let range = TableKeyRange {
                    lower: Some(Inclusive(1)),
                    upper: Some(TableKeyBound::Exclusive(5)),
                };
                s.table_scan(&table, range, Reverse)?.next().transpose()
            }
        })?;
        assert!(empty.is_none());
        thread::scope(|scope| {
            let (send, receive) = mpsc::channel();
            let table = &table;
            scope.spawn(move || {
                for (id, label) in [(5, "z"), (1, "m")] {
                    let result = db.transact(Mode::Ordinary, &locks(table, Exclusive), |s| {
                        s.insert(table, &row(id, label))
                    });
                    let _ = send.send(result);
                }
            });
            let outside = receive.recv_timeout(TIMEOUT);
            let inside = receive.recv_timeout(Duration::from_millis(60));
            reader.commit()?;
            outside.unwrap()?;
            assert!(matches!(inside, Err(mpsc::RecvTimeoutError::Timeout)));
            receive.recv_timeout(TIMEOUT).unwrap()
        })?;
        assert_eq!(fixture.keys(&table)?, [1, 5]);
    }
    Ok(())
}

#[test]
fn a_missing_point_blocks_its_insert_until_commit() -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let table = fixture.create_table("items")?;
    let db = &fixture.db;
    let mut reader = db.begin(Mode::Ordinary)?;
    let point = TableKeyRange { lower: Some(Inclusive(7)), upper: Some(Inclusive(7)) };
    let empty = reader.statement(Mode::Ordinary, &locks(&table, Shared), |s| {
        s.table_scan(&table, point, Forward)?.next().transpose()
    })?;
    assert!(empty.is_none());
    thread::scope(|scope| {
        let (send, receive) = mpsc::channel();
        let table = &table;
        scope.spawn(move || {
            let result = db.transact(Mode::Ordinary, &locks(table, Exclusive), |s| {
                s.insert(table, &row(7, "new"))
            });
            let _ = send.send(result);
        });
        let waiting = receive.recv_timeout(Duration::from_millis(60));
        reader.commit()?;
        assert!(matches!(waiting, Err(mpsc::RecvTimeoutError::Timeout)));
        receive.recv_timeout(TIMEOUT).unwrap()
    })
}
