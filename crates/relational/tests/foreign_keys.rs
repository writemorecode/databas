#![allow(clippy::panic_in_result_fn, clippy::unwrap_used)]

use std::sync::mpsc;
use std::time::Duration;

use databas_relational::{
    ConstraintError, DataType, ForeignKeyDefinition, LockMode, RelationalError, RelationalResult,
    StatementTransactionMode as Mode, TableSchema, TupleSchema, Value,
};

mod support;
use support::{Fixture, column, locks, row};

fn create_pair(fixture: &Fixture) -> RelationalResult<(TableSchema, TableSchema)> {
    fixture.db.transact(Mode::Ddl, &[], |s| {
        let parent = s.create_table("parent", support::schema())?;
        let child = s.create_table_with_foreign_keys(
            "child",
            TupleSchema {
                columns: vec![
                    column("id", DataType::Integer, false, true),
                    column("pid", DataType::Integer, true, false),
                ],
            },
            &[ForeignKeyDefinition {
                columns: vec!["pid".into()],
                parent_table: "parent".into(),
                parent_columns: vec!["id".into()],
            }],
        )?;
        Ok((parent, child))
    })
}

fn child_row() -> [Value; 2] {
    [Value::Integer(1), Value::Integer(7)]
}

#[test]
fn foreign_keys_enforce_references_after_reopen() -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let (parent, child) = create_pair(&fixture)?;
    let fixture = fixture.reopen()?;
    let db = &fixture.db;
    let child_write = locks(&child, LockMode::Exclusive);
    let parent_write = locks(&parent, LockMode::Exclusive);

    let error = db.transact(Mode::Ordinary, &child_write, |s| s.insert(&child, &child_row()));
    assert!(matches!(
        error,
        Err(RelationalError::Constraint(ConstraintError::ForeignKeyMissingParent { .. }))
    ));
    db.transact(Mode::Ordinary, &parent_write, |s| s.insert(&parent, &row(7, "parent")))?;
    db.transact(Mode::Ordinary, &child_write, |s| s.insert(&child, &child_row()))?;
    let error = db.transact(Mode::Ordinary, &parent_write, |s| s.delete(&parent, 7));
    assert!(matches!(
        error,
        Err(RelationalError::Constraint(ConstraintError::ForeignKeyReferenced { .. }))
    ));
    Ok(())
}

#[test]
fn a_direct_child_insert_waits_for_the_parent_transaction_to_commit() -> RelationalResult<()> {
    verify_foreign_key_locks(true)
}

#[test]
fn a_direct_parent_delete_waits_for_the_child_transaction_to_commit() -> RelationalResult<()> {
    verify_foreign_key_locks(false)
}

fn verify_foreign_key_locks(parent_writer_first: bool) -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let (parent, child) = create_pair(&fixture)?;
    let db = &fixture.db;
    let parent_write = locks(&parent, LockMode::Exclusive);
    let child_write = locks(&child, LockMode::Exclusive);
    db.transact(Mode::Ordinary, &parent_write, |s| s.insert(&parent, &row(7, "parent")))?;
    let mut first = db.begin(Mode::Ordinary)?;
    if parent_writer_first {
        first.statement(Mode::Ordinary, &parent_write, |s| s.delete(&parent, 7))?;
    } else {
        first.statement(Mode::Ordinary, &child_write, |s| s.insert(&child, &child_row()))?;
    }

    let (ready, start) = mpsc::channel();
    let (entered, callback) = mpsc::channel();
    let (send, results) = mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let run = || -> RelationalResult<()> {
                let mut tx = db.begin(Mode::Ordinary)?;
                ready.send(()).unwrap();
                let request = if parent_writer_first { &child_write } else { &parent_write };
                tx.statement(Mode::Ordinary, request, |s| {
                    entered.send(()).unwrap();
                    if parent_writer_first {
                        s.insert(&child, &child_row())
                    } else {
                        s.delete(&parent, 7)
                    }
                })?;
                tx.commit()
            };
            let _ = send.send(run());
        });
        let started = start.recv_timeout(Duration::from_secs(5));
        let while_locked = callback.recv_timeout(Duration::from_millis(60));
        if started.is_err() {
            db.stop()?;
        }
        if let Err(error) = first.commit() {
            db.stop()?;
            return Err(error);
        }
        let result = results.recv_timeout(Duration::from_secs(5));
        if result.is_err() {
            db.stop()?;
        }
        started.unwrap();
        assert_eq!(while_locked, Err(mpsc::RecvTimeoutError::Timeout));
        callback.recv_timeout(Duration::from_secs(5)).unwrap();
        let expected = if parent_writer_first {
            ConstraintError::ForeignKeyMissingParent {
                child: "child".into(),
                parent: "parent".into(),
            }
        } else {
            ConstraintError::ForeignKeyReferenced { child: "child".into(), parent: "parent".into() }
        };
        assert!(
            matches!(result.unwrap(), Err(RelationalError::Constraint(error)) if error == expected)
        );
        Ok(())
    })
}
