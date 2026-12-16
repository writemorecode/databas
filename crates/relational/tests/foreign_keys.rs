#![allow(clippy::panic_in_result_fn, clippy::unwrap_used)]

use std::sync::mpsc;
use std::time::Duration;

use databas_relational::{
    ConstraintError, DataType, Database, ForeignKeyDefinition, LockError, LockMode, MutationAccess,
    RelationalError, RelationalResult, ScanDirection::Forward, Statement,
    StatementTransactionMode as Mode, TableSchema, TupleSchema, Value,
};

mod support;
use support::{Fixture, column, locks, row};

#[derive(Clone, Copy)]
enum ParentKey {
    Primary,
    UniqueIndex,
}

fn create_pair(db: &Database, key: ParentKey) -> RelationalResult<(TableSchema, TableSchema)> {
    db.transact(Mode::Ddl, &[], |s| {
        let parent_row = TupleSchema {
            columns: vec![
                column("id", DataType::Integer, false, false),
                column("region", DataType::Text, false, false),
            ],
        };
        let parent = match key {
            ParentKey::Primary => {
                s.create_table_with_primary_key("parent", parent_row, &["region", "id"])?
            }
            ParentKey::UniqueIndex => {
                let parent = s.create_table("parent", parent_row)?;
                s.create_unique_index("parent_key", "parent", &["region", "id"])?;
                parent
            }
        };
        let child = s.create_table_with_foreign_keys(
            "child",
            TupleSchema {
                columns: vec![
                    column("pid", DataType::Integer, true, false),
                    column("pregion", DataType::Text, true, false),
                ],
            },
            &[ForeignKeyDefinition {
                columns: vec!["pregion".into(), "pid".into()],
                parent_table: "parent".into(),
                parent_columns: vec!["region".into(), "id".into()],
            }],
        )?;
        if matches!(key, ParentKey::UniqueIndex) {
            s.create_index("child_key", "child", &["pid", "pregion"])?;
        }
        Ok((parent, child))
    })
}

fn remove_parent_key(
    s: &Statement<'_>,
    parent: &TableSchema,
    key: ParentKey,
) -> RelationalResult<()> {
    let target = s.table_scan(parent, Default::default(), Forward)?.next().transpose()?.unwrap();
    match key {
        ParentKey::Primary => s.delete_row(parent, &target.locator),
        ParentKey::UniqueIndex => s.update_row(parent, &target.locator, &row(7, "west")),
    }
}

#[test]
fn composite_foreign_keys_enforce_references_after_reopen() -> RelationalResult<()> {
    verify_foreign_keys_after_reopen(ParentKey::Primary)
}

#[test]
fn composite_unique_foreign_keys_enforce_references_after_reopen() -> RelationalResult<()> {
    verify_foreign_keys_after_reopen(ParentKey::UniqueIndex)
}

fn verify_foreign_keys_after_reopen(key: ParentKey) -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let (parent, child) = create_pair(&fixture.db, key)?;
    let child_write = locks(&child, LockMode::Exclusive);
    let parent_write = locks(&parent, LockMode::Exclusive);
    fixture.db.transact(Mode::Ordinary, &parent_write, |s| s.insert(&parent, &row(7, "east")))?;
    fixture.db.transact(Mode::Ordinary, &child_write, |s| s.insert(&child, &row(7, "east")))?;
    let fixture = fixture.reopen()?;
    let db = &fixture.db;

    let error = db.transact(Mode::Ordinary, &child_write, |s| s.insert(&child, &row(7, "west")));
    assert!(matches!(
        error,
        Err(RelationalError::Constraint(ConstraintError::ForeignKeyMissingParent { .. }))
    ));
    db.transact(Mode::Ordinary, &child_write, |s| s.insert(&child, &row(7, "east")))?;
    let error = db.transact(Mode::Ordinary, &parent_write, |s| remove_parent_key(s, &parent, key));
    assert!(matches!(
        error,
        Err(RelationalError::Constraint(ConstraintError::ForeignKeyReferenced { .. }))
    ));
    Ok(())
}

#[test]
fn implicit_foreign_key_locks_do_not_grant_direct_access() -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let (parent, child) = create_pair(&fixture.db, ParentKey::Primary)?;
    let result = fixture.db.transact(Mode::Ordinary, &locks(&child, LockMode::Exclusive), |s| {
        s.table_scan(&parent, Default::default(), Forward)?.next().transpose()
    });
    assert!(matches!(
        result,
        Err(RelationalError::Lock(LockError::AccessNotDeclared { table_id, requested: LockMode::Shared }))
            if table_id == parent.table_id.into()
    ));
    Ok(())
}

#[test]
fn limited_update_cannot_write_undeclared_columns_or_use_another_mutation() -> RelationalResult<()>
{
    let fixture = Fixture::new()?;
    let db = &fixture.db;
    let (parent, child) = create_pair(db, ParentKey::UniqueIndex)?;
    let values = row(7, "east");
    db.transact(Mode::Ordinary, &locks(&parent, LockMode::Exclusive), |s| {
        s.insert(&parent, &values)
    })?;
    db.transact(Mode::Ordinary, &locks(&child, LockMode::Exclusive), |s| {
        s.insert(&child, &values)
    })?;

    let mut tx = db.begin(Mode::Ordinary)?;
    tx.mutation_statement(child.table_id, MutationAccess::Update(vec![1]), |s| {
        let target =
            s.table_scan(&child, Default::default(), Forward)?.next().transpose()?.unwrap();
        let locator = &target.locator;
        let denied = [
            s.insert(&child, &values),
            s.delete_row(&child, locator),
            s.update_row(&child, locator, &values),
            s.update_row_columns(&child, locator, &[(0, Value::Integer(99))]),
        ];
        for result in denied {
            assert!(matches!(
                result,
                Err(RelationalError::Lock(LockError::AccessNotDeclared { .. }))
            ));
        }
        s.update_row_columns(&child, locator, &[(1, Value::Null)])?;
        let actual =
            s.table_scan(&child, Default::default(), Forward)?.next().transpose()?.unwrap();
        assert_eq!(actual.values, [Value::Integer(7), Value::Null]);
        Ok::<_, RelationalError>(())
    })?;
    tx.commit()
}

#[test]
fn a_rolled_back_child_delete_cannot_hide_a_reference() -> RelationalResult<()> {
    for key in [ParentKey::Primary, ParentKey::UniqueIndex] {
        let fixture = Fixture::new()?;
        let db = &fixture.db;
        let (parent, child) = create_pair(db, key)?;
        let parent_write = locks(&parent, LockMode::Exclusive);
        let child_write = locks(&child, LockMode::Exclusive);
        db.transact(Mode::Ordinary, &parent_write, |s| s.insert(&parent, &row(7, "east")))?;
        db.transact(Mode::Ordinary, &child_write, |s| s.insert(&child, &row(7, "east")))?;
        let mut writer = db.begin(Mode::Ordinary)?;
        writer.statement(Mode::Ordinary, &child_write, |s| {
            let single =
                s.table_scan(&child, Default::default(), Forward)?.next().transpose()?.unwrap();
            s.delete_row(&child, &single.locator)
        })?;
        std::thread::scope(|scope| {
            let (send, receive) = mpsc::channel();
            scope.spawn(move || {
                let result = db.transact(Mode::Ordinary, &parent_write, |s| {
                    remove_parent_key(s, &parent, key)
                });
                let _ = send.send(result);
            });
            let waiting = receive.recv_timeout(Duration::from_millis(60));
            writer.rollback()?;
            assert!(matches!(waiting, Err(mpsc::RecvTimeoutError::Timeout)));
            assert!(matches!(
                receive.recv_timeout(Duration::from_secs(5)).unwrap(),
                Err(RelationalError::Constraint(ConstraintError::ForeignKeyReferenced { .. }))
            ));
            Ok::<_, RelationalError>(())
        })?;
    }
    Ok(())
}

#[test]
fn a_direct_child_insert_waits_for_the_parent_transaction_to_commit() -> RelationalResult<()> {
    verify_foreign_key_locks(ParentKey::Primary, true, true)
}

#[test]
fn a_direct_parent_delete_waits_for_the_child_transaction_to_commit() -> RelationalResult<()> {
    verify_foreign_key_locks(ParentKey::Primary, false, true)
}

#[test]
fn a_direct_parent_delete_can_proceed_after_the_child_rolls_back() -> RelationalResult<()> {
    verify_foreign_key_locks(ParentKey::Primary, false, false)
}

#[test]
fn child_insert_waits_for_a_unique_parent_key_update() -> RelationalResult<()> {
    verify_foreign_key_locks(ParentKey::UniqueIndex, true, true)
}

#[test]
fn unique_parent_key_update_waits_for_a_child_insert_and_rechecks_after_commit()
-> RelationalResult<()> {
    verify_foreign_key_locks(ParentKey::UniqueIndex, false, true)
}

#[test]
fn unique_parent_key_update_can_proceed_after_the_child_insert_rolls_back() -> RelationalResult<()>
{
    verify_foreign_key_locks(ParentKey::UniqueIndex, false, false)
}

fn verify_foreign_key_locks(
    parent_key: ParentKey,
    parent_writer_first: bool,
    commit: bool,
) -> RelationalResult<()> {
    let fixture = Fixture::new()?;
    let (parent, child) = create_pair(&fixture.db, parent_key)?;
    let db = &fixture.db;
    let parent_write = locks(&parent, LockMode::Exclusive);
    let child_write = locks(&child, LockMode::Exclusive);
    let key = row(7, "east");
    db.transact(Mode::Ordinary, &parent_write, |s| s.insert(&parent, &key))?;
    let mut first = db.begin(Mode::Ordinary)?;
    if parent_writer_first {
        first.statement(Mode::Ordinary, &parent_write, |s| {
            remove_parent_key(s, &parent, parent_key)
        })?;
    } else {
        first.statement(Mode::Ordinary, &child_write, |s| s.insert(&child, &key))?;
    }

    let (ready, start) = mpsc::channel();
    let (entered, callback) = mpsc::channel();
    let (send, results) = mpsc::channel();
    std::thread::scope(|scope| {
        // The implicit lock on the other table is shared: a concurrent
        // reader must finish while the first write transaction is still open.
        let read_table = if parent_writer_first { &child } else { &parent };
        let (reader_done, reader_result) = mpsc::channel();
        scope.spawn(move || {
            let result = db.transact(Mode::Ordinary, &locks(read_table, LockMode::Shared), |s| {
                s.table_scan(read_table, Default::default(), Forward)?.next().transpose()
            });
            let _ = reader_done.send(result);
        });
        let read = reader_result.recv_timeout(Duration::from_secs(5));
        if read.is_err() {
            db.stop()?;
        }
        read.unwrap()?;

        scope.spawn(|| {
            let run = || -> RelationalResult<()> {
                let mut tx = db.begin(Mode::Ordinary)?;
                ready.send(()).unwrap();
                let request = if parent_writer_first { &child_write } else { &parent_write };
                tx.statement(Mode::Ordinary, request, |s| {
                    let result = if parent_writer_first {
                        s.insert(&child, &key)
                    } else {
                        remove_parent_key(s, &parent, parent_key)
                    };
                    // Locks can block inside the mutation rather than at admission.
                    entered.send(()).unwrap();
                    result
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
        let finish = if commit { first.commit() } else { first.rollback() };
        if let Err(error) = finish {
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
        let result = result.unwrap();
        if !commit {
            return result;
        }
        let expected = if parent_writer_first {
            ConstraintError::ForeignKeyMissingParent {
                child: "child".into(),
                parent: "parent".into(),
            }
        } else {
            ConstraintError::ForeignKeyReferenced { child: "child".into(), parent: "parent".into() }
        };
        assert!(matches!(result, Err(RelationalError::Constraint(error)) if error == expected));
        Ok(())
    })
}
