#![allow(clippy::unwrap_used)]

use std::sync::{Barrier, mpsc};
use std::time::Duration;

use databas::error::DatabaseError;
use databas::query::QueryOutput;
use databas::relational::{Database, LockError, RelationalError};
use databas::session::{Session, SessionOutput};

const TIMEOUT: Duration = Duration::from_secs(5);

fn setup(db: &Database) {
    Session::new(db)
        .execute_sql(
            "CREATE TABLE parent (id INT PRIMARY KEY, code INT, label TEXT);
             CREATE UNIQUE INDEX parent_code ON parent (code);
             CREATE TABLE other_parent (id INT PRIMARY KEY);
             CREATE TABLE child (id INT PRIMARY KEY, code INT NULLABLE, label TEXT, other_id INT NULLABLE,
                 FOREIGN KEY (code) REFERENCES parent (code),
                 FOREIGN KEY (other_id) REFERENCES other_parent (id));
             CREATE TABLE pk_child (id INT PRIMARY KEY, pid INT,
                 FOREIGN KEY (pid) REFERENCES parent (id));
             INSERT INTO parent (id, code, label) VALUES (1, 10, 'first'), (2, 20, 'second');
             INSERT INTO child (id, label) VALUES (1, 'child');",
        )
        .unwrap();
}

#[test]
fn sql_mutations_finish_while_unaffected_fk_tables_are_write_locked() {
    let dir = tempfile::tempdir().unwrap();
    let db = &Database::create(dir.path().join("db")).unwrap();
    setup(db);
    for (hold, mutate) in [
        (
            "DELETE FROM child WHERE id == 99;",
            "INSERT INTO parent (id, code, label) VALUES (3, 30, 'new');",
        ),
        ("DELETE FROM child WHERE id == 99;", "UPDATE parent SET label = 'renamed' WHERE id == 1;"),
        ("DELETE FROM pk_child WHERE id == 99;", "UPDATE parent SET code = 21 WHERE id == 2;"),
        (
            "UPDATE parent SET label = 'held' WHERE id == 1;",
            "UPDATE child SET label = 'renamed' WHERE id == 1;",
        ),
        ("INSERT INTO other_parent (id) VALUES (9);", "UPDATE child SET code = 10 WHERE id == 1;"),
        ("UPDATE parent SET code = 22 WHERE id == 2;", "UPDATE child SET code = 10 WHERE id == 1;"),
        ("UPDATE parent SET label = 'held' WHERE id == 1;", "DELETE FROM child WHERE id == 1;"),
    ] {
        let mut holder = Session::new(db);
        holder.execute_sql("BEGIN;").unwrap();
        holder.execute_sql(hold).unwrap();
        let (send, receive) = mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(move || {
                let result = Session::new(db).execute_sql(mutate);
                let _ = send.send(result);
            });
            // Require completion before releasing the blocker; the timeout is
            // only a watchdog for the false-contention regression.
            let result = receive.recv_timeout(TIMEOUT);
            holder.close().unwrap();
            assert!(
                matches!(result, Ok(Ok(SessionOutput::Statement(QueryOutput::RowsAffected(1))))),
                "{mutate} while holding {hold}: {result:?}"
            );
        });
    }
}

#[test]
fn fk_column_updates_request_both_sides_of_the_relationship() {
    let dir = tempfile::tempdir().unwrap();
    let db = &Database::create(dir.path().join("db")).unwrap();
    setup(db);
    let ready = &Barrier::new(2);
    let (send, receive) = mpsc::channel();
    std::thread::scope(|scope| {
        for (hold, update) in [
            (
                "UPDATE child SET code = 10 WHERE id == 1;",
                "UPDATE child SET code = 20 WHERE id == 1;",
            ),
            (
                "UPDATE parent SET code = 21 WHERE id == 2;",
                "UPDATE parent SET code = 11 WHERE id == 1;",
            ),
        ] {
            let send = send.clone();
            scope.spawn(move || {
                let mut session = Session::new(db);
                let prepared =
                    session.execute_sql("BEGIN;").and_then(|_| session.execute_sql(hold));
                // Child holds S(10) and needs S(20); parent holds X(20)
                // and needs X(10). Either victim restores the other's key.
                ready.wait();
                let result = prepared
                    .and_then(|_| session.execute_sql(update))
                    .and_then(|_| session.execute_sql("COMMIT;"));
                session.close().unwrap();
                let _ = send.send(result);
            });
        }
        let results = [receive.recv_timeout(TIMEOUT), receive.recv_timeout(TIMEOUT)];
        if results.iter().any(Result::is_err) {
            db.stop().unwrap();
        }
        assert_eq!(
            results.iter().filter(|result| matches!(result, Ok(Ok(_)))).count(),
            1,
            "{results:?}"
        );
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(
                    result,
                    Ok(Err(DatabaseError::Storage(RelationalError::Lock(
                        LockError::Deadlock { .. }
                    ))))
                ))
                .count(),
            1,
            "{results:?}"
        );
    });
}
