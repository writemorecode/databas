//! Client scripts and the external record of what was actually submitted.
//! No database handle, cursor or session is retained across a power cut.
use std::cell::Cell;

use databas::{
    error::DatabaseError,
    query::{ExecutorError, QueryOutput},
    relational::{Database, LockError, RelationalError, Value, Value::Integer as Int},
    session::{Session, SessionOutput},
    storage::simulation::{Random, SimulatedIoEngine},
};
use thiserror::Error;

const ACCOUNTS: i32 = 16;
const INITIAL: i32 = 1_000;

#[derive(Debug, Error)]
pub enum Error {
    #[error("client {client}, operation {id}: {source}")]
    Client { client: usize, id: i32, source: Box<Error> },
    #[error("{sql}: {source}")]
    Sql { sql: &'static str, source: Box<DatabaseError<'static>> },
    #[error(transparent)]
    Close(#[from] RelationalError),
    #[error(transparent)]
    Timer(#[from] std::io::Error),
    #[error("{0}")]
    Invariant(String),
}

type Result<T> = std::result::Result<T, Error>;

fn sql_error(sql: &'static str, error: DatabaseError<'static>) -> Error {
    Error::Sql { sql, source: Box::new(error) }
}

async fn execute(session: &mut Session<'_>, sql: &'static str, params: &[Value]) -> Result<()> {
    let output =
        session.execute_sql_with_params(sql, params).await.map_err(|e| sql_error(sql, e))?;
    match output {
        SessionOutput::CommandOk
        | SessionOutput::Statement(QueryOutput::SchemaAffected | QueryOutput::RowsAffected(1)) => {
            Ok(())
        }
        _ => Err(Error::Invariant(format!("{sql}: unexpected result {output:?}"))),
    }
}

async fn rows(
    session: &mut Session<'_>,
    sql: &'static str,
    params: &[Value],
) -> Result<Vec<Vec<Value>>> {
    let output =
        session.execute_sql_with_params(sql, params).await.map_err(|e| sql_error(sql, e))?;
    let SessionOutput::Statement(QueryOutput::Rows { rows, .. }) = output else {
        return Err(Error::Invariant(format!("{sql}: expected rows")));
    };
    rows.into_iter()
        .map(|row| row.map_err(|e| sql_error(sql, DatabaseError::Executor(e))))
        .collect()
}

pub async fn initialize(db: &Database) -> Result<()> {
    let mut session = Session::new(db);
    for sql in [
        "CREATE TABLE accounts (id INT PRIMARY KEY, balance INT, version INT);",
        "CREATE TABLE transfers (id INT PRIMARY KEY, sender INT, recipient INT, amount INT,
            FOREIGN KEY (sender) REFERENCES accounts(id), FOREIGN KEY (recipient) REFERENCES accounts(id));",
        "CREATE INDEX by_sender ON transfers(sender);",
    ] {
        execute(&mut session, sql, &[]).await?;
    }
    for id in 0..ACCOUNTS {
        execute(
            &mut session,
            "INSERT INTO accounts (id, balance, version) VALUES ($1, $2, 0);",
            &[Int(id), Int(INITIAL)],
        )
        .await?;
    }
    session.close().await?;
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Planned,
    Started,
    Committing,
    Committed,
    RolledBack,
    Read,
    Deadlock,
    Interrupted,
    Recovered,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Counts {
    committed: usize,
    reads: usize,
    rolled_back: usize,
    deadlocks: usize,
    interrupted: usize,
    recovered: usize,
}

impl std::fmt::Display for Counts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "committed={} reads={} rolled_back={} deadlocks={} interrupted={} recovered={}",
            self.committed,
            self.reads,
            self.rolled_back,
            self.deadlocks,
            self.interrupted,
            self.recovered
        )
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Balance,
    Transfer,
    Rollback,
}

struct Request {
    id: i32,
    sender: i32,
    recipient: i32,
    amount: i32,
    kind: Kind,
    delay: u64,
    state: Cell<State>,
}

impl Request {
    fn generate(id: i32, rng: &mut Random) -> Self {
        // Mix opposing transfers on a hot pair with traffic across all accounts.
        let width = if rng.next_u64().is_multiple_of(3) { ACCOUNTS } else { 2 };
        let mut pick = |limit: i32| {
            i32::try_from(rng.next_u64() % u64::from(limit.unsigned_abs())).unwrap_or_default()
        };
        let sender = pick(width);
        let recipient = (sender + 1 + pick(width - 1)) % width;
        let amount = 1 + pick(100);
        let kind = match pick(10) {
            0 | 1 => Kind::Balance,
            2 => Kind::Rollback,
            _ => Kind::Transfer,
        };
        Self {
            id,
            sender,
            recipient,
            amount,
            kind,
            delay: rng.next_u64() % 12,
            state: Cell::new(State::Planned),
        }
    }

    fn record(&self) -> [Value; 4] {
        [Int(self.id), Int(self.sender), Int(self.recipient), Int(self.amount)]
    }

    async fn submit(&self, session: &mut Session<'_>, clock: &SimulatedIoEngine) -> Result<State> {
        self.state.set(State::Started);
        if self.kind != Kind::Balance {
            execute(session, "BEGIN;", &[]).await?;
        }
        let balance =
            rows(session, "SELECT balance FROM accounts WHERE id = $1;", &[Int(self.sender)])
                .await?;
        let [row] = balance.as_slice() else {
            return Err(Error::Invariant(format!("missing or duplicate account {}", self.sender)));
        };
        let [Int(available)] = row.as_slice() else {
            return Err(Error::Invariant(format!("invalid balance {row:?}")));
        };
        if *available < 0 {
            return Err(Error::Invariant(format!("negative balance {available}")));
        }
        if self.kind == Kind::Balance {
            return Ok(State::Read);
        }
        if *available < self.amount {
            execute(session, "ROLLBACK;", &[]).await?;
            return Ok(State::RolledBack);
        }
        // A cache hit need not suspend. Give other sessions a chance to take
        // shared locks before upgrade, and to observe contention mid-transfer.
        clock.sleep(self.delay).await?;
        for (account, delta) in [(self.sender, -self.amount), (self.recipient, self.amount)] {
            execute(
                session,
                "UPDATE accounts SET balance = balance + $1, version = version + 1 WHERE id = $2;",
                &[Int(delta), Int(account)],
            )
            .await?;
            clock.sleep(1).await?;
        }
        execute(
            session,
            "INSERT INTO transfers (id, sender, recipient, amount) VALUES ($1, $2, $3, $4);",
            &self.record(),
        )
        .await?;
        if self.kind == Kind::Rollback {
            execute(session, "ROLLBACK;", &[]).await?;
            return Ok(State::RolledBack);
        }
        self.state.set(State::Committing);
        execute(session, "COMMIT;", &[]).await?;
        Ok(State::Committed)
    }
}

pub struct Bank {
    clients: Vec<Vec<Request>>,
    completed: Cell<usize>,
}

impl Bank {
    pub fn new(clients: usize, operations: usize, seeds: &mut Random) -> Self {
        let mut id = 0;
        let clients = (0..clients)
            .map(|_| {
                let mut rng = Random::new(seeds.next_u64());
                (0..operations)
                    .map(|_| {
                        id += 1;
                        Request::generate(id, &mut rng)
                    })
                    .collect()
            })
            .collect();
        Self { clients, completed: Cell::new(0) }
    }

    pub fn clients(&self) -> usize {
        self.clients.len()
    }
    pub fn completed(&self) -> usize {
        self.completed.get()
    }

    pub fn operations(&self) -> usize {
        self.clients.iter().map(Vec::len).sum()
    }

    pub async fn client(
        &self,
        client: usize,
        db: &Database,
        clock: &SimulatedIoEngine,
    ) -> Result<()> {
        let mut session = Session::new(db);
        for request in &self.clients[client] {
            if request.state.get() != State::Planned {
                continue;
            }
            clock.sleep(request.delay).await?;
            let state = match request.submit(&mut session, clock).await {
                Ok(state) => state,
                // Databas aborts the whole explicit transaction on deadlock.
                Err(Error::Sql { source, .. })
                    if matches!(
                        *source,
                        DatabaseError::Storage(RelationalError::Lock(LockError::Deadlock { .. }))
                            | DatabaseError::Executor(ExecutorError::Storage(
                                RelationalError::Lock(LockError::Deadlock { .. })
                            ))
                    ) =>
                {
                    State::Deadlock
                }
                Err(error) => {
                    return Err(Error::Client { client, id: request.id, source: Box::new(error) });
                }
            };
            request.state.set(state);
            self.completed.set(self.completed.get() + 1);
        }
        session.close().await?;
        Ok(())
    }

    pub fn counts(&self) -> Result<Counts> {
        let mut counts = Counts::default();
        for request in self.clients.iter().flatten() {
            match request.state.get() {
                State::Committed => counts.committed += 1,
                State::Read => counts.reads += 1,
                State::RolledBack => counts.rolled_back += 1,
                State::Deadlock => counts.deadlocks += 1,
                State::Interrupted => counts.interrupted += 1,
                State::Recovered => counts.recovered += 1,
                state => {
                    return Err(Error::Invariant(format!(
                        "operation {} unfinished: {state:?}",
                        request.id
                    )));
                }
            }
        }
        Ok(counts)
    }

    // Only a commit in flight at power loss is ambiguous. Resolve it once,
    // then require exactly the same outcome on all subsequent verifications.
    fn reconcile(&self, transfers: &[Vec<Value>]) -> Result<Vec<Vec<Value>>> {
        let mut accounts: Vec<_> = (0..ACCOUNTS).map(|_| (INITIAL, 0)).collect();
        let mut actual = transfers.iter().peekable();
        for request in self.clients.iter().flatten() {
            let present = actual.peek().is_some_and(|row| row.first() == Some(&Int(request.id)));
            match request.state.get() {
                State::Started => request.state.set(State::Interrupted),
                State::Committing => {
                    request.state.set(if present { State::Recovered } else { State::Interrupted })
                }
                _ => {}
            }
            let committed = matches!(request.state.get(), State::Committed | State::Recovered);
            let expected = committed.then(|| request.record());
            let found = if present { actual.next().map(Vec::as_slice) } else { None };
            if expected.as_ref().map(<[_; 4]>::as_slice) != found {
                return Err(Error::Invariant(format!(
                    "transfer {} ({:?}): expected {expected:?}, found {found:?}",
                    request.id,
                    request.state.get()
                )));
            }
            if committed {
                for (id, delta) in
                    [(request.sender, -request.amount), (request.recipient, request.amount)]
                {
                    let index = usize::try_from(id).map_err(|e| Error::Invariant(e.to_string()))?;
                    accounts[index].0 += delta;
                    accounts[index].1 += 1;
                }
            }
        }
        if let Some(extra) = actual.next() {
            return Err(Error::Invariant(format!("unsubmitted transfer {extra:?}")));
        }
        Ok((0..ACCOUNTS)
            .zip(accounts)
            .map(|(id, (balance, version))| vec![Int(id), Int(balance), Int(version)])
            .collect())
    }

    pub async fn verify(&self, db: &Database) -> Result<()> {
        let mut session = Session::new(db);
        let transfers = rows(
            &mut session,
            "SELECT id, sender, recipient, amount FROM transfers ORDER BY id;",
            &[],
        )
        .await?;
        let expected = self.reconcile(&transfers)?;
        let actual =
            rows(&mut session, "SELECT id, balance, version FROM accounts ORDER BY id;", &[])
                .await?;
        if actual != expected
            || actual.iter().any(|row| matches!(row.get(1), Some(Int(n)) if *n < 0))
        {
            return Err(Error::Invariant(format!(
                "accounts: expected {expected:?}, got {actual:?}"
            )));
        }
        for id in 0..ACCOUNTS {
            let history = rows(
                &mut session,
                "SELECT id FROM transfers WHERE sender = $1 ORDER BY id;",
                &[Int(id)],
            )
            .await?;
            let expected =
                transfers.iter().filter(|row| row[1] == Int(id)).map(|row| vec![row[0].clone()]);
            if !history.into_iter().eq(expected) {
                return Err(Error::Invariant(format!("sender history mismatch for account {id}")));
            }
        }
        session.close().await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_pending_commit_may_resolve_either_way_and_only_once() {
        let bank = Bank::new(1, 1, &mut Random::new(10));
        let request = &bank.clients[0][0];
        let transfer = [request.record().to_vec()];
        request.state.set(State::Committing);
        bank.reconcile(&transfer).unwrap();
        assert_eq!(request.state.get(), State::Recovered);
        assert!(bank.reconcile(&[]).is_err());

        request.state.set(State::Committing);
        bank.reconcile(&[]).unwrap();
        assert_eq!(request.state.get(), State::Interrupted);
        assert!(bank.reconcile(&transfer).is_err());
    }

    #[test]
    fn detects_missing_spurious_duplicate_and_changed_transfers() {
        let bank = Bank::new(1, 1, &mut Random::new(42));
        let request = &bank.clients[0][0];
        let transfer = request.record().to_vec();
        request.state.set(State::RolledBack);
        assert!(bank.reconcile(std::slice::from_ref(&transfer)).is_err());
        request.state.set(State::Committed);
        assert!(bank.reconcile(&[]).is_err());
        assert!(bank.reconcile(&[transfer.clone(), transfer.clone()]).is_err());
        let mut wrong = transfer;
        wrong[3] = Int(request.amount + 1);
        assert!(bank.reconcile(&[wrong]).is_err());
    }
}
