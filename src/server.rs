//! Concurrent Databas TCP server.
//!
//! Each accepted connection owns a session in a local Tokio task. A bounded
//! set of runtime threads multiplexes these tasks; storage has its own workers.

use std::{
    io,
    net::{Shutdown, TcpListener, TcpStream},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, TryRecvError},
    },
    thread,
    time::Duration,
};

use thiserror::Error;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    task::{JoinSet, LocalSet},
};

const CONNECTIONS_PER_RUNTIME: usize = 64;

use crate::error::DatabaseError;
use crate::protocol;
use crate::protocol::{
    COMPLETE, COMPLETE_COMMAND_OK, COMPLETE_EXPLAIN, COMPLETE_ROWS, COMPLETE_ROWS_AFFECTED,
    COMPLETE_SCHEMA_AFFECTED, ERROR, ErrorCode, PARAMETERIZED_QUERY, QUERY, READY, ROW,
    ROW_DESCRIPTION, STARTUP, TRANSACTION_STATUS, TRANSACTION_STATUS_REQUEST,
};
use crate::query::{ExecutorError, PlannerError, QueryOutput};
use crate::relational::Database;
use crate::relational::error::RelationalError;
use crate::session::{Session, SessionOutput};
use crate::thread_pool::{ThreadPool, ThreadPoolError};

const SOCKET_READ_TIMEOUT: Duration = Duration::from_secs(30);
const SOCKET_WRITE_TIMEOUT: Duration = Duration::from_secs(30);
const SUPERVISOR_POLL_INTERVAL: Duration = Duration::from_millis(25);

const WAL_CHECKPOINT_INTERVAL: Duration = Duration::from_secs(30);

/// Socket cancellation is independent of worker progress and wakes blocked I/O.
#[derive(Default)]
struct Cancellation {
    stopped: AtomicBool,
    sockets: Mutex<Vec<Weak<TcpStream>>>,
}

impl Cancellation {
    fn register(&self, stream: &TcpStream) -> io::Result<Arc<TcpStream>> {
        let socket = Arc::new(stream.try_clone()?);
        let mut sockets = self.sockets.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        sockets.retain(|socket| socket.strong_count() != 0);
        if self.stopped.load(Ordering::Acquire) {
            socket.shutdown(Shutdown::Both)?;
        } else {
            sockets.push(Arc::downgrade(&socket));
        }
        Ok(socket)
    }

    fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        let mut sockets = self.sockets.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        for socket in sockets.drain(..).filter_map(|socket| socket.upgrade()) {
            let _ = socket.shutdown(Shutdown::Both);
        }
    }
}

/// Failure that prevents the server from continuing.
#[derive(Debug, Error)]
pub enum ServerError {
    /// Listening for a connection failed.
    #[error("server network error: {0}")]
    Network(#[from] io::Error),
    /// A worker encountered a critical database failure.
    #[error("critical database error: {0}")]
    Storage(#[from] RelationalError),
    /// The worker pool failed or a worker stopped unexpectedly.
    #[error("server worker pool error: {0}")]
    ThreadPool(#[from] ThreadPoolError),
    /// A worker stopped while the server was running.
    #[error("database worker {worker_id} stopped unexpectedly")]
    WorkerStopped { worker_id: usize },
    #[error("database task failed: {0}")]
    Task(#[from] tokio::task::JoinError),
    /// The configured logical database name is invalid.
    #[error("invalid database name: {0}")]
    InvalidDatabaseName(&'static str),
}

/// A single-database TCP server backed by a fixed-size thread pool.
pub struct Server {
    listener: TcpListener,
    database: Arc<Database>,
    database_name: String,
}

impl Server {
    /// Creates a server from an already-open database and bound listener.
    ///
    /// Production callers should open the database first so WAL recovery has
    /// completed before binding the listener.
    ///
    /// # Errors
    ///
    /// Returns an error if `database_name` is empty, longer than 255 bytes, or
    /// contains NUL.
    pub fn new(
        listener: TcpListener,
        database: Database,
        database_name: impl Into<String>,
    ) -> Result<Self, ServerError> {
        let database_name = database_name.into();
        protocol::validate_database_name(&database_name)
            .map_err(ServerError::InvalidDatabaseName)?;
        Ok(Self { listener, database: Arc::new(database), database_name })
    }

    /// Accepts connections forever and submits each connection as one Tokio task.
    /// Connections exceeding the bounded pool queue capacity are closed immediately,
    /// keeping the supervisor responsive to failures even under overload.
    ///
    /// Connection-level I/O and malformed protocol messages close only that
    /// connection. Critical storage, corruption, and internal errors stop the
    /// complete server.
    ///
    /// # Errors
    ///
    /// Returns if accepting a connection fails, a worker stops, or a worker
    /// encounters a critical database error.
    pub fn serve(self) -> Result<(), ServerError> {
        let worker_count = thread::available_parallelism().map_or(1, std::num::NonZero::get);
        self.serve_with_worker_count(worker_count)
    }

    fn serve_with_worker_count(self, worker_count: usize) -> Result<(), ServerError> {
        let mut pool = ThreadPool::new(worker_count)?;
        let (failure_sender, failure_receiver) = mpsc::channel();
        let shutdown = Arc::new(Cancellation::default());

        let database = Arc::clone(&self.database);
        let failures = failure_sender.clone();
        let checkpoint_shutdown = Arc::clone(&shutdown);
        let checkpoint_task = pool.execute_periodic(WAL_CHECKPOINT_INTERVAL, move || {
            if checkpoint_shutdown.stopped.load(Ordering::Acquire) {
                return;
            }
            if let Err(error) = futures::executor::block_on(database.checkpoint()) {
                checkpoint_shutdown.stop();
                let _ = failures.send(ServerError::Storage(error));
            }
        })?;
        let (sockets, incoming) = async_channel::bounded(worker_count);
        for _ in 0..worker_count {
            let worker = RuntimeWorker {
                database: Arc::clone(&self.database),
                database_name: self.database_name.clone(),
                incoming: incoming.clone(),
                shutdown: Arc::clone(&shutdown),
                failures: failure_sender.clone(),
            };
            pool.try_execute(move || worker.drive())?;
        }
        drop(incoming);
        let result = self.accept_connections(&pool, &sockets, &failure_receiver);
        shutdown.stop();
        drop(sockets);
        drop(checkpoint_task);
        // Wake table-lock waiters before joining. In-flight storage syscalls
        // cannot be interrupted safely; shutdown waits for them to return.
        let stop_result = self.database.stop();
        drop(failure_sender);
        let shutdown_result = pool.shutdown();

        match result {
            Err(error) => Err(error),
            Ok(()) => {
                stop_result?;
                shutdown_result.map_err(Into::into)
            }
        }
    }

    fn accept_connections(
        &self,
        pool: &ThreadPool,
        sockets: &async_channel::Sender<TcpStream>,
        failure_receiver: &Receiver<ServerError>,
    ) -> Result<(), ServerError> {
        self.listener.set_nonblocking(true)?;
        loop {
            check_workers(pool, failure_receiver)?;
            match self.listener.accept() {
                Ok((stream, _)) => match sockets.try_send(stream) {
                    Ok(()) | Err(async_channel::TrySendError::Full(_)) => {}
                    Err(async_channel::TrySendError::Closed(_)) => {
                        return Err(ThreadPoolError::QueueClosed.into());
                    }
                },
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    match failure_receiver.recv_timeout(SUPERVISOR_POLL_INTERVAL) {
                        Ok(error) => return Err(error),
                        Err(RecvTimeoutError::Timeout) => check_stopped_worker(pool)?,
                        Err(RecvTimeoutError::Disconnected) => {
                            return Err(ThreadPoolError::QueueClosed.into());
                        }
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error.into()),
            }
        }
    }

    #[cfg(test)]
    fn serve_one(&self) -> Result<(), ServerError> {
        let (stream, _) = self.listener.accept()?;
        let (send, incoming) = async_channel::bounded(1);
        send.try_send(stream).map_err(|_closed| ThreadPoolError::QueueClosed)?;
        drop(send);
        let (failures, receiver) = mpsc::channel();
        RuntimeWorker {
            database: Arc::clone(&self.database),
            database_name: self.database_name.clone(),
            incoming,
            failures,
            shutdown: Arc::default(),
        }
        .drive();
        receiver.try_recv().map_or(Ok(()), Err)
    }
}

/// One local executor per pool worker. Join every admitted task even after
/// a fatal error: dropping a future cannot perform asynchronous rollback.
struct RuntimeWorker {
    database: Arc<Database>,
    database_name: String,
    incoming: async_channel::Receiver<TcpStream>,
    failures: mpsc::Sender<ServerError>,
    shutdown: Arc<Cancellation>,
}

impl RuntimeWorker {
    fn drive(&self) {
        match tokio::runtime::Builder::new_current_thread().enable_all().build() {
            Ok(runtime) => LocalSet::new().block_on(&runtime, self.run()),
            Err(error) => self.fail(error.into()),
        }
    }

    fn fail(&self, error: ServerError) {
        self.shutdown.stop();
        let _ = self.failures.send(error);
    }

    async fn run(&self) {
        let mut tasks = JoinSet::new();
        let mut accepting = true;
        while accepting || !tasks.is_empty() {
            tokio::select! {
                stream = self.incoming.recv(), if accepting && tasks.len()<CONNECTIONS_PER_RUNTIME => {
                    let Ok(stream)=stream else {accepting=false;continue};
                    if self.shutdown.stopped.load(Ordering::Acquire) {accepting=false;continue;}
                    let db=Arc::clone(&self.database);
                    let name=self.database_name.clone();
                    let shutdown=Arc::clone(&self.shutdown);
                    tasks.spawn_local(async move {
                        serve_connection(stream,&db,&name,&shutdown).await?;
                        Ok::<_,ServerError>(())
                    });
                }
                Some(result)=tasks.join_next(), if !tasks.is_empty() => {
                    if let Err(error)=result.map_err(ServerError::Task).and_then(std::convert::identity) {
                        self.fail(error);
                        accepting=false;
                    }
                }
            }
        }
    }
}

fn check_workers(pool: &ThreadPool, failures: &Receiver<ServerError>) -> Result<(), ServerError> {
    match failures.try_recv() {
        Ok(error) => return Err(error),
        Err(TryRecvError::Empty) => {}
        Err(TryRecvError::Disconnected) => return Err(ThreadPoolError::QueueClosed.into()),
    }
    check_stopped_worker(pool)
}

fn check_stopped_worker(pool: &ThreadPool) -> Result<(), ServerError> {
    if let Some(worker_id) = pool.stopped_worker() {
        return Err(ServerError::WorkerStopped { worker_id });
    }
    Ok(())
}

async fn serve_connection(
    stream: TcpStream,
    database: &Database,
    database_name: &str,
    shutdown: &Cancellation,
) -> Result<(), RelationalError> {
    let Ok(_registration) = shutdown.register(&stream) else {
        return Ok(());
    };
    let Ok(mut stream) = Socket::new(stream) else {
        return Ok(());
    };
    match handle_connection(&mut stream, database, database_name, shutdown).await {
        Ok(()) | Err(ConnectionError::Protocol(_)) => Ok(()),
        Err(ConnectionError::Storage(error)) => Err(error),
    }
}

/// Keep one frame codec for the blocking client and the async server.
/// Only socket operations have deadlines, never admitted database work.
struct Socket(tokio::net::TcpStream);

impl Socket {
    fn new(stream: TcpStream) -> io::Result<Self> {
        stream.set_nonblocking(true)?;
        stream.set_nodelay(true)?;
        Ok(Self(tokio::net::TcpStream::from_std(stream)?))
    }
}

async fn socket_wait<T>(
    timeout: Duration,
    io: impl Future<Output = io::Result<T>>,
) -> io::Result<T> {
    if cfg!(debug_assertions) {
        return io.await;
    }
    tokio::time::timeout(timeout, io).await.map_err(|_elapsed| io::ErrorKind::TimedOut)?
}
impl Socket {
    async fn read_frame(&mut self) -> Result<Option<protocol::Frame>, protocol::ProtocolError> {
        let mut header = [0; protocol::HEADER_LEN];
        if socket_wait(SOCKET_READ_TIMEOUT, self.0.read(&mut header[..1])).await? == 0 {
            return Ok(None);
        }
        socket_wait(SOCKET_READ_TIMEOUT, self.0.read_exact(&mut header[1..])).await?;
        let mut frame = protocol::decode_header(&header)?;
        socket_wait(SOCKET_READ_TIMEOUT, self.0.read_exact(&mut frame.payload)).await?;
        Ok(Some(frame))
    }
    async fn write_frame(
        &mut self,
        kind: u8,
        payload: &[u8],
    ) -> Result<(), protocol::ProtocolError> {
        let header = protocol::encode_header(kind, payload)?;
        socket_wait(SOCKET_WRITE_TIMEOUT, self.0.write_all(&header)).await?;
        socket_wait(SOCKET_WRITE_TIMEOUT, self.0.write_all(payload)).await?;
        Ok(())
    }
}

#[derive(Debug, Error)]
enum ConnectionError {
    #[error(transparent)]
    Protocol(#[from] protocol::ProtocolError),
    #[error(transparent)]
    Storage(#[from] RelationalError),
}

async fn handle_connection(
    stream: &mut Socket,
    database: &Database,
    database_name: &str,
    shutdown: &Cancellation,
) -> Result<(), ConnectionError> {
    let startup = match stream.read_frame().await {
        Ok(Some(frame)) => frame,
        Ok(None) => return Ok(()),
        Err(error @ protocol::ProtocolError::Io(_)) => return Err(error.into()),
        Err(error) => {
            send_protocol_error(stream, &error).await?;
            return Ok(());
        }
    };
    if startup.kind != STARTUP {
        send_error(stream, ErrorCode::InvalidRequest, "first client message must be STARTUP")
            .await?;
        return Ok(());
    }
    let requested_name = match std::str::from_utf8(&startup.payload) {
        Ok(name) => name,
        Err(_) => {
            send_error(stream, ErrorCode::InvalidRequest, "database name is not UTF-8").await?;
            return Ok(());
        }
    };
    if protocol::validate_database_name(requested_name).is_err() {
        send_error(stream, ErrorCode::InvalidRequest, "database name is invalid").await?;
        return Ok(());
    }
    if requested_name != database_name {
        send_error(
            stream,
            ErrorCode::DatabaseNotFound,
            "requested database is not served by this endpoint",
        )
        .await?;
        return Ok(());
    }
    stream.write_frame(READY, &[]).await?;

    let mut session = Session::new(database);
    let result = handle_queries(stream, &mut session, shutdown).await;
    let cleanup = session.close().await;
    // Preserve the original critical failure, but never hide failed cleanup
    // behind an ordinary disconnect, malformed frame, or socket timeout.
    if matches!(result, Err(ConnectionError::Storage(_))) {
        return result;
    }
    cleanup?;
    result
}

async fn handle_queries(
    stream: &mut Socket,
    session: &mut Session<'_>,
    shutdown: &Cancellation,
) -> Result<(), ConnectionError> {
    loop {
        if shutdown.stopped.load(Ordering::Acquire) {
            return Ok(());
        }
        let frame = match stream.read_frame().await {
            Ok(Some(frame)) => frame,
            Ok(None) => return Ok(()),
            Err(error @ protocol::ProtocolError::Io(_)) => return Err(error.into()),
            Err(error) => {
                send_protocol_error(stream, &error).await?;
                return Ok(());
            }
        };
        if frame.kind == TRANSACTION_STATUS_REQUEST {
            if !frame.payload.is_empty() {
                send_error(
                    stream,
                    ErrorCode::InvalidRequest,
                    "transaction status payload must be empty",
                )
                .await?;
            } else {
                stream
                    .write_frame(TRANSACTION_STATUS, &[u8::from(session.has_active_transaction())])
                    .await?;
            }
            continue;
        }
        let (sql, params) = match frame.kind {
            QUERY => match std::str::from_utf8(&frame.payload) {
                Ok(sql) => (sql, Vec::new()),
                Err(_) => {
                    send_error(stream, ErrorCode::InvalidRequest, "query is not UTF-8").await?;
                    continue;
                }
            },
            PARAMETERIZED_QUERY => match protocol::decode_parameterized_query(&frame.payload) {
                Ok(request) => request,
                Err(error) => {
                    send_error(stream, ErrorCode::InvalidRequest, &error.to_string()).await?;
                    continue;
                }
            },
            _ => {
                send_error(stream, ErrorCode::InvalidRequest, "expected a query message").await?;
                continue;
            }
        };
        // A statement already admitted before cancellation may finish, but
        // buffered requests must not start another statement after shutdown.
        if shutdown.stopped.load(Ordering::Acquire) {
            return Ok(());
        }
        match session.execute_sql_with_params(sql, &params).await {
            Ok(SessionOutput::Statement(output)) => send_output(stream, output).await?,
            Ok(SessionOutput::CommandOk) => {
                stream.write_frame(COMPLETE, &[COMPLETE_COMMAND_OK]).await?;
            }
            Err(error) => send_database_error(stream, error).await?,
        }
    }
}

async fn send_output(stream: &mut Socket, output: QueryOutput) -> Result<(), ConnectionError> {
    match output {
        QueryOutput::Rows { columns, rows } => {
            let description = protocol::encode_row_description(&columns)?;
            stream.write_frame(ROW_DESCRIPTION, &description).await?;
            let mut count = 0_u64;
            for row in rows {
                let row = match row {
                    Ok(row) => row,
                    Err(ExecutorError::Storage(error)) => {
                        send_storage_error(stream, error).await?;
                        return Ok(());
                    }
                    Err(error) => {
                        send_error(stream, executor_error_code(&error), &error.to_string()).await?;
                        return Ok(());
                    }
                };
                let payload = protocol::encode_row(&row)?;
                stream.write_frame(ROW, &payload).await?;
                count = count
                    .checked_add(1)
                    .ok_or(protocol::ProtocolError::Malformed("query returned too many rows"))?;
            }
            let mut payload = Vec::with_capacity(9);
            payload.push(COMPLETE_ROWS);
            payload.extend_from_slice(&count.to_be_bytes());
            stream.write_frame(COMPLETE, &payload).await?;
            Ok(())
        }
        QueryOutput::Explain(plan) => {
            let mut payload = Vec::with_capacity(1 + plan.len());
            payload.push(COMPLETE_EXPLAIN);
            payload.extend_from_slice(plan.as_bytes());
            stream.write_frame(COMPLETE, &payload).await?;
            Ok(())
        }
        QueryOutput::RowsAffected(count) => {
            let mut payload = Vec::with_capacity(9);
            payload.push(COMPLETE_ROWS_AFFECTED);
            payload.extend_from_slice(&count.to_be_bytes());
            stream.write_frame(COMPLETE, &payload).await?;
            Ok(())
        }
        QueryOutput::SchemaAffected => {
            stream.write_frame(COMPLETE, &[COMPLETE_SCHEMA_AFFECTED]).await?;
            Ok(())
        }
    }
}

async fn send_protocol_error(
    stream: &mut Socket,
    error: &protocol::ProtocolError,
) -> Result<(), protocol::ProtocolError> {
    let code = if matches!(error, protocol::ProtocolError::UnsupportedVersion(_)) {
        ErrorCode::UnsupportedProtocolVersion
    } else {
        ErrorCode::ProtocolError
    };
    send_error(stream, code, &error.to_string()).await
}

async fn send_error(
    stream: &mut Socket,
    code: ErrorCode,
    message: &str,
) -> Result<(), protocol::ProtocolError> {
    let payload = protocol::encode_error(code, message);
    stream.write_frame(ERROR, &payload).await
}

async fn send_database_error(
    stream: &mut Socket,
    error: DatabaseError<'_>,
) -> Result<(), ConnectionError> {
    match error {
        DatabaseError::Storage(error)
        | DatabaseError::Planner(PlannerError::Storage(error))
        | DatabaseError::Executor(ExecutorError::Storage(error)) => {
            send_storage_error(stream, error).await
        }
        DatabaseError::Io(error) => Err(RelationalError::Io(error).into()),
        error => {
            let code = database_error_code(&error);
            send_error(stream, code, &error.to_string()).await?;
            Ok(())
        }
    }
}

async fn send_storage_error(
    stream: &mut Socket,
    error: RelationalError,
) -> Result<(), ConnectionError> {
    if error.is_fatal() {
        return Err(error.into());
    }
    send_error(stream, storage_error_code(&error), &error.to_string()).await?;
    Ok(())
}

fn database_error_code(error: &DatabaseError<'_>) -> ErrorCode {
    match error {
        DatabaseError::Parser(_) => ErrorCode::SyntaxError,
        DatabaseError::Storage(error) => storage_error_code(error),
        DatabaseError::Planner(PlannerError::Storage(error)) => storage_error_code(error),
        DatabaseError::Planner(_) => ErrorCode::PlanningError,
        DatabaseError::Executor(error) => executor_error_code(error),
        DatabaseError::Session(_) => ErrorCode::TransactionError,
        DatabaseError::Parameters(_) => ErrorCode::InvalidArgument,
        DatabaseError::Io(_) => ErrorCode::StorageIoError,
    }
}

fn executor_error_code(error: &ExecutorError) -> ErrorCode {
    match error {
        ExecutorError::Storage(error) => storage_error_code(error),
        _ => ErrorCode::ExecutionError,
    }
}

fn storage_error_code(error: &RelationalError) -> ErrorCode {
    match error {
        RelationalError::Storage(error) => engine_error_code(error),
        RelationalError::Io(_) => ErrorCode::StorageIoError,
        RelationalError::Corruption(_) => ErrorCode::DatabaseCorruption,
        RelationalError::Constraint(_) => ErrorCode::ConstraintViolation,
        RelationalError::InvalidArgument(_) => ErrorCode::InvalidArgument,
        RelationalError::LimitExceeded(_) => ErrorCode::LimitExceeded,
        RelationalError::Lock(_) => ErrorCode::ExecutionError,
        RelationalError::Internal(_) => ErrorCode::InternalError,
    }
}

fn engine_error_code(error: &crate::storage::error::StorageError) -> ErrorCode {
    use crate::storage::error::StorageError as E;
    match error {
        E::Io(_) => ErrorCode::StorageIoError,
        E::Corruption(_) => ErrorCode::DatabaseCorruption,
        E::Constraint(_) => ErrorCode::ConstraintViolation,
        E::InvalidArgument(_) => ErrorCode::InvalidArgument,
        E::LimitExceeded(_) => ErrorCode::LimitExceeded,
        E::Internal(_) => ErrorCode::InternalError,
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::mpsc, thread};

    use tempfile::tempdir;

    use super::*;
    use crate::client::{Client, ClientError, QueryResult};
    use crate::relational::Value;

    #[test]
    fn supervisor_detects_panicked_worker_with_a_full_queue() {
        let dir = tempdir().unwrap();
        let database =
            futures::executor::block_on(Database::create(dir.path().join("panic.db"))).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = Server::new(listener, database, "main").unwrap();
        let pool = ThreadPool::new(2).unwrap();
        let (started_tx, started_rx) = mpsc::channel();
        let (panic_tx, panic_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let started = started_tx.clone();
        pool.execute(move || {
            started.send(()).unwrap();
            panic_rx.recv().unwrap();
            panic!("injected worker failure");
        })
        .unwrap();
        pool.execute(move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })
        .unwrap();
        for _ in 0..2 {
            started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
            pool.execute(|| {}).unwrap();
        }
        let mut excess = TcpStream::connect(address).unwrap();
        excess.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        let supervisor = thread::spawn(move || {
            let (_failures, receiver) = mpsc::channel();
            let (sockets, _incoming) = async_channel::bounded(1);
            let filler = TcpListener::bind("127.0.0.1:0").unwrap();
            sockets.try_send(TcpStream::connect(filler.local_addr().unwrap()).unwrap()).unwrap();
            let result = server.accept_connections(&pool, &sockets, &receiver);
            done_tx.send(result).unwrap();
            pool.shutdown()
        });
        // Prove the supervisor attempted submission while every worker and
        // queue slot was occupied, rather than detecting the panic first.
        assert!(protocol::read_frame(&mut excess).unwrap().is_none());
        panic_tx.send(()).unwrap();
        assert!(matches!(
            done_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
            Err(ServerError::WorkerStopped { .. })
        ));
        release_tx.send(()).unwrap();
        assert!(matches!(supervisor.join().unwrap(), Err(ThreadPoolError::WorkerPanicked { .. })));
    }

    #[test]
    fn cancellation_closes_sockets_registered_after_shutdown() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        client.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        let (stream, _) = listener.accept().unwrap();
        let cancellation = Cancellation::default();
        cancellation.stop();
        let _registration = cancellation.register(&stream).unwrap();
        assert!(protocol::read_frame(&mut client).unwrap().is_none());
    }

    #[test]
    fn one_runtime_multiplexes_idle_connections_and_lock_waiters() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (send, incoming) = async_channel::bounded(4);
        let (failures, receiver) = mpsc::channel();
        let worker = RuntimeWorker {
            database: Arc::new(futures::executor::block_on(Database::in_memory()).unwrap()),
            database_name: "main".into(),
            incoming,
            failures,
            shutdown: Arc::default(),
        };
        let db = Arc::clone(&worker.database);
        let host = thread::spawn(move || {
            let runtime = thread::spawn(move || worker.drive());
            for _ in 0..3 {
                send.send_blocking(listener.accept().unwrap().0).unwrap();
            }
            drop(send);
            runtime.join().unwrap();
        });
        let idle = TcpStream::connect(addr).unwrap();
        let mut first = Client::connect(addr, "main").unwrap();
        first.execute("CREATE TABLE t (id INT PRIMARY KEY);").unwrap();
        first.execute("BEGIN;").unwrap();
        first.execute("INSERT INTO t (id) VALUES (1);").unwrap();
        let second = thread::spawn(move || {
            let mut client = Client::connect(addr, "main").unwrap();
            client.execute("SELECT id FROM t;").unwrap()
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !db.has_lock_waiters().unwrap() {
            assert!(std::time::Instant::now() < deadline);
            thread::yield_now();
        }
        first.execute("COMMIT;").unwrap();
        assert_eq!(
            second.join().unwrap(),
            QueryResult::Rows { columns: vec!["id".into()], rows: vec![vec![Value::Integer(1)]] }
        );
        drop((first, idle));
        host.join().unwrap();
        assert!(receiver.try_recv().is_err());
    }

    #[test]
    fn client_and_server_execute_queries_over_tcp() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("network.db");
        let server_path = path.clone();
        let (address_sender, address_receiver) = mpsc::sync_channel(1);

        let server_thread = thread::spawn(move || {
            let database = futures::executor::block_on(Database::create(server_path)).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            address_sender.send(listener.local_addr().unwrap()).unwrap();
            let server = Server::new(listener, database, "main").unwrap();
            server.serve_one().unwrap();
            futures::executor::block_on(server.database.flush()).unwrap();
        });

        let address = address_receiver.recv().unwrap();
        let mut client = Client::connect(address, "main").unwrap();
        assert_eq!(
            client.execute("CREATE TABLE items (id INT PRIMARY KEY, name TEXT);").unwrap(),
            QueryResult::SchemaAffected
        );
        assert_eq!(
            client.execute("INSERT INTO items (id, name) VALUES (1, 'one');").unwrap(),
            QueryResult::RowsAffected(1)
        );
        assert_eq!(
            client.execute("SELECT id, name FROM items;").unwrap(),
            QueryResult::Rows {
                columns: vec!["id".to_owned(), "name".to_owned()],
                rows: vec![vec![Value::Integer(1), Value::String("one".to_owned())]],
            }
        );
        assert_eq!(
            client.execute("SELECT name, id + 1 FROM items LIMIT 0;").unwrap(),
            QueryResult::Rows {
                columns: vec!["name".to_owned(), "(items.id + 1)".to_owned()],
                rows: vec![],
            }
        );
        client.execute("BEGIN;").unwrap();
        assert_eq!(
            client.execute("SELECT name FROM items;").unwrap(),
            QueryResult::Rows {
                columns: vec!["name".to_owned()],
                rows: vec![vec![Value::String("one".to_owned())]],
            }
        );
        client.execute("COMMIT;").unwrap();
        assert!(matches!(
            client.execute("BEGIN; INSERT INTO items (id, name) VALUES (2, 'two'); COMMIT"),
            Err(ClientError::Server(error)) if error.code() == ErrorCode::SyntaxError
        ));
        assert!(matches!(
            client.execute("COMMIT;"),
            Err(ClientError::Server(error)) if error.code() == ErrorCode::TransactionError
        ));
        assert_eq!(
            client
                .execute("BEGIN; INSERT INTO items (id, name) VALUES (2, 'two'); COMMIT;")
                .unwrap(),
            QueryResult::CommandOk
        );
        assert_eq!(
            client.execute("SELECT name FROM items WHERE id == 2;").unwrap(),
            QueryResult::Rows {
                columns: vec!["name".to_owned()],
                rows: vec![vec![Value::String("two".to_owned())]],
            }
        );
        assert_eq!(
            client.execute("SELECT a.name, b.id FROM items AS a INNER JOIN items AS b ON a.id == b.id WHERE a.id > 1;").unwrap(),
            QueryResult::Rows {
                columns: vec!["name".to_owned(), "id".to_owned()],
                rows: vec![vec![Value::String("two".to_owned()), Value::Integer(2)]],
            }
        );
        let error = client.execute("SELECT FROM;").unwrap_err();
        assert!(matches!(
            error,
            ClientError::Server(server_error) if server_error.code() == ErrorCode::SyntaxError
        ));

        client.execute("CREATE TABLE sales (id INT PRIMARY KEY, amount DECIMAL(12,2), code CHAR(3), sold_at TIMESTAMP, note TEXT NULLABLE);").unwrap();
        client.execute("INSERT INTO sales (id, amount, code, sold_at, note) VALUES (1, 9999999999.99, 'é', TIMESTAMP '1900-01-01 01:02:03', NULL);").unwrap();
        let sales_sql = "SELECT amount, code, sold_at, note FROM sales WHERE note IS NULL;";
        let sale = vec![
            Value::Decimal("9999999999.99".parse().unwrap()),
            Value::Char("é  ".to_owned()),
            Value::Timestamp("1900-01-01 01:02:03".parse().unwrap()),
            Value::Null,
        ];
        assert_eq!(
            client.execute(sales_sql).unwrap(),
            QueryResult::Rows {
                columns: vec![
                    "amount".to_owned(),
                    "code".to_owned(),
                    "sold_at".to_owned(),
                    "note".to_owned()
                ],
                rows: vec![sale.clone()],
            }
        );

        drop(client);
        server_thread.join().unwrap();

        let reopened = futures::executor::block_on(Database::open(&path)).unwrap();
        let SessionOutput::Statement(QueryOutput::Rows { rows, .. }) =
            futures::executor::block_on(Session::new(&reopened).execute_sql(sales_sql)).unwrap()
        else {
            panic!("expected rows from SELECT");
        };
        assert_eq!(rows.into_iter().collect::<Result<Vec<_>, _>>().unwrap(), vec![sale]);
        let SessionOutput::Statement(QueryOutput::Rows { rows, .. }) = futures::executor::block_on(
            Session::new(&reopened).execute_sql("SELECT name FROM items WHERE id == 2;"),
        )
        .unwrap() else {
            panic!("expected rows from SELECT");
        };
        let values = rows.into_iter().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(values, vec![vec![Value::String("two".to_owned())]]);
    }

    #[test]
    fn client_binds_typed_params_without_changing_transaction_state_on_mismatch() {
        let dir = tempdir().unwrap();
        let database =
            futures::executor::block_on(Database::create(dir.path().join("params.db"))).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = Server::new(listener, database, "main").unwrap();
        let server_thread = thread::spawn(move || server.serve_one().unwrap());
        let mut client = Client::connect(address, "main").unwrap();
        client.execute("CREATE TABLE items (id INT PRIMARY KEY, label TEXT NULLABLE);").unwrap();

        let sql = "BEGIN; INSERT INTO items (id, label) VALUES ($1, $2); COMMIT;";
        assert!(matches!(
            client.execute_with_params(sql, &[Value::Integer(1)]),
            Err(ClientError::Server(error)) if error.code() == ErrorCode::InvalidArgument
                && error.message().contains("expected 2 parameter values, got 1")
        ));
        assert!(!client.has_active_transaction().unwrap());

        assert_eq!(
            client.execute_with_params(sql, &[Value::Integer(1), Value::Null]).unwrap(),
            QueryResult::CommandOk
        );
        let label = Value::String("O'Brien; $1?\0é".to_owned());
        assert_eq!(
            client
                .execute_with_params(
                    "SELECT label, $2, $2 FROM items WHERE id = $1;",
                    &[Value::Integer(1), label.clone()],
                )
                .unwrap(),
            QueryResult::Rows {
                columns: vec!["label".to_owned(), "$2".to_owned(), "$2".to_owned()],
                rows: vec![vec![Value::Null, label.clone(), label]],
            }
        );
        assert_eq!(
            client.execute("SELECT id FROM items WHERE id == 1;").unwrap(),
            QueryResult::Rows {
                columns: vec!["id".to_owned()],
                rows: vec![vec![Value::Integer(1)]]
            }
        );
        drop(client);
        server_thread.join().unwrap();
    }

    #[test]
    fn server_rejects_a_different_database_name() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("network.db");
        let (address_sender, address_receiver) = mpsc::sync_channel(1);

        let server_thread = thread::spawn(move || {
            let database = futures::executor::block_on(Database::create(path)).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            address_sender.send(listener.local_addr().unwrap()).unwrap();
            let server = Server::new(listener, database, "main").unwrap();
            server.serve_one().unwrap();
        });

        let error = Client::connect(address_receiver.recv().unwrap(), "other").unwrap_err();
        assert!(matches!(
            error,
            ClientError::Server(server_error)
                if server_error.code() == ErrorCode::DatabaseNotFound
        ));
        server_thread.join().unwrap();
    }
}
