use databas::{
    query::QueryOutput,
    relational::{Database, Value},
    session::{Session, SessionOutput},
    storage::{
        Storage, StorageOptions,
        io::OpenMode,
        simulation::{Event, Fault, Operation, Simulation, SimulationError},
    },
};
use std::{io, rc::Rc};

const LIMIT: usize = 100_000;

fn open(sim: &mut Simulation, mode: OpenMode) -> Rc<Database> {
    let io = sim.io();
    sim.execute(LIMIT, async move {
        let storage =
            Storage::open_with_io(io, "data/main", StorageOptions { cache_frames: 8 }, mode)
                .await
                .unwrap();
        Rc::new(Database::from_storage(storage).await.unwrap())
    })
    .unwrap()
}

fn setup(sim: &mut Simulation) -> Rc<Database> {
    let db = open(sim, OpenMode::CreateNew);
    let setup = Rc::clone(&db);
    sim.execute(LIMIT, async move {
        let mut session = Session::new(&setup);
        session.execute_sql("CREATE TABLE t (id INT PRIMARY KEY);").await.unwrap();
        session.execute_sql("INSERT INTO t (id) VALUES (0);").await.unwrap();
        session.close().await.unwrap();
        setup.checkpoint().await.unwrap();
    })
    .unwrap();
    db
}

fn recovered_rows(mut sim: Simulation) -> Vec<Vec<Value>> {
    let db = open(&mut sim, OpenMode::Existing);
    sim.execute(LIMIT, async move {
        let mut session = Session::new(&db);
        let output = session.execute_sql("SELECT id FROM t ORDER BY id;").await.unwrap();
        let SessionOutput::Statement(QueryOutput::Rows { rows, .. }) = output else {
            panic!("expected rows")
        };
        session.close().await.unwrap();
        rows.into_iter().collect::<Result<_, _>>().unwrap()
    })
    .unwrap()
}

fn workload(seed: u64) -> Vec<Event> {
    let mut sim = Simulation::new(seed);
    let db = setup(&mut sim);
    for id in 1..=5 {
        let db = Rc::clone(&db);
        let timer = sim.io();
        sim.spawn(async move {
            let mut session = Session::new(&db);
            session.execute_sql("BEGIN;").await.unwrap();
            session.execute_sql(&format!("INSERT INTO t (id) VALUES ({id});")).await.unwrap();
            timer.sleep(3).await.unwrap();
            session.execute_sql(if id % 2 == 0 { "ROLLBACK;" } else { "COMMIT;" }).await.unwrap();
            session.close().await.unwrap();
        });
    }
    let timer = sim.io();
    sim.spawn(async move {
        for _ in 0..2 {
            timer.sleep(6).await.unwrap();
            db.checkpoint().await.unwrap();
        }
    });
    sim.drain(LIMIT).unwrap();
    let expected: Vec<_> = [0, 1, 3, 5].into_iter().map(|n| vec![Value::Integer(n)]).collect();
    assert_eq!(recovered_rows(sim.restart(seed)), expected, "seed {seed}");
    sim.trace().to_vec()
}

#[test]
fn sql_clients_checkpoints_and_rollback_replay_the_same_schedule() {
    let first = workload(1);
    assert_eq!(first, workload(1));
    for seed in 2..10 {
        assert_ne!(first, workload(seed));
    }
}

#[test]
fn power_cut_before_and_after_commit_barrier() {
    let mut sim = Simulation::new(13);
    let db = setup(&mut sim);
    sim.spawn(async move {
        let mut session = Session::new(&db);
        session.execute_sql("INSERT INTO t (id) VALUES (1);").await.unwrap();
        session.close().await.unwrap();
    });
    let mut before = None;
    let mut after = None;
    while let Some(event) = sim.step().unwrap() {
        match event {
            Event::Io { operation: Operation::Write, .. } => before = Some(sim.restart(7)),
            Event::Io { operation: Operation::Sync, .. } => after = Some(sim.restart(7)),
            _ => {}
        }
    }
    assert_eq!(recovered_rows(before.unwrap()), vec![vec![Value::Integer(0)]]);
    assert_eq!(
        recovered_rows(after.unwrap()),
        vec![vec![Value::Integer(0)], vec![Value::Integer(1)]]
    );
}

#[test]
fn torn_wal_tail_does_not_publish_a_failed_insert() {
    let mut sim = Simulation::new(43);
    let db = setup(&mut sim);
    sim.inject(Fault::TearWrite(17));
    sim.spawn(async move {
        let mut session = Session::new(&db);
        assert!(session.execute_sql("INSERT INTO t (id) VALUES (1);").await.is_err());
        let _ = session.close().await;
    });
    let mut cut = None;
    while let Some(event) = sim.step().unwrap() {
        if matches!(event, Event::Io { fault: Some(Fault::TearWrite(17)), .. }) {
            // Cut before the owner can retry its pending commit on close.
            cut = Some(sim.restart(4));
        }
    }
    assert_eq!(recovered_rows(cut.unwrap()), vec![vec![Value::Integer(0)]]);
    // The original timeline does finish the uncertain commit.
    assert_eq!(
        recovered_rows(sim.restart(4)),
        vec![vec![Value::Integer(0)], vec![Value::Integer(1)]]
    );
}

#[test]
fn checkpoint_publication_survives_every_durability_boundary() {
    let mut sim = Simulation::new(99);
    let db = setup(&mut sim);
    let writer = Rc::clone(&db);
    sim.execute(LIMIT, async move {
        let mut session = Session::new(&writer);
        session.execute_sql("INSERT INTO t (id) VALUES (2);").await.unwrap();
        session.close().await.unwrap();
    })
    .unwrap();
    sim.spawn(async move {
        db.checkpoint().await.unwrap();
    });
    let mut cuts = Vec::new();
    while let Some(event) = sim.step().unwrap() {
        if let Event::Io {
            operation: Operation::Sync | Operation::Rename | Operation::SyncParent,
            ..
        } = event
        {
            cuts.push(sim.restart(77));
        }
    }
    assert!(cuts.len() >= 5);
    for cut in cuts {
        assert_eq!(recovered_rows(cut), vec![vec![Value::Integer(0)], vec![Value::Integer(2)]]);
    }
}

#[test]
fn cold_page_loads_are_shared_and_failed_reservations_reusable() {
    let mut sim = Simulation::new(1);
    let io = sim.io();
    let root = sim
        .execute(LIMIT, async move {
            let storage = Storage::open_with_io(
                io,
                "cold",
                StorageOptions { cache_frames: 4 },
                OpenMode::CreateNew,
            )
            .await
            .unwrap();
            let root = storage.write(databas::storage::Transaction::create_tree).await.unwrap();
            storage.write(async |tx| tx.insert(root, b"k", b"data").await).await.unwrap();
            storage.checkpoint().await.unwrap();
            root
        })
        .unwrap();
    let io = sim.io();
    let storage = sim
        .execute(LIMIT, async move {
            Storage::open_with_io(
                io,
                "cold",
                StorageOptions { cache_frames: 4 },
                OpenMode::Existing,
            )
            .await
            .unwrap()
        })
        .unwrap();
    sim.inject(Fault::Fail(Operation::Read, io::ErrorKind::Other));
    let first = storage.clone();
    sim.execute(LIMIT, async move { assert!(first.tree(root).await.is_err()) }).unwrap();
    let start = sim.trace().len();
    for _ in 0..16 {
        let handle = storage.clone();
        sim.spawn(async move {
            assert_eq!(
                handle.tree(root).await.unwrap().get(b"k").await.unwrap().unwrap().value(),
                b"data"
            )
        });
    }
    sim.drain(LIMIT).unwrap();
    let reads = sim.trace()[start..]
        .iter()
        .filter(|e| matches!(e, Event::Io { operation: Operation::Read, .. }))
        .count();
    assert_eq!(reads, 1);
}

#[cfg(panic = "unwind")]
#[test]
fn abandoning_a_driver_with_suspended_writers_does_not_wait_on_its_own_tasks() {
    let mut sim = Simulation::new(89);
    let db = setup(&mut sim);
    for id in 1..=4 {
        let db = Rc::clone(&db);
        sim.spawn(async move {
            let mut session = Session::new(&db);
            let _ = session.execute_sql(&format!("INSERT INTO t (id) VALUES ({id});")).await;
            let _ = session.close().await;
        });
    }
    while let Some(event) = sim.step().unwrap() {
        if matches!(event, Event::Io { operation: Operation::Write, .. }) {
            break;
        }
    }
    let recovered = sim.restart(12);
    drop(sim);
    assert_eq!(recovered_rows(recovered), vec![vec![Value::Integer(0)]]);
}

#[test]
fn bounded_execution_and_injected_open_failure() {
    let mut sim = Simulation::new(12);
    let io = sim.io();
    sim.inject(Fault::Fail(Operation::Open, io::ErrorKind::PermissionDenied));
    sim.spawn(async move {
        assert!(
            Storage::open_with_io(
                io,
                "db",
                StorageOptions { cache_frames: 4 },
                OpenMode::CreateNew
            )
            .await
            .is_err()
        );
    });
    assert!(matches!(sim.drain(1), Err(SimulationError::Limit { step: 1, seed: 12 })));
    sim.drain(100).unwrap();
    assert!(
        sim.trace().iter().any(|e| matches!(e, Event::Io { fault: Some(Fault::Fail(..)), .. }))
    );
}
