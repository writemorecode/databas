//! Seeded, single-threaded SQL correctness campaigns. See `dst --help`.
mod bank;

use std::{cell::Cell, env, process::ExitCode, rc::Rc};

use databas::{
    relational::{Database, RelationalError},
    storage::{
        Storage, StorageOptions,
        io::OpenMode,
        simulation::{Event, Fault, Operation, Random, Simulation, SimulationError},
    },
};
use thiserror::Error;

use bank::Bank;

const HELP: &str =
    "dst [--seed 1] [--runs 1] [--clients 4] [--operations 24] [--fault crash|tear|none]

Run consecutive seeds, stopping on the first failure. Default fault: crash.
Use 1..16 clients and at least one operation per client (4096 operations total max).
crash: cut power after a sync; tear: persist a write prefix then cut power;
none: uninterrupted traffic. All modes verify live and restarted state.
Replay a single run with the printed arguments on the same revision.";

#[derive(Debug, Error)]
enum Error {
    #[error("{0}\n{HELP}")]
    Usage(String),
    #[error(transparent)]
    Scheduler(#[from] SimulationError),
    #[error(transparent)]
    Database(#[from] RelationalError),

    #[error(transparent)]
    Bank(#[from] bank::Error),
    #[error("traffic ended before the requested fault fired")]
    MissedFault,
    #[error("traffic exceeded {LIMIT} events")]
    Limit,
}

type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Crash,
    Tear,
    None,
}

#[derive(Clone, Copy)]
struct Config {
    seed: u64,
    clients: usize,
    operations: usize,
    mode: Mode,
}

impl Default for Config {
    fn default() -> Self {
        Self { seed: 1, clients: 4, operations: 24, mode: Mode::Crash }
    }
}

fn parse(mut args: impl Iterator<Item = String>) -> Result<(Config, u64)> {
    let mut config = Config::default();
    let mut runs = 1;
    while let Some(flag) = args.next() {
        let value = args.next().ok_or_else(|| Error::Usage(format!("missing value for {flag}")))?;
        let invalid = || Error::Usage(format!("invalid argument: {flag} {value}"));
        match flag.as_str() {
            "--seed" => config.seed = value.parse().map_err(|_e| invalid())?,
            "--runs" => runs = value.parse().map_err(|_e| invalid())?,
            "--clients" => config.clients = value.parse().map_err(|_e| invalid())?,
            "--operations" => config.operations = value.parse().map_err(|_e| invalid())?,
            "--fault" => {
                config.mode = match value.as_str() {
                    "crash" => Mode::Crash,
                    "tear" => Mode::Tear,
                    "none" => Mode::None,
                    _ => return Err(invalid()),
                }
            }
            _ => return Err(invalid()),
        }
    }
    if !(1..=16).contains(&config.clients)
        || !(1..=4096 / config.clients).contains(&config.operations)
        || runs == 0
        || config.seed.checked_add(runs - 1).is_none()
    {
        return Err(Error::Usage(
            "expected 1..16 clients, 1..4096 total operations and a nonempty u64 seed range".into(),
        ));
    }
    Ok((config, runs))
}

fn main() -> ExitCode {
    if env::args().skip(1).any(|a| a == "--help" || a == "-h") {
        println!("{HELP}");
        return ExitCode::SUCCESS;
    }
    let (config, runs) = match parse(env::args().skip(1)) {
        Ok(args) => args,
        Err(error) => {
            eprintln!("{error}");
            return ExitCode::FAILURE;
        }
    };
    for offset in 0..runs {
        let config = Config { seed: config.seed + offset, ..config };
        let mode = match config.mode {
            Mode::Crash => "crash",
            Mode::Tear => "tear",
            Mode::None => "none",
        };
        // Print before starting, including in abort-on-panic builds.
        eprintln!(
            "dst --seed {} --clients {} --operations {} --fault {mode}",
            config.seed, config.clients, config.operations
        );
        match run(config) {
            Ok(report) => {
                let cut = report.cut.map_or_else(
                    || "none".into(),
                    |(step, event)| format!("event {step} {event:?}"),
                );
                println!(
                    "PASS seed={} events={} {} cut={cut}",
                    config.seed, report.events, report.outcomes
                );
            }
            Err(error) => {
                eprintln!("FAIL seed={}: {error}", config.seed);
                return ExitCode::FAILURE;
            }
        }
    }
    ExitCode::SUCCESS
}

#[derive(Debug, PartialEq, Eq)]
struct Report {
    events: usize,
    cut: Option<(usize, Event)>,
    outcomes: bank::Counts,
}

// Setup, verification and recovery have their own bounded drains. A broken
// workload must not be able to keep the scheduler busy forever either.
const LIMIT: usize = 1_000_000;

fn open(sim: &mut Simulation, mode: OpenMode) -> Result<Rc<Database>> {
    let io = sim.io();
    sim.execute(LIMIT, async move {
        let storage =
            Storage::open_with_io(io, "bank.db", StorageOptions { cache_frames: 16 }, mode)
                .await
                .map_err(RelationalError::from)?;
        let db = Database::from_storage(storage).await?;
        if matches!(mode, OpenMode::CreateNew) {
            bank::initialize(&db).await?;
            db.checkpoint().await?;
        }
        Ok(Rc::new(db))
    })?
}

fn verify(sim: &mut Simulation, db: &Rc<Database>, bank: &Rc<Bank>) -> Result<()> {
    let db = db.clone();
    let bank = bank.clone();
    sim.execute(LIMIT, async move { bank.verify(&db).await })??;
    Ok(())
}

fn run(config: Config) -> Result<Report> {
    let mut seeds = Random::new(config.seed);
    let mut sim = Simulation::new(seeds.next_u64());
    let mut faults = Random::new(seeds.next_u64());
    let bank = Rc::new(Bank::new(config.clients, config.operations, &mut seeds));
    let mut db = open(&mut sim, OpenMode::CreateNew)?;
    let mut cut = None;
    if config.mode != Mode::None {
        let event =
            traffic(&mut sim, &db, &bank, config.mode, &mut faults)?.ok_or(Error::MissedFault)?;
        cut = Some((sim.trace().len(), event));
        // Fork before any woken task can acknowledge or retry the operation.
        // Neither SQL session close nor a graceful flush belongs on this path.
        sim = sim.restart(seeds.next_u64());
        db = open(&mut sim, OpenMode::Existing)?;
        verify(&mut sim, &db, &bank)?;
    }
    traffic(&mut sim, &db, &bank, Mode::None, &mut faults)?;
    let outcomes = bank.counts()?;
    // Capture first: even the verification SELECTs may commit and sync WAL.
    let mut restart = sim.restart(seeds.next_u64());
    verify(&mut sim, &db, &bank)?;
    let events = cut.map_or(0, |(step, _)| step) + sim.trace().len();

    let reopened = open(&mut restart, OpenMode::Existing)?;
    verify(&mut restart, &reopened, &bank)?;
    Ok(Report { events: events + restart.trace().len(), cut, outcomes })
}

fn traffic(
    sim: &mut Simulation,
    db: &Rc<Database>,
    bank: &Rc<Bank>,
    mode: Mode,
    faults: &mut Random,
) -> Result<Option<Event>> {
    let failure = Rc::new(Cell::new(None));
    for client in 0..bank.clients() {
        let (db, bank, failure, clock) = (db.clone(), bank.clone(), failure.clone(), sim.io());
        sim.spawn(async move {
            if let Err(error) = bank.client(client, &db, &clock).await {
                failure.set(Some(error.into()));
            }
        });
    }
    let db = db.clone();
    let clock = sim.io();
    let checkpoint_error = failure.clone();
    sim.spawn(async move {
        if let Err(error) = clock.sleep(50).await.map_err(RelationalError::from) {
            checkpoint_error.set(Some(error.into()));
        } else if let Err(error) = db.checkpoint().await {
            checkpoint_error.set(Some(error.into()));
        }
    });

    let total = bank.operations();
    let threshold = usize::try_from(faults.next_u64() % (total as u64 / 2 + 1)).unwrap_or_default();
    let mut armed = false;
    for _ in 0..LIMIT {
        if mode != Mode::None && !armed && bank.completed() >= threshold {
            armed = true;
            if mode == Mode::Tear {
                let prefix = usize::try_from(faults.next_u64() % 64).unwrap_or_default() + 1;
                sim.inject(Fault::TearWrite(prefix));
            }
        }
        let Some(event) = sim.step()? else { return Ok(None) };
        if let Some(error) = failure.take() {
            return Err(error);
        }
        if armed
            && matches!(
                (mode, event),
                (Mode::Crash, Event::Io { operation: Operation::Sync, .. })
                    | (Mode::Tear, Event::Io { fault: Some(Fault::TearWrite(_)), .. })
            )
        {
            return Ok(Some(event));
        }
    }
    Err(Error::Limit)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_includes_the_same_cut_and_outcomes() {
        let config = Config { seed: 43, clients: 3, operations: 8, mode: Mode::Tear };
        let first = run(config).unwrap();
        assert!(matches!(first.cut, Some((_, Event::Io { fault: Some(Fault::TearWrite(_)), .. }))));
        assert_eq!(first, run(config).unwrap());
    }

    #[test]
    fn power_cut_and_uninterrupted_traffic_both_verify_after_restart() {
        let config = Config { seed: 7, operations: 6, ..Config::default() };
        let crash = run(config).unwrap();
        assert!(matches!(crash.cut, Some((_, Event::Io { operation: Operation::Sync, .. }))));
        let healthy = run(Config { mode: Mode::None, ..config }).unwrap();
        assert!(healthy.cut.is_none());
    }

    #[test]
    fn rejects_invalid_bounds_and_overflowing_campaigns() {
        for args in [
            "--clients 0",
            "--operations 0",
            "--clients 16 --operations 4096",
            "--fault other",
            "--runs 0",
            "--seed 18446744073709551615 --runs 2",
        ] {
            assert!(parse(args.split_whitespace().map(str::to_owned)).is_err(), "{args}");
        }
    }
}
