use std::path::Path;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use databas::relational::{Database, Value};
use databas::session::Session;

use super::metrics::{self, Profile};
use super::{BenchError, Kind, Result, Rng, Scale, sql, workload};

pub struct Options {
    pub threads: i32,
    pub warmup: Duration,
    pub duration: Duration,
    pub seed: u64,
    pub lock_stats: bool,
}

pub fn run(path: &Path, options: &Options) -> Result<()> {
    let db = futures::executor::block_on(Database::open(path))
        .map_err(|error| BenchError::new(format!("open {}: {error}", path.display())))?;
    let scale = scale(&db)?;
    println!("TPC-C-derived in-process stress (unpaced; synchronous Delivery)");
    println!(
        "Database: {} | warehouses: {} | items: {} | threads: {} | seed: {}",
        path.display(),
        scale.warehouses,
        scale.items,
        options.threads,
        options.seed
    );
    if options.threads < scale.warehouses {
        println!(
            "Note: some warehouses have no home worker; remote transactions can still reach them."
        );
    }
    if !options.warmup.is_zero() {
        println!("Warming up for {}s (excluded)", options.warmup.as_secs());
        let warmup =
            phase(&db, scale, options, options.warmup, options.seed ^ 0x4535_93cd_df49_c1f5)?;
        if let Some(error) = warmup.failure {
            return Err(BenchError::new(format!("warm-up failed: {error}")));
        }
    }
    println!("Measuring for {}s", options.duration.as_secs());
    if options.lock_stats {
        db.start_table_lock_stats()
            .map_err(|error| BenchError::new(format!("enable logical lock stats: {error}")))?;
    }
    let measured = phase(&db, scale, options, options.duration, options.seed)?;
    if let Some(error) = measured.failure {
        return Err(BenchError::new(format!(
            "measurement aborted (no throughput result): {error}"
        )));
    }
    metrics::print(&measured.profiles, options.duration, measured.drain);
    if options.lock_stats {
        let stats = db
            .take_table_lock_stats()
            .map_err(|error| BenchError::new(format!("collect logical lock stats: {error}")))?;
        metrics::print_lock_stats(&db, &stats)?;
    }
    Ok(())
}

fn scale(db: &Database) -> Result<Scale> {
    let mut session = Session::new(db);
    let warehouses =
        highest_id(&mut session, "SELECT w_id FROM warehouse ORDER BY w_id DESC LIMIT 1;")?;
    let items = highest_id(&mut session, "SELECT i_id FROM item ORDER BY i_id DESC LIMIT 1;")?;
    [false, true]
        .into_iter()
        .map(|smoke| Scale::new(warehouses, smoke))
        .find(|scale| scale.items == items)
        .ok_or_else(|| {
            BenchError::new("unrecognized item catalog size; use a database made by tpc-c load")
        })
}

fn highest_id(session: &mut Session<'_>, query: &str) -> Result<i32> {
    let rows = sql::rows(session, query, &[])?;
    if let [row] = rows.as_slice()
        && let [Value::Integer(id)] = row.as_slice()
        && *id > 0
    {
        Ok(*id)
    } else {
        Err(BenchError::new(format!("expected a positive ID from {query}")))
    }
}

struct Phase {
    profiles: [Profile; Kind::COUNT],
    failure: Option<BenchError>,
    drain: Duration,
}

fn phase(
    db: &Database,
    scale: Scale,
    options: &Options,
    duration: Duration,
    seed: u64,
) -> Result<Phase> {
    let deadline = OnceLock::<Option<Instant>>::new();
    let stop = AtomicBool::new(false);
    thread::scope(|scope| {
        let (ready_tx, ready_rx) = mpsc::channel();
        let mut threads = Vec::new();
        for id in 0..options.threads {
            let deadline = &deadline;
            let stop = &stop;
            let ready_tx = ready_tx.clone();
            let handle =
                thread::Builder::new().name(format!("tpcc-{id}")).spawn_scoped(scope, move || {
                    let mut session = Session::new(db);
                    let seed = seed.wrapping_add(u64::try_from(id).unwrap_or_default());
                    let mut rng = Rng(seed);
                    let mut deck = Deck::new();
                    let mut profiles: [Profile; Kind::COUNT] =
                        std::array::from_fn(|_| Profile::default());
                    let _ = ready_tx.send(());
                    drop(ready_tx);
                    let end = (*deadline.wait())?;
                    let home = id % scale.warehouses + 1;
                    let stock_district = (id / scale.warehouses) % scale.districts + 1;
                    let mut failure = None;
                    while !stop.load(Ordering::Relaxed) {
                        let started = Instant::now();
                        if started >= end {
                            break;
                        }
                        let kind = deck.next(&mut rng);
                        let outcome = workload::run(
                            &mut session,
                            &mut rng,
                            scale,
                            home,
                            stock_district,
                            kind,
                        );
                        let finished = Instant::now();
                        let profile = &mut profiles[kind.index()];
                        if finished > end {
                            profile.late += 1;
                        }
                        match outcome {
                            Ok(outcome) if finished <= end => {
                                profile.record(outcome, finished.duration_since(started))
                            }
                            Ok(_) => {}
                            Err(error) if error.is_deadlock() => {
                                if finished <= end {
                                    profile.deadlocks += 1;
                                }
                            }
                            Err(error) => {
                                stop.store(true, Ordering::Relaxed);
                                failure = Some(BenchError::new(format!(
                                    "worker {id}, {}: {error}",
                                    kind.label()
                                )));
                                break;
                            }
                        }
                    }
                    if let Err(error) = futures::executor::block_on(session.close()) {
                        stop.store(true, Ordering::Relaxed);
                        failure = Some(BenchError::new(format!("close worker {id}: {error}")));
                    }
                    Some((profiles, failure))
                });
            match handle {
                Ok(handle) => threads.push(handle),
                Err(error) => {
                    let _ = deadline.set(None);
                    return Err(BenchError::new(format!("spawn worker {id}: {error}")));
                }
            }
        }
        drop(ready_tx);
        for _ in &threads {
            if ready_rx.recv().is_err() {
                let _ = deadline.set(None);
                return Err(BenchError::new("a worker exited before measurement started"));
            }
        }
        let end = Instant::now().checked_add(duration);
        let _ = deadline.set(end);
        let end = end.ok_or_else(|| BenchError::new("measurement duration is too long"))?;
        let mut phase = Phase {
            profiles: std::array::from_fn(|_| Profile::default()),
            failure: None,
            drain: Duration::ZERO,
        };
        for worker in threads {
            let (profiles, failure) = worker
                .join()
                .map_err(|_panic| BenchError::new("worker panicked"))?
                .ok_or_else(|| BenchError::new("worker did not run"))?;
            for (total, worker) in phase.profiles.iter_mut().zip(&profiles) {
                total.merge(worker);
            }
            phase.failure = phase.failure.or(failure);
        }
        phase.drain = Instant::now().saturating_duration_since(end);
        Ok(phase)
    })
}

// One independently shuffled set per worker. No sleeping or client throttling.
struct Deck {
    cards: [Kind; 23],
    next: usize,
}

impl Deck {
    fn new() -> Self {
        let mut cards = [Kind::NewOrder; 23];
        cards[10..20].fill(Kind::Payment);
        cards[20..].copy_from_slice(&[Kind::OrderStatus, Kind::Delivery, Kind::StockLevel]);
        Self { cards, next: cards.len() }
    }

    fn next(&mut self, rng: &mut Rng) -> Kind {
        if self.next == self.cards.len() {
            for i in (1..23).rev() {
                let j = usize::try_from(rng.int(0, i)).unwrap_or_default();
                self.cards.swap(usize::try_from(i).unwrap_or_default(), j);
            }
            self.next = 0;
        }
        let card = self.cards[self.next];
        self.next += 1;
        card
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_worker_deck_has_the_configured_mix() {
        let mut deck = Deck::new();
        let mut rng = Rng(42);
        for _ in 0..2 {
            let mut counts = [0; Kind::COUNT];
            for _ in 0..23 {
                counts[deck.next(&mut rng).index()] += 1;
            }
            assert_eq!(counts, [10, 10, 1, 1, 1]);
        }
    }
}
