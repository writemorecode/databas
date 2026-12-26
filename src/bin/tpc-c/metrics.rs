use std::borrow::Cow;
use std::collections::BTreeMap;
use std::time::Duration;

use databas::relational::{Database, LockMode, TableId, TableLockStats};

use super::{BenchError, Kind, Outcome, Result};

// Sixteen buckets per power of two bound memory regardless of run length.
// Report each selected bucket's upper edge, not a purported exact percentile.
const BINS: usize = 64 * 16;

struct Latency {
    bins: [u64; BINS],
    samples: u64,
}

impl Default for Latency {
    fn default() -> Self {
        Self { bins: [0; BINS], samples: 0 }
    }
}

impl Latency {
    fn record(&mut self, duration: Duration) {
        let ns = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX).max(1);
        let exponent = ns.ilog2();
        let shift = exponent.saturating_sub(4);
        let offset = (ns - (1 << exponent)) >> shift;
        let bucket = usize::try_from(u64::from(exponent) * 16 + offset).unwrap_or_default();
        self.bins[bucket] += 1;
        self.samples += 1;
    }

    fn merge(&mut self, other: &Self) {
        for (total, count) in self.bins.iter_mut().zip(&other.bins) {
            *total += count;
        }
        self.samples += other.samples;
    }

    fn percentile(&self, percentile: u64) -> Option<Duration> {
        if self.samples == 0 {
            return None;
        }
        let mut rank = (self.samples * percentile).div_ceil(100);
        for (bucket, count) in self.bins.iter().enumerate() {
            if rank <= *count {
                let exponent = bucket / 16;
                let shift = exponent.saturating_sub(4);
                let lower = 1u64 << exponent;
                let offset = (((bucket as u64 % 16) + 1) << shift) - 1;
                return Some(Duration::from_nanos(lower + offset));
            }
            rank -= count;
        }
        None
    }
}

#[derive(Default)]
pub struct Profile {
    committed: u64,
    expected_rollbacks: u64,
    pub deadlocks: u64,
    pub late: u64,
    deliveries_with_skips: u64,
    skipped_districts: u64,
    latency: Latency,
}

impl Profile {
    pub fn record(&mut self, outcome: Outcome, elapsed: Duration) {
        self.latency.record(elapsed);
        match outcome {
            Outcome::Committed => self.committed += 1,
            Outcome::ExpectedRollback => self.expected_rollbacks += 1,
            Outcome::Delivered { skipped } => {
                self.committed += 1;
                self.deliveries_with_skips += u64::from(skipped > 0);
                self.skipped_districts += u64::from(skipped);
            }
        }
    }

    pub fn merge(&mut self, other: &Self) {
        self.committed += other.committed;
        self.expected_rollbacks += other.expected_rollbacks;
        self.deadlocks += other.deadlocks;
        self.late += other.late;
        self.deliveries_with_skips += other.deliveries_with_skips;
        self.skipped_districts += other.skipped_districts;
        self.latency.merge(&other.latency);
    }

    fn completed(&self) -> u64 {
        self.committed + self.expected_rollbacks
    }
}

pub fn print(profiles: &[Profile; Kind::COUNT], elapsed: Duration, drain: Duration) {
    let completed = profiles.iter().map(Profile::completed).sum::<u64>();
    let new_order = &profiles[Kind::NewOrder.index()];
    let delivery = &profiles[Kind::Delivery.index()];
    let minutes = elapsed.as_secs_f64() / 60.0;
    println!(
        "\nMeasured {:.3}s; drained for {:.3}s (excluded)",
        elapsed.as_secs_f64(),
        drain.as_secs_f64()
    );
    println!("Completed: {completed} ({:.1}/s)", (completed as f64) / elapsed.as_secs_f64());
    println!(
        "New-Order/min: {:.1} completed, {:.1} committed (not tpmC)",
        (new_order.completed() as f64) / minutes,
        (new_order.committed as f64) / minutes
    );
    let attempts = completed + profiles.iter().map(|p| p.deadlocks).sum::<u64>();
    println!(
        "\n{:12} {:>10} {:>8} {:>8} {:>8} {:>8} {:>9} {:>9} {:>9}",
        "Profile",
        "Attempts",
        "Mix %",
        "Commit",
        "Rollback",
        "Deadlock",
        "p50 ms",
        "p95 ms",
        "p99 ms"
    );
    for (kind, profile) in Kind::ALL.into_iter().zip(profiles) {
        let profile_attempts = profile.completed() + profile.deadlocks;
        let mix =
            if attempts == 0 { 0.0 } else { (profile_attempts as f64) / (attempts as f64) * 100.0 };
        println!(
            "{:12} {:10} {:8.2} {:8} {:8} {:8} {:>9} {:>9} {:>9}",
            kind.label(),
            profile_attempts,
            mix,
            profile.committed,
            profile.expected_rollbacks,
            profile.deadlocks,
            millis(&profile.latency, 50),
            millis(&profile.latency, 95),
            millis(&profile.latency, 99)
        );
    }
    let late = profiles.iter().map(|p| p.late).sum::<u64>();
    println!(
        "\nExcluded {late} attempts that finished after the window. Latency is for completed requests only."
    );
    println!(
        "Delivery: {} requests with skips, {} districts skipped",
        delivery.deliveries_with_skips, delivery.skipped_districts
    );
}

pub fn print_lock_stats(db: &Database, stats: &[TableLockStats]) -> Result<()> {
    println!("\nLogical lock stats (measurement including drain; warm-up excluded)");
    println!("Waits count blocked acquisitions that obtained the lock; deadlocks did not sleep.");
    if stats.is_empty() {
        println!("No waits or deadlocks recorded.");
        return Ok(());
    }

    let mut names = BTreeMap::<TableId, String>::new();
    for name in [
        "warehouse",
        "district",
        "customer",
        "history",
        "item",
        "stock",
        "orders",
        "new_order",
        "order_line",
    ] {
        let schema =
            futures::executor::block_on(db.table_schema_by_name(name)).map_err(|error| {
                BenchError::new(format!("resolve table {name} for lock stats: {error}"))
            })?;
        names.insert(schema.table_id.into(), schema.name);
    }
    println!(
        "{:12} {:12} {:10} {:8} {:>10} {:>14} {:>12} {:>10}",
        "Table",
        "Resource",
        "Requested",
        "Kind",
        "Waits",
        "Total wait ms",
        "Max wait ms",
        "Deadlocks"
    );
    for row in stats {
        let name = names.get(&row.table_id).map_or_else(
            || Cow::Owned(format!("{:?}", row.table_id)),
            |name| Cow::Borrowed(name.as_str()),
        );
        let requested = match row.requested {
            LockMode::Shared => "Shared",
            LockMode::Exclusive => "Exclusive",
        };
        println!(
            "{name:12} {:12} {requested:10} {:8} {:10} {:14.3} {:12.3} {:10}",
            format!("{:?}", row.resource),
            if row.upgrade { "upgrade" } else { "fresh" },
            row.waits,
            row.total_wait.as_secs_f64() * 1000.0,
            row.max_wait.as_secs_f64() * 1000.0,
            row.deadlocks
        );
    }
    Ok(())
}

fn millis(latency: &Latency, percentile: u64) -> String {
    latency
        .percentile(percentile)
        .map_or_else(|| "-".to_owned(), |d| format!("{:.3}", d.as_secs_f64() * 1000.0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_merge_worker_samples_and_round_up_to_bucket_edge() {
        let mut first = Latency::default();
        assert_eq!(first.percentile(50), None);
        first.record(Duration::from_nanos(5));
        first.record(Duration::from_nanos(12));
        let mut second = Latency::default();
        second.record(Duration::from_nanos(64));
        second.record(Duration::from_nanos(68));
        first.merge(&second);
        assert_eq!(first.percentile(50), Some(Duration::from_nanos(12)));
        assert_eq!(first.percentile(95), Some(Duration::from_nanos(71)));
    }
}
