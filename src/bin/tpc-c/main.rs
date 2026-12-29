//! In-process, TPC-C-derived stress benchmark.

use std::ffi::OsString;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use databas::relational::Database;
use databas::session::Session;

mod load;
mod metrics;
mod run;
mod sql;
mod workload;

const USAGE: &str = "Usage:\n  tpc-c load PATH [--warehouses N] [--seed N] [--smoke]\n  tpc-c run PATH [--threads N] [--seconds N] [--warmup-seconds N] [--seed N] [--lock-stats]";
const DEFAULT_SEED: u64 = 42;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ErrorKind {
    Deadlock,
    Inactive,
    Other,
}

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
struct BenchError {
    kind: ErrorKind,
    message: String,
}

impl BenchError {
    fn new(message: impl Into<String>) -> Self {
        Self { kind: ErrorKind::Other, message: message.into() }
    }

    fn is_deadlock(&self) -> bool {
        self.kind == ErrorKind::Deadlock
    }
}

type Result<T> = std::result::Result<T, BenchError>;

#[derive(Clone, Copy)]
enum Kind {
    NewOrder,
    Payment,
    OrderStatus,
    Delivery,
    StockLevel,
}

impl Kind {
    const ALL: [Self; 5] =
        [Self::NewOrder, Self::Payment, Self::OrderStatus, Self::Delivery, Self::StockLevel];
    const COUNT: usize = Self::ALL.len();

    const fn index(self) -> usize {
        self as usize
    }

    const fn label(self) -> &'static str {
        match self {
            Self::NewOrder => "New-Order",
            Self::Payment => "Payment",
            Self::OrderStatus => "Order-Status",
            Self::Delivery => "Delivery",
            Self::StockLevel => "Stock-Level",
        }
    }
}

#[derive(Clone, Copy)]
enum Outcome {
    Committed,
    ExpectedRollback,
    Delivered { skipped: u32 },
}

#[derive(Clone, Copy)]
struct Scale {
    warehouses: i32,
    districts: i32,
    customers: i32,
    items: i32,
    initial_orders: i32,
    pending_orders: i32,
}

impl Scale {
    fn new(warehouses: i32, smoke: bool) -> Self {
        if smoke {
            Self {
                warehouses,
                districts: 2,
                customers: 32,
                items: 100,
                initial_orders: 32,
                pending_orders: 12,
            }
        } else {
            Self {
                warehouses,
                districts: 10,
                customers: 3000,
                items: 100_000,
                initial_orders: 3000,
                pending_orders: 900,
            }
        }
    }
}

/// SplitMix64; keep input streams stable across builds and independent of system RNGs.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let z = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn int(&mut self, min: i32, max: i32) -> i32 {
        let width = i32::abs_diff(max, min) + 1;
        let width = u64::from(width);
        let cutoff = width.wrapping_neg() % width;
        loop {
            let bits = self.next();
            if bits >= cutoff {
                // The remainder fits the width of the workload's positive i32 ID ranges.
                return min + i32::try_from(bits % width).unwrap_or_default();
            }
        }
    }

    fn nurand(&mut self, a: i32, min: i32, max: i32) -> i32 {
        let c = match a {
            255 => 157,
            1023 => 259,
            _ => 7911,
        };
        (((self.int(0, a) | self.int(min, max)) + c) % (max - min + 1)) + min
    }
}

fn last_name(number: i32) -> String {
    const SYLLABLES: [&str; 10] =
        ["BAR", "OUGHT", "ABLE", "PRI", "PRES", "ESE", "ANTI", "CALLY", "ATION", "EING"];
    [number / 100, number / 10 % 10, number % 10]
        .into_iter()
        .filter_map(|digit| usize::try_from(digit).ok().and_then(|i| SYLLABLES.get(i)))
        .copied()
        .collect()
}

fn number<T: std::str::FromStr>(
    args: &mut impl Iterator<Item = OsString>,
    flag: &str,
) -> Result<T> {
    args.next()
        .and_then(|value| value.to_str()?.parse().ok())
        .ok_or_else(|| BenchError::new(format!("{flag} requires a number")))
}

fn main() -> ExitCode {
    match command() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("tpc-c: {error}");
            ExitCode::FAILURE
        }
    }
}

fn command() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let action = args.next();
    let action = action.as_deref().and_then(|arg| arg.to_str());
    if matches!(action, Some("--help" | "-h")) {
        println!("{USAGE}");
        return Ok(());
    }
    let path = PathBuf::from(args.next().ok_or_else(|| BenchError::new(USAGE))?);
    match action {
        Some("load") => load_command(&path, args),
        Some("run") => run_command(&path, args),
        _ => Err(BenchError::new(USAGE)),
    }
}

fn load_command(path: &std::path::Path, mut args: impl Iterator<Item = OsString>) -> Result<()> {
    let mut warehouses = 1;
    let mut seed = DEFAULT_SEED;
    let mut smoke = false;
    while let Some(flag) = args.next() {
        match flag.to_str() {
            Some("--warehouses") => warehouses = number(&mut args, "--warehouses")?,
            Some("--seed") => seed = number(&mut args, "--seed")?,
            Some("--smoke") => smoke = true,
            _ => return Err(BenchError::new(format!("unexpected load option: {flag:?}\n{USAGE}"))),
        }
    }
    if warehouses < 1 {
        return Err(BenchError::new("--warehouses must be positive"));
    }
    let started = Instant::now();
    let db = futures::executor::block_on(Database::create(path))
        .map_err(|error| BenchError::new(format!("create {}: {error}", path.display())))?;
    let mut session = Session::new(&db);
    load::load(&mut session, Scale::new(warehouses, smoke), &mut Rng(seed))?;
    futures::executor::block_on(session.close())
        .map_err(|error| BenchError::new(format!("close loader session: {error}")))?;
    futures::executor::block_on(db.checkpoint())
        .map_err(|error| BenchError::new(format!("checkpoint loaded database: {error}")))?;
    println!(
        "loaded {} ({warehouses} warehouses; seed {seed}) in {:.2}s",
        path.display(),
        started.elapsed().as_secs_f64()
    );
    Ok(())
}

fn run_command(path: &std::path::Path, mut args: impl Iterator<Item = OsString>) -> Result<()> {
    let mut options = run::Options {
        threads: 1,
        warmup: Duration::from_secs(5),
        duration: Duration::from_secs(30),
        seed: DEFAULT_SEED,
        lock_stats: false,
    };
    while let Some(flag) = args.next() {
        match flag.to_str() {
            Some("--threads") => options.threads = number(&mut args, "--threads")?,
            Some("--seconds") => {
                options.duration = Duration::from_secs(number(&mut args, "--seconds")?)
            }
            Some("--warmup-seconds") => {
                options.warmup = Duration::from_secs(number(&mut args, "--warmup-seconds")?)
            }
            Some("--seed") => options.seed = number(&mut args, "--seed")?,
            Some("--lock-stats") => options.lock_stats = true,
            _ => return Err(BenchError::new(format!("unexpected run option: {flag:?}\n{USAGE}"))),
        }
    }
    if options.threads < 1 || options.duration.is_zero() {
        return Err(BenchError::new("--threads and --seconds must be positive"));
    }
    run::run(path, &options)
}
