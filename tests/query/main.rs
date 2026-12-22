//! Cargo test harness for query execution fixtures.

use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Instant;

mod execute;
mod fixture;

const USAGE: &str = "\
Usage: cargo test --test query -- [--disk] [--file PATH] [--list] [--exact] [CASE ...]

With --file, CASE arguments select exact names in that file. Otherwise, filters
match substrings of FILE::CASE, or full names with --exact.";

#[derive(Default)]
struct Options {
    file: Option<PathBuf>,
    filters: Vec<String>,
    exact: bool,
    list: bool,
    ignored: bool,
    disk: bool,
}

impl Options {
    fn parse() -> Result<Option<Self>, String> {
        let mut options = Self::default();
        let mut args = env::args_os().skip(1);
        while let Some(arg) = args.next() {
            let arg = arg.to_str().ok_or("test names and options must be UTF-8")?;
            match arg {
                "--help" | "-h" => return Ok(None),
                "--file" if options.file.is_none() => {
                    options.file = Some(args.next().ok_or("--file requires a path")?.into());
                }
                "--disk" => options.disk = true,
                "--list" => options.list = true,
                "--exact" => options.exact = true,
                "--ignored" => options.ignored = true,
                // Cargo nextest uses the libtest listing and execution protocol.
                "--format" if args.next().is_some_and(|format| format == "terse") => {}
                "--nocapture" | "--include-ignored" => {}
                option if option.starts_with('-') => {
                    return Err(format!("unsupported option {option}"));
                }
                filter => options.filters.push(filter.to_owned()),
            }
        }
        Ok(Some(options))
    }

    fn matches(&self, filter: &str, name: &str, id: &str) -> bool {
        if self.file.is_some() {
            filter == name
        } else if self.exact {
            filter == id
        } else {
            id.contains(filter)
        }
    }
}

struct TestFile {
    path: PathBuf,
    source: String,
}

fn test_paths(file: Option<&Path>) -> Result<Vec<PathBuf>, String> {
    if let Some(path) = file {
        return Ok(vec![path.to_owned()]);
    }

    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/query/cases");
    let paths = fs::read_dir(&dir)
        .and_then(|entries| {
            entries.map(|entry| entry.map(|entry| entry.path())).collect::<Result<Vec<_>, _>>()
        })
        .map_err(|error| format!("{}: {error}", dir.display()))?;
    let mut paths: Vec<_> = paths
        .into_iter()
        .filter(|path| path.extension().is_some_and(|extension| extension == "test"))
        .collect();
    paths.sort_unstable();
    if paths.is_empty() {
        return Err(format!("{}: no .test files found", dir.display()));
    }
    Ok(paths)
}

fn run(options: &Options) -> Result<bool, String> {
    if options.ignored {
        return Ok(true);
    }

    let files = test_paths(options.file.as_deref())?
        .into_iter()
        .map(|path| {
            let source = fs::read_to_string(&path)
                .map_err(|error| format!("{}: {error}", path.display()))?;
            Ok(TestFile { path, source })
        })
        .collect::<Result<Vec<_>, String>>()?;

    let mut seen_filters = vec![false; options.filters.len()];
    let mut selected = Vec::new();
    for file in &files {
        let filename = file.path.file_name().unwrap_or(file.path.as_os_str()).to_string_lossy();
        for case in fixture::parse(&file.path, &file.source)? {
            let id = format!("{filename}::{}", case.name);
            let mut include = options.filters.is_empty();
            for (filter, seen) in options.filters.iter().zip(&mut seen_filters) {
                if options.matches(filter, case.name, &id) {
                    include = true;
                    *seen = true;
                }
            }
            if include {
                selected.push((&file.path, case, id));
            }
        }
    }
    for (filter, seen) in options.filters.iter().zip(seen_filters) {
        if !seen {
            return Err(format!("no test case matches {filter:?}"));
        }
    }

    if options.list {
        for (_, _, id) in selected {
            println!("{id}: test");
        }
        return Ok(true);
    }

    let suite_start = Instant::now();
    let mut passed = 0;
    let mut failed = 0;
    for (path, case, id) in selected {
        let start = Instant::now();
        let result = execute::run(path, &case, options.disk);
        let elapsed = start.elapsed();
        match result {
            Ok(()) => {
                passed += 1;
                println!("PASS {id} ({elapsed:.3?})");
            }
            Err(error) => {
                failed += 1;
                println!("FAIL {id} ({elapsed:.3?})\n{error}");
            }
        }
    }
    println!("\n{passed} passed, {failed} failed ({:.3?} total)", suite_start.elapsed());
    Ok(failed == 0)
}

fn main() -> ExitCode {
    match Options::parse() {
        Ok(None) => {
            println!("{USAGE}");
            ExitCode::SUCCESS
        }
        Ok(Some(options)) => match run(&options) {
            Ok(true) => ExitCode::SUCCESS,
            Ok(false) => ExitCode::FAILURE,
            Err(error) => {
                eprintln!("{error}");
                ExitCode::from(2)
            }
        },
        Err(error) => {
            eprintln!("{error}\n\n{USAGE}");
            ExitCode::from(2)
        }
    }
}
