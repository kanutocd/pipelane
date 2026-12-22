//! Parse an access log once, `tee` it into three reports, and print them.
//! Run with `cargo run --example log_fanout [access.jsonl]`.
//!
//! A read error stops the run. A malformed record panics, as in the other log
//! examples.

// The shared module also serves the other log examples.
#[allow(dead_code)]
#[path = "support/logs.rs"]
mod logs;

use pipelane::{stream_batched, Branch};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufRead, BufReader};
use std::path::PathBuf;
use std::sync::Arc;

/// A record, or the read error that ends the run. Both are shared by every
/// branch, and `io::Error` cannot be cloned, so both sit behind an `Arc`.
type Item = Result<Arc<logs::Record>, Arc<io::Error>>;

/// What one branch says about one record.
enum Fact {
    Status(u64),
    Latency(String, f64),
    ServerError(String),
}

#[derive(Debug, Default, PartialEq)]
struct Latency {
    requests: u64,
    total_ms: f64,
    max_ms: f64,
}

#[derive(Debug, Default, PartialEq)]
struct Report {
    statuses: BTreeMap<u64, u64>,
    latency: BTreeMap<String, Latency>,
    server_errors: BTreeMap<String, u64>,
}

impl Report {
    fn add(mut self, fact: Fact) -> Self {
        match fact {
            Fact::Status(status) => *self.statuses.entry(status).or_default() += 1,
            Fact::Latency(path, ms) => {
                let latency = self.latency.entry(path).or_default();
                latency.requests += 1;
                latency.total_ms += ms;
                latency.max_ms = latency.max_ms.max(ms);
            }
            Fact::ServerError(path) => *self.server_errors.entry(path).or_default() += 1,
        }
        self
    }

    fn print(&self) {
        println!("status counts");
        for (status, count) in &self.statuses {
            println!("  {status}  {count}");
        }
        println!("latency by path (average, maximum)");
        for (path, latency) in &self.latency {
            let average = latency.total_ms / latency.requests as f64;
            println!("  {path:<16} {average:>7.1} ms {:>7.1} ms", latency.max_ms);
        }
        println!("server errors by path");
        for (path, count) in &self.server_errors {
            println!("  {path:<16} {count}");
        }
    }
}

fn fan_out<I>(lines: I) -> Result<Report, Arc<io::Error>>
where
    I: IntoIterator<Item = io::Result<String>> + Send + 'static,
    I::IntoIter: 'static,
{
    let branches: Vec<Branch<Item, Result<Fact, Arc<io::Error>>>> = vec![
        Box::new(|records| records.pipe(|item: Item| item.map(|r| Fact::Status(r.status)))),
        Box::new(|records| {
            records.pipe(|item: Item| item.map(|r| Fact::Latency(r.path.clone(), r.ms)))
        }),
        Box::new(|records| {
            records
                // Errors must pass the filter, or the run would not stop.
                .filter_pipe_n(1, |item: &Item| {
                    item.as_ref().map_or(true, |r| r.status >= 500)
                })
                .pipe(|item: Item| item.map(|r| Fact::ServerError(r.path.clone())))
        }),
    ];

    stream_batched(lines, 512)
        // Ordered, so each report sees records in file order.
        .pipe_ordered_n(4, |line: io::Result<String>| -> Item {
            line.map(|line| Arc::new(logs::parse_event(&line)))
                .map_err(Arc::new)
        })
        .tee(branches)
        .try_reduce(Report::default(), Report::add)
}

/// The same report from one serial pass, to check the pipeline against.
fn serial(lines: impl Iterator<Item = io::Result<String>>) -> io::Result<Report> {
    let mut report = Report::default();
    for line in lines {
        let record = logs::parse_event(&line?);
        report = report.add(Fact::Status(record.status));
        if record.status >= 500 {
            report = report.add(Fact::ServerError(record.path.clone()));
        }
        report = report.add(Fact::Latency(record.path, record.ms));
    }
    Ok(report)
}

fn main() -> io::Result<()> {
    let path = std::env::args_os().nth(1).map_or_else(
        || {
            PathBuf::from(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/examples/sample-access.jsonl"
            ))
        },
        PathBuf::from,
    );
    let lines = || File::open(&path).map(|file| BufReader::new(file).lines());

    let report = fan_out(lines()?).map_err(|error| io::Error::new(error.kind(), error))?;
    assert_eq!(report, serial(lines()?)?);
    report.print();
    Ok(())
}
