//! Produce a per-path report from JSONL records.
//! Run with `cargo run --release --example logreport [access.jsonl]`.

#[path = "support/logs.rs"]
mod logs;

use pipelane::stream_batched;
use std::fs::File;
use std::io::{self, BufRead, BufReader};
use std::path::Path;

fn aggregate_pipelined<I>(lines: I) -> logs::Stats
where
    I: IntoIterator<Item = String> + Send + 'static,
{
    stream_batched(lines, 512)
        .pipe_n(4, logs::parse_record)
        .reduce(logs::Stats::new(), |mut stats, record| {
            logs::add_record(&mut stats, record);
            stats
        })
}

fn report_file(path: &Path) -> io::Result<logs::Stats> {
    let serial = logs::aggregate(
        BufReader::new(File::open(path)?)
            .lines()
            .collect::<Result<Vec<_>, _>>()?,
    );
    let lines = BufReader::new(File::open(path)?)
        .lines()
        .map(|line| line.expect("failed reading JSONL input"));
    let pipelined = aggregate_pipelined(lines);
    assert!(logs::equivalent(&serial, &pipelined));
    Ok(pipelined)
}

fn main() -> io::Result<()> {
    if let Some(path) = std::env::args_os().nth(1) {
        let path = Path::new(&path);
        println!("report for {}", path.display());
        logs::report(&report_file(path)?);
    } else {
        let stats = aggregate_pipelined(logs::generated_lines(40_000));
        println!("report for generated JSONL data");
        logs::report(&stats);
    }
    Ok(())
}
