//! Compare serial, chunked, and batched JSONL aggregation.
//! Run with `cargo run --release --example logstats`.

#[path = "support/logs.rs"]
mod logs;

use pipelane::{stream, stream_batched};
use std::time::Instant;

fn timed<T>(f: impl FnOnce() -> T) -> (T, f64) {
    let start = Instant::now();
    let result = f();
    (result, start.elapsed().as_secs_f64())
}

fn aggregate_chunk(chunk: Vec<String>) -> logs::Stats {
    logs::aggregate(chunk)
}

fn main() {
    let lines = logs::generated_lines(40_000);
    let (serial, serial_time) = timed(|| logs::aggregate(lines.clone()));

    let (chunked, chunked_time) = timed(|| {
        stream(
            lines
                .chunks(500)
                .map(<[String]>::to_vec)
                .collect::<Vec<_>>(),
        )
        .pipe_n(4, aggregate_chunk)
        .reduce(logs::Stats::new(), |mut all, part| {
            for (path, value) in part {
                let total = all.entry(path).or_default();
                total.requests += value.requests;
                total.errors += value.errors;
                total.total_ms += value.total_ms;
                total.bytes += value.bytes;
            }
            all
        })
    });

    let (batched, batched_time) = timed(|| {
        stream_batched(lines, 500)
            .pipe_n(4, logs::parse_record)
            .reduce(logs::Stats::new(), |mut all, record| {
                logs::add_record(&mut all, record);
                all
            })
    });

    assert!(logs::equivalent(&serial, &chunked));
    assert!(logs::equivalent(&serial, &batched));
    println!("serial:  {serial_time:.4}s");
    println!("chunks:  {chunked_time:.4}s");
    println!("batched: {batched_time:.4}s");
    println!("all three results match");
    logs::report(&serial);
}
