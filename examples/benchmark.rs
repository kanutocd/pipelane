//! Repeatable, correctness-checked microbenchmark.
//! Run with `cargo run --release --example benchmark` and optionally set `RUNS`.

use pipelane::{stream, stream_batched};
use std::time::{Duration, Instant};

fn best_of(runs: usize, mut f: impl FnMut() -> usize) -> (usize, Duration) {
    let mut best = Duration::MAX;
    let mut result = None;
    for _ in 0..runs {
        let start = Instant::now();
        let current = f();
        let elapsed = start.elapsed();
        if let Some(previous) = result {
            assert_eq!(current, previous, "run results differ");
        }
        result = Some(current);
        best = best.min(elapsed);
    }
    (result.unwrap_or_default(), best)
}

fn main() {
    let runs = std::env::var("RUNS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(3_usize)
        .max(1);
    let items = 200_000_u64;
    let expected = (0..items).filter(|n| n % 11 == 0).count();

    let (_, serial) = best_of(runs, || (0..items).filter(|n| n % 11 == 0).count());
    println!("workload: {items} integer values; filter divisible by 11; best of {runs}");
    println!("serial:         {:.6}s", serial.as_secs_f64());

    for lanes in [1, 2, 4, 8] {
        let (count, elapsed) = best_of(runs, || {
            stream(0..items)
                .filter_pipe_n(lanes, |n| n % 11 == 0)
                .count()
        });
        assert_eq!(count, expected);
        println!("per item x{lanes:<2}:  {:.6}s", elapsed.as_secs_f64());
    }

    for batch_size in [64, 256, 1024] {
        let (count, elapsed) = best_of(runs, || {
            stream_batched(0..items, batch_size)
                .filter_pipe_n(4, |n| n % 11 == 0)
                .count()
        });
        assert_eq!(count, expected);
        println!("batch {batch_size:<4}:  {:.6}s", elapsed.as_secs_f64());
    }
}
