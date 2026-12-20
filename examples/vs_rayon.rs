//! Compare pipelane with Rayon on equivalent map-shaped CPU workloads.
//! Run with `cargo run --release --example vs_rayon`.
//! Rayon reuses its pool; pipelane creates worker threads per pipeline.

use pipelane::{stream, stream_batched};
use rayon::prelude::*;
use std::time::{Duration, Instant};

fn fib(n: u32) -> u64 {
    if n < 2 {
        n.into()
    } else {
        fib(n - 1) + fib(n - 2)
    }
}

fn best_of(runs: usize, mut f: impl FnMut() -> u64) -> (u64, Duration) {
    let mut result = None;
    let mut best = Duration::MAX;
    for _ in 0..runs {
        let start = Instant::now();
        let current = f();
        best = best.min(start.elapsed());
        if let Some(previous) = result {
            assert_eq!(current, previous, "repeated results differ");
        }
        result = Some(current);
    }
    (result.unwrap_or_default(), best)
}

fn main() {
    let items: Vec<u32> = (0..16).collect();
    let expected = items.iter().map(|_| fib(25)).sum::<u64>();
    let runs = 3;
    println!("same workload: {} x fib(25), best of {runs}", items.len());

    for lanes in [1, 2, 4, 8] {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(lanes)
            .build()
            .expect("Rayon thread pool creation failed");

        let (pipelane_result, pipelane_time) = best_of(runs, || {
            stream(items.clone())
                .pipe_n(lanes, |_| fib(25))
                .reduce(0_u64, |sum, value| sum + value)
        });
        let (rayon_result, rayon_time) = best_of(runs, || {
            pool.install(|| items.par_iter().map(|_| fib(25)).sum())
        });
        assert_eq!(pipelane_result, expected);
        assert_eq!(rayon_result, expected);
        println!(
            "lanes={lanes}: pipelane {:.4}s, Rayon {:.4}s",
            pipelane_time.as_secs_f64(),
            rayon_time.as_secs_f64()
        );
    }

    let tiny: Vec<u64> = (0..100_000).collect();
    let expected = tiny.iter().map(|n| n + 1).sum::<u64>();
    let serial = tiny.iter().map(|n| n + 1).sum::<u64>();
    let pipeline_per_item = stream(tiny.clone())
        .pipe_n(4, |n| n + 1)
        .reduce(0_u64, |sum, value| sum + value);
    let pipeline_batched = stream_batched(tiny.clone(), 512)
        .pipe_n(4, |n| n + 1)
        .reduce(0_u64, |sum, value| sum + value);
    let rayon_result = tiny.par_iter().map(|n| n + 1).sum::<u64>();
    assert_eq!(serial, expected);
    assert_eq!(pipeline_per_item, expected);
    assert_eq!(pipeline_batched, expected);
    assert_eq!(rayon_result, expected);
    println!("tiny-job implementations all produced {expected}");
}
