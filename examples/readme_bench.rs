#![allow(clippy::unwrap_used)]
//! Rust counterpart to `../ractor-pipeline/examples/readme_bench.rb`.
//! Run with `cargo run --release --example readme_bench`; set `RUNS` to change
//! the number of repetitions (default 5). Timings are machine-dependent.

use pipelane::{stream, stream_batched};
use rayon::prelude::*;
use serde_json::Value;
use std::collections::HashMap;
use std::hint::black_box;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const LANES: [usize; 4] = [2, 4, 8, 16];
const WIDTH: usize = 78;
const HEIGHT: usize = 48;
const ITERATIONS: usize = 3_000;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct PathStats {
    requests: u64,
    errors: u64,
    latency_tenths_ms: u64,
}

type Stats = HashMap<String, PathStats>;

fn best_of<T: PartialEq>(runs: usize, mut f: impl FnMut() -> T) -> (T, Duration) {
    let mut result = None;
    let mut best = Duration::MAX;
    for _ in 0..runs {
        let start = Instant::now();
        let current = f();
        best = best.min(start.elapsed());
        if let Some(previous) = &result {
            assert!(
                current == *previous,
                "benchmark results differ between runs"
            );
        }
        result = Some(current);
    }
    (result.expect("RUNS is normalized to at least one"), best)
}

fn fib(n: u32) -> u64 {
    if n < 2 {
        n.into()
    } else {
        fib(n - 1) + fib(n - 2)
    }
}

fn busy(iterations: u64) -> u64 {
    let iterations = black_box(iterations);
    let mut value = 0_u64;
    while value < iterations {
        value = black_box(value + 1);
    }
    black_box(value)
}

fn mandel_row(y: usize) -> String {
    let ci = -1.0 + 2.0 * y as f64 / HEIGHT as f64;
    let mut row = String::with_capacity(WIDTH);
    for x in 0..WIDTH {
        let cr = -2.2 + 3.2 * x as f64 / WIDTH as f64;
        let (mut zr, mut zi) = (0.0, 0.0);
        let mut n = 0;
        while n < ITERATIONS && zr * zr + zi * zi < 4.0 {
            (zr, zi) = (zr * zr - zi * zi + cr, 2.0 * zr * zi + ci);
            n += 1;
        }
        row.push(if n == ITERATIONS { '*' } else { ' ' });
    }
    row
}

fn parse_line(line: &str) -> (String, PathStats) {
    let record: Value = serde_json::from_str(line).expect("generated JSONL is valid");
    let path = record["path"].as_str().unwrap().to_owned();
    let status = record["status"].as_u64().unwrap();
    let latency_tenths_ms = (record["ms"].as_f64().unwrap() * 10.0).round() as u64;
    (
        path,
        PathStats {
            requests: 1,
            errors: u64::from(status >= 500),
            latency_tenths_ms,
        },
    )
}

fn add(stats: &mut Stats, (path, value): (String, PathStats)) {
    let total = stats.entry(path).or_default();
    total.requests += value.requests;
    total.errors += value.errors;
    total.latency_tenths_ms += value.latency_tenths_ms;
}

fn aggregate(chunk: &[String]) -> Stats {
    let mut stats = Stats::new();
    for line in chunk {
        add(&mut stats, parse_line(line));
    }
    stats
}

fn merge(into: &mut Stats, from: Stats) {
    for (path, value) in from {
        let total = into.entry(path).or_default();
        total.requests += value.requests;
        total.errors += value.errors;
        total.latency_tenths_ms += value.latency_tenths_ms;
    }
}

fn log_lines(count: usize) -> Vec<String> {
    let paths = [
        "/",
        "/api/users",
        "/api/items",
        "/api/search",
        "/login",
        "/assets/app.js",
    ];
    (0..count)
        .map(|index| {
            let path = paths[(index * 17 + 3) % paths.len()];
            let status = if index % 33 == 0 { 500 } else { 200 };
            let ms = (index % 3_000) as f64 / 10.0;
            format!(r#"{{"path":"{path}","status":{status},"ms":{ms}}}"#)
        })
        .collect()
}

fn main() {
    let runs = std::env::var("RUNS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(5_usize)
        .max(1);
    println!("Rust benchmark counterpart; repetitions={runs}; lanes={LANES:?}");

    let columns = LANES
        .iter()
        .flat_map(|lanes| [format!("pipelane {lanes}"), format!("Rayon {lanes}")])
        .collect::<Vec<_>>();
    println!("\n| workload (serial time) | {} |", columns.join(" | "));
    println!("|---|{}|", ["---"; 8].join("|"));

    // 1. Uniform CPU-bound work: 32 x fib(28).
    let items = 32_u32;
    let expected = (0..items).map(|_| fib(28)).sum::<u64>();
    let (serial_value, serial_time) =
        best_of(runs, || (0..items).map(|_| fib(black_box(28))).sum::<u64>());
    assert_eq!(serial_value, expected);
    let mut pipeline_speedups = Vec::new();
    let mut rayon_speedups = Vec::new();
    for lanes in LANES {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(lanes)
            .build()
            .unwrap();
        let (result, elapsed) = best_of(runs, || {
            stream(0..items)
                .pipe_n(lanes, |_| fib(black_box(28)))
                .reduce(0_u64, |sum, value| sum + value)
        });
        assert_eq!(result, expected);
        pipeline_speedups.push(serial_time.as_secs_f64() / elapsed.as_secs_f64());
        let (rayon_result, rayon_elapsed) = best_of(runs, || {
            pool.install(|| {
                (0..items)
                    .into_par_iter()
                    .map(|_| fib(black_box(28)))
                    .sum::<u64>()
            })
        });
        assert_eq!(rayon_result, expected);
        rayon_speedups.push(serial_time.as_secs_f64() / rayon_elapsed.as_secs_f64());
    }
    print_row(
        "fib(28) x 32",
        serial_time,
        &pipeline_speedups,
        &rayon_speedups,
    );

    // 2. One heavy item among 31 light items.
    let jobs = std::iter::once(40_000_000_u64)
        .chain(std::iter::repeat(4_000_000_u64).take(31))
        .collect::<Vec<_>>();
    let (serial_value, serial_time) = best_of(runs, || jobs.iter().map(|&n| busy(n)).sum::<u64>());
    let mut pipeline_speedups = Vec::new();
    let mut rayon_speedups = Vec::new();
    for lanes in LANES {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(lanes)
            .build()
            .unwrap();
        let (result, elapsed) = best_of(runs, || {
            stream(jobs.clone())
                .pipe_n(lanes, busy)
                .reduce(0_u64, |sum, value| sum.wrapping_add(value))
        });
        assert_eq!(result, serial_value);
        pipeline_speedups.push(serial_time.as_secs_f64() / elapsed.as_secs_f64());
        let (rayon_result, rayon_elapsed) = best_of(runs, || {
            pool.install(|| jobs.par_iter().map(|&n| busy(n)).sum::<u64>())
        });
        assert_eq!(rayon_result, serial_value);
        rayon_speedups.push(serial_time.as_secs_f64() / rayon_elapsed.as_secs_f64());
    }
    print_row(
        "skewed load (1 heavy + 31 light)",
        serial_time,
        &pipeline_speedups,
        &rayon_speedups,
    );

    // 3. Mandelbrot rows, carrying indexes to restore order.
    let (serial_picture, serial_time) =
        best_of(runs, || (0..HEIGHT).map(mandel_row).collect::<Vec<_>>());
    let mut pipeline_speedups = Vec::new();
    let mut rayon_speedups = Vec::new();
    for lanes in LANES {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(lanes)
            .build()
            .unwrap();
        let (picture, elapsed) = best_of(runs, || {
            stream(0..HEIGHT)
                .pipe_n(lanes, |y| (y, mandel_row(y)))
                .reduce(vec![String::new(); HEIGHT], |mut rows, (y, row)| {
                    rows[y] = row;
                    rows
                })
        });
        assert_eq!(picture, serial_picture);
        pipeline_speedups.push(serial_time.as_secs_f64() / elapsed.as_secs_f64());
        let (rayon_picture, rayon_elapsed) = best_of(runs, || {
            pool.install(|| {
                (0..HEIGHT)
                    .into_par_iter()
                    .map(|y| (y, mandel_row(y)))
                    .collect::<Vec<_>>()
            })
        });
        let mut rayon_rows = vec![String::new(); HEIGHT];
        for (y, row) in rayon_picture {
            rayon_rows[y] = row;
        }
        assert_eq!(rayon_rows, serial_picture);
        rayon_speedups.push(serial_time.as_secs_f64() / rayon_elapsed.as_secs_f64());
    }
    print_row(
        "Mandelbrot (48 uneven rows)",
        serial_time,
        &pipeline_speedups,
        &rayon_speedups,
    );

    // 4. JSONL chunk aggregation, with equal serial, pipelane, and Rayon results.
    let lines = log_lines(400_000);
    let chunks = lines
        .chunks(1_000)
        .map(<[String]>::to_vec)
        .collect::<Vec<_>>();
    let (serial_stats, serial_time) = best_of(runs, || {
        let mut stats = Stats::new();
        for chunk in &chunks {
            merge(&mut stats, aggregate(chunk));
        }
        stats
    });
    let mut pipeline_speedups = Vec::new();
    let mut rayon_speedups = Vec::new();
    for lanes in LANES {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(lanes)
            .build()
            .unwrap();
        let (stats, elapsed) = best_of(runs, || {
            stream(chunks.clone())
                .pipe_n(lanes, |chunk| aggregate(&chunk))
                .reduce(Stats::new(), |mut all, part| {
                    merge(&mut all, part);
                    all
                })
        });
        assert_eq!(stats, serial_stats);
        pipeline_speedups.push(serial_time.as_secs_f64() / elapsed.as_secs_f64());
        let (rayon_stats, rayon_elapsed) = best_of(runs, || {
            pool.install(|| {
                chunks.par_iter().map(|chunk| aggregate(chunk)).reduce(
                    Stats::new,
                    |mut all, part| {
                        merge(&mut all, part);
                        all
                    },
                )
            })
        });
        assert_eq!(rayon_stats, serial_stats);
        rayon_speedups.push(serial_time.as_secs_f64() / rayon_elapsed.as_secs_f64());
    }
    print_row(
        "JSONL aggregation (400k, chunks of 1000)",
        serial_time,
        &pipeline_speedups,
        &rayon_speedups,
    );

    // 5. Per-line versus transparent source batching.
    let granularity_lines = lines.into_iter().take(100_000).collect::<Vec<_>>();
    let count_status = |line: &String| line.contains("\"status\":500");
    let (serial_count, serial_time) = best_of(runs, || {
        granularity_lines
            .iter()
            .filter(|line| count_status(line))
            .count()
    });
    let (per_line, per_line_time) = best_of(runs, || {
        stream(granularity_lines.clone())
            .filter_pipe_n(4, |line| line.contains("\"status\":500"))
            .count()
    });
    let (batched, batched_time) = best_of(runs, || {
        stream_batched(granularity_lines.clone(), 1_000)
            .filter_pipe_n(4, |line| line.contains("\"status\":500"))
            .count()
    });
    assert_eq!(per_line, serial_count);
    assert_eq!(batched, serial_count);
    println!(
        "\ngranularity (serial / per-line / batch 1000): {:.4}s / {:.4}s / {:.4}s; count={serial_count}",
        serial_time.as_secs_f64(),
        per_line_time.as_secs_f64(),
        batched_time.as_secs_f64()
    );

    // 6. Early cancellation: report actual feeder read-ahead for this bounded design.
    let reads = Arc::new(AtomicUsize::new(0));
    let source_reads = Arc::clone(&reads);
    let source = std::iter::from_fn(move || Some(source_reads.fetch_add(1, Ordering::Relaxed) + 1));
    let first = stream(source).pipe_n(2, |value| value).first_n(3);
    assert_eq!(first, vec![1, 2, 3]);
    println!(
        "throttle (first_n(3)): source reads={}",
        reads.load(Ordering::Relaxed)
    );
}

fn print_row(label: &str, serial: Duration, pipeline: &[f64], rayon: &[f64]) {
    let speedups = pipeline
        .iter()
        .zip(rayon)
        .flat_map(|(pipe_speedup, rayon_speedup)| {
            [
                format!("x{pipe_speedup:.2}"),
                format!("x{rayon_speedup:.2}"),
            ]
        })
        .collect::<Vec<_>>();
    println!(
        "| {label} ({:.4}s) | {} |",
        serial.as_secs_f64(),
        speedups
            .iter()
            .map(|speedup| speedup.to_string())
            .collect::<Vec<_>>()
            .join(" | ")
    );
}
