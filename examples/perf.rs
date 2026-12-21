//! Performance-oriented pipeline tour. Run with `cargo run --release --example perf`.
//! Timings depend on the machine and are informational, not assertions.

use pipelane::{stream, stream_batched};
use std::time::Instant;

fn fib(n: u32) -> u64 {
    if n < 2 {
        n.into()
    } else {
        fib(n - 1) + fib(n - 2)
    }
}

fn mandel_row(y: usize, width: usize, height: usize, iterations: usize) -> String {
    let ci = -1.0 + 2.0 * y as f64 / height as f64;
    (0..width)
        .map(|x| {
            let cr = -2.2 + 3.2 * x as f64 / width as f64;
            let (mut zr, mut zi) = (0.0, 0.0);
            let mut n = 0;
            while n < iterations && zr * zr + zi * zi < 4.0 {
                (zr, zi) = (zr * zr - zi * zi + cr, 2.0 * zr * zi + ci);
                n += 1;
            }
            if n == iterations {
                '*'
            } else {
                ' '
            }
        })
        .collect()
}

fn main() {
    println!("== CPU scaling: Fibonacci map + reduce");
    let jobs = 12;
    let expected: u64 = (0..jobs).map(|_| fib(25)).sum();
    for lanes in [1, 2, 4, 8] {
        let start = Instant::now();
        let result = stream(0..jobs)
            .pipe_n(lanes, |_| fib(25))
            .reduce(0_u64, |sum, value| sum + value);
        assert_eq!(result, expected);
        println!("lanes={lanes}: {:.3}s", start.elapsed().as_secs_f64());
    }

    println!("\n== Mandelbrot rows: carry indexes and restore order");
    let (width, height, iterations) = (48, 24, 500);
    let serial: Vec<_> = (0..height)
        .map(|y| mandel_row(y, width, height, iterations))
        .collect();
    let parallel = stream(0..height)
        .pipe_n(4, move |y| (y, mandel_row(y, width, height, iterations)))
        .reduce(vec![String::new(); height], |mut rows, (y, row)| {
            rows[y] = row;
            rows
        });
    assert_eq!(parallel, serial);
    for row in parallel {
        println!("|{row}|");
    }

    println!("\n== Per-item, chunked, and batched source work");
    let values: Vec<u64> = (0..40_000).collect();
    let expected = values.iter().filter(|n| **n % 7 == 0).count();

    let per_item = stream(values.clone())
        .filter_pipe_n(4, |n| n % 7 == 0)
        .count();
    let chunked = stream(values.chunks(500).map(<[u64]>::to_vec).collect::<Vec<_>>())
        .pipe_n(4, |chunk| chunk.iter().filter(|n| **n % 7 == 0).count())
        .reduce(0, |sum, count| sum + count);
    let batched = stream_batched(0..40_000_u64, 500)
        .filter_pipe_n(4, |n| n % 7 == 0)
        .count();
    assert_eq!(per_item, expected);
    assert_eq!(chunked, expected);
    assert_eq!(batched, expected);
    println!("matching values: {expected}");

    println!("\n== Skewed workload");
    let workloads = std::iter::once(12_000_000_u64)
        .chain(std::iter::repeat(1_200_000).take(15))
        .collect::<Vec<_>>();
    let run = |iterations| {
        let mut x = 0_u64;
        for i in 0_u64..iterations {
            x = x.wrapping_add(i.rotate_left(7));
        }
        x
    };
    let serial: u64 = workloads.iter().map(|n| run(*n)).sum();
    let parallel = stream(workloads)
        .pipe_n(4, run)
        .reduce(0_u64, |sum, value| sum.wrapping_add(value));
    assert_eq!(parallel, serial);
    println!("verified {} jobs across four lanes", 16);
}
