//! Feature tour for pipelane. Run with `cargo run --example demo`.

use pipelane::{stream, Branch};

fn main() {
    let sum = stream(vec![1, 2, 3])
        .pipe(|x| x * 2)
        .reduce(0, |sum, x| sum + x);
    println!("map + reduce: {sum}");

    let evens = stream(1..=10)
        .filter_pipe_n(1, |x| x % 2 == 0)
        .pipe(|x| x * 10)
        .to_vec();
    println!("filter + map: {evens:?}");

    let branches: Vec<Branch<i32, (i32, &'static str)>> = vec![
        Box::new(|pipeline| pipeline.pipe(|x| (x * 2, "double"))),
        Box::new(|pipeline| pipeline.pipe(|x| (x * x, "square"))),
    ];
    let mut broadcast = stream(1..=4).tee(branches).to_vec();
    broadcast.sort_unstable();
    println!("tee (sorted because branch output is unordered): {broadcast:?}");

    let words = stream(vec!["one two", "three"])
        .flat_pipe_n(1, |line| {
            line.split_whitespace()
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
        .to_vec();
    println!("flat map: {words:?}");

    let first = stream(1..).pipe(|x| x * x).first_n(5);
    println!("first five from an infinite source: {first:?}");
}
