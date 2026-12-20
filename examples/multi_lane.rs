//! Show unordered multi-lane processing. Run with `cargo run --example multi_lane`.

use pipelane::stream;

fn main() {
    let mut values = stream(1..=12)
        .pipe_n(4, |x| (x, x * x))
        .filter_pipe_n(2, |(_, square)| square % 2 == 0)
        .to_vec();

    // Multiple lanes may complete work in any order.
    values.sort_unstable();
    println!("even squares: {values:?}");
}
