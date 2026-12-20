# pipelane

[![CI](https://img.shields.io/github/actions/workflow/status/kanutocd/pipelane/ci.yml?logo=github&label=CI)](https://github.com/kanutocd/pipelane/actions/workflows/ci.yml) [![Crates.io License](https://img.shields.io/crates/l/pipelane.svg)](https://crates.io/crates/pipelane) [![Docs.rs](https://docs.rs/pipelane/badge.svg)](https://docs.rs/pipelane) [![Crates.io](https://img.shields.io/crates/v/pipelane?label=pipelane&logo=rust&color=39683)](https://crates.io/crates/pipelane)


A synchronous Rust pipeline DSL built on persistent worker threads and bounded channels.

`pipelane` is a Rust port of the shell-pipeline DSL in [ko1/ractor-pipeline](https://github.com/ko1/ractor-pipeline), adapted to Rust threads and bounded channels. It does not aim for feature-for-feature compatibility.

```toml
[dependencies]
pipelane = "0.1"
```

```rust
use pipelane::stream;

let total = stream(1..=10)
    .pipe(|x| x * 2)
    .filter_pipe_n(2, |x| x % 4 == 0)
    .reduce(0, |sum, x| sum + x);

assert_eq!(total, 60);
```

## Pipeline operations

- `stream(iter)` starts a feeder thread. Infinite iterators are supported when a terminal operation cancels early.
- `pipe(f)` maps on one worker and preserves order.
- `pipe_n(lanes, f)`, `filter_pipe_n(lanes, pred)`, and `flat_pipe_n(lanes, f)` use shared demand-driven workers. Multiple lanes may reorder output; `lanes == 0` uses one worker.
- `tee(vec![branches])` broadcasts cloned inputs to each branch and merges branch outputs in unspecified order. A branch is a `Branch<T, U>` closure that accepts and returns a pipeline.
- `reduce`, `for_each`, `to_vec`, and `count` consume the whole pipeline. `first_n(n)` takes up to `n` values and cancels upstream work.

## Runtime behavior

- Pipeline stages run on persistent OS threads connected by bounded channels, so backpressure limits queued work.
- Stage closures must be `Send + Sync + 'static`. Single-lane stages preserve order; multi-lane stages and `tee` output do not.
- `first_n` returns up to the requested count, then closes the downstream channel to cancel upstream work. This supports finite prefixes of infinite sources such as `stream(1..)`.
- Terminal operations join pipeline threads. Stage panics are re-raised in the caller after cleanup; a panic in a `reduce` callback is also re-raised after workers are joined.

This crate is synchronous and thread-based. It does not currently provide ordered multi-lane output.

See the [crate documentation](https://docs.rs/pipelane) for method examples and details.

## Examples

Run `cargo run --example demo` for the feature tour and `cargo run --example multi_lane` for unordered multi-worker stages. Performance examples are `cargo run --release --example perf`, `cargo run --release --example benchmark`, and `RUNS=5 cargo run --release --example readme_bench`. The last mirrors the Ruby project’s README workloads and reports serial, pipelane, and Rayon timings; all timings are machine-dependent and informational. JSONL examples are `cargo run --release --example logstats` and `cargo run --release --example logreport -- examples/sample-access.jsonl` (omit the path to use generated data). `cargo run --release --example vs_rayon` compares similar map workloads with Rayon; it includes Rayon pool reuse in the timings, so interpret results in light of the different execution models.

## License

Licensed under the [MIT License](LICENSE.txt).
