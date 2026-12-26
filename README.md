# pipelane

[![Crates.io](https://img.shields.io/crates/v/pipelane?label=pipelane&logo=rust&logoColor=orange&color=B7410E)](https://crates.io/crates/pipelane) [![MSRV](https://img.shields.io/crates/msrv/pipelane?logo=rust&logoColor=orange&color=B7410E)](https://crates.io/crates/pipelane) [![docs.rs](https://img.shields.io/docsrs/pipelane?logo=rust&color=B7410E&logoColor=orange)](https://docs.rs/pipelane) [![CI](https://img.shields.io/github/actions/workflow/status/kanutocd/pipelane/ci.yml?logo=github&label=CI)](https://github.com/kanutocd/pipelane/actions/workflows/ci.yml) [![GitHub License](https://img.shields.io/github/license/kanutocd/pipelane?logoColor=white&logo=opensourceinitiative)](LICENSE.txt)



A synchronous Rust pipeline DSL built on persistent worker threads and bounded channels.

`pipelane` is a Rust port of the Unix shell pipeline-inspired DSL in [ko1/ractor-pipeline](https://github.com/ko1/ractor-pipeline), adapted to Rust threads and bounded channels. It does not aim for feature-for-feature compatibility.

```toml
[dependencies]
pipelane = "0.5"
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
- `stream_batched(iter, batch_size)` sends source values in groups; stage closures still receive one value at a time.
- `pipe_ordered_n`, `filter_pipe_ordered_n`, and `flat_pipe_ordered_n` are the multi-lane forms that keep input order.
- `try_pipe_n(lanes, f)` applies `f` to the `Ok` values of a `Result` pipeline and passes errors through.
- `tee(vec![branches])` broadcasts cloned inputs to each branch and merges branch outputs in unspecified order; with no branches the result is empty and upstream is cancelled. A branch is a `Branch<T, U>` closure that accepts and returns a pipeline.
- `reduce`, `for_each`, `to_vec`, and `count` consume the whole pipeline. `first_n(n)` takes up to `n` values and cancels upstream work.

## Runtime behavior

- Pipeline stages run on persistent OS threads connected by bounded channels, so backpressure limits queued work.
- Stage closures must be `Send + Sync + 'static`. Single-lane stages and the `*_ordered_n` stages preserve order; other multi-lane stages and `tee` output do not.
- `first_n` returns up to the requested count, then closes the downstream channel to cancel upstream work. This supports finite prefixes of infinite sources such as `stream(1..)`.
- Terminal operations join pipeline threads. Stage panics are re-raised in the caller after cleanup, and a panic in one lane stops that stage's other lanes after their current item; a panic in a `reduce` callback is also re-raised after workers are joined. Cancellation is checked between items and on each send, so a source iterator blocked in `next()` delays shutdown until it returns.
- On a pipeline of `Result` items, `try_to_vec`, `try_reduce` and `try_for_each` stop at the first error to arrive and cancel the rest.

This crate is synchronous and thread-based.

See the [crate documentation](https://docs.rs/pipelane) for method examples and details.

For practical application patterns, workload guidance, and trade-offs, see [Use cases](project-docs/use-cases.md).

## Built with pipelane

[pipelane-tools](https://github.com/kanutocd/pipelane-tools) is a set of parallel command-line tools for plain and gzip logs. It is a worked example of pipelane in a real program, using ordered and unordered multi-lane stages.

| Tool      | Job                                              | Crate                                                     |
|-----------|--------------------------------------------------|-----------------------------------------------------------|
| `pl-cat`  | Decompress many files and print their lines      | [pipelane-cat](https://crates.io/crates/pipelane-cat)     |
| `pl-grep` | Search plain and gzip files                      | [pipelane-grep](https://crates.io/crates/pipelane-grep)   |
| `pl-stat` | Count, average and percentiles from log lines    | [pipelane-stat](https://crates.io/crates/pipelane-stat)   |

## Examples

| File/path                  | What it is                                                                       | Command                                                                   |
|----------------------------|----------------------------------------------------------------------------------|---------------------------------------------------------------------------|
| `examples/demo.rs`         | Feature tour: map, filter, `tee`, flattening, and early cancellation             | `cargo run --example demo`                                                |
| `examples/multi_lane.rs`   | Unordered multi-worker stages                                                    | `cargo run --example multi_lane`                                          |
| `examples/perf.rs`         | CPU scaling, Mandelbrot rows, load balancing, and source batching                | `cargo run --release --example perf`                                      |
| `examples/benchmark.rs`    | Repeated filter benchmark across serial, per-item, and batched sources           | `cargo run --release --example benchmark`                                 |
| `examples/readme_bench.rs` | Ruby benchmark workload counterpart; reports serial, pipelane, and Rayon timings | `RUNS=5 cargo run --release --example readme_bench`                       |
| `examples/logstats.rs`     | Compare serial, chunked, and batched JSONL aggregation                           | `cargo run --release --example logstats`                                  |
| `examples/logreport.rs`    | Report generated JSONL or a supplied file                                        | `cargo run --release --example logreport -- examples/sample-access.jsonl` |
| `examples/log_fanout.rs`   | One parse, fanned out with `tee` into one report per log field                   | `cargo run --example log_fanout -- --reports 2`                           |
| `examples/vs_rayon.rs`     | Compare map workloads with Rayon; Rayon pool reuse is included in its timings    | `cargo run --release --example vs_rayon`                                  |

Benchmark timings are machine-dependent and informational.

## Minimum supported Rust version

The library supports Rust 1.75 and newer. Examples and benchmarks use dev-dependencies that may require a newer compiler. Raising the minimum is noted in the changelog and done in a minor release.

## License

Licensed under the [MIT License](LICENSE.txt).
