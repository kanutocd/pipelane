# Plan: port the remaining ractor-pipeline examples

**Status: completed 2026-12-21.** Each implementation slice was committed separately.

## 1. Add transparent batched sources — complete

- Implement `stream_batched(iter, batch)` while preserving bounded backpressure, cancellation by channel closure, and thread joining.
- Define and document behavior for a zero batch size; keep source iteration lazy and stop promptly when downstream closes.
- Add tests for batch boundaries, empty input, infinite-source cancellation, and downstream cancellation; then update the changelog and API docs.

## 2. Port the performance examples — complete

- Add a feature/performance tour covering CPU scaling, map/reduce, indexed Mandelbrot row reassembly, load balancing, and per-item/chunk/batched processing.
- Add a repeatable benchmark example with correctness checks before reporting timings. Keep measurements informational and avoid asserting speedups.

## 3. Port log aggregation examples — complete

- Add JSONL log report and aggregation examples using standard-library file streaming and chunk iterators.
- Use `serde_json` only if justified as an example/dev dependency; do not add it as a production dependency.
- Compare serial and pipelane results before printing reports or timings.

## 4. Add the parallel-library comparison — complete

- Compare equivalent workloads with pipelane and a suitable Rust parallel map implementation.
- Keep comparison dependencies dev-only and document workload/model differences. Include batching only after step 1.

## 5. Verify and document — complete

- Run formatting, Clippy, all tests, docs/doctests, and `cargo check --examples`.
- Run each example and check its output and correctness paths.
- Document example commands in the README. Do not claim performance gains without measurements on the same workload and machine.

Verification covered `demo`, `multi_lane`, `perf`, `benchmark`, `logstats`, `logreport` with generated and file input, and `vs_rayon`. All examples completed with their correctness checks passing. Full formatting, Clippy, tests, docs, example compilation, and diff whitespace checks passed.
