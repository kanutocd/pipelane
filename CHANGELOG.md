# Changelog

## Unreleased

## 0.5.0

- Add the `log_fanout` example: parse a JSON Lines log once and `tee` it into one report per field.
- Fix: a panic in the source of a separately created `tee` branch pipeline now cancels the outer pipeline instead of hanging on an unbounded source.
- Add `try_pipe_n`, `try_to_vec`, `try_reduce` and `try_for_each` for pipelines of `Result` items.
- Add `pipe_ordered_n`, `filter_pipe_ordered_n` and `flat_pipe_ordered_n`: multi-lane stages that keep input order.

## 0.4.1

- Add `tee` combination and randomized cancellation tests.
- Fix: a panic inside a separately created `tee` branch pipeline now cancels the outer pipeline, so it reaches the caller even on an unbounded source.
- Calling a terminal method on a `tee` branch input now panics with a message instead of deadlocking.

## 0.4.0

- Breaking: dropping an unconsumed `Pipelane` now cancels its work. Fire-and-forget pipelines that relied on running to completion must be consumed with a terminal method.
- Fix: a separately created pipeline returned by a `tee` branch is now cancelled with the outer pipeline.
- Fix: when every `tee` branch ignored its input, stages after `tee` (and in 0.4.0 development, separately created branch pipelines) were cancelled and their values lost. Only work before the `tee` now stops.

## 0.3.1

- Fix: a `tee` branch that closed its input silently truncated the other branches. They now keep receiving values.
- Fix: a panic in `T::clone` during a `tee` broadcast could hang behind a sparse upstream stage.
- Fix: a very large `batch_size` panicked with a capacity overflow.
- Document batching latency and parallelism, and that terminals must not be called inside `tee` branches.
- `logreport` now uses pipelane for generated input too.

## 0.3.0

- Fix: `first_n` could hang on an infinite source when a stage had nothing left to send, and a downstream panic could be hidden the same way. A pipeline-wide cancellation flag now stops the source and stages between items.
- A stage panic now also stops the other stages between items, so values still queued may not reach a `for_each` or `reduce` callback before the panic is re-raised.
- Mark `Pipelane` `#[must_use]`; unused pipelines now produce a compiler warning.
- Implement `Debug` for `Pipelane`.
- Name worker threads (`pl-source`, `pl-<stage>-<lane>`, `pl-tee-*`).
- Document blocked-source cancellation, channel capacity, batch size inheritance and the panic on thread creation failure.

## 0.2.2

- Declare `rust-version = "1.75"` and check the library on it in CI.
- Enforce `#![forbid(unsafe_code)]` at the crate root.
- Add crates.io keywords and a category, and exclude CI, agent and project-planning files from the published package.
- Render the ractor-pipeline mapping table in the crate docs as a text block.
- CI: run tests on Linux, macOS and Windows, build docs with warnings denied, check packaging, and add job timeouts.
- Release: run the full CI workflow before publishing, and pin GitHub Actions to commit SHAs (kept current by Dependabot).

## 0.2.1

- Fix: a panic in one lane of a multi-lane stage now stops that stage's sibling lanes after their current item. Previously they kept consuming input, so the panic surfaced only after the remaining input was processed, or never on an unbounded stream.
- Fix: `tee` with no branches now cancels upstream and returns an empty pipeline instead of draining the whole source.
- `tee` now moves each broadcast batch into the last branch instead of cloning it for every branch.
- Document that cancellation waits for a source iterator that is blocked inside `next()`.
- Tests: add timeout protection to every test that can hang, plus coverage for lane-panic cancellation on an unbounded stream, `first_n` with an upstream panic, empty `tee`, batch boundaries, single-lane ordering across batches, and repeated runs.

## 0.2.0

- Add `readme_bench`, a correctness-checked Rust comparison of the Ruby benchmark workloads.
- Add `stream_batched(iter, batch_size)` to group source items in bounded-channel messages.
- Add performance tour and repeatable benchmark examples covering batching and multi-lane work.
- Add JSONL aggregation and reporting examples; keep the JSON parser dev-only.
- Add a dev-only Rayon comparison example with equivalent CPU map workloads.

## 0.1.2

- Added runnable pipeline examples

## 0.1.1

- Ensure terminal reduction joins pipeline threads before propagating a callback panic.
- Join every pipeline thread before propagating the first stage panic.
- Document the public pipeline API and its zero-lane behavior with runnable examples.
