# Changelog

## Unreleased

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
