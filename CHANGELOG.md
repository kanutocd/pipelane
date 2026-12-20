# Changelog

## Unreleased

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
