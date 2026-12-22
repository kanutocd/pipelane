# pipelane implementation plan: the four niche items

For Ken · drafted 22 December 2026 against 0.4.0 · proposal, not yet implemented

## How to use this plan

For contributors and coding agents. Read `AGENTS.md` first; it wins where the two disagree.

1. Work on one phase at a time, in order, with one change per commit.
2. Stop and ask before building anything listed under "Decisions for you" that is still open.
3. A phase is done when its tests exist and `cargo fmt --all -- --check`, `cargo clippy --all-targets --all-features -- -D warnings` and `cargo test --all-features` pass locally, and CI is green.
4. Update the status list in the same commit that completes a phase.

## Status

- [X] Phase 1: harden `tee` and cancellation
- [ ] Phase 2: ordered multi-lane stages
- [ ] Phase 3: `Result` items
- [ ] Phase 4: log fan-out example

## Summary

Do the four items in order, as three releases. Each builds on the one before: stable cancellation, then ordering, then “first error” semantics that mean something, then an example that shows all three.

| Phase | Delivers                        | Release | Core change      |
|-------|---------------------------------|---------|------------------|
| 1     | Hardened `tee` and cancellation | 0.4.1   | Small            |
| 2     | Ordered multi-lane stages       | 0.5.0   | New stage helper |
| 3     | `Result` handling               | 0.5.0   | New methods only |
| 4     | Log fan-out example             | 0.5.0   | None             |

Rules for every phase: MSRV 1.75, no new runtime dependencies, no `unsafe`, a doctest for each public method, a timeout on any test that could hang, and a CHANGELOG entry.

## Phase 1: harden `tee` and cancellation

The recent bugs came from combinations that single-case tests missed, so put combinations into the test suite.

1. Add `tests/tee_combinations.rs`: every pairing of pass-through, input-ignoring, nested, empty and separately created branches, with and without later stages. Assert exact counts.
2. Add `tests/cancel_stress.rs`: seeded random pipelines on infinite sources with `first_n`, drop and panic. Assert that each finishes and that worker threads exit.
3. Write the cancellation rules as a table in `AGENTS.md`: what each of terminal stop, drop, panic and “all branches closed” stops.
4. Turn the terminal-in-branch deadlock into a panic with a clear message. A branch input has no cancel guard, which identifies it.
5. Close or keep the two other known limitations:
   - A panic inside a separately created branch does not cancel the outer pipeline. Fixing it needs an upward link. Guard against cycles by marking a pipeline cancelled before locking its links.
   - If every branch ignores input and upstream never emits, nothing notices. Keep this documented unless a real use hits it.

Done when: both new test files pass repeatedly on all three CI systems.

## Phase 2: ordered multi-lane stages

Proposed API: `pipe_ordered_n`, `filter_pipe_ordered_n` and `flat_pipe_ordered_n`. Existing methods stay unordered.

Recommended design, which replaces the sequence numbers and reorder buffer on the current roadmap:

1. A dispatcher creates a small bounded reply channel for each input batch.
2. It sends the batch and reply sender to the shared work queue, and the reply receiver to a bounded order queue.
3. Any free lane processes the batch and streams its output into the reply channel.
4. A collector drains reply channels in order-queue order.

This keeps demand-driven balancing, bounds memory without a separate limit, and lets `flat_pipe` expansions stream. One slow batch still holds back later output, which is inherent in ordering. With one lane, use the existing stage.

Tests: uneven per-item delays, large and infinite `flat_pipe` expansions, batch sizes 0, 1 and larger than the input, a panic in a later batch, `first_n` on an infinite source, and use inside `tee`. Benchmark the channel-per-batch cost against the unordered stage.

Note that `tee` still merges branches unordered. Ordering applies within a stage only.

## Phase 3: `Result` items

`pipe` can already produce `Pipelane<Result<T, E>>`. Add what is missing on that type:

| Method                 | Behavior                                            |
|------------------------|-----------------------------------------------------|
| `try_pipe_n(lanes, f)` | Applies `f` to `Ok` values and passes `Err` through |
| `try_to_vec()`         | Returns all values, or the first error to arrive    |
| `try_reduce(init, f)`  | Folds until the first error                         |
| `try_for_each(f)`      | Runs until the first error from the stream or `f`   |

On the first error the terminal cancels the pipeline through the path `first_n` already uses. No core change is needed.

- With unordered lanes, “first” means first to arrive. Use ordered stages when it must mean first in source order.
- A source blocked in `next()` still delays the return.
- `api-decisions.md` mentions `try_*` terminals for thread spawn failure. Rename that deferred idea so the two do not collide.

Tests: an error at the first, middle and last item, an error on an infinite source, a source of `io::Result`, and a panic after an error.

## Phase 4: one convincing example

`examples/log_fanout.rs`: parse an access log once, `tee` it into three reports (status counts, latency by path, server errors), and print all three.

1. Reuse `examples/support/logs.rs` and `sample-access.jsonl`.
2. Read the file as a stream and stop on the first read error with `try_reduce`.
3. Share records between branches with `Arc`.
4. Check the result against a serial pass, as the other examples do, and add it to the README.

A limit to expect: all branches must return one type, and a branch cannot reduce its own stream. The example will tag outputs with an enum and reduce once after the merge. If that reads badly, consider a `fold` stage that emits one value when its input ends. Decide after writing the example, not before.

## Decisions for you

- **Ordered API shape:** separate `_ordered_n` methods (recommended, explicit) or an `ordered()` mode that affects later stages.
- **Terminal inside a branch:** panic with a message (recommended) or leave it documented.
- **`fold` stage:** wait for the example (recommended) or include it in 0.5.0.

## Out of scope

Async, competing with Rayon on in-memory CPU work, configurable capacity, and ordered merging across `tee` branches.
