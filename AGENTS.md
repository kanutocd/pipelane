# AGENTS.md

Instructions for AI coding agents working on **pipelane**, a Rust crate that provides a
shell-pipeline-style DSL over persistent worker threads. It is a Rust take on
[ko1/ractor-pipeline](https://github.com/ko1/ractor-pipeline) (Ruby).

Read this file fully before making changes. When this file and a user request conflict,
follow the user and mention the conflict.

## Project status

- The crate currently compiles and has unit and doctest coverage for its implemented
  pipeline operations. Treat changes to this implementation as concurrency-sensitive.
- Pre-1.0. The public API may change, but every change must be deliberate and listed in
  `CHANGELOG.md`.

## Commands

Run these before declaring any task done. All must pass with no warnings.

```sh
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps   # doc comments and doctests must build
```

CI also runs the tests on Linux, macOS and Windows, checks the library on the declared
`rust-version`, and runs `cargo package --locked`. Keep the library compiling on the MSRV:
do not use newer std APIs or language features without raising it deliberately.

- Run the concurrency tests repeatedly when you touch stage or channel code:
  `for i in $(seq 1 200); do cargo test --lib -q || break; done`
- Do not mark a test `#[ignore]` or loosen an assertion to get green. Fix the cause.

## Architecture (the model to preserve)

A `Pipelane<T>` is a receiver plus the join handles of every thread that feeds it.

- `stream(iter)` spawns one feeder thread that pushes into a bounded channel.
- Each stage (`pipe`, `pipe_n`, `filter_pipe_n`, `flat_pipe_n`) is built by the single private
  helper `stage()`: `lanes` worker threads share one MPMC `Receiver` and each pulls the next
  item only when it is free. This is the demand-driven scheduling. Do not replace it with a
  dispatcher that pushes work to workers. A `lanes` value of zero is normalized to one.
- `pipe_ordered_n`, `filter_pipe_ordered_n` and `flat_pipe_ordered_n` are built by `ordered_stage()`:
  a feeder gives each batch a reply channel, lanes share one job queue, and a collector drains the
  replies in input order. With one lane it falls back to `stage()`.
- `tee` broadcasts each item (`T: Clone`) to branch pipelines and merges their outputs.
- Terminal operations (`reduce`, `for_each`, `to_vec`, `count`, `first_n`, `try_to_vec`, `try_reduce`, `try_for_each`) run on the caller's
  thread, own the final `Receiver`, and join all threads at the end.
- Channels are bounded (`CAP`). Bounded channels are what give backpressure. Do not make
  them unbounded.

### Invariants. Do not break these

1. **Cancellation is by channel closure.** Dropping a `Receiver` makes upstream `send()`
   return `Err`, and every stage must exit on a failed send. This cascade is how `first_n`
   and infinite sources (`stream(1..)`) terminate. Every send in a stage must check its result.
   Stages with nothing to send rely on the pipeline-wide flag, so every source and stage loop
   must also check it between items.
2. **A stage must not keep its own input `Receiver` or output `Sender` alive.** `stage()` and
   `tee()` destructure `self` and drop the originals after cloning for workers. If you hold an
   extra clone, upstream never sees the close and the pipeline hangs.
3. **Panics propagate after cleanup.** A panicking stage closes its channels, and downstream
   stops between items. Terminal operations join every handle before resuming the first stage
   panic. If a reducer callback also panics, its panic is the primary failure; pipeline
   threads are still joined before it is resumed. A simultaneous stage panic is secondary
   to that callback panic. A drop guard raises the pipeline-wide cancellation flag when a
   worker unwinds; lanes must check it before each item so a panic fails fast. Keep that check in any new worker loop.
4. **No detached threads.** Every spawned thread's handle goes into `handles` and is joined by a
   terminal operation. Dropping an unconsumed pipeline cancels without joining. `tee` branch
   inputs must not carry a cancel-on-drop guard.
   When every branch input closes, stop only threads numbered before that `tee`.
5. **Single-lane and `*_ordered_n` stages preserve order. Other multi-lane stages do not.**
   Document this on every public method that takes `lanes`. Ordered output must stay a gap-free
   prefix when a worker stops early.
6. **Closures are `Send + Sync + 'static`.** This is the Rust replacement for Ruby's Ractor
   isolation. Do not weaken these bounds with `unsafe` or by wrapping state in
   `Arc<Mutex<_>>` inside the library.

## Code conventions

- Rust 2021. Set `rust-version` in `Cargo.toml` and keep it honest (check with
  `cargo +<msrv> check --lib`). Propose raising it before doing so, and record the bump in
  `CHANGELOG.md`.
- `#![forbid(unsafe_code)]` at the crate root. No `unsafe`, no exceptions.
- `#![warn(missing_docs)]`. Every public item gets a doc comment, and every public method
  gets a runnable doctest unless it cannot run (then use `no_run` and say why). Current
  public methods have runnable examples.
- Dependencies: `crossbeam-channel` only. Do not add a dependency (async runtime, `rayon`,
  `tokio`, `anyhow`, etc.) without asking first. Dev-dependencies are fine if justified.
- This is a synchronous, thread-based library. Do not introduce `async`.
- No `unwrap()` or `expect()` in library code, except where an invariant makes failure
  impossible, with a comment saying why. Tests may unwrap.
- No `println!`/`eprintln!` in library code. No logging dependency.
- Keep the public surface small. Prefer extending `stage()` over adding a new bespoke
  thread-spawning path.
- Naming mirrors the Ruby DSL where a Rust equivalent exists: `stream`, `pipe`, `filter_pipe`,
  `flat_pipe`, `tee`, `reduce`, `first`. Suffix `_n` means "takes a `lanes: usize`".

## Testing requirements

- Every behavior change needs a test. Every bug fix needs a regression test that fails
  without the fix.
- Required coverage areas (keep these passing):
  - map/filter/reduce results, single lane (ordered) and multi lane (compare as sorted sets)
  - `first_n` on an infinite stream terminates and returns promptly
  - cancellation cascades through a multi-stage pipeline (no thread left running)
  - a panic in any stage reaches the caller, including in a multi-lane stage and in a `tee` branch
  - `tee` with a branch that drops all items, and with branches of different speeds (no deadlock)
  - empty input and finite input consumed by faster stages
- Tests that could hang must use the shared timeout helper in `src/lib.rs` (currently a
  five-second `recv_timeout`) so a bug fails instead of hanging CI. Add timeout protection
  to existing tests before extending a potentially blocking concurrency path.
- Never use `thread::sleep` to synchronize tests. Use channels or barriers.
- Consider `loom` for model-checking `stage()` and `tee()` if you change their synchronization.

## Roadmap (only implement what the task asks for)

Planned, in rough priority order. Each is a separate change with its own tests:

1. Benchmarks (`criterion` as a dev-dependency) comparing against `rayon` and a hand-rolled
   `crossbeam` pipeline.

Deferred API decisions and their revisit conditions are in `project-docs/api-decisions.md`.
Read it before changing capacity, batching or spawn-failure behavior.

### What cancels what

| Event | Stops |
|---|---|
| A terminal stops early (`first_n`, a `try_*` terminal on an error, or a callback panic) | The whole pipeline, including separately created branch pipelines |
| An unconsumed pipeline is dropped | The same, without joining threads |
| A source or stage worker panics | Its pipeline, and any pipeline it was merged into by `tee` |
| One `tee` branch closes its input | Nothing; the broadcaster skips that branch |
| Every branch of a top-level `tee` closes its input | Only what was built before that `tee` |

Any change to cancellation must keep `tests/tee_combinations.rs` and `tests/cancel_stress.rs` passing.

`project-docs/niche-items-implementation-plan.md` is the completed plan behind 0.4.1 and 0.5.0.
Read it before working on `tee`, cancellation, ordering or `Result` handling.

## Out of scope

Do not add, without explicit approval: async support, distributed or networked stages,
dynamic reconfiguration of a running pipeline, or a procedural macro DSL.

## Working agreements

- Make the smallest change that solves the task. Do not reformat or refactor unrelated code.
- Do not rename the crate, change the license, or edit `Cargo.toml` metadata unless asked.
- Do not run `cargo publish`, push tags, or modify CI secrets. Prepare the release and stop.
- If a design question is ambiguous (ordering guarantees, cancellation semantics, a
  public API shape), stop and ask rather than guessing. Present 2 options with trade-offs.
- When you finish, summarize: what changed, why, which commands you ran and their results,
  and anything you were unsure about. Do not claim tests passed unless you ran them.
- Update `CHANGELOG.md` and doc comments in the same change as the code.

## Definition of done

- [ ] fmt, clippy (`-D warnings`), tests, and docs all pass
- [ ] New behavior has tests, including at least one failure or cancellation path
- [ ] Public API changes are documented and listed in `CHANGELOG.md`
- [ ] The invariants section above still holds
- [ ] No new dependencies, no `unsafe`, no `println!` in the library
