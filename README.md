# pipelane

A synchronous Rust pipeline DSL built on persistent worker threads and bounded channels.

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

Channels are bounded to provide backpressure. Terminal operations join pipeline threads; stage panics are propagated to the caller after cleanup. A panic in a `reduce` callback is propagated after worker threads are joined.

See the crate documentation for method examples and details.
