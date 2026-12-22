# Pipelane use cases

`pipelane` is a synchronous Rust pipeline DSL built on persistent worker threads and bounded Crossbeam channels. It is intended for processing streams of independent values through a sequence of transformations, filters, and aggregations.

The model is inspired by Unix shell pipelines and [`ko1/ractor-pipeline`](https://github.com/ko1/ractor-pipeline), but it is adapted to Rust threads and channels rather than aiming for feature-for-feature compatibility.

Pipelane is an in-process pipeline library. It is not a distributed job runner, an async runtime, or a general workflow orchestrator.

## 1. How Pipelane fits into an application

A typical Pipelane workflow has three parts:

1. **Source:** `stream(iter)` or `stream_batched(iter, batch_size)` feeds values into the pipeline.
2. **Stages:** `pipe`, `pipe_n`, `filter_pipe_n`, `flat_pipe_n`, their `*_ordered_n` forms, and `tee` transform, filter, expand, or branch the values.
3. **Terminal operation:** `reduce`, `for_each`, `to_vec`, `count`, `first_n`, or a `try_*` method consumes the output and joins the pipeline's worker threads.

For example:

```rust
use pipelane::stream;

let total = stream(1..=10)
    .pipe(|value| value * 2)
    .filter_pipe_n(2, |value| value % 4 == 0)
    .reduce(0, |sum, value| sum + value);

assert_eq!(total, 60);
```

The source feeder and pipeline stages communicate through bounded channels. A stage with multiple lanes starts multiple persistent workers that share an input receiver; each worker takes another item when it is ready. This is a demand-driven worker model rather than a design that creates a new thread for every item.

### What the operations do

| Operation                          | Purpose                                                      | Ordering                               |
|------------------------------------|--------------------------------------------------------------|----------------------------------------|
| `stream(iter)`                     | Feed values from an iterator                                 | Source order                           |
| `stream_batched(iter, batch_size)` | Send groups of source values through the first channel       | Source order                           |
| `pipe(f)`                          | Map values on one worker                                     | Preserved                              |
| `pipe_n(lanes, f)`                 | Map values using multiple workers                            | May change                             |
| `filter_pipe_n(lanes, pred)`       | Keep values matching a predicate                             | May change with multiple lanes         |
| `flat_pipe_n(lanes, f)`            | Map each value to zero or more values                        | May change with multiple lanes         |
| `tee(branches)`                    | Broadcast each input to each branch and merge branch outputs | Merged output is unordered             |
| `reduce(init, f)`                  | Fold all outputs into an accumulator                         | Reduction runs on caller thread        |
| `for_each(f)`                      | Apply a terminal callback to each output                     | Receives pipeline output order         |
| `to_vec()`                         | Collect all outputs                                          | Receives pipeline output order         |
| `count()`                          | Count all outputs                                            | Not applicable                         |
| `first_n(n)`                       | Collect up to `n` outputs and cancel upstream work           | Returns whichever outputs arrive first |

A lane count of zero is treated as one. The `_n` methods with more than one lane do not guarantee output order. If order matters, use a single-lane stage or the `*_ordered_n` forms (`pipe_ordered_n`, `filter_pipe_ordered_n`, `flat_pipe_ordered_n`). These hold later output back behind a slow item.

For `Result` items, `try_pipe_n` maps the `Ok` values, and `try_to_vec`, `try_reduce` and `try_for_each` stop at the first error to arrive.

## 2. Practical application patterns

The following scenarios are application patterns that fit Pipelane's API and execution model. They are not claims that Pipelane includes integrations for particular file formats, databases, image libraries, or external services.

### 2.1 Log and event processing

A log-processing program often performs a sequence of independent operations:

- Read or generate records.
- Parse each record.
- Discard records that are not relevant.
- Derive fields or classifications.
- Aggregate counts, totals, or summaries.

The parsing and filtering stages can use multiple lanes when records can be processed independently. The terminal reduction can combine the resulting records into a summary.

```rust
use pipelane::stream;
use std::collections::HashMap;

#[derive(Debug)]
struct Event {
    module: String,
    is_error: bool,
}

fn parse_line(line: String) -> Event {
    // Replace this with the application's actual parser.
    let mut fields = line.split(',');
    let module = fields.next().unwrap_or_default().to_owned();
    let level = fields.next().unwrap_or_default();

    Event {
        module,
        is_error: level == "ERROR",
    }
}

let lines = vec![
    "auth,ERROR".to_owned(),
    "api,INFO".to_owned(),
    "auth,ERROR".to_owned(),
];

let counts = stream(lines)
    .pipe_n(2, parse_line)
    .filter_pipe_n(2, |event| event.is_error)
    .reduce(HashMap::<String, usize>::new(), |mut counts, event| {
        *counts.entry(event.module).or_default() += 1;
        counts
    });

assert_eq!(counts.get("auth"), Some(&2));
```

This pattern is useful for JSONL, CSV-like records, telemetry events, and application logs when parsing and per-record processing are sufficiently substantial to justify worker and channel overhead. The example uses a deliberately small parser; a production parser should handle malformed input according to the application's error policy.

For a concrete JSONL example, the repository includes `examples/logstats.rs`, `examples/logreport.rs`, and shared parsing code in `examples/support/logs.rs`. Those examples compare serial aggregation, chunked aggregation, and source batching.

### 2.2 CPU-heavy independent work

Pipelane can distribute independent CPU-heavy jobs across lanes. Examples include:

- Rendering independent image rows or tiles.
- Applying the same numerical transform to many inputs.
- Computing document metadata or content fingerprints.
- Running independent simulation cases.
- Processing a collection of media or build artifacts.

A useful pattern is to attach an index to each job when the final result needs a particular position:

```rust
use pipelane::stream;

fn render_row(y: usize, width: usize) -> Vec<u8> {
    // Placeholder for a real row renderer.
    vec![y as u8; width]
}

let height = 24;
let width = 48;

let rows = stream(0..height)
    .pipe_n(4, move |y| (y, render_row(y, width)))
    .reduce(vec![Vec::new(); height], |mut rows, (y, row)| {
        rows[y] = row;
        rows
    });

assert_eq!(rows.len(), height);
```

The workers may finish rows in any order, but the index allows the caller-thread reduction to place each row in its intended position. The example demonstrates ordering restoration; it is not a complete image encoder.

Pipelane is most useful here when each item performs enough work to amortize channel communication and scheduling costs. For very small computations, a serial iterator or a data-parallel library may be simpler or faster.

### 2.3 Batch-oriented processing

Some workloads have relatively small per-item work but large input volumes. Sending one channel message for every source item can add overhead. `stream_batched` groups source values into messages:

```rust
use pipelane::stream_batched;

let multiples_of_seven = stream_batched(0_u64..40_000, 500)
    .filter_pipe_n(4, |value| value % 7 == 0)
    .count();

assert_eq!(multiples_of_seven, 5_715);
```

The important distinction is that batching applies to the source-to-first-stage channel. Stage closures still receive individual values; `stream_batched` does not change `pipe_n` into a closure that receives a `Vec<T>`.

If the application needs each worker to process a whole chunk as one unit, it can instead make chunks part of the iterator's item type and pass those chunks through `stream`:

```rust
use pipelane::stream;

let chunks = vec![vec![1, 2, 3], vec![4, 5, 6]];

let partial_sums = stream(chunks)
    .pipe_n(2, |chunk| chunk.into_iter().sum::<i32>())
    .reduce(0, |total, partial| total + partial);

assert_eq!(partial_sums, 21);
```

Choose a chunk size based on the actual workload. Larger chunks reduce message overhead but can increase latency, memory use, and load imbalance when chunk processing times vary.

### 2.4 Expanding records into multiple outputs

`flat_pipe_n` is useful when one input naturally produces zero or more outputs. Examples include splitting documents into tokens, expanding archive entries, extracting multiple measurements from one record, or generating tasks from a manifest.

```rust
use pipelane::stream;

let word_count = stream(vec![
    "bounded channels provide backpressure".to_owned(),
    "flat mapping expands values".to_owned(),
])
.flat_pipe_n(2, |line| {
    line.split_whitespace()
        .map(str::to_owned)
        .collect::<Vec<_>>()
})
.count();

assert_eq!(word_count, 7);
```

The closure returns any `IntoIterator` of output values. An input may produce no outputs, one output, or many outputs.

### 2.5 Branching into independent analyses

`tee` broadcasts every input value to every supplied branch. Each branch receives its own `Pipelane<T>` and returns a `Pipelane<U>`. Pipelane then merges the branch outputs into one output pipeline.

For example, one input stream can feed a “double” analysis and a “square” analysis:

```rust
use pipelane::{stream, Branch};

let branches: Vec<Branch<i32, (i32, &'static str)>> = vec![
    Box::new(|pipeline| pipeline.pipe(|value| (value * 2, "double"))),
    Box::new(|pipeline| pipeline.pipe(|value| (value * value, "square"))),
];

let mut results = stream(1..=3).tee(branches).to_vec();
results.sort_unstable();

assert_eq!(
    results,
    vec![
        (1, "square"),
        (2, "double"),
        (4, "double"),
        (4, "square"),
        (6, "double"),
        (9, "square"),
    ]
);
```

`tee` requires the input type to implement `Clone`, because each input is copied to every branch. Branch results are merged, so their output order is unspecified. Branches are not independent unbounded queues: the broadcast path uses bounded channels, and a slow branch can apply backpressure to the broadcast operation.

This pattern can support parallel analysis of the same event stream, such as deriving metrics and classifications. It is not a general-purpose join operator for combining unrelated input streams.

### 2.6 Streaming command-line tools and early termination

Pipelane can be useful in command-line programs that process a large or potentially infinite iterator and only need a prefix of the results.

```rust
use pipelane::stream;

let first_squares = stream(1_u64..)
    .pipe_n(4, |value| value * value)
    .first_n(10);

assert_eq!(first_squares.len(), 10);
```

`first_n` returns a `Vec<T>` directly; it is already a terminal operation. It takes the first values that arrive at its receiver, so when a multi-lane stage is involved, the returned values are not necessarily the first values in source order.

When `first_n` has collected enough values, it drops the downstream receiver. Channel closure propagates cancellation upstream as sends fail. This makes finite-prefix processing of infinite iterators possible.

## 3. Backpressure, batching, and memory

Pipelane connects stages with bounded Crossbeam channels. The channel capacity is currently 64 messages. When a downstream stage cannot keep up and its channel fills, an upstream send blocks until capacity becomes available or the receiver closes.

This provides **backpressure**: a fast producer cannot continue filling an unbounded queue between stages. The pipeline naturally slows at the point where downstream processing is constrained.

There are two important qualifications:

- The capacity is a limit on the number of channel messages, not a global byte or memory limit.
- A message may contain a large value or a batch of many values. Workers may also hold values while processing them, and several channels and stages may be active at once.

Therefore, bounded channels help control queue growth, but they do not guarantee a fixed upper bound on total process memory. Applications should still consider the size of values, batch size, number of stages, and work held in flight.

`stream_batched` can reduce the number of messages sent by the source by grouping values into batches. It does not make stage closures batch-aware: stages continue to receive individual items. If whole-chunk processing is desired, make a chunk a source item, as shown in the batch-oriented example above.

## 4. Choosing lanes and understanding ordering

A lane is a persistent worker thread for a stage. More lanes can increase concurrency when items are independent and the work is substantial enough to benefit from parallel execution. More lanes are not automatically better.

Consider these factors:

- **Work per item:** Tiny operations may cost less to run serially than to send through channels.
- **Available CPU capacity:** A large number of lanes can cause contention rather than improve throughput.
- **Stage balance:** A slow stage can become the bottleneck even if other stages have spare workers.
- **Work variability:** Multiple lanes can help when item processing times vary, because ready workers pull the next available input.
- **Memory and backpressure:** More active workers can mean more values being processed at once.

Start with one lane, measure the real workload, and increase lane counts where profiling shows a useful opportunity. Avoid selecting a lane count from CPU count alone without measuring the application.

Ordering rules are simple:

- `pipe` uses one worker and preserves input order.
- `pipe_n`, `filter_pipe_n`, and `flat_pipe_n` may reorder output when configured with more than one lane.
- `pipe_ordered_n`, `filter_pipe_ordered_n`, and `flat_pipe_ordered_n` preserve input order with any number of lanes.
- `tee` merges branch outputs, so the merged order is unspecified.
- `reduce`, `for_each`, `to_vec`, and `first_n` consume the order in which values reach the terminal operation.

If output must follow input order, use an `*_ordered_n` stage. If only final placement matters, you can instead carry a sequence number or key with each item and use it to restore the required order, as in the row-rendering example.

## 5. Cancellation and panics

Pipelane uses channel closure for cancellation. When a terminal operation such as `first_n` stops receiving values, upstream sends fail and stages stop forwarding work. This behavior is part of the pipeline design and is particularly useful for finite-prefix processing.

Terminal operations join the pipeline's worker threads. If a stage panics, the panic is propagated to the caller after thread cleanup. A panic in a `reduce` callback is also propagated after pipeline threads are joined.

Applications should still define their own policy for recoverable item-level errors. For example, a parsing stage may return `Option<Record>` or `Result<Record, Error>` and a later stage can filter or classify those values. On a pipeline of `Result` items, the `try_*` terminals stop at the first error to arrive and cancel the rest. A panic is not a substitute for ordinary input validation or error handling.

## 6. When Pipelane is a good fit

Pipelane is worth considering when:

- Input consists of many independent values.
- Processing can be expressed as a sequence of stages.
- One or more stages perform enough work to benefit from concurrent workers.
- Bounded queues and backpressure are useful.
- A synchronous, in-process design is appropriate.
- The application can tolerate unordered results from multi-lane stages, or can use the `*_ordered_n` stages.

Examples include log and event processing, batch validation, CPU-heavy transformations, independent rendering jobs, document processing, numerical workloads, and streaming CLI utilities.

## 7. When another approach may be better

Pipelane is not the best default for every concurrent workload.

| Workload or requirement                          | Why another approach may fit better                                                                    |
|--------------------------------------------------|--------------------------------------------------------------------------------------------------------|
| Very small per-item transformations              | Channel and thread coordination can cost more than the work itself. A normal iterator may be simpler.  |
| Async network or file I/O                        | Pipelane is synchronous and thread-based, not an async runtime. Blocking I/O occupies a worker thread. |
| Distributed processing                           | Pipelane runs within one process and does not distribute work across machines.                         |
| Strict global ordering across parallel workers   | `*_ordered_n` stages keep order within a stage, but `tee` merges its branches unordered.             |
| Dynamic worker scaling or workflow orchestration | Lane counts are selected when stages are built; Pipelane is not a scheduler or job orchestrator.       |
| A single data-parallel operation                 | A data-parallel library such as Rayon may be a more direct fit.                                        |

Synchronous I/O is not forbidden, but long blocking operations occupy worker threads and should be considered when choosing the number of lanes and the overall architecture.

## 8. Capabilities demonstrated in this repository

The repository includes examples that demonstrate several of these patterns:

| Example                  | Demonstrated behavior                                                             |
|--------------------------|-----------------------------------------------------------------------------------|
| `examples/demo.rs`       | Mapping, filtering, `tee`, flattening, and early cancellation                     |
| `examples/multi_lane.rs` | Multi-worker stages and unordered results                                         |
| `examples/perf.rs`       | CPU-heavy work, indexed result placement, and per-item/chunked/batched processing |
| `examples/logstats.rs`   | Serial, chunked, and batched JSONL aggregation                                    |
| `examples/logreport.rs`  | Processing generated or file-based JSONL input                                    |
| `examples/benchmark.rs`  | Repeated comparisons of serial, per-item, and batched source processing           |
| `examples/readme_bench.rs` | Ruby benchmark workloads with serial, Pipelane, and Rayon timings             |
| `examples/log_fanout.rs` | Ordered parsing, `tee` fan-out, and stopping on a read error                      |
| `examples/vs_rayon.rs`   | A project benchmark example comparing map workloads with Rayon                    |

These examples show how the current API can be used. They should not be read as universal performance claims: benchmark results depend on the machine, workload, lane count, batch size, and implementation details.

## 9. Design boundaries

Pipelane deliberately keeps a small execution model:

- Synchronous Rust API; no async runtime.
- Persistent OS worker threads for source and pipeline stages.
- Bounded Crossbeam channels between stages.
- Demand-driven workers sharing a stage input receiver.
- Ordering from single-lane and `*_ordered_n` stages; other multi-lane output is unordered.
- In-process processing; no distributed execution.
- Terminal operations run on the caller thread and join pipeline threads.

For API details and runnable method examples, see the [crate documentation](https://docs.rs/pipelane) and the repository's [README.md](../README.md)`.