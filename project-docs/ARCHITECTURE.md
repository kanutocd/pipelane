# Architecture

How `pipelane` 0.5.0 runs a pipeline. Everything is in `src/lib.rs`, and the only runtime dependency is `crossbeam-channel`.

A `Pipelane<T>` is a receiver of batches (`Vec<T>`), the join handles of every thread that feeds it, and the state those threads share. It also carries the batch size and, except as a `tee` branch input, a guard that cancels the pipeline if it is dropped unconsumed. Each stage takes one `Pipelane`, starts its threads at once and returns a new one.

## A whole pipeline

```mermaid
flowchart TB
    iter["Your iterator"] --> source["pl-source<br/>stream / stream_batched"]
    source -->|"bounded(64)"| unordered["Unordered stage: N lanes<br/>pipe, pipe_n, filter_pipe_n, flat_pipe_n"]
    unordered -->|"bounded(64)"| ordered["Ordered stage<br/>pipe_ordered_n and siblings"]
    ordered -->|"bounded(64)"| terminal["Terminal on the caller's thread<br/>drains, then joins"]

    shared[("Arc&lt;Shared&gt;")]
    source -.- shared
    unordered -.- shared
    ordered -.- shared
    terminal -.->|cancel| shared
```

The stages shown are an example; a pipeline chains any number of them in any order. A channel holds up to 64 batches. A full one blocks its sender, so a slow consumer slows every stage back to the source. A batch is one value, except under `stream_batched`; stage closures receive one value either way.

The lanes of an unordered stage pull from one receiver, and results leave in the order they finish. A stage asked for 0 lanes gets 1, and a stage with one lane keeps its input order.

## Inside an ordered stage

```mermaid
flowchart TB
    input["input channel"] --> feed["pl-N-feed"]
    feed -->|"1. reply receiver"| order["order queue, cap 64"]
    feed -->|"2. batch + reply sender"| jobs["job channel, cap min(lanes, 64)"]
    jobs --> l0["pl-N-0"]
    jobs --> l1["pl-N-1"]
    jobs --> l2["pl-N-2"]
    l0 --> r0["reply, cap 1"]
    l1 --> r1["reply, cap 1"]
    l2 --> r2["reply, cap 1"]
    order -->|"which reply is next"| join["pl-N-join"]
    r0 --> join
    r1 --> join
    r2 --> join
    join --> output["next bounded(64)"]
```

Each batch has its own reply channel. The feeder queues the receiver before it sends the job, so the join thread drains replies in input order. Every reply message says whether it ends its batch. A lane with more output than fits one batch sends it in several replies, and waits until the join thread gets to them.

The order queue also limits read-ahead: behind one slow batch, only about 64 more can be in flight, so lanes beyond that number sit idle. If a lane stops partway, the join thread emits nothing after the gap, so what comes out is always a prefix of the full result. With one lane, an ordered stage is a plain stage.

## `tee`

```mermaid
flowchart TB
    input["input channel"] --> cast["pl-tee-cast<br/>clones for each branch, moves into the last"]
    cast -->|"bounded(64)"| b0["Branch 0 stages"]
    cast -->|"bounded(64)"| b1["Branch 1 stages"]
    b0 --> f0["pl-tee-0"]
    b1 --> f1["pl-tee-1"]
    f0 --> out["one merged bounded(64)"]
    f1 --> out
```

Branches share the parent's `Shared`. A branch input has no cancel guard, so a branch that ignores its input leaves the others running. Calling a terminal method on a branch input panics. A branch may also return a pipeline built from its own source; `tee` links that pipeline's `Shared` to the parent's. Order across branches is not defined. With no branches, `tee` cancels what is upstream and returns an empty pipeline.

## Stopping

```mermaid
flowchart LR
    drop["Handle dropped"] --> cancel["cancelled = true"]
    early["first_n returns, a try_ terminal meets Err,<br/>or a terminal callback panics"] --> cancel
    panic["Source iterator, stage closure<br/>or T::clone panics"] --> flag["panicked = true"]
    flag --> cancel
    flag --> parent["Same for the parent pipeline"]
    closed["Every branch of an outermost<br/>tee has closed"] --> below["stopped_below = tee number"]
    cancel --> check["Threads check between items"]
    below --> check
```

- Stages and `tee`s are numbered in build order, with the source as 0. `stopped_below` stops only the threads built before a `tee` whose branches have all closed.
- A closed channel also stops a sender, so shutdown spreads upstream.
- A terminal joins every thread, then re-raises the panic of the first panicked thread in the order it joins them, which need not be the earliest in time. A panic in the terminal's own callback takes precedence.
- Dropping the handle does not wait for threads, and never re-raises a stage panic.
- Nothing can interrupt a source blocked inside `next()`. A terminal waits for it to return.

Two cases do not cancel an unbounded source. In one, every `tee` branch ignores its input and the upstream stage never emits. In the other, a `tee` nested in a branch has all its branches close, and the upstream stage emits once and then goes silent.

## Errors

`Result` values flow through like any other item. `try_pipe_n` maps the `Ok` values. `try_for_each`, `try_reduce` and `try_to_vec` stop at the first `Err` to reach them and cancel the pipeline. After a multi-lane unordered stage, which `Err` arrives first can differ between runs. `try_for_each` also stops on an `Err` returned by its callback.
