# Deferred API decisions

## 0.3.0 (decided 2026-12-22)

Add configuration later, only if a real workload needs it.

### Channel capacity and batch size

- **Decision:** keep capacity fixed at 64 messages and `batch_size` set by `stream_batched`. Document both; add no API.
- **Deferred:** `stream_with(src, Config { capacity, batch_size })`. Additive, but commits to these knobs before 1.0.
- **Revisit when:** a measured workload is limited by the capacity of 64, by memory in flight, or by one batch size applying to every stage.

### Thread spawn failure

- **Decision:** keep panicking, with a clear message and a `# Panics` section.
- **Deferred:** record the error and return it from `try_*` terminals. Avoids the panic but adds a parallel set of methods.
- **Revisit when:** a user needs to recover from thread exhaustion, for example in a long-running service that builds many pipelines.

## Known limitations

A `tee` branch that ignores its input and returns a separately created pipeline does not receive the outer cancellation flag. If that pipeline is sparse and unbounded, a terminal such as `first_n` can still hang.

A terminal method called inside a `tee` branch deadlocks.

Dropping an unconsumed `Pipelane` does not cancel it. A sparse stage on an unbounded source keeps running. Cancel on drop is undecided.
