//! A synchronous pipeline DSL over persistent worker threads.
//!
//! Each stage is a set of persistent worker threads connected by bounded
//! crossbeam channels. Terminal operations run in the caller's thread.
//!
//! ```
//! use pipelane::stream;
//!
//! let total = stream(1..=10)
//!     .pipe(|x| x * 2)
//!     .filter_pipe_n(2, |x| x % 4 == 0)
//!     .reduce(0, |sum, x| sum + x);
//! assert_eq!(total, 60);
//! ```
//!
//! Mapping to ractor-pipeline:
//!
//! ```text
//! stream(src)              -> stream(iter)            feeder thread
//! .pipe { }                -> .pipe(f)                1 worker
//! .pipe(lanes: n) { }      -> .pipe_n(n, f)           n workers sharing one MPMC
//!                                                     receiver = demand-driven pull
//! .filter_pipe { }         -> .filter_pipe_n(n, p)
//! .flat_pipe { }           -> .flat_pipe_n(n, f)
//! .tee(a, b)               -> .tee(vec![a, b])        broadcast, merged output
//! .reduce/.to_a/.count     -> .reduce/.to_vec/.count
//! .first(n)                -> .first_n(n)             cancels upstream
//! ```
//!
//! Cancellation: dropping a downstream `Receiver` makes upstream sends fail;
//! stages stop on failed sends, cascading cancellation toward the source.
//!
//! Panics: a panicking stage closes its channels. When one lane of a
//! multi-lane stage panics, its sibling lanes stop after their current item, so
//! the failure surfaces promptly instead of after the remaining input is
//! processed. Other stages stop between items; terminal operations join every
//! pipeline thread and re-raise the first stage panic in the caller. A panic in
//! a `reduce` callback is re-raised after the pipeline threads are joined.
//!
//! A terminal operation that stops early (or a stage panic) also raises a
//! pipeline-wide cancellation flag, checked between items, so stages that have
//! nothing left to send still stop. A source iterator blocked inside `next()`
//! cannot be interrupted. Dropping an unconsumed pipeline raises the same flag.
//!
//! Multi-lane output is unordered, except from the `*_ordered_n` stages.
//! `Result` items have `try_*` methods that stop at the first error.
//!
//! [`stream_batched`] can group source values
//! into bounded-channel messages while stage closures still receive one value.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use crossbeam_channel::{bounded, Receiver, Sender};
use std::fmt;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::thread::{self, JoinHandle};

/// Channel capacity between stages (backpressure).
const CAP: usize = 64;

/// Largest batch buffer allocated up front; larger batches grow as they fill.
const MAX_PREALLOC: usize = 1024;

fn batch_buffer<T>(batch_size: usize) -> Vec<T> {
    Vec::with_capacity(batch_size.min(MAX_PREALLOC))
}

/// State shared by every thread of one pipeline, including `tee` branches.
#[derive(Default)]
struct Shared {
    /// Raised when the pipeline stops early or a stage worker panics.
    cancelled: AtomicBool,
    /// Numbers stages and `tee`s in build order; the source is 0.
    stages: AtomicUsize,
    /// Threads numbered below this feed only closed `tee` branches.
    stopped_below: AtomicUsize,
    /// Separately created pipelines merged in by `tee`, with that `tee`'s number.
    linked: Mutex<Vec<(usize, Arc<Shared>)>>,
    /// Set when a stage worker of this pipeline panicked.
    panicked: AtomicBool,
    /// The pipeline this one was merged into, so a panic can reach it.
    parent: Mutex<Weak<Shared>>,
}

impl Shared {
    /// Stop everything.
    fn cancel(&self) {
        let linked = self.linked.lock().unwrap_or_else(PoisonError::into_inner);
        self.cancelled.store(true, Ordering::Release);
        linked.iter().for_each(|(_, other)| other.cancel());
    }

    /// Stop only what was built before the `tee` numbered `tee`.
    fn stop_before(&self, tee: usize) {
        let linked = self.linked.lock().unwrap_or_else(PoisonError::into_inner);
        self.stopped_below.fetch_max(tee, Ordering::AcqRel);
        for (number, other) in linked.iter() {
            if *number < tee {
                other.cancel();
            }
        }
    }

    /// Cancel this pipeline and every pipeline it was merged into.
    fn panic(&self) {
        self.panicked.store(true, Ordering::Release);
        self.cancel();
        let parent = self.parent.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(parent) = parent.upgrade() {
            parent.panic();
        }
    }

    fn link(self: &Arc<Self>, tee: usize, other: Arc<Shared>) {
        *other.parent.lock().unwrap_or_else(PoisonError::into_inner) = Arc::downgrade(self);
        {
            let mut linked = self.linked.lock().unwrap_or_else(PoisonError::into_inner);
            if self.is_stopped(tee) {
                other.cancel();
            }
            linked.push((tee, Arc::clone(&other)));
        }
        // The other pipeline may have panicked before it was linked.
        if other.panicked.load(Ordering::Acquire) {
            self.panic();
        }
    }

    fn is_stopped(&self, number: usize) -> bool {
        self.cancelled.load(Ordering::Acquire)
            || number < self.stopped_below.load(Ordering::Acquire)
    }
}

/// Cancels the pipeline when its handle is dropped. `tee` branch inputs have
/// none, so a branch that ignores its input leaves its siblings running.
struct CancelOnDrop(Option<Arc<Shared>>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(shared) = &self.0 {
            shared.cancel();
        }
    }
}

/// Cancels the pipeline when a stage worker unwinds from a panic.
struct PanicGuard<'a>(&'a Shared);

impl Drop for PanicGuard<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            self.0.panic();
        }
    }
}

/// Spawn a named pipeline thread. Panics if the OS refuses to create it.
fn spawn(name: String, f: impl FnOnce() + Send + 'static) -> JoinHandle<()> {
    thread::Builder::new()
        .name(name)
        .spawn(f)
        .unwrap_or_else(|error| panic!("pipelane: failed to spawn thread: {error}"))
}

/// A pipeline receiver and the worker threads that produce its values.
///
/// Pipelines are normally created with [`stream`] and consumed with a terminal
/// method such as [`Pipelane::to_vec`].
///
/// Threads start as soon as a stage is built. Dropping a pipeline without
/// consuming it cancels the work: stages stop between items, so side effects
/// may be incomplete, and stage panics are never reported. Drop does not wait
/// for the threads to exit.
///
/// Each channel holds up to 64 messages. A message is a batch of up to
/// `batch_size` values (see [`stream_batched`]), and every later stage keeps
/// that batch size, so it affects memory use and latency throughout.
///
/// Threads are named `pl-source`, `pl-<stage>-<lane>`, `pl-<stage>-feed` and
/// `pl-<stage>-join` (ordered stages), `pl-tee-<branch>` and
/// `pl-tee-cast`.
///
/// # Panics
///
/// Building a source or stage panics if the OS refuses to create a thread.
#[must_use = "a pipeline does its work eagerly; consume it with a terminal operation"]
pub struct Pipelane<T> {
    rx: Receiver<Vec<T>>,
    batch_size: usize,
    handles: Vec<JoinHandle<()>>,
    shared: Arc<Shared>,
    /// `None` for pipelines built on a `tee` branch input.
    guard: Option<CancelOnDrop>,
}

impl<T> fmt::Debug for Pipelane<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pipelane")
            .field("batch_size", &self.batch_size)
            .field("threads", &self.handles.len())
            .finish_non_exhaustive()
    }
}

/// A branch for [`Pipelane::tee`], taking its broadcast pipeline and returning
/// a pipeline whose output is merged with the other branches.
///
/// ```
/// use pipelane::{stream, Branch};
/// let branch: Branch<i32, i32> = Box::new(|pipeline| pipeline.pipe(|x| x + 1));
/// assert_eq!(stream(vec![1]).tee(vec![branch]).to_vec(), vec![2]);
/// ```
pub type Branch<T, U> = Box<dyn FnOnce(Pipelane<T>) -> Pipelane<U>>;

/// Source stage. Works with infinite iterators (`stream(1..)`), because the
/// feeder stops as soon as downstream closes.
///
/// Cancellation is observed when the feeder next sends, and terminal operations
/// join the feeder thread. If the iterator blocks inside `next()` (for example
/// while reading a socket), a cancelled pipeline does not finish until that
/// call returns.
///
/// ```
/// use pipelane::stream;
/// assert_eq!(stream(vec![1, 2, 3]).to_vec(), vec![1, 2, 3]);
/// ```
pub fn stream<I>(src: I) -> Pipelane<I::Item>
where
    I: IntoIterator + Send + 'static,
    I::Item: Send + 'static,
{
    stream_batched(src, 1)
}

/// Source stage that sends groups of values through the first bounded channel.
/// Stage closures still receive individual values. A batch size of zero uses
/// one.
///
/// A batch is sent only when it is full or the source ends, so a slow source
/// delays the first value. One lane processes a whole batch: if a batch covers
/// the entire input, extra lanes sit idle. Cancellation stops source iteration after the current item.
///
/// Terminal operations join the source thread. If the iterator is blocked
/// inside `next()` (stdin, a socket), they cannot return until it yields or
/// ends. Use a source with a read timeout when prompt cancellation matters.
///
/// ```
/// use pipelane::stream_batched;
/// assert_eq!(stream_batched(1..=5, 2).to_vec(), vec![1, 2, 3, 4, 5]);
/// ```
pub fn stream_batched<I>(src: I, batch_size: usize) -> Pipelane<I::Item>
where
    I: IntoIterator + Send + 'static,
    I::Item: Send + 'static,
{
    let batch_size = batch_size.max(1);
    let (tx, rx) = bounded(CAP);
    let shared = Arc::new(Shared::default());
    let source_shared = Arc::clone(&shared);
    let h = spawn("pl-source".into(), move || {
        let _guard = PanicGuard(&source_shared);
        let mut batch = batch_buffer(batch_size);
        for item in src {
            if source_shared.is_stopped(0) {
                return;
            }
            batch.push(item);
            if batch.len() == batch_size {
                if tx.send(std::mem::take(&mut batch)).is_err() {
                    break; // downstream cancelled
                }
                batch = batch_buffer(batch_size);
            }
        }
        if !batch.is_empty() {
            let _sent = tx.send(batch).is_ok(); // failure means downstream cancelled; source is done
        }
    });
    Pipelane {
        rx,
        batch_size,
        handles: vec![h],
        guard: Some(CancelOnDrop(Some(Arc::clone(&shared)))),
        shared,
    }
}

impl<T: Send + 'static> Pipelane<T> {
    /// Generic stage builder: `lanes` workers pull from one shared receiver.
    /// `work` returns false when downstream is closed.
    fn stage<U, F>(self, lanes: usize, work: F) -> Pipelane<U>
    where
        U: Send + 'static,
        F: Fn(T, &mut dyn FnMut(U) -> bool) -> bool + Send + Sync + 'static,
    {
        // Destructure so our own `rx` is dropped at the end of this fn;
        // otherwise upstream would never see the channel close.
        let Pipelane {
            rx,
            batch_size,
            mut handles,
            shared,
            guard,
        } = self;
        let (tx, out) = bounded(CAP);
        let work = Arc::new(work);
        let stage = shared.stages.fetch_add(1, Ordering::Relaxed) + 1;

        for lane in 0..lanes.max(1) {
            let (rx, tx, work, shared) = (
                rx.clone(),
                tx.clone(),
                Arc::clone(&work),
                Arc::clone(&shared),
            );
            handles.push(spawn(format!("pl-{stage}-{lane}"), move || {
                let _guard = PanicGuard(&shared);
                for input_batch in rx {
                    if shared.is_stopped(stage) {
                        break;
                    }
                    let mut output_batch = batch_buffer(batch_size);
                    let mut cancelled = false;
                    for item in input_batch {
                        if shared.is_stopped(stage) {
                            cancelled = true;
                            break;
                        }
                        let mut emit = |value| {
                            output_batch.push(value);
                            if output_batch.len() == batch_size {
                                let full_batch = std::mem::take(&mut output_batch);
                                if tx.send(full_batch).is_err() {
                                    cancelled = true;
                                    return false;
                                }
                            }
                            true
                        };
                        if !work(item, &mut emit) {
                            cancelled = true;
                            break;
                        }
                        if cancelled {
                            break;
                        }
                    }
                    if !output_batch.is_empty() && tx.send(output_batch).is_err() {
                        break;
                    }
                    if cancelled {
                        break;
                    }
                }
            }));
        }
        Pipelane {
            rx: out,
            batch_size,
            handles,
            shared,
            guard,
        }
    }

    /// Like [`Self::stage`], but emits results in input order. A dispatcher
    /// gives each batch its own reply channel, and a collector drains those
    /// channels in dispatch order. Each message says whether it ends its batch,
    /// so output is always a gap-free prefix, even when a worker stops early.
    fn ordered_stage<U, F>(self, lanes: usize, work: F) -> Pipelane<U>
    where
        U: Send + 'static,
        F: Fn(T, &mut dyn FnMut(U) -> bool) -> bool + Send + Sync + 'static,
    {
        if lanes <= 1 {
            return self.stage(1, work); // one lane is already ordered
        }
        let Pipelane {
            rx,
            batch_size,
            mut handles,
            shared,
            guard,
        } = self;
        let (tx, out) = bounded(CAP);
        let (job_tx, job_rx) = bounded::<(Vec<T>, Sender<(Vec<U>, bool)>)>(lanes.min(CAP));
        let (order_tx, order_rx) = bounded::<Receiver<(Vec<U>, bool)>>(CAP);
        let work = Arc::new(work);
        let stage = shared.stages.fetch_add(1, Ordering::Relaxed) + 1;

        let feed_shared = Arc::clone(&shared);
        handles.push(spawn(format!("pl-{stage}-feed"), move || {
            for batch in rx {
                if feed_shared.is_stopped(stage) {
                    break;
                }
                let (reply_tx, reply_rx) = bounded(1);
                // Order first: the collector must know of a batch before its output.
                if order_tx.send(reply_rx).is_err() || job_tx.send((batch, reply_tx)).is_err() {
                    break;
                }
            }
        }));

        for lane in 0..lanes {
            let (jobs, work, shared) = (job_rx.clone(), Arc::clone(&work), Arc::clone(&shared));
            handles.push(spawn(format!("pl-{stage}-{lane}"), move || {
                let _guard = PanicGuard(&shared);
                for (input_batch, reply) in jobs {
                    let mut output_batch = batch_buffer(batch_size);
                    let mut cancelled = false;
                    for item in input_batch {
                        if shared.is_stopped(stage) {
                            return;
                        }
                        let mut emit = |value| {
                            output_batch.push(value);
                            if output_batch.len() == batch_size {
                                let full_batch = std::mem::take(&mut output_batch);
                                if reply.send((full_batch, false)).is_err() {
                                    cancelled = true;
                                    return false;
                                }
                            }
                            true
                        };
                        if !work(item, &mut emit) || cancelled {
                            return;
                        }
                    }
                    // The last message of a batch, even when it is empty.
                    if reply.send((output_batch, true)).is_err() {
                        return;
                    }
                }
            }));
        }

        let join_shared = Arc::clone(&shared);
        handles.push(spawn(format!("pl-{stage}-join"), move || {
            'collect: for reply in &order_rx {
                loop {
                    // A disconnect means a worker stopped partway: emit
                    // nothing after the gap.
                    let Ok((batch, last)) = reply.recv() else {
                        break 'collect;
                    };
                    if join_shared.is_stopped(stage)
                        || (!batch.is_empty() && tx.send(batch).is_err())
                    {
                        break 'collect;
                    }
                    if last {
                        break;
                    }
                }
            }
            drop(tx);
            // Drop unread reply channels, or their workers stay blocked on them.
            order_rx.iter().for_each(drop);
        }));

        Pipelane {
            rx: out,
            batch_size,
            handles,
            shared,
            guard,
        }
    }

    // ---- stages ------------------------------------------------------

    /// Map values with one persistent worker, preserving input order.
    ///
    /// ```
    /// use pipelane::stream;
    /// assert_eq!(stream(vec![1, 2]).pipe(|x| x * 2).to_vec(), vec![2, 4]);
    /// ```
    pub fn pipe<U, F>(self, f: F) -> Pipelane<U>
    where
        U: Send + 'static,
        F: Fn(T) -> U + Send + Sync + 'static,
    {
        self.pipe_n(1, f)
    }

    /// Map values with `lanes` demand-driven workers; output order is not
    /// preserved when more than one lane is used. Zero lanes uses one worker.
    ///
    /// ```
    /// use pipelane::stream;
    /// let mut values = stream(vec![1, 2]).pipe_n(2, |x| x * 2).to_vec();
    /// values.sort_unstable();
    /// assert_eq!(values, vec![2, 4]);
    /// ```
    pub fn pipe_n<U, F>(self, lanes: usize, f: F) -> Pipelane<U>
    where
        U: Send + 'static,
        F: Fn(T) -> U + Send + Sync + 'static,
    {
        self.stage(lanes, move |x, emit| emit(f(x)))
    }

    /// Keep values matching `pred`, forwarding the original value.
    /// Zero lanes uses one worker; multiple lanes may reorder output.
    ///
    /// ```
    /// use pipelane::stream;
    /// assert_eq!(stream(vec![1, 2, 3]).filter_pipe_n(1, |x| x % 2 == 1).to_vec(), vec![1, 3]);
    /// ```
    pub fn filter_pipe_n<F>(self, lanes: usize, pred: F) -> Pipelane<T>
    where
        F: Fn(&T) -> bool + Send + Sync + 'static,
    {
        self.stage(lanes, move |x, emit| !pred(&x) || emit(x))
    }

    /// Map each input to zero or more output values.
    /// Zero lanes uses one worker; multiple lanes may reorder output.
    ///
    /// ```
    /// use pipelane::stream;
    /// assert_eq!(stream(vec![1, 2]).flat_pipe_n(1, |x| vec![x, x]).count(), 4);
    /// ```
    pub fn flat_pipe_n<U, I, F>(self, lanes: usize, f: F) -> Pipelane<U>
    where
        U: Send + 'static,
        I: IntoIterator<Item = U>,
        F: Fn(T) -> I + Send + Sync + 'static,
    {
        self.stage(lanes, move |x, emit| {
            for value in f(x) {
                if !emit(value) {
                    return false;
                }
            }
            true
        })
    }

    /// Like [`Pipelane::pipe_n`], in order.
    /// Output keeps input order. One slow input holds back later output, and
    /// each batch costs a reply channel and extra thread handoffs, so prefer
    /// [`stream_batched`] when the work per item is small.
    /// Zero lanes uses one worker.
    ///
    /// While one batch is slow, a lane that finishes a later batch with output
    /// waits for its turn before taking more work. Lanes keep going past
    /// batches with no output until about 64 batches are queued, so lanes
    /// beyond that number add nothing. The same applies to the other
    /// `*_ordered_n` stages.
    ///
    /// ```
    /// use pipelane::stream;
    /// assert_eq!(stream(vec![1, 2, 3]).pipe_ordered_n(2, |x| x * 2).to_vec(), vec![2, 4, 6]);
    /// ```
    pub fn pipe_ordered_n<U, F>(self, lanes: usize, f: F) -> Pipelane<U>
    where
        U: Send + 'static,
        F: Fn(T) -> U + Send + Sync + 'static,
    {
        self.ordered_stage(lanes, move |x, emit| emit(f(x)))
    }

    /// Like [`Pipelane::filter_pipe_n`], in order.
    /// Output keeps input order. One slow input holds back later output, and
    /// each batch costs a reply channel and extra thread handoffs, so prefer
    /// [`stream_batched`] when the work per item is small.
    /// Zero lanes uses one worker.
    ///
    /// ```
    /// use pipelane::stream;
    /// let odd = stream(1..=6).filter_pipe_ordered_n(2, |x| x % 2 == 1);
    /// assert_eq!(odd.to_vec(), vec![1, 3, 5]);
    /// ```
    pub fn filter_pipe_ordered_n<F>(self, lanes: usize, pred: F) -> Pipelane<T>
    where
        F: Fn(&T) -> bool + Send + Sync + 'static,
    {
        self.ordered_stage(lanes, move |x, emit| !pred(&x) || emit(x))
    }

    /// Like [`Pipelane::flat_pipe_n`], in order.
    /// Output keeps input order. One slow input holds back later output, and
    /// each batch costs a reply channel and extra thread handoffs, so prefer
    /// [`stream_batched`] when the work per item is small.
    /// Zero lanes uses one worker.
    ///
    /// ```
    /// use pipelane::stream;
    /// let pairs = stream(vec![1, 2]).flat_pipe_ordered_n(2, |x| vec![x, x]);
    /// assert_eq!(pairs.to_vec(), vec![1, 1, 2, 2]);
    /// ```
    pub fn flat_pipe_ordered_n<U, I, F>(self, lanes: usize, f: F) -> Pipelane<U>
    where
        U: Send + 'static,
        I: IntoIterator<Item = U>,
        F: Fn(T) -> I + Send + Sync + 'static,
    {
        self.ordered_stage(lanes, move |x, emit| {
            for value in f(x) {
                if !emit(value) {
                    return false;
                }
            }
            true
        })
    }

    /// Broadcast each element to every branch; outputs are merged (unordered).
    /// With no branches the result is empty and upstream work is cancelled.
    /// A branch that closes its input stops receiving; the others continue.
    ///
    /// Terminal methods panic when called on a branch input or on stages built
    /// from it: branches are built before broadcasting starts.
    ///
    /// ```
    /// use pipelane::{stream, Branch};
    /// let branch: Branch<i32, i32> = Box::new(|p| p.pipe(|x| x * 2));
    /// assert_eq!(stream(vec![2, 3]).tee(vec![branch]).to_vec(), vec![4, 6]);
    /// ```
    pub fn tee<U>(self, branches: Vec<Branch<T, U>>) -> Pipelane<U>
    where
        T: Clone,
        U: Send + 'static,
    {
        let Pipelane {
            rx,
            batch_size,
            mut handles,
            shared,
            guard,
        } = self;
        let (out_tx, out_rx) = bounded(CAP);
        // Taken before the branches are built, so their stages number higher.
        let tee = shared.stages.fetch_add(1, Ordering::Relaxed) + 1;
        if branches.is_empty() {
            // Nothing to broadcast to: cancel upstream and return an empty,
            // already-closed pipeline instead of draining the source.
            if guard.is_some() {
                shared.stop_before(tee);
            }
            drop(rx);
            drop(out_tx);
            return Pipelane {
                rx: out_rx,
                batch_size,
                handles,
                shared,
                guard,
            };
        }
        let mut branch_txs = Vec::new();

        for (branch, build) in branches.into_iter().enumerate() {
            let (btx, brx) = bounded(CAP);
            branch_txs.push(btx);

            let Pipelane {
                rx: branch_out,
                handles: bh,
                guard: branch_guard,
                ..
            } = build(Pipelane {
                rx: brx,
                batch_size,
                handles: Vec::new(),
                shared: Arc::clone(&shared),
                guard: None,
            });
            handles.extend(bh);

            // A branch may return a separately created pipeline. Keep it
            // running, and cancel it when this one is cancelled.
            if let Some(other) = branch_guard.and_then(|mut guard| guard.0.take()) {
                if !Arc::ptr_eq(&other, &shared) {
                    shared.link(tee, other);
                }
            }

            // merge this branch's output into the shared output channel
            let out_tx = out_tx.clone();
            handles.push(spawn(format!("pl-tee-{branch}"), move || {
                for output_batch in branch_out {
                    if out_tx.send(output_batch).is_err() {
                        break;
                    }
                }
            }));
        }
        drop(out_tx);

        // broadcaster
        let cast_shared = Arc::clone(&shared);
        let in_branch = guard.is_none();
        handles.push(spawn("pl-tee-cast".into(), move || {
            let _guard = PanicGuard(&cast_shared); // `T::clone` may panic
            for input_batch in rx {
                if cast_shared.is_stopped(tee) {
                    return;
                }
                // Drop branches that have closed their input; feed the rest.
                let mut i = 0;
                while i + 1 < branch_txs.len() {
                    if branch_txs[i].send(input_batch.clone()).is_ok() {
                        i += 1;
                    } else {
                        branch_txs.remove(i);
                    }
                }
                if let Some(last) = branch_txs.pop() {
                    if last.send(input_batch).is_ok() {
                        branch_txs.push(last);
                    }
                }
                if branch_txs.is_empty() {
                    if !in_branch {
                        cast_shared.stop_before(tee);
                    }
                    return;
                }
            }
        }));

        Pipelane {
            rx: out_rx,
            batch_size,
            handles,
            shared,
            guard,
        }
    }

    // ---- terminal operations (run in the caller thread) ---------------

    fn finish(handles: Vec<JoinHandle<()>>) {
        let mut first_panic = None;
        for h in handles {
            if let Err(panic) = h.join() {
                if first_panic.is_none() {
                    first_panic = Some(panic);
                }
            }
        }
        if let Some(panic) = first_panic {
            resume_unwind(panic); // re-raise the first stage panic after joining every thread
        }
    }

    /// A terminal on a branch input would wait for a broadcaster that has not
    /// started yet.
    fn assert_not_branch_input(&self) {
        assert!(
            self.guard.is_some(),
            "pipelane: a terminal method cannot be called on a tee branch input"
        );
    }

    /// Fold every output into an accumulator, then join all pipeline threads.
    ///
    /// ```
    /// use pipelane::stream;
    /// assert_eq!(stream(vec![1, 2, 3]).reduce(0, |sum, x| sum + x), 6);
    /// ```
    pub fn reduce<A>(self, init: A, mut f: impl FnMut(A, T) -> A) -> A {
        self.assert_not_branch_input();
        let Pipelane {
            rx,
            handles,
            shared,
            ..
        } = self;
        let result = catch_unwind(AssertUnwindSafe(|| {
            let mut acc = init;
            for batch in rx.iter() {
                for x in batch {
                    acc = f(acc, x);
                }
            }
            acc
        }));
        drop(rx); // close the pipeline before joining after a callback panic

        match result {
            Ok(acc) => {
                Self::finish(handles);
                acc
            }
            Err(panic) => {
                shared.cancel();
                // The callback panic is the primary failure. Join every worker
                // before resuming it; a simultaneous worker panic is secondary.
                let _ = catch_unwind(AssertUnwindSafe(|| Self::finish(handles)));
                resume_unwind(panic)
            }
        }
    }

    /// Run `f` once for each output, then join all pipeline threads.
    ///
    /// ```
    /// use pipelane::stream;
    /// let mut values = Vec::new();
    /// stream(vec![1, 2]).for_each(|x| values.push(x));
    /// assert_eq!(values, vec![1, 2]);
    /// ```
    pub fn for_each(self, mut f: impl FnMut(T)) {
        self.reduce((), |_, x| f(x))
    }

    /// Collect all outputs into a vector, then join all pipeline threads.
    ///
    /// ```
    /// use pipelane::stream;
    /// assert_eq!(stream(vec![1, 2]).to_vec(), vec![1, 2]);
    /// ```
    pub fn to_vec(self) -> Vec<T> {
        self.reduce(Vec::new(), |mut v, x| {
            v.push(x);
            v
        })
    }

    /// Count all outputs, then join all pipeline threads.
    ///
    /// ```
    /// use pipelane::stream;
    /// assert_eq!(stream(vec![1, 2, 3]).count(), 3);
    /// ```
    pub fn count(self) -> usize {
        self.reduce(0, |n, _| n + 1)
    }

    /// Take n elements, then cancel the rest of the pipeline.
    ///
    /// Returning waits for the source thread, so a source blocked inside
    /// `next()` delays the result until it yields or ends.
    ///
    /// ```
    /// use pipelane::stream;
    /// assert_eq!(stream(1..).first_n(3), vec![1, 2, 3]);
    /// ```
    pub fn first_n(self, n: usize) -> Vec<T> {
        self.assert_not_branch_input();
        let Pipelane {
            rx,
            handles,
            shared,
            ..
        } = self;
        let out: Vec<T> = rx.iter().flatten().take(n).collect();
        shared.cancel(); // stops stages that have nothing left to send
        drop(rx); // closes the channel -> cascade upstream
        Self::finish(handles);
        out
    }
}

/// Methods for pipelines that carry `Result` items.
///
/// The `try_*` terminals return the first error to **arrive** and cancel the
/// rest of the pipeline. That is the first in source order only if every
/// earlier stage preserves order: single-lane or `*_ordered_n` stages, and no
/// `tee`. For an ordered multi-lane step, use
/// `pipe_ordered_n(lanes, move |item| item.and_then(&f))`.
///
/// Like [`Pipelane::first_n`], they still wait for a source blocked inside
/// `next()`.
impl<T: Send + 'static, E: Send + 'static> Pipelane<Result<T, E>> {
    /// Apply `f` to `Ok` values and pass errors through, on `lanes` workers.
    /// Zero lanes uses one worker; multiple lanes may reorder output.
    ///
    /// ```
    /// use pipelane::stream;
    /// let values = stream(vec!["1", "2"])
    ///     .pipe(|s| s.parse::<u32>())
    ///     .try_pipe_n(1, |n| Ok(n * 10))
    ///     .try_to_vec();
    /// assert_eq!(values, Ok(vec![10, 20]));
    /// ```
    pub fn try_pipe_n<U, F>(self, lanes: usize, f: F) -> Pipelane<Result<U, E>>
    where
        U: Send + 'static,
        F: Fn(T) -> Result<U, E> + Send + Sync + 'static,
    {
        self.pipe_n(lanes, move |item| item.and_then(&f))
    }

    /// Collect every `Ok` value, or return the first error to arrive.
    ///
    /// ```
    /// use pipelane::stream;
    /// let result = stream(1_u32..)
    ///     .pipe(|n| if n < 3 { Ok(n) } else { Err("too big") })
    ///     .try_to_vec();
    /// assert_eq!(result, Err("too big"));
    /// ```
    ///
    /// # Panics
    ///
    /// Re-raises a stage panic, which takes precedence over an error.
    pub fn try_to_vec(self) -> Result<Vec<T>, E> {
        self.try_fold(Vec::new(), |mut values, value| {
            values.push(value);
            Ok(values)
        })
    }

    /// Fold `Ok` values until the stream ends or an error arrives.
    ///
    /// ```
    /// use pipelane::stream;
    /// let numbers = stream(vec!["1", "2"]).pipe(|s| s.parse::<u32>());
    /// assert_eq!(numbers.try_reduce(0, |sum, n| sum + n), Ok(3));
    /// ```
    ///
    /// # Panics
    ///
    /// Re-raises a panic from `f` or a stage, which takes precedence over an error.
    pub fn try_reduce<A>(self, init: A, mut f: impl FnMut(A, T) -> A) -> Result<A, E> {
        self.try_fold(init, |acc, value| Ok(f(acc, value)))
    }

    /// Run `f` for each `Ok` value until the stream or `f` returns an error.
    ///
    /// ```
    /// use pipelane::stream;
    /// let mut seen = Vec::new();
    /// let result = stream(1_u32..)
    ///     .pipe(Ok::<u32, &str>)
    ///     .try_for_each(|n| {
    ///         seen.push(n);
    ///         if n < 2 { Ok(()) } else { Err("enough") }
    ///     });
    /// assert_eq!(result, Err("enough"));
    /// assert_eq!(seen, vec![1, 2]);
    /// ```
    ///
    /// # Panics
    ///
    /// Re-raises a panic from `f` or a stage, which takes precedence over an error.
    pub fn try_for_each(self, mut f: impl FnMut(T) -> Result<(), E>) -> Result<(), E> {
        self.try_fold((), |(), value| f(value))
    }

    fn try_fold<A>(self, init: A, mut f: impl FnMut(A, T) -> Result<A, E>) -> Result<A, E> {
        self.assert_not_branch_input();
        let Pipelane {
            rx,
            handles,
            shared,
            ..
        } = self;
        let result = catch_unwind(AssertUnwindSafe(|| {
            let mut acc = init;
            for batch in rx.iter() {
                for item in batch {
                    acc = f(acc, item?)?;
                }
            }
            Ok(acc)
        }));
        // Stop stages that have nothing left to send before joining them.
        if !matches!(result, Ok(Ok(_))) {
            shared.cancel();
        }
        drop(rx);

        match result {
            Ok(outcome) => {
                Self::finish(handles);
                outcome
            }
            Err(panic) => {
                let _ = catch_unwind(AssertUnwindSafe(|| Self::finish(handles)));
                resume_unwind(panic)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossbeam_channel::RecvTimeoutError;
    use std::any::Any;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    /// Run `f` on its own thread and fail the test instead of hanging CI.
    fn completes_within<R: Send + 'static>(f: impl FnOnce() -> R + Send + 'static) -> R {
        let (tx, rx) = bounded(1);
        thread::spawn(move || {
            let _ = tx.send(f());
        });
        match rx.recv_timeout(Duration::from_secs(5)) {
            Ok(value) => value,
            Err(RecvTimeoutError::Timeout) => {
                panic!("pipeline did not complete within five seconds")
            }
            Err(RecvTimeoutError::Disconnected) => panic!("test thread panicked"),
        }
    }

    /// Like `completes_within`, but expects `f` to panic and returns the payload.
    fn panics_within<R: Send + 'static>(
        f: impl FnOnce() -> R + Send + 'static,
    ) -> Box<dyn Any + Send> {
        completes_within(move || catch_unwind(AssertUnwindSafe(f)).err())
            .expect("pipeline completed without panicking")
    }

    #[test]
    fn map_filter_reduce() {
        let sum = completes_within(|| {
            stream(1..=10)
                .pipe(|x| x * 2)
                .filter_pipe_n(4, |x| x % 4 == 0)
                .reduce(0, |a, x| a + x)
        });
        assert_eq!(sum, 4 + 8 + 12 + 16 + 20);
    }

    #[test]
    fn first_cancels_infinite_stream() {
        let v = completes_within(|| stream(1..).pipe(|x: u64| x * x).first_n(3));
        assert_eq!(v, vec![1, 4, 9]);
    }

    #[test]
    fn batched_source_preserves_values_through_item_stages() {
        let mut values = completes_within(|| {
            stream_batched(1..=10, 3)
                .pipe(|x| x * 2)
                .filter_pipe_n(2, |x| x % 4 == 0)
                .to_vec()
        });
        values.sort_unstable();
        assert_eq!(values, vec![4, 8, 12, 16, 20]);
    }

    #[test]
    fn batched_source_with_zero_batch_size_uses_single_items() {
        let values = completes_within(|| stream_batched(vec![1, 2, 3], 0).to_vec());
        assert_eq!(values, vec![1, 2, 3]);
    }

    #[test]
    fn batched_source_handles_empty_and_infinite_inputs() {
        let empty = completes_within(|| stream_batched(Vec::<i32>::new(), 4).count());
        let prefix = completes_within(|| stream_batched(1.., 5).first_n(7));
        assert_eq!(empty, 0);
        assert_eq!(prefix, (1..=7).collect::<Vec<_>>());
    }

    #[test]
    fn batch_sizes_around_input_length_keep_every_value() {
        for batch_size in [1, 2, 3, 9, 10, 11, 100] {
            let mut values = completes_within(move || {
                stream_batched(0_u32..10, batch_size)
                    .pipe_n(3, |x| x)
                    .filter_pipe_n(2, |_| true)
                    .to_vec()
            });
            values.sort_unstable();
            assert_eq!(
                values,
                (0..10).collect::<Vec<_>>(),
                "batch size {batch_size}"
            );
        }
    }

    #[test]
    fn single_lane_stages_preserve_order_across_batches() {
        let values = completes_within(|| {
            stream_batched(0_u32..1_000, 7)
                .pipe(|x| x + 1)
                .filter_pipe_n(1, |x| x % 3 != 0)
                .flat_pipe_n(1, |x| vec![x, x + 1_000_000])
                .to_vec()
        });
        let expected: Vec<u32> = (1..=1_000)
            .filter(|x| x % 3 != 0)
            .flat_map(|x| [x, x + 1_000_000])
            .collect();
        assert_eq!(values, expected);
    }

    #[test]
    fn flat_pipe() {
        let mut v = completes_within(|| {
            stream(vec!["a b", "c"])
                .flat_pipe_n(1, |s| s.split(' ').map(String::from).collect::<Vec<_>>())
                .to_vec()
        });
        v.sort();
        assert_eq!(v, vec!["a", "b", "c"]);
    }

    #[test]
    fn flat_pipe_may_emit_more_than_one_batch_per_input() {
        let mut values = completes_within(|| {
            stream_batched(0_u32..5, 2)
                .flat_pipe_n(2, |x| vec![x; 5])
                .to_vec()
        });
        values.sort_unstable();
        let mut expected: Vec<u32> = (0..5).flat_map(|x| vec![x; 5]).collect();
        expected.sort_unstable();
        assert_eq!(values, expected);
    }

    #[test]
    fn tee_merges_branches() {
        let mut v = completes_within(|| {
            let a: Branch<i32, i32> = Box::new(|p| p.pipe(|x| x + 1));
            let b: Branch<i32, i32> = Box::new(|p| p.pipe(|x| x * 10));
            stream(vec![1, 2]).tee(vec![a, b]).to_vec()
        });
        v.sort();
        assert_eq!(v, vec![2, 3, 10, 20]);
    }

    #[test]
    fn tee_without_branches_cancels_the_source() {
        let values =
            completes_within(|| stream(1_u32..).tee(Vec::<Branch<u32, u32>>::new()).to_vec());
        assert!(values.is_empty());
    }

    /// Counts how many times it is cloned.
    struct CloneCounter(Arc<AtomicUsize>);

    impl Clone for CloneCounter {
        fn clone(&self) -> Self {
            self.0.fetch_add(1, Ordering::SeqCst);
            Self(Arc::clone(&self.0))
        }
    }

    #[test]
    fn tee_moves_each_batch_into_the_last_branch() {
        let clones = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&clones);
        let total = completes_within(move || {
            let items: Vec<_> = (0..4).map(|_| CloneCounter(Arc::clone(&counter))).collect();
            let a: Branch<CloneCounter, CloneCounter> = Box::new(|p| p.pipe(|x| x));
            let b: Branch<CloneCounter, CloneCounter> = Box::new(|p| p.pipe(|x| x));
            stream(items).tee(vec![a, b]).count()
        });
        assert_eq!(total, 8);
        // One broadcast clone per item for two branches, not one per branch.
        assert_eq!(clones.load(Ordering::SeqCst), 4);
    }

    #[test]
    fn multi_lane_stage_panic_reaches_caller() {
        let panicked = completes_within(|| {
            catch_unwind(AssertUnwindSafe(|| {
                stream(1..=32)
                    .pipe_n(4, |x| {
                        if x == 5 {
                            panic!("multi-lane boom");
                        }
                        x
                    })
                    .to_vec()
            }))
            .is_err()
        });
        assert!(panicked);
    }

    #[test]
    fn multi_lane_panic_stops_unbounded_stream() {
        // Surviving lanes must stop once a sibling panics; otherwise the
        // infinite source is consumed forever and the panic is never reported.
        let payload = panics_within(|| {
            stream(1_u64..)
                .pipe_n(4, |x| {
                    if x == 5 {
                        panic!("lane boom");
                    }
                    x
                })
                .for_each(|_| {})
        });
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"lane boom"));
    }

    #[test]
    fn repeated_multi_lane_panics_always_surface() {
        for _ in 0..50 {
            let payload = panics_within(|| {
                stream(1_u32..)
                    .pipe_n(4, |x| {
                        if x == 17 {
                            panic!("round boom");
                        }
                        x
                    })
                    .for_each(|_| {})
            });
            assert_eq!(payload.downcast_ref::<&str>(), Some(&"round boom"));
        }
    }

    #[test]
    fn first_n_reraises_upstream_stage_panic() {
        let payload = panics_within(|| {
            stream(1_u32..)
                .pipe(|x| {
                    if x == 3 {
                        panic!("upstream boom");
                    }
                    x
                })
                .first_n(10)
        });
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"upstream boom"));
    }

    #[test]
    fn tee_branch_panic_reaches_caller() {
        let panicked = completes_within(move || {
            let branch: Branch<i32, i32> = Box::new(|p| p.pipe(|_| -> i32 { panic!("tee boom") }));
            catch_unwind(AssertUnwindSafe(|| {
                stream(1..=8).tee(vec![branch]).to_vec()
            }))
            .is_err()
        });
        assert!(panicked);
    }

    #[test]
    fn tee_branch_that_drops_all_items_completes() {
        let empty = completes_within(|| {
            let branch: Branch<i32, i32> = Box::new(|p| p.filter_pipe_n(1, |_| false));
            stream(1..=8).tee(vec![branch]).to_vec().is_empty()
        });
        assert!(empty);
    }

    #[test]
    fn tee_with_different_branch_speeds_completes() {
        let mut values = completes_within(|| {
            let fast: Branch<i32, i32> = Box::new(|p| p.pipe(|x| x));
            let slow: Branch<i32, i32> = Box::new(|p| p.pipe(|x| x * 10));
            stream(1..=128).tee(vec![fast, slow]).to_vec()
        });
        values.sort_unstable();
        let mut expected: Vec<_> = (1..=128).chain((1..=128).map(|x| x * 10)).collect();
        expected.sort_unstable();
        assert_eq!(values, expected);
    }

    #[test]
    fn cancellation_cascades_through_multiple_stages() {
        let values = completes_within(|| {
            stream(1..)
                .pipe(|x: usize| x + 1)
                .filter_pipe_n(2, |x| x % 2 == 0)
                .pipe_n(2, |x| x * 2)
                .first_n(3)
        });
        assert_eq!(values.len(), 3);
    }

    #[test]
    fn empty_and_slow_sources_complete() {
        let empty = completes_within(|| {
            stream(std::iter::empty::<i32>())
                .pipe(|x| x)
                .to_vec()
                .is_empty()
        });
        let count = completes_within(|| stream(vec![1, 2, 3]).pipe_n(2, |x| x).count());
        assert!(empty);
        assert_eq!(count, 3);
    }

    #[test]
    fn repeated_pipelines_always_complete() {
        completes_within(|| {
            for round in 0..100_usize {
                let a: Branch<u32, u32> = Box::new(|p| p.pipe_n(2, |x| x + 1));
                let b: Branch<u32, u32> = Box::new(|p| p.filter_pipe_n(2, |x| x % 2 == 0));
                let total = stream_batched(0_u32..64, 1 + round % 5)
                    .tee(vec![a, b])
                    .count();
                assert_eq!(total, 64 + 32);
            }
        });
    }

    #[test]
    fn stage_panic_reaches_caller() {
        let payload = panics_within(|| {
            stream(1..=10)
                .pipe(|x| {
                    if x == 5 {
                        panic!("boom");
                    }
                    x
                })
                .to_vec()
        });
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"boom"));
    }

    #[test]
    fn reduce_callback_panic_joins_pipeline_threads() {
        let (release_tx, release_rx) = bounded(0);
        let worker_finished = Arc::new(AtomicBool::new(false));
        let worker_finished_in_stage = Arc::clone(&worker_finished);

        let pipeline = stream(1..=2).pipe(move |x| {
            if x == 2 {
                release_rx.recv().unwrap();
                worker_finished_in_stage.store(true, Ordering::Release);
            }
            x
        });

        let finished = completes_within(move || {
            let panic = catch_unwind(AssertUnwindSafe(|| {
                pipeline.reduce(0, |_, _| {
                    release_tx.send(()).unwrap();
                    panic!("callback boom");
                })
            }));
            panic.is_err() && worker_finished.load(Ordering::Acquire)
        });

        assert!(finished);
    }

    #[test]
    fn first_n_stops_a_sparse_filter_on_an_infinite_source() {
        let values = completes_within(|| {
            stream(1_u64..)
                .filter_pipe_n(2, |x| *x <= 3)
                .first_n(3)
                .len()
        });
        assert_eq!(values, 3);
    }

    #[test]
    fn first_n_stops_sparse_stages_with_a_large_batch() {
        let values = completes_within(|| {
            stream_batched(1_u64.., 8)
                .filter_pipe_n(1, |x| *x <= 8)
                .first_n(8)
        });
        assert_eq!(values, (1..=8).collect::<Vec<_>>());
    }

    #[test]
    fn downstream_panic_stops_a_sparse_upstream_stage() {
        let payload = panics_within(|| {
            stream(1_u64..)
                .filter_pipe_n(1, |x| *x <= 3)
                .pipe(|_| -> u64 { panic!("downstream boom") })
                .count()
        });
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"downstream boom"));
    }

    #[test]
    fn first_n_stops_sparse_tee_branches() {
        let count = completes_within(|| {
            let a: Branch<u64, u64> = Box::new(|p| p.filter_pipe_n(1, |x| *x == 1));
            let b: Branch<u64, u64> = Box::new(|p| p.filter_pipe_n(1, |x| *x == 2));
            stream(1_u64..).tee(vec![a, b]).first_n(2).len()
        });
        assert_eq!(count, 2);
    }

    #[test]
    fn stage_threads_are_named() {
        let names = completes_within(|| {
            stream(vec![()])
                .pipe(|_| thread::current().name().map(str::to_owned))
                .to_vec()
        });
        assert_eq!(names, vec![Some("pl-1-0".to_owned())]);
    }

    #[test]
    fn debug_reports_batch_size_and_thread_count() {
        let pipeline = stream_batched(vec![1], 4).pipe(|x| x);
        let debug = format!("{pipeline:?}");
        assert_eq!(debug, "Pipelane { batch_size: 4, threads: 2, .. }");
        assert_eq!(pipeline.count(), 1);
    }

    #[test]
    fn tee_keeps_feeding_branches_when_a_sibling_ignores_input() {
        let count = completes_within(|| {
            let a: Branch<u32, u32> = Box::new(|_| stream(Vec::new()));
            let b: Branch<u32, u32> = Box::new(|p| p.pipe(|x| x));
            stream(0..10_000_u32).tee(vec![a, b]).count()
        });
        assert_eq!(count, 10_000);
    }

    #[test]
    fn nested_empty_tee_does_not_cancel_siblings() {
        let count = completes_within(|| {
            let a: Branch<u32, u32> = Box::new(|p| p.pipe(|x| x));
            let b: Branch<u32, u32> = Box::new(|p| p.tee(Vec::<Branch<u32, u32>>::new()));
            stream(0..10_000_u32).tee(vec![a, b]).count()
        });
        assert_eq!(count, 10_000);
    }

    #[test]
    fn tee_cancels_a_sparse_upstream_once_every_branch_closes() {
        let count = completes_within(|| {
            let a: Branch<u64, u64> = Box::new(|_| stream(Vec::new()));
            stream(1_u64..)
                .filter_pipe_n(1, |x| *x == 1)
                .tee(vec![a])
                .count()
        });
        assert_eq!(count, 0);
    }

    #[test]
    fn tee_clone_panic_stops_a_sparse_upstream() {
        struct Bomb(u64);
        impl Clone for Bomb {
            fn clone(&self) -> Self {
                panic!("clone boom")
            }
        }
        let payload = panics_within(|| {
            let a: Branch<Bomb, u64> = Box::new(|p| p.pipe(|x| x.0));
            let b: Branch<Bomb, u64> = Box::new(|p| p.pipe(|x| x.0));
            stream((1_u64..).map(Bomb))
                .filter_pipe_n(1, |x| x.0 == 1)
                .tee(vec![a, b])
                .count()
        });
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"clone boom"));
    }

    #[test]
    fn huge_batch_size_does_not_overflow_allocation() {
        let values =
            completes_within(|| stream_batched(vec![1, 2], usize::MAX).pipe(|x| x).to_vec());
        assert_eq!(values, vec![1, 2]);
    }

    /// A stage that never emits, plus a receiver that disconnects once every
    /// lane has exited and dropped the closure.
    fn sparse_pipeline() -> (Pipelane<u64>, Receiver<()>) {
        let (alive, exited) = bounded::<()>(0);
        let pipeline = stream(1_u64..).filter_pipe_n(2, move |_| {
            let _keep = &alive;
            false
        });
        (pipeline, exited)
    }

    fn assert_exits(exited: &Receiver<()>) {
        assert_eq!(
            exited.recv_timeout(Duration::from_secs(5)),
            Err(RecvTimeoutError::Disconnected)
        );
    }

    #[test]
    fn dropping_an_unconsumed_pipeline_stops_it() {
        let (pipeline, exited) = sparse_pipeline();
        drop(pipeline);
        assert_exits(&exited);
    }

    #[test]
    fn separately_created_branch_pipeline_delivers_all_values() {
        let count = completes_within(|| {
            let other: Branch<u32, u32> = Box::new(|_| stream(0..10_000).pipe(|x| x));
            stream(vec![1]).tee(vec![other]).count()
        });
        assert_eq!(count, 10_000);
    }

    #[test]
    fn first_n_cancels_a_sparse_separately_created_branch() {
        let (sparse, exited) = sparse_pipeline();
        let values = completes_within(move || {
            let quiet: Branch<u64, u64> = Box::new(move |_| sparse);
            let same: Branch<u64, u64> = Box::new(|p| p);
            stream(1_u64..).tee(vec![quiet, same]).first_n(3)
        });
        assert_eq!(values, vec![1, 2, 3]);
        assert_exits(&exited);
    }

    #[test]
    fn downstream_panic_cancels_a_sparse_separately_created_branch() {
        let (sparse, exited) = sparse_pipeline();
        let payload = panics_within(move || {
            let quiet: Branch<u64, u64> = Box::new(move |_| sparse);
            let same: Branch<u64, u64> = Box::new(|p| p);
            stream(1_u64..)
                .tee(vec![quiet, same])
                .pipe(|_| -> u64 { panic!("after tee") })
                .count()
        });
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"after tee"));
        assert_exits(&exited);
    }

    #[test]
    fn stages_after_tee_survive_every_branch_ignoring_input() {
        for _ in 0..20 {
            let count = completes_within(|| {
                let a: Branch<u32, u32> = Box::new(|_| stream(0..1_000));
                let b: Branch<u32, u32> = Box::new(|_| stream(vec![1, 2]));
                stream(vec![0]).tee(vec![a, b]).pipe(|x| x).count()
            });
            assert_eq!(count, 1_002);
        }
    }

    #[test]
    fn closed_tee_cancels_a_sparse_branch_of_an_earlier_tee() {
        let (sparse, exited) = sparse_pipeline();
        let count = completes_within(move || {
            let early: Branch<u64, u64> = Box::new(move |_| sparse);
            let pass: Branch<u64, u64> = Box::new(|p| p);
            let ignore: Branch<u64, u64> = Box::new(|_| stream(vec![7]));
            stream(vec![1_u64])
                .tee(vec![early, pass])
                .tee(vec![ignore])
                .count()
        });
        assert_eq!(count, 1);
        assert_exits(&exited);
    }

    #[test]
    fn tee_after_an_empty_tee_keeps_its_branch_output() {
        let count = completes_within(|| {
            let other: Branch<u32, u32> = Box::new(|_| stream(0..1_000).pipe(|x| x));
            stream(vec![1_u32])
                .tee(Vec::<Branch<u32, u32>>::new())
                .tee(vec![other])
                .count()
        });
        assert_eq!(count, 1_000);
    }

    #[test]
    fn terminal_on_a_branch_input_panics_instead_of_deadlocking() {
        let terminals: [fn(Pipelane<u32>) -> usize; 4] = [
            |p| p.count(),
            |p| p.to_vec().len(),
            |p| p.first_n(1).len(),
            |p| p.pipe(|x| x).count(),
        ];
        for terminal in terminals {
            let payload = panics_within(move || {
                let branch: Branch<u32, usize> = Box::new(move |p| stream(vec![terminal(p)]));
                stream(0..10_u32).tee(vec![branch]).count()
            });
            assert_eq!(
                payload.downcast_ref::<&str>(),
                Some(&"pipelane: a terminal method cannot be called on a tee branch input")
            );
        }
    }

    #[test]
    fn terminal_on_a_separate_pipeline_inside_a_branch_is_allowed() {
        let values = completes_within(|| {
            let branch: Branch<u32, usize> = Box::new(|_| stream(vec![stream(0..5).count()]));
            stream(vec![1_u32]).tee(vec![branch]).to_vec()
        });
        assert_eq!(values, vec![5]);
    }

    #[test]
    fn panic_in_a_separate_branch_pipeline_cancels_the_outer_one() {
        let payload = panics_within(|| {
            let bad: Branch<u64, u64> =
                Box::new(|_| stream(1_u64..).pipe(|_| -> u64 { panic!("separate boom") }));
            let same: Branch<u64, u64> = Box::new(|p| p);
            stream(1_u64..).tee(vec![bad, same]).count()
        });
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"separate boom"));
    }

    #[test]
    fn source_panic_in_a_separate_branch_pipeline_cancels_the_outer_one() {
        let payload = panics_within(|| {
            let failing: Branch<u64, u64> =
                Box::new(|_| stream((0..1_u64).map(|_| -> u64 { panic!("source boom") })));
            let pass: Branch<u64, u64> = Box::new(|p| p);
            stream(0_u64..).tee(vec![pass, failing]).count()
        });
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"source boom"));
    }

    #[test]
    fn panic_before_linking_still_cancels_the_outer_pipeline() {
        let (alive, exited) = bounded::<()>(0);
        let bad = stream(vec![1_u64]).pipe(move |_| -> u64 {
            let _keep = &alive;
            panic!("early boom")
        });
        // The worker has unwound once its closure is dropped.
        assert_exits(&exited);
        let payload = panics_within(move || {
            let bad: Branch<u64, u64> = Box::new(move |_| bad);
            let same: Branch<u64, u64> = Box::new(|p| p);
            stream(1_u64..).tee(vec![bad, same]).count()
        });
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"early boom"));
    }

    /// Two lanes where input 0 cannot finish until input 1 has.
    fn second_finishes_first() -> impl Fn(u32) -> u32 + Send + Sync + 'static {
        let (release, wait) = bounded::<()>(1);
        move |x| {
            if x == 0 {
                wait.recv_timeout(Duration::from_secs(5)).expect("released");
            } else if x == 1 {
                release.send(()).expect("receiver alive");
            }
            x
        }
    }

    #[test]
    fn ordered_stage_restores_order_when_later_work_finishes_first() {
        let values = completes_within(|| {
            stream(0..100_u32)
                .pipe_ordered_n(2, second_finishes_first())
                .to_vec()
        });
        assert_eq!(values, (0..100).collect::<Vec<_>>());
    }

    #[test]
    fn ordered_stages_match_a_serial_pass_for_any_batch_size() {
        for batch in [0, 1, 7, 1_000, usize::MAX] {
            let values = completes_within(move || {
                stream_batched(0..500_u32, batch)
                    .filter_pipe_ordered_n(3, |x| x % 3 != 0)
                    .flat_pipe_ordered_n(4, |x| (0..x % 5).map(move |i| (x, i)))
                    .to_vec()
            });
            let want: Vec<_> = (0..500_u32)
                .filter(|x| x % 3 != 0)
                .flat_map(|x| (0..x % 5).map(move |i| (x, i)))
                .collect();
            assert_eq!(values, want, "batch {batch}");
        }
    }

    #[test]
    fn ordered_stage_cancels_infinite_sources_and_expansions() {
        let (sparse, expanding) = completes_within(|| {
            (
                stream(1_u64..)
                    .filter_pipe_ordered_n(3, |x| *x <= 3)
                    .first_n(3),
                stream(1_u64..)
                    .flat_pipe_ordered_n(3, std::iter::repeat)
                    .first_n(4),
            )
        });
        assert_eq!(sparse, vec![1, 2, 3]);
        assert_eq!(expanding, vec![1; 4]);
    }

    #[test]
    fn ordered_stage_panic_delivers_only_a_prefix() {
        for _ in 0..50 {
            let (seen_tx, seen_rx) = std::sync::mpsc::channel();
            let payload = panics_within(move || {
                stream(0..10_000_u32)
                    .pipe_ordered_n(4, |x| {
                        assert!(x != 200, "ordered boom");
                        x
                    })
                    .for_each(|x| seen_tx.send(x).expect("receiver alive"));
            });
            assert_eq!(payload.downcast_ref::<&str>(), Some(&"ordered boom"));
            let seen: Vec<u32> = seen_rx.try_iter().collect();
            assert!(seen.len() <= 200);
            assert!(seen.iter().copied().eq(0..seen.len() as u32));
        }
    }

    #[test]
    fn dropping_an_ordered_pipeline_stops_it() {
        let (alive, exited) = bounded::<()>(0);
        drop(stream(1_u64..).filter_pipe_ordered_n(3, move |_| {
            let _keep = &alive;
            false
        }));
        assert_exits(&exited);
    }

    #[test]
    fn ordered_stage_keeps_order_inside_a_tee_branch() {
        let values = completes_within(|| {
            let branch: Branch<u32, u32> = Box::new(|p| p.pipe_ordered_n(4, |x| x));
            stream(0..1_000_u32).tee(vec![branch]).to_vec()
        });
        assert_eq!(values, (0..1_000).collect::<Vec<_>>());
    }

    #[test]
    fn cancelling_an_ordered_expansion_releases_every_worker() {
        for _ in 0..50 {
            let (alive, exited) = bounded::<()>(0);
            let values = completes_within(move || {
                stream(1_u64..)
                    .flat_pipe_ordered_n(3, move |x| {
                        let _keep = &alive;
                        std::iter::repeat(x)
                    })
                    .first_n(200)
            });
            assert_eq!(values, vec![1; 200]);
            assert_exits(&exited);
        }
    }

    /// A source that yields `Err(n)` for `n == bad` and `Ok(n)` otherwise.
    fn failing_at(bad: u32) -> Pipelane<Result<u32, u32>> {
        stream(0..100_u32).pipe(move |n| if n == bad { Err(n) } else { Ok(n) })
    }

    #[test]
    fn try_terminals_report_an_error_at_any_position() {
        for bad in [0, 50, 99] {
            let (values, sum, seen) = completes_within(move || {
                let mut seen = Vec::new();
                let values = failing_at(bad).try_to_vec();
                let sum = failing_at(bad).try_reduce(0, |a, n| a + n);
                let each = failing_at(bad).try_for_each(|n| {
                    seen.push(n);
                    Ok(())
                });
                assert_eq!(each, Err(bad));
                (values, sum, seen)
            });
            assert_eq!(values, Err(bad));
            assert_eq!(sum, Err(bad));
            assert_eq!(seen, (0..bad).collect::<Vec<_>>());
        }
        let all = completes_within(|| failing_at(100).try_to_vec());
        assert_eq!(all, Ok((0..100).collect()));
    }

    #[test]
    fn try_pipe_n_skips_errors_and_keeps_the_first_in_order_when_ordered() {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&calls);
        let result = completes_within(move || {
            stream(vec![Ok::<u32, u32>(1), Err(2)])
                .try_pipe_n(0, move |n| {
                    seen.fetch_add(1, Ordering::SeqCst);
                    Ok(n)
                })
                .try_to_vec()
        });
        assert_eq!(result, Err(2));
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let first = completes_within(|| {
            stream(0..1_000_u32)
                .pipe_ordered_n(4, |n| if n % 100 == 7 { Err(n) } else { Ok(n) })
                .try_to_vec()
        });
        assert_eq!(first, Err(7));
    }

    #[test]
    fn try_terminals_cancel_an_infinite_source_behind_a_sparse_stage() {
        let (alive, exited) = bounded::<()>(0);
        let result = completes_within(move || {
            stream(1_u64..)
                .filter_pipe_n(2, move |n| {
                    let _keep = &alive;
                    *n == 1
                })
                .pipe(Err::<u64, u64>)
                .try_to_vec()
        });
        assert_eq!(result, Err(1));
        assert_exits(&exited);
    }

    #[test]
    fn try_terminals_accept_an_io_result_source() {
        let result = completes_within(|| {
            let lines = std::io::BufRead::lines(&b"ok\n\xff\nlater\n"[..]);
            stream(lines).try_to_vec()
        });
        assert_eq!(
            result.map_err(|e| e.kind()),
            Err(std::io::ErrorKind::InvalidData)
        );
    }

    #[test]
    fn try_for_each_callback_panic_cancels_and_is_reraised() {
        let payload = panics_within(|| {
            let _: Result<(), ()> = stream(1_u64..)
                .pipe(Ok::<u64, ()>)
                .try_for_each(|_| panic!("callback boom"));
        });
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"callback boom"));
    }

    #[test]
    fn stage_panic_after_an_error_takes_precedence() {
        let (started_tx, started_rx) = bounded::<()>(1);
        let cancel_flag = Arc::new(std::sync::OnceLock::<Arc<Shared>>::new());
        let flag = Arc::clone(&cancel_flag);
        let payload = panics_within(move || {
            let pipeline = stream(0..2_u32).pipe_n(2, move |n| {
                if n == 0 {
                    started_rx.recv().expect("sibling started");
                    return Err::<u32, u32>(n);
                }
                started_tx.send(()).expect("receiver alive");
                // Panic only once the terminal has seen the error and cancelled.
                while !flag.get().is_some_and(|shared| shared.is_stopped(1)) {
                    thread::yield_now();
                }
                panic!("late boom");
            });
            assert!(cancel_flag.set(Arc::clone(&pipeline.shared)).is_ok());
            let _ = pipeline.try_to_vec();
        });
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"late boom"));
    }
}
