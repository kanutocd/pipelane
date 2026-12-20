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
//!   stream(src)              -> `stream(iter)`          feeder thread
//!   .pipe { }                -> `.pipe(f)`              1 worker
//!   .pipe(lanes: n) { }      -> `.pipe_n(n, f)`         n workers sharing one MPMC
//!                                                        receiver = demand-driven pull
//!   .filter_pipe { }         -> `.filter_pipe_n(n, p)`
//!   .flat_pipe { }           -> `.flat_pipe_n(n, f)`
//!   .tee(a, b)               -> `.tee(vec![a, b])`      broadcast, merged output
//!   .reduce/.to_a/.count     -> `.reduce/.to_vec/.count`
//!   .first(n)                -> `.first_n(n)`           cancels upstream
//!
//! Cancellation: dropping a downstream `Receiver` makes upstream sends fail;
//! stages stop on failed sends, cascading cancellation toward the source.
//!
//! Panics: a panicking stage closes its channels. Downstream drains and ends;
//! terminal operations join every pipeline thread and re-raise the first stage
//! panic in the caller. A panic in a `reduce` callback is re-raised after the
//! pipeline threads are joined.
//!
//! Multi-lane output is unordered. Batched sources are not currently provided.

#![warn(missing_docs)]

use crossbeam_channel::{bounded, Receiver, Sender};
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::Arc;
use std::thread::{self, JoinHandle};

/// Channel capacity between stages (backpressure).
const CAP: usize = 64;

/// A pipeline receiver and the worker threads that produce its values.
///
/// Pipelines are normally created with [`stream`] and consumed with a terminal
/// method such as [`Pipelane::to_vec`].
pub struct Pipelane<T> {
    rx: Receiver<T>,
    handles: Vec<JoinHandle<()>>,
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
/// ```
/// use pipelane::stream;
/// assert_eq!(stream(vec![1, 2, 3]).to_vec(), vec![1, 2, 3]);
/// ```
pub fn stream<I>(src: I) -> Pipelane<I::Item>
where
    I: IntoIterator + Send + 'static,
    I::Item: Send + 'static,
{
    let (tx, rx) = bounded(CAP);
    let h = thread::spawn(move || {
        for item in src {
            if tx.send(item).is_err() {
                break; // downstream cancelled
            }
        }
    });
    Pipelane {
        rx,
        handles: vec![h],
    }
}

impl<T: Send + 'static> Pipelane<T> {
    /// Generic stage builder: `lanes` workers pull from one shared receiver.
    /// `work` returns false when downstream is closed.
    fn stage<U, F>(self, lanes: usize, work: F) -> Pipelane<U>
    where
        U: Send + 'static,
        F: Fn(T, &Sender<U>) -> bool + Send + Sync + 'static,
    {
        // Destructure so our own `rx` is dropped at the end of this fn;
        // otherwise upstream would never see the channel close.
        let Pipelane { rx, mut handles } = self;
        let (tx, out) = bounded(CAP);
        let work = Arc::new(work);

        for _ in 0..lanes.max(1) {
            let (rx, tx, work) = (rx.clone(), tx.clone(), Arc::clone(&work));
            handles.push(thread::spawn(move || {
                for item in rx {
                    if !work(item, &tx) {
                        break;
                    }
                }
            }));
        }
        Pipelane { rx: out, handles }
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
        self.stage(lanes, move |x, tx| tx.send(f(x)).is_ok())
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
        self.stage(lanes, move |x, tx| !pred(&x) || tx.send(x).is_ok())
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
        self.stage(lanes, move |x, tx| {
            f(x).into_iter().all(|u| tx.send(u).is_ok())
        })
    }

    /// Broadcast each element to every branch; outputs are merged (unordered).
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
        let Pipelane { rx, mut handles } = self;
        let (out_tx, out_rx) = bounded(CAP);
        let mut branch_txs = Vec::new();

        for build in branches {
            let (btx, brx) = bounded(CAP);
            branch_txs.push(btx);

            let Pipelane {
                rx: branch_out,
                handles: bh,
            } = build(Pipelane {
                rx: brx,
                handles: Vec::new(),
            });
            handles.extend(bh);

            // merge this branch's output into the shared output channel
            let out_tx = out_tx.clone();
            handles.push(thread::spawn(move || {
                for u in branch_out {
                    if out_tx.send(u).is_err() {
                        break;
                    }
                }
            }));
        }
        drop(out_tx);

        // broadcaster
        handles.push(thread::spawn(move || {
            for item in rx {
                for btx in &branch_txs {
                    if btx.send(item.clone()).is_err() {
                        return;
                    }
                }
            }
        }));

        Pipelane {
            rx: out_rx,
            handles,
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

    /// Fold every output into an accumulator, then join all pipeline threads.
    ///
    /// ```
    /// use pipelane::stream;
    /// assert_eq!(stream(vec![1, 2, 3]).reduce(0, |sum, x| sum + x), 6);
    /// ```
    pub fn reduce<A>(self, init: A, mut f: impl FnMut(A, T) -> A) -> A {
        let Pipelane { rx, handles } = self;
        let result = catch_unwind(AssertUnwindSafe(|| {
            let mut acc = init;
            for x in rx.iter() {
                acc = f(acc, x);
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
    /// ```
    /// use pipelane::stream;
    /// assert_eq!(stream(1..).first_n(3), vec![1, 2, 3]);
    /// ```
    pub fn first_n(self, n: usize) -> Vec<T> {
        let Pipelane { rx, handles } = self;
        let out: Vec<T> = rx.iter().take(n).collect();
        drop(rx); // closes the channel -> cascade upstream
        Self::finish(handles);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    fn completes_within<R: Send + 'static>(f: impl FnOnce() -> R + Send + 'static) -> R {
        let (tx, rx) = bounded(1);
        thread::spawn(move || {
            let _ = tx.send(f());
        });
        rx.recv_timeout(Duration::from_secs(5))
            .expect("pipeline did not complete within five seconds")
    }

    #[test]
    fn map_filter_reduce() {
        let sum = stream(1..=10)
            .pipe(|x| x * 2)
            .filter_pipe_n(4, |x| x % 4 == 0)
            .reduce(0, |a, x| a + x);
        assert_eq!(sum, 4 + 8 + 12 + 16 + 20);
    }

    #[test]
    fn first_cancels_infinite_stream() {
        let v = stream(1..).pipe(|x: u64| x * x).first_n(3);
        assert_eq!(v, vec![1, 4, 9]);
    }

    #[test]
    fn flat_pipe() {
        let mut v = stream(vec!["a b", "c"])
            .flat_pipe_n(1, |s| s.split(' ').map(String::from).collect::<Vec<_>>())
            .to_vec();
        v.sort();
        assert_eq!(v, vec!["a", "b", "c"]);
    }

    #[test]
    fn tee_merges_branches() {
        let a: Branch<i32, i32> = Box::new(|p| p.pipe(|x| x + 1));
        let b: Branch<i32, i32> = Box::new(|p| p.pipe(|x| x * 10));
        let mut v = stream(vec![1, 2]).tee(vec![a, b]).to_vec();
        v.sort();
        assert_eq!(v, vec![2, 3, 10, 20]);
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
    #[should_panic(expected = "boom")]
    fn stage_panic_reaches_caller() {
        stream(1..=10)
            .pipe(|x| {
                if x == 5 {
                    panic!("boom");
                }
                x
            })
            .to_vec();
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
}
