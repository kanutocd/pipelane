//! Exact output counts for combinations of `tee` branches.

use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use pipelane::{stream, Branch, Pipelane};

type B = Branch<u32, u32>;
const KINDS: usize = 6;

/// A branch and the number of values it yields for `n` inputs.
fn branch(kind: usize, n: usize) -> (B, usize) {
    match kind {
        0 => (Box::new(|p| p.pipe(|x| x)), n),
        1 => (Box::new(|_| stream(vec![1, 2, 3])), 3),
        2 => (Box::new(|_| stream(0..2_000).pipe(|x| x)), 2_000),
        3 => (Box::new(|p| p.tee(Vec::<B>::new())), 0),
        4 => (
            Box::new(|p| {
                let other: B = Box::new(|_| stream(0..500));
                p.tee(vec![other])
            }),
            500,
        ),
        _ => (
            Box::new(|p| {
                let same: B = Box::new(|q| q);
                let other: B = Box::new(|_| stream(0..7));
                p.tee(vec![same, other])
            }),
            n + 7,
        ),
    }
}

/// `second == KINDS` means a single branch.
fn run(n: usize, first: usize, second: usize, after: usize) -> (usize, usize) {
    let (a, mut want) = branch(first, n);
    let mut branches = vec![a];
    if second < KINDS {
        let (b, count) = branch(second, n);
        branches.push(b);
        want += count;
    }
    let mut pipeline: Pipelane<u32> = stream(0..n as u32).tee(branches);
    if after > 0 {
        pipeline = pipeline.pipe(|x| x);
    }
    if after > 1 {
        let last: B = Box::new(|_| stream(0..11));
        pipeline = pipeline.tee(vec![last]);
        want = 11;
    }
    (pipeline.count(), want)
}

#[test]
fn every_branch_pairing_yields_every_value() {
    for n in [0, 1, 300] {
        for first in 0..KINDS {
            for second in 0..=KINDS {
                for after in 0..3 {
                    let case = (n, first, second, after);
                    let (tx, rx) = mpsc::channel();
                    thread::spawn(move || {
                        let _ = tx.send(run(n, first, second, after));
                    });
                    let (got, want) = rx
                        .recv_timeout(Duration::from_secs(10))
                        .unwrap_or_else(|e| panic!("case {case:?} did not finish: {e}"));
                    assert_eq!(got, want, "case {case:?}");
                }
            }
        }
    }
}
