//! Seeded random pipelines on unbounded sources: each must finish, and every
//! stage closure must be dropped, which shows its worker threads exited.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::thread;
use std::time::Duration;

use pipelane::{stream_batched, Branch, Pipelane};

type P = Pipelane<u64>;
const LIMIT: Duration = Duration::from_secs(10);

/// Xorshift, so a failing seed can be replayed.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// An unbounded source that holds `alive` until its thread exits.
fn source(batch: usize, alive: Sender<()>) -> P {
    stream_batched(
        (1_u64..).inspect(move |_| {
            let _keep = &alive;
        }),
        batch,
    )
}

/// Add random stages. Every one keeps emitting on an unbounded input.
fn grow(mut p: P, rng: &mut Rng, depth: u8, alive: &Sender<()>) -> P {
    for _ in 0..rng.below(4) {
        let token = alive.clone();
        p = match rng.below(if depth < 2 { 7 } else { 6 }) {
            0 => p.pipe(move |x| {
                let _keep = &token;
                x
            }),
            1 => p.pipe_n(3, move |x| {
                let _keep = &token;
                x
            }),
            2 => p.filter_pipe_n(2, move |x| {
                let _keep = &token;
                x % 2 == 0 || *x > 10
            }),
            3 => p.flat_pipe_n(1, move |x| {
                let _keep = &token;
                vec![x, x]
            }),
            4 => p.pipe_ordered_n(3, move |x| {
                let _keep = &token;
                x
            }),
            5 => p.flat_pipe_ordered_n(2, move |x| {
                let _keep = &token;
                vec![x, x]
            }),
            _ => {
                let branches = (0..1 + rng.below(3))
                    .map(|_| branch(rng, depth + 1, token.clone()))
                    .collect();
                p.tee(branches)
            }
        };
    }
    p
}

fn branch(rng: &mut Rng, depth: u8, alive: Sender<()>) -> Branch<u64, u64> {
    let kind = rng.below(4);
    let mut rng = Rng(rng.below(1_000_000) + 1);
    Box::new(move |p| match kind {
        0 | 1 => grow(p, &mut rng, depth, &alive),
        2 => grow(source(1, alive.clone()), &mut rng, depth, &alive),
        _ => stream_batched(vec![1, 2, 3], 1),
    })
}

#[derive(Debug, Clone, Copy)]
enum Ending {
    FirstN,
    Drop,
    Panic,
}

fn run(seed: u64, ending: Ending) {
    let (alive, exited) = mpsc::channel::<()>();
    let (done, finished) = mpsc::channel();
    thread::spawn(move || {
        let mut rng = Rng(seed.wrapping_mul(2_654_435_761) | 1);
        let batch = [1, 2, 64][rng.below(3) as usize];
        let p = grow(source(batch, alive.clone()), &mut rng, 0, &alive);
        drop(alive);
        let ok = match ending {
            // Branches that ignore their input may end the output early.
            Ending::FirstN => p.first_n(5).len() <= 5,
            Ending::Drop => {
                drop(p);
                true
            }
            Ending::Panic => catch_unwind(AssertUnwindSafe(|| {
                p.pipe(|_| -> u64 { panic!("boom") }).first_n(1)
            }))
            .is_err(),
        };
        let _ = done.send(ok);
    });
    let ok = finished
        .recv_timeout(LIMIT)
        .unwrap_or_else(|e| panic!("seed {seed} {ending:?} did not finish: {e}"));
    assert!(ok, "seed {seed} {ending:?}: wrong outcome");
    assert_eq!(
        exited.recv_timeout(LIMIT),
        Err(RecvTimeoutError::Disconnected),
        "seed {seed} {ending:?}: workers still running"
    );
}

#[test]
fn random_pipelines_finish_and_release_their_threads() {
    for seed in 1..=600 {
        let ending = [Ending::FirstN, Ending::Drop, Ending::Panic][(seed % 3) as usize];
        run(seed, ending);
    }
}
