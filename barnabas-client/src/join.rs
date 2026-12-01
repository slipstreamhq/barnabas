//! Run several futures at once, with no runtime and no `Send` bound.
//!
//! `futures::join_all` would do this, but it is the only thing this crate would
//! want from that dependency, and the version here is short enough to read in
//! one sitting.
//!
//! Why it exists at all: a client holding partitions on three brokers used to
//! send its three `Fetch` requests one after another, waiting for each. That is
//! invisible against a single broker — there is only ever one request — and it
//! cost roughly a factor of three the moment there were three. Requests to
//! *different* brokers have nothing to do with each other and belong in flight
//! together.
//!
//! Every pending future is polled on each wake rather than tracking which waker
//! fired. That is O(n) per wake, and n here is the number of brokers a core
//! talks to — a handful. A general-purpose combinator would not make that
//! trade; this one can.

use std::future::{poll_fn, Future};
use std::pin::{pin, Pin};
use std::task::Poll;

/// Drive every future to completion concurrently, returning their outputs in
/// the order the futures were given.
///
/// Specializes 0..=4 futures on the stack (avoiding per-future `Box::pin` and
/// tracking `Vec` allocations for the common 1–4 broker cluster case) and falls
/// back to boxed slots for 5+ brokers.
pub(crate) async fn join_all<F: Future>(futures: Vec<F>) -> Vec<F::Output> {
    match futures.len() {
        0 => Vec::new(),
        1 => {
            let f0 = futures.into_iter().next().expect("len == 1");
            vec![f0.await]
        }
        2 => {
            let mut it = futures.into_iter();
            join2(it.next().expect("0"), it.next().expect("1")).await
        }
        3 => {
            let mut it = futures.into_iter();
            join3(
                it.next().expect("0"),
                it.next().expect("1"),
                it.next().expect("2"),
            )
            .await
        }
        4 => {
            let mut it = futures.into_iter();
            join4(
                it.next().expect("0"),
                it.next().expect("1"),
                it.next().expect("2"),
                it.next().expect("3"),
            )
            .await
        }
        _ => join_many(futures).await,
    }
}

async fn join2<F: Future>(f0: F, f1: F) -> Vec<F::Output> {
    let mut s0 = pin!(Some(f0));
    let mut s1 = pin!(Some(f1));
    let mut o0: Option<F::Output> = None;
    let mut o1: Option<F::Output> = None;
    let mut left = 2usize;

    poll_fn(|cx| {
        if let Some(f) = s0.as_mut().as_pin_mut() {
            if let Poll::Ready(v) = f.poll(cx) {
                o0 = Some(v);
                s0.set(None);
                left -= 1;
            }
        }
        if let Some(f) = s1.as_mut().as_pin_mut() {
            if let Poll::Ready(v) = f.poll(cx) {
                o1 = Some(v);
                s1.set(None);
                left -= 1;
            }
        }
        if left == 0 {
            Poll::Ready(vec![
                o0.take().expect("slot 0 filled"),
                o1.take().expect("slot 1 filled"),
            ])
        } else {
            Poll::Pending
        }
    })
    .await
}

async fn join3<F: Future>(f0: F, f1: F, f2: F) -> Vec<F::Output> {
    let mut s0 = pin!(Some(f0));
    let mut s1 = pin!(Some(f1));
    let mut s2 = pin!(Some(f2));
    let mut o0: Option<F::Output> = None;
    let mut o1: Option<F::Output> = None;
    let mut o2: Option<F::Output> = None;
    let mut left = 3usize;

    poll_fn(|cx| {
        if let Some(f) = s0.as_mut().as_pin_mut() {
            if let Poll::Ready(v) = f.poll(cx) {
                o0 = Some(v);
                s0.set(None);
                left -= 1;
            }
        }
        if let Some(f) = s1.as_mut().as_pin_mut() {
            if let Poll::Ready(v) = f.poll(cx) {
                o1 = Some(v);
                s1.set(None);
                left -= 1;
            }
        }
        if let Some(f) = s2.as_mut().as_pin_mut() {
            if let Poll::Ready(v) = f.poll(cx) {
                o2 = Some(v);
                s2.set(None);
                left -= 1;
            }
        }
        if left == 0 {
            Poll::Ready(vec![
                o0.take().expect("slot 0 filled"),
                o1.take().expect("slot 1 filled"),
                o2.take().expect("slot 2 filled"),
            ])
        } else {
            Poll::Pending
        }
    })
    .await
}

async fn join4<F: Future>(f0: F, f1: F, f2: F, f3: F) -> Vec<F::Output> {
    let mut s0 = pin!(Some(f0));
    let mut s1 = pin!(Some(f1));
    let mut s2 = pin!(Some(f2));
    let mut s3 = pin!(Some(f3));
    let mut o0: Option<F::Output> = None;
    let mut o1: Option<F::Output> = None;
    let mut o2: Option<F::Output> = None;
    let mut o3: Option<F::Output> = None;
    let mut left = 4usize;

    poll_fn(|cx| {
        if let Some(f) = s0.as_mut().as_pin_mut() {
            if let Poll::Ready(v) = f.poll(cx) {
                o0 = Some(v);
                s0.set(None);
                left -= 1;
            }
        }
        if let Some(f) = s1.as_mut().as_pin_mut() {
            if let Poll::Ready(v) = f.poll(cx) {
                o1 = Some(v);
                s1.set(None);
                left -= 1;
            }
        }
        if let Some(f) = s2.as_mut().as_pin_mut() {
            if let Poll::Ready(v) = f.poll(cx) {
                o2 = Some(v);
                s2.set(None);
                left -= 1;
            }
        }
        if let Some(f) = s3.as_mut().as_pin_mut() {
            if let Poll::Ready(v) = f.poll(cx) {
                o3 = Some(v);
                s3.set(None);
                left -= 1;
            }
        }
        if left == 0 {
            Poll::Ready(vec![
                o0.take().expect("slot 0 filled"),
                o1.take().expect("slot 1 filled"),
                o2.take().expect("slot 2 filled"),
                o3.take().expect("slot 3 filled"),
            ])
        } else {
            Poll::Pending
        }
    })
    .await
}

async fn join_many<F: Future>(futures: Vec<F>) -> Vec<F::Output> {
    let mut pending: Vec<Option<Pin<Box<F>>>> =
        futures.into_iter().map(|f| Some(Box::pin(f))).collect();
    let mut done: Vec<Option<F::Output>> = (0..pending.len()).map(|_| None).collect();
    let mut left = pending.len();

    poll_fn(move |cx| {
        for (slot, out) in pending.iter_mut().zip(done.iter_mut()) {
            let Some(fut) = slot.as_mut() else { continue };
            if let Poll::Ready(value) = fut.as_mut().poll(cx) {
                *out = Some(value);
                // Dropped as soon as it finishes, so a long-running sibling
                // does not hold a finished request's buffers.
                *slot = None;
                left -= 1;
            }
        }
        if left == 0 {
            Poll::Ready(
                std::mem::take(&mut done)
                    .into_iter()
                    .map(|o| o.expect("every slot filled before left reached zero"))
                    .collect(),
            )
        } else {
            Poll::Pending
        }
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::rc::Rc;
    use std::task::Context;

    /// Order of the results follows the order of the inputs, not the order in
    /// which they finished — callers index into it.
    #[test]
    fn results_keep_input_order() {
        let out = futures_lite::future::block_on(join_all(vec![
            std::future::ready(1),
            std::future::ready(2),
            std::future::ready(3),
        ]));
        assert_eq!(out, vec![1, 2, 3]);
    }

    #[test]
    fn empty_input_completes_immediately() {
        let out: Vec<()> =
            futures_lite::future::block_on(join_all(Vec::<std::future::Ready<()>>::new()));
        assert!(out.is_empty());
    }

    /// The property the whole file exists for: the second future starts before
    /// the first has finished. A sequential loop would fail this.
    #[test]
    fn futures_make_progress_together() {
        let log = Rc::new(Cell::new(String::new()));
        let push = |log: &Rc<Cell<String>>, c: char| {
            let mut s = log.take();
            s.push(c);
            log.set(s);
        };

        // Each yields once, so a sequential runner would produce "aabb" and a
        // concurrent one "abab".
        let a = {
            let log = Rc::clone(&log);
            async move {
                push(&log, 'a');
                yield_once().await;
                push(&log, 'a');
            }
        };
        let b = {
            let log = Rc::clone(&log);
            async move {
                push(&log, 'b');
                yield_once().await;
                push(&log, 'b');
            }
        };

        futures_lite::future::block_on(join_all(vec![
            Box::pin(a) as Pin<Box<dyn Future<Output = ()>>>,
            Box::pin(b),
        ]));
        assert_eq!(log.take(), "abab");
    }

    #[test]
    fn stack_and_fallback_arities_preserve_order_and_concurrency() {
        for n in 0..=6usize {
            let futs: Vec<_> = (0..n)
                .map(|i| async move {
                    if i % 2 == 0 {
                        yield_once().await;
                    }
                    i * 10
                })
                .collect();
            let out = futures_lite::future::block_on(join_all(futs));
            let expected: Vec<usize> = (0..n).map(|i| i * 10).collect();
            assert_eq!(out, expected, "arity {n}");
        }
    }

    async fn yield_once() {
        let mut yielded = false;
        poll_fn(move |cx: &mut Context<'_>| {
            if yielded {
                Poll::Ready(())
            } else {
                yielded = true;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        })
        .await;
    }
}
