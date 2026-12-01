//! A timeout with no runtime.
//!
//! Every async runtime has one of these, and none of them can be named here —
//! that is the point of [`Transport`](crate::Transport). So it is built from
//! the two things the seam does provide: the future being waited on, and
//! `Transport::sleep`.
//!
//! No dependency, no executor, no `Send` bound. The future is polled first on
//! every wake, so a request that completes in the same poll as its deadline
//! wins — a timeout that fired on a *finished* request would drop a perfectly
//! good connection.

use std::future::{poll_fn, Future};
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use crate::Transport;

/// Run `fut`, giving up after `dur`.
///
/// Returns `None` on timeout.
///
/// Both futures live on the stack (no `Box::pin`), and `T::sleep(dur)` is
/// constructed lazily only if `fut` yields `Poll::Pending` on its first poll —
/// so immediately ready operations never touch the runtime's timer wheel.
pub(crate) async fn with_timeout<T, F>(dur: Duration, fut: F) -> Option<F::Output>
where
    T: Transport,
    F: Future,
{
    let mut work = pin!(fut);
    let mut sleep = pin!(None);

    poll_fn(|cx| {
        // The work first, deliberately: if both are ready, the request won.
        if let Poll::Ready(out) = work.as_mut().poll(cx) {
            return Poll::Ready(Some(out));
        }
        if sleep.is_none() {
            sleep.set(Some(T::sleep(dur)));
        }
        if sleep
            .as_mut()
            .as_pin_mut()
            .expect("sleep initialized above")
            .poll(cx)
            .is_ready()
        {
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Waker};

    static SLEEP_CONSTRUCTIONS: AtomicUsize = AtomicUsize::new(0);

    struct CountingSleepTransport;
    impl Transport for CountingSleepTransport {
        type Stream = ();
        async fn connect(&self, _addr: &str) -> io::Result<()> {
            Ok(())
        }
        async fn read(_stream: &mut (), _buf: &mut [u8]) -> io::Result<usize> {
            Ok(0)
        }
        async fn write_all(_stream: &mut (), _buf: &[u8]) -> io::Result<()> {
            Ok(())
        }
        async fn sleep(_dur: Duration) {
            // Constructed immediately when `sleep()` returns its future?
            // Note: `async fn` runs body on first poll, so test via explicit
            // future wrapper below.
        }
    }

    struct EagerCountingTransport;
    impl Transport for EagerCountingTransport {
        type Stream = ();
        async fn connect(&self, _addr: &str) -> io::Result<()> {
            Ok(())
        }
        async fn read(_stream: &mut (), _buf: &mut [u8]) -> io::Result<usize> {
            Ok(0)
        }
        async fn write_all(_stream: &mut (), _buf: &[u8]) -> io::Result<()> {
            Ok(())
        }
        #[allow(clippy::manual_async_fn)]
        fn sleep(_dur: Duration) -> impl Future<Output = ()> {
            SLEEP_CONSTRUCTIONS.fetch_add(1, Ordering::Relaxed);
            std::future::ready(())
        }
    }

    #[test]
    fn ready_work_never_constructs_sleep() {
        let before = SLEEP_CONSTRUCTIONS.load(Ordering::Relaxed);
        let out = futures_lite::future::block_on(with_timeout::<EagerCountingTransport, _>(
            Duration::from_secs(30),
            std::future::ready(42),
        ));
        assert_eq!(out, Some(42));
        assert_eq!(
            SLEEP_CONSTRUCTIONS.load(Ordering::Relaxed),
            before,
            "immediately ready work must not construct or register a sleep timer"
        );
    }

    #[test]
    fn pending_work_is_polled_once_before_sleep_and_times_out_when_sleep_ready() {
        let work_polls = AtomicUsize::new(0);
        let work = poll_fn(|_cx| {
            work_polls.fetch_add(1, Ordering::Relaxed);
            Poll::<i32>::Pending
        });
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut fut = pin!(with_timeout::<EagerCountingTransport, _>(
            Duration::from_millis(1),
            work,
        ));
        assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(None));
        assert_eq!(work_polls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn with_timeout_preserves_send_without_requiring_it() {
        fn assert_send<F: Future + Send>(_: &F) {}
        let fut = with_timeout::<CountingSleepTransport, _>(
            Duration::from_secs(1),
            std::future::ready(1u32),
        );
        assert_send(&fut);
    }
}
