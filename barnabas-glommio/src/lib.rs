//! The glommio binding: four functions.
//!
//! Everything else — connection pooling, leader routing, metadata refresh, the
//! consumer's filtering, the producer's transaction flow — is
//! [`barnabas_client`], written once and shared with the tokio binding. This
//! file is the whole difference between the two runtimes.
//!
//! # `!Send`, and why nothing above had to know
//!
//! `glommio::net::TcpStream` belongs to the core that opened it, so everything
//! built on this transport is `!Send` and must stay on its executor. That is a
//! property of *this* binding, not of the client: `barnabas-client` places no
//! `Send` bound anywhere, so the tokio binding is free to be `Send` from the
//! same code. An abstraction that required `Send` would have forbidden this
//! side outright.

use std::io;
use std::net::{SocketAddr, ToSocketAddrs as _};
use std::time::Duration;

use futures_lite::{AsyncReadExt as _, AsyncWriteExt as _};
use glommio::net::TcpStream;

#[cfg(feature = "tls")]
pub mod tls;

pub use barnabas_client::producer::CompressionCodec;
pub use barnabas_client::{
    BrokerInfo, ConsumerRecords, Error, GroupMetadata, NewTopic, ProducerRecord, RebalanceListener,
    RecordRef, Result, EARLIEST, LATEST,
};
/// SASL works on either runtime — it is the client's business, not the
/// socket's — so the bindings re-export it too. Without this a caller had to
/// depend on `barnabas-client` directly just to name a password.
pub use barnabas_client::{Credentials, SaslMechanism, StartOffset};
pub use barnabas_core::{Disposition, ErrorCode, IsolationLevel, Partitioner};

/// Idle time before the first TCP keepalive probe is sent.
const KEEPALIVE_TIME: Duration = Duration::from_secs(60);
/// Interval between subsequent TCP keepalive probes.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);

fn glommio_to_io(err: glommio::GlommioError<()>) -> io::Error {
    match err {
        glommio::GlommioError::IoError(io) => io,
        other => io::Error::other(other.to_string()),
    }
}

fn resolve_addrs(addr: &str) -> io::Result<Vec<SocketAddr>> {
    if let Ok(sa) = addr.parse::<SocketAddr>() {
        return Ok(vec![sa]);
    }
    let addrs: Vec<SocketAddr> = addr.to_socket_addrs()?.collect();
    if addrs.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("could not resolve any addresses for {addr:?}"),
        ));
    }
    Ok(addrs)
}

async fn connect_addrs(addrs: &[SocketAddr]) -> io::Result<TcpStream> {
    let mut last_err = None;
    for &sa in addrs {
        match TcpStream::connect(sa).await {
            Ok(stream) => {
                // **TCP_NODELAY.** Kafka is request/response over a long-lived
                // connection, which is the exact shape Nagle's algorithm penalises:
                // a request whose last segment is partial waits for the peer's ACK,
                // and the peer's delayed-ACK timer holds that for tens of
                // milliseconds. The Java client and librdkafka both set this.
                // Measuring rskafka, which does not, showed the cost precisely — a
                // reproducible ~41 ms per request at one payload size, and 24
                // requests/s where neighbouring sizes managed 20 000.
                stream.set_nodelay(true).map_err(glommio_to_io)?;
                // **SO_KEEPALIVE.** Detect silently dead broker connections
                // (e.g., half-open links behind a NAT or firewall).
                let keepalive = socket2::TcpKeepalive::new()
                    .with_time(KEEPALIVE_TIME)
                    .with_interval(KEEPALIVE_INTERVAL);
                socket2::SockRef::from(&stream).set_tcp_keepalive(&keepalive)?;
                return Ok(stream);
            }
            Err(err) => last_err = Some(glommio_to_io(err)),
        }
    }
    Err(last_err.unwrap_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "no socket addresses to connect",
        )
    }))
}

/// The runtime selector. Never instantiated — it exists to name a choice.
#[derive(Debug, Clone, Copy)]
pub struct Glommio;

impl barnabas_client::Transport for Glommio {
    type Stream = TcpStream;

    async fn connect(&self, addr: &str) -> io::Result<Self::Stream> {
        // Resolve every candidate address and try them in order (glommio's
        // `TcpStream::connect` only attempts the first resolved address).
        let addrs = resolve_addrs(addr)?;
        connect_addrs(&addrs).await
    }

    async fn read(stream: &mut Self::Stream, buf: &mut [u8]) -> io::Result<usize> {
        stream.read(buf).await
    }

    async fn write_all(stream: &mut Self::Stream, buf: &[u8]) -> io::Result<()> {
        // Plain `TcpStream` writes directly to the kernel socket (`yolo_send`
        // / io_uring) with no userspace write buffer, so `flush()` is a no-op.
        stream.write_all(buf).await
    }

    async fn sleep(dur: Duration) {
        glommio::timer::sleep(dur).await;
    }
}

/// A cluster handle on this core.
pub type Cluster = barnabas_client::Cluster<Glommio>;

/// An assign-only consumer on this core.
pub type Consumer = barnabas_client::Consumer<Glommio>;

/// An idempotent, optionally transactional producer on this core.
pub type Producer = barnabas_client::Producer<Glommio>;

/// The admin client on glommio. See [`barnabas_client::admin`].
pub type Admin = barnabas_client::Admin<Glommio>;

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::task::{Context, Poll, Wake, Waker};

    use barnabas_client::Transport as _;

    struct CountingWaker(AtomicUsize);

    impl Wake for CountingWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[glommio::test]
    async fn sleep_repoll_does_not_leak_wakers_or_timers() {
        let w1 = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let waker1 = Waker::from(Arc::clone(&w1));
        let mut cx1 = Context::from_waker(&waker1);

        let mut sleep = Box::pin(Glommio::sleep(Duration::from_secs(60)));
        assert_eq!(Arc::strong_count(&w1), 2);

        // Re-polling the same sleep 200 times (as `with_timeout` does while
        // socket I/O wakes the task) must keep at most one waker registered in
        // the reactor rather than leaking a new timer entry per poll.
        for _ in 0..200 {
            assert_eq!(Pin::as_mut(&mut sleep).poll(&mut cx1), Poll::Pending);
        }
        assert_eq!(
            Arc::strong_count(&w1),
            3,
            "expected exactly one waker registered in the reactor"
        );

        // Switching to a different waker must displace and drop the old one.
        let w2 = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let waker2 = Waker::from(Arc::clone(&w2));
        let mut cx2 = Context::from_waker(&waker2);
        for _ in 0..50 {
            assert_eq!(Pin::as_mut(&mut sleep).poll(&mut cx2), Poll::Pending);
        }
        assert_eq!(Arc::strong_count(&w1), 2, "old waker must be dropped");
        assert_eq!(
            Arc::strong_count(&w2),
            3,
            "new waker must be registered once"
        );

        // Dropping the sleep must deregister its timer and drop the waker.
        drop(sleep);
        assert_eq!(Arc::strong_count(&w1), 2);
        assert_eq!(Arc::strong_count(&w2), 2);
        assert_eq!(w1.0.load(Ordering::Relaxed), 0);
        assert_eq!(w2.0.load(Ordering::Relaxed), 0);
    }

    #[glommio::test]
    async fn sleep_zero_short_and_max_durations_behave() {
        Glommio::sleep(Duration::ZERO).await;
        Glommio::sleep(Duration::from_millis(5)).await;

        let w = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&w));
        let mut cx = Context::from_waker(&waker);
        let mut forever = Box::pin(Glommio::sleep(Duration::MAX));
        assert_eq!(Pin::as_mut(&mut forever).poll(&mut cx), Poll::Pending);
        assert_eq!(Pin::as_mut(&mut forever).poll(&mut cx), Poll::Pending);
        drop(forever);
        assert_eq!(Arc::strong_count(&w), 2);
    }

    #[glommio::test]
    async fn connect_preserves_connection_refused_error_kind() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let closed_addr = listener.local_addr().expect("local_addr");
        drop(listener);

        let err = Glommio
            .connect(&closed_addr.to_string())
            .await
            .expect_err("connect to closed port must fail");
        assert_eq!(err.kind(), io::ErrorKind::ConnectionRefused);
    }

    #[glommio::test]
    async fn connect_rejects_empty_and_invalid_addresses_without_panicking() {
        for bad in ["", "not-an-address", ":9092"] {
            assert!(
                Glommio.connect(bad).await.is_err(),
                "expected error for invalid address {bad:?}"
            );
        }
        assert_eq!(
            connect_addrs(&[]).await.expect_err("empty slice").kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[glommio::test]
    async fn connect_sets_nodelay_keepalive_and_round_trips() {
        let listener = glommio::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("local_addr");

        let server = glommio::spawn_local(async move {
            let mut stream = listener.accept().await.expect("accept");
            let mut buf = [0u8; 5];
            stream.read_exact(&mut buf).await.expect("read_exact");
            stream.write_all(&buf).await.expect("write_all");
        });

        let mut client = Glommio.connect(&addr.to_string()).await.expect("connect");
        assert!(client.nodelay().expect("nodelay"), "TCP_NODELAY must be on");
        assert!(
            socket2::SockRef::from(&client)
                .keepalive()
                .expect("keepalive"),
            "SO_KEEPALIVE must be on"
        );

        Glommio::write_all(&mut client, b"hello")
            .await
            .expect("write_all");
        let mut reply = [0u8; 5];
        let mut got = 0;
        while got < reply.len() {
            let n = Glommio::read(&mut client, &mut reply[got..])
                .await
                .expect("read");
            assert!(n > 0, "unexpected EOF");
            got += n;
        }
        assert_eq!(&reply, b"hello");

        server.await;
    }

    #[glommio::test]
    async fn connect_fails_over_across_multiple_addresses() {
        let closed_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let closed_addr = closed_listener.local_addr().expect("local_addr");
        drop(closed_listener);

        let live_listener = glommio::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let live_addr = live_listener.local_addr().expect("local_addr");

        let server = glommio::spawn_local(async move {
            let _stream = live_listener.accept().await.expect("accept");
        });

        let stream = connect_addrs(&[closed_addr, live_addr])
            .await
            .expect("must fail over from refused address to live address");
        assert_eq!(stream.peer_addr().expect("peer_addr"), live_addr);
        drop(stream);

        server.await;
    }

    #[glommio::test]
    async fn transport_reports_unencrypted_and_refuses_sasl_plain() {
        assert!(!Glommio.is_encrypted());
        let err = Cluster::connect_with_credentials(
            Glommio,
            &["127.0.0.1:1".to_owned()],
            "plain-check",
            Some(Credentials::plain("alice", "secret")),
        )
        .await
        .err()
        .expect("SASL/PLAIN must be rejected on unencrypted Glommio");
        assert!(
            matches!(err, Error::Sasl(_)),
            "expected Error::Sasl before connecting, got: {err}"
        );
    }

    #[glommio::test]
    async fn read_into_respects_max_bytes_handles_partial_eof_and_cancellation() {
        let listener = glommio::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let (tx, rx) = glommio::channels::local_channel::new_bounded::<()>(1);

        let server = glommio::spawn_local(async move {
            let mut s = listener.accept().await.expect("accept");
            s.set_nodelay(true).expect("nodelay");
            s.write_all(b"abcdefghij").await.expect("write 1");
            rx.recv().await.expect("signal");
            s.write_all(b"XYZ").await.expect("write 2");
            s.close().await.expect("close");
        });

        let mut client = Glommio.connect(&addr.to_string()).await.expect("connect");
        let mut buf = bytes::BytesMut::from(&b"PRE:"[..]);
        buf.reserve(1024);

        assert_eq!(
            Glommio::read_into(&mut client, &mut buf, 0)
                .await
                .expect("zero read"),
            0
        );
        assert_eq!(
            Glommio::read_into(&mut client, &mut buf, usize::MAX)
                .await
                .expect_err("length overflow must error")
                .kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(&buf[..], b"PRE:");

        while buf.len() < 4 + 10 {
            let n = Glommio::read_into(&mut client, &mut buf, 4)
                .await
                .expect("capped read");
            assert!((1..=4).contains(&n), "read {n} exceeded max_bytes=4");
        }
        assert_eq!(&buf[..], b"PRE:abcdefghij");

        // Mid-read cancellation must restore `buf.len()` via `TruncateGuard`.
        let len_before = buf.len();
        let waker = Waker::from(Arc::new(CountingWaker(AtomicUsize::new(0))));
        let mut cx = Context::from_waker(&waker);
        {
            let mut fut = Box::pin(Glommio::read_into(&mut client, &mut buf, 64));
            assert!(matches!(Pin::as_mut(&mut fut).poll(&mut cx), Poll::Pending));
        }
        assert_eq!(buf.len(), len_before);
        assert_eq!(&buf[..], b"PRE:abcdefghij");

        tx.send(()).await.expect("send signal");
        while buf.len() < len_before + 3 {
            let n = Glommio::read_into(&mut client, &mut buf, 64)
                .await
                .expect("post-cancel read");
            assert!(n > 0, "unexpected early EOF");
        }
        assert_eq!(&buf[..], b"PRE:abcdefghijXYZ");
        assert_eq!(
            Glommio::read_into(&mut client, &mut buf, 64)
                .await
                .expect("eof read"),
            0
        );
        assert_eq!(&buf[..], b"PRE:abcdefghijXYZ");

        server.await;
    }
}
