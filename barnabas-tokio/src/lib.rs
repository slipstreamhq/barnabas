//! The tokio binding: four functions.
//!
//! Everything else — connection pooling, leader routing, metadata refresh, the
//! consumer's filtering, the producer's transaction flow — is
//! [`barnabas_client`], written once and shared with the per-core binding. This
//! file is the whole difference between the two runtimes.
//!
//! # What this binding proves
//!
//! That the sans-io split holds. The claim was that a state machine naming no
//! runtime can serve both a thread-per-core client and a work-stealing one; the
//! evidence is that adding tokio took a socket adapter and no protocol code at
//! all. If the split had been wrong, this file would be a copy of
//! `barnabas-glommio` with the types changed.
//!
//! # `Send`
//!
//! `tokio::net::TcpStream` is `Send`, so everything built on this transport is
//! too, and a handle can move between worker threads. Nothing in
//! `barnabas-client` asked for that or forbade it — the binding decides, which
//! is the point.

#![forbid(unsafe_code)]

use std::io;
use std::time::Duration;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

#[cfg(any(feature = "tls-ring", feature = "tls-aws-lc-rs"))]
pub mod tls;

#[cfg(feature = "gssapi")]
pub use barnabas_client::{GssapiConfig, GssapiCredentialsSource};

pub use barnabas_client::producer::CompressionCodec;
pub use barnabas_client::{
    BrokerInfo, ConsumerRecords, Error, GroupMetadata, NewTopic, ProducerRecord, RebalanceListener,
    RecordRef, Result, EARLIEST, LATEST,
};
/// SASL works on either runtime — it is the client's business, not the
/// socket's — so the bindings re-export it too. Without this a caller had to
/// depend on `barnabas-client` directly just to name a password.
pub use barnabas_client::{
    AwsCredentials, AwsCredentialsProvider, ConsumerGroupProtocol, Credentials, MskIamConfig,
    OAuthToken, OAuthTokenProvider, SaslMechanism, StartOffset,
};
pub use barnabas_core::{Disposition, ErrorCode, IsolationLevel, Partitioner};

/// Idle time before the first TCP keepalive probe is sent.
const KEEPALIVE_TIME: Duration = Duration::from_secs(60);
/// Interval between subsequent TCP keepalive probes.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);

/// The runtime selector. Never instantiated — it exists to name a choice.
#[derive(Debug, Clone, Copy, Default)]
pub struct Tokio;

impl barnabas_client::Transport for Tokio {
    type Stream = TcpStream;

    async fn connect(&self, addr: &str) -> io::Result<Self::Stream> {
        let stream = TcpStream::connect(addr).await?;
        // **TCP_NODELAY.** Kafka is request/response over a long-lived
        // connection, which is the exact shape Nagle's algorithm penalises: a
        // request whose last segment is partial waits for the peer's ACK, and
        // the peer's delayed-ACK timer holds that for tens of milliseconds. The
        // Java client and librdkafka both set this. Measuring rskafka, which
        // does not, showed the cost precisely — a reproducible ~41 ms per
        // request at one payload size, and 24 requests/s where neighbouring
        // sizes managed 20 000.
        stream.set_nodelay(true)?;
        // **SO_KEEPALIVE.** Detect silently dead broker connections (e.g.,
        // half-open links behind a NAT or firewall).
        let keepalive = socket2::TcpKeepalive::new()
            .with_time(KEEPALIVE_TIME)
            .with_interval(KEEPALIVE_INTERVAL);
        socket2::SockRef::from(&stream).set_tcp_keepalive(&keepalive)?;
        Ok(stream)
    }

    async fn read(stream: &mut Self::Stream, buf: &mut [u8]) -> io::Result<usize> {
        stream.read(buf).await
    }

    async fn read_into(
        stream: &mut Self::Stream,
        buf: &mut bytes::BytesMut,
        max_bytes: usize,
    ) -> io::Result<usize> {
        if max_bytes == 0 {
            return Ok(0);
        }
        if buf.len().checked_add(max_bytes).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "read_into length overflow",
            ));
        }
        buf.reserve(max_bytes);
        stream
            .read_buf(&mut bytes::BufMut::limit(buf, max_bytes))
            .await
    }

    async fn write_all(stream: &mut Self::Stream, buf: &[u8]) -> io::Result<()> {
        // Plain `tokio::net::TcpStream` has no userspace write buffer, so
        // `flush()` is a no-op.
        stream.write_all(buf).await
    }

    async fn sleep(dur: Duration) {
        tokio::time::sleep(dur).await;
    }
}

/// A cluster handle on tokio.
pub type Cluster = barnabas_client::Cluster<Tokio>;

/// An assign-only or group consumer on tokio (`Send`).
pub type Consumer = barnabas_client::Consumer<
    Tokio,
    dyn RebalanceListener + Send,
    dyn barnabas_core::group::Assignor + Send,
>;

/// An idempotent, optionally transactional producer on tokio.
pub type Producer = barnabas_client::Producer<Tokio>;

/// The admin client on tokio. See [`barnabas_client::admin`].
pub type Admin = barnabas_client::Admin<Tokio>;

/// A KIP-932 Share Group competing-consumer queue client on tokio (`Send`).
pub type ShareConsumer = barnabas_client::ShareConsumer<Tokio>;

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

    #[tokio::test]
    async fn sleep_repoll_does_not_leak_wakers() {
        let w1 = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let waker1 = Waker::from(Arc::clone(&w1));
        let mut cx1 = Context::from_waker(&waker1);

        let mut sleep = Box::pin(Tokio::sleep(Duration::from_secs(60)));
        for _ in 0..200 {
            assert_eq!(Pin::as_mut(&mut sleep).poll(&mut cx1), Poll::Pending);
        }
        assert_eq!(Arc::strong_count(&w1), 3);

        let w2 = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let waker2 = Waker::from(Arc::clone(&w2));
        let mut cx2 = Context::from_waker(&waker2);
        for _ in 0..50 {
            assert_eq!(Pin::as_mut(&mut sleep).poll(&mut cx2), Poll::Pending);
        }
        assert_eq!(Arc::strong_count(&w1), 2);
        assert_eq!(Arc::strong_count(&w2), 3);

        drop(sleep);
        assert_eq!(Arc::strong_count(&w1), 2);
        assert_eq!(Arc::strong_count(&w2), 2);
        assert_eq!(w1.0.load(Ordering::Relaxed), 0);
        assert_eq!(w2.0.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn sleep_zero_and_short_durations_behave() {
        Tokio::sleep(Duration::ZERO).await;
        Tokio::sleep(Duration::from_millis(5)).await;
    }

    #[tokio::test]
    async fn connect_preserves_connection_refused_error_kind() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let closed_addr = listener.local_addr().expect("local_addr");
        drop(listener);

        let err = Tokio
            .connect(&closed_addr.to_string())
            .await
            .expect_err("connect to closed port must fail");
        assert_eq!(err.kind(), io::ErrorKind::ConnectionRefused);
    }

    #[tokio::test]
    async fn connect_sets_nodelay_keepalive_and_round_trips() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("local_addr");

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut buf = [0u8; 5];
            stream.read_exact(&mut buf).await.expect("read_exact");
            stream.write_all(&buf).await.expect("write_all");
        });

        let mut client = Tokio.connect(&addr.to_string()).await.expect("connect");
        assert!(client.nodelay().expect("nodelay"), "TCP_NODELAY must be on");
        assert!(
            socket2::SockRef::from(&client)
                .keepalive()
                .expect("keepalive"),
            "SO_KEEPALIVE must be on"
        );

        Tokio::write_all(&mut client, b"hello")
            .await
            .expect("write_all");
        let mut reply = [0u8; 5];
        let mut got = 0;
        while got < reply.len() {
            let n = Tokio::read(&mut client, &mut reply[got..])
                .await
                .expect("read");
            assert!(n > 0, "unexpected EOF");
            got += n;
        }
        assert_eq!(&reply, b"hello");

        server.await.expect("server task");
    }

    #[tokio::test]
    async fn transport_reports_unencrypted_and_refuses_sasl_plain() {
        assert!(!Tokio.is_encrypted());
        let err = Cluster::connect_with_credentials(
            Tokio,
            &["127.0.0.1:1".to_owned()],
            "plain-check",
            Some(Credentials::plain("alice", "secret")),
        )
        .await
        .err()
        .expect("SASL/PLAIN must be rejected on unencrypted Tokio");
        assert!(
            matches!(err, Error::Sasl(_)),
            "expected Error::Sasl before connecting, got: {err}"
        );
    }

    #[tokio::test]
    async fn read_into_respects_max_bytes_handles_partial_eof_and_cancellation() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();

        let server = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.expect("accept");
            s.set_nodelay(true).expect("nodelay");
            s.write_all(b"abcdefghij").await.expect("write 1");
            rx.await.expect("signal");
            s.write_all(b"XYZ").await.expect("write 2");
            s.shutdown().await.expect("shutdown");
        });

        let mut client = Tokio.connect(&addr.to_string()).await.expect("connect");
        let mut buf = bytes::BytesMut::from(&b"PRE:"[..]);
        // Reserve far more than `max_bytes` to ensure `BufMut::limit` enforces
        // the upper bound even when spare capacity exceeds `max_bytes`.
        buf.reserve(1024);

        assert_eq!(
            Tokio::read_into(&mut client, &mut buf, 0)
                .await
                .expect("zero read"),
            0
        );
        assert_eq!(
            Tokio::read_into(&mut client, &mut buf, usize::MAX)
                .await
                .expect_err("length overflow must error")
                .kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(&buf[..], b"PRE:");

        while buf.len() < 4 + 10 {
            let n = Tokio::read_into(&mut client, &mut buf, 4)
                .await
                .expect("capped read");
            assert!((1..=4).contains(&n), "read {n} exceeded max_bytes=4");
        }
        assert_eq!(&buf[..], b"PRE:abcdefghij");

        // Mid-read cancellation must leave `buf.len()` unchanged.
        let len_before = buf.len();
        let waker = Waker::from(Arc::new(CountingWaker(AtomicUsize::new(0))));
        let mut cx = Context::from_waker(&waker);
        {
            let mut fut = Box::pin(Tokio::read_into(&mut client, &mut buf, 64));
            assert!(matches!(Pin::as_mut(&mut fut).poll(&mut cx), Poll::Pending));
        }
        assert_eq!(buf.len(), len_before);
        assert_eq!(&buf[..], b"PRE:abcdefghij");

        // After cancellation, subsequent reads still receive the next payload
        // followed by a clean EOF (`Ok(0)`).
        tx.send(()).expect("send signal");
        while buf.len() < len_before + 3 {
            let n = Tokio::read_into(&mut client, &mut buf, 64)
                .await
                .expect("post-cancel read");
            assert!(n > 0, "unexpected early EOF");
        }
        assert_eq!(&buf[..], b"PRE:abcdefghijXYZ");
        assert_eq!(
            Tokio::read_into(&mut client, &mut buf, 64)
                .await
                .expect("eof read"),
            0
        );
        assert_eq!(&buf[..], b"PRE:abcdefghijXYZ");

        server.await.expect("server task");
    }
}
