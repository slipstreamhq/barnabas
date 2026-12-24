//! The client, written once and generic over its sockets.
//!
//! [`barnabas_core`] holds the parts with no IO at all — framing, correlation,
//! filtering, the producer's sequencing rules. This crate holds the part that
//! *sends*: connection pooling, leader routing, metadata refresh, the
//! consumer's fetch loop and the producer's transaction flow. All of it is
//! generic over one small [`Transport`], so a runtime binding supplies four
//! functions and nothing else.
//!
//! # Why the seam is four functions
//!
//! The first version of this crate did not exist: `barnabas-glommio` held all
//! 1368 lines of it. That made the design's claim — "bindings are ~300 lines"
//! — false, and would have made a second binding a copy of the first, with the
//! usual consequence that the two drift and only one gets the bug fix.
//!
//! So the split is by *what actually differs between runtimes*, which turns out
//! to be: open a socket, read, write, sleep. Everything above that is protocol
//! and is identical everywhere.
//!
//! # No `Send` bounds, deliberately
//!
//! Nothing here requires `Send`, on the futures or on the transport. That is
//! what lets a thread-per-core binding hold `!Send` sockets while a
//! work-stealing binding hands out a handle usable across threads — the
//! *binding* decides, and neither choice is imposed by this crate.
//!
//! An abstraction that required `Send` here would forbid the per-core case
//! outright, which is exactly the lowest-common-denominator failure that made
//! a runtime *trait* the wrong shape for `slipstream-rt` (see that crate's
//! `RtCtx`). The difference is that this trait abstracts over **sockets**, not
//! over runtimes: it never spawns, never names an executor, and has nothing to
//! lose by staying bound-free.

use std::future::Future;
use std::io;
use std::time::Duration;

pub mod admin;
pub mod builder;
pub mod cluster;
pub mod consumer;
pub mod group;
pub mod group_kip848;
#[cfg(feature = "gssapi")]
pub mod gssapi;
mod join;
pub mod msk_iam;
pub mod producer;
pub mod sasl;
pub mod share_consumer;
pub mod telemetry;
mod timeout;

pub use admin::{Admin, BrokerInfo, NewTopic};
pub use builder::{ConsumerBuilder, ProducerBuilder, StartOffset};
pub use cluster::Cluster;
pub use consumer::{Consumer, ConsumerRecords, RebalanceListener, RecordRef, EARLIEST, LATEST};
pub use group::{ClassicProtocol, GroupMetadata, GroupProtocol, Membership};
pub use group_kip848::ConsumerGroupProtocol;
#[cfg(feature = "gssapi")]
pub use gssapi::{GssapiConfig, GssapiCredentialsSource};
pub use msk_iam::{AwsCredentials, AwsCredentialsProvider, MskIamConfig};
pub use producer::{Producer, ProducerRecord};
pub use sasl::{Credentials, OAuthToken, OAuthTokenProvider, SaslMechanism};
pub use share_consumer::{ShareConsumer, ShareConsumerBuilder, ShareRecord};
pub use telemetry::{TelemetryPushOutcome, TelemetryReporter};

use barnabas_core::{Disposition, ErrorCode};

fn validate_tls_port(addr: &str, port: &str) -> io::Result<()> {
    port.parse::<u16>().map(|_| ()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid port in address: {addr:?}"),
        )
    })
}

/// Extracts the validated hostname or IP literal for TLS SNI / certificate
/// verification from a Kafka broker `host:port`, `[ipv6]:port`, or bare host
/// address string.
///
/// Rejects malformed bracketed IPv6 literals, unexpected trailing characters,
/// and non-`u16` ports so callers never silently strip or misverify a broker
/// identity.
pub fn extract_tls_host(addr: &str) -> io::Result<&str> {
    if let Some(rest) = addr.strip_prefix('[') {
        let Some((host, tail)) = rest.split_once(']') else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unclosed IPv6 bracket in address: {addr:?}"),
            ));
        };
        if let Some(port) = tail.strip_prefix(':') {
            validate_tls_port(addr, port)?;
        } else if !tail.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unexpected trailing characters after ']' in address: {addr:?}"),
            ));
        }
        if host.parse::<std::net::Ipv6Addr>().is_err() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid IPv6 address inside brackets: {addr:?}"),
            ));
        }
        return Ok(host);
    }
    if addr.parse::<std::net::IpAddr>().is_ok() {
        return Ok(addr);
    }
    if let Some((host, port)) = addr.rsplit_once(':') {
        validate_tls_port(addr, port)?;
        return Ok(host);
    }
    Ok(addr)
}

/// What a runtime must provide: a socket and a timer.
///
/// **`connect` takes `&self`** so a transport can carry configuration —
/// a TLS client config, a root store, a server-name policy. That is what makes
/// encryption a binding-level concern rather than something this crate has to
/// know about: `Consumer<GlommioTls>` and `Consumer<Glommio>` are the same
/// client over different sockets.
///
/// The rest are associated functions: reading, writing and sleeping need no
/// configuration, and requiring `&self` for them would mean borrowing the
/// transport across every request for nothing.
pub trait Transport: 'static {
    /// The runtime's stream — a TCP socket, or a TLS session over one.
    type Stream: 'static;

    /// Open a connection to `host:port`.
    fn connect(&self, addr: &str) -> impl Future<Output = io::Result<Self::Stream>>;

    /// Read into `buf`, returning the byte count. Zero means the peer closed.
    fn read(stream: &mut Self::Stream, buf: &mut [u8]) -> impl Future<Output = io::Result<usize>>;

    /// Read up to `max_bytes` directly into `buf`, returning the byte count
    /// appended (`0` means the peer closed the connection).
    ///
    /// Implementations must leave `buf.len()` unchanged on error or if the
    /// returned future is dropped before completion (cancel-safe), and must
    /// never append more than `max_bytes` bytes.
    ///
    /// The default implementation grows `buf` behind an inline RAII truncate
    /// guard and delegates to [`Self::read`]. Runtimes whose stream supports
    /// reading into uninitialized `BufMut` spare capacity (such as Tokio's
    /// `AsyncReadExt::read_buf`) can override this to avoid zero-initialising
    /// the scratch region.
    fn read_into(
        stream: &mut Self::Stream,
        buf: &mut bytes::BytesMut,
        max_bytes: usize,
    ) -> impl Future<Output = io::Result<usize>> {
        async move {
            struct TruncateGuard<'a> {
                buf: &'a mut bytes::BytesMut,
                len: usize,
            }
            impl Drop for TruncateGuard<'_> {
                fn drop(&mut self) {
                    self.buf.truncate(self.len);
                }
            }

            if max_bytes == 0 {
                return Ok(0);
            }
            let start = buf.len();
            let target = start.checked_add(max_bytes).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "read_into length overflow")
            })?;
            buf.resize(target, 0);
            let mut guard = TruncateGuard { buf, len: start };
            let n = Self::read(stream, &mut guard.buf[start..target]).await?;
            let clamped = n.min(max_bytes);
            guard.len = start + clamped;
            Ok(clamped)
        }
    }

    /// Write all of `buf`.
    fn write_all(stream: &mut Self::Stream, buf: &[u8]) -> impl Future<Output = io::Result<()>>;

    /// Sleep, for retry backoff.
    fn sleep(dur: Duration) -> impl Future<Output = ()>;

    /// Whether this transport encrypts wire traffic (e.g. TLS).
    ///
    /// Defaults to `false`. Plaintext transports refuse `SASL/PLAIN`
    /// credentials because `PLAIN` transmits the password in the clear.
    fn is_encrypted(&self) -> bool {
        false
    }

    /// Performs a single cleartext 4-byte big-endian length-prefixed TCP
    /// request/response exchange (RFC 4120 §7.2.2 Kerberos KDC TCP framing).
    ///
    /// Plaintext transports use [`Self::connect`] / [`Self::write_all`] /
    /// [`Self::read_into`] directly. TLS transports (`GlommioTls`, `TokioTls`)
    /// should override this method to delegate to their underlying plaintext
    /// transport so `SASL_SSL/GSSAPI` talks cleartext Kerberos TCP to the KDC
    /// while keeping Kafka broker connections encrypted.
    fn tcp_framed_exchange(
        &self,
        addr: &str,
        payload: &[u8],
        max_response_bytes: usize,
    ) -> impl Future<Output = io::Result<Vec<u8>>> {
        async move {
            let mut stream = self.connect(addr).await?;
            let len = u32::try_from(payload.len()).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "TCP frame exceeds u32::MAX")
            })?;
            let mut wire = Vec::with_capacity(4 + payload.len());
            wire.extend_from_slice(&len.to_be_bytes());
            wire.extend_from_slice(payload);
            Self::write_all(&mut stream, &wire).await?;

            let mut buf = bytes::BytesMut::with_capacity(4096);
            while buf.len() < 4 {
                let want = 4 - buf.len();
                let n = Self::read_into(&mut stream, &mut buf, want).await?;
                if n == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "peer closed before sending 4-byte length prefix",
                    ));
                }
            }
            let resp_len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
            if resp_len > max_response_bytes {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "framed TCP response length {resp_len} exceeds limit {max_response_bytes}"
                    ),
                ));
            }
            buf.clear();
            buf.reserve(resp_len);
            while buf.len() < resp_len {
                let want = (resp_len - buf.len()).min(64 * 1024);
                let n = Self::read_into(&mut stream, &mut buf, want).await?;
                if n == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "peer closed mid-frame",
                    ));
                }
            }
            Ok(buf.to_vec())
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("core: {0}")]
    Core(#[from] barnabas_core::Error),

    #[error("io: {0}")]
    Io(#[from] io::Error),

    #[error("connect {addr}: {source}")]
    Connect {
        addr: String,
        #[source]
        source: io::Error,
    },

    /// A broker error code, with what the client should do about it. Carrying
    /// the [`Disposition`] means a caller can react without re-deriving the
    /// taxonomy — and cannot accidentally retry something fatal.
    #[error("{op} failed with error code {code} ({disposition:?})")]
    Broker {
        op: &'static str,
        code: i16,
        disposition: Disposition,
    },

    /// The partition has no leader even after a metadata refresh — what a
    /// partition mid-election looks like. Separate from [`Self::Broker`] so a
    /// caller can back off and retry rather than treat it as fatal.
    #[error("{topic}-{partition} has no leader")]
    NoLeader { topic: String, partition: i32 },

    /// A misuse of the producer, caught by the state machine rather than by a
    /// broker — producing outside a transaction, to an unenrolled partition, or
    /// after being fenced.
    #[error("producer: {0}")]
    Producer(#[from] barnabas_core::producer::ProducerError),

    /// A request outlived its deadline. The connection is dropped with it —
    /// see [`Cluster::call_at`](cluster::Cluster).
    #[error("{op:?} to {addr} timed out")]
    Timeout {
        op: kafka_protocol::messages::ApiKey,
        addr: String,
    },

    /// Authentication failed, or the broker does not offer the mechanism.
    #[error("sasl: {0}")]
    Sasl(String),

    #[error("the broker's response contained no {0}")]
    Missing(&'static str),

    /// A request/response call was attempted on a connection that already has
    /// requests in flight.
    ///
    /// **This is a bug in this client, surfaced rather than suffered.** Kafka
    /// answers a connection's requests in order, so a `call` on a busy
    /// connection reads the *previous* request's response — a fetch decoded as
    /// an offset commit, or worse, a response that happens to parse. Anything
    /// pipelining deliberately uses `send`/`recv` and manages the order itself;
    /// anything else must leave the connection idle first.
    #[error("{op:?} on {addr}: {in_flight} request(s) already in flight on this connection")]
    ConnectionBusy {
        op: kafka_protocol::messages::ApiKey,
        addr: String,
        in_flight: usize,
    },
}

pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    /// Whether this error indicates the target broker connection failed or
    /// timed out so cached leader/coordinator routing must be invalidated.
    pub(crate) fn is_broker_unreachable(&self) -> bool {
        matches!(
            self,
            Self::Io(_) | Self::Connect { .. } | Self::Timeout { .. }
        )
    }

    /// Whether this transport error failed fast (socket reset/EOF or refused
    /// connect) and may be retried automatically inside an RPC retry loop.
    /// `Timeout` is excluded so a hung broker never multiplies a request
    /// deadline across `MAX_RETRIES`.
    pub(crate) fn is_fast_transport_failure(&self) -> bool {
        matches!(self, Self::Io(_) | Self::Connect { .. })
    }
}

pub(crate) fn check(op: &'static str, code: i16) -> Result<()> {
    let code = ErrorCode(code);
    if code.is_ok() {
        return Ok(());
    }
    Err(Error::Broker {
        op,
        code: code.0,
        disposition: code.disposition(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    enum StubBehavior {
        Data(Vec<u8>),
        Err,
        PendingForever,
    }

    struct StubTransport;
    impl Transport for StubTransport {
        type Stream = StubBehavior;

        async fn connect(&self, _addr: &str) -> io::Result<Self::Stream> {
            Ok(StubBehavior::Data(Vec::new()))
        }

        async fn read(stream: &mut Self::Stream, buf: &mut [u8]) -> io::Result<usize> {
            match stream {
                StubBehavior::Data(data) => {
                    let n = data.len().min(buf.len());
                    buf[..n].copy_from_slice(&data[..n]);
                    data.drain(..n);
                    Ok(n)
                }
                StubBehavior::Err => Err(io::Error::new(io::ErrorKind::BrokenPipe, "boom")),
                StubBehavior::PendingForever => std::future::pending::<io::Result<usize>>().await,
            }
        }

        async fn write_all(_stream: &mut Self::Stream, _buf: &[u8]) -> io::Result<()> {
            Ok(())
        }

        async fn sleep(_dur: Duration) {}
    }

    fn poll_once<F: Future>(fut: std::pin::Pin<&mut F>) -> Poll<F::Output> {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        fut.poll(&mut cx)
    }

    #[test]
    fn default_read_into_appends_caps_and_truncates_on_err_or_cancel() {
        fn assert_send<F: Future + Send>(_: &F) {}

        // 1. Appends after existing bytes and respects max_bytes cap.
        let mut stream = StubBehavior::Data(b"abcdef".to_vec());
        let mut buf = bytes::BytesMut::from(&b"pre:"[..]);
        {
            let fut = pin!(StubTransport::read_into(&mut stream, &mut buf, 4));
            assert_send(&*fut);
            match poll_once(fut) {
                Poll::Ready(Ok(4)) => {}
                other => panic!("expected Ready(Ok(4)), got {other:?}"),
            }
        }
        assert_eq!(&buf[..], b"pre:abcd");

        // 2. Truncates back to start on Err.
        let mut err_stream = StubBehavior::Err;
        {
            let fut = pin!(StubTransport::read_into(&mut err_stream, &mut buf, 64));
            assert!(matches!(poll_once(fut), Poll::Ready(Err(_))));
        }
        assert_eq!(&buf[..], b"pre:abcd");

        // 3. Truncates back to start on mid-read drop/cancellation.
        let mut pending_stream = StubBehavior::PendingForever;
        {
            let fut = pin!(StubTransport::read_into(&mut pending_stream, &mut buf, 128));
            assert!(matches!(poll_once(fut), Poll::Pending));
            // `fut` is dropped here while Pending -> TruncateGuard restores `buf.len()`.
        }
        assert_eq!(&buf[..], b"pre:abcd");
    }

    #[test]
    fn extract_tls_host_handles_dns_ipv4_ipv6_and_rejects_malformed() {
        assert_eq!(extract_tls_host("broker.example.com:9092").unwrap(), "broker.example.com");
        assert_eq!(extract_tls_host("broker.example.com").unwrap(), "broker.example.com");
        assert_eq!(extract_tls_host("127.0.0.1:9092").unwrap(), "127.0.0.1");
        assert_eq!(extract_tls_host("127.0.0.1").unwrap(), "127.0.0.1");
        assert_eq!(extract_tls_host("[::1]:9092").unwrap(), "::1");
        assert_eq!(extract_tls_host("[2001:db8::1]:9093").unwrap(), "2001:db8::1");
        assert_eq!(extract_tls_host("::1").unwrap(), "::1");
        assert!(extract_tls_host("[::1").is_err());
        assert!(extract_tls_host("[::1]junk").is_err());
        assert!(extract_tls_host("[not-an-ip]:9092").is_err());
        assert!(extract_tls_host("broker:99999").is_err());
        assert!(extract_tls_host("broker:abc").is_err());
    }
}
