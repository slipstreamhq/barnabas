//! TLS over glommio, as a second [`Transport`](barnabas_client::Transport).
//!
//! Nothing in `barnabas-client` changes to support this: a TLS connection is
//! just a different `Transport::Stream`, so `Consumer<GlommioTls>` is the same
//! client as `Consumer<Glommio>` over a different socket. That is what the seam
//! was for.
//!
//! `futures-rustls` works over glommio's streams unmodified — proven before
//! this was written, in `spikes/glommio-rustls`.

use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv6Addr};
use std::sync::Arc;
use std::time::Duration;

use futures_lite::{AsyncReadExt as _, AsyncWriteExt as _};
use futures_rustls::client::TlsStream;
use futures_rustls::TlsConnector;
use rustls::pki_types::ServerName;
pub use rustls::{ClientConfig, RootCertStore};

use crate::Glommio;

fn validate_port(addr: &str, port: &str) -> io::Result<()> {
    port.parse::<u16>().map(|_| ()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid port in address: {addr:?}"),
        )
    })
}

fn extract_host(addr: &str) -> io::Result<&str> {
    if let Some(rest) = addr.strip_prefix('[') {
        let Some((host, tail)) = rest.split_once(']') else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unclosed IPv6 bracket in address: {addr:?}"),
            ));
        };
        if let Some(port) = tail.strip_prefix(':') {
            validate_port(addr, port)?;
        } else if !tail.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unexpected trailing characters after ']' in address: {addr:?}"),
            ));
        }
        if host.parse::<Ipv6Addr>().is_err() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid IPv6 address inside brackets: {addr:?}"),
            ));
        }
        return Ok(host);
    }
    if addr.parse::<IpAddr>().is_ok() {
        return Ok(addr);
    }
    if let Some((host, port)) = addr.rsplit_once(':') {
        validate_port(addr, port)?;
        return Ok(host);
    }
    Ok(addr)
}

fn server_name_for(addr: &str) -> io::Result<ServerName<'static>> {
    let host = extract_host(addr)?.to_owned();
    ServerName::try_from(host)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))
}

/// A TLS transport for glommio.
///
/// Cheap to clone: the `ClientConfig` is shared, which is how rustls wants it —
/// session tickets and the certificate store are per-config, not per-connection.
#[derive(Clone)]
pub struct GlommioTls {
    connector: TlsConnector,
}

impl fmt::Debug for GlommioTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GlommioTls").finish_non_exhaustive()
    }
}

impl GlommioTls {
    /// TLS with the platform's usual public roots (`webpki-roots`).
    ///
    /// **Certificate verification is on**, which is the only reason to use TLS
    /// at all; there is deliberately no "skip verification" switch. A caller
    /// with a private CA supplies it through [`Self::with_roots`].
    #[must_use]
    pub fn new() -> Self {
        let mut roots = RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        Self::with_roots(roots)
    }

    /// TLS trusting exactly `roots` — a private CA, or a pinned certificate.
    #[must_use]
    pub fn with_roots(roots: RootCertStore) -> Self {
        // Name the provider explicitly. rustls will not pick one from features
        // alone, and the failure is a runtime panic in whichever binary forgot
        // to install a default — recorded the hard way in G4.
        let config =
            ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .expect("ring provides the default protocol versions")
                .with_root_certificates(roots)
                .with_no_client_auth();

        Self {
            connector: TlsConnector::from(Arc::new(config)),
        }
    }

    /// Build from a fully-specified rustls config — client certificates,
    /// custom verifiers, ALPN.
    #[must_use]
    pub fn from_config(config: Arc<ClientConfig>) -> Self {
        Self {
            connector: TlsConnector::from(config),
        }
    }
}

impl Default for GlommioTls {
    fn default() -> Self {
        Self::new()
    }
}

impl barnabas_client::Transport for GlommioTls {
    type Stream = TlsStream<glommio::net::TcpStream>;

    async fn connect(&self, addr: &str) -> io::Result<Self::Stream> {
        // The certificate is verified against the *host* the caller named, not
        // the address it resolved to — otherwise DNS decides who we trust.
        let server_name = server_name_for(addr)?;

        let tcp = <Glommio as barnabas_client::Transport>::connect(&Glommio, addr).await?;
        self.connector.connect(server_name, tcp).await
    }

    async fn read(stream: &mut Self::Stream, buf: &mut [u8]) -> io::Result<usize> {
        stream.read(buf).await
    }

    async fn write_all(stream: &mut Self::Stream, buf: &[u8]) -> io::Result<()> {
        stream.write_all(buf).await?;
        // Required on TLS streams: rustls buffers encrypted records internally
        // when the underlying socket returns `WouldBlock`, so `flush()` drains
        // any remaining ciphertext onto the wire.
        stream.flush().await
    }

    async fn sleep(dur: Duration) {
        glommio::timer::sleep(dur).await;
    }

    fn is_encrypted(&self) -> bool {
        true
    }

    async fn tcp_framed_exchange(
        &self,
        addr: &str,
        payload: &[u8],
        max_response_bytes: usize,
    ) -> io::Result<Vec<u8>> {
        <Glommio as barnabas_client::Transport>::tcp_framed_exchange(
            &Glommio,
            addr,
            payload,
            max_response_bytes,
        )
        .await
    }
}

/// A cluster handle over TLS.
pub type TlsCluster = barnabas_client::Cluster<GlommioTls>;
/// An assign-only consumer over TLS.
pub type TlsConsumer = barnabas_client::Consumer<GlommioTls>;
/// A producer over TLS.
pub type TlsProducer = barnabas_client::Producer<GlommioTls>;
/// An admin client over TLS.
pub type TlsAdmin = barnabas_client::Admin<GlommioTls>;

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    use barnabas_client::Transport as _;
    use futures_rustls::TlsAcceptor;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
    use rustls::ServerConfig;

    // Test ECDSA P-256 CA + end-entity server certificate (valid 2020-01-01 ..
    // 2099-12-31) with SANs: DNS:localhost, IP:127.0.0.1, IP:::1. Used strictly
    // for offline loopback TLS handshake tests.
    const TEST_CA_CERT_DER: &[u8] = &[
        0x30, 0x82, 0x01, 0x7d, 0x30, 0x82, 0x01, 0x22, 0xa0, 0x03, 0x02, 0x01, 0x02, 0x02, 0x14,
        0x33, 0x7e, 0xce, 0x74, 0x28, 0x24, 0x67, 0x6b, 0x2f, 0xf4, 0x3e, 0xa9, 0xfc, 0xe1, 0xfa,
        0x32, 0x0b, 0x1a, 0x2e, 0x3e, 0x30, 0x0a, 0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04,
        0x03, 0x02, 0x30, 0x1b, 0x31, 0x19, 0x30, 0x17, 0x06, 0x03, 0x55, 0x04, 0x03, 0x0c, 0x10,
        0x62, 0x61, 0x72, 0x6e, 0x61, 0x62, 0x61, 0x73, 0x2d, 0x74, 0x65, 0x73, 0x74, 0x2d, 0x63,
        0x61, 0x30, 0x20, 0x17, 0x0d, 0x32, 0x30, 0x30, 0x31, 0x30, 0x31, 0x30, 0x30, 0x30, 0x30,
        0x30, 0x30, 0x5a, 0x18, 0x0f, 0x32, 0x30, 0x39, 0x39, 0x31, 0x32, 0x33, 0x31, 0x32, 0x33,
        0x35, 0x39, 0x35, 0x39, 0x5a, 0x30, 0x1b, 0x31, 0x19, 0x30, 0x17, 0x06, 0x03, 0x55, 0x04,
        0x03, 0x0c, 0x10, 0x62, 0x61, 0x72, 0x6e, 0x61, 0x62, 0x61, 0x73, 0x2d, 0x74, 0x65, 0x73,
        0x74, 0x2d, 0x63, 0x61, 0x30, 0x59, 0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d,
        0x02, 0x01, 0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07, 0x03, 0x42, 0x00,
        0x04, 0xe9, 0x99, 0x69, 0xaf, 0xde, 0xe2, 0x44, 0xac, 0x5a, 0xee, 0x5a, 0xa9, 0x5a, 0x69,
        0x3d, 0xaa, 0x71, 0x86, 0x7d, 0x69, 0x69, 0xfa, 0x92, 0x9b, 0xcf, 0x70, 0x56, 0x38, 0x47,
        0x6a, 0x56, 0xc2, 0xfa, 0x07, 0x95, 0x2a, 0xd3, 0x43, 0x61, 0x12, 0x0d, 0x7a, 0x4e, 0x39,
        0x6a, 0x8a, 0x70, 0x77, 0x69, 0xcc, 0x9d, 0xef, 0x42, 0x71, 0x3f, 0xb5, 0xd3, 0x45, 0x45,
        0x8e, 0x72, 0x19, 0x21, 0x63, 0xa3, 0x42, 0x30, 0x40, 0x30, 0x0f, 0x06, 0x03, 0x55, 0x1d,
        0x13, 0x01, 0x01, 0xff, 0x04, 0x05, 0x30, 0x03, 0x01, 0x01, 0xff, 0x30, 0x0e, 0x06, 0x03,
        0x55, 0x1d, 0x0f, 0x01, 0x01, 0xff, 0x04, 0x04, 0x03, 0x02, 0x01, 0x06, 0x30, 0x1d, 0x06,
        0x03, 0x55, 0x1d, 0x0e, 0x04, 0x16, 0x04, 0x14, 0xdc, 0xf2, 0xe6, 0xae, 0x7d, 0x44, 0xd2,
        0xc9, 0x25, 0x48, 0x8a, 0x6e, 0x88, 0x1c, 0x5f, 0xc2, 0x8e, 0xd3, 0x2d, 0x01, 0x30, 0x0a,
        0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02, 0x03, 0x49, 0x00, 0x30, 0x46,
        0x02, 0x21, 0x00, 0x84, 0xac, 0xbe, 0xf3, 0x8c, 0xae, 0x9d, 0x6e, 0x1a, 0x07, 0x0e, 0x34,
        0xf6, 0x71, 0x43, 0xb7, 0x5f, 0x69, 0x79, 0x92, 0x72, 0xd2, 0x61, 0x36, 0xdf, 0x31, 0xe5,
        0x6e, 0x7c, 0xc7, 0xbd, 0xec, 0x02, 0x21, 0x00, 0x86, 0x34, 0xa6, 0x57, 0xa9, 0xb1, 0xa1,
        0x83, 0x75, 0x65, 0x7d, 0xb8, 0x7c, 0x4c, 0x0d, 0xbc, 0xd7, 0xf4, 0xa2, 0xcf, 0x76, 0x8f,
        0xc9, 0x6b, 0x68, 0x02, 0x1f, 0x91, 0xd4, 0x38, 0x1d, 0xf8,
    ];

    const TEST_SERVER_CERT_DER: &[u8] = &[
        0x30, 0x82, 0x01, 0x96, 0x30, 0x82, 0x01, 0x3c, 0xa0, 0x03, 0x02, 0x01, 0x02, 0x02, 0x14,
        0x46, 0xb9, 0xa8, 0x0d, 0xb2, 0xe4, 0x67, 0xe4, 0x63, 0x90, 0xc8, 0x8f, 0xd0, 0x13, 0x19,
        0xa5, 0xfa, 0x26, 0xaf, 0x30, 0x30, 0x0a, 0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04,
        0x03, 0x02, 0x30, 0x1b, 0x31, 0x19, 0x30, 0x17, 0x06, 0x03, 0x55, 0x04, 0x03, 0x0c, 0x10,
        0x62, 0x61, 0x72, 0x6e, 0x61, 0x62, 0x61, 0x73, 0x2d, 0x74, 0x65, 0x73, 0x74, 0x2d, 0x63,
        0x61, 0x30, 0x20, 0x17, 0x0d, 0x32, 0x30, 0x30, 0x31, 0x30, 0x31, 0x30, 0x30, 0x30, 0x30,
        0x30, 0x30, 0x5a, 0x18, 0x0f, 0x32, 0x30, 0x39, 0x39, 0x31, 0x32, 0x33, 0x31, 0x32, 0x33,
        0x35, 0x39, 0x35, 0x39, 0x5a, 0x30, 0x14, 0x31, 0x12, 0x30, 0x10, 0x06, 0x03, 0x55, 0x04,
        0x03, 0x0c, 0x09, 0x6c, 0x6f, 0x63, 0x61, 0x6c, 0x68, 0x6f, 0x73, 0x74, 0x30, 0x59, 0x30,
        0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01, 0x06, 0x08, 0x2a, 0x86, 0x48,
        0xce, 0x3d, 0x03, 0x01, 0x07, 0x03, 0x42, 0x00, 0x04, 0xb2, 0x5d, 0xf9, 0x2d, 0x96, 0x26,
        0x1d, 0xeb, 0xf8, 0x2b, 0x70, 0xce, 0x03, 0xea, 0x88, 0x05, 0x8b, 0x80, 0x46, 0x7c, 0x0d,
        0x10, 0x09, 0x19, 0x76, 0xb7, 0x42, 0xd0, 0xe5, 0x03, 0x08, 0x3f, 0x67, 0x1f, 0x64, 0x17,
        0x6e, 0xb8, 0x4e, 0xe3, 0xd8, 0x00, 0xa2, 0x87, 0x31, 0x49, 0x20, 0xcc, 0x83, 0x1d, 0x74,
        0xa3, 0x5a, 0x98, 0x00, 0x25, 0x87, 0xab, 0xc5, 0xe4, 0x62, 0xa2, 0x12, 0xf1, 0xa3, 0x63,
        0x30, 0x61, 0x30, 0x0c, 0x06, 0x03, 0x55, 0x1d, 0x13, 0x01, 0x01, 0xff, 0x04, 0x02, 0x30,
        0x00, 0x30, 0x0e, 0x06, 0x03, 0x55, 0x1d, 0x0f, 0x01, 0x01, 0xff, 0x04, 0x04, 0x03, 0x02,
        0x07, 0x80, 0x30, 0x13, 0x06, 0x03, 0x55, 0x1d, 0x25, 0x04, 0x0c, 0x30, 0x0a, 0x06, 0x08,
        0x2b, 0x06, 0x01, 0x05, 0x05, 0x07, 0x03, 0x01, 0x30, 0x2c, 0x06, 0x03, 0x55, 0x1d, 0x11,
        0x04, 0x25, 0x30, 0x23, 0x82, 0x09, 0x6c, 0x6f, 0x63, 0x61, 0x6c, 0x68, 0x6f, 0x73, 0x74,
        0x87, 0x04, 0x7f, 0x00, 0x00, 0x01, 0x87, 0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x30, 0x0a, 0x06, 0x08, 0x2a, 0x86,
        0x48, 0xce, 0x3d, 0x04, 0x03, 0x02, 0x03, 0x48, 0x00, 0x30, 0x45, 0x02, 0x20, 0x53, 0x22,
        0x3f, 0xf0, 0x14, 0xfc, 0x51, 0x5a, 0xbe, 0x96, 0x9d, 0x96, 0x03, 0x5f, 0x35, 0xbb, 0xc9,
        0x81, 0xa4, 0x07, 0xa5, 0x25, 0xa9, 0x60, 0x3d, 0xa8, 0x74, 0xf9, 0x80, 0x2b, 0x47, 0xf7,
        0x02, 0x21, 0x00, 0x95, 0xe6, 0x2a, 0xe5, 0xea, 0xbb, 0x3e, 0x6e, 0x2e, 0x5c, 0x13, 0x9f,
        0xee, 0x12, 0x15, 0xe1, 0x19, 0xef, 0x9f, 0x82, 0x05, 0xfe, 0x5a, 0xb5, 0x11, 0x9c, 0xc2,
        0x5f, 0x8d, 0x51, 0x4e, 0xa2,
    ];

    const TEST_SERVER_KEY_DER: &[u8] = &[
        0x30, 0x81, 0x87, 0x02, 0x01, 0x00, 0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d,
        0x02, 0x01, 0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07, 0x04, 0x6d, 0x30,
        0x6b, 0x02, 0x01, 0x01, 0x04, 0x20, 0xca, 0xa7, 0x8a, 0xf6, 0xe1, 0xc1, 0x25, 0x5b, 0xad,
        0x18, 0x9b, 0x5b, 0xa1, 0x12, 0xa3, 0x26, 0xea, 0xc2, 0x17, 0xd0, 0x74, 0x5c, 0x61, 0x52,
        0xa0, 0x5e, 0xc8, 0x27, 0xd9, 0x6c, 0xca, 0x15, 0xa1, 0x44, 0x03, 0x42, 0x00, 0x04, 0xb2,
        0x5d, 0xf9, 0x2d, 0x96, 0x26, 0x1d, 0xeb, 0xf8, 0x2b, 0x70, 0xce, 0x03, 0xea, 0x88, 0x05,
        0x8b, 0x80, 0x46, 0x7c, 0x0d, 0x10, 0x09, 0x19, 0x76, 0xb7, 0x42, 0xd0, 0xe5, 0x03, 0x08,
        0x3f, 0x67, 0x1f, 0x64, 0x17, 0x6e, 0xb8, 0x4e, 0xe3, 0xd8, 0x00, 0xa2, 0x87, 0x31, 0x49,
        0x20, 0xcc, 0x83, 0x1d, 0x74, 0xa3, 0x5a, 0x98, 0x00, 0x25, 0x87, 0xab, 0xc5, 0xe4, 0x62,
        0xa2, 0x12, 0xf1,
    ];

    fn test_acceptor() -> TlsAcceptor {
        let cert = CertificateDer::from(TEST_SERVER_CERT_DER.to_vec());
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(TEST_SERVER_KEY_DER.to_vec()));
        let cfg =
            ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .expect("ring protocol versions")
                .with_no_client_auth()
                .with_single_cert(vec![cert], key)
                .expect("server cert");
        TlsAcceptor::from(Arc::new(cfg))
    }

    fn test_roots() -> RootCertStore {
        let mut roots = RootCertStore::empty();
        roots
            .add(CertificateDer::from(TEST_CA_CERT_DER.to_vec()))
            .expect("add test root");
        roots
    }

    #[test]
    fn server_name_parses_dns_ipv4_and_ipv6_addresses() {
        assert_eq!(
            server_name_for("broker.example.com:9092").expect("dns"),
            ServerName::try_from("broker.example.com".to_owned()).unwrap()
        );
        assert_eq!(
            server_name_for("127.0.0.1:9092").expect("ipv4"),
            ServerName::from(IpAddr::V4(Ipv4Addr::LOCALHOST))
        );
        assert_eq!(
            server_name_for("[::1]:9092").expect("bracketed ipv6"),
            ServerName::from(IpAddr::V6(Ipv6Addr::LOCALHOST))
        );
        assert_eq!(
            server_name_for("[2001:db8::1]:9093").expect("bracketed global ipv6"),
            ServerName::from(IpAddr::V6("2001:db8::1".parse().unwrap()))
        );
        assert_eq!(
            server_name_for("[::1]").expect("bracketed ipv6 without port"),
            ServerName::from(IpAddr::V6(Ipv6Addr::LOCALHOST))
        );
        assert_eq!(
            server_name_for("::1").expect("bare ipv6"),
            ServerName::from(IpAddr::V6(Ipv6Addr::LOCALHOST))
        );

        for bad in [
            "[::1",
            "[::1]garbage",
            "[::1]:badport",
            "[::1]:",
            "[::1]:99999",
            "[]:9092",
            "[not-an-ip]:9092",
            "broker.example.com:badport",
            "broker.example.com:",
            "broker.example.com:70000",
            ":9092",
            "",
        ] {
            let err = server_name_for(bad).expect_err(bad);
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "for {bad:?}");
        }
    }

    #[glommio::test]
    async fn transport_reports_encrypted_and_allows_sasl_plain_past_tls_gate() {
        let tls = GlommioTls::new();
        assert!(tls.is_encrypted());

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let closed_addr = listener.local_addr().expect("local_addr");
        drop(listener);

        let err = TlsCluster::connect_with_credentials(
            tls,
            &[closed_addr.to_string()],
            "plain-tls-check",
            Some(crate::Credentials::plain("alice", "secret")),
        )
        .await
        .err()
        .expect("closed port must fail connect");
        assert!(
            matches!(err, crate::Error::Connect { .. }),
            "encrypted transport must pass the SASL/PLAIN gate and fail on TCP connect, got: {err}"
        );
    }

    #[test]
    fn constructors_clone_and_debug_work() {
        let tls = GlommioTls::new();
        let cloned = tls.clone();
        assert!(format!("{cloned:?}").contains("GlommioTls"));

        let default_tls = GlommioTls::default();
        assert!(format!("{default_tls:?}").contains("GlommioTls"));

        let custom = GlommioTls::with_roots(test_roots());
        assert!(format!("{custom:?}").contains("GlommioTls"));

        let cfg =
            ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .expect("versions")
                .with_root_certificates(test_roots())
                .with_no_client_auth();
        let from_cfg = GlommioTls::from_config(Arc::new(cfg));
        assert!(format!("{from_cfg:?}").contains("GlommioTls"));
    }

    #[glommio::test]
    async fn loopback_tls_handshake_round_trip_and_untrusted_rejection() {
        let listener = glommio::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let acceptor = test_acceptor();

        let server = glommio::spawn_local(async move {
            // Connection 1: trusted client echoes payload.
            let tcp = listener.accept().await.expect("accept 1");
            let mut tls = acceptor.accept(tcp).await.expect("tls accept 1");
            let mut buf = [0u8; 9];
            tls.read_exact(&mut buf).await.expect("read_exact");
            tls.write_all(&buf).await.expect("write_all");
            tls.flush().await.expect("flush");

            // Connection 2: untrusted client must fail during handshake.
            let tcp = listener.accept().await.expect("accept 2");
            let _ = acceptor.accept(tcp).await;
        });

        let trusted = GlommioTls::with_roots(test_roots());
        let mut client = trusted
            .connect(&addr.to_string())
            .await
            .expect("trusted handshake");
        GlommioTls::write_all(&mut client, b"kafka-tls")
            .await
            .expect("tls write_all");
        let mut reply = [0u8; 9];
        let mut got = 0;
        while got < reply.len() {
            let n = GlommioTls::read(&mut client, &mut reply[got..])
                .await
                .expect("tls read");
            assert!(n > 0, "unexpected TLS EOF");
            got += n;
        }
        assert_eq!(&reply, b"kafka-tls");
        drop(client);

        let public_only = GlommioTls::new();
        assert!(
            public_only.connect(&addr.to_string()).await.is_err(),
            "self-signed certificate must be rejected when not in root store"
        );

        server.await;
    }

    #[glommio::test]
    async fn ipv6_loopback_tls_handshake_strips_brackets() {
        let listener = match glommio::net::TcpListener::bind("[::1]:0") {
            Ok(l) => l,
            Err(_) => return, // IPv6 loopback disabled in host/container netns.
        };
        let addr = listener.local_addr().expect("local_addr");
        let acceptor = test_acceptor();

        let server = glommio::spawn_local(async move {
            let tcp = listener.accept().await.expect("accept");
            let mut tls = acceptor.accept(tcp).await.expect("tls accept");
            let mut buf = [0u8; 4];
            tls.read_exact(&mut buf).await.expect("read_exact");
            tls.write_all(&buf).await.expect("write_all");
            tls.flush().await.expect("flush");
        });

        let trusted = GlommioTls::with_roots(test_roots());
        let mut client = trusted
            .connect(&addr.to_string())
            .await
            .expect("IPv6 bracketed address must verify against ::1 SAN");
        GlommioTls::write_all(&mut client, b"ipv6")
            .await
            .expect("write_all");
        let mut reply = [0u8; 4];
        let mut got = 0;
        while got < reply.len() {
            let n = GlommioTls::read(&mut client, &mut reply[got..])
                .await
                .expect("read");
            assert!(n > 0, "unexpected EOF");
            got += n;
        }
        assert_eq!(&reply, b"ipv6");
        drop(client);

        server.await;
    }

    #[glommio::test]
    async fn read_into_respects_max_bytes_handles_partial_eof_and_cancellation() {
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::task::{Context, Poll, Wake, Waker};

        struct CountingWaker(AtomicUsize);
        impl Wake for CountingWaker {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        let listener = glommio::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let acceptor = test_acceptor();
        let (tx, rx) = glommio::channels::local_channel::new_bounded::<()>(1);

        let server = glommio::spawn_local(async move {
            let tcp = listener.accept().await.expect("accept");
            tcp.set_nodelay(true).expect("nodelay");
            let mut tls = acceptor.accept(tcp).await.expect("tls accept");
            tls.write_all(b"abcdefghij").await.expect("write 1");
            tls.flush().await.expect("flush 1");
            rx.recv().await.expect("signal");
            tls.write_all(b"XYZ").await.expect("write 2");
            tls.flush().await.expect("flush 2");
            tls.close().await.expect("tls close");
        });

        let trusted = GlommioTls::with_roots(test_roots());
        let mut client = trusted
            .connect(&addr.to_string())
            .await
            .expect("tls connect");
        let mut buf = bytes::BytesMut::from(&b"PRE:"[..]);
        buf.reserve(1024);

        assert_eq!(
            GlommioTls::read_into(&mut client, &mut buf, 0)
                .await
                .expect("zero read"),
            0
        );
        assert_eq!(
            GlommioTls::read_into(&mut client, &mut buf, usize::MAX)
                .await
                .expect_err("length overflow must error")
                .kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(&buf[..], b"PRE:");

        while buf.len() < 4 + 10 {
            let n = GlommioTls::read_into(&mut client, &mut buf, 4)
                .await
                .expect("capped read");
            assert!((1..=4).contains(&n), "read {n} exceeded max_bytes=4");
        }
        assert_eq!(&buf[..], b"PRE:abcdefghij");

        let len_before = buf.len();
        let waker = Waker::from(Arc::new(CountingWaker(AtomicUsize::new(0))));
        let mut cx = Context::from_waker(&waker);
        {
            let mut fut = Box::pin(GlommioTls::read_into(&mut client, &mut buf, 64));
            assert!(matches!(Pin::as_mut(&mut fut).poll(&mut cx), Poll::Pending));
        }
        assert_eq!(buf.len(), len_before);
        assert_eq!(&buf[..], b"PRE:abcdefghij");

        tx.send(()).await.expect("send signal");
        while buf.len() < len_before + 3 {
            let n = GlommioTls::read_into(&mut client, &mut buf, 64)
                .await
                .expect("post-cancel read");
            assert!(n > 0, "unexpected early EOF");
        }
        assert_eq!(&buf[..], b"PRE:abcdefghijXYZ");
        assert_eq!(
            GlommioTls::read_into(&mut client, &mut buf, 64)
                .await
                .expect("eof read"),
            0
        );
        assert_eq!(&buf[..], b"PRE:abcdefghijXYZ");

        server.await;
    }
}
