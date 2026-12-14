//! Pure-Rust Kerberos 5 `SASL/GSSAPI` adapter over [`krb5_gss`].
//!
//! Bridges [`crate::Transport`] to [`krb5_gss::KdcTransport`] and re-exports
//! [`GssapiConfig`] and [`GssapiCredentialsSource`].

use std::io;
use std::time::Duration;

pub use krb5_gss::{GssapiConfig, GssapiCredentialsSource};

use crate::{Error, Result, Transport};

struct TransportKdcAdapter<'a, T: Transport>(&'a T);

impl<T: Transport> krb5_gss::KdcTransport for TransportKdcAdapter<'_, T> {
    async fn tcp_framed_exchange(
        &self,
        addr: &str,
        payload: &[u8],
        max_response_bytes: usize,
    ) -> io::Result<Vec<u8>> {
        self.0
            .tcp_framed_exchange(addr, payload, max_response_bytes)
            .await
    }

    async fn sleep(dur: Duration) {
        T::sleep(dur).await;
    }
}

pub(crate) struct GssapiInitiator(krb5_gss::GssapiInitiator);

impl GssapiInitiator {
    pub(crate) async fn start<T: Transport>(
        transport: &T,
        config: &GssapiConfig,
        broker_addr: &str,
        timeout: Duration,
    ) -> Result<(Self, Vec<u8>)> {
        let adapter = TransportKdcAdapter(transport);
        let (inner, token) =
            krb5_gss::GssapiInitiator::start(&adapter, config, "kafka", broker_addr, timeout)
                .await
                .map_err(|e| Error::Sasl(e.to_string()))?;
        Ok((Self(inner), token))
    }

    pub(crate) fn verify_server_ap_rep(&mut self, server_token: &[u8]) -> Result<()> {
        self.0
            .verify_server_ap_rep(server_token)
            .map_err(|e| Error::Sasl(e.to_string()))
    }

    pub(crate) fn negotiate_security_layer(&self, server_wrap_token: &[u8]) -> Result<Vec<u8>> {
        self.0
            .negotiate_security_layer(server_wrap_token)
            .map_err(|e| Error::Sasl(e.to_string()))
    }
}
