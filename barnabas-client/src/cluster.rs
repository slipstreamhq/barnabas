//! Connections to brokers, and the routing that decides which one to use.
//!
//! A [`Cluster`] owns one connection per broker plus the metadata that says
//! which broker leads which partition. It is the piece that turns "send this
//! fetch" into "send it to node 3, and if node 3 says it is no longer the
//! leader, find out who is and try again".
//!
//! # Locality is the binding's choice
//!
//! The connection map is a plain `HashMap` behind `&mut self`, with no locking
//! anywhere. Under a per-core binding that is simply correct — the sockets
//! belong to the core that opened them and there is no other thread to contend
//! with. Under a work-stealing binding the handle is what carries the
//! synchronisation, not this map.
//!
//! One consequence is worth stating, because it is the interesting cost of the
//! design: **each core keeps its own connections**, so a node with C cores and
//! B brokers holds C×B connections rather than B. In exchange every partition a
//! core owns shares one connection to each broker, and their fetches batch into
//! one request — which is strictly better than a client per *partition*, the
//! shape a wrapper around a threaded C client forces.

use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

use barnabas_core::{Connection, Metadata};
use bytes::Bytes;
use kafka_protocol::messages::{
    metadata_request::MetadataRequestTopic, ApiKey, ApiVersionsRequest, ApiVersionsResponse,
    FindCoordinatorRequest, FindCoordinatorResponse, MetadataRequest, MetadataResponse,
    SaslAuthenticateRequest, SaslAuthenticateResponse, SaslHandshakeRequest, SaslHandshakeResponse,
    TopicName,
};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};

use crate::sasl::{
    base64_encode, try_oauthbearer_message, try_plain_message, Credentials, SaslMechanism,
    ScramExchange,
};
use crate::timeout::with_timeout;
use crate::{check, Error, Result, Transport};

/// How long a single request may take before its connection is considered
/// broken.
///
/// A broker that accepts a connection and then never answers is
/// indistinguishable from a slow one, so a deadline is the only way out. It is
/// deliberately generous: this is a liveness backstop, not a latency budget.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Initial read size when the 4-byte length prefix is not yet buffered.
///
/// Sized to 4 KiB so every small RPC reply (`Produce`, `Heartbeat`,
/// `OffsetCommit`, `Metadata`) arrives in one L1d-resident read without
/// zero-initializing a large scratch region on `AsyncRead` transports.
const INITIAL_READ: usize = 4 * 1024;

/// Largest single read once the length prefix is known. Bounds per-read
/// reservation while still draining multi-megabyte fetch responses in a handful
/// of syscalls.
const MAX_READ: usize = 256 * 1024;

/// KIP-511 software identity reported in `ApiVersionsRequest` v3+.
///
/// Apache Kafka validates both fields against `^[a-zA-Z0-9](?:[a-zA-Z0-9\.-]*[a-zA-Z0-9])?$`
/// and rejects non-conforming strings (such as user `client_id` values containing
/// underscores) with fatal `INVALID_REQUEST` (error code 42).
const CLIENT_SOFTWARE_NAME: &str = "barnabas";
const CLIENT_SOFTWARE_VERSION: &str = env!("CARGO_PKG_VERSION");

fn build_api_versions_request() -> ApiVersionsRequest {
    let mut req = ApiVersionsRequest::default();
    req.client_software_name = StrBytes::from_static_str(CLIENT_SOFTWARE_NAME);
    req.client_software_version = StrBytes::from_static_str(CLIENT_SOFTWARE_VERSION);
    req
}

/// One broker connection.
pub(crate) struct Broker<T: Transport> {
    stream: T::Stream,
    conn: Connection,
    /// What this broker said it speaks, per API key: `(min, max)`.
    ///
    /// **The point of the `ApiVersions` handshake, which this client used to
    /// perform and then ignore.** Every request went out at a hardcoded
    /// version, which works against Apache Kafka because those versions happen
    /// to be the ones it supports — and fails immediately against anything
    /// else. Redpanda, for one, answers a version it does not know by *closing
    /// the connection*, so the symptom is an unexplained EOF at connect rather
    /// than an error code.
    versions: BTreeMap<i16, (i16, i16)>,
    /// Earliest instant at which this connection's SASL session should be
    /// refreshed (80% of `SaslAuthenticateResponse.session_lifetime_ms`,
    /// KIP-368). `None` when no session lifetime was advertised.
    auth_refresh_at: Option<Instant>,
}

impl<T: Transport> Broker<T> {
    pub(crate) async fn connect(
        transport: &T,
        addr: &str,
        client_id: &str,
        credentials: Option<&Credentials>,
        timeout: Duration,
    ) -> Result<Self> {
        // Refuse cleartext-secret SASL mechanisms (`PLAIN`, `OAUTHBEARER`) over
        // an unencrypted transport before opening a socket.
        if let Some(creds) = credentials {
            if creds.mechanism.requires_encryption() && !transport.is_encrypted() {
                return Err(Error::Sasl(format!(
                    "SASL/{} requires an encrypted (TLS) transport",
                    creds.mechanism.as_str()
                )));
            }
        }
        let stream = with_timeout::<T, _>(timeout, transport.connect(addr))
            .await
            .ok_or_else(|| Error::Timeout {
                op: ApiKey::ApiVersions,
                addr: addr.to_owned(),
            })?
            .map_err(|source| Error::Connect {
                addr: addr.to_owned(),
                source,
            })?;
        let mut me = Self {
            stream,
            conn: Connection::new(StrBytes::from_string(client_id.to_owned())),
            versions: BTreeMap::new(),
            auth_refresh_at: None,
        };

        // `ApiVersions` first, as every client does: an unsupported version
        // then fails at connect rather than in the middle of a fetch loop.
        let req = build_api_versions_request();
        let resp: ApiVersionsResponse =
            with_timeout::<T, _>(timeout, me.call(ApiKey::ApiVersions, 3, &req))
                .await
                .ok_or_else(|| Error::Timeout {
                    op: ApiKey::ApiVersions,
                    addr: addr.to_owned(),
                })??;
        check("ApiVersions", resp.error_code)?;
        for api in &resp.api_keys {
            if api.min_version <= api.max_version {
                me.versions
                    .insert(api.api_key, (api.min_version, api.max_version));
            }
        }

        // Authentication comes after `ApiVersions` and before anything else: a
        // broker on a SASL listener rejects every other request until it has
        // happened.
        if let Some(credentials) = credentials {
            me.authenticate(transport, credentials, addr, timeout)
                .await?;
        }

        Ok(me)
    }

    /// `SaslHandshake` then one or more `SaslAuthenticate` round trips.
    ///
    /// Version 1 of `SaslAuthenticate`, which wraps the SASL bytes in a Kafka
    /// request. The older form wrote raw SASL frames onto the socket ahead of
    /// the protocol, which is unframed, undiagnosable, and not supported here.
    async fn authenticate(
        &mut self,
        transport: &T,
        credentials: &Credentials,
        addr: &str,
        timeout: Duration,
    ) -> Result<()> {
        let mut handshake = SaslHandshakeRequest::default();
        handshake.mechanism = StrBytes::from_string(credentials.mechanism.as_str().to_owned());

        let resp: SaslHandshakeResponse =
            with_timeout::<T, _>(timeout, self.call(ApiKey::SaslHandshake, 1, &handshake))
                .await
                .ok_or_else(|| Error::Timeout {
                    op: ApiKey::SaslHandshake,
                    addr: addr.to_owned(),
                })??;
        if resp.error_code != 0 {
            // The broker lists what it *would* accept, which is the single most
            // useful thing to say when authentication fails at this stage.
            let offered: Vec<String> = resp.mechanisms.iter().map(|m| m.to_string()).collect();
            return Err(Error::Sasl(format!(
                "broker rejected mechanism {}; it offers {}",
                credentials.mechanism.as_str(),
                if offered.is_empty() {
                    "nothing".to_owned()
                } else {
                    offered.join(", ")
                }
            )));
        }

        match credentials.mechanism {
            SaslMechanism::Plain => {
                let msg = try_plain_message(credentials).map_err(|e| Error::Sasl(e.to_string()))?;
                let (_, lifetime_ms) = self.sasl_exchange(msg, addr, timeout).await?;
                self.record_auth_lifetime(lifetime_ms);
            }
            SaslMechanism::ScramSha256 | SaslMechanism::ScramSha512 => {
                let nonce = Self::scram_nonce()?;
                let (mut exchange, client_first) = ScramExchange::start(credentials, &nonce);
                let (server_first, _) = self.sasl_exchange(client_first, addr, timeout).await?;
                let client_final = exchange
                    .client_final(&server_first)
                    .map_err(|e| Error::Sasl(e.to_string()))?;
                let (server_final, lifetime_ms) =
                    self.sasl_exchange(client_final, addr, timeout).await?;
                // Verifying is what proves the peer knows the password. A
                // client that skips it authenticates to anyone.
                exchange
                    .verify(&server_final)
                    .map_err(|e| Error::Sasl(e.to_string()))?;
                self.record_auth_lifetime(lifetime_ms);
            }
            SaslMechanism::OAuthBearer => {
                let token = credentials
                    .resolve_oauth_token()
                    .map_err(|e| Error::Sasl(e.to_string()))?;
                let msg = try_oauthbearer_message(&token).map_err(|e| Error::Sasl(e.to_string()))?;
                let (server_reply, lifetime_ms) = self.sasl_exchange(msg, addr, timeout).await?;
                if !server_reply.is_empty() {
                    // RFC 7628 §3.2.2: a non-empty challenge carries a JSON
                    // error object. Acknowledge with a single 0x01 byte so the
                    // broker terminates the SASL exchange cleanly, then fail.
                    let detail = String::from_utf8_lossy(&server_reply).into_owned();
                    let _ = self.sasl_exchange(vec![0x01], addr, timeout).await;
                    return Err(Error::Sasl(format!(
                        "OAUTHBEARER server rejected token: {detail}"
                    )));
                }
                self.record_auth_lifetime(lifetime_ms);
            }
            SaslMechanism::Gssapi => {
                #[cfg(feature = "gssapi")]
                {
                    let cfg = credentials.gssapi_config().ok_or_else(|| {
                        Error::Sasl(String::from(
                            "GSSAPI credentials missing GssapiConfig (construct via Credentials::gssapi)",
                        ))
                    })?;
                    let (mut initiator, init_token) =
                        crate::gssapi::GssapiInitiator::start(transport, cfg, addr, timeout)
                            .await?;
                    let (ap_rep_token, _) = self.sasl_exchange(init_token, addr, timeout).await?;
                    initiator.verify_server_ap_rep(&ap_rep_token)?;

                    // RFC 4752 §3.1: once the client's GSS context is complete, send an empty
                    // token so the server emits its wrapped 4-byte security-layer offer.
                    let (server_wrap, _) = self.sasl_exchange(Vec::new(), addr, timeout).await?;
                    let client_wrap = initiator.negotiate_security_layer(&server_wrap)?;
                    let (_, lifetime_ms) = self.sasl_exchange(client_wrap, addr, timeout).await?;
                    self.record_auth_lifetime(lifetime_ms);
                }
                #[cfg(not(feature = "gssapi"))]
                {
                    let _ = transport;
                    return Err(Error::Sasl(String::from(
                        "SASL/GSSAPI requires enabling the `gssapi` Cargo feature",
                    )));
                }
            }
        }
        Ok(())
    }

    fn record_auth_lifetime(&mut self, lifetime_ms: i64) {
        if lifetime_ms > 0 {
            let ms = u64::try_from(lifetime_ms).unwrap_or(0);
            // Refresh at 80% of broker-advertised session lifetime (KIP-368).
            let refresh_ms = (ms.saturating_mul(8) / 10).max(1);
            self.auth_refresh_at = Instant::now().checked_add(Duration::from_millis(refresh_ms));
        }
    }

    pub(crate) fn is_auth_expired(&self) -> bool {
        self.auth_refresh_at
            .is_some_and(|deadline| Instant::now() >= deadline)
    }

    async fn sasl_exchange(
        &mut self,
        bytes: Vec<u8>,
        addr: &str,
        timeout: Duration,
    ) -> Result<(Bytes, i64)> {
        let mut req = SaslAuthenticateRequest::default();
        req.auth_bytes = Bytes::from(bytes);
        let resp: SaslAuthenticateResponse =
            with_timeout::<T, _>(timeout, self.call(ApiKey::SaslAuthenticate, 1, &req))
                .await
                .ok_or_else(|| Error::Timeout {
                    op: ApiKey::SaslAuthenticate,
                    addr: addr.to_owned(),
                })??;
        if resp.error_code != 0 {
            return Err(Error::Sasl(resp.error_message.map_or_else(
                || "authentication failed".to_owned(),
                |m| m.to_string(),
            )));
        }
        Ok((resp.auth_bytes, resp.session_lifetime_ms))
    }

    /// A cryptographically random SCRAM client nonce (192 bits of OS CSPRNG
    /// entropy, base64-encoded — RFC 5802 §5.1).
    fn scram_nonce() -> Result<String> {
        let mut raw = [0u8; 24];
        getrandom::fill(&mut raw)
            .map_err(|e| Error::Sasl(format!("OS CSPRNG failed for SCRAM nonce: {e}")))?;
        Ok(base64_encode(&raw))
    }

    /// Send one request and read its response.
    ///
    /// **Requires an idle connection, and says so rather than guessing.** Kafka
    /// answers in order, so calling this while something else is in flight
    /// reads that something else's response. Three separate bugs in this client
    /// were exactly that — a prefetched `Fetch` decoded as a `Metadata`, a
    /// `ListOffsets`, and finally an `OffsetCommit`, the last of which only
    /// surfaced because it failed to parse. A response that *did* parse would
    /// have been silent.
    ///
    /// Callers that pipeline on purpose use [`Self::send`] and [`Self::recv`]
    /// and own the ordering themselves.
    pub(crate) async fn call<Req, Resp>(
        &mut self,
        api_key: ApiKey,
        version: i16,
        req: &Req,
    ) -> Result<Resp>
    where
        Req: Encodable,
        Resp: Decodable,
    {
        let version = self.negotiated(api_key, version);
        self.call_versioned(api_key, version, req).await
    }

    pub(crate) async fn call_versioned<Req, Resp>(
        &mut self,
        api_key: ApiKey,
        version: i16,
        req: &Req,
    ) -> Result<Resp>
    where
        Req: Encodable,
        Resp: Decodable,
    {
        if self.conn.in_flight() != 0 {
            return Err(Error::ConnectionBusy {
                op: api_key,
                addr: String::new(),
                in_flight: self.conn.in_flight(),
            });
        }
        self.send_versioned(api_key, version, req).await?;
        self.recv().await
    }

    /// The version to actually send, given what this broker supports.
    ///
    /// Callers name the version they *prefer* — the newest this client knows
    /// how to read. If the broker caps lower, the request goes out at its
    /// maximum; if the broker requires newer, at its minimum. An API the broker
    /// did not mention is sent as asked, which keeps behaviour unchanged
    /// against a broker whose `ApiVersions` says nothing useful.
    fn negotiated(&self, api_key: ApiKey, preferred: i16) -> i16 {
        match self.versions.get(&(api_key as i16)) {
            Some((min, max)) if min <= max => preferred.clamp(*min, *max),
            _ => preferred,
        }
    }

    /// True if `ApiVersions` advertised `api_key`, or if the broker returned an
    /// empty version table (as in minimal wire simulators).
    pub(crate) fn supports(&self, api_key: ApiKey) -> bool {
        self.versions.is_empty() || self.versions.contains_key(&(api_key as i16))
    }

    /// Write a request and **do not wait for it**.
    ///
    /// The half of `call` that makes a request outstanding. Kafka answers a
    /// connection's requests in the order they arrived and the core matches
    /// them by position ([`Connection::in_flight`]), so several may be in
    /// flight at once — which is what lets the consumer keep a fetch permanently
    /// outstanding instead of issuing one only when its caller asks.
    pub(crate) async fn send<Req: Encodable>(
        &mut self,
        api_key: ApiKey,
        version: i16,
        req: &Req,
    ) -> Result<()> {
        let version = self.negotiated(api_key, version);
        self.send_versioned(api_key, version, req).await
    }

    pub(crate) async fn send_versioned<Req: Encodable>(
        &mut self,
        api_key: ApiKey,
        version: i16,
        req: &Req,
    ) -> Result<()> {
        let wire = self.conn.request(api_key, version, req)?;
        T::write_all(&mut self.stream, &wire).await?;
        Ok(())
    }

    /// Read the answer to the **oldest** outstanding request.
    ///
    /// **The read is sized to the frame, not to a fixed chunk.** This used to
    /// read into a 16 KiB stack buffer, which for a 10 MiB fetch response meant
    /// more than six hundred reads and six hundred copies into the decoder's
    /// buffer. Produce responses are a few hundred bytes and never noticed;
    /// fetch responses are megabytes, which is why the cost showed up on the
    /// consume side of the benchmark and nowhere else.
    ///
    /// The length prefix says how much is coming, so after the first small read
    /// the rest arrives in a handful of large ones.
    pub(crate) async fn recv<Resp: Decodable>(&mut self) -> Result<Resp> {
        loop {
            if let Some(resp) = self.conn.next_response()? {
                return Ok(Connection::decode(&resp)?);
            }

            // Use 4 KiB while the length prefix is unknown (fits small RPCs in
            // L1d and avoids over-zeroing on AsyncRead transports), then exact
            // remaining bytes capped at `MAX_READ` once the length is known.
            let want = if self.conn.rx_buf_mut().len() < 4 {
                INITIAL_READ
            } else {
                self.conn.needed().clamp(1, MAX_READ)
            };

            let n = T::read_into(&mut self.stream, self.conn.rx_buf_mut(), want).await?;
            if n == 0 {
                return Err(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "broker closed the connection",
                )));
            }
        }
    }

    /// How many requests are awaiting an answer.
    pub(crate) fn in_flight(&self) -> usize {
        self.conn.in_flight()
    }
}

/// Connections plus the cluster map.
pub struct Cluster<T: Transport> {
    transport: T,
    client_id: String,
    bootstrap: Vec<String>,
    /// Whether a metadata request may create the topic.
    ///
    /// **True by default, which is what librdkafka and the Java client do.** A
    /// producer's first write to a new topic otherwise fails with error 3
    /// rather than creating it — and a caller that expected the usual
    /// behaviour has no way to tell that from a genuinely missing topic.
    allow_auto_topic_creation: bool,
    /// Keyed by `host:port` rather than node id: a broker that restarts with a
    /// new id at the same address should reuse the socket, and a bootstrap
    /// address has no node id until the first `Metadata` reply.
    conns: HashMap<String, Broker<T>>,
    /// Connections used **only** for group-coordinator traffic.
    ///
    /// A consumer keeps a fetch permanently in flight, and its group
    /// coordinator is usually one of the brokers it fetches from. Sharing the
    /// connection would put a `Heartbeat` behind a `Fetch` — which Kafka
    /// answers in order, so the heartbeat reads the fetch's response. Draining
    /// the fetch first would work and would cost the prefetch on every poll;
    /// a second connection costs one socket per coordinator and nothing else.
    coordinator_conns: HashMap<String, Broker<T>>,
    metadata: Metadata,
    /// When each topic's metadata was last read from a broker.
    ///
    /// Metadata is otherwise only refreshed when something is *missing* — an
    /// unknown leader, an unknown count. That never notices metadata that is
    /// merely **stale**, which is exactly what a topic that grew partitions
    /// looks like: every leader still known, every answer still wrong.
    refreshed_at: HashMap<String, Instant>,
    /// How long a topic's metadata may go unrefreshed.
    ///
    /// Five minutes, which is `metadata.max.age.ms`'s default in the Java
    /// client and librdkafka's `topic.metadata.refresh.interval.ms` in spirit.
    /// It bounds how long a partition expansion goes unnoticed.
    metadata_max_age: Duration,
    request_timeout: Duration,
    credentials: Option<Credentials>,
    client_instance_id: Option<uuid::Uuid>,
}

impl<T: Transport> Cluster<T> {
    /// Connect to the first reachable bootstrap address and load metadata.
    ///
    /// # Errors
    /// If no bootstrap address answers.
    pub async fn connect(transport: T, bootstrap: &[String], client_id: &str) -> Result<Self> {
        Self::connect_with_credentials(transport, bootstrap, client_id, None).await
    }

    /// Connect to the first reachable bootstrap address, authenticating the
    /// bootstrap connection (and every subsequent broker connection) with
    /// `credentials`.
    ///
    /// # Errors
    /// If no bootstrap address answers, or SASL authentication fails (including
    /// attempting `SASL/PLAIN` over an unencrypted transport).
    pub async fn connect_with_credentials(
        transport: T,
        bootstrap: &[String],
        client_id: &str,
        credentials: Option<Credentials>,
    ) -> Result<Self> {
        let mut me = Self {
            transport,
            client_id: client_id.to_owned(),
            bootstrap: bootstrap.to_vec(),
            conns: HashMap::new(),
            coordinator_conns: HashMap::new(),
            metadata: Metadata::new(),
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            credentials,
            client_instance_id: None,
            allow_auto_topic_creation: true,
            refreshed_at: HashMap::new(),
            metadata_max_age: Duration::from_secs(300),
        };
        // Touch one bootstrap address so a bad configuration or bad credentials
        // fail here rather than at the first request.
        me.any_broker().await?;
        Ok(me)
    }

    /// Authenticate every connection with `credentials`.
    ///
    /// Must be set before the first request; connections already open are not
    /// re-authenticated, because Kafka has no way to do so.
    pub fn set_credentials(&mut self, credentials: Credentials) {
        self.credentials = Some(credentials);
    }

    /// How long a request may take before its connection is dropped as broken.
    pub fn set_request_timeout(&mut self, timeout: Duration) {
        self.request_timeout = timeout;
    }

    /// Send a request to a specific broker, reconnecting once if the
    /// connection turns out to be dead.
    ///
    /// **This is what makes a broker restart survivable.** A pooled connection
    /// can be closed at any time — a rolling upgrade, an idle reaper, a network
    /// blip — and the client only finds out when it writes to it. Without this,
    /// the dead socket stays in the pool and every subsequent request fails
    /// forever, which is a client that dies the first time its cluster is
    /// maintained.
    ///
    /// **A timed-out request also drops the connection**, and that is not
    /// caution: the response may still arrive later, and reading it as the
    /// answer to the *next* request would desynchronise the stream. Kafka
    /// answers in order, so a request abandoned mid-flight poisons everything
    /// behind it.
    ///
    /// Retried exactly once: a second failure is the peer, not the socket.
    pub(crate) async fn call_at<Req, Resp>(
        &mut self,
        addr: &str,
        api_key: ApiKey,
        version: i16,
        req: &Req,
    ) -> Result<Resp>
    where
        Req: Encodable,
        Resp: Decodable,
    {
        let timeout = self.request_timeout;
        self.call_at_with_timeout(addr, api_key, version, req, timeout)
            .await
    }

    /// As [`Self::call_at`], with a deadline of its own.
    ///
    /// **Some requests are long-polls and the general deadline is wrong for
    /// them.** `JoinGroup` is held by the coordinator until every member of the
    /// group has joined — up to `rebalance_timeout_ms`, which is minutes — so a
    /// 30-second request timeout cancels a request that is behaving correctly,
    /// and takes the connection with it.
    pub(crate) async fn call_at_with_timeout<Req, Resp>(
        &mut self,
        addr: &str,
        api_key: ApiKey,
        version: i16,
        req: &Req,
        timeout: Duration,
    ) -> Result<Resp>
    where
        Req: Encodable,
        Resp: Decodable,
    {
        for attempt in 0..2 {
            if let Some(existing) = self.conns.get(addr) {
                if existing.in_flight() != 0 {
                    return Err(Error::ConnectionBusy {
                        op: api_key,
                        addr: addr.to_owned(),
                        in_flight: existing.in_flight(),
                    });
                }
            }
            // Checkout BEFORE awaiting so future drop/cancellation, codec
            // errors, or timeouts leave the poisoned socket evicted.
            let (key, mut broker) = self.take_broker_entry(addr).await?;
            let outcome = with_timeout::<T, _>(timeout, broker.call(api_key, version, req)).await;

            match outcome {
                Some(Ok(resp)) => {
                    self.conns.insert(key, broker);
                    return Ok(resp);
                }
                Some(Err(Error::Io(e))) => {
                    if attempt == 1 {
                        return Err(Error::Io(e));
                    }
                }
                Some(Err(e)) => return Err(e),
                None => {
                    return Err(Error::Timeout {
                        op: api_key,
                        addr: key,
                    });
                }
            }
        }
        unreachable!("the loop returns on its last attempt")
    }

    /// Like [`Self::call_at_with_timeout`], building the request for the
    /// broker's exact negotiated protocol version (required for RPCs whose
    /// wire fields change across versions, such as `DeleteTopics` v5 vs v6).
    pub(crate) async fn call_at_negotiated_with_timeout<Req, Resp, F>(
        &mut self,
        addr: &str,
        api_key: ApiKey,
        preferred: i16,
        build_req: F,
        timeout: Duration,
    ) -> Result<(i16, Resp)>
    where
        Req: Encodable,
        Resp: Decodable,
        F: Fn(i16) -> Req,
    {
        for attempt in 0..2 {
            if let Some(existing) = self.conns.get(addr) {
                if existing.in_flight() != 0 {
                    return Err(Error::ConnectionBusy {
                        op: api_key,
                        addr: addr.to_owned(),
                        in_flight: existing.in_flight(),
                    });
                }
            }
            let (key, mut broker) = self.take_broker_entry(addr).await?;
            let version = broker.negotiated(api_key, preferred);
            let req = build_req(version);
            let outcome =
                with_timeout::<T, _>(timeout, broker.call_versioned(api_key, version, &req)).await;

            match outcome {
                Some(Ok(resp)) => {
                    self.conns.insert(key, broker);
                    return Ok((version, resp));
                }
                Some(Err(Error::Io(e))) => {
                    if attempt == 1 {
                        return Err(Error::Io(e));
                    }
                }
                Some(Err(e)) => return Err(e),
                None => {
                    return Err(Error::Timeout {
                        op: api_key,
                        addr: key,
                    });
                }
            }
        }
        unreachable!("the loop returns on its last attempt")
    }

    pub(crate) async fn call_at_negotiated<Req, Resp, F>(
        &mut self,
        addr: &str,
        api_key: ApiKey,
        preferred: i16,
        build_req: F,
    ) -> Result<(i16, Resp)>
    where
        Req: Encodable,
        Resp: Decodable,
        F: Fn(i16) -> Req,
    {
        let timeout = self.request_timeout;
        self.call_at_negotiated_with_timeout(addr, api_key, preferred, build_req, timeout)
            .await
    }

    /// Evict a connection from the pool (for example after a malformed response).
    pub(crate) fn evict_connection(&mut self, addr: &str) {
        self.conns.remove(addr);
    }

    /// Evict every pooled connection that still has requests in flight (used to
    /// recover cleanly if a pipelined multi-broker window was dropped/cancelled
    /// before its responses were collected).
    pub(crate) fn evict_busy_connections(&mut self) {
        self.conns.retain(|_, broker| broker.in_flight() == 0);
    }

    /// Write a request to `addr` and leave it outstanding.
    ///
    /// Reconnects once if an **idle** pooled connection turns out to be dead.
    /// When requests are already in flight on `addr`, never reconnects silently
    /// — doing so would hide the loss of prior pipelined rounds on that socket.
    pub(crate) async fn send_at<Req: Encodable>(
        &mut self,
        api_key: ApiKey,
        version: i16,
        addr: &str,
        req: &Req,
    ) -> Result<()> {
        let timeout = self.request_timeout;
        for attempt in 0..2 {
            let (key, mut broker) = self.take_broker_entry(addr).await?;
            let was_idle = broker.in_flight() == 0;
            match with_timeout::<T, _>(timeout, broker.send(api_key, version, req)).await {
                Some(Ok(())) => {
                    self.conns.insert(key, broker);
                    return Ok(());
                }
                Some(Err(Error::Io(e))) => {
                    if !was_idle || attempt == 1 {
                        return Err(Error::Io(e));
                    }
                }
                Some(Err(e)) => return Err(e),
                None => {
                    return Err(Error::Timeout {
                        op: api_key,
                        addr: key,
                    });
                }
            }
        }
        unreachable!("the loop returns on its last attempt")
    }

    /// Collect one outstanding answer from each of `addrs`, **all at once**.
    ///
    /// Connections are taken out of the pool for the duration for the same
    /// reason [`Self::call_many`] does it. A broker whose read failed or timed
    /// out is dropped rather than returned: its stream position is no longer
    /// known, and reading a late response as the answer to the next request
    /// would desynchronise it.
    ///
    /// No reconnect-once here, deliberately — the request this would retry was
    /// already sent and its answer lost, so re-sending is the caller's decision.
    /// Both callers re-issue on the next round, which for a fetch is free.
    pub(crate) async fn recv_many<Resp: Decodable>(
        &mut self,
        op: ApiKey,
        addrs: &[String],
    ) -> Vec<Result<Resp>> {
        if addrs.is_empty() {
            return Vec::new();
        }
        let timeout = self.request_timeout;

        // 1-broker fast path: skip `taken`/`reads`/`outcomes` allocations and
        // `join_all` dispatch while preserving identical cancel-safe checkout.
        if addrs.len() == 1 {
            let Some((key, mut broker)) = self.conns.remove_entry(addrs[0].as_str()) else {
                return vec![Err(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::NotConnected,
                    "connection dropped before its response was read",
                )))];
            };
            let outcome = with_timeout::<T, _>(timeout, broker.recv()).await;
            let res = match outcome {
                Some(Ok(resp)) => {
                    self.conns.insert(key, broker);
                    Ok(resp)
                }
                Some(Err(e)) => Err(e),
                None => Err(Error::Timeout { op, addr: key }),
            };
            return vec![res];
        }

        let mut taken = Vec::with_capacity(addrs.len());
        let mut outcomes: Vec<Option<Result<Resp>>> = (0..addrs.len()).map(|_| None).collect();

        for (index, addr) in addrs.iter().enumerate() {
            match self.conns.remove_entry(addr.as_str()) {
                Some((key, broker)) => taken.push((index, key, broker)),
                // Dropped between send and receive — nothing outstanding to
                // read, so say so rather than block forever.
                None => {
                    outcomes[index] = Some(Err(Error::Io(std::io::Error::new(
                        std::io::ErrorKind::NotConnected,
                        "connection dropped before its response was read",
                    ))))
                }
            }
        }

        let reads: Vec<_> = taken
            .into_iter()
            .map(|(index, addr, mut broker)| async move {
                let outcome = with_timeout::<T, _>(timeout, broker.recv()).await;
                (index, addr, broker, outcome)
            })
            .collect();

        for (index, addr, broker, outcome) in crate::join::join_all(reads).await {
            outcomes[index] = Some(match outcome {
                Some(Ok(resp)) => {
                    self.conns.insert(addr, broker);
                    Ok(resp)
                }
                // Any I/O, codec, correlation, or timeout failure leaves the
                // socket evicted rather than re-inserting a desynchronized stream.
                Some(Err(e)) => Err(e),
                None => Err(Error::Timeout { op, addr }),
            });
        }

        outcomes
            .into_iter()
            .map(|o| o.expect("every address produced an outcome"))
            .collect()
    }

    /// Read and throw away one outstanding answer per address.
    ///
    /// Used when a request in flight has been made irrelevant — the consumer's
    /// assignment changed under it. The bytes must still be consumed or the
    /// connection is left pointing at a response nobody expects; a connection
    /// that cannot be drained is dropped instead.
    pub(crate) async fn discard_many<Resp: Decodable>(&mut self, op: ApiKey, addrs: &[String]) {
        let _ = self.recv_many::<Resp>(op, addrs).await;
    }

    /// Test-only doors onto the pipelining primitives, so the invariant above
    /// can be checked without a broker.
    #[doc(hidden)]
    pub async fn send_at_for_test<Req: Encodable>(
        &mut self,
        api_key: ApiKey,
        version: i16,
        addr: &str,
        req: &Req,
    ) -> Result<()> {
        self.send_at(api_key, version, addr, req).await
    }

    #[doc(hidden)]
    pub async fn call_at_for_test<Req: Encodable, Resp: Decodable>(
        &mut self,
        addr: &str,
        api_key: ApiKey,
        version: i16,
        req: &Req,
    ) -> Result<Resp> {
        self.call_at(addr, api_key, version, req).await
    }

    /// As [`Self::call_at`], on the connection reserved for coordinator
    /// traffic. See [`Self::coordinator_conns`].
    pub(crate) async fn call_coordinator<Req, Resp>(
        &mut self,
        addr: &str,
        api_key: ApiKey,
        version: i16,
        req: &Req,
        timeout: Duration,
    ) -> Result<Resp>
    where
        Req: Encodable,
        Resp: Decodable,
    {
        for attempt in 0..2 {
            if let Some(existing) = self.coordinator_conns.get(addr) {
                if existing.in_flight() != 0 {
                    return Err(Error::ConnectionBusy {
                        op: api_key,
                        addr: addr.to_owned(),
                        in_flight: existing.in_flight(),
                    });
                }
            }
            let (key, mut broker) = self.take_coordinator_broker_entry(addr).await?;
            match with_timeout::<T, _>(timeout, broker.call(api_key, version, req)).await {
                Some(Ok(resp)) => {
                    self.coordinator_conns.insert(key, broker);
                    return Ok(resp);
                }
                Some(Err(Error::Io(e))) => {
                    if attempt == 1 {
                        return Err(Error::Io(e));
                    }
                }
                Some(Err(e)) => return Err(e),
                None => {
                    return Err(Error::Timeout {
                        op: api_key,
                        addr: key,
                    });
                }
            }
        }
        unreachable!("the loop returns on its last attempt")
    }

    /// As [`Self::call_coordinator`], building the request for the broker's
    /// negotiated version.
    pub(crate) async fn call_coordinator_negotiated<Req, Resp, F>(
        &mut self,
        addr: &str,
        api_key: ApiKey,
        preferred: i16,
        build_req: F,
        timeout: Duration,
    ) -> Result<(i16, Resp)>
    where
        Req: Encodable,
        Resp: Decodable,
        F: Fn(i16) -> Req,
    {
        for attempt in 0..2 {
            if let Some(existing) = self.coordinator_conns.get(addr) {
                if existing.in_flight() != 0 {
                    return Err(Error::ConnectionBusy {
                        op: api_key,
                        addr: addr.to_owned(),
                        in_flight: existing.in_flight(),
                    });
                }
            }
            let (key, mut broker) = self.take_coordinator_broker_entry(addr).await?;
            let version = broker.negotiated(api_key, preferred);
            let req = build_req(version);
            match with_timeout::<T, _>(timeout, broker.call_versioned(api_key, version, &req)).await
            {
                Some(Ok(resp)) => {
                    self.coordinator_conns.insert(key, broker);
                    return Ok((version, resp));
                }
                Some(Err(Error::Io(e))) => {
                    if attempt == 1 {
                        return Err(Error::Io(e));
                    }
                }
                Some(Err(e)) => return Err(e),
                None => {
                    return Err(Error::Timeout {
                        op: api_key,
                        addr: key,
                    });
                }
            }
        }
        unreachable!("the loop returns on its last attempt")
    }

    /// Ordered, deduplicated broker addresses to try for requests any broker
    /// can serve: idle pooled connections first, then known metadata brokers,
    /// then bootstrap addresses. Busy pooled connections are skipped so we
    /// never collide with an in-flight prefetch.
    fn any_candidates(&self, coordinator_pool: bool) -> Vec<String> {
        let pool = if coordinator_pool {
            &self.coordinator_conns
        } else {
            &self.conns
        };
        let mut out: Vec<String> = Vec::new();
        let mut push_unique = |addr: String| {
            if pool.get(&addr).is_some_and(|b| b.in_flight() != 0) {
                return;
            }
            if !out.contains(&addr) {
                out.push(addr);
            }
        };
        for (addr, broker) in pool {
            if broker.in_flight() == 0 {
                push_unique(addr.clone());
            }
        }
        for broker in self.metadata.brokers() {
            push_unique(broker.addr());
        }
        for addr in &self.bootstrap {
            push_unique(addr.clone());
        }
        out
    }

    /// Send a version-negotiated request to any broker on the dedicated
    /// coordinator connection pool, failing over across surviving brokers on
    /// transport failures and never colliding with prefetched `Fetch` traffic
    /// on `self.conns`.
    pub(crate) async fn call_any_coordinator_negotiated<Req, Resp, F>(
        &mut self,
        api_key: ApiKey,
        preferred: i16,
        build_req: F,
    ) -> Result<(i16, Resp)>
    where
        Req: Encodable,
        Resp: Decodable,
        F: Fn(i16) -> Req,
    {
        let timeout = self.request_timeout;
        let candidates = self.any_candidates(true);
        let mut last_err = None;
        for addr in candidates {
            match self
                .call_coordinator_negotiated(&addr, api_key, preferred, &build_req, timeout)
                .await
            {
                Ok(pair) => return Ok(pair),
                Err(e) if e.is_broker_unreachable() => last_err = Some(e),
                Err(e) => return Err(e),
            }
        }
        if let Some(err) = last_err {
            return Err(err);
        }
        let addr = self.any_coordinator_addr().await?;
        self.call_coordinator_negotiated(&addr, api_key, preferred, build_req, timeout)
            .await
    }

    /// As [`Self::call_at`], for requests any broker can serve, failing over
    /// across surviving brokers when the chosen broker is unreachable.
    pub(crate) async fn call_any<Req, Resp>(
        &mut self,
        api_key: ApiKey,
        version: i16,
        req: &Req,
    ) -> Result<Resp>
    where
        Req: Encodable,
        Resp: Decodable,
    {
        let candidates = self.any_candidates(false);
        let mut last_err = None;
        for addr in candidates {
            match self.call_at(&addr, api_key, version, req).await {
                Ok(resp) => return Ok(resp),
                Err(e) if e.is_broker_unreachable() => last_err = Some(e),
                Err(e) => return Err(e),
            }
        }
        if let Some(err) = last_err {
            return Err(err);
        }
        let addr = self.any_broker_addr().await?;
        self.call_at(&addr, api_key, version, req).await
    }

    /// As [`Self::call_any`], building the request for the broker's exact
    /// negotiated version, failing over across surviving brokers on transport
    /// failures.
    pub(crate) async fn call_any_negotiated<Req, Resp, F>(
        &mut self,
        api_key: ApiKey,
        preferred: i16,
        build_req: F,
    ) -> Result<(i16, Resp)>
    where
        Req: Encodable,
        Resp: Decodable,
        F: Fn(i16) -> Req,
    {
        let candidates = self.any_candidates(false);
        let mut last_err = None;
        for addr in candidates {
            match self
                .call_at_negotiated(&addr, api_key, preferred, &build_req)
                .await
            {
                Ok(pair) => return Ok(pair),
                Err(e) if e.is_broker_unreachable() => last_err = Some(e),
                Err(e) => return Err(e),
            }
        }
        if let Some(err) = last_err {
            return Err(err);
        }
        let addr = self.any_broker_addr().await?;
        self.call_at_negotiated(&addr, api_key, preferred, build_req)
            .await
    }

    /// The address of some live-looking broker, preferring an idle connection
    /// so we do not collide with an in-flight prefetch.
    async fn any_broker_addr(&mut self) -> Result<String> {
        if let Some(addr) = self
            .conns
            .iter()
            .find(|(_, b)| b.in_flight() == 0)
            .map(|(a, _)| a.clone())
        {
            return Ok(addr);
        }
        let mut last_err = None;
        for addr in self.any_candidates(false) {
            if self.conns.contains_key(&addr) {
                continue;
            }
            match Broker::<T>::connect(
                &self.transport,
                &addr,
                &self.client_id,
                self.credentials.as_ref(),
                self.request_timeout,
            )
            .await
            {
                Ok(broker) => {
                    self.conns.insert(addr.clone(), broker);
                    return Ok(addr);
                }
                Err(e) => last_err = Some(e),
            }
        }
        if let Some(addr) = self.conns.keys().next().cloned() {
            return Ok(addr);
        }
        Err(last_err.unwrap_or(Error::Missing("bootstrap address")))
    }

    async fn any_coordinator_addr(&mut self) -> Result<String> {
        if let Some(addr) = self
            .coordinator_conns
            .iter()
            .find(|(_, b)| b.in_flight() == 0)
            .map(|(a, _)| a.clone())
        {
            return Ok(addr);
        }
        let mut last_err = None;
        for addr in self.any_candidates(true) {
            if self.coordinator_conns.contains_key(&addr) {
                continue;
            }
            match Broker::<T>::connect(
                &self.transport,
                &addr,
                &self.client_id,
                self.credentials.as_ref(),
                self.request_timeout,
            )
            .await
            {
                Ok(broker) => {
                    self.coordinator_conns.insert(addr.clone(), broker);
                    return Ok(addr);
                }
                Err(e) => last_err = Some(e),
            }
        }
        if let Some(addr) = self.coordinator_conns.keys().next().cloned() {
            return Ok(addr);
        }
        Err(last_err.unwrap_or(Error::Missing("bootstrap address")))
    }

    /// Whether metadata requests may create missing topics. See the field.
    pub fn set_allow_auto_topic_creation(&mut self, allow: bool) {
        self.allow_auto_topic_creation = allow;
    }

    /// The cluster map, for callers that want to inspect leadership.
    #[must_use]
    pub fn metadata(&self) -> &Metadata {
        &self.metadata
    }

    /// Whether connected brokers advertise support for `api_key`.
    ///
    /// Returns `false` if no connection advertises `api_key` (or if all
    /// connected brokers returned non-empty `ApiVersions` omitting it).
    #[must_use]
    pub(crate) fn supports_api(&self, api_key: ApiKey) -> bool {
        let mut saw_any = false;
        for broker in self.conns.values().chain(self.coordinator_conns.values()) {
            saw_any = true;
            if broker.supports(api_key) {
                return true;
            }
        }
        !saw_any
    }

    /// Whether this cluster advertises KIP-848 (`ConsumerGroupHeartbeat`, API 68).
    #[must_use]
    pub fn supports_kip848(&self) -> bool {
        self.supports_api(ApiKey::ConsumerGroupHeartbeat)
    }

    /// Whether this cluster advertises KIP-714 Client Telemetry
    /// (`GetTelemetrySubscriptions` API 71 and `PushTelemetry` API 72).
    #[must_use]
    pub fn supports_telemetry(&self) -> bool {
        self.supports_api(ApiKey::GetTelemetrySubscriptions)
            && self.supports_api(ApiKey::PushTelemetry)
    }

    /// Whether this cluster advertises KIP-932 Share Groups
    /// (`ShareGroupHeartbeat` 76, `ShareFetch` 78, `ShareAcknowledge` 79).
    #[must_use]
    pub fn supports_share_groups(&self) -> bool {
        self.supports_api(ApiKey::ShareGroupHeartbeat)
            && self.supports_api(ApiKey::ShareFetch)
            && self.supports_api(ApiKey::ShareAcknowledge)
    }

    /// Fetches the broker-assigned KIP-714 `client_instance_id` (UUID v4),
    /// caching it for subsequent calls.
    ///
    /// # Errors
    /// If the broker rejects `GetTelemetrySubscriptions` or is unreachable.
    pub async fn client_instance_id(&mut self) -> Result<uuid::Uuid> {
        if let Some(id) = self.client_instance_id {
            return Ok(id);
        }
        let resp = self
            .get_telemetry_subscriptions(uuid::Uuid::nil())
            .await?;
        check("GetTelemetrySubscriptions", resp.error_code)?;
        self.client_instance_id = Some(resp.client_instance_id);
        Ok(resp.client_instance_id)
    }

    /// Sends a raw KIP-714 `GetTelemetrySubscriptions` (API 71 v0) request to
    /// any available broker.
    ///
    /// # Errors
    /// If no broker answers.
    pub async fn get_telemetry_subscriptions(
        &mut self,
        client_instance_id: uuid::Uuid,
    ) -> Result<kafka_protocol::messages::GetTelemetrySubscriptionsResponse> {
        crate::telemetry::call_get_telemetry_subscriptions(self, client_instance_id).await
    }

    /// Sends a raw KIP-714 `PushTelemetry` (API 72 v0) request to any
    /// available broker.
    ///
    /// # Errors
    /// If no broker answers.
    pub async fn push_telemetry(
        &mut self,
        req: &kafka_protocol::messages::PushTelemetryRequest,
    ) -> Result<kafka_protocol::messages::PushTelemetryResponse> {
        crate::telemetry::call_push_telemetry(self, req).await
    }

    /// Check whether the coordinator connection at `addr` advertises `api_key`
    /// (connecting to `addr` first if not yet in the coordinator pool).
    pub(crate) async fn coordinator_supports_api(
        &mut self,
        addr: &str,
        api_key: ApiKey,
    ) -> Result<bool> {
        if let Some(broker) = self.coordinator_conns.get(addr) {
            return Ok(broker.supports(api_key));
        }
        let (key, broker) = self.take_coordinator_broker_entry(addr).await?;
        let ok = broker.supports(api_key);
        self.coordinator_conns.insert(key, broker);
        Ok(ok)
    }

    /// A connection to *some* broker: an existing one if there is one, else the
    /// first bootstrap address that answers.
    ///
    /// Used for requests that any broker can serve — `Metadata` above all,
    /// which is what makes bootstrapping work at all.
    pub(crate) async fn any_broker(&mut self) -> Result<&mut Broker<T>> {
        let addr = self.any_broker_addr().await?;
        Ok(self.conns.get_mut(&addr).expect("just found or inserted"))
    }

    async fn take_broker_entry(&mut self, addr: &str) -> Result<(String, Broker<T>)> {
        if let Some((key, broker)) = self.conns.remove_entry(addr) {
            if !(broker.in_flight() == 0 && broker.is_auth_expired()) {
                return Ok((key, broker));
            }
        }
        let broker = Broker::<T>::connect(
            &self.transport,
            addr,
            &self.client_id,
            self.credentials.as_ref(),
            self.request_timeout,
        )
        .await?;
        Ok((addr.to_owned(), broker))
    }

    async fn take_coordinator_broker_entry(&mut self, addr: &str) -> Result<(String, Broker<T>)> {
        if let Some((key, broker)) = self.coordinator_conns.remove_entry(addr) {
            if !(broker.in_flight() == 0 && broker.is_auth_expired()) {
                return Ok((key, broker));
            }
        }
        let broker = Broker::<T>::connect(
            &self.transport,
            addr,
            &self.client_id,
            self.credentials.as_ref(),
            self.request_timeout,
        )
        .await?;
        Ok((addr.to_owned(), broker))
    }

    /// Ask any broker for `topic`'s metadata and merge it in.
    ///
    /// # Errors
    /// If no broker answers, or the topic carries an error code.
    pub async fn refresh_metadata(&mut self, topic: &str) -> Result<()> {
        let allow_auto = self.allow_auto_topic_creation;
        let (_, resp): (i16, MetadataResponse) = self
            .call_any_negotiated(ApiKey::Metadata, 12, |version| {
                let mut req_topic = MetadataRequestTopic::default();
                req_topic.name = Some(TopicName(StrBytes::from_string(topic.to_owned())));
                let mut req = MetadataRequest::default();
                req.topics = Some(vec![req_topic]);
                req.allow_auto_topic_creation = if version >= 4 { allow_auto } else { true };
                req
            })
            .await?;
        self.apply_topic_metadata(topic, &resp)
    }

    /// Refresh `topic`'s metadata over the dedicated coordinator connection
    /// pool so group-leader assignment never collides with a prefetched fetch.
    pub(crate) async fn partition_count_via_coordinator(&mut self, topic: &str) -> Result<i32> {
        if self.metadata.partition_count(topic) == 0 || self.is_metadata_stale(topic) {
            let allow_auto = self.allow_auto_topic_creation;
            let (_, resp): (i16, MetadataResponse) = self
                .call_any_coordinator_negotiated(ApiKey::Metadata, 12, |version| {
                    let mut req_topic = MetadataRequestTopic::default();
                    req_topic.name = Some(TopicName(StrBytes::from_string(topic.to_owned())));
                    let mut req = MetadataRequest::default();
                    req.topics = Some(vec![req_topic]);
                    req.allow_auto_topic_creation = if version >= 4 { allow_auto } else { true };
                    req
                })
                .await?;
            self.apply_topic_metadata(topic, &resp)?;
        }
        let count = self.metadata.partition_count(topic);
        if count == 0 {
            return Err(Error::NoLeader {
                topic: topic.to_owned(),
                partition: -1,
            });
        }
        Ok(count)
    }

    /// Refresh topic UUID <-> name metadata over the dedicated coordinator
    /// connection pool (used by KIP-848 `ConsumerGroupHeartbeat` so topic UUID
    /// lookups never collide with prefetched fetches).
    pub(crate) async fn refresh_topic_ids_via_coordinator(
        &mut self,
        topics: &[String],
        topic_ids: &[uuid::Uuid],
    ) -> Result<()> {
        if topics.is_empty() && topic_ids.is_empty() {
            return Ok(());
        }
        let allow_auto = self.allow_auto_topic_creation;
        let (_, resp): (i16, MetadataResponse) = self
            .call_any_coordinator_negotiated(ApiKey::Metadata, 12, |version| {
                let mut req_topics = Vec::with_capacity(topics.len() + topic_ids.len());
                for name in topics {
                    let mut entry = MetadataRequestTopic::default();
                    entry.name = Some(TopicName(StrBytes::from_string(name.clone())));
                    req_topics.push(entry);
                }
                if version >= 12 {
                    for &id in topic_ids {
                        if !id.is_nil() {
                            let mut entry = MetadataRequestTopic::default();
                            entry.topic_id = id;
                            entry.name = None;
                            req_topics.push(entry);
                        }
                    }
                }
                let mut req = MetadataRequest::default();
                req.topics = Some(req_topics);
                req.allow_auto_topic_creation = if version >= 4 { allow_auto } else { true };
                req
            })
            .await?;
        self.metadata.update(&resp);
        let now = Instant::now();
        for t in &resp.topics {
            if t.error_code == 0 {
                if let Some(name) = t.name.as_ref() {
                    self.refreshed_at.insert(name.0.to_string(), now);
                }
            }
        }
        Ok(())
    }

    fn apply_topic_metadata(&mut self, topic: &str, resp: &MetadataResponse) -> Result<()> {
        for t in &resp.topics {
            let code = barnabas_core::ErrorCode(t.error_code);
            // An invalid-metadata code is "not yet", not "no": a topic being
            // auto-created reports 3 until it exists. The response is still
            // merged — its brokers are real — and the caller retries.
            if !code.is_ok() && code.disposition() != barnabas_core::Disposition::RefreshMetadata {
                check("Metadata", t.error_code)?;
            }
        }
        self.metadata.update(resp);
        self.refreshed_at.insert(topic.to_owned(), Instant::now());
        Ok(())
    }

    /// How long a topic's metadata may go unrefreshed before a lookup re-reads
    /// it. See the `refreshed_at` field.
    pub fn set_metadata_max_age(&mut self, age: Duration) {
        self.metadata_max_age = age;
    }

    /// Whether this topic's metadata is older than the maximum age. A topic
    /// never read is stale.
    #[must_use]
    pub fn is_metadata_stale(&self, topic: &str) -> bool {
        self.refreshed_at
            .get(topic)
            .is_none_or(|at| at.elapsed() >= self.metadata_max_age)
    }

    /// When `topic`'s metadata will next expire, or `None` if it has never been
    /// fetched yet.
    pub(crate) fn metadata_expiry(&self, topic: &str) -> Option<Instant> {
        self.refreshed_at
            .get(topic)
            .and_then(|at| at.checked_add(self.metadata_max_age))
    }

    /// Re-read this topic if it is stale, and report `(before, after)` if its
    /// partition count **grew**.
    ///
    /// Only growth: Kafka has no operation that removes partitions from a live
    /// topic, so a smaller number is a transient answer — a broker that has not
    /// caught up, a topic mid-creation — and acting on it would move every key
    /// twice. A topic seen for the first time reports no growth either; there
    /// is nothing to have grown from.
    ///
    /// # Errors
    /// If the refresh fails.
    pub async fn refresh_if_stale(&mut self, topic: &str) -> Result<Option<(i32, i32)>> {
        if !self.is_metadata_stale(topic) {
            return Ok(None);
        }
        let before = self.metadata.partition_count(topic);
        self.refresh_metadata(topic).await?;
        let after = self.metadata.partition_count(topic);
        Ok((before > 0 && after > before).then_some((before, after)))
    }

    /// Forget a topic that has been deleted — its count and every leader.
    pub fn forget_topic(&mut self, topic: &str) {
        self.metadata.forget_topic(topic);
        self.refreshed_at.remove(topic);
    }

    /// Refresh brokers and the controller **without** naming a topic.
    ///
    /// An empty topic list is not the same as no topic list: `None` asks for
    /// every topic in the cluster, which on a large cluster is a large answer
    /// for information this does not want.
    ///
    /// # Errors
    /// If no broker answers.
    pub async fn refresh_cluster(&mut self) -> Result<()> {
        let (_, resp): (i16, MetadataResponse) = self
            .call_any_negotiated(ApiKey::Metadata, 12, |version| {
                let mut req = MetadataRequest::default();
                req.topics = Some(Vec::new());
                req.allow_auto_topic_creation = version < 4;
                req
            })
            .await?;
        self.metadata.update(&resp);
        Ok(())
    }

    /// The controller's address, refreshing if it is unknown.
    ///
    /// # Errors
    /// If metadata cannot be refreshed, or no controller is elected — which
    /// happens briefly during a controller election and is a wait, not a
    /// failure, so callers retry it.
    pub async fn controller_addr(&mut self) -> Result<String> {
        if let Some(addr) = self.metadata.controller_addr_str() {
            return Ok(addr.to_owned());
        }
        self.refresh_cluster().await?;
        self.metadata
            .controller_addr_str()
            .map(str::to_owned)
            .ok_or(Error::Missing("a controller"))
    }

    /// Forget which broker is the controller, after it said it is not.
    pub fn invalidate_controller(&mut self) {
        self.metadata.invalidate_controller();
    }

    /// The address of `topic`/`partition`'s leader, refreshing if unknown.
    ///
    /// # Errors
    /// If metadata cannot be refreshed, or the partition still has no leader
    /// afterwards — which is what a partition mid-election looks like, and is
    /// [`Error::NoLeader`] so a caller can back off and try again rather than
    /// treat it as fatal.
    pub async fn leader_addr(&mut self, topic: &str, partition: i32) -> Result<String> {
        if let Some(addr) = self.metadata.leader_addr_str(topic, partition) {
            return Ok(addr.to_owned());
        }
        self.refresh_metadata(topic).await?;
        self.metadata
            .leader_addr_str(topic, partition)
            .map(str::to_owned)
            .ok_or_else(|| Error::NoLeader {
                topic: topic.to_owned(),
                partition,
            })
    }

    /// How many partitions `topic` has, refreshing metadata if the client has
    /// not seen it yet.
    ///
    /// # Errors
    /// If metadata cannot be refreshed, or the topic has no partitions after it.
    pub async fn partition_count(&mut self, topic: &str) -> Result<i32> {
        // **Stale counts as unknown.** Everything that places a key by hash
        // reaches this — the producer's partitioner, the group leader's
        // assignment — so a count that has quietly gone out of date here is a
        // producer writing to the wrong partitions and a group ignoring the new
        // ones. It is the one lookup where age matters more than a round trip.
        if self.metadata.partition_count(topic) == 0 || self.is_metadata_stale(topic) {
            self.refresh_metadata(topic).await?;
        }
        let count = self.metadata.partition_count(topic);
        if count == 0 {
            return Err(Error::NoLeader {
                topic: topic.to_owned(),
                partition: -1,
            });
        }
        Ok(count)
    }

    /// Forget one partition's leader after the broker said it is not the
    /// leader. Per partition on purpose — see [`barnabas_core::metadata`].
    pub fn invalidate(&mut self, topic: &str, partition: i32) {
        self.metadata.invalidate_partition(topic, partition);
    }

    /// Number of open connections. Exposed because connection count is a real
    /// cost of the per-core design, and something a caller may want to watch.
    #[must_use]
    pub fn connection_count(&self) -> usize {
        self.conns.len()
    }
}

/// Build a `FindCoordinatorRequest` matching the broker's negotiated version
/// (`key` on v0..=3, `coordinator_keys` on v4..=6).
pub(crate) fn find_coordinator_request(
    version: i16,
    key: &str,
    key_type: i8,
) -> FindCoordinatorRequest {
    let mut req = FindCoordinatorRequest::default();
    if version >= 1 {
        req.key_type = key_type;
    }
    if version >= 4 {
        req.coordinator_keys = vec![StrBytes::from_string(key.to_owned())];
    } else {
        req.key = StrBytes::from_string(key.to_owned());
    }
    req
}

/// Extract `(error_code, formatted_host_port)` from a `FindCoordinatorResponse`,
/// supporting v0..=3 top-level fields, v4..=6 `coordinators`, and IPv6 bracketing.
pub(crate) fn parse_find_coordinator_response(
    version: i16,
    resp: &FindCoordinatorResponse,
) -> (i16, String) {
    if version >= 4 {
        if let Some(c) = resp.coordinators.first() {
            return (
                c.error_code,
                barnabas_core::metadata::format_host_port(c.host.as_str(), c.port),
            );
        }
        return (
            barnabas_core::ErrorCode::COORDINATOR_NOT_AVAILABLE.0,
            String::new(),
        );
    }
    (
        resp.error_code,
        barnabas_core::metadata::format_host_port(resp.host.as_str(), resp.port),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    struct DummyTransport;
    impl Transport for DummyTransport {
        type Stream = ();
        async fn connect(&self, _addr: &str) -> std::io::Result<()> {
            Ok(())
        }
        async fn read(_stream: &mut (), _buf: &mut [u8]) -> std::io::Result<usize> {
            Ok(0)
        }
        async fn write_all(_stream: &mut (), _buf: &[u8]) -> std::io::Result<()> {
            Ok(())
        }
        async fn sleep(_dur: Duration) {}
    }

    /// Regression test (#14): SCRAM client nonces use 192 bits (24 bytes -> 32
    /// base64 chars) from the OS CSPRNG and never repeat across calls.
    #[test]
    fn api_versions_software_fields_conform_to_kip511() {
        fn is_valid_kip511(s: &str) -> bool {
            let bytes = s.as_bytes();
            !bytes.is_empty()
                && bytes.first().is_some_and(u8::is_ascii_alphanumeric)
                && bytes.last().is_some_and(u8::is_ascii_alphanumeric)
                && bytes
                    .iter()
                    .all(|&b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-')
        }

        let req = build_api_versions_request();
        assert!(
            is_valid_kip511(req.client_software_name.as_str()),
            "client_software_name {:?} violates KIP-511",
            req.client_software_name
        );
        assert!(
            is_valid_kip511(req.client_software_version.as_str()),
            "client_software_version {:?} violates KIP-511",
            req.client_software_version
        );
    }

    #[test]
    fn scram_nonce_is_192_bits_and_unique() {
        let mut seen = HashSet::new();
        for _ in 0..16 {
            let nonce = Broker::<DummyTransport>::scram_nonce().expect("os csprng");
            assert_eq!(nonce.len(), 32);
            assert!(
                nonce
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'+' || b == b'/'),
                "unexpected char in base64 nonce: {nonce}"
            );
            assert!(seen.insert(nonce), "CSPRNG nonce collided");
        }
    }
}
