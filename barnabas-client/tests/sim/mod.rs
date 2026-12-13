//! A broker that lies to you, on purpose.
//!
//! A [`Transport`] whose sockets are in-memory queues and whose peer is a small
//! scripted broker speaking the **real wire protocol** — requests are decoded
//! with `kafka-protocol` and responses encoded with it, so the client under
//! test runs its actual codec, framing and correlation paths.
//!
//! # Why this exists
//!
//! Exactly-once bugs are silent: a wrong retry duplicates records while every
//! status code stays green. A live broker cannot be asked to fail on cue, so
//! the failures that matter — leadership moving mid-produce, a coordinator
//! migrating, a fenced epoch — are exactly the ones a broker-backed test never
//! covers. Here they are one line of script.
//!
//! There is no runtime and no clock: `Transport::sleep` returns immediately, so
//! a test that retries forty times finishes instantly and deterministically.
//! Failures reproduce exactly rather than "sometimes on CI".
//!
//! # What it is not
//!
//! Not a Kafka implementation. It answers the requests this client sends, with
//! the fields the client reads, and asserts nothing about the rest. Anything it
//! gets *wrong* would show up in the broker-backed suites, which is why both
//! exist.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::io;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};

use barnabas_client::Transport;

/// One scripted failure: the next `api` request gets `code` instead of success.
#[derive(Debug, Clone, Copy)]
pub struct Fault {
    pub api: ApiKey,
    pub code: i16,
    /// How many times to answer with it before behaving.
    pub times: usize,
    /// How many matching requests to let through **first**.
    ///
    /// Without this a fault can only ever hit the first request, so a window of
    /// pipelined requests could not be made to fail in the *middle* — which is
    /// the case that decides whether recovery re-sends the right batches.
    pub after: usize,
}

/// Recorded summary of one KIP-848 `ConsumerGroupHeartbeatRequest`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Kip848HeartbeatRecord {
    pub member_id: String,
    pub member_epoch: i32,
    pub instance_id: Option<String>,
    pub rack_id: Option<String>,
    pub server_assignor: Option<String>,
    pub subscribed_topics: Option<Vec<String>>,
    pub owned_partitions: Option<Vec<i32>>,
}

/// Recorded summary of one KIP-714 `PushTelemetryRequest`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TelemetryPushRecord {
    pub client_instance_id: uuid::Uuid,
    pub subscription_id: i32,
    pub terminating: bool,
    pub compression_type: i8,
    pub metrics: Bytes,
}

/// What the simulated cluster did, so a test can assert on behaviour rather
/// than only on the client's return value.
#[derive(Debug, Default)]
pub struct Journal {
    /// Every request the client sent, in order.
    pub requests: Vec<ApiKey>,
    /// `(partition, base_sequence, record_count)` for each **accepted**
    /// produce. A duplicate would appear here twice; a lost retry would be
    /// missing.
    pub produced: Vec<(i32, i32, usize)>,
    /// How many partitions each `Produce` request carried. One entry per
    /// request, so `[4]` is one batched request and `[1,1,1,1]` is four
    /// unbatched ones — the difference this client's throughput rests on.
    pub produce_widths: Vec<usize>,
    /// How many partitions each `AddPartitionsToTxn` enrolled.
    pub enroll_widths: Vec<usize>,
    /// `(session_id, session_epoch)` sent on each `FetchRequest`, in order.
    pub fetch_sessions: Vec<(i32, i32)>,
    /// `(min_bytes, max_bytes, first_partition_max_bytes)` sent on each `FetchRequest`.
    pub fetch_budgets: Vec<(i32, i32, Option<i32>)>,
    /// Decoded per-record headers for each accepted produced record (preserving duplicates).
    pub produced_headers: Vec<Vec<(Bytes, Option<Bytes>)>>,
    /// Recorded `group.instance.id` values seen on KIP-345 group RPCs.
    pub join_instance_ids: Vec<Option<String>>,
    pub sync_instance_ids: Vec<Option<String>>,
    pub heartbeat_instance_ids: Vec<Option<String>>,
    pub offset_commit_instance_ids: Vec<Option<String>>,
    pub leave_instance_ids: Vec<Option<String>>,
    pub txn_offset_commit_instance_ids: Vec<Option<String>>,
    /// Raw `SaslAuthenticate` payloads received under `OAUTHBEARER`.
    pub oauth_auth_bytes: Vec<Bytes>,
    /// Recorded KIP-848 `ConsumerGroupHeartbeatRequest` summaries.
    pub kip848_heartbeats: Vec<Kip848HeartbeatRecord>,
    /// `(version, member_epoch)` observed on `OffsetFetchRequest`.
    pub offset_fetch_epochs: Vec<(i16, i32)>,
    /// Recorded KIP-714 `PushTelemetryRequest` payloads.
    pub telemetry_pushes: Vec<TelemetryPushRecord>,
    /// Number of times `Sim::sleep` was awaited.
    pub sleeps: usize,
}

impl Journal {
    pub fn count(&self, api: ApiKey) -> usize {
        self.requests.iter().filter(|a| **a == api).count()
    }
}

/// A connection the broker closes rather than answers — a rolling upgrade, an
/// idle reaper, a network blip. The client only discovers it on the next write.
#[derive(Debug, Clone, Copy)]
pub struct Close {
    pub api: ApiKey,
    pub times: usize,
}

/// A broker that accepts the request and never answers. Distinct from a close:
/// the socket stays open, so only a deadline gets the caller out.
#[derive(Debug, Clone, Copy)]
pub struct Hang {
    pub api: ApiKey,
    pub times: usize,
}

struct SimTelemetrySub {
    subscription_id: i32,
    requested_metrics: Vec<String>,
    accepted_codecs: Vec<i8>,
    max_bytes: i32,
    delta_temporality: bool,
}

#[derive(Default)]
struct World {
    faults: Vec<Fault>,
    closes: Vec<Close>,
    hangs: Vec<Hang>,
    /// `(api, times, after)` hangs that let `after` calls succeed first.
    hangs_after: Vec<(ApiKey, usize, usize)>,
    /// Optional per-partition leader node ids (default all broker 1).
    partition_leaders: Vec<i32>,
    /// Broker addresses currently stopped (refuse connects, break existing sockets).
    dead_addrs: std::collections::HashSet<String>,
    /// Optional coordinator node id returned by `FindCoordinator` (default 1).
    coordinator_node: Option<i32>,
    /// Optional controller node id returned by `Metadata` (default 1).
    controller_node: Option<i32>,
    /// Number of `Produce` requests where the broker persists the batch to the
    /// log AND THEN drops the socket before sending the response (ambiguous drop).
    drop_after_persist: usize,
    /// Optional `(error_code, remaining)` where the broker persists the batch
    /// to the log AND THEN returns `error_code` (ambiguous append failure such
    /// as `REQUEST_TIMED_OUT` / `NOT_ENOUGH_REPLICAS_AFTER_APPEND`).
    persist_then_error: Option<(i16, usize)>,
    /// When true, omit the partition response in the next `ProduceResponse`.
    omit_produce_partition: bool,
    /// Advertised `(api_key, min_version, max_version)` overrides for `ApiVersions`.
    api_versions: Vec<(ApiKey, i16, i16)>,
    /// Scripted `(partition, error_code, Option<Bytes>)` entries returned by the next `Fetch`.
    fetch_queue: VecDeque<Vec<(i32, i16, Option<Bytes>)>>,
    /// Scripted cooperative/eager group protocol responses.
    /// `JoinGroup` responses: `(error_code, generation_id, member_id, leader_id)`.
    join_queue: VecDeque<(i16, i32, String, String)>,
    /// `SyncGroup` responses: `(error_code, Vec<i32> partitions of "t")`.
    sync_queue: VecDeque<(i16, Vec<i32>)>,
    /// `Heartbeat` error codes.
    heartbeat_queue: VecDeque<i16>,
    /// Scripted KIP-848 `ConsumerGroupHeartbeat` responses:
    /// `(error_code, member_epoch, heartbeat_interval_ms, Option<Vec<i32>> partitions of "t")`.
    kip848_queue: VecDeque<(i16, i32, i32, Option<Vec<i32>>)>,
    /// Committed offsets stored by partition.
    committed_offsets: std::collections::HashMap<i32, i64>,
    journal: Journal,
    /// Offsets handed out per partition, so base offsets advance like a log.
    next_offset: i64,
    /// Bumped by every `InitProducerId`, as a coordinator does.
    epoch: i16,
    /// The next sequence number each partition will accept. A real broker keeps
    /// this per producer id; one producer at a time is all the simulator needs.
    expected_sequence: std::collections::HashMap<i32, i32>,
    /// Last 5 accepted `(base_seq, count, base_offset)` batches per partition
    /// (broker dedup cache).
    dedup_window: std::collections::HashMap<i32, VecDeque<(i32, i32, i64)>>,
    /// Active SASL mechanism and SCRAM-SHA-256 server state for the current auth handshake.
    sasl_mechanism: Option<String>,
    scram_client_first_bare: Option<String>,
    scram_server_first: Option<String>,
    /// Optional JSON error challenge returned on initial `OAUTHBEARER` `SaslAuthenticate`.
    oauth_error_challenge: Option<String>,
    /// `session_lifetime_ms` returned in `SaslAuthenticateResponse`.
    sasl_session_lifetime_ms: i64,
    /// KIP-714 scripted subscription state.
    telemetry_sub: Option<SimTelemetrySub>,
    /// Assigned KIP-714 `client_instance_id`.
    telemetry_client_id: Option<uuid::Uuid>,
}

thread_local! {
    static WORLD: RefCell<World> = RefCell::new(World::default());
}

/// Reset the world and install `faults`.
pub fn start(faults: Vec<Fault>) {
    start_with(faults, Vec::new(), Vec::new());
}

/// Reset the world with faults, connection closes and hangs.
pub fn start_with(faults: Vec<Fault>, closes: Vec<Close>, hangs: Vec<Hang>) {
    WORLD.with(|w| {
        *w.borrow_mut() = World {
            faults,
            closes,
            hangs,
            ..World::default()
        };
    });
}

/// Configure `ApiVersions` ranges advertised by the simulated broker.
pub fn set_api_versions(versions: Vec<(ApiKey, i16, i16)>) {
    WORLD.with(|w| w.borrow_mut().api_versions = versions);
}

/// Configure the simulated broker's KIP-714 telemetry subscription.
pub fn set_telemetry_subscription(
    subscription_id: i32,
    requested_metrics: Vec<String>,
    accepted_codecs: Vec<i8>,
    telemetry_max_bytes: i32,
    delta_temporality: bool,
) {
    WORLD.with(|w| {
        w.borrow_mut().telemetry_sub = Some(SimTelemetrySub {
            subscription_id,
            requested_metrics,
            accepted_codecs,
            max_bytes: telemetry_max_bytes,
            delta_temporality,
        });
    });
}

/// Drop the connection AFTER persisting the next `n` `Produce` requests.
pub fn set_drop_after_persist(n: usize) {
    WORLD.with(|w| w.borrow_mut().drop_after_persist = n);
}

/// Persist the next `n` `Produce` requests locally, then reply with `code`
/// (models ambiguous-append failures like `REQUEST_TIMED_OUT`).
pub fn set_persist_then_error(code: i16, n: usize) {
    WORLD.with(|w| w.borrow_mut().persist_then_error = Some((code, n)));
}

/// Wipe broker-side `ProducerStateEntry` (`expected_sequence` and `dedup_window`),
/// simulating empty state after state expiry or topic recreation.
pub fn clear_broker_producer_state() {
    WORLD.with(|w| {
        let mut world = w.borrow_mut();
        world.expected_sequence.clear();
        world.dedup_window.clear();
    });
}

/// Push an additional scripted fault dynamically (e.g. after pre-establishing).
pub fn push_fault(fault: Fault) {
    WORLD.with(|w| w.borrow_mut().faults.push(fault));
}

/// Make the next `ProduceResponse` omit its partition response entries.
pub fn set_omit_produce_partition(omit: bool) {
    WORLD.with(|w| w.borrow_mut().omit_produce_partition = omit);
}

/// Queue a scripted `Fetch` response (`(partition, error_code, Option<records>)`).
pub fn push_fetch(parts: Vec<(i32, i16, Option<Bytes>)>) {
    WORLD.with(|w| w.borrow_mut().fetch_queue.push_back(parts));
}

/// Queue a scripted `JoinGroup` response.
pub fn push_join(error_code: i16, generation_id: i32, member_id: &str, leader_id: &str) {
    WORLD.with(|w| {
        w.borrow_mut().join_queue.push_back((
            error_code,
            generation_id,
            member_id.to_owned(),
            leader_id.to_owned(),
        ))
    });
}

/// Queue a scripted `SyncGroup` response for topic `"t"`.
pub fn push_sync(error_code: i16, partitions: Vec<i32>) {
    WORLD.with(|w| {
        w.borrow_mut()
            .sync_queue
            .push_back((error_code, partitions))
    });
}

/// Queue a scripted `Heartbeat` response error code.
pub fn push_heartbeat(error_code: i16) {
    WORLD.with(|w| w.borrow_mut().heartbeat_queue.push_back(error_code));
}

/// Queue a scripted KIP-848 `ConsumerGroupHeartbeat` response for topic `"t"`.
pub fn push_kip848(
    error_code: i16,
    member_epoch: i32,
    heartbeat_interval_ms: i32,
    partitions: Option<Vec<i32>>,
) {
    WORLD.with(|w| {
        w.borrow_mut().kip848_queue.push_back((
            error_code,
            member_epoch,
            heartbeat_interval_ms,
            partitions,
        ))
    });
}

/// Deterministic non-nil UUID assigned to simulated topic `"t"`.
pub const SIM_TOPIC_T_UUID: uuid::Uuid =
    uuid::Uuid::from_u128(0x1111_2222_3333_4444_5555_6666_7777_8888);

/// Pre-seed a committed offset for partition `p` on topic `"t"`.
pub fn set_committed_offset(partition: i32, offset: i64) {
    WORLD.with(|w| {
        w.borrow_mut().committed_offsets.insert(partition, offset);
    });
}

/// Script a hang on `api` after letting `after` requests succeed first.
pub fn push_hang_after(api: ApiKey, times: usize, after: usize) {
    WORLD.with(|w| w.borrow_mut().hangs_after.push((api, times, after)));
}

/// Configure leader broker ids for partitions 0..4 (1 -> broker-1:9092, 2 -> broker-2:9092).
pub fn set_partition_leaders(leaders: Vec<i32>) {
    WORLD.with(|w| w.borrow_mut().partition_leaders = leaders);
}

/// Mark a broker address as stopped so existing sockets fail I/O and new
/// connects fail with `ConnectionRefused`.
pub fn kill_addr(addr: &str) {
    WORLD.with(|w| {
        w.borrow_mut().dead_addrs.insert(addr.to_owned());
    });
}

/// Configure which broker node id `FindCoordinator` returns (1 -> broker-1:9092, 2 -> broker-2:9092).
pub fn set_coordinator_node(node_id: i32) {
    WORLD.with(|w| w.borrow_mut().coordinator_node = Some(node_id));
}

/// Configure which broker node id `Metadata` advertises as the cluster controller.
pub fn set_controller_node(node_id: i32) {
    WORLD.with(|w| w.borrow_mut().controller_node = Some(node_id));
}

/// Configure an RFC 7628 §3.2.2 JSON error challenge returned by `SaslAuthenticate`
/// for `OAUTHBEARER` (simulating an invalid or expired token).
pub fn set_oauth_error_challenge(json: Option<&str>) {
    WORLD.with(|w| w.borrow_mut().oauth_error_challenge = json.map(str::to_owned));
}

/// Configure `session_lifetime_ms` returned in `SaslAuthenticateResponse` (KIP-368).
pub fn set_sasl_session_lifetime_ms(ms: i64) {
    WORLD.with(|w| w.borrow_mut().sasl_session_lifetime_ms = ms);
}

/// Take the journal for assertions.
pub fn journal() -> Journal {
    WORLD.with(|w| std::mem::take(&mut w.borrow_mut().journal))
}

/// Pop a scripted fault for `api`, if one is due.
fn take_fault(world: &mut World, api: ApiKey) -> Option<i16> {
    let idx = world
        .faults
        .iter()
        .position(|f| f.api == api && f.times > 0)?;
    if world.faults[idx].after > 0 {
        world.faults[idx].after -= 1;
        return None;
    }
    world.faults[idx].times -= 1;
    Some(world.faults[idx].code)
}

/// An in-memory socket: what the client writes is answered immediately.
pub struct SimStream {
    addr: String,
    inbox: VecDeque<u8>,
    /// Set when the scripted broker closed this connection. Reads then report
    /// end-of-stream, exactly as a real closed socket does.
    closed: bool,
    /// Set when the broker accepted the request and will never answer. Reads
    /// then never complete — which is the whole difference from a close, and
    /// the only case a deadline is needed for.
    hung: bool,
}

/// The simulated runtime.
pub struct Sim;

impl Transport for Sim {
    type Stream = SimStream;

    async fn connect(&self, addr: &str) -> io::Result<Self::Stream> {
        let dead = WORLD.with(|w| w.borrow().dead_addrs.contains(addr));
        if dead {
            return Err(io::Error::new(
                io::ErrorKind::ConnectionRefused,
                format!("simulated broker {addr} is down"),
            ));
        }
        Ok(SimStream {
            addr: addr.to_owned(),
            inbox: VecDeque::new(),
            closed: false,
            hung: false,
        })
    }

    async fn read(stream: &mut Self::Stream, buf: &mut [u8]) -> io::Result<usize> {
        if stream.hung {
            // Never resolves. Only `with_timeout` gets the caller out, which is
            // exactly what this case exists to exercise.
            std::future::pending::<()>().await;
        }
        if WORLD.with(|w| w.borrow().dead_addrs.contains(&stream.addr)) {
            stream.closed = true;
            return Ok(0);
        }
        if stream.closed {
            // Zero bytes is how a peer says "gone"; the client must treat it as
            // a dead connection rather than an empty response.
            return Ok(0);
        }
        if stream.inbox.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "simulated broker had nothing to say",
            ));
        }
        let n = buf.len().min(stream.inbox.len());
        for slot in buf.iter_mut().take(n) {
            *slot = stream.inbox.pop_front().expect("checked len");
        }
        Ok(n)
    }

    async fn write_all(stream: &mut Self::Stream, buf: &[u8]) -> io::Result<()> {
        if stream.closed || WORLD.with(|w| w.borrow().dead_addrs.contains(&stream.addr)) {
            stream.closed = true;
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "simulated broker closed the connection",
            ));
        }
        match WORLD.with(|w| handle(&mut w.borrow_mut(), buf)) {
            Answer::Bytes(response) => stream.inbox.extend(response),
            Answer::Closed => stream.closed = true,
            // The socket stays open and nothing arrives: only a timeout ends
            // this, which is the case a closed connection would never produce.
            Answer::Hang => stream.hung = true,
        }
        Ok(())
    }

    /// **No clock.** Retry backoff is free, so an adversarial test that forces
    /// forty retries runs in microseconds and deterministically.
    async fn sleep(_dur: Duration) {
        WORLD.with(|w| w.borrow_mut().journal.sleeps += 1);
    }
}

/// A simulated TLS-wrapped transport (`is_encrypted() == true`).
pub struct EncryptedSim;

impl Transport for EncryptedSim {
    type Stream = SimStream;

    fn is_encrypted(&self) -> bool {
        true
    }

    async fn connect(&self, addr: &str) -> io::Result<Self::Stream> {
        Sim.connect(addr).await
    }

    async fn read(stream: &mut Self::Stream, buf: &mut [u8]) -> io::Result<usize> {
        Sim::read(stream, buf).await
    }

    async fn write_all(stream: &mut Self::Stream, buf: &[u8]) -> io::Result<()> {
        Sim::write_all(stream, buf).await
    }

    async fn sleep(dur: Duration) {
        Sim::sleep(dur).await;
    }
}

/// A transport that yields `Poll::Pending` once before reading when armed,
/// letting a test drop/cancel a future mid-call after the request was written.
#[derive(Clone)]
pub struct YieldOnReadSim {
    pub armed: std::rc::Rc<std::cell::Cell<bool>>,
}

pub struct YieldStream {
    inner: SimStream,
    armed: std::rc::Rc<std::cell::Cell<bool>>,
}

struct YieldOnce(bool);
impl std::future::Future for YieldOnce {
    type Output = ();
    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        if self.0 {
            std::task::Poll::Ready(())
        } else {
            self.0 = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    }
}

impl Transport for YieldOnReadSim {
    type Stream = YieldStream;

    async fn connect(&self, addr: &str) -> io::Result<Self::Stream> {
        Ok(YieldStream {
            inner: Sim.connect(addr).await?,
            armed: std::rc::Rc::clone(&self.armed),
        })
    }

    async fn read(stream: &mut Self::Stream, buf: &mut [u8]) -> io::Result<usize> {
        if stream.armed.replace(false) {
            YieldOnce(false).await;
        }
        Sim::read(&mut stream.inner, buf).await
    }

    async fn write_all(stream: &mut Self::Stream, buf: &[u8]) -> io::Result<()> {
        Sim::write_all(&mut stream.inner, buf).await
    }

    async fn sleep(_dur: Duration) {
        // Keep the timeout pending so dropping the future tests true
        // caller-side cancellation rather than timeout expiry.
        std::future::pending::<()>().await;
    }
}

/// A transport that yields `Poll::Pending` once right before `write_all` on a
/// specific broker address, letting a test cancel a multi-broker loop right
/// after Broker A's send succeeded and before Broker B's send starts.
#[derive(Clone)]
pub struct YieldOnWriteSim {
    pub yield_addr: std::rc::Rc<std::cell::RefCell<Option<String>>>,
}

pub struct YieldWriteStream {
    addr: String,
    inner: SimStream,
    yield_addr: std::rc::Rc<std::cell::RefCell<Option<String>>>,
}

impl Transport for YieldOnWriteSim {
    type Stream = YieldWriteStream;

    async fn connect(&self, addr: &str) -> io::Result<Self::Stream> {
        Ok(YieldWriteStream {
            addr: addr.to_owned(),
            inner: Sim.connect(addr).await?,
            yield_addr: std::rc::Rc::clone(&self.yield_addr),
        })
    }

    async fn read(stream: &mut Self::Stream, buf: &mut [u8]) -> io::Result<usize> {
        Sim::read(&mut stream.inner, buf).await
    }

    async fn write_all(stream: &mut Self::Stream, buf: &[u8]) -> io::Result<()> {
        let should_yield = {
            let mut slot = stream.yield_addr.borrow_mut();
            if slot.as_deref() == Some(stream.addr.as_str()) {
                *slot = None;
                true
            } else {
                false
            }
        };
        if should_yield {
            YieldOnce(false).await;
        }
        Sim::write_all(&mut stream.inner, buf).await
    }

    async fn sleep(_dur: Duration) {
        std::future::pending::<()>().await;
    }
}

/// Encode a valid magic-2 RecordBatch for `Fetch` simulator tests.
pub fn encode_fetch_batch(base_offset: i64, count: usize) -> Bytes {
    use kafka_protocol::records::{
        Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
    };
    let records: Vec<Record> = (0..count)
        .map(|i| Record {
            transactional: false,
            control: false,
            partition_leader_epoch: 0,
            producer_id: -1,
            producer_epoch: -1,
            timestamp_type: TimestampType::Creation,
            offset: base_offset + i as i64,
            sequence: i as i32,
            timestamp: 1000,
            key: None,
            value: Some(Bytes::from(format!("v{i}"))),
            headers: Default::default(),
        })
        .collect();
    let mut buf = BytesMut::new();
    RecordBatchEncoder::encode(
        &mut buf,
        records.iter(),
        &RecordEncodeOptions {
            version: 2,
            compression: Compression::None,
        },
    )
    .expect("encode fetch batch");
    buf.freeze()
}

/// What the scripted broker does with a request.
enum Answer {
    Bytes(Vec<u8>),
    Closed,
    Hang,
}

/// Decode one framed request and produce the framed response.
fn handle(world: &mut World, wire: &[u8]) -> Answer {
    let mut buf = Bytes::copy_from_slice(&wire[4..]); // strip the length prefix

    // The header must be decoded with the *request* header version for this
    // api key and version — the same rule the client follows.
    let api_key_raw = i16::from_be_bytes([buf[0], buf[1]]);
    let version = i16::from_be_bytes([buf[2], buf[3]]);
    let api_key = ApiKey::try_from(api_key_raw).expect("known api key");
    let header = RequestHeader::decode(&mut buf, api_key.request_header_version(version))
        .expect("decode request header");
    world.journal.requests.push(api_key);

    if let Some(idx) = world
        .closes
        .iter()
        .position(|c| c.api == api_key && c.times > 0)
    {
        world.closes[idx].times -= 1;
        return Answer::Closed;
    }
    if let Some(idx) = world
        .hangs
        .iter()
        .position(|h| h.api == api_key && h.times > 0)
    {
        world.hangs[idx].times -= 1;
        return Answer::Hang;
    }
    if let Some(idx) = world
        .hangs_after
        .iter()
        .position(|(a, times, _)| *a == api_key && *times > 0)
    {
        if world.hangs_after[idx].2 > 0 {
            world.hangs_after[idx].2 -= 1;
        } else {
            world.hangs_after[idx].1 -= 1;
            return Answer::Hang;
        }
    }

    let fault = take_fault(world, api_key);
    let body = match api_key {
        ApiKey::ApiVersions => encode(api_key, version, &header, &{
            let mut r = ApiVersionsResponse::default();
            r.error_code = fault.unwrap_or(0);
            r.api_keys = world
                .api_versions
                .iter()
                .map(|&(k, min, max)| {
                    let mut entry = api_versions_response::ApiVersion::default();
                    entry.api_key = k as i16;
                    entry.min_version = min;
                    entry.max_version = max;
                    entry
                })
                .collect();
            r
        }),
        ApiKey::Metadata => {
            let req = MetadataRequest::decode(&mut buf, version).expect("metadata request");
            encode(
                api_key,
                version,
                &header,
                &metadata_response(world, &req, fault),
            )
        }
        ApiKey::FindCoordinator => encode(api_key, version, &header, &{
            let node = world.coordinator_node.unwrap_or(1);
            let host = StrBytes::from_string(format!("broker-{node}"));
            let mut r = FindCoordinatorResponse::default();
            if version >= 4 {
                let mut c = find_coordinator_response::Coordinator::default();
                c.error_code = fault.unwrap_or(0);
                c.node_id = BrokerId(node);
                c.host = host;
                c.port = 9092;
                r.coordinators = vec![c];
            } else {
                r.error_code = fault.unwrap_or(0);
                r.node_id = BrokerId(node);
                r.host = host;
                r.port = 9092;
            }
            r
        }),
        ApiKey::InitProducerId => encode(api_key, version, &header, &{
            let mut r = InitProducerIdResponse::default();
            r.error_code = fault.unwrap_or(0);
            if r.error_code == 0 {
                world.epoch += 1;
                world.expected_sequence.clear();
                world.dedup_window.clear();
            }
            r.producer_id = ProducerId(7);
            r.producer_epoch = world.epoch;
            r
        }),
        ApiKey::AddPartitionsToTxn => {
            let req = AddPartitionsToTxnRequest::decode(&mut buf, version)
                .expect("add partitions to txn");
            let enrolled: usize = req
                .v3_and_below_topics
                .iter()
                .map(|t| t.partitions.len())
                .sum();
            world.journal.enroll_widths.push(enrolled);
            let mut r = AddPartitionsToTxnResponse::default();
            r.results_by_topic_v3_and_below = req
                .v3_and_below_topics
                .iter()
                .map(|t| {
                    let mut topic =
                        add_partitions_to_txn_response::AddPartitionsToTxnTopicResult::default();
                    topic.name = t.name.clone();
                    topic.results_by_partition = t
                        .partitions
                        .iter()
                        .map(|&p| {
                            let mut part = add_partitions_to_txn_response::AddPartitionsToTxnPartitionResult::default();
                            part.partition_index = p;
                            part.partition_error_code = fault.unwrap_or(0);
                            part
                        })
                        .collect();
                    topic
                })
                .collect();
            encode(api_key, version, &header, &r)
        }
        ApiKey::AddOffsetsToTxn => {
            let _req = AddOffsetsToTxnRequest::decode(&mut buf, version).expect("add offsets");
            let mut r = AddOffsetsToTxnResponse::default();
            r.error_code = fault.unwrap_or(0);
            encode(api_key, version, &header, &r)
        }
        ApiKey::TxnOffsetCommit => {
            let req = TxnOffsetCommitRequest::decode(&mut buf, version).expect("txn offset commit");
            world
                .journal
                .txn_offset_commit_instance_ids
                .push(req.group_instance_id.as_ref().map(|s| s.to_string()));
            let mut r = TxnOffsetCommitResponse::default();
            r.topics = req
                .topics
                .iter()
                .map(|t| {
                    let mut topic =
                        txn_offset_commit_response::TxnOffsetCommitResponseTopic::default();
                    topic.name = t.name.clone();
                    topic.partitions = t
                        .partitions
                        .iter()
                        .map(|p| {
                            let mut part =
                                txn_offset_commit_response::TxnOffsetCommitResponsePartition::default();
                            part.partition_index = p.partition_index;
                            part.error_code = fault.unwrap_or(0);
                            part
                        })
                        .collect();
                    topic
                })
                .collect();
            encode(api_key, version, &header, &r)
        }
        ApiKey::EndTxn => encode(api_key, version, &header, &{
            let mut r = EndTxnResponse::default();
            r.error_code = fault.unwrap_or(0);
            r
        }),
        ApiKey::Produce => {
            let req = ProduceRequest::decode(&mut buf, version).expect("produce request");
            let resp = produce_response(world, &req, fault);
            if world.drop_after_persist > 0 {
                world.drop_after_persist -= 1;
                return Answer::Closed;
            }
            encode(api_key, version, &header, &resp)
        }
        ApiKey::Fetch => {
            let req = FetchRequest::decode(&mut buf, version).expect("fetch request");
            world
                .journal
                .fetch_sessions
                .push((req.session_id, req.session_epoch));
            let first_part_max = req
                .topics
                .first()
                .and_then(|t| t.partitions.first())
                .map(|p| p.partition_max_bytes);
            world
                .journal
                .fetch_budgets
                .push((req.min_bytes, req.max_bytes, first_part_max));
            let scripted = world.fetch_queue.pop_front().unwrap_or_default();
            let mut part_resps = Vec::new();
            for (p_idx, err, records) in scripted {
                let mut part = fetch_response::PartitionData::default();
                part.partition_index = p_idx;
                part.error_code = err;
                part.high_watermark = 1000;
                part.last_stable_offset = 1000;
                part.records = records;
                part_resps.push(part);
            }
            let topic_name = req
                .topics
                .first()
                .map(|t| t.topic.clone())
                .unwrap_or_else(|| TopicName(StrBytes::from_static_str("t")));
            let mut topic_resp = fetch_response::FetchableTopicResponse::default();
            topic_resp.topic = topic_name;
            topic_resp.partitions = part_resps;
            let mut r = FetchResponse::default();
            r.error_code = fault.unwrap_or(0);
            r.session_id = if req.session_epoch >= 0 { 42 } else { 0 };
            if !topic_resp.partitions.is_empty() {
                r.responses = vec![topic_resp];
            }
            encode(api_key, version, &header, &r)
        }
        ApiKey::JoinGroup => {
            let req = JoinGroupRequest::decode(&mut buf, version).expect("join group");
            world
                .journal
                .join_instance_ids
                .push(req.group_instance_id.as_ref().map(|s| s.to_string()));
            let (err, gen_id, member_id, leader_id) =
                world.join_queue.pop_front().unwrap_or_else(|| {
                    (
                        fault.unwrap_or(0),
                        1,
                        "m-1".to_owned(),
                        "other-leader".to_owned(),
                    )
                });
            let mut r = JoinGroupResponse::default();
            r.error_code = fault.unwrap_or(err);
            r.generation_id = gen_id;
            r.member_id = StrBytes::from_string(member_id.clone());
            r.leader = StrBytes::from_string(leader_id.clone());
            if r.error_code == 0 && !member_id.is_empty() && member_id == leader_id {
                let mut m = join_group_response::JoinGroupResponseMember::default();
                m.member_id = StrBytes::from_string(member_id);
                m.metadata = req
                    .protocols
                    .first()
                    .map(|p| p.metadata.clone())
                    .unwrap_or_default();
                r.members = vec![m];
            }
            encode(api_key, version, &header, &r)
        }
        ApiKey::SyncGroup => {
            let req = SyncGroupRequest::decode(&mut buf, version).expect("sync group");
            world
                .journal
                .sync_instance_ids
                .push(req.group_instance_id.as_ref().map(|s| s.to_string()));
            let mut r = SyncGroupResponse::default();
            if let Some((err, partitions)) = world.sync_queue.pop_front() {
                r.error_code = fault.unwrap_or(err);
                if r.error_code == 0 {
                    let mut body =
                        consumer_protocol_assignment::ConsumerProtocolAssignment::default();
                    if !partitions.is_empty() {
                        let mut tp = consumer_protocol_assignment::TopicPartition::default();
                        tp.topic = TopicName(StrBytes::from_static_str("t"));
                        tp.partitions = partitions;
                        body.assigned_partitions = vec![tp];
                    }
                    let mut blob = BytesMut::new();
                    blob.extend_from_slice(&2i16.to_be_bytes());
                    body.encode(&mut blob, 2).expect("encode assignment");
                    r.assignment = blob.freeze();
                }
            } else {
                r.error_code = fault.unwrap_or(0);
                if r.error_code == 0 {
                    if let Some(a) = req
                        .assignments
                        .iter()
                        .find(|a| a.member_id == req.member_id)
                    {
                        r.assignment = a.assignment.clone();
                    }
                }
            }
            encode(api_key, version, &header, &r)
        }
        ApiKey::Heartbeat => {
            let req = HeartbeatRequest::decode(&mut buf, version).expect("heartbeat");
            world
                .journal
                .heartbeat_instance_ids
                .push(req.group_instance_id.as_ref().map(|s| s.to_string()));
            let err = world.heartbeat_queue.pop_front().unwrap_or(0);
            let mut r = HeartbeatResponse::default();
            r.error_code = fault.unwrap_or(err);
            encode(api_key, version, &header, &r)
        }
        ApiKey::LeaveGroup => {
            let req = LeaveGroupRequest::decode(&mut buf, version).expect("leave group");
            if version >= 3 {
                assert!(
                    !req.members.is_empty() && req.member_id.is_empty(),
                    "LeaveGroup v{version} must populate members and leave member_id empty"
                );
                world.journal.leave_instance_ids.push(
                    req.members
                        .first()
                        .and_then(|m| m.group_instance_id.as_ref())
                        .map(|s| s.to_string()),
                );
            } else {
                assert!(
                    !req.member_id.is_empty() && req.members.is_empty(),
                    "LeaveGroup v{version} must populate member_id and leave members empty"
                );
            }
            let mut r = LeaveGroupResponse::default();
            r.error_code = fault.unwrap_or(0);
            encode(api_key, version, &header, &r)
        }
        ApiKey::ConsumerGroupHeartbeat => {
            let req = ConsumerGroupHeartbeatRequest::decode(&mut buf, version)
                .expect("consumer group heartbeat");
            let owned: Option<Vec<i32>> = req.topic_partitions.as_ref().map(|tps| {
                let mut ps: Vec<i32> = tps
                    .iter()
                    .flat_map(|tp| tp.partitions.iter().copied())
                    .collect();
                ps.sort_unstable();
                ps
            });
            world.journal.kip848_heartbeats.push(Kip848HeartbeatRecord {
                member_id: req.member_id.to_string(),
                member_epoch: req.member_epoch,
                instance_id: req.instance_id.as_ref().map(|s| s.to_string()),
                rack_id: req.rack_id.as_ref().map(|s| s.to_string()),
                server_assignor: req.server_assignor.as_ref().map(|s| s.to_string()),
                subscribed_topics: req
                    .subscribed_topic_names
                    .as_ref()
                    .map(|ts| ts.iter().map(|t| t.0.to_string()).collect()),
                owned_partitions: owned,
            });
            let (err, epoch, interval_ms, parts) = world
                .kip848_queue
                .pop_front()
                .unwrap_or((fault.unwrap_or(0), req.member_epoch.max(1), 500, None));
            let mut r = ConsumerGroupHeartbeatResponse::default();
            r.error_code = fault.unwrap_or(err);
            r.member_id = Some(req.member_id);
            r.member_epoch = epoch;
            r.heartbeat_interval_ms = interval_ms;
            if r.error_code == 0 {
                if let Some(partitions) = parts {
                    let mut assign = consumer_group_heartbeat_response::Assignment::default();
                    if !partitions.is_empty() {
                        let mut tp = consumer_group_heartbeat_response::TopicPartitions::default();
                        tp.topic_id = SIM_TOPIC_T_UUID;
                        tp.partitions = partitions;
                        assign.topic_partitions = vec![tp];
                    }
                    r.assignment = Some(assign);
                }
            }
            encode(api_key, version, &header, &r)
        }
        ApiKey::OffsetFetch => {
            let req = OffsetFetchRequest::decode(&mut buf, version).expect("offset fetch");
            let mut r = OffsetFetchResponse::default();
            if version >= 8 {
                let epoch = req.groups.first().map_or(-1, |g| g.member_epoch);
                world.journal.offset_fetch_epochs.push((version, epoch));
                r.groups = req
                    .groups
                    .iter()
                    .map(|g| {
                        let mut grp = offset_fetch_response::OffsetFetchResponseGroup::default();
                        grp.group_id = g.group_id.clone();
                        grp.error_code = fault.unwrap_or(0);
                        if grp.error_code == 0 {
                            grp.topics = g
                                .topics
                                .clone()
                                .unwrap_or_default()
                                .iter()
                                .map(|t| {
                                    let mut topic =
                                        offset_fetch_response::OffsetFetchResponseTopics::default();
                                    topic.name = t.name.clone();
                                    topic.partitions = t
                                        .partition_indexes
                                        .iter()
                                        .map(|&p| {
                                            let mut part = offset_fetch_response::OffsetFetchResponsePartitions::default();
                                            part.partition_index = p;
                                            part.committed_offset =
                                                world.committed_offsets.get(&p).copied().unwrap_or(-1);
                                            part.error_code = 0;
                                            part
                                        })
                                        .collect();
                                    topic
                                })
                                .collect();
                        }
                        grp
                    })
                    .collect();
            } else {
                world.journal.offset_fetch_epochs.push((version, -1));
                r.error_code = fault.unwrap_or(0);
                if r.error_code == 0 {
                    r.topics = req
                        .topics
                        .unwrap_or_default()
                        .iter()
                        .map(|t| {
                            let mut topic = offset_fetch_response::OffsetFetchResponseTopic::default();
                            topic.name = t.name.clone();
                            topic.partitions = t
                                .partition_indexes
                                .iter()
                                .map(|&p| {
                                    let mut part =
                                        offset_fetch_response::OffsetFetchResponsePartition::default();
                                    part.partition_index = p;
                                    part.committed_offset =
                                        world.committed_offsets.get(&p).copied().unwrap_or(-1);
                                    part.error_code = 0;
                                    part
                                })
                                .collect();
                            topic
                        })
                        .collect();
                }
            }
            encode(api_key, version, &header, &r)
        }
        ApiKey::OffsetCommit => {
            let req = OffsetCommitRequest::decode(&mut buf, version).expect("offset commit");
            world
                .journal
                .offset_commit_instance_ids
                .push(req.group_instance_id.as_ref().map(|s| s.to_string()));
            let mut r = OffsetCommitResponse::default();
            r.topics = req
                .topics
                .iter()
                .map(|t| {
                    let mut topic = offset_commit_response::OffsetCommitResponseTopic::default();
                    topic.name = t.name.clone();
                    topic.partitions = t
                        .partitions
                        .iter()
                        .map(|p| {
                            let code = fault.unwrap_or(0);
                            if code == 0 {
                                world
                                    .committed_offsets
                                    .insert(p.partition_index, p.committed_offset);
                            }
                            let mut part =
                                offset_commit_response::OffsetCommitResponsePartition::default();
                            part.partition_index = p.partition_index;
                            part.error_code = code;
                            part
                        })
                        .collect();
                    topic
                })
                .collect();
            encode(api_key, version, &header, &r)
        }
        ApiKey::DeleteTopics => {
            let req = DeleteTopicsRequest::decode(&mut buf, version).expect("delete topics");
            let names: Vec<TopicName> = if version >= 6 {
                assert!(
                    req.topic_names.is_empty(),
                    "DeleteTopics v{version} must use topics, not topic_names"
                );
                req.topics.iter().filter_map(|t| t.name.clone()).collect()
            } else {
                assert!(
                    req.topics.is_empty(),
                    "DeleteTopics v{version} must use topic_names, not topics"
                );
                req.topic_names.clone()
            };
            let mut r = DeleteTopicsResponse::default();
            r.responses = names
                .into_iter()
                .map(|name| {
                    let mut entry = delete_topics_response::DeletableTopicResult::default();
                    entry.name = Some(name);
                    entry.error_code = fault.unwrap_or(0);
                    entry
                })
                .collect();
            encode(api_key, version, &header, &r)
        }
        ApiKey::SaslHandshake => {
            let req = SaslHandshakeRequest::decode(&mut buf, version).expect("sasl handshake");
            world.sasl_mechanism = Some(req.mechanism.to_string());
            world.scram_client_first_bare = None;
            world.scram_server_first = None;
            let mut r = SaslHandshakeResponse::default();
            r.error_code = fault.unwrap_or(0);
            r.mechanisms = vec![
                StrBytes::from_static_str("PLAIN"),
                StrBytes::from_static_str("SCRAM-SHA-256"),
                StrBytes::from_static_str("OAUTHBEARER"),
            ];
            encode(api_key, version, &header, &r)
        }
        ApiKey::SaslAuthenticate => {
            let req =
                SaslAuthenticateRequest::decode(&mut buf, version).expect("sasl authenticate");
            let mut r = SaslAuthenticateResponse::default();
            r.error_code = fault.unwrap_or(0);
            if r.error_code == 0 {
                match world.sasl_mechanism.as_deref() {
                    Some("PLAIN") => {
                        if req.auth_bytes.as_ref() != b"\0alice\0secret" {
                            r.error_code = 58; // SASL_AUTHENTICATION_FAILED
                        }
                    }
                    Some("SCRAM-SHA-256") => {
                        let text = std::str::from_utf8(&req.auth_bytes).expect("utf8 scram");
                        if world.scram_client_first_bare.is_none() {
                            let bare = text.strip_prefix("n,,").expect("gs2 header");
                            let client_nonce = bare
                                .split(',')
                                .find_map(|p| p.strip_prefix("r="))
                                .expect("client nonce");
                            let server_first =
                                format!("r={client_nonce}simserver,s=c2FsdA==,i=4096");
                            world.scram_client_first_bare = Some(bare.to_owned());
                            world.scram_server_first = Some(server_first.clone());
                            r.auth_bytes = Bytes::from(server_first.into_bytes());
                        } else {
                            let bare = world.scram_client_first_bare.take().expect("bare");
                            let server_first = world.scram_server_first.take().expect("first");
                            let final_without_proof = text.rsplit_once(",p=").expect("proof").0;
                            let auth_msg = format!("{bare},{server_first},{final_without_proof}");
                            let sig = scram_sha256_server_sig(b"secret", b"salt", 4096, &auth_msg);
                            r.auth_bytes = Bytes::from(format!("v={sig}").into_bytes());
                        }
                    }
                    Some("OAUTHBEARER") => {
                        world.journal.oauth_auth_bytes.push(req.auth_bytes.clone());
                        if req.auth_bytes.as_ref() == b"\x01" {
                            // Client acknowledged RFC 7628 error challenge; terminate auth.
                            r.error_code = 58;
                        } else if let Some(challenge) = &world.oauth_error_challenge {
                            r.auth_bytes = Bytes::from(challenge.clone().into_bytes());
                        } else if !req.auth_bytes.starts_with(b"n,,\x01auth=Bearer ") {
                            r.error_code = 58;
                        } else {
                            r.session_lifetime_ms = world.sasl_session_lifetime_ms;
                        }
                    }
                    _ => r.error_code = 58,
                }
            }
            encode(api_key, version, &header, &r)
        }
        ApiKey::ListOffsets => {
            let req = ListOffsetsRequest::decode(&mut buf, version).expect("list offsets");
            let mut r = ListOffsetsResponse::default();
            r.topics = req
                .topics
                .iter()
                .map(|t| {
                    let mut topic = list_offsets_response::ListOffsetsTopicResponse::default();
                    topic.name = t.name.clone();
                    topic.partitions = t
                        .partitions
                        .iter()
                        .map(|p| {
                            let mut part =
                                list_offsets_response::ListOffsetsPartitionResponse::default();
                            part.partition_index = p.partition_index;
                            part.error_code = fault.unwrap_or(0);
                            part.offset = 0;
                            part
                        })
                        .collect();
                    topic
                })
                .collect();
            encode(api_key, version, &header, &r)
        }
        ApiKey::GetTelemetrySubscriptions => {
            let req = GetTelemetrySubscriptionsRequest::decode(&mut buf, version)
                .expect("get telemetry subscriptions");
            let cid = if !req.client_instance_id.is_nil() {
                req.client_instance_id
            } else {
                *world
                    .telemetry_client_id
                    .get_or_insert_with(|| uuid::Uuid::from_u128(0x0102_0304_0506_4708_890a_0b0c_0d0e_0f10))
            };
            let mut r = GetTelemetrySubscriptionsResponse::default();
            r.error_code = fault.unwrap_or(0);
            r.client_instance_id = cid;
            if let Some(ref sub) = world.telemetry_sub {
                r.subscription_id = sub.subscription_id;
                r.requested_metrics = sub
                    .requested_metrics
                    .iter()
                    .map(|m| StrBytes::from_string(m.clone()))
                    .collect();
                r.accepted_compression_types = sub.accepted_codecs.clone();
                r.push_interval_ms = 100;
                r.telemetry_max_bytes = sub.max_bytes;
                r.delta_temporality = sub.delta_temporality;
            }
            encode(api_key, version, &header, &r)
        }
        ApiKey::PushTelemetry => {
            let req = PushTelemetryRequest::decode(&mut buf, version).expect("push telemetry");
            world.journal.telemetry_pushes.push(TelemetryPushRecord {
                client_instance_id: req.client_instance_id,
                subscription_id: req.subscription_id,
                terminating: req.terminating,
                compression_type: req.compression_type,
                metrics: req.metrics,
            });
            let mut r = PushTelemetryResponse::default();
            let active_sub_id = world
                .telemetry_sub
                .as_ref()
                .map(|t| t.subscription_id)
                .unwrap_or(0);
            if let Some(code) = fault {
                r.error_code = code;
                if code == 89 {
                    r.throttle_time_ms = 250;
                }
            } else if req.subscription_id != active_sub_id {
                r.error_code = 117; // UNKNOWN_SUBSCRIPTION_ID
            }
            encode(api_key, version, &header, &r)
        }
        other => panic!("the simulator was not taught {other:?}"),
    };
    Answer::Bytes(body)
}

fn metadata_response(world: &World, req: &MetadataRequest, fault: Option<i16>) -> MetadataResponse {
    let mut broker1 = metadata_response::MetadataResponseBroker::default();
    broker1.node_id = BrokerId(1);
    broker1.host = StrBytes::from_static_str("broker-1");
    broker1.port = 9092;

    let mut brokers = vec![broker1];
    if world.partition_leaders.contains(&2)
        || world.coordinator_node == Some(2)
        || world.controller_node == Some(2)
    {
        let mut broker2 = metadata_response::MetadataResponseBroker::default();
        broker2.node_id = BrokerId(2);
        broker2.host = StrBytes::from_static_str("broker-2");
        broker2.port = 9092;
        brokers.push(broker2);
    }

    let name = req
        .topics
        .as_ref()
        .and_then(|t| t.first())
        .and_then(|t| t.name.clone())
        .unwrap_or(TopicName(StrBytes::from_static_str("t")));

    // Four partitions, all led by broker 1 unless overridden in `partition_leaders`.
    let partitions = (0..4)
        .map(|index| {
            let mut partition = metadata_response::MetadataResponsePartition::default();
            partition.partition_index = index;
            let leader = world
                .partition_leaders
                .get(index as usize)
                .copied()
                .unwrap_or(1);
            partition.leader_id = BrokerId(leader);
            partition
        })
        .collect();

    let mut topic = metadata_response::MetadataResponseTopic::default();
    topic.topic_id = if name.0.as_str() == "t" {
        SIM_TOPIC_T_UUID
    } else {
        uuid::Uuid::nil()
    };
    topic.name = Some(name);
    topic.error_code = fault.unwrap_or(0);
    topic.partitions = if fault.is_some() {
        Vec::new()
    } else {
        partitions
    };

    let mut r = MetadataResponse::default();
    r.controller_id = BrokerId(world.controller_node.unwrap_or(1));
    r.brokers = brokers;
    r.topics = vec![topic];
    r
}

/// The interesting one: record what was accepted, so a test can prove a retry
/// did **not** write twice.
fn produce_response(
    world: &mut World,
    req: &ProduceRequest,
    fault: Option<i16>,
) -> ProduceResponse {
    let code = fault.unwrap_or(0);

    world.journal.produce_widths.push(
        req.topic_data
            .iter()
            .map(|t| t.partition_data.len())
            .sum::<usize>(),
    );

    if world.omit_produce_partition {
        world.omit_produce_partition = false;
        let mut topic_response = produce_response::TopicProduceResponse::default();
        topic_response.name = TopicName(StrBytes::from_static_str("t"));
        let mut r = ProduceResponse::default();
        r.responses = vec![topic_response];
        return r;
    }

    let persist_err = match world.persist_then_error {
        Some((err_code, rem)) if rem > 0 && code == 0 => {
            world.persist_then_error = if rem == 1 {
                None
            } else {
                Some((err_code, rem - 1))
            };
            Some(err_code)
        }
        _ => None,
    };

    // **One response entry per partition in the request.** A broker answers
    // every partition it was asked about, and a client that batches depends on
    // that to know which ones landed.
    let mut topic_responses = Vec::new();
    for topic in &req.topic_data {
        let mut partition_responses = Vec::new();
        for partition in &topic.partition_data {
            let mut response = produce_response::PartitionProduceResponse::default();
            response.index = partition.index;
            response.error_code = code;

            if code == 0 {
                if let Some(records) = partition.records.clone() {
                    let raw_records = records.clone();
                    let mut bytes = records;
                    let set = kafka_protocol::records::RecordBatchDecoder::decode(&mut bytes)
                        .expect("decode produced batch");
                    let lean_batches = barnabas_core::records::decode_lean(&raw_records)
                        .expect("decode lean batches for headers")
                        .expect("magic-2 batch");
                    let record_headers: Vec<Vec<(Bytes, Option<Bytes>)>> = lean_batches
                        .iter()
                        .flat_map(|b| {
                            b.records
                                .iter()
                                .map(|r| b.headers(r).expect("decode record headers"))
                        })
                        .collect();
                    let base_sequence = set.records.first().map_or(-1, |r| r.sequence);
                    let count = set.records.len() as i32;

                    // **Real Apache Kafka 3.9+ `ProducerStateManager` check**:
                    // When a partition has no `ProducerStateEntry` yet, Kafka
                    // accepts any non-negative initial `baseSequence` and
                    // creates the entry from it; once an entry exists, strict
                    // sequence continuity + 5-batch dedup window apply.
                    let window = world.dedup_window.entry(partition.index).or_default();
                    if let Some(&(_, _, prev_offset)) = window
                        .iter()
                        .find(|&&(b, c, _)| b == base_sequence && c == count)
                    {
                        response.error_code = 46;
                        response.base_offset = prev_offset;
                    } else if let Some(expected) = world.expected_sequence.get_mut(&partition.index)
                    {
                        if base_sequence != *expected {
                            response.error_code = if base_sequence < *expected { 46 } else { 45 };
                        } else {
                            *expected = barnabas_core::producer::next_seq(*expected, count);
                            let assigned_offset = world.next_offset;
                            world.next_offset += set.records.len() as i64;
                            if window.len() == 5 {
                                window.pop_front();
                            }
                            window.push_back((base_sequence, count, assigned_offset));
                            world.journal.produced.push((
                                partition.index,
                                base_sequence,
                                set.records.len(),
                            ));
                            world.journal.produced_headers.extend(record_headers);
                            response.base_offset = assigned_offset;
                            if let Some(err_code) = persist_err {
                                response.error_code = err_code;
                            }
                        }
                    } else if base_sequence < 0 {
                        response.error_code = 45;
                    } else {
                        world.expected_sequence.insert(
                            partition.index,
                            barnabas_core::producer::next_seq(base_sequence, count),
                        );
                        let assigned_offset = world.next_offset;
                        world.next_offset += set.records.len() as i64;
                        if window.len() == 5 {
                            window.pop_front();
                        }
                        window.push_back((base_sequence, count, assigned_offset));
                        world.journal.produced.push((
                            partition.index,
                            base_sequence,
                            set.records.len(),
                        ));
                        world.journal.produced_headers.extend(record_headers);
                        response.base_offset = assigned_offset;
                        if let Some(err_code) = persist_err {
                            response.error_code = err_code;
                        }
                    }
                }
            }
            partition_responses.push(response);
        }
        let mut topic_response = produce_response::TopicProduceResponse::default();
        topic_response.name = topic.name.clone();
        topic_response.partition_responses = partition_responses;
        topic_responses.push(topic_response);
    }

    let mut r = ProduceResponse::default();
    r.responses = topic_responses;
    r
}

fn encode<R: Encodable>(
    api_key: ApiKey,
    version: i16,
    header: &RequestHeader,
    resp: &R,
) -> Vec<u8> {
    let mut out = BytesMut::new();
    let mut response_header = ResponseHeader::default();
    response_header.correlation_id = header.correlation_id;
    response_header
        .encode(&mut out, api_key.response_header_version(version))
        .expect("encode response header");
    resp.encode(&mut out, version).expect("encode response");

    let mut framed = Vec::with_capacity(out.len() + 4);
    framed.extend_from_slice(
        &i32::try_from(out.len())
            .expect("response fits")
            .to_be_bytes(),
    );
    framed.extend_from_slice(&out);
    framed
}

/// Drive a future to completion with no runtime at all.
///
/// Every future here is IO-free — the simulator answers inline — so there is
/// nothing to wait on and a plain block-on suffices.
pub fn drive<F: std::future::Future>(fut: F) -> F::Output {
    futures_lite::future::block_on(fut)
}

fn scram_sha256_server_sig(
    password: &[u8],
    salt: &[u8],
    iterations: u32,
    auth_msg: &str,
) -> String {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;

    fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
        let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("hmac key");
        mac.update(data);
        mac.finalize().into_bytes().to_vec()
    }

    let mut block = salt.to_vec();
    block.extend_from_slice(&1u32.to_be_bytes());
    let mut prev = hmac_sha256(password, &block);
    let mut salted = prev.clone();
    for _ in 1..iterations {
        prev = hmac_sha256(password, &prev);
        for (a, b) in salted.iter_mut().zip(prev.iter()) {
            *a ^= b;
        }
    }
    let server_key = hmac_sha256(&salted, b"Server Key");
    let sig = hmac_sha256(&server_key, auth_msg.as_bytes());

    const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in sig.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        out.push(B64[(n >> 18) as usize & 63] as char);
        out.push(B64[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            B64[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            B64[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}
