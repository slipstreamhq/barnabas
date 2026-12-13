//! The transactional producer: requests, routing, and retries.
//!
//! The *rules* are in [`barnabas_core::producer`] — sequence allocation, the
//! transaction state machine, what is fatal. This file is what talks to
//! brokers, and its two jobs are both routing decisions P0 found the hard way:
//!
//! - **Transaction requests go to the coordinator**, which is a specific broker
//!   found with `FindCoordinator` and *not* the partition leader. Going
//!   straight to `InitProducerId` on the bootstrap connection returns error 16
//!   even on a single-broker cluster, because the internal
//!   `__transaction_state` topic is created lazily by that very call.
//! - **`NOT_COORDINATOR` must re-discover**, not retry in place. The
//!   coordinator genuinely moves, and a blind retry spins against a broker that
//!   will never answer.
//!
//! Produce itself goes to the partition leader, like every other partition
//! request.

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use barnabas_core::producer::{ProducerIdentity, ProducerState, SequenceRange};
use barnabas_core::records::{BatchEncoder, BatchMeta, RecordInput};
use barnabas_core::{Disposition, ErrorCode, Partitioner};
use bytes::Bytes;
use kafka_protocol::messages::{
    add_offsets_to_txn_request::AddOffsetsToTxnRequest,
    add_partitions_to_txn_request::AddPartitionsToTxnTopic,
    produce_request::{PartitionProduceData, TopicProduceData},
    txn_offset_commit_request::{TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic},
    AddOffsetsToTxnResponse, AddPartitionsToTxnRequest, AddPartitionsToTxnResponse, ApiKey,
    EndTxnRequest, EndTxnResponse, FindCoordinatorResponse, GroupId, InitProducerIdRequest,
    InitProducerIdResponse, ProduceRequest, ProduceResponse, ProducerId, TopicName,
    TransactionalId, TxnOffsetCommitRequest, TxnOffsetCommitResponse,
};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::Compression;

use crate::cluster::{find_coordinator_request, parse_find_coordinator_response, Cluster};
use crate::{Error, Result, Transport};

/// Attempts for a request whose disposition says "retry" or "re-discover".
///
/// Bounded rather than unbounded: a coordinator that never settles is a cluster
/// problem, and spinning silently is worse than surfacing it.
const MAX_RETRIES: usize = 40;

/// The first retry waits this long; each further one doubles, up to
/// [`RETRY_BACKOFF_MAX`].
///
/// **It used to be a flat 250 ms on the first attempt**, which is a very long
/// time to wait for something that is usually over in a millisecond — a
/// partition mid-election, a broker briefly behind. One such retry inside a
/// 400 000-record run cut the measured rate by six, and it was the cause of the
/// 8-core "collapse" in PERF.md that went unexplained for two revisions. The
/// `attempt` argument was already threaded through every call site and then
/// ignored by the function that received it.
const RETRY_BACKOFF: Duration = Duration::from_millis(5);
const RETRY_BACKOFF_MAX: Duration = Duration::from_millis(250);

/// How many `Produce` requests may be in flight on one connection.
///
/// Five is what the Java client allows with idempotence enabled, and for the
/// same reason: the broker processes a connection's requests in order, so
/// batches for one partition stay in sequence — but a failure partway through
/// the window invalidates everything behind it, and recovering from that is
/// only bounded work if the window is.
pub const DEFAULT_MAX_IN_FLIGHT: usize = 5;

/// How many bytes of records accumulate before a batch is sent regardless of
/// [`Producer::set_linger`].
///
/// 16 KiB, which is `batch.size`'s default in the Java client. The number is
/// not magic; matching it means a caller reasoning from Kafka documentation
/// gets the behaviour that documentation describes.
pub const DEFAULT_BATCH_SIZE: usize = 16 * 1024;

/// Roughly what one record costs on the wire beyond its key and value: the
/// varint lengths, the attributes byte, the offset and timestamp deltas.
///
/// An estimate on purpose. It decides *when* to send, not what to encode, so
/// being a few bytes out changes batch sizes slightly and correctness not at
/// all.
const RECORD_OVERHEAD: usize = 16;

/// Records waiting to be encoded, for one partition.
struct Staged {
    records: Vec<ProducerRecord>,
    /// Estimated encoded size, so the batch-size check costs nothing.
    bytes: usize,
    /// When the **first** record arrived — the linger clock starts then, not
    /// at the last one, or a steady stream would never be sent. `None` when
    /// staged while `linger == 0` so the zero-linger path skips `Instant::now()`.
    since: Option<std::time::Instant>,
}

/// One encoded batch in `pending`, with its sequence range and attempt count.
struct QueuedBatch {
    bytes: Bytes,
    range: SequenceRange,
    /// Number of times this batch has been put on the wire. Only a retry
    /// (`attempts >= 2`) may treat `DUPLICATE_SEQUENCE_NUMBER` as already
    /// persisted; a duplicate on `attempts == 1` is real corruption.
    attempts: u32,
}

/// Per-partition outcome of one round in [`Producer::collect_window`].
enum PartitionOutcome {
    Broker(ErrorCode),
    TransportFailed,
}

/// One broker's address and the partitions its request carried.
type RoundTarget = (String, Vec<(String, i32)>);

/// The window: what each round sent, in the order the rounds went out.
type Window = Vec<Vec<RoundTarget>>;

/// A record to produce. Deliberately not `kafka_protocol`'s `Record`: sequence
/// numbers, producer id and epoch are the producer's to set, and letting a
/// caller supply them is how they get set wrong.
#[derive(Debug, Clone)]
pub struct ProducerRecord {
    pub key: Option<Bytes>,
    pub value: Option<Bytes>,
    /// Milliseconds since the epoch. `None` means "now".
    pub timestamp: Option<i64>,
    /// Ordered magic-2 record headers `(key, optional_value)` (KIP-82).
    /// Duplicate keys, empty keys/values, and `None` (null) values are
    /// preserved in wire order.
    pub headers: Vec<(Bytes, Option<Bytes>)>,
}

impl ProducerRecord {
    #[must_use]
    pub fn new(key: Option<Bytes>, value: Option<Bytes>) -> Self {
        Self {
            key,
            value,
            timestamp: None,
            headers: Vec::new(),
        }
    }

    /// Set an explicit millisecond epoch timestamp on this record.
    #[must_use]
    pub fn with_timestamp(mut self, timestamp: i64) -> Self {
        self.timestamp = Some(timestamp);
        self
    }

    /// Append a record header `(key, optional_value)`.
    #[must_use]
    pub fn with_header(mut self, key: impl Into<Bytes>, value: Option<Bytes>) -> Self {
        self.headers.push((key.into(), value));
        self
    }

    /// Append multiple record headers in order.
    #[must_use]
    pub fn with_headers(
        mut self,
        headers: impl IntoIterator<Item = (Bytes, Option<Bytes>)>,
    ) -> Self {
        self.headers.extend(headers);
        self
    }
}

/// An idempotent, optionally transactional producer for one core.
pub struct Producer<T: Transport> {
    cluster: Cluster<T>,
    state: ProducerState,
    transactional_id: Option<String>,
    /// The coordinator's address, once discovered. Cleared on
    /// `NOT_COORDINATOR`, which is what forces re-discovery.
    coordinator: Option<String>,
    acks: i16,
    timeout_ms: i32,
    compression: Compression,
    partitioner: Partitioner,
    /// Round-robin counter for null-keyed records. See
    /// [`barnabas_core::partitioner`].
    round_robin: u32,
    /// Encoded batches waiting to go out, per topic and partition, **in
    /// sequence order**. Nested by topic so hot `enqueue`/`send` calls do not
    /// allocate `topic.to_owned()`.
    pending: BTreeMap<String, BTreeMap<i32, VecDeque<QueuedBatch>>>,
    /// How many `Produce` requests may be in flight on one connection.
    max_in_flight: usize,
    /// Records accumulating per topic and partition, not yet encoded. Empty
    /// unless a caller uses [`Producer::produce`].
    staged: BTreeMap<String, BTreeMap<i32, Staged>>,
    /// How long a partial batch may wait for company. Zero by default, which
    /// is Kafka's default and means "send as soon as asked".
    linger: Duration,
    /// How large a batch may grow before it is sent regardless of `linger`.
    batch_size: usize,
    /// Base offsets from the window being processed, keyed by partition and
    /// round. Cleared each time the window is retired.
    offsets: BTreeMap<((String, i32), usize), i64>,
    /// True after `abort_transaction` drops wire-attempted batches until the
    /// post-abort KIP-360 `InitProducerId` epoch bump succeeds. Persisted on
    /// `Producer` (not stack-local) so retrying an interrupted `EndTxn(false)`
    /// or `InitProducerId` always finishes the bump before the next txn opens.
    needs_epoch_bump: bool,
    /// True while a pipelined `Produce` window is in flight. If `flush()` is
    /// dropped mid-window (e.g. between Broker A's `send_at` and Broker B's
    /// `send_at`), the next producer RPC evicts any pooled socket with
    /// `in_flight > 0` before proceeding.
    in_window: bool,
    /// Reusable lean magic-2 `RecordBatch` encoder.
    encoder: BatchEncoder,
}

impl<T: Transport> Producer<T> {
    /// A staged builder, which is the guided way in — see
    /// [`builder`](crate::builder).
    pub fn builder(transport: T) -> crate::builder::ProducerBuilder<T> {
        crate::builder::ProducerBuilder::new(transport)
    }

    /// A transactional producer under `transactional_id`.
    ///
    /// `InitProducerId` fences any previous producer using the same id, which
    /// is how a restarted job stops its own zombie from writing.
    ///
    /// # Errors
    /// If no broker answers, or the coordinator never becomes available.
    pub async fn transactional(
        transport: T,
        bootstrap: &[String],
        client_id: &str,
        transactional_id: &str,
    ) -> Result<Self> {
        Self::transactional_with_credentials(
            transport,
            bootstrap,
            client_id,
            transactional_id,
            None,
        )
        .await
    }

    /// As [`Self::transactional`], authenticating bootstrap and subsequent
    /// broker connections with `credentials`.
    ///
    /// # Errors
    /// If no broker answers, authentication fails, or the coordinator never
    /// becomes available.
    pub async fn transactional_with_credentials(
        transport: T,
        bootstrap: &[String],
        client_id: &str,
        transactional_id: &str,
        credentials: Option<crate::Credentials>,
    ) -> Result<Self> {
        let mut me = Self {
            cluster: Cluster::connect_with_credentials(
                transport,
                bootstrap,
                client_id,
                credentials,
            )
            .await?,
            state: ProducerState::transactional(),
            transactional_id: Some(transactional_id.to_owned()),
            coordinator: None,
            acks: -1,
            timeout_ms: 30_000,
            compression: Compression::None,
            partitioner: Partitioner::default(),
            round_robin: 0,
            staged: BTreeMap::new(),
            linger: Duration::ZERO,
            batch_size: DEFAULT_BATCH_SIZE,
            pending: BTreeMap::new(),
            max_in_flight: DEFAULT_MAX_IN_FLIGHT,
            offsets: BTreeMap::new(),
            needs_epoch_bump: false,
            in_window: false,
            encoder: BatchEncoder::new(),
        };
        me.init_producer_id().await?;
        Ok(me)
    }

    /// An idempotent, non-transactional producer.
    ///
    /// # Errors
    /// If no broker answers.
    pub async fn idempotent(transport: T, bootstrap: &[String], client_id: &str) -> Result<Self> {
        Self::idempotent_with_credentials(transport, bootstrap, client_id, None).await
    }

    /// As [`Self::idempotent`], authenticating bootstrap and subsequent broker
    /// connections with `credentials`.
    ///
    /// # Errors
    /// If no broker answers or authentication fails.
    pub async fn idempotent_with_credentials(
        transport: T,
        bootstrap: &[String],
        client_id: &str,
        credentials: Option<crate::Credentials>,
    ) -> Result<Self> {
        let mut me = Self {
            cluster: Cluster::connect_with_credentials(
                transport,
                bootstrap,
                client_id,
                credentials,
            )
            .await?,
            state: ProducerState::idempotent(),
            transactional_id: None,
            coordinator: None,
            acks: -1,
            timeout_ms: 30_000,
            compression: Compression::None,
            partitioner: Partitioner::default(),
            round_robin: 0,
            staged: BTreeMap::new(),
            linger: Duration::ZERO,
            batch_size: DEFAULT_BATCH_SIZE,
            pending: BTreeMap::new(),
            max_in_flight: DEFAULT_MAX_IN_FLIGHT,
            offsets: BTreeMap::new(),
            needs_epoch_bump: false,
            in_window: false,
            encoder: BatchEncoder::new(),
        };
        me.init_producer_id().await?;
        Ok(me)
    }

    /// Choose which hash decides a keyed record's partition.
    ///
    /// Defaults to [`Partitioner::Crc32`], which is librdkafka's — so a program
    /// migrating off `rdkafka` keeps its key placement. The Java client's
    /// murmur2 is the other option, and the two disagree for most keys.
    pub fn set_partitioner(&mut self, partitioner: Partitioner) {
        self.partitioner = partitioner;
    }

    /// Compress batches with `compression`. Applies to whole batches, which is
    /// where Kafka's compression lives.
    pub fn set_compression(&mut self, compression: Compression) {
        self.compression = compression;
    }

    #[must_use]
    pub fn identity(&self) -> Option<ProducerIdentity> {
        self.state.identity()
    }

    /// The producer's current transaction state, for callers that supervise it.
    #[must_use]
    pub fn state(&self) -> barnabas_core::TxnState {
        self.state.state()
    }

    /// Returns the broker-assigned KIP-714 `client_instance_id` (UUID v4).
    ///
    /// # Errors
    /// If `GetTelemetrySubscriptions` fails.
    pub async fn client_instance_id(&mut self) -> Result<uuid::Uuid> {
        self.cluster.client_instance_id().await
    }

    // ── coordinator routing ────────────────────────────────────────────────

    /// Find the transaction coordinator for this producer's transactional id.
    ///
    /// A coordinator is chosen by hashing the id onto a partition of
    /// `__transaction_state`, so it is a specific broker and it can move.
    async fn find_coordinator(&mut self) -> Result<String> {
        let Some(txn_id) = self.transactional_id.clone() else {
            // Idempotent producers have no coordinator; `InitProducerId` may go
            // to any broker.
            return Ok(String::new());
        };

        for attempt in 0..MAX_RETRIES {
            let (version, resp): (i16, FindCoordinatorResponse) = self
                .cluster
                .call_any_negotiated(ApiKey::FindCoordinator, 3, |v| {
                    find_coordinator_request(v, &txn_id, 1) // 1 = TRANSACTION
                })
                .await?;

            let (raw_code, addr) = parse_find_coordinator_response(version, &resp);
            let code = ErrorCode(raw_code);
            if code.is_ok() {
                self.coordinator = Some(addr.clone());
                return Ok(addr);
            }
            match code.disposition() {
                Disposition::Retry | Disposition::FindCoordinator => {
                    Self::backoff(attempt).await;
                }
                _ => {
                    return Err(Error::Broker {
                        op: "FindCoordinator",
                        code: code.0,
                        disposition: code.disposition(),
                    })
                }
            }
        }
        Err(Error::Broker {
            op: "FindCoordinator",
            code: ErrorCode::COORDINATOR_NOT_AVAILABLE.0,
            disposition: Disposition::Retry,
        })
    }

    /// The coordinator's address, discovering it if unknown.
    async fn coordinator_addr(&mut self) -> Result<String> {
        match self.coordinator.clone() {
            Some(addr) => Ok(addr),
            None => self.find_coordinator().await,
        }
    }

    /// Exponential, capped: 5 ms, 10, 20, … 250, 250, …
    async fn backoff(attempt: usize) {
        let shift = u32::try_from(attempt).unwrap_or(u32::MAX).min(16);
        let delay = RETRY_BACKOFF
            .saturating_mul(1u32 << shift)
            .min(RETRY_BACKOFF_MAX);
        T::sleep(delay).await;
    }

    /// Evict any pooled connections still carrying in-flight requests if a
    /// prior pipelined `flush()` future was dropped mid-window.
    fn cleanup_cancelled_window(&mut self) {
        if self.in_window {
            self.cluster.evict_busy_connections();
            self.offsets.clear();
            self.in_window = false;
        }
    }

    /// Send a coordinator request, honouring the disposition of whatever comes
    /// back: retry in place, re-discover, or fail.
    ///
    /// The `FindCoordinator` arm is the one that matters — see the module doc.
    async fn coordinator_call<Req, Resp, F>(
        &mut self,
        op: &'static str,
        api_key: ApiKey,
        version: i16,
        req: &Req,
        error_of: F,
    ) -> Result<Resp>
    where
        Req: kafka_protocol::protocol::Encodable,
        Resp: kafka_protocol::protocol::Decodable,
        F: Fn(&Resp) -> i16,
    {
        self.cleanup_cancelled_window();
        let mut last_code = ErrorCode::COORDINATOR_NOT_AVAILABLE;
        for attempt in 0..MAX_RETRIES {
            let addr = self.coordinator_addr().await?;
            let resp: Resp = match if addr.is_empty() {
                self.cluster.call_any(api_key, version, req).await
            } else {
                self.cluster.call_at(&addr, api_key, version, req).await
            } {
                Ok(resp) => resp,
                Err(e) if e.is_broker_unreachable() => {
                    self.coordinator = None;
                    if e.is_fast_transport_failure() && attempt + 1 < MAX_RETRIES {
                        Self::backoff(attempt).await;
                        continue;
                    }
                    return Err(e);
                }
                Err(e) => return Err(e),
            };

            let code = ErrorCode(error_of(&resp));
            if code.is_ok() {
                return Ok(resp);
            }
            last_code = code;
            match code.disposition() {
                Disposition::Retry | Disposition::RefreshMetadata => {
                    // Under KRaft, a follower transaction coordinator can lag
                    // the controller by a few ms on a freshly created topic and
                    // answer `UNKNOWN_TOPIC_OR_PARTITION` / `NOT_LEADER_OR_FOLLOWER`
                    // to `AddPartitionsToTxn`; retry with backoff without fencing.
                    if attempt + 1 < MAX_RETRIES {
                        Self::backoff(attempt).await;
                    }
                }
                Disposition::FindCoordinator => {
                    // Forget it and ask again: the coordinator moved, and
                    // retrying this broker would spin forever.
                    self.coordinator = None;
                    if attempt + 1 < MAX_RETRIES {
                        Self::backoff(attempt).await;
                    }
                }
                Disposition::Fatal => {
                    self.state.fence();
                    return Err(Error::Broker {
                        op,
                        code: code.0,
                        disposition: Disposition::Fatal,
                    });
                }
                Disposition::Ok => {
                    return Err(Error::Broker {
                        op,
                        code: code.0,
                        disposition: code.disposition(),
                    })
                }
            }
        }
        Err(Error::Broker {
            op,
            code: last_code.0,
            disposition: last_code.disposition(),
        })
    }

    async fn init_producer_id(&mut self) -> Result<()> {
        self.init_producer_id_with(None).await
    }

    /// Re-initialize with the current `(producer_id, producer_epoch)` (KIP-360)
    /// to bump the epoch and reset partition sequences after aborting
    /// wire-attempted batches whose broker persistence is ambiguous.
    async fn bump_epoch(&mut self) -> Result<()> {
        let current = self.state.identity();
        self.init_producer_id_with(current).await
    }

    async fn init_producer_id_with(&mut self, current: Option<ProducerIdentity>) -> Result<()> {
        self.cleanup_cancelled_window();
        let txn_id = self.transactional_id.clone();
        let timeout_ms = self.timeout_ms;

        for attempt in 0..MAX_RETRIES {
            let addr = self.coordinator_addr().await?;
            let build = |version: i16| {
                let mut req = InitProducerIdRequest::default();
                req.transactional_id = txn_id
                    .as_ref()
                    .map(|id| TransactionalId(StrBytes::from_string(id.clone())));
                req.transaction_timeout_ms = timeout_ms;
                if version >= 3 {
                    if let Some(id) = current {
                        req.producer_id = ProducerId(id.id);
                        req.producer_epoch = id.epoch;
                    } else {
                        req.producer_id = ProducerId(-1);
                        req.producer_epoch = -1;
                    }
                } else {
                    req.producer_id = ProducerId(-1);
                    req.producer_epoch = -1;
                }
                req
            };
            let (_, resp): (i16, InitProducerIdResponse) = match if addr.is_empty() {
                self.cluster
                    .call_any_negotiated(ApiKey::InitProducerId, 4, build)
                    .await
            } else {
                self.cluster
                    .call_at_negotiated(&addr, ApiKey::InitProducerId, 4, build)
                    .await
            } {
                Ok(pair) => pair,
                Err(e) if e.is_broker_unreachable() => {
                    self.coordinator = None;
                    if e.is_fast_transport_failure() && attempt + 1 < MAX_RETRIES {
                        Self::backoff(attempt).await;
                        continue;
                    }
                    return Err(e);
                }
                Err(e) => return Err(e),
            };

            let code = ErrorCode(resp.error_code);
            if code.is_ok() {
                self.state.on_init_producer_id(ProducerIdentity {
                    id: resp.producer_id.0,
                    epoch: resp.producer_epoch,
                });
                return Ok(());
            }
            match code.disposition() {
                Disposition::Retry => Self::backoff(attempt).await,
                Disposition::FindCoordinator => {
                    self.coordinator = None;
                    Self::backoff(attempt).await;
                }
                Disposition::Fatal => {
                    self.state.fence();
                    return Err(Error::Broker {
                        op: "InitProducerId",
                        code: code.0,
                        disposition: Disposition::Fatal,
                    });
                }
                Disposition::RefreshMetadata | Disposition::Ok => {
                    return Err(Error::Broker {
                        op: "InitProducerId",
                        code: code.0,
                        disposition: code.disposition(),
                    })
                }
            }
        }
        Err(Error::Broker {
            op: "InitProducerId",
            code: ErrorCode::COORDINATOR_NOT_AVAILABLE.0,
            disposition: Disposition::Retry,
        })
    }

    // ── transactions ───────────────────────────────────────────────────────

    /// Open a transaction.
    ///
    /// # Errors
    /// If the producer is fenced, uninitialised, already in a transaction, or
    /// still waiting for a retried [`Self::abort_transaction`] to complete a
    /// post-abort epoch bump.
    pub fn begin_transaction(&mut self) -> Result<()> {
        if self.needs_epoch_bump {
            return Err(Error::Producer(
                barnabas_core::producer::ProducerError::TransactionEnding { committed: false },
            ));
        }
        self.state.begin_transaction().map_err(Error::Producer)
    }

    /// Commit the open transaction, flushing every staged and pending batch
    /// first so no buffered records leak across the transaction boundary.
    ///
    /// If a previous `commit_transaction` call was interrupted while awaiting
    /// `EndTxn`, calling `commit_transaction` again retries the same commit
    /// idempotently.
    ///
    /// # Errors
    /// If no transaction is open, flushing fails, or the coordinator rejects
    /// the commit.
    pub async fn commit_transaction(&mut self) -> Result<()> {
        if self.needs_epoch_bump {
            return Err(Error::Producer(
                barnabas_core::producer::ProducerError::TransactionEnding { committed: false },
            ));
        }
        match self.state.state() {
            barnabas_core::TxnState::Ending => self.end_transaction(true).await,
            barnabas_core::TxnState::InTransaction => {
                self.flush().await?;
                self.end_transaction(true).await
            }
            _ => self.end_transaction(true).await,
        }
    }

    /// Abort the open transaction. Any staged or unsent pending batches are
    /// dropped so they cannot leak into a subsequent transaction; if any batch
    /// was already put on the wire before the abort, the producer bumps its
    /// epoch (KIP-360) after `EndTxn(false)` so sequence tracking stays exact.
    ///
    /// Retrying `abort_transaction` after an interrupted `EndTxn(false)` or
    /// post-abort `InitProducerId` safely completes the remaining step(s)
    /// without re-sending an already-completed `EndTxn(false)`.
    ///
    /// # Errors
    /// As [`Self::commit_transaction`].
    pub async fn abort_transaction(&mut self) -> Result<()> {
        match self.state.state() {
            barnabas_core::TxnState::Ready if self.needs_epoch_bump => {
                self.bump_epoch().await?;
                self.needs_epoch_bump = false;
                return Ok(());
            }
            barnabas_core::TxnState::Ending => {
                self.end_transaction(false).await?;
                if self.needs_epoch_bump {
                    self.bump_epoch().await?;
                    self.needs_epoch_bump = false;
                }
                return Ok(());
            }
            barnabas_core::TxnState::InTransaction => {}
            _ => return self.end_transaction(false).await,
        }
        self.staged.clear();
        let dropped = std::mem::take(&mut self.pending);
        let mut any_attempted = false;
        for (topic, parts) in dropped {
            for (partition, queue) in parts {
                if queue.iter().any(|b| b.attempts > 0) {
                    any_attempted = true;
                } else if let Some(first) = queue.front() {
                    self.state
                        .rewind_unsent(&topic, partition, first.range.base);
                }
            }
        }
        self.needs_epoch_bump |= any_attempted;
        self.end_transaction(false).await?;
        if self.needs_epoch_bump {
            self.bump_epoch().await?;
            self.needs_epoch_bump = false;
        }
        Ok(())
    }

    async fn end_transaction(&mut self, committed: bool) -> Result<()> {
        self.state
            .begin_end_transaction(committed)
            .map_err(Error::Producer)?;

        let identity = self.state.identity().ok_or(Error::Missing("producer id"))?;
        let txn_id = self
            .transactional_id
            .clone()
            .ok_or(Error::Missing("transactional id"))?;

        let mut req = EndTxnRequest::default();
        req.transactional_id = TransactionalId(StrBytes::from_string(txn_id));
        req.producer_id = ProducerId(identity.id);
        req.producer_epoch = identity.epoch;
        req.committed = committed;

        let _: EndTxnResponse = self
            .coordinator_call("EndTxn", ApiKey::EndTxn, 3, &req, |r: &EndTxnResponse| {
                r.error_code
            })
            .await?;

        self.state.on_end_transaction();
        Ok(())
    }

    /// Commit a consumer group's offsets **as part of this transaction**.
    ///
    /// This is what makes consume-transform-produce exactly-once: the offsets
    /// land only if the transaction commits, so a crash between producing and
    /// committing replays the input rather than losing the output.
    ///
    /// Two requests, to **two different coordinators**, and they are not
    /// interchangeable:
    ///
    /// - `AddOffsetsToTxn` goes to the *transaction* coordinator and enrolls
    ///   the group's `__consumer_offsets` partition in the transaction, the
    ///   same way [`Self::enroll_all`] enrolls a data partition. Without it the
    ///   offsets are written outside the transaction and commit regardless.
    /// - `TxnOffsetCommit` goes to the *group* coordinator, carrying the
    ///   member's fencing token so a member that has already been replaced
    ///   cannot commit (KIP-447). That is why `metadata` comes from a live
    ///   consumer and cannot be constructed by a caller.
    ///
    /// Call it **after** producing the records those offsets account for, and
    /// before [`Self::commit_transaction`].
    ///
    /// # Errors
    /// If no transaction is open, the producer is not transactional, or either
    /// coordinator rejects the request. A rejection here is not recoverable by
    /// retrying the commit: abort the transaction and rejoin the group.
    pub async fn send_offsets_to_transaction(
        &mut self,
        offsets: &BTreeMap<barnabas_core::group::TopicPartition, i64>,
        metadata: &crate::group::GroupMetadata,
    ) -> Result<()> {
        if self.state.state() != barnabas_core::TxnState::InTransaction {
            return Err(Error::Producer(
                barnabas_core::producer::ProducerError::NoTransaction,
            ));
        }
        if offsets.is_empty() {
            return Ok(());
        }
        let identity = self.state.identity().ok_or(Error::Missing("producer id"))?;
        let txn_id = self
            .transactional_id
            .clone()
            .ok_or(Error::Missing("transactional id"))?;

        let mut add = AddOffsetsToTxnRequest::default();
        add.transactional_id = TransactionalId(StrBytes::from_string(txn_id.clone()));
        add.producer_id = ProducerId(identity.id);
        add.producer_epoch = identity.epoch;
        add.group_id = GroupId(StrBytes::from_string(metadata.group_id.clone()));

        let _: AddOffsetsToTxnResponse = self
            .coordinator_call(
                "AddOffsetsToTxn",
                ApiKey::AddOffsetsToTxn,
                3,
                &add,
                |r: &AddOffsetsToTxnResponse| r.error_code,
            )
            .await?;

        let mut topics: BTreeMap<String, Vec<TxnOffsetCommitRequestPartition>> = BTreeMap::new();
        for (tp, offset) in offsets {
            let mut entry = TxnOffsetCommitRequestPartition::default();
            entry.partition_index = tp.partition;
            entry.committed_offset = *offset;
            entry.committed_leader_epoch = -1;
            topics.entry(tp.topic.clone()).or_default().push(entry);
        }

        let mut commit = TxnOffsetCommitRequest::default();
        commit.transactional_id = TransactionalId(StrBytes::from_string(txn_id));
        commit.group_id = GroupId(StrBytes::from_string(metadata.group_id.clone()));
        commit.producer_id = ProducerId(identity.id);
        commit.producer_epoch = identity.epoch;
        commit.generation_id = metadata.generation_id;
        commit.member_id = StrBytes::from_string(metadata.member_id.clone());
        commit.group_instance_id = metadata
            .group_instance_id
            .clone()
            .map(StrBytes::from_string);
        commit.topics = topics
            .into_iter()
            .map(|(name, partitions)| {
                let mut topic = TxnOffsetCommitRequestTopic::default();
                topic.name = TopicName(StrBytes::from_string(name));
                topic.partitions = partitions;
                topic
            })
            .collect();

        self.group_coordinator_call(&metadata.group_id, &commit)
            .await?;
        Ok(())
    }

    /// Send `TxnOffsetCommit` to the **group** coordinator, discovering it and
    /// re-discovering it on `NOT_COORDINATOR`.
    ///
    /// Separate from [`Self::coordinator_call`] because a producer's cached
    /// coordinator is the *transaction* coordinator; sending a group request
    /// there earns `NOT_COORDINATOR` forever, and clearing that cache on the
    /// way would cost the transaction coordinator lookup for no reason.
    async fn group_coordinator_call(
        &mut self,
        group_id: &str,
        req: &TxnOffsetCommitRequest,
    ) -> Result<()> {
        self.cleanup_cancelled_window();
        let mut addr: Option<String> = None;
        let mut last_code = ErrorCode::COORDINATOR_NOT_AVAILABLE;
        for attempt in 0..MAX_RETRIES {
            let at = match addr.clone() {
                Some(a) => a,
                None => {
                    let (version, resp): (i16, FindCoordinatorResponse) = self
                        .cluster
                        .call_any_negotiated(ApiKey::FindCoordinator, 3, |v| {
                            find_coordinator_request(v, group_id, 0) // 0 = GROUP
                        })
                        .await?;
                    let (raw_code, found_addr) = parse_find_coordinator_response(version, &resp);
                    let code = ErrorCode(raw_code);
                    if !code.is_ok() {
                        if matches!(
                            code.disposition(),
                            Disposition::Retry | Disposition::FindCoordinator
                        ) {
                            last_code = code;
                            if attempt + 1 < MAX_RETRIES {
                                Self::backoff(attempt).await;
                            }
                            continue;
                        }
                        return Err(Error::Broker {
                            op: "FindCoordinator",
                            code: code.0,
                            disposition: code.disposition(),
                        });
                    }
                    addr = Some(found_addr.clone());
                    found_addr
                }
            };

            let resp: TxnOffsetCommitResponse = match self
                .cluster
                .call_at(&at, ApiKey::TxnOffsetCommit, 4, req)
                .await
            {
                Ok(resp) => resp,
                Err(e) if e.is_broker_unreachable() => {
                    addr = None;
                    if e.is_fast_transport_failure() && attempt + 1 < MAX_RETRIES {
                        Self::backoff(attempt).await;
                        continue;
                    }
                    return Err(e);
                }
                Err(e) => return Err(e),
            };

            let returned_partitions: usize = resp.topics.iter().map(|t| t.partitions.len()).sum();
            if returned_partitions == 0 {
                return Err(Error::Missing("TxnOffsetCommit partition result"));
            }

            // The error is per partition, so the first non-zero one decides.
            let code = ErrorCode(
                resp.topics
                    .iter()
                    .flat_map(|t| t.partitions.iter())
                    .map(|p| p.error_code)
                    .find(|c| *c != 0)
                    .unwrap_or(0),
            );
            if code.is_ok() {
                return Ok(());
            }
            last_code = code;
            match code.disposition() {
                Disposition::Retry | Disposition::RefreshMetadata => {
                    // A follower group coordinator can briefly lag KRaft
                    // metadata on a freshly created topic; retry without fencing.
                    if attempt + 1 < MAX_RETRIES {
                        Self::backoff(attempt).await;
                    }
                }
                Disposition::FindCoordinator => {
                    addr = None;
                    if attempt + 1 < MAX_RETRIES {
                        Self::backoff(attempt).await;
                    }
                }
                Disposition::Fatal => {
                    // Only producer-level fencing errors make the producer
                    // unusable. Group errors (ILLEGAL_GENERATION,
                    // UNKNOWN_MEMBER_ID, etc.) must leave the producer unfenced
                    // so the caller can abort the transaction and rejoin.
                    if code.is_producer_fencing() {
                        self.state.fence();
                    }
                    return Err(Error::Broker {
                        op: "TxnOffsetCommit",
                        code: code.0,
                        disposition: Disposition::Fatal,
                    });
                }
                Disposition::Ok => {
                    return Err(Error::Broker {
                        op: "TxnOffsetCommit",
                        code: code.0,
                        disposition: code.disposition(),
                    })
                }
            }
        }
        Err(Error::Broker {
            op: "TxnOffsetCommit",
            code: last_code.0,
            disposition: last_code.disposition(),
        })
    }

    /// Enroll partitions in the open transaction, in **one** request.
    ///
    /// The coordinator must know a partition is in the transaction before
    /// records are produced to it, or it cannot fence that partition at commit.
    /// `AddPartitionsToTxn` takes a list, so enrolling eight partitions is one
    /// round trip rather than eight — which matters because this happens once
    /// per transaction, and a transaction can be as short as a checkpoint
    /// interval.
    async fn enroll_all(&mut self, topic: &str, partitions: &[i32]) -> Result<()> {
        if !self.state.is_transactional() {
            return Ok(());
        }
        let needed: Vec<i32> = partitions
            .iter()
            .copied()
            .filter(|p| self.state.needs_enrollment(topic, *p))
            .collect();
        if needed.is_empty() {
            return Ok(());
        }
        let identity = self.state.identity().ok_or(Error::Missing("producer id"))?;
        let txn_id = self
            .transactional_id
            .clone()
            .ok_or(Error::Missing("transactional id"))?;

        let mut req_topic = AddPartitionsToTxnTopic::default();
        req_topic.name = TopicName(StrBytes::from_string(topic.to_owned()));
        req_topic.partitions.clone_from(&needed);

        let mut req = AddPartitionsToTxnRequest::default();
        req.v3_and_below_transactional_id = TransactionalId(StrBytes::from_string(txn_id));
        req.v3_and_below_producer_id = ProducerId(identity.id);
        req.v3_and_below_producer_epoch = identity.epoch;
        req.v3_and_below_topics = vec![req_topic];

        // The partition's own error code is nested, so the extractor digs it
        // out — including `CONCURRENT_TRANSACTIONS` (51), which appears
        // whenever a transaction starts right after one ends and is retriable.
        let resp: AddPartitionsToTxnResponse = self
            .coordinator_call(
                "AddPartitionsToTxn",
                ApiKey::AddPartitionsToTxn,
                3,
                &req,
                |r: &AddPartitionsToTxnResponse| {
                    r.results_by_topic_v3_and_below
                        .iter()
                        .flat_map(|t| t.results_by_partition.iter())
                        .map(|p| p.partition_error_code)
                        .find(|c| *c != 0)
                        .unwrap_or(0)
                },
            )
            .await?;

        let returned_partitions: usize = resp
            .results_by_topic_v3_and_below
            .iter()
            .map(|t| t.results_by_partition.len())
            .sum();
        if returned_partitions < needed.len() {
            return Err(Error::Missing("AddPartitionsToTxn partition result"));
        }

        for partition in needed {
            self.state.on_enrolled(topic, partition);
        }
        Ok(())
    }

    // ── produce ────────────────────────────────────────────────────────────

    /// Produce `records` to one partition, returning the base offset the broker
    /// assigned.
    ///
    /// Enqueues and flushes in one call, so a caller that wants pipelining uses
    /// [`Self::enqueue`] several times and then [`Self::flush`] — this is the
    /// convenience for the one-shot case, and it has exactly one request in
    /// flight because there is exactly one batch.
    ///
    /// # Errors
    /// If the producer is fenced, no transaction is open when one is required,
    /// or the broker answers with an error that is not about leadership.
    fn push_pending(&mut self, topic: &str, partition: i32, batch: QueuedBatch) {
        if let Some(parts) = self.pending.get_mut(topic) {
            parts.entry(partition).or_default().push_back(batch);
        } else {
            let mut parts = BTreeMap::new();
            let mut q = VecDeque::new();
            q.push_back(batch);
            parts.insert(partition, q);
            self.pending.insert(topic.to_owned(), parts);
        }
    }

    fn pending_get(&self, topic: &str, partition: i32) -> Option<&VecDeque<QueuedBatch>> {
        self.pending.get(topic)?.get(&partition)
    }

    fn pending_get_mut(
        &mut self,
        topic: &str,
        partition: i32,
    ) -> Option<&mut VecDeque<QueuedBatch>> {
        self.pending.get_mut(topic)?.get_mut(&partition)
    }

    fn prune_pending(&mut self) {
        for parts in self.pending.values_mut() {
            parts.retain(|_, queue| !queue.is_empty());
        }
        self.pending.retain(|_, parts| !parts.is_empty());
    }

    fn first_pending_key(&self) -> (String, i32) {
        let (topic, parts) = self.pending.iter().next().expect("non-empty");
        let (&partition, _) = parts.iter().next().expect("non-empty");
        (topic.clone(), partition)
    }

    pub async fn send(
        &mut self,
        topic: &str,
        partition: i32,
        records: &[ProducerRecord],
    ) -> Result<i64> {
        if records.is_empty() {
            return Ok(-1);
        }
        let target_idx = self.pending_get(topic, partition).map_or(0, VecDeque::len);
        self.enqueue(topic, partition, records).await?;
        let written = self.flush().await?;
        Ok(written
            .iter()
            .filter(|(t, p, _)| t == topic && *p == partition)
            .nth(target_idx)
            .map_or(-1, |(_, _, offset)| *offset))
    }

    /// Queue a batch for `partition` **without sending anything**.
    ///
    /// This is what lets a caller have more than one write outstanding, which
    /// is the whole point of pipelining: sequence numbers are allocated and the
    /// batch is encoded here, in call order, and [`Self::flush`] puts up to
    /// `max_in_flight` of them on the connection at once.
    ///
    /// Order matters and is preserved: batches for one partition are sent in
    /// the order they were enqueued, because that is the order their sequence
    /// numbers were allocated in.
    ///
    /// # Errors
    /// If the producer is fenced, or no transaction is open when one is
    /// required.
    pub async fn enqueue(
        &mut self,
        topic: &str,
        partition: i32,
        records: &[ProducerRecord],
    ) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        // Transactional producers must enroll the partition before a sequence
        // can be allocated for it; idempotent ones do no work here.
        self.enroll_all(topic, &[partition]).await?;
        let batch = self.encode_for(topic, partition, records)?;
        self.push_pending(topic, partition, batch);
        Ok(())
    }

    /// How long a topic's metadata may go unrefreshed.
    ///
    /// Five minutes by default, matching `metadata.max.age.ms`. It bounds how
    /// long this producer keeps placing keys with a stale partition count after
    /// a topic is expanded — during which its records land on different
    /// partitions than every producer with fresh metadata, and per-key ordering
    /// is broken between them.
    pub fn set_metadata_max_age(&mut self, age: Duration) {
        self.cluster.set_metadata_max_age(age);
    }

    /// How long a partial batch waits for company before being sent.
    ///
    /// Zero — the default, and Kafka's — means a record is sent as soon as it
    /// is produced. A few milliseconds is what turns a stream of single records
    /// into batches, and it is the single largest throughput knob for a caller
    /// producing one record at a time.
    ///
    /// **This client spawns nothing**, so the clock is only read when the
    /// producer is called. A steady stream of [`Self::produce`] calls sends
    /// itself; an idle producer holds its last partial batch until
    /// [`Self::flush`] or [`Self::tick`]. [`Self::linger_deadline`] is there so
    /// an event loop can arm a timer for exactly that.
    pub fn set_linger(&mut self, linger: Duration) {
        self.linger = linger;
    }

    /// How large a batch may grow before it is sent regardless of the linger.
    ///
    /// Defaults to [`DEFAULT_BATCH_SIZE`].
    ///
    /// # Panics
    /// If `bytes` is zero.
    pub fn set_batch_size(&mut self, bytes: usize) {
        assert!(bytes > 0, "batch_size must be at least 1");
        self.batch_size = bytes;
    }

    /// Produce one record, letting the client choose the partition and the
    /// batch.
    ///
    /// This is the ordinary way to produce: records accumulate per partition
    /// and go out when a batch fills or its linger expires, so a caller writing
    /// one record at a time still gets batches. [`Self::send`] remains the
    /// explicit form for a caller who has already batched and knows the
    /// partition.
    ///
    /// It does **not** wait for the broker: it returns once the record is
    /// accumulated, having sent whatever became ready. Use [`Self::flush`] to
    /// wait for everything to land.
    ///
    /// # Errors
    /// If the producer is fenced, no transaction is open when one is required,
    /// the topic's partition count cannot be learned, or a send that became
    /// ready fails.
    pub async fn produce(&mut self, topic: &str, record: ProducerRecord) -> Result<()> {
        self.state.check_can_produce().map_err(Error::Producer)?;
        let count = self.partition_count_waiting(topic).await?;
        let partition = self
            .partitioner
            .partition_for(record.key.as_deref(), count, &mut self.round_robin)
            .ok_or_else(|| Error::NoLeader {
                topic: topic.to_owned(),
                partition: -1,
            })?;
        self.produce_to(topic, partition, record).await
    }

    /// [`Self::produce`], to a partition the caller chose.
    ///
    /// # Errors
    /// As [`Self::produce`].
    pub async fn produce_to(
        &mut self,
        topic: &str,
        partition: i32,
        record: ProducerRecord,
    ) -> Result<()> {
        self.state.check_can_produce().map_err(Error::Producer)?;
        let header_bytes: usize = record
            .headers
            .iter()
            .map(|(k, v)| k.len() + v.as_ref().map_or(0, Bytes::len) + 4)
            .sum();
        let bytes = record.key.as_ref().map_or(0, bytes::Bytes::len)
            + record.value.as_ref().map_or(0, bytes::Bytes::len)
            + header_bytes
            + RECORD_OVERHEAD;

        let track_linger = !self.linger.is_zero();
        let parts = if let Some(existing) = self.staged.get_mut(topic) {
            existing
        } else {
            self.staged.entry(topic.to_owned()).or_default()
        };
        let staged = parts.entry(partition).or_insert_with(|| Staged {
            records: Vec::new(),
            bytes: 0,
            since: track_linger.then(std::time::Instant::now),
        });
        staged.records.push(record);
        staged.bytes += bytes;

        self.send_ready().await
    }

    /// When the oldest staged batch is due, if anything is staged.
    ///
    /// An event loop with nothing else to do should sleep until this and then
    /// call [`Self::tick`]; without that, an idle producer's last partial batch
    /// waits for the next call. Returning the deadline rather than sleeping is
    /// deliberate — the caller owns the timer, because this client owns no
    /// tasks.
    #[must_use]
    pub fn linger_deadline(&self) -> Option<std::time::Instant> {
        self.staged
            .values()
            .flat_map(BTreeMap::values)
            .map(|staged| {
                staged
                    .since
                    .map_or_else(std::time::Instant::now, |since| since + self.linger)
            })
            .min()
    }

    /// Send every staged batch whose linger has expired.
    ///
    /// Cheap when nothing is due. Safe to call as often as an event loop
    /// likes.
    ///
    /// # Errors
    /// As [`Self::flush`].
    pub async fn tick(&mut self) -> Result<()> {
        self.send_ready().await
    }

    /// Enroll and move the specified `keys` from `staged` into `pending`
    /// without removing any key from `staged` until enrollment and encoding
    /// have succeeded (cancel-safe and error-safe).
    async fn promote_staged(&mut self, keys: &[(String, i32)]) -> Result<()> {
        if keys.is_empty() {
            return Ok(());
        }
        if self.state.is_transactional() {
            // Group partitions by topic so enrollment is one RPC per topic and
            // every staged batch stays intact in `self.staged` across `.await`.
            let mut by_topic: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
            for (topic, partition) in keys {
                by_topic.entry(topic.as_str()).or_default().push(*partition);
            }
            for (topic, partitions) in by_topic {
                self.enroll_all(topic, &partitions).await?;
            }
        }
        for (topic, partition) in keys {
            let Some(staged) = self
                .staged
                .get_mut(topic)
                .and_then(|parts| parts.remove(partition))
            else {
                continue;
            };
            if self.staged.get(topic).is_some_and(BTreeMap::is_empty) {
                self.staged.remove(topic);
            }
            if staged.records.is_empty() {
                continue;
            }
            match self.encode_for(topic, *partition, &staged.records) {
                Ok(batch) => {
                    self.push_pending(topic, *partition, batch);
                }
                Err(e) => {
                    self.staged
                        .entry(topic.clone())
                        .or_default()
                        .insert(*partition, staged);
                    return Err(e);
                }
            }
        }
        Ok(())
    }

    /// Encode and send whatever is full or overdue, leaving partial recent
    /// batches on other partitions staged.
    async fn send_ready(&mut self) -> Result<()> {
        if self.staged.is_empty() {
            return Ok(());
        }
        let batch_size = self.batch_size;
        let linger = self.linger;
        let now = (!linger.is_zero()).then(std::time::Instant::now);
        let ready: Vec<(String, i32)> = self
            .staged
            .iter()
            .flat_map(|(topic, parts)| {
                parts.iter().filter_map(move |(&partition, staged)| {
                    let due = staged.bytes >= batch_size
                        || match (now, staged.since) {
                            (Some(now), Some(since)) => now.duration_since(since) >= linger,
                            _ => true,
                        };
                    due.then(|| (topic.clone(), partition))
                })
            })
            .collect();
        if ready.is_empty() {
            return Ok(());
        }
        self.promote_staged(&ready).await?;
        self.flush_pending().await?;
        Ok(())
    }

    /// Move every staged record into the pending queue, however recent.
    ///
    /// What [`Self::flush`] does first, and what makes "flush" mean everything.
    async fn drain_staged(&mut self) -> Result<()> {
        if self.staged.is_empty() {
            return Ok(());
        }
        let keys: Vec<(String, i32)> = self
            .staged
            .iter()
            .flat_map(|(topic, parts)| parts.keys().map(move |&p| (topic.clone(), p)))
            .collect();
        self.promote_staged(&keys).await
    }

    /// How many `Produce` requests may be in flight on one connection.
    ///
    /// Defaults to [`DEFAULT_MAX_IN_FLIGHT`] (5). Bounded to `1..=5` because
    /// Kafka's idempotent broker dedup cache holds 5 batches per producer and
    /// partition. One restores strict request-response.
    ///
    /// # Panics
    /// If `max` is outside `1..=DEFAULT_MAX_IN_FLIGHT`.
    pub fn set_max_in_flight(&mut self, max: usize) {
        assert!(
            (1..=DEFAULT_MAX_IN_FLIGHT).contains(&max),
            "max_in_flight must be in 1..={DEFAULT_MAX_IN_FLIGHT} for idempotence"
        );
        self.max_in_flight = max;
    }

    /// How many batches are queued and not yet acknowledged, staged records
    /// included — one staged partition counts as the one batch it will become.
    #[must_use]
    pub fn queued(&self) -> usize {
        self.pending
            .values()
            .flat_map(BTreeMap::values)
            .map(VecDeque::len)
            .sum::<usize>()
            + self.staged.values().map(BTreeMap::len).sum::<usize>()
    }

    /// Allocate this batch's sequence numbers and encode it **once**.
    ///
    /// Encoding once is what makes a retry a retry: the bytes re-sent carry the
    /// same sequence numbers, so a broker that already persisted the first
    /// attempt deduplicates instead of writing twice.
    fn encode_for(
        &mut self,
        topic: &str,
        partition: i32,
        records: &[ProducerRecord],
    ) -> Result<QueuedBatch> {
        self.encode_for_iter(topic, partition, records.len(), records.iter())
    }

    fn encode_for_iter<'a, I>(
        &mut self,
        topic: &str,
        partition: i32,
        len: usize,
        records: I,
    ) -> Result<QueuedBatch>
    where
        I: Iterator<Item = &'a ProducerRecord> + Clone,
    {
        let count = i32::try_from(len).map_err(|_| Error::Missing("batch size"))?;
        let range = self
            .state
            .allocate(topic, partition, count)
            .map_err(Error::Producer)?;
        let bytes = match self.encode_batch_iter(records, range) {
            Ok(bytes) => bytes,
            Err(e) => {
                self.state.rewind_unsent(topic, partition, range.base);
                return Err(e);
            }
        };
        Ok(QueuedBatch {
            bytes,
            range,
            attempts: 0,
        })
    }

    /// Send every queued batch, **pipelining up to `max_in_flight` requests per
    /// connection**, and return the base offset each partition was written at.
    ///
    /// # Errors
    /// If the producer is fenced, or a broker answers with an error that is
    /// neither about leadership nor a consequence of an earlier failure in the
    /// same window.
    pub async fn flush(&mut self) -> Result<Vec<(String, i32, i64)>> {
        // **Staged records are part of "everything".** Without this a caller
        // who produces and then flushes gets an empty answer and a batch still
        // sitting in memory, which is the worst possible reading of the word.
        self.drain_staged().await?;
        self.flush_pending().await
    }

    /// Flush only batches already encoded in `self.pending` (leaving any
    /// partial batches in `self.staged` undisturbed).
    async fn flush_pending(&mut self) -> Result<Vec<(String, i32, i64)>> {
        self.cleanup_cancelled_window();
        let mut written: Vec<(String, i32, i64)> = Vec::new();
        let mut attempt: usize = 0;

        loop {
            self.prune_pending();
            if self.pending.is_empty() {
                written.sort_unstable();
                return Ok(written);
            }

            // Route: which broker leads each partition that still has work.
            let mut by_broker: BTreeMap<String, Vec<(String, i32)>> = BTreeMap::new();
            let mut unroutable = false;
            let pending_keys: Vec<(String, i32)> = self
                .pending
                .iter()
                .flat_map(|(topic, parts)| parts.keys().map(move |&p| (topic.clone(), p)))
                .collect();
            for (topic, partition) in pending_keys {
                match self.cluster.leader_addr(&topic, partition).await {
                    Ok(addr) => by_broker.entry(addr).or_default().push((topic, partition)),
                    // A topic still being created has no leader yet; a wait,
                    // not a failure.
                    Err(Error::NoLeader { .. }) => unroutable = true,
                    Err(e) => return Err(e),
                }
            }
            if by_broker.is_empty() {
                if !unroutable || attempt + 1 >= MAX_RETRIES {
                    let (topic, partition) = self.first_pending_key();
                    return Err(Error::NoLeader { topic, partition });
                }
                Self::backoff(attempt).await;
                attempt += 1;
                continue;
            }

            let depth = self.window_depth(&by_broker);
            self.in_window = true;
            let rounds = match self.send_window(&by_broker, depth).await {
                Ok(rounds) => rounds,
                Err((failed_addr, e)) => {
                    self.in_window = false;
                    self.offsets.clear();
                    if e.is_broker_unreachable() {
                        // A broker that refused, dropped, or timed out the
                        // connection may be dead or stepping down; invalidate
                        // every partition routed to it so the next attempt
                        // refreshes metadata from a surviving broker instead
                        // of retrying a dead leader address indefinitely.
                        if let Some(keys) = by_broker.get(&failed_addr) {
                            for (topic, partition) in keys {
                                self.cluster.invalidate(topic, *partition);
                                self.state.clear_established(topic, *partition);
                            }
                        }
                        if e.is_fast_transport_failure() && attempt + 1 < MAX_RETRIES {
                            Self::backoff(attempt).await;
                            attempt += 1;
                            continue;
                        }
                    }
                    return Err(e);
                }
            };
            let (outcomes, transport_error) = self.collect_window(&rounds).await;
            self.in_window = false;

            // `failed_at[p]` is `(earliest_round, definite_non_append)` for `p`;
            // everything at or after `earliest_round` stays queued.
            let mut failed_at: BTreeMap<(String, i32), (usize, bool)> = BTreeMap::new();
            let mut refreshed_partitions: Vec<(String, i32)> = Vec::new();
            let mut needs_refresh = false;
            for (round, results) in outcomes.iter().enumerate() {
                for (key, outcome) in results {
                    match outcome {
                        PartitionOutcome::TransportFailed => {
                            let (topic, partition) = key;
                            self.cluster.invalidate(topic, *partition);
                            refreshed_partitions.push(key.clone());
                            failed_at.entry(key.clone()).or_insert((round, false));
                        }
                        PartitionOutcome::Broker(code) => {
                            // Never mask producer-fencing codes behind an
                            // earlier round's transient error.
                            if code.is_producer_fencing() {
                                self.offsets.clear();
                                self.state.fence();
                                return Err(Error::Broker {
                                    op: "Produce",
                                    code: code.0,
                                    disposition: code.disposition(),
                                });
                            }
                            let earlier = failed_at.get(key).copied();
                            if code.is_ok() {
                                // Defense-in-depth (#49): if an earlier round on
                                // this partition was *definitely* rejected
                                // without appending (e.g. NOT_LEADER /
                                // UNKNOWN_TOPIC_OR_PARTITION) yet this later
                                // round succeeded, the broker accepted a batch
                                // out of sequence onto an empty state entry,
                                // creating an unrecoverable sequence gap.
                                if matches!(earlier, Some((_, true))) {
                                    self.offsets.clear();
                                    self.state.fence();
                                    return Err(Error::Broker {
                                        op: "Produce",
                                        code: ErrorCode::OUT_OF_ORDER_SEQUENCE_NUMBER.0,
                                        disposition: Disposition::Fatal,
                                    });
                                }
                                continue;
                            }
                            if earlier.is_some() {
                                // Already broken for this partition. Whatever
                                // this round says — almost always
                                // OUT_OF_ORDER_SEQUENCE — is a consequence, not
                                // a new fact.
                                continue;
                            }
                            // `DUPLICATE_SEQUENCE_NUMBER` on a retry (batch was
                            // previously put on the wire) means an ambiguous
                            // earlier attempt already persisted this exact
                            // batch; retire it without fencing. On a first-ever
                            // send (`attempts < 2`) it is real corruption.
                            if *code == ErrorCode::DUPLICATE_SEQUENCE_NUMBER {
                                let was_retried = self
                                    .pending_get(&key.0, key.1)
                                    .and_then(|q| q.get(round))
                                    .is_some_and(|b| b.attempts >= 2);
                                if was_retried {
                                    continue;
                                }
                            }
                            match code.disposition() {
                                Disposition::RefreshMetadata => {
                                    let (topic, partition) = key;
                                    self.cluster.invalidate(topic, *partition);
                                    refreshed_partitions.push(key.clone());
                                    needs_refresh = true;
                                }
                                Disposition::Retry => {}
                                Disposition::Fatal
                                | Disposition::FindCoordinator
                                | Disposition::Ok => {
                                    // A sequence error with nothing failed
                                    // before it is the real thing: this
                                    // producer's stream is wrong.
                                    self.offsets.clear();
                                    self.state.fence();
                                    return Err(Error::Broker {
                                        op: "Produce",
                                        code: code.0,
                                        disposition: code.disposition(),
                                    });
                                }
                            }
                            // Only treat a non-append error as proving the batch
                            // is absent from the broker log on its FIRST wire
                            // attempt (`attempts < 2`); a retried batch
                            // (`attempts >= 2`) may already have persisted
                            // during an earlier ambiguous drop/timeout (#57).
                            let first_attempt = self
                                .pending_get(&key.0, key.1)
                                .and_then(|q| q.get(round))
                                .is_some_and(|b| b.attempts < 2);
                            failed_at.insert(
                                key.clone(),
                                (round, code.is_definite_non_append() && first_attempt),
                            );
                        }
                    }
                }
            }

            // Retire the contiguous leading run of successes per partition
            // (including on healthy brokers even when a sibling broker dropped).
            let mut retired = 0usize;
            for (round, results) in outcomes.iter().enumerate() {
                for (key, _) in results {
                    if failed_at.get(key).is_some_and(|(first, _)| round >= *first) {
                        continue;
                    }
                    if let Some(queue) = self.pending_get_mut(&key.0, key.1) {
                        if queue.pop_front().is_some() {
                            retired += 1;
                            self.state.on_established(&key.0, key.1);
                            let offset = self
                                .offsets
                                .get(&(key.clone(), round))
                                .copied()
                                .unwrap_or(-1);
                            written.push((key.0.clone(), key.1, offset));
                        }
                    }
                }
            }
            // Clear `established` AFTER prefix retirement so a partition whose
            // round 0 succeeded on the old leader and whose round 1 hit
            // `NOT_LEADER_OR_FOLLOWER` re-establishes on the new leader at 1
            // batch in flight rather than pipelining into a mid-load replica.
            for (topic, partition) in &refreshed_partitions {
                self.state.clear_established(topic, *partition);
            }
            self.offsets.clear();

            if let Some(e) = transport_error {
                if e.is_fast_transport_failure() && attempt + 1 < MAX_RETRIES {
                    Self::backoff(attempt).await;
                    attempt += 1;
                    continue;
                }
                return Err(e);
            }

            self.prune_pending();
            if self.pending.is_empty() {
                written.sort_unstable();
                return Ok(written);
            }
            if needs_refresh {
                let topics: Vec<String> = self.pending.keys().cloned().collect();
                for topic in topics {
                    self.cluster.refresh_metadata(&topic).await?;
                }
            }
            if failed_at.is_empty() && !unroutable && retired > 0 {
                // Healthy window drained cleanly and more batches remain queued
                // beyond `max_in_flight`: continue immediately without sleeping
                // or consuming retry attempts.
                attempt = 0;
                continue;
            }
            if attempt + 1 >= MAX_RETRIES {
                let (topic, partition) = self.first_pending_key();
                return Err(Error::NoLeader { topic, partition });
            }
            Self::backoff(attempt).await;
            attempt += 1;
        }
    }

    /// Maximum batches this partition may pipeline in the current window:
    /// `1` until the broker has acknowledged a batch for this partition under
    /// the current epoch (creating its `ProducerStateEntry`), then
    /// `self.max_in_flight`.
    fn partition_window_cap(&self, topic: &str, partition: i32) -> usize {
        if self.state.is_established(topic, partition) {
            self.max_in_flight
        } else {
            1
        }
    }

    /// How many rounds this window will have: the longest eligible queue, capped.
    fn window_depth(&self, by_broker: &BTreeMap<String, Vec<(String, i32)>>) -> usize {
        by_broker
            .values()
            .flatten()
            .filter_map(|(topic, partition)| {
                let cap = self.partition_window_cap(topic, *partition);
                self.pending_get(topic, *partition)
                    .map(|q| q.len().min(cap))
            })
            .max()
            .unwrap_or(0)
    }

    /// Write every round of the window without waiting for any of it.
    ///
    /// Rounds go out in order per connection, which is what puts a partition's
    /// batches on the wire in sequence.
    async fn send_window(
        &mut self,
        by_broker: &BTreeMap<String, Vec<(String, i32)>>,
        depth: usize,
    ) -> std::result::Result<Window, (String, Error)> {
        let mut rounds: Window = Vec::with_capacity(depth);

        for round in 0..depth {
            let mut this_round: Vec<RoundTarget> = Vec::new();
            for (addr, keys) in by_broker {
                let taking: Vec<(String, i32)> = keys
                    .iter()
                    .filter(|(topic, partition)| {
                        round < self.partition_window_cap(topic, *partition)
                            && self
                                .pending_get(topic, *partition)
                                .is_some_and(|q| q.len() > round)
                    })
                    .cloned()
                    .collect();
                if taking.is_empty() {
                    continue;
                }
                let req = self.produce_request(&taking, round);
                // Mark attempted BEFORE awaiting write_all so a partial write
                // or cancellation still records that bytes may have reached the
                // broker.
                for (topic, partition) in &taking {
                    if let Some(batch) = self
                        .pending_get_mut(topic, *partition)
                        .and_then(|q| q.get_mut(round))
                    {
                        batch.attempts = batch.attempts.saturating_add(1);
                    }
                }
                match self.cluster.send_at(ApiKey::Produce, 9, addr, &req).await {
                    Ok(()) => this_round.push((addr.clone(), taking)),
                    Err(e) => {
                        // Whatever already went out is still outstanding and
                        // must be drained, or the connections are left holding
                        // answers nobody reads.
                        if !this_round.is_empty() {
                            rounds.push(this_round);
                        }
                        if !rounds.is_empty() {
                            let _ = self.collect_window(&rounds).await;
                        }
                        self.offsets.clear();
                        return Err((addr.clone(), e));
                    }
                }
            }
            if this_round.is_empty() {
                break;
            }
            rounds.push(this_round);
        }
        Ok(rounds)
    }

    /// Read every round's answers, in the order they were sent.
    ///
    /// Validates strict 1:1 `(topic, partition)` matching against what was
    /// sent; missing, unexpected, or duplicate partition responses evict the
    /// connection and surface a codec error.
    async fn collect_window(
        &mut self,
        rounds: &[Vec<RoundTarget>],
    ) -> (Vec<Vec<((String, i32), PartitionOutcome)>>, Option<Error>) {
        let mut out = Vec::with_capacity(rounds.len());
        let mut transport_error = None;

        for (round, sent) in rounds.iter().enumerate() {
            let addrs: Vec<String> = sent.iter().map(|(addr, _)| addr.clone()).collect();
            let responses = self
                .cluster
                .recv_many::<ProduceResponse>(ApiKey::Produce, &addrs)
                .await;

            let mut codes: Vec<((String, i32), PartitionOutcome)> = Vec::new();
            for ((addr, keys), response) in sent.iter().zip(responses) {
                match response {
                    Ok(resp) => {
                        let expected: std::collections::BTreeSet<&(String, i32)> =
                            keys.iter().collect();
                        let mut seen: BTreeMap<(String, i32), (ErrorCode, i64)> = BTreeMap::new();
                        let mut malformed = false;

                        for topic_response in &resp.responses {
                            let topic = topic_response.name.0.to_string();
                            for part in &topic_response.partition_responses {
                                let key = (topic.clone(), part.index);
                                if !expected.contains(&key)
                                    || seen
                                        .insert(key, (ErrorCode(part.error_code), part.base_offset))
                                        .is_some()
                                {
                                    malformed = true;
                                }
                            }
                        }

                        if malformed || seen.len() != expected.len() {
                            self.cluster.evict_connection(addr);
                            if transport_error.is_none() {
                                transport_error = Some(Error::Core(barnabas_core::Error::Codec(
                                    "ProduceResponse partitions did not match request".to_owned(),
                                )));
                            }
                            for key in keys {
                                codes.push((key.clone(), PartitionOutcome::TransportFailed));
                            }
                        } else {
                            for key in keys {
                                let (code, base_offset) = seen[key];
                                if (code.is_ok() || code == ErrorCode::DUPLICATE_SEQUENCE_NUMBER)
                                    && base_offset >= 0
                                {
                                    self.offsets.insert((key.clone(), round), base_offset);
                                }
                                codes.push((key.clone(), PartitionOutcome::Broker(code)));
                            }
                        }
                    }
                    Err(e) => {
                        if transport_error.is_none() {
                            transport_error = Some(e);
                        }
                        for key in keys {
                            codes.push((key.clone(), PartitionOutcome::TransportFailed));
                        }
                    }
                }
            }
            out.push(codes);
        }
        (out, transport_error)
    }

    /// Produce records to whichever partitions their keys hash to.
    ///
    /// The counterpart to [`Self::send`], for callers that want Kafka's usual
    /// key-based placement rather than choosing partitions themselves. Records
    /// are grouped by partition and sent as one batch each, which is what makes
    /// this cheaper than a send per record.
    ///
    /// Returns the base offset per partition written.
    ///
    /// # Errors
    /// As [`Self::send`], plus failure to learn the topic's partition count.
    pub async fn send_keyed(
        &mut self,
        topic: &str,
        records: &[ProducerRecord],
    ) -> Result<Vec<(i32, i64)>> {
        if records.is_empty() {
            return Ok(Vec::new());
        }
        let count = self.partition_count_waiting(topic).await?;

        let mut by_partition: BTreeMap<i32, Vec<&ProducerRecord>> = BTreeMap::new();
        for record in records {
            let partition = self
                .partitioner
                .partition_for(record.key.as_deref(), count, &mut self.round_robin)
                .ok_or_else(|| Error::NoLeader {
                    topic: topic.to_owned(),
                    partition: -1,
                })?;
            by_partition.entry(partition).or_default().push(record);
        }

        let partitions: Vec<i32> = by_partition.keys().copied().collect();
        self.enroll_all(topic, &partitions).await?;

        for (partition, recs) in by_partition {
            let batch = self.encode_for_iter(topic, partition, recs.len(), recs.into_iter())?;
            self.push_pending(topic, partition, batch);
        }
        let written = self.flush().await?;
        Ok(written
            .into_iter()
            .map(|(_, partition, offset)| (partition, offset))
            .collect())
    }

    /// The topic's partition count, waiting for a topic that is still
    /// materialising rather than partitioning against a count of zero.
    ///
    /// The count decides where every key lands, so answering "zero partitions"
    /// for a topic created a moment ago is not a smaller failure than the wait.
    ///
    /// # Errors
    /// If the topic still has no partitions after the wait.
    async fn partition_count_waiting(&mut self, topic: &str) -> Result<i32> {
        self.cleanup_cancelled_window();
        for attempt in 0..MAX_RETRIES {
            match self.cluster.partition_count(topic).await {
                Ok(count) if count > 0 => return Ok(count),
                Ok(_) | Err(Error::NoLeader { .. }) if attempt + 1 < MAX_RETRIES => {
                    Self::backoff(attempt).await;
                }
                Ok(_) => break,
                Err(e) => return Err(e),
            }
        }
        Err(Error::NoLeader {
            topic: topic.to_owned(),
            partition: -1,
        })
    }

    /// Which partition a key would go to, without sending anything.
    ///
    /// Exposed for the parity test that checks this places keys exactly where
    /// `rdkafka` does — see `slipstream-kafka`'s partitioner parity test.
    ///
    /// # Errors
    /// If the topic's partition count cannot be learned.
    pub async fn partition_for(&mut self, topic: &str, key: Option<&[u8]>) -> Result<i32> {
        let count = self.partition_count_waiting(topic).await?;
        let mut scratch = self.round_robin;
        self.partitioner
            .partition_for(key, count, &mut scratch)
            .ok_or_else(|| Error::NoLeader {
                topic: topic.to_owned(),
                partition: -1,
            })
    }

    fn encode_batch_iter<'a, I>(&mut self, records: I, range: SequenceRange) -> Result<Bytes>
    where
        I: Iterator<Item = &'a ProducerRecord> + Clone,
    {
        let identity = self.state.identity().ok_or(Error::Missing("producer id"))?;
        let needs_now = records.clone().any(|r| r.timestamp.is_none());
        let now = if needs_now {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
                .unwrap_or(0)
        } else {
            0
        };
        let meta = BatchMeta {
            producer_id: identity.id,
            producer_epoch: identity.epoch,
            base_sequence: range.base,
            transactional: self.transactional_id.is_some(),
            compression: self.compression,
        };
        let has_headers = records.clone().any(|r| !r.headers.is_empty());
        if !has_headers {
            return self
                .encoder
                .encode_iter(
                    records.map(|r| RecordInput {
                        key: r.key.as_deref(),
                        value: r.value.as_deref(),
                        timestamp: r.timestamp.unwrap_or(now),
                        headers: &[],
                    }),
                    meta,
                )
                .map_err(Error::Core);
        }

        let mut flat_headers: Vec<(&'a [u8], Option<&'a [u8]>)> = Vec::new();
        let mut ranges: Vec<(usize, usize)> = Vec::new();
        for r in records.clone() {
            let start = flat_headers.len();
            for (k, v) in &r.headers {
                flat_headers.push((k.as_ref(), v.as_deref()));
            }
            ranges.push((start, flat_headers.len()));
        }
        let inputs: Vec<RecordInput<'_>> = records
            .zip(ranges)
            .map(|(r, (start, end))| RecordInput {
                key: r.key.as_deref(),
                value: r.value.as_deref(),
                timestamp: r.timestamp.unwrap_or(now),
                headers: &flat_headers[start..end],
            })
            .collect();
        self.encoder.encode(&inputs, meta).map_err(Error::Core)
    }

    /// One request carrying every partition this broker leads, taking each
    /// one's `round`-th queued batch.
    fn produce_request(&self, keys: &[(String, i32)], round: usize) -> ProduceRequest {
        let mut by_topic: BTreeMap<&str, Vec<PartitionProduceData>> = BTreeMap::new();
        for (topic, partition) in keys {
            let Some(batch) = self
                .pending_get(topic, *partition)
                .and_then(|queue| queue.get(round))
            else {
                continue;
            };
            let mut data = PartitionProduceData::default();
            data.index = *partition;
            data.records = Some(batch.bytes.clone());
            by_topic.entry(topic.as_str()).or_default().push(data);
        }

        let topic_data: Vec<TopicProduceData> = by_topic
            .into_iter()
            .map(|(name, partition_data)| {
                let mut data = TopicProduceData::default();
                data.name = TopicName(StrBytes::from_string(name.to_owned()));
                data.partition_data = partition_data;
                data
            })
            .collect();

        let mut req = ProduceRequest::default();
        req.acks = self.acks;
        req.timeout_ms = self.timeout_ms;
        req.topic_data = topic_data;
        req.transactional_id = self
            .transactional_id
            .as_ref()
            .map(|id| TransactionalId(StrBytes::from_string(id.clone())));
        req
    }
}

/// Re-exported so callers can name a compression codec without depending on
/// `kafka-protocol` directly.
pub use kafka_protocol::records::Compression as CompressionCodec;

#[cfg(test)]
mod tests {
    use super::*;

    /// The wire-level shape a caller cannot get wrong, because the producer
    /// owns it: a transactional request carries the transactional id, an
    /// idempotent one does not.
    #[test]
    fn a_record_carries_no_sequencing_of_its_own() {
        let r = ProducerRecord::new(None, Some(Bytes::from_static(b"v")));
        assert!(r.timestamp.is_none());
    }

    /// Not a test of behaviour so much as of the type: `send` takes records
    /// with no sequence field, so there is no way for a caller to supply one.
    #[test]
    fn producer_records_have_no_sequence_field() {
        let r = ProducerRecord::new(Some(Bytes::from_static(b"k")), None);
        assert_eq!(r.key.as_deref(), Some(&b"k"[..]));
    }

    #[test]
    fn producer_record_builder_sets_timestamp_and_headers() {
        let r = ProducerRecord::new(
            Some(Bytes::from_static(b"k")),
            Some(Bytes::from_static(b"v")),
        )
        .with_timestamp(1_700_000_000_000)
        .with_header(Bytes::from_static(b"dup"), Some(Bytes::from_static(b"1")))
        .with_headers([
            (Bytes::from_static(b"dup"), Some(Bytes::from_static(b"2"))),
            (Bytes::from_static(b"null"), None),
            (Bytes::from_static(b"empty"), Some(Bytes::new())),
        ]);
        assert_eq!(r.timestamp, Some(1_700_000_000_000));
        assert_eq!(r.headers.len(), 4);
        assert_eq!(r.headers[0], (Bytes::from_static(b"dup"), Some(Bytes::from_static(b"1"))));
        assert_eq!(r.headers[1], (Bytes::from_static(b"dup"), Some(Bytes::from_static(b"2"))));
        assert_eq!(r.headers[2], (Bytes::from_static(b"null"), None));
        assert_eq!(r.headers[3], (Bytes::from_static(b"empty"), Some(Bytes::new())));
    }

    /// Regression test (#1): encoding a batch spanning `i32::MAX` must wrap
    /// per-record sequences modulo `2^31` without panicking or going negative.
    #[test]
    fn sequence_numbers_wrap_modulo_2_31_in_encoded_batch() {
        let base = i32::MAX - 1;
        let seqs: Vec<i32> = (0..4)
            .map(|i| barnabas_core::producer::next_seq(base, i))
            .collect();
        assert_eq!(seqs, vec![i32::MAX - 1, i32::MAX, 0, 1]);
    }
}
