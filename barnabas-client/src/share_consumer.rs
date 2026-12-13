//! KIP-932 Share Groups (Queues for Kafka 4.1+) client: [`ShareConsumer`],
//! [`ShareConsumerBuilder`], and [`ShareRecord`].
//!
//! Enables point-to-point competing-consumer queueing over standard Kafka
//! topics: multiple `ShareConsumer` instances in the same share group
//! concurrently acquire disjoint records from the **same** partition, process
//! them in parallel, and acknowledge each record individually as
//! [`AcknowledgeType::Accept`], [`AcknowledgeType::Release`] (redeliver with
//! incremented `delivery_count`), or [`AcknowledgeType::Reject`] (archive
//! poison pill).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{Duration, Instant};

use barnabas_core::group::TopicPartition;
use barnabas_core::share::{
    decode_acquired_records, to_share_ack_batches, to_share_fetch_ack_batches, AcknowledgeType,
    ShareGroupMember, ShareHeartbeatOutcome, ShareMemberState,
};
use barnabas_core::{Disposition, ErrorCode};
use bytes::Bytes;
use kafka_protocol::messages::share_acknowledge_request::{AcknowledgePartition, AcknowledgeTopic};
use kafka_protocol::messages::share_fetch_request::{FetchPartition, FetchTopic, ForgottenTopic};
use kafka_protocol::messages::{
    ApiKey, FindCoordinatorResponse, GroupId, ShareAcknowledgeRequest, ShareAcknowledgeResponse,
    ShareFetchRequest, ShareFetchResponse, ShareGroupHeartbeatRequest, ShareGroupHeartbeatResponse,
    TopicName,
};
use kafka_protocol::protocol::StrBytes;
use uuid::Uuid;

use crate::cluster::{find_coordinator_request, parse_find_coordinator_response};
use crate::{Cluster, Credentials, Error, Result, Transport};

const DEFAULT_MAX_WAIT: Duration = Duration::from_millis(250);
const DEFAULT_MAX_BYTES: i32 = 1024 * 1024;
const DEFAULT_PARTITION_MAX_BYTES: i32 = 1024 * 1024;
const DEFAULT_MAX_RECORDS: i32 = 500;
const COORDINATOR_RETRY_ATTEMPTS: usize = 20;
const COORDINATOR_RETRY_BACKOFF: Duration = Duration::from_millis(100);

/// One record acquired from a KIP-932 Share Group queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareRecord {
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: i32,
    /// Record offset within the partition.
    pub offset: i64,
    /// Record timestamp in milliseconds since Unix epoch.
    pub timestamp_ms: i64,
    /// 1-based broker delivery count (`1` initially, `2+` after `Release` or
    /// acquisition lock timeout).
    pub delivery_count: i16,
    /// Optional record key.
    pub key: Option<Bytes>,
    /// Optional record value.
    pub value: Option<Bytes>,
    /// Preserved KIP-82 record headers.
    pub headers: Vec<(Bytes, Option<Bytes>)>,
}

/// Staged builder for [`ShareConsumer`].
pub struct ShareConsumerBuilder<T: Transport> {
    transport: T,
    bootstrap: Vec<String>,
    client_id: String,
    group_id: String,
    rack_id: Option<String>,
    credentials: Option<Credentials>,
    max_wait: Duration,
    max_bytes: i32,
    partition_max_bytes: i32,
    max_records: i32,
    batch_size: i32,
    explicit_acknowledgement: bool,
    topics: Vec<String>,
}

impl<T: Transport> ShareConsumerBuilder<T> {
    #[must_use]
    pub fn new(transport: T) -> Self {
        Self {
            transport,
            bootstrap: Vec::new(),
            client_id: String::from("barnabas-share"),
            group_id: String::new(),
            rack_id: None,
            credentials: None,
            max_wait: DEFAULT_MAX_WAIT,
            max_bytes: DEFAULT_MAX_BYTES,
            partition_max_bytes: DEFAULT_PARTITION_MAX_BYTES,
            max_records: DEFAULT_MAX_RECORDS,
            batch_size: DEFAULT_MAX_RECORDS,
            explicit_acknowledgement: false,
            topics: Vec::new(),
        }
    }

    #[must_use]
    pub fn bootstrap<I, S>(mut self, addrs: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.bootstrap = addrs.into_iter().map(Into::into).collect();
        self
    }

    #[must_use]
    pub fn client_id(mut self, id: impl Into<String>) -> Self {
        self.client_id = id.into();
        self
    }

    #[must_use]
    pub fn group_id(mut self, group_id: impl Into<String>) -> Self {
        self.group_id = group_id.into();
        self
    }

    #[must_use]
    pub fn rack_id(mut self, rack_id: impl Into<String>) -> Self {
        let r = rack_id.into();
        if !r.is_empty() {
            self.rack_id = Some(r);
        }
        self
    }

    #[must_use]
    pub fn credentials(mut self, creds: Credentials) -> Self {
        self.credentials = Some(creds);
        self
    }

    #[must_use]
    pub fn max_wait(mut self, max_wait: Duration) -> Self {
        self.max_wait = max_wait;
        self
    }

    #[must_use]
    pub fn max_records(mut self, max_records: i32) -> Self {
        self.max_records = max_records.max(1);
        self.batch_size = self.batch_size.min(self.max_records).max(1);
        self
    }

    #[must_use]
    pub fn batch_size(mut self, batch_size: i32) -> Self {
        self.batch_size = batch_size.max(1);
        self
    }

    #[must_use]
    pub fn explicit_acknowledgement(mut self, explicit: bool) -> Self {
        self.explicit_acknowledgement = explicit;
        self
    }

    #[must_use]
    pub fn subscribe<I, S>(mut self, topics: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.topics = topics.into_iter().map(Into::into).collect();
        self
    }

    /// Connects to the cluster and constructs a [`ShareConsumer`].
    ///
    /// # Errors
    /// If `group_id` is empty, bootstrap fails, or initial topic metadata fails.
    pub async fn build(self) -> Result<ShareConsumer<T>> {
        if self.group_id.is_empty() {
            return Err(Error::Core(barnabas_core::Error::Codec(String::from(
                "ShareConsumer requires a non-empty group_id",
            ))));
        }
        let cluster = Cluster::connect_with_credentials(
            self.transport,
            &self.bootstrap,
            &self.client_id,
            self.credentials,
        )
        .await?;
        let member_id = generate_share_member_id()?;
        let mut consumer = ShareConsumer {
            cluster,
            member: ShareGroupMember::new(self.group_id, member_id, Vec::new(), self.rack_id),
            coordinator: None,
            next_heartbeat_at: None,
            sessions: HashMap::new(),
            assigned_tps: Vec::new(),
            unacked_acquired: BTreeMap::new(),
            pending_acks: BTreeMap::new(),
            explicit_acknowledgement: self.explicit_acknowledgement,
            max_wait_ms: i32::try_from(self.max_wait.as_millis())
                .unwrap_or(i32::MAX)
                .max(1),
            max_bytes: self.max_bytes,
            partition_max_bytes: self.partition_max_bytes,
            max_records: self.max_records,
            batch_size: self.batch_size,
            acquisition_lock_timeout: None,
        };
        if !self.topics.is_empty() {
            consumer.subscribe(self.topics).await?;
        }
        Ok(consumer)
    }
}

#[derive(Default)]
struct ShareSession {
    epoch: i32,
    partitions: BTreeSet<(Uuid, i32)>,
}

impl ShareSession {
    fn advance_epoch(&mut self) {
        self.epoch = if self.epoch <= 0 || self.epoch == i32::MAX {
            1
        } else {
            self.epoch + 1
        };
    }

    fn reset(&mut self) {
        self.epoch = 0;
        self.partitions.clear();
    }
}

/// KIP-932 Share Group queue consumer pinned to one runtime core.
pub struct ShareConsumer<T: Transport> {
    cluster: Cluster<T>,
    member: ShareGroupMember,
    coordinator: Option<String>,
    next_heartbeat_at: Option<Instant>,
    sessions: HashMap<String, ShareSession>,
    assigned_tps: Vec<(Uuid, TopicPartition)>,
    unacked_acquired: BTreeMap<TopicPartition, BTreeSet<i64>>,
    pending_acks: BTreeMap<TopicPartition, BTreeMap<i64, AcknowledgeType>>,
    explicit_acknowledgement: bool,
    max_wait_ms: i32,
    max_bytes: i32,
    partition_max_bytes: i32,
    max_records: i32,
    batch_size: i32,
    acquisition_lock_timeout: Option<Duration>,
}

impl<T: Transport> ShareConsumer<T> {
    /// Starts a staged [`ShareConsumerBuilder`].
    #[must_use]
    pub fn builder(transport: T) -> ShareConsumerBuilder<T> {
        ShareConsumerBuilder::new(transport)
    }

    /// Whether the connected cluster advertises KIP-932 Share Group APIs
    /// (`ShareGroupHeartbeat` 76, `ShareFetch` 78, `ShareAcknowledge` 79).
    #[must_use]
    pub fn supports_share_groups(&self) -> bool {
        self.cluster.supports_share_groups()
    }

    /// Share group ID.
    #[must_use]
    pub fn group_id(&self) -> &str {
        self.member.group_id()
    }

    /// Client-generated KIP-932 member ID.
    #[must_use]
    pub fn member_id(&self) -> &str {
        self.member.member_id()
    }

    /// Current broker-assigned share group member epoch.
    #[must_use]
    pub fn member_epoch(&self) -> i32 {
        self.member.member_epoch()
    }

    /// Broker-reported acquisition lock timeout from the most recent `ShareFetch`.
    #[must_use]
    pub fn acquisition_lock_timeout(&self) -> Option<Duration> {
        self.acquisition_lock_timeout
    }

    /// Currently assigned `(topic, partition)` pairs.
    pub fn assignments(&self) -> impl Iterator<Item = (&str, i32)> {
        self.assigned_tps
            .iter()
            .map(|(_, tp)| (tp.topic.as_str(), tp.partition))
    }

    /// Returns the broker-assigned KIP-714 `client_instance_id` (UUID v4).
    ///
    /// # Errors
    /// If `GetTelemetrySubscriptions` fails.
    pub async fn client_instance_id(&mut self) -> Result<Uuid> {
        self.cluster.client_instance_id().await
    }

    /// Subscribes to `topics` in this share group and warms topic UUID metadata.
    ///
    /// # Errors
    /// If metadata refresh fails or the cluster lacks KIP-932 Share Group APIs.
    pub async fn subscribe(&mut self, topics: Vec<String>) -> Result<()> {
        for topic in &topics {
            let _ = self.cluster.refresh_metadata(topic).await;
        }
        self.member.set_subscribed_topics(topics);
        self.next_heartbeat_at = None;
        Ok(())
    }

    /// Queues an explicit acknowledgement (`Accept`, `Release`, or `Reject`) for
    /// one acquired record. Sent on [`Self::commit_sync`] or piggybacked onto
    /// the next [`Self::poll`].
    pub fn acknowledge(
        &mut self,
        topic: &str,
        partition: i32,
        offset: i64,
        ack_type: AcknowledgeType,
    ) {
        let tp = TopicPartition::new(topic, partition);
        if let Some(set) = self.unacked_acquired.get_mut(&tp) {
            set.remove(&offset);
            if set.is_empty() {
                self.unacked_acquired.remove(&tp);
            }
        }
        self.pending_acks
            .entry(tp)
            .or_default()
            .insert(offset, ack_type);
    }

    /// Drives the KIP-932 `ShareGroupHeartbeat` (if due or unjoined), piggybacks
    /// any pending/implicit acknowledgements, issues `ShareFetch` across assigned
    /// partition leaders, and returns acquired records with `delivery_count`.
    ///
    /// # Errors
    /// If the broker lacks KIP-932 APIs, coordinator/leader RPCs fail fatally,
    /// or a record batch fails CRC decoding.
    pub async fn poll(&mut self) -> Result<Vec<ShareRecord>> {
        if !self.supports_share_groups() {
            return Err(Error::Broker {
                op: "ShareGroupHeartbeat",
                code: 35, // UNSUPPORTED_VERSION
                disposition: Disposition::Fatal,
            });
        }

        if !self.explicit_acknowledgement {
            self.enqueue_implicit_accepts();
        }

        let need_hb = self.member.state() == ShareMemberState::Unjoined
            || self
                .next_heartbeat_at
                .is_none_or(|due| Instant::now() >= due);
        if need_hb {
            self.drive_heartbeat().await?;
        }

        if self.assigned_tps.is_empty() {
            // If we just joined and assignment is empty, allow a brief yield.
            return Ok(Vec::new());
        }

        // Group assigned partitions by current leader broker address.
        let mut by_broker: BTreeMap<String, Vec<(Uuid, TopicPartition)>> = BTreeMap::new();
        for (tid, tp) in self.assigned_tps.clone() {
            match self.cluster.leader_addr(&tp.topic, tp.partition).await {
                Ok(addr) => {
                    by_broker.entry(addr).or_default().push((tid, tp));
                }
                Err(Error::NoLeader { .. }) => {
                    let _ = self.cluster.refresh_metadata(&tp.topic).await;
                }
                Err(e) => return Err(e),
            }
        }

        let mut records_out = Vec::new();
        let mut remaining_budget = self.max_records;

        for (addr, broker_tps) in by_broker {
            if remaining_budget <= 0 {
                break;
            }
            let current_set: BTreeSet<(Uuid, i32)> = broker_tps
                .iter()
                .map(|(tid, tp)| (*tid, tp.partition))
                .collect();
            let tp_by_key: HashMap<(Uuid, i32), TopicPartition> = broker_tps
                .iter()
                .map(|(tid, tp)| ((*tid, tp.partition), tp.clone()))
                .collect();

            let mut session = self.sessions.remove(&addr).unwrap_or_default();
            let full_session = session.epoch == 0;
            if full_session {
                // KIP-932: an initial ShareFetch (share_session_epoch == 0) cannot
                // carry acknowledgement_batches; any prior session's locks were
                // already released by the broker when the session ended/expired.
                for (_, tp) in &broker_tps {
                    self.pending_acks.remove(tp);
                    self.unacked_acquired.remove(tp);
                }
            }

            let forgotten: Vec<(Uuid, i32)> = if full_session {
                Vec::new()
            } else {
                session
                    .partitions
                    .difference(&current_set)
                    .copied()
                    .collect()
            };

            let mut sent_acks: Vec<(TopicPartition, Vec<i64>)> = Vec::new();
            let mut fetch_topics_map: BTreeMap<Uuid, Vec<FetchPartition>> = BTreeMap::new();

            for (tid, tp) in &broker_tps {
                let is_new = full_session || !session.partitions.contains(&(*tid, tp.partition));
                let ack_map = self.pending_acks.get(tp);
                let has_acks = ack_map.is_some_and(|m| !m.is_empty());

                // In KIP-932 incremental share sessions, include a partition if it's
                // new to the session OR carries piggybacked acknowledgement batches.
                if is_new || has_acks {
                    let mut fp = FetchPartition::default();
                    fp.partition_index = tp.partition;
                    fp.partition_max_bytes = self.partition_max_bytes;
                    if let Some(acks) = ack_map {
                        if !acks.is_empty() {
                            fp.acknowledgement_batches = to_share_fetch_ack_batches(acks);
                            sent_acks.push((tp.clone(), acks.keys().copied().collect()));
                        }
                    }
                    fetch_topics_map.entry(*tid).or_default().push(fp);
                }
            }

            let mut req = ShareFetchRequest::default();
            req.group_id = Some(GroupId(StrBytes::from_string(
                self.member.group_id().to_owned(),
            )));
            req.member_id = Some(StrBytes::from_string(self.member.member_id().to_owned()));
            req.share_session_epoch = session.epoch;
            req.max_wait_ms = self.max_wait_ms;
            req.min_bytes = 1;
            req.max_bytes = self.max_bytes;
            req.max_records = remaining_budget;
            req.batch_size = self.batch_size.min(remaining_budget).max(1);
            req.topics = fetch_topics_map
                .into_iter()
                .map(|(topic_id, partitions)| {
                    let mut ft = FetchTopic::default();
                    ft.topic_id = topic_id;
                    ft.partitions = partitions;
                    ft
                })
                .collect();

            let mut forgotten_map: BTreeMap<Uuid, Vec<i32>> = BTreeMap::new();
            for (tid, p) in forgotten {
                forgotten_map.entry(tid).or_default().push(p);
            }
            req.forgotten_topics_data = forgotten_map
                .into_iter()
                .map(|(topic_id, partitions)| {
                    let mut f = ForgottenTopic::default();
                    f.topic_id = topic_id;
                    f.partitions = partitions;
                    f
                })
                .collect();

            let resp_res: Result<(i16, ShareFetchResponse)> = self
                .cluster
                .call_at_negotiated(&addr, ApiKey::ShareFetch, 1, |_| req.clone())
                .await;

            let resp = match resp_res {
                Ok((_, r)) => r,
                Err(e) if e.is_broker_unreachable() => {
                    session.reset();
                    self.sessions.insert(addr, session);
                    for (_, tp) in &broker_tps {
                        self.cluster.invalidate(&tp.topic, tp.partition);
                    }
                    return Err(e);
                }
                Err(e) => {
                    session.reset();
                    self.sessions.insert(addr, session);
                    return Err(e);
                }
            };

            let top_code = ErrorCode(resp.error_code);
            if top_code == ErrorCode::SHARE_SESSION_NOT_FOUND
                || top_code == ErrorCode::INVALID_SHARE_SESSION_EPOCH
            {
                session.reset();
                self.sessions.insert(addr, session);
                continue;
            }
            if !top_code.is_ok() {
                session.reset();
                self.sessions.insert(addr, session);
                return Err(Error::Broker {
                    op: "ShareFetch",
                    code: resp.error_code,
                    disposition: top_code.disposition(),
                });
            }

            session.advance_epoch();
            session.partitions = current_set;
            self.sessions.insert(addr, session);

            if resp.acquisition_lock_timeout_ms > 0 {
                self.acquisition_lock_timeout = Some(Duration::from_millis(
                    u64::try_from(resp.acquisition_lock_timeout_ms).unwrap_or(30_000),
                ));
            }

            // Remove piggybacked acks that were delivered in this ShareFetch.
            for (tp, offsets) in sent_acks {
                if let Some(m) = self.pending_acks.get_mut(&tp) {
                    for off in offsets {
                        m.remove(&off);
                    }
                    if m.is_empty() {
                        self.pending_acks.remove(&tp);
                    }
                }
            }

            for topic_resp in &resp.responses {
                for part_resp in &topic_resp.partitions {
                    let p_code = ErrorCode(part_resp.error_code);
                    let tp = tp_by_key
                        .get(&(topic_resp.topic_id, part_resp.partition_index))
                        .cloned()
                        .or_else(|| {
                            self.cluster
                                .metadata()
                                .topic_name(topic_resp.topic_id)
                                .map(|name| TopicPartition::new(name, part_resp.partition_index))
                        });
                    if !p_code.is_ok() {
                        if matches!(
                            p_code.disposition(),
                            Disposition::RefreshMetadata
                        ) {
                            if let Some(ref tp) = tp {
                                self.cluster.invalidate(&tp.topic, tp.partition);
                            }
                        }
                        continue;
                    }
                    let Some(tp) = tp else {
                        continue;
                    };
                    if let Some(ref raw) = part_resp.records {
                        let acquired = decode_acquired_records(raw, &part_resp.acquired_records)?;
                        let track_entry = self.unacked_acquired.entry(tp.clone()).or_default();
                        for rec in acquired {
                            track_entry.insert(rec.offset);
                            records_out.push(ShareRecord {
                                topic: tp.topic.clone(),
                                partition: tp.partition,
                                offset: rec.offset,
                                timestamp_ms: rec.timestamp_ms,
                                delivery_count: rec.delivery_count,
                                key: rec.key,
                                value: rec.value,
                                headers: rec.headers,
                            });
                            remaining_budget = remaining_budget.saturating_sub(1);
                        }
                    }
                }
            }
        }

        Ok(records_out)
    }

    /// Explicitly flushes all queued acknowledgements via `ShareAcknowledge`
    /// (API 79 v1) and returns the broker's per-partition acknowledgement error
    /// code (`0` = success, `126` = `INVALID_RECORD_STATE`).
    ///
    /// # Errors
    /// If a partition leader cannot be reached or top-level `ShareAcknowledge`
    /// returns a fatal error.
    pub async fn commit_sync(&mut self) -> Result<BTreeMap<TopicPartition, i16>> {
        if !self.explicit_acknowledgement {
            self.enqueue_implicit_accepts();
        }
        self.flush_acknowledgements(false).await
    }

    /// Gracefully closes this share consumer: flushes pending/implicit
    /// acknowledgements while closing every active broker share session
    /// (`share_session_epoch = -1`), then leaves the share group via
    /// `ShareGroupHeartbeat(member_epoch = -1)`.
    ///
    /// # Errors
    /// If the final `ShareGroupHeartbeat` leave fails unexpectedly.
    pub async fn close(&mut self) -> Result<()> {
        if !self.explicit_acknowledgement {
            self.enqueue_implicit_accepts();
        }
        let _ = self.flush_acknowledgements(true).await;

        if self.member.state() != ShareMemberState::Closed
            && self.member.state() != ShareMemberState::Unjoined
        {
            self.member.begin_leave();
            let _ = self.drive_heartbeat().await;
        }
        self.sessions.clear();
        self.assigned_tps.clear();
        self.unacked_acquired.clear();
        self.pending_acks.clear();
        Ok(())
    }

    fn enqueue_implicit_accepts(&mut self) {
        let unacked = std::mem::take(&mut self.unacked_acquired);
        for (tp, offsets) in unacked {
            let entry = self.pending_acks.entry(tp).or_default();
            for off in offsets {
                entry.entry(off).or_insert(AcknowledgeType::Accept);
            }
        }
    }

    async fn flush_acknowledgements(
        &mut self,
        close_sessions: bool,
    ) -> Result<BTreeMap<TopicPartition, i16>> {
        let mut results: BTreeMap<TopicPartition, i16> = BTreeMap::new();

        // Map pending acks to their broker leaders.
        type BrokerAckEntry = (Uuid, TopicPartition, BTreeMap<i64, AcknowledgeType>);
        let mut acks_by_broker: BTreeMap<String, Vec<BrokerAckEntry>> = BTreeMap::new();
        let pending = std::mem::take(&mut self.pending_acks);
        for (tp, offset_acks) in pending {
            if offset_acks.is_empty() {
                continue;
            }
            let Some(tid) = self.cluster.metadata().topic_id(&tp.topic) else {
                continue;
            };
            if let Ok(addr) = self.cluster.leader_addr(&tp.topic, tp.partition).await {
                acks_by_broker
                    .entry(addr)
                    .or_default()
                    .push((tid, tp, offset_acks));
            }
        }

        // If closing sessions, also include active session brokers with no pending acks.
        let mut target_brokers: BTreeSet<String> = acks_by_broker.keys().cloned().collect();
        if close_sessions {
            for (addr, s) in &self.sessions {
                if s.epoch > 0 {
                    target_brokers.insert(addr.clone());
                }
            }
        }

        for addr in target_brokers {
            let mut session = self.sessions.remove(&addr).unwrap_or_default();
            let broker_acks = acks_by_broker.remove(&addr).unwrap_or_default();
            if broker_acks.is_empty() && (!close_sessions || session.epoch <= 0) {
                self.sessions.insert(addr, session);
                continue;
            }
            // KIP-932: ShareAcknowledge requires an established session (epoch > 0) or -1 to close.
            let send_epoch = if close_sessions {
                -1
            } else if session.epoch > 0 {
                session.epoch
            } else {
                // No active session on this broker; re-stage acks for next ShareFetch.
                for (_, tp, map) in broker_acks {
                    self.pending_acks.insert(tp, map);
                }
                self.sessions.insert(addr, session);
                continue;
            };

            let mut topics_map: BTreeMap<Uuid, Vec<AcknowledgePartition>> = BTreeMap::new();
            let mut tp_lookup: HashMap<(Uuid, i32), TopicPartition> = HashMap::new();
            for (tid, tp, map) in broker_acks {
                tp_lookup.insert((tid, tp.partition), tp.clone());
                let mut ap = AcknowledgePartition::default();
                ap.partition_index = tp.partition;
                ap.acknowledgement_batches = to_share_ack_batches(&map);
                topics_map.entry(tid).or_default().push(ap);
            }

            let mut req = ShareAcknowledgeRequest::default();
            req.group_id = Some(GroupId(StrBytes::from_string(
                self.member.group_id().to_owned(),
            )));
            req.member_id = Some(StrBytes::from_string(self.member.member_id().to_owned()));
            req.share_session_epoch = send_epoch;
            req.topics = topics_map
                .into_iter()
                .map(|(topic_id, partitions)| {
                    let mut at = AcknowledgeTopic::default();
                    at.topic_id = topic_id;
                    at.partitions = partitions;
                    at
                })
                .collect();

            let resp_res: Result<(i16, ShareAcknowledgeResponse)> = self
                .cluster
                .call_at_negotiated(&addr, ApiKey::ShareAcknowledge, 1, |_| req.clone())
                .await;

            match resp_res {
                Ok((_, resp)) => {
                    let top = ErrorCode(resp.error_code);
                    if close_sessions
                        || top == ErrorCode::SHARE_SESSION_NOT_FOUND
                        || top == ErrorCode::INVALID_SHARE_SESSION_EPOCH
                    {
                        session.reset();
                    } else if top.is_ok() {
                        session.advance_epoch();
                    } else {
                        session.reset();
                        self.sessions.insert(addr, session);
                        return Err(Error::Broker {
                            op: "ShareAcknowledge",
                            code: resp.error_code,
                            disposition: top.disposition(),
                        });
                    }
                    for tr in &resp.responses {
                        for pr in &tr.partitions {
                            if let Some(tp) = tp_lookup.get(&(tr.topic_id, pr.partition_index)) {
                                results.insert(tp.clone(), pr.error_code);
                            }
                        }
                    }
                }
                Err(e) => {
                    session.reset();
                    self.sessions.insert(addr, session);
                    if !close_sessions {
                        return Err(e);
                    }
                    continue;
                }
            }
            self.sessions.insert(addr, session);
        }

        Ok(results)
    }

    async fn find_coordinator(&mut self) -> Result<String> {
        if let Some(ref addr) = self.coordinator {
            return Ok(addr.clone());
        }
        let group_id = self.member.group_id().to_owned();
        for attempt in 0..COORDINATOR_RETRY_ATTEMPTS {
            let (ver, resp): (i16, FindCoordinatorResponse) = self
                .cluster
                .call_any_coordinator_negotiated(ApiKey::FindCoordinator, 4, |v| {
                    find_coordinator_request(v, &group_id, 0)
                })
                .await?;
            let (code, addr) = parse_find_coordinator_response(ver, &resp);
            if code == 0 {
                self.coordinator = Some(addr.clone());
                return Ok(addr);
            }
            let ec = ErrorCode(code);
            if ec.disposition() == Disposition::Retry && attempt + 1 < COORDINATOR_RETRY_ATTEMPTS {
                T::sleep(COORDINATOR_RETRY_BACKOFF).await;
                continue;
            }
            return Err(Error::Broker {
                op: "FindCoordinator",
                code,
                disposition: ec.disposition(),
            });
        }
        Err(Error::Broker {
            op: "FindCoordinator",
            code: ErrorCode::COORDINATOR_NOT_AVAILABLE.0,
            disposition: Disposition::Retry,
        })
    }

    async fn drive_heartbeat(&mut self) -> Result<()> {
        for attempt in 0..COORDINATOR_RETRY_ATTEMPTS {
            let addr = self.find_coordinator().await?;
            let fields = self.member.next_heartbeat();
            let mut req = ShareGroupHeartbeatRequest::default();
            req.group_id = GroupId(StrBytes::from_string(self.member.group_id().to_owned()));
            req.member_id = StrBytes::from_string(fields.member_id);
            req.member_epoch = fields.member_epoch;
            req.rack_id = fields.rack_id.map(StrBytes::from_string);
            req.subscribed_topic_names = fields.subscribed_topic_names.map(|v| {
                v.into_iter()
                    .map(|name| TopicName(StrBytes::from_string(name)))
                    .collect()
            });

            let resp: ShareGroupHeartbeatResponse = match self
                .cluster
                .call_coordinator_negotiated(
                    &addr,
                    ApiKey::ShareGroupHeartbeat,
                    1,
                    |_| req.clone(),
                    Duration::from_secs(10),
                )
                .await
            {
                Ok((_, r)) => r,
                Err(e) if e.is_broker_unreachable() => {
                    self.coordinator = None;
                    if e.is_fast_transport_failure() && attempt + 1 < COORDINATOR_RETRY_ATTEMPTS {
                        T::sleep(COORDINATOR_RETRY_BACKOFF).await;
                        continue;
                    }
                    return Err(e);
                }
                Err(e) => return Err(e),
            };

            match self.member.apply_response(&resp) {
                ShareHeartbeatOutcome::Ok { assignment_changed } => {
                    self.next_heartbeat_at =
                        Some(Instant::now() + self.member.heartbeat_interval());
                    if assignment_changed {
                        self.resolve_assigned_tps().await?;
                    }
                    return Ok(());
                }
                ShareHeartbeatOutcome::RetryCoordinator => {
                    self.coordinator = None;
                    if attempt + 1 < COORDINATOR_RETRY_ATTEMPTS {
                        T::sleep(COORDINATOR_RETRY_BACKOFF).await;
                        continue;
                    }
                    return Err(Error::Broker {
                        op: "ShareGroupHeartbeat",
                        code: resp.error_code,
                        disposition: Disposition::FindCoordinator,
                    });
                }
                ShareHeartbeatOutcome::RejoinRequired => {
                    self.sessions.clear();
                    self.assigned_tps.clear();
                    self.unacked_acquired.clear();
                    self.pending_acks.clear();
                    if attempt + 1 < COORDINATOR_RETRY_ATTEMPTS {
                        continue;
                    }
                    return Err(Error::Broker {
                        op: "ShareGroupHeartbeat",
                        code: resp.error_code,
                        disposition: Disposition::Fatal,
                    });
                }
                ShareHeartbeatOutcome::Fatal(code) => {
                    return Err(Error::Broker {
                        op: "ShareGroupHeartbeat",
                        code,
                        disposition: ErrorCode(code).disposition(),
                    });
                }
            }
        }
        Ok(())
    }

    async fn resolve_assigned_tps(&mut self) -> Result<()> {
        let mut missing_ids: Vec<Uuid> = Vec::new();
        for &tid in self.member.assignment().keys() {
            if self.cluster.metadata().topic_name(tid).is_none() {
                missing_ids.push(tid);
            }
        }
        if !missing_ids.is_empty() {
            let _ = self
                .cluster
                .refresh_topic_ids_via_coordinator(&[], &missing_ids)
                .await;
        }
        let mut next = Vec::new();
        for (&tid, parts) in self.member.assignment() {
            if let Some(name) = self.cluster.metadata().topic_name(tid) {
                let topic_name = name.to_owned();
                for &p in parts {
                    next.push((tid, TopicPartition::new(&topic_name, p)));
                }
            }
        }
        self.assigned_tps = next;
        Ok(())
    }
}

fn generate_share_member_id() -> Result<String> {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes)
        .map_err(|e| Error::Core(barnabas_core::Error::Codec(format!("CSPRNG failed: {e}"))))?;
    bytes[6] = (bytes[6] & 0x0F) | 0x40;
    bytes[8] = (bytes[8] & 0x3F) | 0x80;
    let mut out = String::with_capacity(22);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0];
        let b1 = *chunk.get(1).unwrap_or(&0);
        let b2 = *chunk.get(2).unwrap_or(&0);
        let n = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((n >> 6) & 63) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(TABLE[(n & 63) as usize] as char);
        }
    }
    Ok(out)
}
