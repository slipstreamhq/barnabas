//! KIP-848 consumer group protocol on a socket (`ConsumerGroupHeartbeat`, API 68).
//!
//! Plugs directly behind [`crate::group::GroupProtocol`] alongside
//! [`crate::group::ClassicProtocol`], delegating all membership, fencing, and
//! cooperative reconciliation logic to [`barnabas_core::kip848::Kip848Member`].

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use barnabas_core::group::TopicPartition;
use barnabas_core::kip848::{codes, Kip848Member, Kip848Outcome, Kip848State, LEAVE_EPOCH};
use kafka_protocol::messages::{
    consumer_group_heartbeat_request::TopicPartitions as ReqTopicPartitions,
    offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic},
    offset_fetch_request::{
        OffsetFetchRequestGroup, OffsetFetchRequestTopic, OffsetFetchRequestTopics,
    },
    ApiKey, ConsumerGroupHeartbeatRequest, ConsumerGroupHeartbeatResponse, FindCoordinatorResponse,
    GroupId, OffsetCommitRequest, OffsetCommitResponse, OffsetFetchRequest, OffsetFetchResponse,
    TopicName,
};
use kafka_protocol::protocol::StrBytes;

use crate::cluster::{find_coordinator_request, parse_find_coordinator_response, Cluster};
use crate::group::{GroupMetadata, GroupProtocol, Membership};
use crate::{Error, Result, Transport};

const COORDINATOR_RETRIES: usize = 40;
const COORDINATOR_BACKOFF: Duration = Duration::from_millis(250);
const METADATA_RETRIES: usize = 40;
const METADATA_BACKOFF: Duration = Duration::from_millis(5);
const METADATA_BACKOFF_MAX: Duration = Duration::from_millis(250);
const COORDINATOR_TIMEOUT: Duration = Duration::from_secs(30);
const UNSUPPORTED_VERSION_CODE: i16 = 35;

/// KIP-848 server-side-assigned consumer group protocol (`group.protocol=consumer`).
pub struct ConsumerGroupProtocol {
    member: Kip848Member,
    coordinator: Option<String>,
    rebalance_timeout_ms: i32,
    next_heartbeat_at: Option<Instant>,
}

impl ConsumerGroupProtocol {
    /// Create a KIP-848 consumer group protocol handler with a fresh
    /// client-generated UUID v4 `member_id` (required by Kafka 4.0+ v1 and
    /// accepted by Kafka 3.9 preview v0).
    ///
    /// # Errors
    /// If the OS CSPRNG fails while generating `member_id`.
    pub fn new(
        group_id: impl Into<String>,
        topics: Vec<String>,
        server_assignor: Option<String>,
    ) -> Result<Self> {
        let member_id = generate_kip848_member_id()?;
        Ok(Self {
            member: Kip848Member::new(group_id, member_id, topics)
                .with_server_assignor(server_assignor),
            coordinator: None,
            rebalance_timeout_ms: 300_000,
            next_heartbeat_at: None,
        })
    }

    #[must_use]
    pub fn member(&self) -> &Kip848Member {
        &self.member
    }

    /// Configure KIP-345 static group membership (`instance_id`).
    pub fn set_group_instance_id(&mut self, id: Option<String>) {
        let member = std::mem::replace(
            &mut self.member,
            Kip848Member::new("", "", Vec::new()),
        );
        self.member = member.with_instance_id(id);
    }

    /// Configure consumer `rack_id` for rack-aware server-side assignment.
    pub fn set_rack_id(&mut self, rack_id: Option<String>) {
        let member = std::mem::replace(
            &mut self.member,
            Kip848Member::new("", "", Vec::new()),
        );
        self.member = member.with_rack_id(rack_id);
    }

    /// Configure `rebalance_timeout_ms` reported to the group coordinator.
    pub fn set_rebalance_timeout(&mut self, ms: i32) {
        self.rebalance_timeout_ms = ms.max(1);
    }

    async fn retry_backoff<T: Transport>(attempt: usize) {
        let shift = u32::try_from(attempt).unwrap_or(u32::MAX).min(16);
        let delay = METADATA_BACKOFF
            .saturating_mul(1u32 << shift)
            .min(METADATA_BACKOFF_MAX);
        T::sleep(delay).await;
    }

    async fn coordinator_addr<T: Transport>(&mut self, cluster: &mut Cluster<T>) -> Result<String> {
        if let Some(addr) = &self.coordinator {
            return Ok(addr.clone());
        }
        let group_id = self.member.group_id().to_owned();
        for _ in 0..COORDINATOR_RETRIES {
            let (version, resp): (i16, FindCoordinatorResponse) = cluster
                .call_any_coordinator_negotiated(ApiKey::FindCoordinator, 4, |v| {
                    find_coordinator_request(v, &group_id, 0)
                })
                .await?;
            let (code, addr) = parse_find_coordinator_response(version, &resp);
            match code {
                codes::NONE => {
                    self.coordinator = Some(addr.clone());
                    return Ok(addr);
                }
                codes::COORDINATOR_NOT_AVAILABLE
                | codes::COORDINATOR_LOAD_IN_PROGRESS
                | codes::NOT_COORDINATOR => {
                    T::sleep(COORDINATOR_BACKOFF).await;
                }
                code => crate::check("FindCoordinator", code)?,
            }
        }
        Err(Error::Broker {
            op: "FindCoordinator",
            code: codes::COORDINATOR_NOT_AVAILABLE,
            disposition: barnabas_core::Disposition::Retry,
        })
    }

    /// Encode owned `TopicPartition`s as `Vec<ReqTopicPartitions>` grouped by
    /// Kafka topic UUID, refreshing topic metadata first if any owned topic's
    /// UUID is missing.
    async fn encode_owned_topic_partitions<T: Transport>(
        &self,
        cluster: &mut Cluster<T>,
        owned: &[TopicPartition],
    ) -> Result<Vec<ReqTopicPartitions>> {
        if owned.is_empty() {
            return Ok(Vec::new());
        }
        let missing_names: Vec<String> = owned
            .iter()
            .map(|tp| &tp.topic)
            .filter(|name| cluster.metadata().topic_id(name).is_none())
            .cloned()
            .collect();
        if !missing_names.is_empty() {
            let _ = cluster
                .refresh_topic_ids_via_coordinator(&missing_names, &[])
                .await;
        }
        let mut by_id: BTreeMap<uuid::Uuid, Vec<i32>> = BTreeMap::new();
        for tp in owned {
            if let Some(id) = cluster.metadata().topic_id(&tp.topic) {
                by_id.entry(id).or_default().push(tp.partition);
            }
        }
        Ok(by_id
            .into_iter()
            .map(|(topic_id, mut partitions)| {
                partitions.sort_unstable();
                partitions.dedup();
                let mut entry = ReqTopicPartitions::default();
                entry.topic_id = topic_id;
                entry.partitions = partitions;
                entry
            })
            .collect())
    }

    /// Resolve topic UUIDs returned in `ConsumerGroupHeartbeatResponse.assignment`
    /// back to topic names, refreshing `Metadata` once via the coordinator pool
    /// if any UUID is not yet cached.
    async fn resolve_assignment<T: Transport>(
        &self,
        cluster: &mut Cluster<T>,
        assignment: &kafka_protocol::messages::consumer_group_heartbeat_response::Assignment,
    ) -> Vec<TopicPartition> {
        let missing_ids: Vec<uuid::Uuid> = assignment
            .topic_partitions
            .iter()
            .map(|tp| tp.topic_id)
            .filter(|id| !id.is_nil() && cluster.metadata().topic_name(*id).is_none())
            .collect();
        if !missing_ids.is_empty() {
            let _ = cluster
                .refresh_topic_ids_via_coordinator(self.member.topics(), &missing_ids)
                .await;
        }
        let mut resolved = Vec::new();
        for tp in &assignment.topic_partitions {
            if let Some(name) = cluster.metadata().topic_name(tp.topic_id) {
                for &partition in &tp.partitions {
                    resolved.push(TopicPartition::new(name.to_owned(), partition));
                }
            }
        }
        resolved.sort();
        resolved.dedup();
        resolved
    }

    async fn send_heartbeat<T: Transport>(&mut self, cluster: &mut Cluster<T>) -> Result<Membership> {
        let addr = self.coordinator_addr(cluster).await?;
        if !cluster
            .coordinator_supports_api(&addr, ApiKey::ConsumerGroupHeartbeat)
            .await?
        {
            return Err(Error::Broker {
                op: "ConsumerGroupHeartbeat",
                code: UNSUPPORTED_VERSION_CODE,
                disposition: barnabas_core::Disposition::Fatal,
            });
        }

        // Pre-warm topic UUIDs on initial join so subsequent owned-partition
        // reporting already has cached topic UUIDs with zero extra round trip.
        if self.member.member_epoch() == 0 {
            let uncached: Vec<String> = self
                .member
                .topics()
                .iter()
                .filter(|t| cluster.metadata().topic_id(t).is_none())
                .cloned()
                .collect();
            if !uncached.is_empty() {
                let _ = cluster.refresh_topic_ids_via_coordinator(&uncached, &[]).await;
            }
        }

        let owned_wire = {
            let fields = self.member.prepare_heartbeat(self.rebalance_timeout_ms);
            match fields.owned_partitions {
                Some(owned) => {
                    let owned_cloned = owned.to_vec();
                    Some(
                        self.encode_owned_topic_partitions(cluster, &owned_cloned)
                            .await?,
                    )
                }
                None => None,
            }
        };

        let fields = self.member.prepare_heartbeat(self.rebalance_timeout_ms);
        let group_id = fields.group_id.to_owned();
        let member_id = fields.member_id.to_owned();
        let member_epoch = fields.member_epoch;
        let instance_id = fields.instance_id.map(str::to_owned);
        let rack_id = fields.rack_id.map(str::to_owned);
        let rebalance_timeout_ms = fields.rebalance_timeout_ms;
        let subscribed_topic_names: Option<Vec<TopicName>> =
            fields.subscribed_topic_names.map(|ts| {
                ts.iter()
                    .map(|t| TopicName(StrBytes::from_string(t.clone())))
                    .collect()
            });
        let server_assignor = fields.server_assignor.map(str::to_owned);

        let (_version, resp): (i16, ConsumerGroupHeartbeatResponse) = match cluster
            .call_coordinator_negotiated(
                &addr,
                ApiKey::ConsumerGroupHeartbeat,
                1,
                move |_ver| {
                    let mut req = ConsumerGroupHeartbeatRequest::default();
                    req.group_id = GroupId(StrBytes::from_string(group_id.clone()));
                    req.member_id = StrBytes::from_string(member_id.clone());
                    req.member_epoch = member_epoch;
                    req.instance_id = instance_id.clone().map(StrBytes::from_string);
                    req.rack_id = rack_id.clone().map(StrBytes::from_string);
                    req.rebalance_timeout_ms = rebalance_timeout_ms;
                    req.subscribed_topic_names = subscribed_topic_names.clone();
                    req.subscribed_topic_regex = None;
                    req.server_assignor = server_assignor.clone().map(StrBytes::from_string);
                    req.topic_partitions = owned_wire.clone();
                    req
                },
                COORDINATOR_TIMEOUT,
            )
            .await
        {
            Ok(pair) => pair,
            Err(e) if e.is_fast_transport_failure() => {
                self.coordinator = None;
                self.member.mark_full_state_dirty();
                self.next_heartbeat_at = None;
                T::sleep(COORDINATOR_BACKOFF).await;
                return Ok(Membership::InProgress);
            }
            Err(e) if e.is_broker_unreachable() => {
                self.coordinator = None;
                self.member.mark_full_state_dirty();
                self.next_heartbeat_at = None;
                return Err(e);
            }
            Err(e) => return Err(e),
        };

        let resolved_assignment = if resp.error_code == codes::NONE {
            match resp.assignment.as_ref() {
                Some(assign) => Some(self.resolve_assignment(cluster, assign).await),
                None => None,
            }
        } else {
            None
        };

        let outcome = self.member.on_heartbeat(
            resp.error_code,
            resp.member_id.as_ref().map(|s| s.as_str()),
            resp.member_epoch,
            resp.heartbeat_interval_ms,
            resolved_assignment,
        );

        let interval =
            Duration::from_millis(u64::try_from(self.member.heartbeat_interval_ms()).unwrap_or(5_000));
        self.next_heartbeat_at = Instant::now().checked_add(interval);

        match outcome {
            Kip848Outcome::Stable | Kip848Outcome::Assigned => {
                if self.member.member_epoch() > 0 {
                    Ok(Membership::Assigned(self.member.owned().to_vec()))
                } else {
                    Ok(Membership::InProgress)
                }
            }
            Kip848Outcome::Revoked => {
                self.next_heartbeat_at = None;
                let lost = self.member.take_lost();
                Ok(Membership::Revoked(lost))
            }
            Kip848Outcome::Retry => {
                self.next_heartbeat_at = None;
                T::sleep(COORDINATOR_BACKOFF).await;
                Ok(Membership::InProgress)
            }
            Kip848Outcome::FindCoordinator => {
                self.coordinator = None;
                self.next_heartbeat_at = None;
                T::sleep(COORDINATOR_BACKOFF).await;
                Ok(Membership::InProgress)
            }
            Kip848Outcome::Rejoin => {
                self.next_heartbeat_at = None;
                let lost = self.member.take_lost();
                if !lost.is_empty() {
                    Ok(Membership::Revoked(lost))
                } else {
                    Ok(Membership::InProgress)
                }
            }
            Kip848Outcome::Fatal(code) => {
                let _ = self.member.take_lost();
                crate::check("ConsumerGroupHeartbeat", code).map(|()| Membership::InProgress)
            }
        }
    }

    async fn commit_offsets<T: Transport>(
        &mut self,
        cluster: &mut Cluster<T>,
        offsets: &BTreeMap<TopicPartition, i64>,
    ) -> Result<()> {
        if let Some(code) = self.member.fenced_code() {
            return Err(Error::Broker {
                op: "OffsetCommit",
                code,
                disposition: barnabas_core::Disposition::Fatal,
            });
        }
        if offsets.is_empty() {
            return Ok(());
        }
        if !self.member.can_commit() {
            return Err(Error::Broker {
                op: "OffsetCommit",
                code: barnabas_core::member::codes::REBALANCE_IN_PROGRESS,
                disposition: barnabas_core::Disposition::Retry,
            });
        }

        let mut by_topic: BTreeMap<String, Vec<OffsetCommitRequestPartition>> = BTreeMap::new();
        for (tp, offset) in offsets {
            let mut partition = OffsetCommitRequestPartition::default();
            partition.partition_index = tp.partition;
            partition.committed_offset = *offset;
            partition.committed_leader_epoch = -1;
            by_topic
                .entry(tp.topic.clone())
                .or_default()
                .push(partition);
        }

        let mut req = OffsetCommitRequest::default();
        req.group_id = GroupId(StrBytes::from_string(self.member.group_id().to_owned()));
        req.generation_id_or_member_epoch = self.member.member_epoch();
        req.member_id = StrBytes::from_string(self.member.member_id().to_owned());
        req.group_instance_id = self
            .member
            .instance_id()
            .map(|id| StrBytes::from_string(id.to_owned()));
        req.topics = by_topic
            .into_iter()
            .map(|(name, partitions)| {
                let mut topic = OffsetCommitRequestTopic::default();
                topic.name = TopicName(StrBytes::from_string(name));
                topic.partitions = partitions;
                topic
            })
            .collect();

        for attempt in 0..METADATA_RETRIES {
            let addr = self.coordinator_addr(cluster).await?;
            let resp: OffsetCommitResponse = match cluster
                .call_coordinator(&addr, ApiKey::OffsetCommit, 9, &req, COORDINATOR_TIMEOUT)
                .await
            {
                Ok(resp) => resp,
                Err(e) if e.is_broker_unreachable() => {
                    self.coordinator = None;
                    if e.is_fast_transport_failure() && attempt + 1 < METADATA_RETRIES {
                        Self::retry_backoff::<T>(attempt).await;
                        continue;
                    }
                    return Err(e);
                }
                Err(e) => return Err(e),
            };
            let returned_partitions: usize = resp.topics.iter().map(|t| t.partitions.len()).sum();
            if returned_partitions == 0 {
                return Err(Error::Missing("OffsetCommit partition result"));
            }

            let mut fatal_code: Option<i16> = None;
            let mut retry_code: Option<i16> = None;
            let mut reset_coordinator = false;
            for topic in &resp.topics {
                for partition in &topic.partitions {
                    let code = partition.error_code;
                    if code == codes::NONE {
                        continue;
                    }
                    let ec = barnabas_core::ErrorCode(code);
                    match ec.disposition() {
                        barnabas_core::Disposition::FindCoordinator => {
                            reset_coordinator = true;
                            retry_code = Some(code);
                        }
                        barnabas_core::Disposition::RefreshMetadata
                        | barnabas_core::Disposition::Retry => {
                            if code == codes::COORDINATOR_NOT_AVAILABLE {
                                reset_coordinator = true;
                            }
                            retry_code.get_or_insert(code);
                        }
                        barnabas_core::Disposition::Fatal | barnabas_core::Disposition::Ok => {
                            fatal_code.get_or_insert(code);
                        }
                    }
                }
            }
            if let Some(code) = fatal_code {
                self.member.on_commit_error(code);
                if matches!(code, codes::FENCED_INSTANCE_ID | codes::UNRELEASED_INSTANCE_ID) {
                    let _ = self.member.take_lost();
                }
                return crate::check("OffsetCommit", code);
            }
            let Some(code) = retry_code else {
                return Ok(());
            };
            if reset_coordinator
                || (code == codes::COORDINATOR_LOAD_IN_PROGRESS && attempt + 1 == METADATA_RETRIES)
            {
                self.coordinator = None;
            }
            if attempt + 1 < METADATA_RETRIES {
                Self::retry_backoff::<T>(attempt).await;
                continue;
            }
            self.member.on_commit_error(code);
            return crate::check("OffsetCommit", code);
        }
        unreachable!("the loop returns on its last attempt")
    }

    async fn fetch_offsets<T: Transport>(
        &mut self,
        cluster: &mut Cluster<T>,
        partitions: &[TopicPartition],
    ) -> Result<BTreeMap<TopicPartition, i64>> {
        if partitions.is_empty() {
            return Ok(BTreeMap::new());
        }

        let mut by_topic: BTreeMap<String, Vec<i32>> = BTreeMap::new();
        for tp in partitions {
            by_topic
                .entry(tp.topic.clone())
                .or_default()
                .push(tp.partition);
        }

        let group_id = self.member.group_id().to_owned();
        let member_id = self.member.member_id().to_owned();
        let member_epoch = self.member.member_epoch();

        for attempt in 0..METADATA_RETRIES {
            let addr = self.coordinator_addr(cluster).await?;
            let (version, resp): (i16, OffsetFetchResponse) = match cluster
                .call_coordinator_negotiated(
                    &addr,
                    ApiKey::OffsetFetch,
                    9,
                    |ver| {
                        let mut req = OffsetFetchRequest::default();
                        req.require_stable = ver >= 7;
                        if ver >= 8 {
                            let mut grp = OffsetFetchRequestGroup::default();
                            grp.group_id = GroupId(StrBytes::from_string(group_id.clone()));
                            if ver >= 9 && member_epoch > 0 {
                                grp.member_id = Some(StrBytes::from_string(member_id.clone()));
                                grp.member_epoch = member_epoch;
                            }
                            grp.topics = Some(
                                by_topic
                                    .iter()
                                    .map(|(name, parts)| {
                                        let mut t = OffsetFetchRequestTopics::default();
                                        t.name = TopicName(StrBytes::from_string(name.clone()));
                                        t.partition_indexes = parts.clone();
                                        t
                                    })
                                    .collect(),
                            );
                            req.groups = vec![grp];
                        } else {
                            req.group_id = GroupId(StrBytes::from_string(group_id.clone()));
                            req.topics = Some(
                                by_topic
                                    .iter()
                                    .map(|(name, parts)| {
                                        let mut t = OffsetFetchRequestTopic::default();
                                        t.name = TopicName(StrBytes::from_string(name.clone()));
                                        t.partition_indexes = parts.clone();
                                        t
                                    })
                                    .collect(),
                            );
                        }
                        req
                    },
                    COORDINATOR_TIMEOUT,
                )
                .await
            {
                Ok(pair) => pair,
                Err(e) if e.is_broker_unreachable() => {
                    self.coordinator = None;
                    if e.is_fast_transport_failure() && attempt + 1 < METADATA_RETRIES {
                        Self::retry_backoff::<T>(attempt).await;
                        continue;
                    }
                    return Err(e);
                }
                Err(e) => return Err(e),
            };

            let (top_err, entries): (i16, Vec<(String, i32, i64, i16)>) = if version >= 8 {
                let Some(grp) = resp.groups.first() else {
                    return Err(Error::Missing("OffsetFetch group response"));
                };
                let mut rows = Vec::new();
                for t in &grp.topics {
                    let name = t.name.0.to_string();
                    for p in &t.partitions {
                        rows.push((name.clone(), p.partition_index, p.committed_offset, p.error_code));
                    }
                }
                (grp.error_code, rows)
            } else {
                let mut rows = Vec::new();
                for t in &resp.topics {
                    let name = t.name.0.to_string();
                    for p in &t.partitions {
                        rows.push((name.clone(), p.partition_index, p.committed_offset, p.error_code));
                    }
                }
                (resp.error_code, rows)
            };

            if top_err != codes::NONE {
                let ec = barnabas_core::ErrorCode(top_err);
                match ec.disposition() {
                    barnabas_core::Disposition::FindCoordinator => {
                        self.coordinator = None;
                        if attempt + 1 < METADATA_RETRIES {
                            Self::retry_backoff::<T>(attempt).await;
                            continue;
                        }
                    }
                    barnabas_core::Disposition::RefreshMetadata
                    | barnabas_core::Disposition::Retry => {
                        if top_err == codes::COORDINATOR_NOT_AVAILABLE
                            || (top_err == codes::COORDINATOR_LOAD_IN_PROGRESS
                                && attempt + 1 == METADATA_RETRIES)
                        {
                            self.coordinator = None;
                        }
                        if attempt + 1 < METADATA_RETRIES {
                            Self::retry_backoff::<T>(attempt).await;
                            continue;
                        }
                    }
                    barnabas_core::Disposition::Fatal | barnabas_core::Disposition::Ok => {}
                }
                return crate::check("OffsetFetch", top_err).map(|()| BTreeMap::new());
            }

            let mut fatal_code: Option<i16> = None;
            let mut retry_code: Option<i16> = None;
            let mut reset_coordinator = false;
            for &(_, _, _, code) in &entries {
                if code == codes::NONE {
                    continue;
                }
                let ec = barnabas_core::ErrorCode(code);
                match ec.disposition() {
                    barnabas_core::Disposition::FindCoordinator => {
                        reset_coordinator = true;
                        retry_code = Some(code);
                    }
                    barnabas_core::Disposition::RefreshMetadata
                    | barnabas_core::Disposition::Retry => {
                        if code == codes::COORDINATOR_NOT_AVAILABLE {
                            reset_coordinator = true;
                        }
                        retry_code.get_or_insert(code);
                    }
                    barnabas_core::Disposition::Fatal | barnabas_core::Disposition::Ok => {
                        fatal_code.get_or_insert(code);
                    }
                }
            }
            if let Some(code) = fatal_code {
                return crate::check("OffsetFetch partition", code).map(|()| BTreeMap::new());
            }
            if let Some(code) = retry_code {
                if reset_coordinator
                    || (code == codes::COORDINATOR_LOAD_IN_PROGRESS
                        && attempt + 1 == METADATA_RETRIES)
                {
                    self.coordinator = None;
                }
                if attempt + 1 < METADATA_RETRIES {
                    Self::retry_backoff::<T>(attempt).await;
                    continue;
                }
                return crate::check("OffsetFetch partition", code).map(|()| BTreeMap::new());
            }

            let mut out = BTreeMap::new();
            for (name, partition, offset, _) in entries {
                if offset >= 0 {
                    out.insert(TopicPartition::new(name, partition), offset);
                }
            }
            return Ok(out);
        }
        unreachable!("the loop returns on its last attempt")
    }
}

impl<T: Transport> GroupProtocol<T> for ConsumerGroupProtocol {
    async fn advance(&mut self, cluster: &mut Cluster<T>) -> Result<Membership> {
        if let Some(code) = self.member.fenced_code() {
            return Err(Error::Broker {
                op: "ConsumerGroupHeartbeat",
                code,
                disposition: barnabas_core::Disposition::Fatal,
            });
        }
        let pending_lost = self.member.take_lost();
        if !pending_lost.is_empty() {
            return Ok(Membership::Revoked(pending_lost));
        }
        if !self.member.needs_immediate_heartbeat()
            && self.next_heartbeat_at.is_some_and(|at| Instant::now() < at)
        {
            return Ok(Membership::Assigned(self.member.owned().to_vec()));
        }
        self.send_heartbeat(cluster).await
    }

    async fn leave(&mut self, cluster: &mut Cluster<T>) -> Result<()> {
        if self.member.state() == Kip848State::Fenced || self.member.member_epoch() <= 0 {
            self.member.on_leave();
            return Ok(());
        }
        if let Ok(addr) = self.coordinator_addr(cluster).await {
            let group_id = self.member.group_id().to_owned();
            let member_id = self.member.member_id().to_owned();
            let instance_id = self.member.instance_id().map(str::to_owned);
            let _: std::result::Result<(i16, ConsumerGroupHeartbeatResponse), Error> = cluster
                .call_coordinator_negotiated(
                    &addr,
                    ApiKey::ConsumerGroupHeartbeat,
                    1,
                    move |_ver| {
                        let mut req = ConsumerGroupHeartbeatRequest::default();
                        req.group_id = GroupId(StrBytes::from_string(group_id.clone()));
                        req.member_id = StrBytes::from_string(member_id.clone());
                        req.member_epoch = LEAVE_EPOCH;
                        req.instance_id = instance_id.clone().map(StrBytes::from_string);
                        req.rebalance_timeout_ms = -1;
                        req.topic_partitions = Some(Vec::new());
                        req
                    },
                    COORDINATOR_TIMEOUT,
                )
                .await;
        }
        self.member.on_leave();
        Ok(())
    }

    async fn commit(
        &mut self,
        cluster: &mut Cluster<T>,
        offsets: &BTreeMap<TopicPartition, i64>,
    ) -> Result<()> {
        self.commit_offsets(cluster, offsets).await
    }

    fn topics(&self) -> Vec<String> {
        self.member.topics().to_vec()
    }

    fn request_rejoin(&mut self) {
        self.member.mark_full_state_dirty();
        self.next_heartbeat_at = None;
    }

    fn force_heartbeat(&mut self) {
        self.next_heartbeat_at = None;
    }

    fn group_metadata(&self) -> Option<GroupMetadata> {
        if !self.member.can_commit() {
            return None;
        }
        Some(GroupMetadata {
            group_id: self.member.group_id().to_owned(),
            generation_id: self.member.member_epoch(),
            member_id: self.member.member_id().to_owned(),
            group_instance_id: self.member.instance_id().map(str::to_owned),
        })
    }

    async fn committed(
        &mut self,
        cluster: &mut Cluster<T>,
        partitions: &[TopicPartition],
    ) -> Result<BTreeMap<TopicPartition, i64>> {
        self.fetch_offsets(cluster, partitions).await
    }
}

/// Generate a Kafka-compatible 22-character URL-safe unpadded base64 UUID v4
/// string (`Uuid.randomUuid().toString()` in Apache Kafka 4.0 KIP-1082).
pub(crate) fn generate_kip848_member_id() -> Result<String> {
    let mut raw = [0u8; 16];
    getrandom::fill(&mut raw)
        .map_err(|e| Error::Core(barnabas_core::Error::Codec(format!("OS CSPRNG: {e}"))))?;
    // RFC 4122 UUID version 4 & variant 1 bits.
    raw[6] = (raw[6] & 0x0f) | 0x40;
    raw[8] = (raw[8] & 0x3f) | 0x80;
    Ok(base64url_nopad(&raw))
}

fn base64url_nopad(data: &[u8]) -> String {
    const B64URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b0 = chunk[0];
        let b1 = *chunk.get(1).unwrap_or(&0);
        let b2 = *chunk.get(2).unwrap_or(&0);
        let n = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
        out.push(B64URL[((n >> 18) & 63) as usize] as char);
        out.push(B64URL[((n >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(B64URL[((n >> 6) & 63) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(B64URL[(n & 63) as usize] as char);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kip848_member_id_is_22_char_url_safe_unique() {
        let a = generate_kip848_member_id().expect("uuid a");
        let b = generate_kip848_member_id().expect("uuid b");
        assert_eq!(a.len(), 22);
        assert_eq!(b.len(), 22);
        assert_ne!(a, b);
        assert!(a
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_'));
    }
}
