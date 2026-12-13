//! Sans-IO KIP-932 Share Group (Queues for Kafka) state machine,
//! acknowledgement batch compaction, and `AcquiredRecords` batch filtering.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use bytes::Bytes;
use kafka_protocol::messages::share_acknowledge_request;
use kafka_protocol::messages::share_fetch_request;
use kafka_protocol::messages::share_fetch_response::AcquiredRecords;
use kafka_protocol::messages::ShareGroupHeartbeatResponse;
use uuid::Uuid;

use crate::{ErrorCode, Result};

/// Minimum sane KIP-932 share group heartbeat interval (50 ms).
pub const MIN_SHARE_HEARTBEAT_INTERVAL_MS: u64 = 50;
/// Maximum sane KIP-932 share group heartbeat interval (60 s).
pub const MAX_SHARE_HEARTBEAT_INTERVAL_MS: u64 = 60_000;

/// Per-record KIP-932 delivery acknowledgement outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i8)]
pub enum AcknowledgeType {
    /// Record was processed successfully and is permanently acknowledged.
    Accept = 1,
    /// Transient processing failure: release the acquisition lock so the broker
    /// redelivers the record (with an incremented `delivery_count`).
    Release = 2,
    /// Permanent / poison-pill failure: reject and archive without redelivery.
    Reject = 3,
}

impl AcknowledgeType {
    /// Wire integer value in KIP-932 `AcknowledgementBatch.acknowledge_types`.
    #[must_use]
    pub const fn as_i8(self) -> i8 {
        self as i8
    }
}

/// Decoded KIP-932 share-group record paired with its broker acquisition metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcquiredRecord {
    /// Partition offset.
    pub offset: i64,
    /// Record timestamp in milliseconds since Unix epoch.
    pub timestamp_ms: i64,
    /// 1-based broker delivery attempt count (`1` on first delivery, `2+` after
    /// `Release` or acquisition lock timeout).
    pub delivery_count: i16,
    /// Optional record key.
    pub key: Option<Bytes>,
    /// Optional record value.
    pub value: Option<Bytes>,
    /// Preserved KIP-82 record headers.
    pub headers: Vec<(Bytes, Option<Bytes>)>,
}

/// Lifecycle state of a KIP-932 share group member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShareMemberState {
    /// Not yet joined (next heartbeat sends `member_epoch = 0`).
    Unjoined,
    /// Joined and receiving share-group partition assignments.
    Joined,
    /// Gracefully leaving (`member_epoch = -1`).
    Leaving,
    /// Terminally fenced or closed.
    Closed,
}

/// Delta fields for the next `ShareGroupHeartbeatRequest` (v1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareHeartbeatFields {
    /// Client-generated 22-char base64url UUID v4 `member_id`.
    pub member_id: String,
    /// Current `member_epoch` (`0` join, `>0` steady, `-1` leave).
    pub member_epoch: i32,
    /// `Some(...)` on join or change; `None` on steady delta heartbeats.
    pub rack_id: Option<String>,
    /// `Some(...)` on join or subscription change; `None` on steady delta heartbeats.
    pub subscribed_topic_names: Option<Vec<String>>,
}

/// Result of applying a `ShareGroupHeartbeatResponse`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShareHeartbeatOutcome {
    /// Heartbeat succeeded; `assignment_changed` is `true` when assigned
    /// `(topic_id, partition)` pairs changed.
    Ok { assignment_changed: bool },
    /// Member epoch was fenced (`110` / `25`); state reset to `Unjoined` (`epoch = 0`).
    RejoinRequired,
    /// Transient coordinator error (`14`, `15`, `16`).
    RetryCoordinator,
    /// Unrecoverable broker error code.
    Fatal(i16),
}

/// Sans-IO KIP-932 `ShareGroupHeartbeat` member state machine.
#[derive(Debug, Clone)]
pub struct ShareGroupMember {
    group_id: String,
    member_id: String,
    member_epoch: i32,
    rack_id: Option<String>,
    subscribed_topics: Vec<String>,
    sent_rack_id: Option<String>,
    sent_topics: Option<Vec<String>>,
    assignment: BTreeMap<Uuid, BTreeSet<i32>>,
    heartbeat_interval: Duration,
    state: ShareMemberState,
}

impl ShareGroupMember {
    /// Creates a new unjoined [`ShareGroupMember`] with a caller-generated
    /// `member_id` (22-char base64url UUID v4 per KIP-932 v1).
    #[must_use]
    pub fn new(
        group_id: impl Into<String>,
        member_id: impl Into<String>,
        subscribed_topics: Vec<String>,
        rack_id: Option<String>,
    ) -> Self {
        let mut topics = subscribed_topics;
        topics.sort();
        topics.dedup();
        Self {
            group_id: group_id.into(),
            member_id: member_id.into(),
            member_epoch: 0,
            rack_id,
            subscribed_topics: topics,
            sent_rack_id: None,
            sent_topics: None,
            assignment: BTreeMap::new(),
            heartbeat_interval: Duration::from_millis(500),
            state: ShareMemberState::Unjoined,
        }
    }

    #[must_use]
    pub fn group_id(&self) -> &str {
        &self.group_id
    }

    #[must_use]
    pub fn member_id(&self) -> &str {
        &self.member_id
    }

    #[must_use]
    pub fn member_epoch(&self) -> i32 {
        self.member_epoch
    }

    #[must_use]
    pub fn state(&self) -> ShareMemberState {
        self.state
    }

    #[must_use]
    pub fn heartbeat_interval(&self) -> Duration {
        self.heartbeat_interval
    }

    #[must_use]
    pub fn assignment(&self) -> &BTreeMap<Uuid, BTreeSet<i32>> {
        &self.assignment
    }

    /// Updates the subscribed topic list (sent on the next heartbeat delta).
    pub fn set_subscribed_topics(&mut self, mut topics: Vec<String>) {
        topics.sort();
        topics.dedup();
        self.subscribed_topics = topics;
    }

    /// Transitions into [`ShareMemberState::Leaving`] so the next heartbeat
    /// sends `member_epoch = -1`.
    pub fn begin_leave(&mut self) {
        if self.state != ShareMemberState::Closed {
            self.state = ShareMemberState::Leaving;
        }
    }

    /// Computes delta-encoded fields for the next `ShareGroupHeartbeatRequest`.
    #[must_use]
    pub fn next_heartbeat(&self) -> ShareHeartbeatFields {
        if self.state == ShareMemberState::Leaving {
            return ShareHeartbeatFields {
                member_id: self.member_id.clone(),
                member_epoch: -1,
                rack_id: None,
                subscribed_topic_names: None,
            };
        }
        let full = self.member_epoch == 0;
        let rack_id = if full || self.sent_rack_id != self.rack_id {
            self.rack_id.clone()
        } else {
            None
        };
        let subscribed_topic_names = if full
            || self.sent_topics.as_ref() != Some(&self.subscribed_topics)
        {
            Some(self.subscribed_topics.clone())
        } else {
            None
        };
        ShareHeartbeatFields {
            member_id: self.member_id.clone(),
            member_epoch: self.member_epoch,
            rack_id,
            subscribed_topic_names,
        }
    }

    /// Applies a `ShareGroupHeartbeatResponse` to the state machine.
    pub fn apply_response(&mut self, resp: &ShareGroupHeartbeatResponse) -> ShareHeartbeatOutcome {
        let code = ErrorCode(resp.error_code);
        if code.is_ok() {
            if let Some(ref mid) = resp.member_id {
                if !mid.is_empty() {
                    self.member_id = mid.as_str().to_owned();
                }
            }
            if resp.heartbeat_interval_ms > 0 {
                let ms = u64::try_from(resp.heartbeat_interval_ms)
                    .unwrap_or(500)
                    .clamp(MIN_SHARE_HEARTBEAT_INTERVAL_MS, MAX_SHARE_HEARTBEAT_INTERVAL_MS);
                self.heartbeat_interval = Duration::from_millis(ms);
            }
            if self.state == ShareMemberState::Leaving {
                self.member_epoch = -1;
                self.assignment.clear();
                self.state = ShareMemberState::Closed;
                return ShareHeartbeatOutcome::Ok {
                    assignment_changed: true,
                };
            }
            self.member_epoch = resp.member_epoch;
            self.sent_rack_id = self.rack_id.clone();
            self.sent_topics = Some(self.subscribed_topics.clone());
            self.state = ShareMemberState::Joined;

            let mut changed = false;
            if let Some(ref assign) = resp.assignment {
                let mut next_map: BTreeMap<Uuid, BTreeSet<i32>> = BTreeMap::new();
                for tp in &assign.topic_partitions {
                    let set: BTreeSet<i32> = tp.partitions.iter().copied().collect();
                    if !set.is_empty() {
                        next_map.insert(tp.topic_id, set);
                    }
                }
                if next_map != self.assignment {
                    self.assignment = next_map;
                    changed = true;
                }
            }
            return ShareHeartbeatOutcome::Ok {
                assignment_changed: changed,
            };
        }

        if matches!(
            code,
            ErrorCode::COORDINATOR_LOAD_IN_PROGRESS
                | ErrorCode::COORDINATOR_NOT_AVAILABLE
                | ErrorCode::NOT_COORDINATOR
        ) {
            return ShareHeartbeatOutcome::RetryCoordinator;
        }
        if code == ErrorCode::FENCED_MEMBER_EPOCH || code.0 == 25 {
            self.member_epoch = 0;
            self.sent_rack_id = None;
            self.sent_topics = None;
            self.assignment.clear();
            self.state = ShareMemberState::Unjoined;
            return ShareHeartbeatOutcome::RejoinRequired;
        }
        ShareHeartbeatOutcome::Fatal(resp.error_code)
    }
}

/// Compacts per-offset acknowledgements into KIP-932 `AcknowledgementBatch`
/// entries, splitting on offset gaps and run-length-encoding contiguous uniform
/// spans into single-element `acknowledge_types` (`[ty]`) per KIP-932.
#[must_use]
pub fn compact_acknowledgement_ranges(
    acks: &BTreeMap<i64, AcknowledgeType>,
) -> Vec<(i64, i64, Vec<i8>)> {
    let mut batches: Vec<(i64, i64, Vec<i8>)> = Vec::new();
    let mut run_start: Option<i64> = None;
    let mut run_end: i64 = 0;
    let mut run_types: Vec<i8> = Vec::new();

    let flush = |start: Option<i64>,
                 end: i64,
                 types: &mut Vec<i8>,
                 out: &mut Vec<(i64, i64, Vec<i8>)>| {
        if let Some(first) = start {
            if let Some(&first_ty) = types.first() {
                if types.iter().all(|&t| t == first_ty) {
                    out.push((first, end, vec![first_ty]));
                } else {
                    out.push((first, end, std::mem::take(types)));
                }
            }
            types.clear();
        }
    };

    for (&offset, &ty) in acks {
        match run_start {
            None => {
                run_start = Some(offset);
                run_end = offset;
                run_types.push(ty.as_i8());
            }
            Some(_) if offset == run_end.saturating_add(1) => {
                run_end = offset;
                run_types.push(ty.as_i8());
            }
            Some(_) => {
                flush(run_start, run_end, &mut run_types, &mut batches);
                run_start = Some(offset);
                run_end = offset;
                run_types.push(ty.as_i8());
            }
        }
    }
    flush(run_start, run_end, &mut run_types, &mut batches);
    batches
}

/// Converts compacted acknowledgement ranges into `ShareFetchRequest` batches.
#[must_use]
pub fn to_share_fetch_ack_batches(
    acks: &BTreeMap<i64, AcknowledgeType>,
) -> Vec<share_fetch_request::AcknowledgementBatch> {
    compact_acknowledgement_ranges(acks)
        .into_iter()
        .map(|(first_offset, last_offset, acknowledge_types)| {
            let mut b = share_fetch_request::AcknowledgementBatch::default();
            b.first_offset = first_offset;
            b.last_offset = last_offset;
            b.acknowledge_types = acknowledge_types;
            b
        })
        .collect()
}

/// Converts compacted acknowledgement ranges into `ShareAcknowledgeRequest` batches.
#[must_use]
pub fn to_share_ack_batches(
    acks: &BTreeMap<i64, AcknowledgeType>,
) -> Vec<share_acknowledge_request::AcknowledgementBatch> {
    compact_acknowledgement_ranges(acks)
        .into_iter()
        .map(|(first_offset, last_offset, acknowledge_types)| {
            let mut b = share_acknowledge_request::AcknowledgementBatch::default();
            b.first_offset = first_offset;
            b.last_offset = last_offset;
            b.acknowledge_types = acknowledge_types;
            b
        })
        .collect()
}

/// Decodes Kafka v2 `RecordBatch` bytes from a `ShareFetchResponse` partition
/// and filters strictly to records whose offsets fall inside `acquired_records`,
/// attaching each record's broker `delivery_count`.
///
/// Records belonging to sibling share-group consumers inside the same
/// compressed batch are discarded so competing workers never duplicate work.
///
/// # Errors
/// [`crate::Error::Codec`] if the record batch wire bytes are corrupt.
pub fn decode_acquired_records(
    raw_records: &Bytes,
    acquired_records: &[AcquiredRecords],
) -> Result<Vec<AcquiredRecord>> {
    if raw_records.is_empty() || acquired_records.is_empty() {
        return Ok(Vec::new());
    }
    let Some(batches) = crate::records::decode_lean(raw_records)? else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    for batch in batches {
        if batch.control {
            continue;
        }
        for rec in &batch.records {
            if let Some(delivery_count) = lookup_delivery_count(acquired_records, rec.offset) {
                let headers = batch.headers(rec)?;
                out.push(AcquiredRecord {
                    offset: rec.offset,
                    timestamp_ms: rec.timestamp,
                    delivery_count,
                    key: batch.key(rec),
                    value: batch.value(rec),
                    headers,
                });
            }
        }
    }
    Ok(out)
}

fn lookup_delivery_count(acquired: &[AcquiredRecords], offset: i64) -> Option<i16> {
    acquired
        .iter()
        .find(|ar| offset >= ar.first_offset && offset <= ar.last_offset)
        .map(|ar| ar.delivery_count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use kafka_protocol::messages::share_group_heartbeat_response::{
        Assignment as ShareAssignment, TopicPartitions as ShareTopicPartitions,
    };

    #[test]
    fn compact_acknowledgements_rle_and_gap_splitting() {
        let mut acks = BTreeMap::new();
        acks.insert(10, AcknowledgeType::Accept);
        acks.insert(11, AcknowledgeType::Accept);
        acks.insert(12, AcknowledgeType::Accept);
        acks.insert(20, AcknowledgeType::Accept);
        acks.insert(21, AcknowledgeType::Release);
        acks.insert(22, AcknowledgeType::Reject);
        acks.insert(1_000_000, AcknowledgeType::Accept);

        let batches = compact_acknowledgement_ranges(&acks);
        assert_eq!(
            batches,
            vec![
                (10, 12, vec![1]),
                (20, 22, vec![1, 2, 3]),
                (1_000_000, 1_000_000, vec![1]),
            ]
        );
    }

    #[test]
    fn share_group_member_lifecycle_delta_fencing_and_leave() {
        let tid = Uuid::from_u128(0xAA00_BB00_CC00_4D00_8E00_FF00_0000_0001);
        let mut m = ShareGroupMember::new(
            "orders-queue",
            "member-uuid-22chars000",
            vec![String::from("orders")],
            Some(String::from("az-1")),
        );
        let hb1 = m.next_heartbeat();
        assert_eq!(hb1.member_epoch, 0);
        assert_eq!(hb1.rack_id.as_deref(), Some("az-1"));
        assert_eq!(hb1.subscribed_topic_names, Some(vec![String::from("orders")]));

        let mut tp = ShareTopicPartitions::default();
        tp.topic_id = tid;
        tp.partitions = vec![0, 1];
        let mut assign = ShareAssignment::default();
        assign.topic_partitions = vec![tp];
        let mut resp1 = ShareGroupHeartbeatResponse::default();
        resp1.member_epoch = 1;
        resp1.heartbeat_interval_ms = 500;
        resp1.assignment = Some(assign);

        assert_eq!(
            m.apply_response(&resp1),
            ShareHeartbeatOutcome::Ok {
                assignment_changed: true
            }
        );
        assert_eq!(m.member_epoch(), 1);
        assert_eq!(m.state(), ShareMemberState::Joined);

        // Steady delta heartbeat omits unchanged rack_id and topics.
        let hb2 = m.next_heartbeat();
        assert_eq!(hb2.member_epoch, 1);
        assert_eq!(hb2.rack_id, None);
        assert_eq!(hb2.subscribed_topic_names, None);

        // FENCED_MEMBER_EPOCH (110) resets to epoch 0 cleanly.
        let mut fenced = ShareGroupHeartbeatResponse::default();
        fenced.error_code = 110;
        assert_eq!(
            m.apply_response(&fenced),
            ShareHeartbeatOutcome::RejoinRequired
        );
        assert_eq!(m.member_epoch(), 0);
        assert!(m.assignment().is_empty());

        // Graceful leave sends epoch -1.
        m.begin_leave();
        assert_eq!(m.next_heartbeat().member_epoch, -1);
    }

    #[test]
    fn decode_acquired_records_filters_out_unacquired_sibling_offsets() {
        let mut enc = crate::records::BatchEncoder::new();
        let recs: Vec<crate::records::RecordInput<'_>> = (0..5)
            .map(|i| crate::records::RecordInput {
                key: None,
                value: Some(match i {
                    0 => b"v0".as_slice(),
                    1 => b"v1".as_slice(),
                    2 => b"v2".as_slice(),
                    3 => b"v3".as_slice(),
                    _ => b"v4".as_slice(),
                }),
                timestamp: 1000 + i,
                headers: &[],
            })
            .collect();
        let batch_bytes = enc
            .encode(
                &recs,
                crate::records::BatchMeta {
                    producer_id: -1,
                    producer_epoch: -1,
                    base_sequence: 0,
                    transactional: false,
                    compression: kafka_protocol::records::Compression::None,
                },
            )
            .expect("encode batch");

        let mut ar1 = AcquiredRecords::default();
        ar1.first_offset = 1;
        ar1.last_offset = 1;
        ar1.delivery_count = 1;
        let mut ar2 = AcquiredRecords::default();
        ar2.first_offset = 3;
        ar2.last_offset = 4;
        ar2.delivery_count = 2;

        let got = decode_acquired_records(&batch_bytes, &[ar1, ar2]).expect("decode");
        assert_eq!(got.len(), 3);
        assert_eq!(got[0].offset, 1);
        assert_eq!(got[0].delivery_count, 1);
        assert_eq!(got[0].value.as_deref(), Some(b"v1".as_slice()));
        assert_eq!(got[1].offset, 3);
        assert_eq!(got[1].delivery_count, 2);
        assert_eq!(got[2].offset, 4);
        assert_eq!(got[2].delivery_count, 2);
    }
}
