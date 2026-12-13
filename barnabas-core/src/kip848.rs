//! KIP-848 next-generation consumer group state machine, with no IO.
//!
//! Under KIP-848 (`group.protocol=consumer`, Kafka 4.0+ GA), partition
//! assignment moves from the client-elected group leader to the broker's
//! group coordinator, and `JoinGroup` / `SyncGroup` / `Heartbeat` / `LeaveGroup`
//! collapse into a single delta-encoded `ConsumerGroupHeartbeat` RPC (API 68).
//!
//! This module mirrors [`crate::member::GroupMember`]: it owns member identity,
//! epoch fencing, delta-field tracking, cooperative revocation-before-addition
//! reconciliation, and error classification without touching sockets or timers.

use crate::group::TopicPartition;

/// Coordinator error codes handled by the KIP-848 state machine.
pub mod codes {
    pub const NONE: i16 = 0;
    pub const COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
    pub const COORDINATOR_NOT_AVAILABLE: i16 = 15;
    pub const NOT_COORDINATOR: i16 = 16;
    pub const UNKNOWN_MEMBER_ID: i16 = 25;
    pub const GROUP_MAX_SIZE_REACHED: i16 = 81;
    pub const FENCED_INSTANCE_ID: i16 = 82;
    pub const FENCED_MEMBER_EPOCH: i16 = 110;
    pub const UNRELEASED_INSTANCE_ID: i16 = 111;
    pub const UNSUPPORTED_ASSIGNOR: i16 = 112;
    pub const STALE_MEMBER_EPOCH: i16 = 113;
}

/// Epoch `0` requests membership (join/rejoin).
pub const JOIN_EPOCH: i32 = 0;
/// Epoch `-1` permanently leaves the group.
pub const LEAVE_EPOCH: i32 = -1;
/// Epoch `-2` indicates a static member is temporarily leaving and intends to rejoin.
pub const STATIC_LEAVE_EPOCH: i32 = -2;

/// Minimum heartbeat interval enforced against pathological broker responses.
pub const MIN_HEARTBEAT_INTERVAL_MS: i32 = 50;
/// Maximum heartbeat interval enforced against pathological broker responses.
pub const MAX_HEARTBEAT_INTERVAL_MS: i32 = 60_000;
/// Default heartbeat interval before the first broker response arrives.
pub const DEFAULT_HEARTBEAT_INTERVAL_MS: i32 = 5_000;

/// Lifecycle state of a KIP-848 consumer group member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kip848State {
    /// Not yet joined, or reset after a transient fencing/unknown-member error.
    Unjoined,
    /// Initial join heartbeat sent (`member_epoch == 0`), awaiting assignment.
    Joining,
    /// Active member (`member_epoch > 0`) with no pending revocations.
    Stable,
    /// Coordinator revoked one or more owned partitions; local revocation must
    /// fire and be acknowledged via an immediate heartbeat before new partitions
    /// are adopted.
    Reconciling,
    /// Permanently fenced static member (`FENCED_INSTANCE_ID` or
    /// `UNRELEASED_INSTANCE_ID`). Refuses further heartbeats and commits so a
    /// zombie instance never enters a fencing war with its replacement.
    Fenced,
}

/// Fields to populate on the next outgoing `ConsumerGroupHeartbeatRequest`.
///
/// KIP-848 delta-encodes fields: `None` / `-1` tells the coordinator the value
/// has not changed since the last acknowledged heartbeat.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Kip848HeartbeatFields<'a> {
    pub group_id: &'a str,
    pub member_id: &'a str,
    pub member_epoch: i32,
    pub instance_id: Option<&'a str>,
    pub rack_id: Option<&'a str>,
    pub rebalance_timeout_ms: i32,
    pub subscribed_topic_names: Option<&'a [String]>,
    pub server_assignor: Option<&'a str>,
    pub owned_partitions: Option<&'a [TopicPartition]>,
}

/// Action the IO layer should take after feeding a `ConsumerGroupHeartbeatResponse`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kip848Outcome {
    /// Member is stable; no partitions were revoked.
    Stable,
    /// New partitions were adopted (no revocations pending).
    Assigned,
    /// One or more owned partitions were revoked; drain [`Kip848Member::take_lost`],
    /// fire `on_revoked`, and immediately issue an acknowledgment heartbeat.
    Revoked,
    /// Transient coordinator error (`14` / `15`); back off and retry.
    Retry,
    /// Coordinator moved (`16`); clear cached coordinator and re-discover.
    FindCoordinator,
    /// Dynamic member epoch was fenced (`110`) or unknown (`25`); drain any
    /// revoked partitions from [`Kip848Member::take_lost`] and rejoin at epoch 0.
    Rejoin,
    /// Fatal error (including static `FENCED_INSTANCE_ID` 82,
    /// `UNRELEASED_INSTANCE_ID` 111, `UNSUPPORTED_ASSIGNOR` 112, auth errors).
    Fatal(i16),
}

/// Sans-IO state machine for one KIP-848 consumer group member.
#[derive(Debug, Clone)]
pub struct Kip848Member {
    group_id: String,
    member_id: String,
    member_epoch: i32,
    instance_id: Option<String>,
    rack_id: Option<String>,
    server_assignor: Option<String>,
    topics: Vec<String>,
    owned: Vec<TopicPartition>,
    pending_target: Option<Vec<TopicPartition>>,
    lost: Vec<TopicPartition>,
    heartbeat_interval_ms: i32,
    full_state_dirty: bool,
    owned_dirty: bool,
    state: Kip848State,
    fenced_code: Option<i16>,
}

impl Kip848Member {
    /// Create an unjoined KIP-848 member.
    ///
    /// `member_id` should be a client-generated 22-character unpadded base64url
    /// UUID v4 (required by `ConsumerGroupHeartbeat` v1 / Kafka 4.0+ and
    /// accepted by v0 as well).
    #[must_use]
    pub fn new(
        group_id: impl Into<String>,
        member_id: impl Into<String>,
        mut topics: Vec<String>,
    ) -> Self {
        topics.sort();
        topics.dedup();
        Self {
            group_id: group_id.into(),
            member_id: member_id.into(),
            member_epoch: JOIN_EPOCH,
            instance_id: None,
            rack_id: None,
            server_assignor: None,
            topics,
            owned: Vec::new(),
            pending_target: None,
            lost: Vec::new(),
            heartbeat_interval_ms: DEFAULT_HEARTBEAT_INTERVAL_MS,
            full_state_dirty: true,
            owned_dirty: true,
            state: Kip848State::Unjoined,
            fenced_code: None,
        }
    }

    #[must_use]
    pub fn with_instance_id(mut self, instance_id: Option<String>) -> Self {
        self.instance_id = instance_id;
        self
    }

    #[must_use]
    pub fn with_rack_id(mut self, rack_id: Option<String>) -> Self {
        self.rack_id = rack_id;
        self
    }

    #[must_use]
    pub fn with_server_assignor(mut self, server_assignor: Option<String>) -> Self {
        self.server_assignor = server_assignor;
        self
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
    pub fn instance_id(&self) -> Option<&str> {
        self.instance_id.as_deref()
    }

    #[must_use]
    pub fn topics(&self) -> &[String] {
        &self.topics
    }

    #[must_use]
    pub fn owned(&self) -> &[TopicPartition] {
        &self.owned
    }

    #[must_use]
    pub fn state(&self) -> Kip848State {
        self.state
    }

    #[must_use]
    pub fn fenced_code(&self) -> Option<i16> {
        self.fenced_code
    }

    #[must_use]
    pub fn heartbeat_interval_ms(&self) -> i32 {
        self.heartbeat_interval_ms
    }

    /// True when the member holds a valid positive epoch and is not fenced or
    /// actively revoking partitions.
    #[must_use]
    pub fn can_commit(&self) -> bool {
        self.state == Kip848State::Stable && self.member_epoch > 0
    }

    /// True when the next heartbeat must go out immediately rather than waiting
    /// for `heartbeat_interval_ms` (initial join, revocation ack, assignment ack,
    /// or full-state resend after coordinator move).
    #[must_use]
    pub fn needs_immediate_heartbeat(&self) -> bool {
        self.state != Kip848State::Stable
            || self.full_state_dirty
            || self.owned_dirty
            || self.pending_target.is_some()
    }

    /// Drain partitions lost since the last check (revocation or fencing).
    pub fn take_lost(&mut self) -> Vec<TopicPartition> {
        std::mem::take(&mut self.lost)
    }

    /// Mark full state dirty so the next heartbeat re-announces subscription
    /// and owned partitions (for example after a metadata change or reconnect).
    pub fn mark_full_state_dirty(&mut self) {
        if self.state != Kip848State::Fenced {
            self.full_state_dirty = true;
        }
    }

    /// Build the delta-encoded fields for the next `ConsumerGroupHeartbeatRequest`.
    #[must_use]
    pub fn prepare_heartbeat(&self, rebalance_timeout_ms: i32) -> Kip848HeartbeatFields<'_> {
        let send_full = self.full_state_dirty || self.member_epoch == JOIN_EPOCH;
        Kip848HeartbeatFields {
            group_id: &self.group_id,
            member_id: &self.member_id,
            member_epoch: self.member_epoch,
            instance_id: self.instance_id.as_deref(),
            rack_id: if send_full {
                self.rack_id.as_deref()
            } else {
                None
            },
            rebalance_timeout_ms: if send_full { rebalance_timeout_ms } else { -1 },
            subscribed_topic_names: if send_full { Some(&self.topics) } else { None },
            server_assignor: if send_full {
                self.server_assignor.as_deref()
            } else {
                None
            },
            owned_partitions: if send_full || self.owned_dirty {
                Some(&self.owned)
            } else {
                None
            },
        }
    }

    /// Process a `ConsumerGroupHeartbeatResponse`.
    ///
    /// `assignment` is `None` when the coordinator omitted the `Assignment`
    /// field (meaning unchanged), or `Some(resolved_partitions)` when the
    /// coordinator sent a target assignment.
    pub fn on_heartbeat(
        &mut self,
        error_code: i16,
        resp_member_id: Option<&str>,
        resp_epoch: i32,
        heartbeat_interval_ms: i32,
        assignment: Option<Vec<TopicPartition>>,
    ) -> Kip848Outcome {
        match error_code {
            codes::NONE => {
                if let Some(mid) = resp_member_id {
                    if !mid.is_empty() && (self.member_id.is_empty() || self.member_epoch == 0) {
                        self.member_id = mid.to_owned();
                    }
                }
                self.member_epoch = resp_epoch;
                if heartbeat_interval_ms > 0 {
                    self.heartbeat_interval_ms = heartbeat_interval_ms
                        .clamp(MIN_HEARTBEAT_INTERVAL_MS, MAX_HEARTBEAT_INTERVAL_MS);
                }
                self.full_state_dirty = false;
                self.owned_dirty = false;

                if let Some(mut target) = assignment {
                    target.sort();
                    target.dedup();

                    let revoked: Vec<TopicPartition> = self
                        .owned
                        .iter()
                        .filter(|tp| !target.contains(tp))
                        .cloned()
                        .collect();
                    let has_additions = target.iter().any(|tp| !self.owned.contains(tp));

                    if !revoked.is_empty() {
                        self.owned.retain(|tp| target.contains(tp));
                        self.lost.extend(revoked);
                        self.lost.sort();
                        self.lost.dedup();
                        self.owned_dirty = true;
                        self.pending_target = if has_additions { Some(target) } else { None };
                        self.state = Kip848State::Reconciling;
                        return Kip848Outcome::Revoked;
                    }

                    if has_additions {
                        self.owned = target;
                        self.pending_target = None;
                        self.owned_dirty = true;
                        self.state = Kip848State::Stable;
                        return Kip848Outcome::Assigned;
                    }

                    self.pending_target = None;
                    self.state = if self.member_epoch > 0 {
                        Kip848State::Stable
                    } else {
                        Kip848State::Joining
                    };
                    Kip848Outcome::Stable
                } else if let Some(target) = self.pending_target.take() {
                    // Previous revocation ACK just succeeded; now adopt the
                    // pending target additions safely.
                    let changed = target != self.owned;
                    self.owned = target;
                    self.owned_dirty = changed;
                    self.state = Kip848State::Stable;
                    if changed {
                        Kip848Outcome::Assigned
                    } else {
                        Kip848Outcome::Stable
                    }
                } else {
                    self.state = if self.member_epoch > 0 {
                        Kip848State::Stable
                    } else {
                        Kip848State::Joining
                    };
                    Kip848Outcome::Stable
                }
            }
            codes::COORDINATOR_LOAD_IN_PROGRESS | codes::COORDINATOR_NOT_AVAILABLE => {
                Kip848Outcome::Retry
            }
            codes::NOT_COORDINATOR => {
                self.full_state_dirty = true;
                Kip848Outcome::FindCoordinator
            }
            codes::FENCED_INSTANCE_ID | codes::UNRELEASED_INSTANCE_ID => {
                self.permanently_fence(error_code);
                Kip848Outcome::Fatal(error_code)
            }
            codes::FENCED_MEMBER_EPOCH | codes::UNKNOWN_MEMBER_ID => {
                self.revoke_and_reset_for_rejoin();
                Kip848Outcome::Rejoin
            }
            other => Kip848Outcome::Fatal(other),
        }
    }

    /// React to a non-retriable `OffsetCommit` error code under KIP-848.
    pub fn on_commit_error(&mut self, error_code: i16) {
        match error_code {
            codes::FENCED_INSTANCE_ID | codes::UNRELEASED_INSTANCE_ID => {
                self.permanently_fence(error_code);
            }
            codes::FENCED_MEMBER_EPOCH | codes::UNKNOWN_MEMBER_ID => {
                self.revoke_and_reset_for_rejoin();
            }
            codes::STALE_MEMBER_EPOCH => {
                // Member is still alive at a newer epoch; force an immediate
                // heartbeat so the local epoch catches up.
                self.owned_dirty = true;
            }
            _ => {}
        }
    }

    /// Record a deliberate leave (`unsubscribe()`).
    pub fn on_leave(&mut self) {
        self.lost.extend(std::mem::take(&mut self.owned));
        self.lost.sort();
        self.lost.dedup();
        self.pending_target = None;
        self.member_epoch = LEAVE_EPOCH;
        self.full_state_dirty = false;
        self.owned_dirty = false;
        if self.state != Kip848State::Fenced {
            self.state = Kip848State::Unjoined;
        }
    }

    fn revoke_and_reset_for_rejoin(&mut self) {
        self.lost.extend(std::mem::take(&mut self.owned));
        self.lost.sort();
        self.lost.dedup();
        self.pending_target = None;
        self.member_epoch = JOIN_EPOCH;
        self.full_state_dirty = true;
        self.owned_dirty = true;
        self.state = Kip848State::Unjoined;
    }

    fn permanently_fence(&mut self, code: i16) {
        self.lost.extend(std::mem::take(&mut self.owned));
        self.lost.sort();
        self.lost.dedup();
        self.pending_target = None;
        self.member_epoch = JOIN_EPOCH;
        self.full_state_dirty = false;
        self.owned_dirty = false;
        self.state = Kip848State::Fenced;
        self.fenced_code = Some(code);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tp(p: i32) -> TopicPartition {
        TopicPartition::new("t", p)
    }

    #[test]
    fn initial_join_sends_full_state_then_steady_state_sends_delta() {
        let mut m = Kip848Member::new("g1", "mid-1", vec!["b".to_owned(), "a".to_owned()])
            .with_server_assignor(Some("uniform".to_owned()))
            .with_rack_id(Some("az-1".to_owned()));

        let f0 = m.prepare_heartbeat(30_000);
        assert_eq!(f0.member_epoch, 0);
        assert_eq!(f0.rebalance_timeout_ms, 30_000);
        assert_eq!(
            f0.subscribed_topic_names,
            Some(&["a".to_owned(), "b".to_owned()][..])
        );
        assert_eq!(f0.server_assignor, Some("uniform"));
        assert_eq!(f0.rack_id, Some("az-1"));
        assert_eq!(f0.owned_partitions, Some(&[][..]));

        // Coordinator assigns [0, 1] at epoch 1.
        assert_eq!(
            m.on_heartbeat(0, Some("mid-1"), 1, 1000, Some(vec![tp(1), tp(0)])),
            Kip848Outcome::Assigned
        );
        assert_eq!(m.owned(), &[tp(0), tp(1)]);
        assert!(m.can_commit());
        assert!(
            m.needs_immediate_heartbeat(),
            "must immediately ack newly owned partitions"
        );

        // Next heartbeat sends ONLY delta owned_partitions, not full metadata.
        let f1 = m.prepare_heartbeat(30_000);
        assert_eq!(f1.member_epoch, 1);
        assert_eq!(f1.rebalance_timeout_ms, -1);
        assert_eq!(f1.subscribed_topic_names, None);
        assert_eq!(f1.server_assignor, None);
        assert_eq!(f1.rack_id, None);
        assert_eq!(f1.owned_partitions, Some(&[tp(0), tp(1)][..]));

        // Coordinator acknowledges with `assignment = None` (unchanged).
        assert_eq!(m.on_heartbeat(0, None, 1, 1000, None), Kip848Outcome::Stable);
        assert_eq!(m.owned(), &[tp(0), tp(1)], "None must keep owned intact");
        assert!(!m.needs_immediate_heartbeat());

        // Steady-state heartbeat sends all-delta (None / -1).
        let f2 = m.prepare_heartbeat(30_000);
        assert_eq!(f2.owned_partitions, None);
        assert_eq!(f2.subscribed_topic_names, None);
    }

    #[test]
    fn simultaneous_revoke_and_add_revokes_first_acks_then_adopts_additions() {
        let mut m = Kip848Member::new("g1", "mid-1", vec!["t".to_owned()]);
        assert_eq!(
            m.on_heartbeat(0, None, 1, 500, Some(vec![tp(0), tp(1)])),
            Kip848Outcome::Assigned
        );
        assert_eq!(m.on_heartbeat(0, None, 1, 500, None), Kip848Outcome::Stable);

        // Coordinator wants [0, 2]: must revoke 1 first, keep 0, defer 2.
        assert_eq!(
            m.on_heartbeat(0, None, 2, 500, Some(vec![tp(0), tp(2)])),
            Kip848Outcome::Revoked
        );
        assert_eq!(m.take_lost(), vec![tp(1)]);
        assert_eq!(m.owned(), &[tp(0)]);
        assert!(!m.can_commit(), "cannot commit while reconciling revocation");
        assert!(m.needs_immediate_heartbeat());

        // Ack heartbeat reports ONLY [0] (1 released, 2 not yet adopted).
        let ack = m.prepare_heartbeat(30_000);
        assert_eq!(ack.owned_partitions, Some(&[tp(0)][..]));

        // After coordinator ACKs revocation with assignment=None, adopt [0, 2].
        assert_eq!(m.on_heartbeat(0, None, 2, 500, None), Kip848Outcome::Assigned);
        assert_eq!(m.owned(), &[tp(0), tp(2)]);
        assert!(m.can_commit());
    }

    #[test]
    fn dynamic_fenced_member_epoch_revokes_and_rejoins_at_epoch_zero() {
        let mut m = Kip848Member::new("g1", "mid-1", vec!["t".to_owned()]);
        m.on_heartbeat(0, None, 3, 500, Some(vec![tp(0), tp(1)]));

        assert_eq!(
            m.on_heartbeat(codes::FENCED_MEMBER_EPOCH, None, 0, 0, None),
            Kip848Outcome::Rejoin
        );
        assert_eq!(m.take_lost(), vec![tp(0), tp(1)]);
        assert_eq!(m.member_epoch(), 0);
        assert!(!m.can_commit());
        let rejoin = m.prepare_heartbeat(30_000);
        assert_eq!(rejoin.member_epoch, 0);
        assert!(rejoin.subscribed_topic_names.is_some());
    }

    #[test]
    fn static_unreleased_and_fenced_instance_id_are_sticky_fatal() {
        for code in [codes::FENCED_INSTANCE_ID, codes::UNRELEASED_INSTANCE_ID] {
            let mut m = Kip848Member::new("g1", "mid-1", vec!["t".to_owned()])
                .with_instance_id(Some("static-1".to_owned()));
            m.on_heartbeat(0, None, 2, 500, Some(vec![tp(0)]));

            assert_eq!(
                m.on_heartbeat(code, None, 0, 0, None),
                Kip848Outcome::Fatal(code)
            );
            assert_eq!(m.state(), Kip848State::Fenced);
            assert_eq!(m.fenced_code(), Some(code));
            assert_eq!(m.take_lost(), vec![tp(0)]);
            assert!(!m.can_commit());
        }
    }

    #[test]
    fn heartbeat_interval_is_clamped_against_hostile_values() {
        let mut m = Kip848Member::new("g1", "mid-1", vec!["t".to_owned()]);
        m.on_heartbeat(0, None, 1, 1, None);
        assert_eq!(m.heartbeat_interval_ms(), MIN_HEARTBEAT_INTERVAL_MS);
        m.on_heartbeat(0, None, 1, i32::MAX, None);
        assert_eq!(m.heartbeat_interval_ms(), MAX_HEARTBEAT_INTERVAL_MS);
    }

    #[test]
    fn stale_member_epoch_on_commit_does_not_drop_assignment() {
        let mut m = Kip848Member::new("g1", "mid-1", vec!["t".to_owned()]);
        m.on_heartbeat(0, None, 2, 500, Some(vec![tp(0)]));
        m.on_heartbeat(0, None, 2, 500, None);
        assert!(!m.needs_immediate_heartbeat());

        m.on_commit_error(codes::STALE_MEMBER_EPOCH);
        assert_eq!(m.owned(), &[tp(0)]);
        assert!(m.needs_immediate_heartbeat());
    }
}
