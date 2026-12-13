//! The cluster map: which broker leads which partition, and how to reach it.
//!
//! Sans-io like the rest of the core — it is fed a decoded `MetadataResponse`
//! and answers questions about it. Refreshing is the binding's job, because
//! refreshing means sending a request.
//!
//! # Staleness is the interesting part
//!
//! A metadata cache is easy; knowing when it is wrong is not. Leadership moves
//! whenever a broker restarts or a partition is reassigned, and the client
//! learns about it *from the error it gets for using the old leader*, not from
//! a notification. So the flow is always: use the cache, get
//! `NOT_LEADER_OR_FOLLOWER`, invalidate, refresh, retry — which is why
//! [`Disposition::RefreshMetadata`](crate::Disposition::RefreshMetadata) is its
//! own answer rather than a plain retry.
//!
//! Invalidation is deliberately *per partition*: a single moved partition does
//! not make the rest of the map wrong, and throwing it all away turns one
//! failover into a reconnect storm against every broker.

use std::collections::HashMap;

use kafka_protocol::messages::MetadataResponse;
use uuid::Uuid;

/// How to reach a broker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerAddr {
    pub node_id: i32,
    pub host: String,
    pub port: i32,
}

/// Format a `host` and `port` as `host:port`, bracketing IPv6 literals.
#[must_use]
pub fn format_host_port(host: &str, port: i32) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

impl BrokerAddr {
    /// `host:port`, ready for a connect (IPv6 hosts are bracketed).
    #[must_use]
    pub fn addr(&self) -> String {
        format_host_port(&self.host, self.port)
    }
}

/// A partition, named the way callers name it.
pub type PartitionKey = (String, i32);

/// What the client knows about the cluster.
#[derive(Debug, Default)]
pub struct Metadata {
    brokers: HashMap<i32, (BrokerAddr, String)>,
    leaders: HashMap<String, HashMap<i32, i32>>,
    /// How many partitions each topic has, as the **response** said — not as
    /// counted from known leaders.
    ///
    /// The two differ exactly when they matter. A `MetadataResponse` lists
    /// every partition of a topic whether or not each has a leader right now,
    /// so counting the response is the true count even mid-election, while
    /// counting leaders undercounts. Expansion detection compares this number
    /// across refreshes, and a count that dips during an election would look
    /// like a topic that shrank — which Kafka never does.
    partition_counts: HashMap<String, i32>,
    /// The node id of the controller, if the last response named one.
    ///
    /// Only the controller serves topic creation and deletion; every other
    /// broker answers `NOT_CONTROLLER`. It moves on election, so it is stored
    /// as an id and resolved through `brokers` at the moment of use.
    controller: Option<i32>,
    /// Topic name -> UUID from `MetadataResponse` v10+ (needed for KIP-848
    /// `ConsumerGroupHeartbeat` owned-partition reporting).
    topic_ids: HashMap<String, Uuid>,
    /// Topic UUID -> name reverse index (needed to resolve KIP-848
    /// `ConsumerGroupHeartbeatResponse.assignment.topic_partitions`).
    topic_names: HashMap<Uuid, String>,
}

impl Metadata {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Merge a `MetadataResponse` in.
    ///
    /// Merge rather than replace: a response for one topic says nothing about
    /// the others, and replacing would silently drop leadership the client is
    /// actively using. Partitions carrying an error code are **skipped**, not
    /// recorded as leaderless — an error means "ask again", and writing it down
    /// would cache the failure.
    pub fn update(&mut self, resp: &MetadataResponse) {
        // -1 is "no controller known", which is not the same as node -1.
        if resp.controller_id.0 >= 0 {
            self.controller = Some(resp.controller_id.0);
        }
        for broker in &resp.brokers {
            let addr = BrokerAddr {
                node_id: broker.node_id.0,
                host: broker.host.to_string(),
                port: broker.port,
            };
            let formatted = addr.addr();
            self.brokers.insert(broker.node_id.0, (addr, formatted));
        }
        for topic in &resp.topics {
            if topic.error_code != 0 {
                continue;
            }
            let Some(name) = topic.name.as_ref() else {
                continue;
            };
            let topic_str = name.0.as_str();
            if !topic.topic_id.is_nil() {
                if let Some(old_id) = self.topic_ids.insert(topic_str.to_owned(), topic.topic_id) {
                    if old_id != topic.topic_id {
                        self.topic_names.remove(&old_id);
                    }
                }
                self.topic_names
                    .insert(topic.topic_id, topic_str.to_owned());
            }
            let count = i32::try_from(topic.partitions.len()).unwrap_or(i32::MAX);
            if let Some(entry) = self.partition_counts.get_mut(topic_str) {
                *entry = count;
            } else {
                self.partition_counts.insert(topic_str.to_owned(), count);
            }
            let topic_leaders = if let Some(existing) = self.leaders.get_mut(topic_str) {
                existing
            } else {
                self.leaders.entry(topic_str.to_owned()).or_default()
            };
            for partition in &topic.partitions {
                if partition.error_code != 0 || partition.leader_id.0 < 0 {
                    continue;
                }
                topic_leaders.insert(partition.partition_index, partition.leader_id.0);
            }
        }
    }

    /// Where to send a request for this partition, if known.
    #[must_use]
    pub fn leader_for(&self, topic: &str, partition: i32) -> Option<&BrokerAddr> {
        let node = self.leaders.get(topic)?.get(&partition)?;
        self.brokers.get(node).map(|(b, _)| b)
    }

    /// Cached formatted `host:port` of `topic`/`partition`'s leader, without
    /// allocating or re-formatting.
    #[must_use]
    pub fn leader_addr_str(&self, topic: &str, partition: i32) -> Option<&str> {
        let node = self.leaders.get(topic)?.get(&partition)?;
        self.brokers.get(node).map(|(_, s)| s.as_str())
    }

    /// Look a broker up by node id — how a coordinator, which is named by id
    /// rather than address, is reached.
    #[must_use]
    pub fn broker(&self, node_id: i32) -> Option<&BrokerAddr> {
        self.brokers.get(&node_id).map(|(b, _)| b)
    }

    /// Cached formatted `host:port` for `node_id`.
    #[must_use]
    pub fn broker_addr_str(&self, node_id: i32) -> Option<&str> {
        self.brokers.get(&node_id).map(|(_, s)| s.as_str())
    }

    /// The controller, if one has been named and its address is known.
    #[must_use]
    pub fn controller(&self) -> Option<&BrokerAddr> {
        self.brokers.get(&self.controller?).map(|(b, _)| b)
    }

    /// Cached formatted `host:port` of the controller, if known.
    #[must_use]
    pub fn controller_addr_str(&self) -> Option<&str> {
        self.brokers.get(&self.controller?).map(|(_, s)| s.as_str())
    }

    /// Forget which broker is the controller, after it said it is not.
    pub fn invalidate_controller(&mut self) {
        self.controller = None;
    }

    /// Forget one partition's leader, leaving the rest of the map alone.
    pub fn invalidate_partition(&mut self, topic: &str, partition: i32) {
        if let Some(parts) = self.leaders.get_mut(topic) {
            parts.remove(&partition);
            if parts.is_empty() {
                self.leaders.remove(topic);
            }
        }
    }

    /// How many partitions this topic has, or 0 if it has never been seen.
    ///
    /// Taken from the last response that named the topic, so it is stable
    /// across elections: a partition without a leader still exists, and a count
    /// that dipped while one was being elected would silently move every key.
    #[must_use]
    pub fn partition_count(&self, topic: &str) -> i32 {
        self.partition_counts.get(topic).copied().unwrap_or(0)
    }

    /// Forget a topic entirely — its count, leaders, and topic UUID mapping.
    ///
    /// For a topic that was deleted. Deletion is the only way a partition
    /// count goes down, and it goes down by going away.
    pub fn forget_topic(&mut self, topic: &str) {
        self.partition_counts.remove(topic);
        self.leaders.remove(topic);
        if let Some(id) = self.topic_ids.remove(topic) {
            self.topic_names.remove(&id);
        }
    }

    /// The Kafka topic UUID for `topic`, if reported by a `Metadata` v10+ response.
    #[must_use]
    pub fn topic_id(&self, topic: &str) -> Option<Uuid> {
        self.topic_ids.get(topic).copied()
    }

    /// Resolve a Kafka topic UUID back to its topic name, if known in metadata.
    #[must_use]
    pub fn topic_name(&self, id: Uuid) -> Option<&str> {
        self.topic_names.get(&id).map(String::as_str)
    }

    /// Every broker the client has heard of, for connection cleanup.
    pub fn brokers(&self) -> impl Iterator<Item = &BrokerAddr> {
        self.brokers.values().map(|(b, _)| b)
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.brokers.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kafka_protocol::messages::metadata_response::{
        MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
    };
    use kafka_protocol::messages::{BrokerId, TopicName};
    use kafka_protocol::protocol::StrBytes;

    fn broker(node_id: i32, host: &str, port: i32) -> MetadataResponseBroker {
        let mut b = MetadataResponseBroker::default();
        b.node_id = BrokerId(node_id);
        b.host = StrBytes::from_string(host.to_owned());
        b.port = port;
        b
    }

    fn topic(
        name: &str,
        error_code: i16,
        partitions: Vec<MetadataResponsePartition>,
    ) -> MetadataResponseTopic {
        let mut t = MetadataResponseTopic::default();
        t.name = Some(TopicName(StrBytes::from_string(name.to_owned())));
        t.error_code = error_code;
        t.partitions = partitions;
        t
    }

    fn partition(index: i32, leader: i32, error_code: i16) -> MetadataResponsePartition {
        let mut p = MetadataResponsePartition::default();
        p.partition_index = index;
        p.leader_id = BrokerId(leader);
        p.error_code = error_code;
        p
    }

    fn response(
        brokers: Vec<MetadataResponseBroker>,
        topics: Vec<MetadataResponseTopic>,
    ) -> MetadataResponse {
        let mut r = MetadataResponse::default();
        r.brokers = brokers;
        r.topics = topics;
        r
    }

    #[test]
    fn a_leader_is_resolved_to_an_address() {
        let mut md = Metadata::new();
        md.update(&response(
            vec![broker(1, "kafka-1", 9092), broker(2, "kafka-2", 9092)],
            vec![topic("t", 0, vec![partition(0, 2, 0)])],
        ));
        assert_eq!(md.leader_for("t", 0).unwrap().addr(), "kafka-2:9092");
        assert!(md.leader_for("t", 1).is_none());
        assert!(md.leader_for("other", 0).is_none());
    }

    /// **Merge, not replace.** A response for one topic must not erase what the
    /// client knows about another it is actively fetching from.
    #[test]
    fn an_update_for_one_topic_leaves_the_others_alone() {
        let mut md = Metadata::new();
        md.update(&response(
            vec![broker(1, "kafka-1", 9092)],
            vec![topic("a", 0, vec![partition(0, 1, 0)])],
        ));
        md.update(&response(
            vec![broker(1, "kafka-1", 9092)],
            vec![topic("b", 0, vec![partition(0, 1, 0)])],
        ));
        assert!(md.leader_for("a", 0).is_some(), "topic a was forgotten");
        assert!(md.leader_for("b", 0).is_some());
    }

    /// Leadership moved. The new response wins.
    #[test]
    fn a_moved_leader_is_picked_up() {
        let mut md = Metadata::new();
        md.update(&response(
            vec![broker(1, "kafka-1", 9092), broker(2, "kafka-2", 9092)],
            vec![topic("t", 0, vec![partition(0, 1, 0)])],
        ));
        assert_eq!(md.leader_for("t", 0).unwrap().node_id, 1);

        md.update(&response(
            vec![broker(1, "kafka-1", 9092), broker(2, "kafka-2", 9092)],
            vec![topic("t", 0, vec![partition(0, 2, 0)])],
        ));
        assert_eq!(md.leader_for("t", 0).unwrap().node_id, 2);
    }

    /// An error is "ask again", not "there is no leader". Recording it would
    /// cache a transient failure as a fact.
    #[test]
    fn an_errored_partition_is_not_recorded() {
        let mut md = Metadata::new();
        md.update(&response(
            vec![broker(1, "kafka-1", 9092)],
            vec![topic("t", 0, vec![partition(0, 1, 9)])],
        ));
        assert!(md.leader_for("t", 0).is_none());
    }

    /// A partition mid-election has leader -1, which is not an address.
    #[test]
    fn a_leaderless_partition_is_not_recorded() {
        let mut md = Metadata::new();
        md.update(&response(
            vec![broker(1, "kafka-1", 9092)],
            vec![topic("t", 0, vec![partition(0, -1, 0)])],
        ));
        assert!(md.leader_for("t", 0).is_none());
    }

    /// An errored topic contributes nothing, but its brokers still count — the
    /// client will need them to ask again.
    #[test]
    fn an_errored_topic_still_yields_its_brokers() {
        let mut md = Metadata::new();
        md.update(&response(
            vec![broker(7, "kafka-7", 9092)],
            vec![topic("t", 3, vec![partition(0, 7, 0)])],
        ));
        assert!(md.leader_for("t", 0).is_none());
        assert_eq!(md.broker(7).unwrap().addr(), "kafka-7:9092");
    }

    /// The partition count follows what the last refresh knew.
    #[test]
    fn the_partition_count_follows_metadata() {
        let mut md = Metadata::new();
        assert_eq!(md.partition_count("t"), 0);
        md.update(&response(
            vec![broker(1, "kafka-1", 9092)],
            vec![topic(
                "t",
                0,
                vec![partition(0, 1, 0), partition(1, 1, 0), partition(2, 1, 0)],
            )],
        ));
        assert_eq!(md.partition_count("t"), 3);
        assert_eq!(md.partition_count("other"), 0);
    }

    /// **Invalidation is per partition.** One moved partition must not throw
    /// away the whole map: that turns a single failover into a reconnect storm.
    #[test]
    fn invalidating_one_partition_keeps_the_others() {
        let mut md = Metadata::new();
        md.update(&response(
            vec![broker(1, "kafka-1", 9092)],
            vec![topic("t", 0, vec![partition(0, 1, 0), partition(1, 1, 0)])],
        ));
        md.invalidate_partition("t", 0);
        assert!(md.leader_for("t", 0).is_none());
        assert!(md.leader_for("t", 1).is_some());
        assert!(
            md.broker(1).is_some(),
            "the broker itself is still reachable and its connection stays open"
        );
    }

    /// Regression test (#25): IPv6 hosts must be bracketed when formatted as
    /// `host:port`, or TCP connect and TLS SNI parsing both fail.
    #[test]
    fn ipv6_broker_addr_is_bracketed() {
        let b = BrokerAddr {
            node_id: 1,
            host: "::1".to_owned(),
            port: 9092,
        };
        assert_eq!(b.addr(), "[::1]:9092");

        let already = BrokerAddr {
            node_id: 2,
            host: "[fe80::1]".to_owned(),
            port: 9092,
        };
        assert_eq!(already.addr(), "[fe80::1]:9092");

        let mut md = Metadata::new();
        let mut r = response(
            vec![broker(1, "::1", 9092)],
            vec![topic("t", 0, vec![partition(0, 1, 0)])],
        );
        r.controller_id = BrokerId(1);
        md.update(&r);
        assert_eq!(md.leader_addr_str("t", 0), Some("[::1]:9092"));
        assert_eq!(md.controller_addr_str(), Some("[::1]:9092"));
        assert_eq!(md.broker_addr_str(1), Some("[::1]:9092"));
    }

    #[test]
    fn topic_uuid_mapping_updates_replaces_and_forgets_cleanly() {
        let mut md = Metadata::new();
        let id1 = Uuid::from_u128(0x1111_2222_3333_4444_5555_6666_7777_8888);
        let id2 = Uuid::from_u128(0xaaaa_bbbb_cccc_dddd_eeee_ffff_0000_1111);

        let mut t = topic("events", 0, vec![partition(0, 1, 0)]);
        t.topic_id = id1;
        md.update(&response(vec![broker(1, "kafka-1", 9092)], vec![t]));
        assert_eq!(md.topic_id("events"), Some(id1));
        assert_eq!(md.topic_name(id1), Some("events"));

        // Topic recreated with new UUID replaces stale reverse index.
        let mut t2 = topic("events", 0, vec![partition(0, 1, 0)]);
        t2.topic_id = id2;
        md.update(&response(vec![broker(1, "kafka-1", 9092)], vec![t2]));
        assert_eq!(md.topic_id("events"), Some(id2));
        assert_eq!(md.topic_name(id1), None);
        assert_eq!(md.topic_name(id2), Some("events"));

        // Nil UUID (older brokers) does not overwrite a known UUID or pollute reverse map.
        let mut t_nil = topic("legacy", 0, vec![partition(0, 1, 0)]);
        t_nil.topic_id = Uuid::nil();
        md.update(&response(vec![broker(1, "kafka-1", 9092)], vec![t_nil]));
        assert_eq!(md.topic_id("legacy"), None);
        assert_eq!(md.topic_name(Uuid::nil()), None);

        md.forget_topic("events");
        assert_eq!(md.topic_id("events"), None);
        assert_eq!(md.topic_name(id2), None);
    }
}
