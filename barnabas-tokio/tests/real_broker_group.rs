//! Consumer groups against a real broker — **on tokio**.
//!
//! Mirror of `barnabas-glommio/tests/real_broker_group.rs` running on tokio's
//! multi-threaded runtime.

mod producer;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use barnabas_client::group::{ClassicProtocol, GroupProtocol, Membership};
use barnabas_core::group::RangeAssignor;
use producer::TestProducer;

fn bootstrap() -> Vec<String> {
    std::env::var("KAFKA_BOOTSTRAP")
        .unwrap_or_else(|_| "127.0.0.1:9092".to_owned())
        .split(',')
        .map(|s| s.trim().to_owned())
        .collect()
}

fn broker() -> String {
    bootstrap().first().expect("a bootstrap address").clone()
}

fn unique(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("barnabas-{prefix}-{nanos}")
}

/// Drive membership until it settles, or give up.
async fn settle(
    protocol: &mut ClassicProtocol,
    cluster: &mut barnabas_tokio::Cluster,
) -> Vec<barnabas_core::group::TopicPartition> {
    for _ in 0..200 {
        match protocol.advance(cluster).await.expect("advance") {
            Membership::Assigned(partitions) => return partitions,
            Membership::InProgress | Membership::Revoked(_) => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    panic!("membership never became stable");
}

/// **One member gets everything.**
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a Kafka broker on localhost:9092"]
async fn a_single_member_is_assigned_every_partition() {
    let topic = unique("group");
    let mut prod = TestProducer::connect(&broker(), &topic).await;
    prod.create_topic_with_partitions(6).await;

    let mut cluster =
        barnabas_tokio::Cluster::connect(barnabas_tokio::Tokio, &bootstrap(), "barnabas-test")
            .await
            .expect("cluster");

    let mut protocol =
        ClassicProtocol::new(unique("g"), vec![topic.clone()], Box::new(RangeAssignor));
    protocol.set_rebalance_timeout(300_000);
    protocol.set_session_timeout(45_000);

    let assigned = settle(&mut protocol, &mut cluster).await;
    assert_eq!(assigned.len(), 6, "one member owns every partition");
    assert!(assigned.iter().all(|tp| tp.topic == topic));
    assert!(protocol.member().can_commit(), "stable members may commit");

    protocol.leave(&mut cluster).await.expect("leave");
    assert!(!protocol.member().can_commit(), "a departed member may not");
}

/// **Two members split the partitions, and never share one.**
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a Kafka broker on localhost:9092"]
async fn two_members_split_the_partitions_without_overlap() {
    type SendClassic = ClassicProtocol<dyn barnabas_core::group::Assignor + Send>;
    type MemberAssignment = Arc<Mutex<Option<(i32, Vec<barnabas_core::group::TopicPartition>)>>>;

    let topic = unique("group2");
    let group = unique("g2");
    let mut prod = TestProducer::connect(&broker(), &topic).await;
    prod.create_topic_with_partitions(4).await;

    async fn run_member(
        client_id: &'static str,
        group: String,
        topic: String,
        assignment: MemberAssignment,
        stop: Arc<AtomicBool>,
    ) {
        let mut cluster =
            barnabas_tokio::Cluster::connect(barnabas_tokio::Tokio, &bootstrap(), client_id)
                .await
                .expect("cluster");
        let mut proto = SendClassic::with_assignor(group, vec![topic], Box::new(RangeAssignor));
        proto.set_rebalance_timeout(10_000);
        proto.set_session_timeout(10_000);

        while !stop.load(Ordering::Relaxed) {
            match proto.advance(&mut cluster).await.expect("advance") {
                Membership::Assigned(p) => {
                    let generation = proto.member().generation();
                    *assignment.lock().unwrap() = Some((generation, p));
                }
                Membership::Revoked(_) | Membership::InProgress => {
                    *assignment.lock().unwrap() = None;
                }
            }
            if !stop.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        proto.leave(&mut cluster).await.expect("leave");
    }

    let stop = Arc::new(AtomicBool::new(false));
    let state_a: MemberAssignment = Arc::new(Mutex::new(None));
    let state_b: MemberAssignment = Arc::new(Mutex::new(None));

    let task_a = tokio::spawn(run_member(
        "member-a",
        group.clone(),
        topic.clone(),
        Arc::clone(&state_a),
        Arc::clone(&stop),
    ));
    let task_b = tokio::spawn(run_member(
        "member-b",
        group,
        topic,
        Arc::clone(&state_b),
        Arc::clone(&stop),
    ));

    // Keep both members heartbeating and handling rebalances until they settle
    // on the same generation — otherwise a member that stabilized alone on gen
    // 1 would stop advancing instead of rebalancing with the second member.
    let mut settled = None;
    for _ in 0..200 {
        let a = state_a.lock().unwrap().clone();
        let b = state_b.lock().unwrap().clone();
        if let (Some((gen_a, pa)), Some((gen_b, pb))) = (a, b) {
            if gen_a >= 0 && gen_a == gen_b && !pa.is_empty() && !pb.is_empty() {
                settled = Some((pa, pb));
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    stop.store(true, Ordering::Relaxed);
    tokio::try_join!(task_a, task_b).expect("member tasks");

    let (assigned_a, assigned_b) =
        settled.expect("two members never stabilized on a shared generation");
    assert!(!assigned_a.is_empty(), "member a was assigned nothing");
    assert!(!assigned_b.is_empty(), "member b was assigned nothing");

    let mut all: Vec<_> = assigned_a.iter().chain(assigned_b.iter()).collect();
    let total = all.len();
    all.sort();
    all.dedup();
    assert_eq!(all.len(), total, "a partition was assigned to both members");
    assert_eq!(all.len(), 4, "every partition must be assigned to someone");
}

/// **The whole point, end to end**: subscribe, read, commit, and have a fresh
/// consumer in the same group resume where the first one stopped.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a Kafka broker on localhost:9092"]
async fn a_committed_offset_is_where_the_next_consumer_resumes() {
    let topic = unique("commit");
    let group = unique("cg");
    let mut prod = TestProducer::connect(&broker(), &topic).await;
    prod.create_topic().await;
    prod.produce_plain(6).await;

    let first = {
        let mut consumer = barnabas_tokio::Consumer::new(
            barnabas_tokio::Tokio,
            &bootstrap(),
            "member-1",
            barnabas_core::IsolationLevel::ReadCommitted,
        )
        .await
        .expect("consumer");
        consumer.set_max_wait(Duration::from_millis(200));
        consumer
            .subscribe(
                &group,
                vec![topic.clone()],
                Box::new(RangeAssignor),
                barnabas_tokio::EARLIEST,
            )
            .await
            .expect("subscribe");

        let mut seen = Vec::new();
        for _ in 0..200 {
            for group in consumer.poll().await.expect("poll") {
                for record in group.iter() {
                    if seen.len() < 3 {
                        seen.push(String::from_utf8_lossy(&record.value().unwrap()).into_owned());
                    }
                }
            }
            if seen.len() >= 3 {
                break;
            }
        }
        assert_eq!(seen.len(), 3, "expected three records, got {seen:?}");

        consumer.seek_to(&topic, 0, 3);
        consumer.commit().await.expect("commit");
        consumer.unsubscribe().await.expect("unsubscribe");
        seen
    };
    assert_eq!(first, vec!["v0", "v1", "v2"]);

    let mut consumer = barnabas_tokio::Consumer::new(
        barnabas_tokio::Tokio,
        &bootstrap(),
        "member-2",
        barnabas_core::IsolationLevel::ReadCommitted,
    )
    .await
    .expect("consumer");
    consumer.set_max_wait(Duration::from_millis(200));
    consumer
        .subscribe(
            &group,
            vec![topic.clone()],
            Box::new(RangeAssignor),
            barnabas_tokio::EARLIEST,
        )
        .await
        .expect("subscribe");

    let mut resumed = Vec::new();
    for _ in 0..200 {
        for group in consumer.poll().await.expect("poll") {
            for record in group.iter() {
                resumed.push(String::from_utf8_lossy(&record.value().unwrap()).into_owned());
            }
        }
        if resumed.len() >= 3 {
            break;
        }
    }
    assert_eq!(
        resumed,
        vec!["v3", "v4", "v5"],
        "the second consumer must resume at the committed offset, not replay"
    );
}

/// **The callbacks fire on a real rebalance, and auto-commit lands.**
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a Kafka broker on localhost:9092"]
async fn a_rebalance_revokes_assigns_and_auto_commits() {
    struct Recorder {
        events: Arc<Mutex<Vec<String>>>,
    }
    impl barnabas_tokio::RebalanceListener for Recorder {
        fn on_revoked(&mut self, partitions: &[barnabas_core::group::TopicPartition]) {
            self.events
                .lock()
                .unwrap()
                .push(format!("revoked:{}", partitions.len()));
        }
        fn on_assigned(&mut self, partitions: &[barnabas_core::group::TopicPartition]) {
            self.events
                .lock()
                .unwrap()
                .push(format!("assigned:{}", partitions.len()));
        }
    }

    let topic = unique("rebal");
    let group = unique("rg");
    let mut prod = TestProducer::connect(&broker(), &topic).await;
    prod.create_topic_with_partitions(4).await;
    prod.produce_plain(4).await;

    let events = Arc::new(Mutex::new(Vec::new()));

    let mut first = barnabas_tokio::Consumer::new(
        barnabas_tokio::Tokio,
        &bootstrap(),
        "member-1",
        barnabas_core::IsolationLevel::ReadCommitted,
    )
    .await
    .expect("consumer");
    first.set_max_wait(Duration::from_millis(200));
    first.set_rebalance_listener(Box::new(Recorder {
        events: Arc::clone(&events),
    }));
    first.set_auto_commit(Some(Duration::from_millis(0)));
    first
        .subscribe(
            &group,
            vec![topic.clone()],
            Box::new(RangeAssignor),
            barnabas_tokio::EARLIEST,
        )
        .await
        .expect("subscribe");

    let mut seen = 0;
    for _ in 0..60 {
        for g in first.poll().await.expect("poll") {
            seen += g.len();
        }
        if seen >= 4 {
            break;
        }
    }
    assert_eq!(seen, 4, "the first member should read every record");
    assert!(
        events.lock().unwrap().iter().any(|e| e == "assigned:4"),
        "expected an assignment of four partitions, got {:?}",
        events.lock().unwrap()
    );

    let mut second = barnabas_tokio::Consumer::new(
        barnabas_tokio::Tokio,
        &bootstrap(),
        "member-2",
        barnabas_core::IsolationLevel::ReadCommitted,
    )
    .await
    .expect("consumer");
    second.set_max_wait(Duration::from_millis(200));
    second
        .subscribe(
            &group,
            vec![topic.clone()],
            Box::new(RangeAssignor),
            barnabas_tokio::EARLIEST,
        )
        .await
        .expect("subscribe");

    for _ in 0..80 {
        let _ = tokio::join!(first.poll(), second.poll());
        if events
            .lock()
            .unwrap()
            .iter()
            .any(|e| e.starts_with("revoked"))
        {
            break;
        }
    }

    let seen_events = events.lock().unwrap().clone();
    assert!(
        seen_events.iter().any(|e| e.starts_with("revoked")),
        "the first member should have been told it lost its partitions: {seen_events:?}"
    );

    first.unsubscribe().await.expect("leave 1");
    second.unsubscribe().await.expect("leave 2");

    let mut third = barnabas_tokio::Consumer::new(
        barnabas_tokio::Tokio,
        &bootstrap(),
        "member-3",
        barnabas_core::IsolationLevel::ReadCommitted,
    )
    .await
    .expect("consumer");
    third.set_max_wait(Duration::from_millis(200));
    third
        .subscribe(
            &group,
            vec![topic.clone()],
            Box::new(RangeAssignor),
            barnabas_tokio::EARLIEST,
        )
        .await
        .expect("subscribe");

    let mut replayed = 0;
    for _ in 0..40 {
        for g in third.poll().await.expect("poll") {
            replayed += g.len();
        }
    }
    assert!(
        replayed < 4,
        "auto-commit did not land: all {replayed} records were replayed"
    );
}

/// **A member that heartbeats but does not poll keeps its partitions.**
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a Kafka broker on localhost:9092"]
async fn heartbeating_without_polling_keeps_membership() {
    let topic = unique("hb");
    let mut prod = TestProducer::connect(&broker(), &topic).await;
    prod.create_topic_with_partitions(2).await;

    let mut consumer = barnabas_tokio::Consumer::new(
        barnabas_tokio::Tokio,
        &bootstrap(),
        "member-hb",
        barnabas_core::IsolationLevel::ReadCommitted,
    )
    .await
    .expect("consumer");
    consumer.set_max_wait(Duration::from_millis(100));
    consumer
        .subscribe(
            &unique("hbg"),
            vec![topic.clone()],
            Box::new(RangeAssignor),
            barnabas_tokio::EARLIEST,
        )
        .await
        .expect("subscribe");

    for _ in 0..40 {
        consumer.poll().await.expect("poll");
        if consumer.assignments().count() == 2 {
            break;
        }
    }
    assert_eq!(consumer.assignments().count(), 2, "expected an assignment");

    for _ in 0..20 {
        let changed = consumer.heartbeat().await.expect("heartbeat");
        assert!(!changed, "a heartbeat alone must not change the assignment");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        consumer.assignments().count(),
        2,
        "heartbeating should have kept the partitions"
    );

    consumer.unsubscribe().await.expect("leave");
}

/// **Cooperative rebalancing: the incumbent keeps what it is not losing.**
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a Kafka broker on localhost:9092"]
async fn cooperative_rebalancing_never_drops_everything() {
    let topic = unique("coop");
    let group = unique("coopg");
    let mut prod = TestProducer::connect(&broker(), &topic).await;
    prod.create_topic_with_partitions(4).await;

    async fn member(
        id: &'static str,
        group: String,
        topic: String,
        held: Arc<AtomicUsize>,
        stop: Arc<AtomicBool>,
    ) {
        let mut consumer = barnabas_tokio::Consumer::new(
            barnabas_tokio::Tokio,
            &bootstrap(),
            id,
            barnabas_core::IsolationLevel::ReadCommitted,
        )
        .await
        .expect("consumer");
        consumer.set_max_wait(Duration::from_millis(50));
        consumer.set_group_timeouts(Duration::from_secs(30), Duration::from_secs(20));
        consumer
            .subscribe(
                &group,
                vec![topic],
                Box::new(barnabas_core::group::CooperativeStickyAssignor),
                barnabas_tokio::EARLIEST,
            )
            .await
            .expect("subscribe");

        while !stop.load(Ordering::Relaxed) {
            consumer.poll().await.expect("poll");
            held.store(consumer.assignments().count(), Ordering::Relaxed);
        }
        let _ = consumer.unsubscribe().await;
        held.store(0, Ordering::Relaxed);
    }

    let stop = Arc::new(AtomicBool::new(false));
    let held_a = Arc::new(AtomicUsize::new(0));
    let held_b = Arc::new(AtomicUsize::new(0));

    // Spawn each consumer onto tokio's multi-threaded work-stealing pool —
    // live proof that `barnabas_tokio::Consumer` and its futures are `Send`.
    let task_a = tokio::spawn(member(
        "coop-1",
        group.clone(),
        topic.clone(),
        Arc::clone(&held_a),
        Arc::clone(&stop),
    ));

    for _ in 0..100 {
        if held_a.load(Ordering::Relaxed) == 4 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        held_a.load(Ordering::Relaxed),
        4,
        "the first member should take all four"
    );

    let task_b = tokio::spawn(member(
        "coop-2",
        group.clone(),
        topic.clone(),
        Arc::clone(&held_b),
        Arc::clone(&stop),
    ));

    let mut floor = 4usize;
    let mut stable_for = 0;
    for _ in 0..200 {
        let (a, b) = (
            held_a.load(Ordering::Relaxed),
            held_b.load(Ordering::Relaxed),
        );
        if a > 0 {
            floor = floor.min(a);
        }
        if a + b == 4 && a > 0 && b > 0 {
            stable_for += 1;
            if stable_for >= 5 {
                break;
            }
        } else {
            stable_for = 0;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let (a, b) = (
        held_a.load(Ordering::Relaxed),
        held_b.load(Ordering::Relaxed),
    );
    stop.store(true, Ordering::Relaxed);
    let _ = tokio::try_join!(task_a, task_b).expect("member tasks");

    assert_eq!(
        a + b,
        4,
        "every partition must be held by exactly one: {a} + {b}"
    );
    assert!(a > 0 && b > 0, "the four should be shared: {a} + {b}");
    assert!(
        floor > 0,
        "the incumbent dropped to zero partitions — that is an eager rebalance"
    );
}

/// `committed` reads back what `commit` wrote, and says **nothing** for a
/// partition never committed to.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a Kafka broker on localhost:9092"]
async fn committed_reports_only_what_was_committed() {
    let topic = unique("committed");
    let group = unique("committedg");
    let mut prod = TestProducer::connect(&broker(), &topic).await;
    prod.create_topic_with_partitions(2).await;
    prod.produce_plain(3).await;

    let mut consumer = barnabas_tokio::Consumer::new(
        barnabas_tokio::Tokio,
        &bootstrap(),
        "committed-1",
        barnabas_core::IsolationLevel::ReadUncommitted,
    )
    .await
    .expect("consumer");
    consumer.set_max_wait(Duration::from_millis(100));
    consumer
        .subscribe(
            &group,
            vec![topic.clone()],
            Box::new(RangeAssignor),
            barnabas_tokio::EARLIEST,
        )
        .await
        .expect("subscribe");

    let p0 = barnabas_core::group::TopicPartition::new(topic.clone(), 0);
    let p1 = barnabas_core::group::TopicPartition::new(topic.clone(), 1);

    let mut read = 0;
    for _ in 0..100 {
        for group in consumer.poll().await.expect("poll") {
            read += group.len();
        }
        if read >= 3 {
            break;
        }
    }
    assert_eq!(read, 3);

    let before = consumer
        .committed(std::slice::from_ref(&p0))
        .await
        .expect("committed");
    assert!(before.is_empty(), "nothing committed yet: {before:?}");

    consumer.commit().await.expect("commit");
    let after = consumer
        .committed(&[p0.clone(), p1.clone()])
        .await
        .expect("committed");
    assert_eq!(
        after.get(&p0),
        Some(&3),
        "the committed offset is the next one to read"
    );
    assert_eq!(
        after.get(&p1),
        Some(&0),
        "an empty partition commits its position, which is zero"
    );

    consumer.unsubscribe().await.expect("leave");
}
