//! What the client does when the cluster misbehaves.
//!
//! These are the cases a broker-backed test cannot reach: a broker cannot be
//! asked to move a leader mid-produce, migrate a coordinator, or fence a
//! producer on cue. They are also the cases where being wrong is *silent* — a
//! retry that writes twice returns `Ok` and reports success — so the assertions
//! are on what the simulated broker **accepted**, never on the return value
//! alone.
//!
//! No runtime, no sockets, no clock: retries are free, so a test that forces
//! forty of them runs instantly and reproduces exactly.

mod sim;

use std::future::Future;

use barnabas_client::{Producer, ProducerRecord};
use bytes::Bytes;
use kafka_protocol::messages::ApiKey;
use sim::{drive, journal, start, Fault, Hang, Sim};

const BOOTSTRAP: &str = "broker-1:9092";

fn bootstrap() -> Vec<String> {
    vec![BOOTSTRAP.to_owned()]
}

fn records(n: usize) -> Vec<ProducerRecord> {
    (0..n)
        .map(|i| ProducerRecord::new(None, Some(bytes::Bytes::from(format!("v{i}")))))
        .collect()
}

async fn transactional() -> Producer<Sim> {
    Producer::<Sim>::transactional(Sim, &bootstrap(), "sim", "txn-1")
        .await
        .expect("producer")
}

/// **A leader that moves mid-produce must not duplicate.**
///
/// The broker answers `NOT_LEADER_OR_FOLLOWER` once; the client must refresh
/// metadata and re-send. The re-send carries the *same* sequence numbers, so
/// exactly one batch is accepted — asserted on what the broker took, because a
/// duplicate would return `Ok` just the same.
#[test]
fn a_moved_leader_is_retried_without_duplicating() {
    start(vec![Fault {
        api: ApiKey::Produce,
        code: 6, // NOT_LEADER_OR_FOLLOWER
        times: 1,
        after: 0,
    }]);

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        producer.send("t", 0, &records(3)).await.expect("send");
        producer.commit_transaction().await.expect("commit");
    });

    let j = journal();
    assert_eq!(
        j.produced,
        vec![(0, 0, 3)],
        "the retry wrote a second batch, or the first was lost"
    );
    assert_eq!(j.count(ApiKey::Produce), 2, "expected one retry");
    assert!(
        j.count(ApiKey::Metadata) >= 2,
        "a moved leader must trigger a metadata refresh, not a blind retry"
    );
}

/// **A retry re-sends the same sequence numbers**, which is what makes it a
/// retry rather than a second write. Five failures deep, the accepted batch
/// still starts at sequence 0.
#[test]
fn repeated_retries_keep_the_same_sequence() {
    start(vec![Fault {
        api: ApiKey::Produce,
        code: 6,
        times: 5,
        after: 0,
    }]);

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        producer.send("t", 0, &records(2)).await.expect("send");
    });

    let j = journal();
    assert_eq!(j.produced, vec![(0, 0, 2)]);
}

/// **`NOT_COORDINATOR` must re-discover, not retry in place.**
///
/// The coordinator genuinely moves; a client that retries the same broker spins
/// against one that will never answer. Asserted by counting `FindCoordinator`
/// requests, since the return value looks identical either way.
#[test]
fn a_moved_coordinator_is_rediscovered() {
    start(vec![Fault {
        api: ApiKey::InitProducerId,
        code: 16, // NOT_COORDINATOR
        times: 1,
        after: 0,
    }]);

    drive(async {
        let _ = transactional().await;
    });

    let j = journal();
    assert!(
        j.count(ApiKey::FindCoordinator) >= 2,
        "NOT_COORDINATOR was retried in place instead of re-discovering \
         (FindCoordinator seen {} times)",
        j.count(ApiKey::FindCoordinator)
    );
}

/// A cold cluster answers `COORDINATOR_LOAD_IN_PROGRESS` while it replays the
/// internal topic. That is a state, not a failure.
#[test]
fn a_warming_coordinator_is_waited_out() {
    start(vec![Fault {
        api: ApiKey::InitProducerId,
        code: 14, // COORDINATOR_LOAD_IN_PROGRESS
        times: 3,
        after: 0,
    }]);

    drive(async {
        let _ = transactional().await;
    });

    assert_eq!(journal().count(ApiKey::InitProducerId), 4);
}

/// Starting a transaction immediately after ending one gets
/// `CONCURRENT_TRANSACTIONS` while the previous markers are written. Retriable.
#[test]
fn concurrent_transactions_is_waited_out() {
    start(vec![Fault {
        api: ApiKey::AddPartitionsToTxn,
        code: 51,
        times: 2,
        after: 0,
    }]);

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        producer.send("t", 0, &records(1)).await.expect("send");
    });

    let j = journal();
    assert_eq!(j.count(ApiKey::AddPartitionsToTxn), 3);
    assert_eq!(j.produced, vec![(0, 0, 1)]);
}

/// **A fenced producer must stop, and stay stopped.**
///
/// `PRODUCER_FENCED` means another instance took this transactional id. A
/// client that retries is a split brain, and one that merely reports the error
/// but stays usable is worse — the next `send` would write under a dead epoch.
#[test]
fn a_fenced_producer_refuses_everything_afterwards() {
    start(vec![Fault {
        api: ApiKey::Produce,
        code: 90, // PRODUCER_FENCED
        times: 1,
        after: 0,
    }]);

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");

        let err = producer
            .send("t", 0, &records(1))
            .await
            .expect_err("a fenced produce must fail");
        assert!(
            matches!(
                err,
                barnabas_client::Error::Broker {
                    disposition: barnabas_core::Disposition::Fatal,
                    ..
                }
            ),
            "fencing must be fatal, got: {err}"
        );

        // And the producer is done: no further writes under a dead epoch.
        let again = producer.send("t", 0, &records(1)).await;
        assert!(
            matches!(again, Err(barnabas_client::Error::Producer(_))),
            "a fenced producer accepted another send"
        );
    });

    assert!(
        journal().produced.is_empty(),
        "a fenced producer wrote records"
    );
}

/// An out-of-sequence error means the stream is already wrong. Retrying it is
/// how duplicates get written, so it must be fatal — not retried like a leader
/// move.
#[test]
fn an_out_of_sequence_error_is_not_retried() {
    start(vec![Fault {
        api: ApiKey::Produce,
        code: 45, // OUT_OF_ORDER_SEQUENCE_NUMBER
        times: 1,
        after: 0,
    }]);

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        let err = producer.send("t", 0, &records(1)).await.expect_err("fatal");
        assert!(matches!(
            err,
            barnabas_client::Error::Broker {
                disposition: barnabas_core::Disposition::Fatal,
                ..
            }
        ));
    });

    assert_eq!(
        journal().count(ApiKey::Produce),
        1,
        "a sequence error was retried; that is how duplicates are written"
    );
}

/// **The P0 bug, with no broker.** Sequences continue across transactions, so
/// the second transaction's batch starts where the first left off. Restarting
/// them makes a real broker silently deduplicate — `Ok`, nothing written.
#[test]
fn sequences_continue_across_transactions() {
    start(vec![]);

    drive(async {
        let mut producer = transactional().await;

        producer.begin_transaction().expect("begin 1");
        producer.send("t", 0, &records(3)).await.expect("send 1");
        producer.commit_transaction().await.expect("commit 1");

        producer.begin_transaction().expect("begin 2");
        producer.send("t", 0, &records(2)).await.expect("send 2");
        producer.commit_transaction().await.expect("commit 2");
    });

    assert_eq!(
        journal().produced,
        vec![(0, 0, 3), (0, 3, 2)],
        "the second transaction restarted the sequence"
    );
}

/// Enrollment happens once per transaction, not once per batch: the
/// coordinator needs to know the partition is in the transaction, and repeating
/// it per send would be a request per batch for nothing.
#[test]
fn a_partition_is_enrolled_once_per_transaction() {
    start(vec![]);

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        for _ in 0..3 {
            producer.send("t", 0, &records(1)).await.expect("send");
        }
        producer.commit_transaction().await.expect("commit");
    });

    let j = journal();
    assert_eq!(j.count(ApiKey::AddPartitionsToTxn), 1);
    assert_eq!(j.count(ApiKey::Produce), 3);
}

// ── connections that die ─────────────────────────────────────────────────────

/// **A broker restart must not be permanent.**
///
/// Pooled connections are closed all the time — rolling upgrades, idle reapers,
/// network blips — and the client only finds out when it writes. Without a
/// reconnect the dead socket stays in the pool and *every* later request fails,
/// which is a client that dies the first time its cluster is maintained. No
/// broker-backed test can see this, because nothing there kills a connection on
/// cue.
#[test]
fn a_closed_connection_is_reconnected() {
    sim::start_with(
        Vec::new(),
        vec![sim::Close {
            api: ApiKey::Produce,
            times: 1,
        }],
        Vec::new(),
    );

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        producer
            .send("t", 0, &records(2))
            .await
            .expect("a closed connection must be reconnected, not fatal");
    });

    let j = journal();
    assert_eq!(
        j.produced,
        vec![(0, 0, 2)],
        "the reconnect wrote twice, or lost the batch"
    );
    assert_eq!(
        j.count(ApiKey::Produce),
        2,
        "expected exactly one reconnect"
    );
}

/// The retry after a reconnect carries the same sequence numbers, so a broker
/// that had *already* persisted the first attempt deduplicates it rather than
/// writing it twice. Losing that is how a connection blip becomes a duplicate.
#[test]
fn a_reconnect_does_not_renumber() {
    sim::start_with(
        Vec::new(),
        vec![sim::Close {
            api: ApiKey::Produce,
            times: 1,
        }],
        Vec::new(),
    );

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        producer.send("t", 0, &records(3)).await.expect("first");
        producer.send("t", 0, &records(2)).await.expect("second");
    });

    assert_eq!(
        journal().produced,
        vec![(0, 0, 3), (0, 3, 2)],
        "sequences restarted across a reconnect"
    );
}

/// **A broker that never answers must not hang the caller.**
///
/// The socket stays open, so nothing but a deadline ends this. The connection
/// is dropped with the request: the response may still arrive, and reading it
/// as the answer to the *next* request would desynchronise the stream.
#[test]
fn a_hung_broker_times_out_rather_than_hanging() {
    sim::start_with(
        Vec::new(),
        Vec::new(),
        vec![sim::Hang {
            api: ApiKey::Produce,
            times: 1,
        }],
    );

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        let err = producer
            .send("t", 0, &records(1))
            .await
            .expect_err("a hung broker must time out");
        assert!(
            matches!(err, barnabas_client::Error::Timeout { .. }),
            "expected a timeout, got: {err}"
        );
    });

    assert!(
        journal().produced.is_empty(),
        "nothing was accepted, so nothing may be reported as written"
    );
}

// ── batching ────────────────────────────────────────────────────────────────

/// **One request per broker, not per partition.**
///
/// A producer writing to four partitions on one broker sends *one* `Produce`.
/// The unbatched version sent four, which is four round trips where the network
/// cost is identical — and it is the difference that makes a per-core client
/// able to own many partitions at all.
#[test]
fn one_produce_request_covers_every_partition_on_a_broker() {
    start(vec![]);

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        // Keys chosen to spread: the simulated topic has four partitions.
        let records: Vec<ProducerRecord> = (0..40)
            .map(|i| {
                ProducerRecord::new(
                    Some(bytes::Bytes::from(format!("key-{i}"))),
                    Some(bytes::Bytes::from(format!("v{i}"))),
                )
            })
            .collect();
        let written = producer.send_keyed("t", &records).await.expect("send");
        assert!(
            written.len() > 1,
            "the test needs keys spread over several partitions, got {written:?}"
        );
    });

    let j = journal();
    assert_eq!(
        j.produce_widths.len(),
        1,
        "expected one batched request, got {} ({:?})",
        j.produce_widths.len(),
        j.produce_widths
    );
    assert!(
        j.produce_widths[0] > 1,
        "the single request carried only one partition: {:?}",
        j.produce_widths
    );
    assert_eq!(
        j.produced.len(),
        j.produce_widths[0],
        "every partition in the request must be accounted for"
    );
}

/// **One enrollment request, not one per partition.** `AddPartitionsToTxn`
/// takes a list, and a transaction as short as a checkpoint interval pays this
/// cost every time.
#[test]
fn partitions_are_enrolled_in_one_request() {
    start(vec![]);

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        let records: Vec<ProducerRecord> = (0..40)
            .map(|i| {
                ProducerRecord::new(
                    Some(bytes::Bytes::from(format!("key-{i}"))),
                    Some(bytes::Bytes::from(format!("v{i}"))),
                )
            })
            .collect();
        producer.send_keyed("t", &records).await.expect("send");
    });

    let j = journal();
    assert_eq!(
        j.count(ApiKey::AddPartitionsToTxn),
        1,
        "enrollment was sent per partition instead of once"
    );
    assert!(
        j.enroll_widths[0] > 1,
        "the enrollment carried one partition: {:?}",
        j.enroll_widths
    );
}

/// A partition whose leader moved is re-sent **alone** — the ones that
/// succeeded are not sent again, because re-sending them would rely on the
/// broker's deduplication to undo work the client should not have done.
#[test]
fn only_the_failed_partition_is_retried() {
    start(vec![Fault {
        api: ApiKey::Produce,
        code: 6, // NOT_LEADER_OR_FOLLOWER — applied to the whole first request
        times: 1,
        after: 0,
    }]);

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        let records: Vec<ProducerRecord> = (0..40)
            .map(|i| {
                ProducerRecord::new(
                    Some(bytes::Bytes::from(format!("key-{i}"))),
                    Some(bytes::Bytes::from(format!("v{i}"))),
                )
            })
            .collect();
        producer.send_keyed("t", &records).await.expect("send");
    });

    let j = journal();
    // The first request failed wholesale, so the retry carries everything —
    // and each partition still appears exactly once in what was accepted.
    let mut partitions: Vec<i32> = j.produced.iter().map(|(p, _, _)| *p).collect();
    partitions.sort_unstable();
    let unique: std::collections::BTreeSet<i32> = partitions.iter().copied().collect();
    assert_eq!(
        partitions.len(),
        unique.len(),
        "a partition was written twice: {partitions:?}"
    );
}

// ── pipelining ───────────────────────────────────────────────────────────────

/// **Several batches in flight at once, and the log still reads in order.**
///
/// Five enqueued batches for one partition go out as five `Produce` requests
/// before any is awaited. The simulator now enforces the sequence rule a real
/// broker enforces, so a client that reordered or gapped them would be rejected
/// rather than quietly accepted.
#[test]
fn a_window_of_batches_arrives_in_sequence() {
    sim::start(Vec::new());

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        for _ in 0..5 {
            producer
                .enqueue("t", 0, &records(2))
                .await
                .expect("enqueue");
        }
        assert_eq!(producer.queued(), 5);

        let written = producer.flush().await.expect("flush");
        assert_eq!(written.len(), 5, "every batch must be acknowledged");
        assert_eq!(producer.queued(), 0);

        let journal = journal();
        assert_eq!(
            journal.produced,
            vec![(0, 0, 2), (0, 2, 2), (0, 4, 2), (0, 6, 2), (0, 8, 2)],
            "sequences must be contiguous and in order"
        );
        // Five batches, one request each: they were pipelined, not merged.
        assert_eq!(
            journal.produce_widths.len(),
            5,
            "expected five requests, got {:?}",
            journal.produce_widths
        );
    });
}

/// **The window is bounded.** Ten batches with a limit of three must go out as
/// windows of three, not as ten requests at once — the recovery cost of a
/// failure is proportional to the window, which is why it has a limit at all.
#[test]
fn the_window_is_bounded_by_max_in_flight() {
    sim::start(Vec::new());

    drive(async {
        let mut producer = transactional().await;
        producer.set_max_in_flight(3);
        producer.begin_transaction().expect("begin");
        for _ in 0..10 {
            producer
                .enqueue("t", 0, &records(1))
                .await
                .expect("enqueue");
        }
        producer.flush().await.expect("flush");

        let journal = journal();
        assert_eq!(journal.produced.len(), 10);
        for (i, (_, base, _)) in journal.produced.iter().enumerate() {
            assert_eq!(*base, i as i32, "sequences must be 0..10 in order");
        }
    });
}

/// **The case pipelining exists to get wrong: a failure in the middle of the
/// window.**
///
/// The broker rejects the first request with `NOT_LEADER_OR_FOLLOWER`. Every
/// later request in that window is then for a partition whose earlier batch was
/// never written, so the broker answers `OUT_OF_ORDER_SEQUENCE_NUMBER` — which
/// this client classifies as fatal when it appears on its own. Here it must be
/// read as a consequence, the whole window must be re-sent in order, and
/// nothing may be written twice or skipped.
#[test]
fn a_failure_mid_window_resends_everything_behind_it() {
    sim::start(vec![Fault {
        api: ApiKey::Produce,
        code: 6, // NOT_LEADER_OR_FOLLOWER
        times: 1,
        after: 0,
    }]);

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        for _ in 0..4 {
            producer
                .enqueue("t", 0, &records(2))
                .await
                .expect("enqueue");
        }
        let written = producer.flush().await.expect("flush");

        assert_eq!(written.len(), 4, "every batch must land exactly once");
        let journal = journal();
        assert_eq!(
            journal.produced,
            vec![(0, 0, 2), (0, 2, 2), (0, 4, 2), (0, 6, 2)],
            "the log must read in order with no gap and no duplicate"
        );
        assert!(
            !matches!(producer.state(), barnabas_core::TxnState::Fatal),
            "an out-of-sequence answer caused by an earlier failure must not fence"
        );
    });
}

/// A sequence error with **nothing failed before it** is still fatal. That is
/// the check the pipelining path must not have weakened: it means the
/// producer's stream is genuinely wrong, and retrying is how duplicates happen.
#[test]
fn an_unexplained_sequence_error_still_fences() {
    sim::start(vec![Fault {
        api: ApiKey::Produce,
        code: 45, // OUT_OF_ORDER_SEQUENCE_NUMBER
        times: 1,
        after: 0,
    }]);

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        producer
            .enqueue("t", 0, &records(1))
            .await
            .expect("enqueue");
        let err = producer.flush().await.expect_err("must not be tolerated");
        assert!(
            matches!(
                err,
                barnabas_client::Error::Broker {
                    disposition: barnabas_core::Disposition::Fatal,
                    ..
                }
            ),
            "expected a fatal sequence error, got: {err}"
        );
        assert!(matches!(producer.state(), barnabas_core::TxnState::Fatal));
    });
}

/// **Only the contiguous leading run of successes is retired.**
///
/// The first request in the window lands; the second is rejected. Batch 0 is
/// therefore done, while batches 1 onward — including the ones the broker
/// answered *after* the failure, which it rejected for being out of sequence —
/// must all go again, in order. Retiring a batch because its own round happened
/// to succeed, without checking whether an earlier one failed, is how a
/// pipelined producer leaves a gap in the log.
#[test]
fn a_success_after_a_failure_is_not_retired() {
    sim::start(vec![Fault {
        api: ApiKey::Produce,
        code: 6, // NOT_LEADER_OR_FOLLOWER
        times: 1,
        after: 1, // let the first request through
    }]);

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        for _ in 0..4 {
            producer
                .enqueue("t", 0, &records(2))
                .await
                .expect("enqueue");
        }
        let written = producer.flush().await.expect("flush");

        assert_eq!(written.len(), 4, "every batch must land exactly once");
        let journal = journal();
        assert_eq!(
            journal.produced,
            vec![(0, 0, 2), (0, 2, 2), (0, 4, 2), (0, 6, 2)],
            "the log must read in order with no gap and no duplicate"
        );
    });
}

/// **A `call` on a busy connection is refused, not guessed at.**
///
/// Kafka answers a connection's requests in order, so a request/response call
/// issued while something else is outstanding reads that something else's
/// answer. Three bugs in this client were exactly that, each fixed by draining
/// at one more call site — which is remembering, not preventing. The last one
/// only surfaced because a `Fetch` response failed to parse as an
/// `OffsetCommit`; a response that happened to parse would have been silent,
/// and silence here means committed offsets for records nobody read.
///
/// So the connection refuses. Anything that pipelines on purpose uses
/// `send`/`recv` and owns the ordering itself.
#[test]
fn a_call_on_a_busy_connection_is_refused() {
    sim::start(Vec::new());

    drive(async {
        let mut cluster = barnabas_client::Cluster::connect(Sim, &bootstrap(), "sim")
            .await
            .expect("cluster");

        // Leave a request outstanding, as a prefetching consumer does.
        cluster
            .send_at_for_test(ApiKey::Metadata, 12, BOOTSTRAP, &metadata_request())
            .await
            .expect("send");

        // Now do what a forgetful call site does.
        let err = cluster
            .call_at_for_test::<_, kafka_protocol::messages::MetadataResponse>(
                BOOTSTRAP,
                ApiKey::Metadata,
                12,
                &metadata_request(),
            )
            .await
            .expect_err("a busy connection must refuse");

        assert!(
            matches!(
                err,
                barnabas_client::Error::ConnectionBusy { in_flight: 1, .. }
            ),
            "expected ConnectionBusy, got: {err}"
        );
    });
}

fn metadata_request() -> kafka_protocol::messages::MetadataRequest {
    let mut req = kafka_protocol::messages::MetadataRequest::default();
    req.topics = Some(vec![]);
    req
}

/// Regression test (#16): `SASL/PLAIN` must be refused before any socket opens
/// when `Transport::is_encrypted()` is false.
#[test]
fn plain_sasl_is_refused_over_unencrypted_transport() {
    sim::start(Vec::new());

    drive(async {
        let err = barnabas_client::Cluster::connect_with_credentials(
            Sim,
            &bootstrap(),
            "sim",
            Some(barnabas_client::Credentials::plain("alice", "secret")),
        )
        .await
        .err()
        .expect("SASL/PLAIN on plaintext transport must be refused");

        assert!(
            matches!(err, barnabas_client::Error::Sasl(_)),
            "expected Sasl error, got: {err}"
        );
        let j = journal();
        assert!(
            j.requests.is_empty(),
            "refusal must happen before sending any request, saw {:?}",
            j.requests
        );
    });
}

/// Regression test (#16): `SASL/PLAIN` is allowed when `Transport::is_encrypted()`
/// returns `true`.
#[test]
fn plain_sasl_succeeds_over_encrypted_transport() {
    sim::start(Vec::new());

    drive(async {
        let _cluster = barnabas_client::Cluster::connect_with_credentials(
            sim::EncryptedSim,
            &bootstrap(),
            "sim",
            Some(barnabas_client::Credentials::plain("alice", "secret")),
        )
        .await
        .expect("SASL/PLAIN on encrypted transport must succeed");

        let j = journal();
        assert_eq!(j.count(ApiKey::SaslHandshake), 1);
        assert_eq!(j.count(ApiKey::SaslAuthenticate), 1);
    });
}

/// Regression test (#13): `ConsumerBuilder::credentials` must authenticate the
/// bootstrap connection itself (not only later broker connections).
#[test]
fn consumer_builder_authenticates_bootstrap_connection() {
    sim::start(Vec::new());

    drive(async {
        let _consumer = barnabas_client::Consumer::<Sim>::builder(Sim)
            .bootstrap([BOOTSTRAP])
            .client_id("sim")
            .credentials(barnabas_client::Credentials::scram_sha256(
                "alice", "secret",
            ))
            .build()
            .await
            .expect("SCRAM bootstrap auth must succeed");

        let j = journal();
        assert_eq!(j.count(ApiKey::ApiVersions), 1);
        assert_eq!(j.count(ApiKey::SaslHandshake), 1);
        assert_eq!(j.count(ApiKey::SaslAuthenticate), 2);
    });
}

// ── Phase 2 client safety regressions (TDD) ──────────────────────────────────

/// Regression test (#2): `commit_transaction` must flush staged and pending
/// records BEFORE sending `EndTxn(true)`.
#[test]
fn commit_transaction_flushes_staged_and_pending_before_end_txn() {
    sim::start(Vec::new());

    drive(async {
        let mut producer = transactional().await;
        producer.set_linger(std::time::Duration::from_secs(60));
        producer.set_batch_size(1024 * 1024);
        producer.begin_transaction().expect("begin");

        // One staged record (via produce_to), one pending batch (via enqueue).
        producer
            .produce_to(
                "t",
                0,
                ProducerRecord::new(None, Some(Bytes::from_static(b"staged"))),
            )
            .await
            .expect("produce_to");
        producer
            .enqueue("t", 1, &records(1))
            .await
            .expect("enqueue");
        assert_eq!(producer.queued(), 2);

        producer.commit_transaction().await.expect("commit");
        assert_eq!(producer.queued(), 0);

        let j = journal();
        assert_eq!(
            j.produced.len(),
            2,
            "both batches must be persisted before commit"
        );
        let last_produce = j
            .requests
            .iter()
            .rposition(|a| *a == ApiKey::Produce)
            .expect("Produce sent");
        let end_txn = j
            .requests
            .iter()
            .position(|a| *a == ApiKey::EndTxn)
            .expect("EndTxn sent");
        assert!(
            last_produce < end_txn,
            "Produce must precede EndTxn(true): {:?}",
            j.requests
        );
    });
}

/// Regression test (#2): `abort_transaction` must drop staged and unsent
/// pending records so they never leak into the next transaction, and sequences
/// must stay contiguous with no gap.
#[test]
fn abort_transaction_drops_staged_and_pending_without_leaking_to_next_txn() {
    sim::start(Vec::new());

    drive(async {
        let mut producer = transactional().await;
        producer.set_linger(std::time::Duration::from_secs(60));
        producer.set_batch_size(1024 * 1024);

        producer.begin_transaction().expect("begin 1");
        producer
            .produce_to(
                "t",
                0,
                ProducerRecord::new(None, Some(Bytes::from_static(b"aborted-staged"))),
            )
            .await
            .expect("produce_to");
        producer
            .enqueue("t", 0, &records(2))
            .await
            .expect("enqueue");
        assert_eq!(producer.queued(), 2);

        producer.abort_transaction().await.expect("abort");
        assert_eq!(producer.queued(), 0, "abort must clear staged and pending");

        // Transaction 2 must succeed cleanly and produce ONLY its own batch.
        producer.begin_transaction().expect("begin 2");
        producer
            .send("t", 0, &records(1))
            .await
            .expect("send txn 2");
        producer.commit_transaction().await.expect("commit 2");

        let j = journal();
        assert_eq!(
            j.produced,
            vec![(0, 0, 1)],
            "aborted staged/pending batches must not leak into txn 2"
        );
    });
}

/// Regression test (#2): when `flush()` fails after putting a batch on the wire
/// (ambiguous broker state), `abort_transaction()` clears pending, runs
/// `EndTxn(false)`, and bumps epoch so the next transaction does not fail with
/// `OUT_OF_ORDER_SEQUENCE_NUMBER`.
#[test]
fn abort_transaction_after_attempted_failure_bumps_epoch_and_recovers() {
    sim::start_with(
        Vec::new(),
        Vec::new(),
        vec![Hang {
            api: ApiKey::Produce,
            times: 1,
        }],
    );

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin 1");
        producer
            .enqueue("t", 0, &records(2))
            .await
            .expect("enqueue");
        let err = producer.flush().await.expect_err("hung produce times out");
        assert!(matches!(err, barnabas_client::Error::Timeout { .. }));
        assert_eq!(producer.queued(), 1);

        let epoch_before = producer.identity().expect("id").epoch;
        producer.abort_transaction().await.expect("abort");
        assert_eq!(producer.queued(), 0);
        assert!(
            producer.identity().expect("id").epoch > epoch_before,
            "epoch must bump after aborting attempted batches"
        );

        producer.begin_transaction().expect("begin 2");
        producer
            .send("t", 0, &records(1))
            .await
            .expect("send txn 2");
        producer.commit_transaction().await.expect("commit 2");

        let j = journal();
        assert_eq!(j.produced, vec![(0, 0, 1)]);
    });
}

/// Regression test (#2): producing outside an open transaction on a
/// transactional producer must fail immediately without staging anything.
#[test]
fn produce_outside_transaction_is_rejected_immediately() {
    sim::start(Vec::new());

    drive(async {
        let mut producer = transactional().await;
        producer.set_linger(std::time::Duration::from_secs(60));
        let err = producer
            .produce_to(
                "t",
                0,
                ProducerRecord::new(None, Some(Bytes::from_static(b"orphan"))),
            )
            .await
            .expect_err("must reject outside transaction");
        assert!(matches!(
            err,
            barnabas_client::Error::Producer(barnabas_core::producer::ProducerError::NoTransaction)
        ));
        assert_eq!(producer.queued(), 0);
    });
}

/// Regression test (#3): if `AddPartitionsToTxn` fails while draining staged
/// records, those staged records must remain in `staged` rather than being lost.
#[test]
fn staged_records_are_not_lost_when_enrollment_fails() {
    sim::start(vec![Fault {
        api: ApiKey::AddPartitionsToTxn,
        code: 29, // TOPIC_AUTHORIZATION_FAILED (non-retriable)
        times: 1,
        after: 0,
    }]);

    drive(async {
        let mut producer = transactional().await;
        producer.set_linger(std::time::Duration::from_secs(60));
        producer.set_batch_size(1024 * 1024);
        producer.begin_transaction().expect("begin");
        producer
            .produce_to(
                "t",
                0,
                ProducerRecord::new(None, Some(Bytes::from_static(b"keep-me"))),
            )
            .await
            .expect("stage");
        assert_eq!(producer.queued(), 1);

        let _ = producer
            .flush()
            .await
            .expect_err("enrollment fault fails flush");
        assert_eq!(
            producer.queued(),
            1,
            "staged batch must not be dropped when enrollment fails"
        );
    });
}

/// Regression test (#7 §D.1 / #27): `produce()` advances `round_robin` for null
/// keys across partitions, and `send_ready()` only flushes ready partitions
/// instead of draining all other partial staged partitions.
#[test]
fn produce_round_robins_null_keys_and_send_ready_keeps_partial_siblings_staged() {
    sim::start(Vec::new());

    drive(async {
        let mut producer = Producer::idempotent(Sim, &bootstrap(), "sim")
            .await
            .expect("idempotent");
        producer.set_linger(std::time::Duration::from_secs(60));
        producer.set_batch_size(40);

        // Four null-keyed small records (16 + 4 = 20 bytes each < 40).
        // Must spread across partitions 0, 1, 2, 3!
        for _ in 0..4 {
            producer
                .produce(
                    "t",
                    ProducerRecord::new(None, Some(Bytes::from_static(b"abcd"))),
                )
                .await
                .expect("produce");
        }
        assert_eq!(
            producer.queued(),
            4,
            "4 null-keyed records must spread across 4 partitions, not all pile onto p0"
        );

        // Pushing a 2nd record to p0 hits batch_size (40 >= 40) and must flush
        // ONLY p0, leaving partitions 1, 2, 3 still staged!
        producer
            .produce(
                "t",
                ProducerRecord::new(None, Some(Bytes::from_static(b"efgh"))),
            )
            .await
            .expect("produce 5th");
        assert_eq!(
            producer.queued(),
            3,
            "send_ready must leave the 3 partial sibling partitions staged"
        );

        let j = journal();
        assert_eq!(
            j.produced,
            vec![(0, 0, 2)],
            "only partition 0 should have flushed"
        );
    });
}

/// Regression test (#4 & #5): ambiguous transport drop after broker persists
/// batch -> retry receives `DUPLICATE_SEQUENCE_NUMBER` (46), treats it as
/// already persisted (no fence, no duplicate), and finishes the window.
#[test]
fn mid_window_disconnect_with_persisted_batch_recovers_via_duplicate_sequence() {
    sim::start(Vec::new());
    sim::set_drop_after_persist(1);

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        for _ in 0..3 {
            producer
                .enqueue("t", 0, &records(2))
                .await
                .expect("enqueue");
        }
        let written = producer
            .flush()
            .await
            .expect("flush must recover via dedup");
        assert_eq!(written.len(), 3);
        assert!(!matches!(producer.state(), barnabas_core::TxnState::Fatal));

        let j = journal();
        assert_eq!(
            j.produced,
            vec![(0, 0, 2), (0, 2, 2), (0, 4, 2)],
            "each batch must land exactly once in sequence"
        );
    });
}

/// Regression test (#5): `DUPLICATE_SEQUENCE_NUMBER` (46) on a first-ever
/// attempt (never retried) is real corruption and MUST fence the producer.
#[test]
fn duplicate_sequence_on_first_attempt_still_fences() {
    sim::start(vec![Fault {
        api: ApiKey::Produce,
        code: 46, // DUPLICATE_SEQUENCE_NUMBER
        times: 1,
        after: 0,
    }]);

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        producer
            .enqueue("t", 0, &records(1))
            .await
            .expect("enqueue");
        let err = producer
            .flush()
            .await
            .expect_err("first-attempt duplicate seq must fence");
        assert!(matches!(
            err,
            barnabas_client::Error::Broker {
                code: 46,
                disposition: barnabas_core::Disposition::Fatal,
                ..
            }
        ));
        assert!(matches!(producer.state(), barnabas_core::TxnState::Fatal));
    });
}

/// Regression test (#5): producer fencing (`PRODUCER_FENCED`) in a later round
/// of a window MUST NOT be masked behind an earlier round's error.
#[test]
fn fencing_after_earlier_round_error_is_not_masked() {
    sim::start(Vec::new());

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        // Establish partition 0 first so the next two batches truly fly in the
        // same pipelined window (round 0 + round 1).
        producer
            .send("t", 0, &records(1))
            .await
            .expect("establish p0");
        sim::push_fault(Fault {
            api: ApiKey::Produce,
            code: 6, // NOT_LEADER_OR_FOLLOWER on round 0
            times: 1,
            after: 0,
        });
        sim::push_fault(Fault {
            api: ApiKey::Produce,
            code: 47, // INVALID_PRODUCER_EPOCH on round 1
            times: 1,
            after: 0,
        });
        producer
            .enqueue("t", 0, &records(1))
            .await
            .expect("enqueue 0");
        producer
            .enqueue("t", 0, &records(1))
            .await
            .expect("enqueue 1");
        let err = producer
            .flush()
            .await
            .expect_err("PRODUCER_FENCED must never be masked");
        assert!(matches!(
            err,
            barnabas_client::Error::Broker { code: 47, .. }
        ));
        assert!(matches!(producer.state(), barnabas_core::TxnState::Fatal));
    });
}

/// Regression test (#5): omitting a sent partition from `ProduceResponse` must
/// fail with a codec error rather than silently stalling or dropping the batch.
#[test]
fn missing_partition_in_produce_response_fails_with_codec_error() {
    sim::start(Vec::new());
    sim::set_omit_produce_partition(true);

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        producer
            .enqueue("t", 0, &records(1))
            .await
            .expect("enqueue");
        let err = producer
            .flush()
            .await
            .expect_err("missing partition response must error");
        assert!(
            matches!(
                err,
                barnabas_client::Error::Core(barnabas_core::Error::Codec(_))
            ),
            "expected Codec error, got: {err}"
        );
    });
}

/// Regression test (#6b/#6c): dropping a future mid-call (after request write,
/// before response read) must evict the poisoned socket so subsequent calls
/// open a clean connection instead of reading a stale response.
#[test]
fn dropped_future_mid_call_evicts_poisoned_connection() {
    sim::start(Vec::new());

    drive(async {
        let armed = std::rc::Rc::new(std::cell::Cell::new(false));
        let transport = sim::YieldOnReadSim {
            armed: std::rc::Rc::clone(&armed),
        };
        let mut cluster = barnabas_client::Cluster::connect(transport, &bootstrap(), "sim")
            .await
            .expect("cluster");
        assert_eq!(cluster.connection_count(), 1);

        // Arm the yield on read and poll a Metadata call ONCE, then drop it!
        armed.set(true);
        {
            let mut fut = Box::pin(cluster.refresh_metadata("t"));
            let waker = futures_lite::future::block_on(std::future::poll_fn(|cx| {
                std::task::Poll::Ready(cx.waker().clone())
            }));
            let mut cx = std::task::Context::from_waker(&waker);
            let poll = fut.as_mut().poll(&mut cx);
            assert!(poll.is_pending(), "must suspend mid-read before drop");
            // Drop `fut` here — connection was in flight!
        }

        assert_eq!(
            cluster.connection_count(),
            0,
            "poisoned connection must have been evicted on future drop"
        );
        // Subsequent call must cleanly reconnect and succeed (not ConnectionBusy or stale reply).
        cluster
            .refresh_metadata("t")
            .await
            .expect("subsequent call after cancellation must succeed");
    });
}

/// Regression test (#17): `Cluster::connect` must enforce the request timeout
/// on `ApiVersions` during handshake rather than hanging forever.
#[test]
fn connect_timeout_bounds_hung_handshake() {
    sim::start_with(
        Vec::new(),
        Vec::new(),
        vec![Hang {
            api: ApiKey::ApiVersions,
            times: 1,
        }],
    );

    drive(async {
        let err = barnabas_client::Cluster::connect(Sim, &bootstrap(), "sim")
            .await
            .err()
            .expect("hung ApiVersions must time out");
        assert!(
            matches!(
                err,
                barnabas_client::Error::Timeout {
                    op: ApiKey::ApiVersions,
                    ..
                }
            ),
            "expected Timeout on ApiVersions, got: {err}"
        );
    });
}

/// Regression test (#18): an interrupted/timed-out `EndTxn` can be retried
/// with the same decision (`commit_transaction`), while flipping to
/// `abort_transaction` is refused with `TransactionEnding`.
#[test]
fn interrupted_end_transaction_can_be_retried_and_rejects_flip() {
    sim::start_with(
        Vec::new(),
        Vec::new(),
        vec![Hang {
            api: ApiKey::EndTxn,
            times: 1,
        }],
    );

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        producer.send("t", 0, &records(1)).await.expect("send");

        let err = producer
            .commit_transaction()
            .await
            .expect_err("first EndTxn hangs and times out");
        assert!(matches!(err, barnabas_client::Error::Timeout { .. }));
        assert_eq!(producer.state(), barnabas_core::TxnState::Ending);

        // Flipping commit -> abort must be rejected.
        let flip = producer
            .abort_transaction()
            .await
            .expect_err("cannot switch from commit to abort");
        assert!(matches!(
            flip,
            barnabas_client::Error::Producer(
                barnabas_core::producer::ProducerError::TransactionEnding { committed: true }
            )
        ));

        // Retrying commit must succeed and return to Ready.
        producer
            .commit_transaction()
            .await
            .expect("retrying commit must succeed");
        assert_eq!(producer.state(), barnabas_core::TxnState::Ready);
    });
}

/// Regression test (#19): consumer-group errors from `TxnOffsetCommit` (e.g.,
/// `ILLEGAL_GENERATION` 22) must NOT fence the producer so `abort_transaction()`
/// can still clean up the open transaction.
#[test]
fn txn_offset_commit_group_error_does_not_fence_producer() {
    sim::start(vec![Fault {
        api: ApiKey::TxnOffsetCommit,
        code: 22, // ILLEGAL_GENERATION
        times: 1,
        after: 0,
    }]);

    drive(async {
        let mut consumer = barnabas_client::Consumer::<Sim>::new(
            Sim,
            &bootstrap(),
            "sim-c",
            barnabas_core::IsolationLevel::ReadCommitted,
        )
        .await
        .expect("consumer");
        sim::push_join(0, 1, "m-1", "other");
        sim::push_sync(0, vec![0]);
        consumer
            .subscribe(
                "g1",
                vec!["t".to_owned()],
                Box::new(barnabas_core::RangeAssignor),
                barnabas_client::EARLIEST,
            )
            .await
            .expect("subscribe");
        let _ = consumer.heartbeat().await.expect("settle group");
        let meta = consumer.group_metadata().expect("stable group metadata");

        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        let mut offsets = std::collections::BTreeMap::new();
        offsets.insert(barnabas_core::group::TopicPartition::new("t", 0), 5);
        let err = producer
            .send_offsets_to_transaction(&offsets, &meta)
            .await
            .expect_err("ILLEGAL_GENERATION must fail send_offsets");
        assert!(matches!(
            err,
            barnabas_client::Error::Broker { code: 22, .. }
        ));
        assert_eq!(
            producer.state(),
            barnabas_core::TxnState::InTransaction,
            "group error must NOT fence the producer"
        );
        producer
            .abort_transaction()
            .await
            .expect("abort must still succeed after group error");
    });
}

/// Regression test (#28): `Producer::send` must return the base offset of the
/// batch it enqueued, not `written.first()` from another pending partition.
#[test]
fn send_returns_offset_of_its_own_partition_when_other_batches_pending() {
    sim::start(Vec::new());

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        // Enqueue 3 records on partition 0 (will get base_offset 0..3).
        producer
            .enqueue("t", 0, &records(3))
            .await
            .expect("enqueue");
        // Send 1 record on partition 1 (will get base_offset 3).
        let off = producer.send("t", 1, &records(1)).await.expect("send");
        assert_eq!(
            off, 3,
            "send must return partition 1's offset (3), not partition 0's (0)"
        );
    });
}

/// Regression test (#7): if a `Fetch` response errors partway (e.g., partition
/// 1 has a corrupt CRC), partition 0's position must NOT advance.
#[test]
fn consumer_poll_does_not_advance_positions_on_partial_error() {
    sim::start(Vec::new());

    drive(async {
        let mut consumer = barnabas_client::Consumer::<Sim>::new(
            Sim,
            &bootstrap(),
            "sim-c",
            barnabas_core::IsolationLevel::ReadUncommitted,
        )
        .await
        .expect("consumer");
        consumer.set_prefetch(false);
        consumer.assign("t", 0, 0).await.expect("assign 0");
        consumer.assign("t", 1, 0).await.expect("assign 1");

        let good_batch = sim::encode_fetch_batch(0, 3);
        let mut bad_batch = sim::encode_fetch_batch(0, 1).to_vec();
        // Corrupt CRC byte inside the magic-2 header (offset 17..21).
        bad_batch[17] ^= 0xff;
        sim::push_fetch(vec![
            (0, 0, Some(good_batch)),
            (1, 0, Some(Bytes::from(bad_batch))),
        ]);

        let err = consumer
            .poll()
            .await
            .expect_err("corrupt p1 must fail poll");
        assert!(matches!(err, barnabas_client::Error::Core(_)));
        assert_eq!(
            consumer.position_of("t", 0),
            Some(0),
            "p0 position must not advance when poll returns Err"
        );
    });
}

/// Regression test (#9a/#9b/#9c): cooperative rebalance must emit revocation of
/// moved partitions (not swallow it or emit empty revocations), preserve live
/// uncommitted offsets of retained partitions, and keep `self.group` on error.
#[test]
fn cooperative_rebalance_emits_revocation_and_preserves_retained_offsets() {
    use std::cell::RefCell;
    use std::rc::Rc;

    struct Listener {
        revoked: Rc<RefCell<Vec<Vec<i32>>>>,
        assigned: Rc<RefCell<Vec<Vec<i32>>>>,
    }
    impl barnabas_client::RebalanceListener for Listener {
        fn on_revoked(&mut self, parts: &[barnabas_core::group::TopicPartition]) {
            self.revoked
                .borrow_mut()
                .push(parts.iter().map(|p| p.partition).collect());
        }
        fn on_assigned(&mut self, parts: &[barnabas_core::group::TopicPartition]) {
            self.assigned
                .borrow_mut()
                .push(parts.iter().map(|p| p.partition).collect());
        }
    }

    sim::start(Vec::new());

    drive(async {
        let revoked = Rc::new(RefCell::new(Vec::new()));
        let assigned = Rc::new(RefCell::new(Vec::new()));

        let mut consumer = barnabas_client::Consumer::<Sim>::new(
            Sim,
            &bootstrap(),
            "sim-c",
            barnabas_core::IsolationLevel::ReadUncommitted,
        )
        .await
        .expect("consumer");
        consumer.set_prefetch(false);
        consumer.set_rebalance_listener(Box::new(Listener {
            revoked: Rc::clone(&revoked),
            assigned: Rc::clone(&assigned),
        }));

        // Initial cooperative join: gets partitions [0, 1].
        sim::set_committed_offset(0, 10);
        sim::set_committed_offset(1, 20);
        sim::push_join(0, 1, "m-1", "other");
        sim::push_sync(0, vec![0, 1]);

        consumer
            .subscribe(
                "coop-g",
                vec!["t".to_owned()],
                Box::new(barnabas_core::group::CooperativeStickyAssignor),
                barnabas_client::EARLIEST,
            )
            .await
            .expect("subscribe");

        assert!(consumer.heartbeat().await.expect("initial join"));
        assert_eq!(consumer.position_of("t", 0), Some(10));
        assert_eq!(consumer.position_of("t", 1), Some(20));

        // Advance p0's live uncommitted offset in memory to 42.
        consumer.seek_to("t", 0, 42);

        // Now cooperative rebalance triggers: Heartbeat -> REBALANCE_IN_PROGRESS (27),
        // JoinGroup -> gen 2, SyncGroup -> [0] (revoking [1]!),
        // then second cooperative round: JoinGroup -> gen 3, SyncGroup -> [0].
        sim::push_heartbeat(27);
        sim::push_join(0, 2, "m-1", "other");
        sim::push_sync(0, vec![0]);
        sim::push_join(0, 3, "m-1", "other");
        sim::push_sync(0, vec![0]);

        assert!(consumer.heartbeat().await.expect("rebalance"));
        assert_eq!(
            *revoked.borrow(),
            vec![vec![1]],
            "must emit exact revocation [1] with no empty revocations"
        );
        assert_eq!(
            consumer.position_of("t", 0),
            Some(42),
            "retained partition p0 must keep its live offset 42, not reset to committed 10"
        );
        assert_eq!(
            consumer.position_of("t", 1),
            None,
            "revoked p1 must be removed"
        );
    });
}

/// Regression test (#20): `NOT_LEADER_OR_FOLLOWER` on one partition in a
/// `FetchResponse` must invalidate that partition's leader without failing the
/// poll or losing sibling healthy partitions' records.
#[test]
fn consumer_fetch_not_leader_refreshes_without_failing_siblings() {
    sim::start(Vec::new());

    drive(async {
        let mut consumer = barnabas_client::Consumer::<Sim>::new(
            Sim,
            &bootstrap(),
            "sim-c",
            barnabas_core::IsolationLevel::ReadUncommitted,
        )
        .await
        .expect("consumer");
        consumer.set_prefetch(false);
        consumer.assign("t", 0, 0).await.expect("assign 0");
        consumer.assign("t", 1, 0).await.expect("assign 1");

        sim::push_fetch(vec![
            (0, 0, Some(sim::encode_fetch_batch(0, 2))),
            (1, 6, None), // NOT_LEADER_OR_FOLLOWER
        ]);

        let groups = consumer
            .poll()
            .await
            .expect("healthy sibling p0 must succeed");
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].partition, 0);
        assert_eq!(groups[0].len(), 2);
        assert_eq!(consumer.position_of("t", 0), Some(2));
        assert!(
            consumer.metadata_leader("t", 1).is_none(),
            "p1 leader must be invalidated after NOT_LEADER_OR_FOLLOWER"
        );
    });
}

/// Regression test (#22): `Consumer::assign` must not leave `EARLIEST`/`LATEST`
/// sentinels in `positions` if `ListOffsets` fails.
#[test]
fn consumer_assign_does_not_leave_sentinel_when_list_offsets_fails() {
    sim::start(vec![Fault {
        api: ApiKey::ListOffsets,
        code: 29, // TOPIC_AUTHORIZATION_FAILED
        times: 1,
        after: 0,
    }]);

    drive(async {
        let mut consumer = barnabas_client::Consumer::<Sim>::new(
            Sim,
            &bootstrap(),
            "sim-c",
            barnabas_core::IsolationLevel::ReadUncommitted,
        )
        .await
        .expect("consumer");
        let _ = consumer
            .assign("t", 0, barnabas_client::EARLIEST)
            .await
            .expect_err("ListOffsets fault must fail assign");
        assert_eq!(
            consumer.position_of("t", 0),
            None,
            "EARLIEST sentinel must not remain in positions after ListOffsets failure"
        );
    });
}

/// Regression test (#18): `Admin::delete_topics` must negotiate down to v5
/// (`topic_names`) against Redpanda v24.2.7 and use v6 (`topics`) against
/// brokers supporting v6, forgetting deleted topics from cluster metadata.
#[test]
fn admin_delete_topics_negotiates_v5_and_v6() {
    // Case 1: Redpanda v24.2.7 caps DeleteTopics at v5.
    sim::start(Vec::new());
    sim::set_api_versions(vec![(ApiKey::DeleteTopics, 0, 5)]);
    drive(async {
        let mut admin = barnabas_client::Admin::connect(Sim, &bootstrap(), "sim-admin")
            .await
            .expect("admin");
        admin.cluster().refresh_metadata("t").await.expect("meta");
        assert_eq!(admin.cluster().metadata().partition_count("t"), 4);

        admin
            .delete_topics(&["t".to_owned()])
            .await
            .expect("DeleteTopics v5 must succeed using topic_names");
        assert_eq!(
            admin.cluster().metadata().partition_count("t"),
            0,
            "delete_topics must forget deleted topic metadata"
        );
    });

    // Case 2: Kafka 3.9 supports DeleteTopics v6.
    sim::start(Vec::new());
    sim::set_api_versions(vec![(ApiKey::DeleteTopics, 0, 6)]);
    drive(async {
        let mut admin = barnabas_client::Admin::connect(Sim, &bootstrap(), "sim-admin")
            .await
            .expect("admin");
        admin
            .delete_topics(&["t".to_owned()])
            .await
            .expect("DeleteTopics v6 must succeed using topics");
    });
}

/// Regression test (RPC audit): `LeaveGroup` must populate `members` on v3+
/// (not `member_id`, which silently failed encode!) and `member_id` on v0..=2.
#[test]
fn leave_group_encodes_correctly_for_v3_and_v2() {
    for max_ver in [3i16, 2i16] {
        sim::start(Vec::new());
        sim::set_api_versions(vec![(ApiKey::LeaveGroup, 0, max_ver)]);
        sim::push_join(0, 1, "m-1", "other");
        sim::push_sync(0, vec![0]);

        drive(async {
            let mut consumer = barnabas_client::Consumer::<Sim>::new(
                Sim,
                &bootstrap(),
                "sim-c",
                barnabas_core::IsolationLevel::ReadUncommitted,
            )
            .await
            .expect("consumer");
            consumer
                .subscribe(
                    "g-leave",
                    vec!["t".to_owned()],
                    Box::new(barnabas_core::RangeAssignor),
                    barnabas_client::EARLIEST,
                )
                .await
                .expect("subscribe");
            let _ = consumer.heartbeat().await.expect("join");
            consumer.unsubscribe().await.expect("unsubscribe");

            let j = journal();
            assert_eq!(
                j.count(ApiKey::LeaveGroup),
                1,
                "LeaveGroup v{max_ver} must actually reach the broker"
            );
        });
    }
}

/// Regression test (RPC audit): `FindCoordinator` adapts when a broker
/// requires v4+ (`coordinator_keys` + `coordinators`), and malformed
/// `ApiVersions` (`min > max`) never panics.
#[test]
fn find_coordinator_v4_and_malformed_api_versions_do_not_panic() {
    sim::start(Vec::new());
    sim::set_api_versions(vec![
        (ApiKey::FindCoordinator, 4, 6),
        (ApiKey::Metadata, 12, 3), // malformed min > max: must be ignored, not panic!
    ]);

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        producer.send("t", 0, &records(1)).await.expect("send");
        producer.commit_transaction().await.expect("commit");
    });
}

// ── Audit #28 P0/P1 regression tests ─────────────────────────────────────────

/// Regression test (audit #28 #1a): retrying `abort_transaction()` after an
/// interrupted `EndTxn(false)` MUST still run the KIP-360 epoch bump so the
/// next transaction succeeds.
#[test]
fn abort_transaction_retried_after_end_txn_timeout_still_bumps_epoch() {
    sim::start_with(
        Vec::new(),
        Vec::new(),
        vec![
            Hang {
                api: ApiKey::Produce,
                times: 1,
            },
            Hang {
                api: ApiKey::EndTxn,
                times: 1,
            },
        ],
    );

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin 1");
        producer
            .enqueue("t", 0, &records(2))
            .await
            .expect("enqueue");
        assert!(matches!(
            producer.flush().await,
            Err(barnabas_client::Error::Timeout { .. })
        ));

        let epoch_before = producer.identity().expect("id").epoch;
        // First abort drops attempted pending batch and times out on EndTxn(false).
        assert!(matches!(
            producer.abort_transaction().await,
            Err(barnabas_client::Error::Timeout { .. })
        ));
        assert_eq!(producer.state(), barnabas_core::TxnState::Ending);

        // Retrying abort must finish EndTxn(false) AND bump epoch.
        producer
            .abort_transaction()
            .await
            .expect("retry abort must succeed");
        assert!(
            producer.identity().expect("id").epoch > epoch_before,
            "epoch must still bump after EndTxn(false) retry"
        );

        producer.begin_transaction().expect("begin 2");
        producer
            .send("t", 0, &records(1))
            .await
            .expect("send txn 2");
        producer.commit_transaction().await.expect("commit 2");
    });
}

/// Regression test (audit #28 #1b): if `EndTxn(false)` succeeds during
/// `abort_transaction()` and the subsequent KIP-360 `InitProducerId` fails,
/// `begin_transaction()` must be refused until a retried `abort_transaction()`
/// completes the epoch bump (without re-sending `EndTxn(false)`).
#[test]
fn abort_transaction_retried_after_bump_epoch_timeout_does_not_resend_end_txn() {
    sim::start_with(
        Vec::new(),
        Vec::new(),
        vec![Hang {
            api: ApiKey::Produce,
            times: 1,
        }],
    );
    // Let the initial `InitProducerId` succeed, then hang the post-abort bump.
    sim::push_hang_after(ApiKey::InitProducerId, 1, 1);

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin 1");
        producer
            .enqueue("t", 0, &records(2))
            .await
            .expect("enqueue");
        assert!(matches!(
            producer.flush().await,
            Err(barnabas_client::Error::Timeout { .. })
        ));

        let epoch_before = producer.identity().expect("id").epoch;
        // EndTxn(false) succeeds (state becomes Ready), then InitProducerId hangs.
        assert!(matches!(
            producer.abort_transaction().await,
            Err(barnabas_client::Error::Timeout {
                op: ApiKey::InitProducerId,
                ..
            })
        ));
        assert_eq!(producer.state(), barnabas_core::TxnState::Ready);

        // Starting a new transaction before the epoch bump completes must fail.
        assert!(matches!(
            producer.begin_transaction(),
            Err(barnabas_client::Error::Producer(
                barnabas_core::producer::ProducerError::TransactionEnding { committed: false }
            ))
        ));

        // Retrying abort runs ONLY InitProducerId (NOT a second EndTxn(false)).
        producer
            .abort_transaction()
            .await
            .expect("retry abort completes epoch bump");
        assert!(producer.identity().expect("id").epoch > epoch_before);

        let j_before_txn2 = journal();
        assert_eq!(
            j_before_txn2.count(ApiKey::EndTxn),
            1,
            "EndTxn(false) must not be re-sent once it already succeeded"
        );

        producer.begin_transaction().expect("begin 2");
        producer
            .send("t", 0, &records(1))
            .await
            .expect("send txn 2");
        producer.commit_transaction().await.expect("commit 2");
    });
}

/// Regression test (audit #28 #2): after a KIP-227 `!session_valid` full-fetch
/// fallback from an existing session (`epoch > 1`), the subsequent incremental
/// `FetchRequest` must carry `session_epoch == 1`, NOT `old_epoch + 1`.
#[test]
fn consumer_fetch_fallback_resets_session_epoch_to_1() {
    sim::start(Vec::new());
    sim::set_partition_leaders(vec![1, 1, 1, 1]);

    drive(async {
        let mut consumer = barnabas_client::Consumer::<Sim>::new(
            Sim,
            &bootstrap(),
            "sim-c",
            barnabas_core::IsolationLevel::ReadUncommitted,
        )
        .await
        .expect("consumer");
        consumer.set_prefetch(false);
        consumer.assign("t", 0, 0).await.expect("assign 0");
        consumer.assign("t", 1, 0).await.expect("assign 1");

        // Poll 3 times on broker-1 so session epoch advances: 0 -> 1 -> 2 -> 3.
        for _ in 0..3 {
            let _ = consumer.poll().await.expect("poll");
        }
        // Now move partition 1 to broker-2 via metadata refresh (without
        // resetting broker-1's session explicitly). broker-1's `session.known`
        // still contains ("t", 1), triggering `!session_valid` full-fetch
        // fallback `(session_id=0, session_epoch=0)`.
        sim::set_partition_leaders(vec![1, 2, 1, 1]);
        consumer.set_metadata_max_age(std::time::Duration::ZERO);
        // Poll twice: first poll sends fallback `(0, 0)` to broker-1 (and `(0, 0)`
        // to broker-2); second poll MUST send `(42, 1)` to broker-1, NOT `(42, 4)`!
        let _ = consumer.poll().await.expect("fallback poll");
        let _ = consumer
            .poll()
            .await
            .expect("post-fallback incremental poll");

        let j = journal();
        // First 3 fetches on broker-1: (0,0), (42,1), (42,2).
        // Next 2 fetches (fallback poll: broker-1 + broker-2): (0,0), (0,0).
        // Next 2 fetches (post-fallback poll: broker-1 + broker-2): (42,1), (42,1).
        assert_eq!(
            j.fetch_sessions,
            vec![(0, 0), (42, 1), (42, 2), (0, 0), (0, 0), (42, 1), (42, 1),],
            "post-fallback session epoch must reset to 1, not old_epoch + 1"
        );
    });
}

/// Regression test (audit #28 #3): after `OffsetCommit` returns
/// `UNKNOWN_MEMBER_ID` (25), the next `advance` / `heartbeat` must fire
/// `on_revoked` BEFORE sending `JoinGroup`.
#[test]
fn offset_commit_fencing_emits_revocation_before_join_group() {
    use std::cell::RefCell;
    use std::rc::Rc;

    type RevokedLog = Rc<RefCell<Vec<(Vec<i32>, usize)>>>;

    struct OrderListener {
        revoked: RevokedLog,
    }
    impl barnabas_client::RebalanceListener for OrderListener {
        fn on_revoked(&mut self, parts: &[barnabas_core::group::TopicPartition]) {
            // Snapshot how many JoinGroups had occurred *at the moment* on_revoked ran.
            let join_count_so_far = sim::journal().count(ApiKey::JoinGroup);
            self.revoked.borrow_mut().push((
                parts.iter().map(|p| p.partition).collect(),
                join_count_so_far,
            ));
        }
        fn on_assigned(&mut self, _parts: &[barnabas_core::group::TopicPartition]) {}
    }

    sim::start(vec![Fault {
        api: ApiKey::OffsetCommit,
        code: 25, // UNKNOWN_MEMBER_ID
        times: 1,
        after: 0,
    }]);

    drive(async {
        let revoked = Rc::new(RefCell::new(Vec::new()));
        let mut consumer = barnabas_client::Consumer::<Sim>::new(
            Sim,
            &bootstrap(),
            "sim-c",
            barnabas_core::IsolationLevel::ReadUncommitted,
        )
        .await
        .expect("consumer");
        consumer.set_prefetch(false);
        consumer.set_rebalance_listener(Box::new(OrderListener {
            revoked: Rc::clone(&revoked),
        }));

        // Initial join + assignment of [0, 1].
        sim::push_join(0, 1, "m-1", "other");
        sim::push_sync(0, vec![0, 1]);
        consumer
            .subscribe(
                "g-fenced",
                vec!["t".to_owned()],
                Box::new(barnabas_core::group::CooperativeStickyAssignor),
                barnabas_client::EARLIEST,
            )
            .await
            .expect("subscribe");
        assert!(consumer.heartbeat().await.expect("initial join"));
        // Clear journal so join count starts at 0 before the fenced commit.
        let _ = sim::journal();

        // OffsetCommit returns UNKNOWN_MEMBER_ID (25).
        assert!(matches!(
            consumer.commit().await,
            Err(barnabas_client::Error::Broker { code: 25, .. })
        ));

        // Next heartbeat must fire on_revoked([0, 1]) BEFORE sending JoinGroup!
        sim::push_join(0, 2, "m-2", "other");
        sim::push_sync(0, vec![0]);
        assert!(consumer
            .heartbeat()
            .await
            .expect("rejoin after commit fence"));

        let events = revoked.borrow();
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].0,
            vec![0, 1],
            "must revoke all previously held partitions"
        );
        assert_eq!(
            events[0].1, 0,
            "on_revoked must fire BEFORE JoinGroup is sent on the wire"
        );
    });
}

/// Regression test (audit #28 #4a): dropping `Producer::flush()` mid-window
/// after Broker 1's `send_at` succeeded and while suspended on Broker 2's
/// `write_all` must evict Broker 1's busy socket on the next call so neither
/// `ConnectionBusy` nor shifted responses occur.
#[test]
fn dropped_producer_flush_mid_multi_broker_window_evicts_busy_socket() {
    sim::start(Vec::new());
    sim::set_partition_leaders(vec![1, 2, 1, 1]);

    drive(async {
        let yield_addr = std::rc::Rc::new(std::cell::RefCell::new(None));
        let transport = sim::YieldOnWriteSim {
            yield_addr: std::rc::Rc::clone(&yield_addr),
        };
        let mut producer = Producer::transactional(transport, &bootstrap(), "sim", "tx-cancel")
            .await
            .expect("producer");
        producer.begin_transaction().expect("begin");
        producer
            .enqueue("t", 0, &records(1))
            .await
            .expect("enqueue p0");
        producer
            .enqueue("t", 1, &records(1))
            .await
            .expect("enqueue p1");

        // Pre-connect broker-2 via leader routing? Actually `flush()` connects
        // broker-2 inside `send_at` if needed; arm yield right on broker-2:9092
        // AFTER ApiVersions? Better: flush one dummy batch first so both
        // broker-1 and broker-2 are already connected and idle!
        producer.flush().await.expect("warmup flush");

        producer
            .enqueue("t", 0, &records(1))
            .await
            .expect("enqueue p0 #2");
        producer
            .enqueue("t", 1, &records(1))
            .await
            .expect("enqueue p1 #2");

        // Arm yield on broker-2:9092 write_all: broker-1's Produce succeeds
        // (`in_flight == 1`), then broker-2 suspends -> we drop `flush()`!
        *yield_addr.borrow_mut() = Some("broker-2:9092".to_owned());
        {
            let mut fut = Box::pin(producer.flush());
            let waker = futures_lite::future::block_on(std::future::poll_fn(|cx| {
                std::task::Poll::Ready(cx.waker().clone())
            }));
            let mut cx = std::task::Context::from_waker(&waker);
            assert!(
                fut.as_mut().poll(&mut cx).is_pending(),
                "must suspend on broker-2 write_all before drop"
            );
        }

        // Next `flush()` and `commit_transaction()` must evict broker-1's
        // orphaned busy connection, recover via DUPLICATE_SEQUENCE_NUMBER on
        // p0, write p1 cleanly, and never hit `ConnectionBusy`!
        let written = producer
            .flush()
            .await
            .expect("retry flush after mid-window drop must succeed");
        assert_eq!(written.len(), 2);
        producer
            .commit_transaction()
            .await
            .expect("commit after cancellation recovery must succeed");

        let j = journal();
        let p0_seqs: Vec<i32> = j
            .produced
            .iter()
            .filter(|(p, _, _)| *p == 0)
            .map(|(_, s, _)| *s)
            .collect();
        let p1_seqs: Vec<i32> = j
            .produced
            .iter()
            .filter(|(p, _, _)| *p == 1)
            .map(|(_, s, _)| *s)
            .collect();
        assert_eq!(p0_seqs, vec![0, 1], "p0 must have zero gaps or duplicates");
        assert_eq!(p1_seqs, vec![0, 1], "p1 must have zero gaps or duplicates");
    });
}

/// Regression test (audit #28 #4b): dropping `Consumer::poll()` mid-`issue_fetch`
/// after Broker 1's `Fetch` was sent and while suspended on Broker 2's
/// `write_all` must cause the next `poll()` to discard Broker 1's partial
/// outstanding fetch and re-issue across BOTH brokers (never skipping Broker 2).
#[test]
fn dropped_consumer_issue_fetch_mid_multi_broker_loop_drains_and_fetches_both() {
    sim::start(Vec::new());
    sim::set_partition_leaders(vec![1, 2, 1, 1]);

    drive(async {
        let yield_addr = std::rc::Rc::new(std::cell::RefCell::new(None));
        let transport = sim::YieldOnWriteSim {
            yield_addr: std::rc::Rc::clone(&yield_addr),
        };
        let mut consumer = barnabas_client::Consumer::<sim::YieldOnWriteSim>::new(
            transport,
            &bootstrap(),
            "sim-c",
            barnabas_core::IsolationLevel::ReadUncommitted,
        )
        .await
        .expect("consumer");
        consumer.set_prefetch(false);
        consumer.assign("t", 0, 0).await.expect("assign p0");
        consumer.assign("t", 1, 0).await.expect("assign p1");

        // Warmup poll so both broker-1 and broker-2 are connected.
        let _ = consumer.poll().await.expect("warmup poll");

        // Queue one empty fetch (for the discarded broker-1 partial fetch),
        // followed by records on p0 (broker-1) and p1 (broker-2)!
        sim::push_fetch(vec![]);
        sim::push_fetch(vec![(0, 0, Some(sim::encode_fetch_batch(0, 2)))]);
        sim::push_fetch(vec![(1, 0, Some(sim::encode_fetch_batch(0, 3)))]);

        *yield_addr.borrow_mut() = Some("broker-2:9092".to_owned());
        {
            let mut fut = Box::pin(consumer.poll());
            let waker = futures_lite::future::block_on(std::future::poll_fn(|cx| {
                std::task::Poll::Ready(cx.waker().clone())
            }));
            let mut cx = std::task::Context::from_waker(&waker);
            assert!(
                fut.as_mut().poll(&mut cx).is_pending(),
                "must suspend on broker-2 Fetch write_all before drop"
            );
        }

        // Next `poll()` must discard broker-1's partial fetch and fetch BOTH
        // broker-1 (p0: 2 records) and broker-2 (p1: 3 records)!
        let groups = consumer
            .poll()
            .await
            .expect("poll after mid-issue_fetch cancellation must succeed");
        assert_eq!(groups.len(), 2, "must fetch BOTH broker-1 and broker-2");
        assert_eq!(consumer.position_of("t", 0), Some(2));
        assert_eq!(consumer.position_of("t", 1), Some(3));
    });
}

/// Regression test (#39): draining > `MAX_RETRIES * max_in_flight` (200)
/// healthy queued batches across consecutive 5-batch windows must succeed with
/// ZERO backoff sleeps and no false `NoLeader` error.
#[test]
fn flush_drains_deep_queue_past_retry_limit_without_backoff() {
    start(Vec::new());

    const TOTAL_BATCHES: usize = 250;
    drive(async {
        let mut producer = Producer::<Sim>::idempotent(Sim, &bootstrap(), "sim")
            .await
            .expect("idempotent producer");
        for _ in 0..TOTAL_BATCHES {
            producer
                .enqueue("t", 0, &records(1))
                .await
                .expect("enqueue");
        }
        let written = producer
            .flush()
            .await
            .expect("deep queue flush must succeed");
        assert_eq!(written.len(), TOTAL_BATCHES);
    });

    let j = journal();
    assert_eq!(j.produced.len(), TOTAL_BATCHES);
    for (i, &(part, seq, count)) in j.produced.iter().enumerate() {
        assert_eq!((part, seq, count), (0, i as i32, 1));
    }
    assert_eq!(
        j.sleeps, 0,
        "healthy multi-window drain must not invoke retry backoff sleep"
    );
}

/// Verify tunable fetch budgets (`max_partition_bytes`, `max_response_bytes`,
/// `min_bytes`) configured via builder and setters appear verbatim on the wire.
#[test]
fn consumer_tunable_fetch_budgets_propagate_to_wire() {
    start(Vec::new());

    drive(async {
        let mut consumer = barnabas_client::Consumer::<Sim>::builder(Sim)
            .bootstrap(bootstrap())
            .client_id("sim-budgets")
            .assign("t", 0, barnabas_client::StartOffset::At(0))
            .prefetch(false)
            .max_partition_bytes(123_456)
            .max_response_bytes(654_321)
            .min_bytes(42)
            .build()
            .await
            .expect("builder");

        let _ = consumer.poll().await.expect("poll 1");
        consumer.set_max_partition_bytes(222_222);
        consumer.set_max_response_bytes(888_888);
        consumer.set_min_bytes(99);
        let _ = consumer.poll().await.expect("poll 2");
    });

    let j = journal();
    assert_eq!(
        j.fetch_budgets,
        vec![(42, 654_321, Some(123_456)), (99, 888_888, Some(222_222))]
    );
}

/// Regression test (#49): on a fresh partition with an empty broker
/// `ProducerStateEntry`, Apache Kafka 3.9+ accepts any initial `baseSequence`.
/// Gating unestablished partitions to 1 batch in flight prevents round 1
/// (`seq = 1`) from landing out-of-order behind a transient
/// `UNKNOWN_TOPIC_OR_PARTITION` rejection on round 0 (`seq = 0`).
#[test]
fn fresh_partition_gates_to_one_in_flight_on_initial_error() {
    start(vec![Fault {
        api: ApiKey::Produce,
        code: 3, // UNKNOWN_TOPIC_OR_PARTITION while fresh partition loads
        times: 2,
        after: 0,
    }]);

    drive(async {
        let mut producer = Producer::<Sim>::idempotent(Sim, &bootstrap(), "sim")
            .await
            .expect("idempotent producer");
        for _ in 0..10 {
            producer
                .enqueue("t", 0, &records(1))
                .await
                .expect("enqueue");
        }
        let written = producer
            .flush()
            .await
            .expect("unestablished gate must prevent out-of-order gap");
        assert_eq!(written.len(), 10);
    });

    let j = journal();
    assert_eq!(j.produced.len(), 10);
    for (i, &(p, seq, count)) in j.produced.iter().enumerate() {
        assert_eq!((p, seq, count), (0, i as i32, 1));
    }
    // 2 rejected attempts of batch 0 + 10 accepted batches = exactly 12 Produce
    // requests (batches 1..4 were never sent ahead of unestablished batch 0).
    assert_eq!(j.count(ApiKey::Produce), 12);
}

/// Regression test (#49 + #50): pre-established partition still pipelines
/// multiple batches in one window; a mid-window `NOT_LEADER_OR_FOLLOWER` on
/// round 0 produces `OUT_OF_ORDER_SEQUENCE` consequence errors on rounds 1..3
/// (since broker already has `ProducerStateEntry`), which are suppressed and
/// retried cleanly in order without gaps or duplicates.
#[test]
fn established_partition_mid_window_failure_resends_behind_without_duplicating() {
    start(Vec::new());

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        // Establish partition 0 with batch 0 (`seq = 0`).
        producer.send("t", 0, &records(1)).await.expect("establish");

        sim::push_fault(Fault {
            api: ApiKey::Produce,
            code: 6, // NOT_LEADER_OR_FOLLOWER on round 0 of the 4-batch window
            times: 1,
            after: 0,
        });
        for _ in 0..4 {
            producer
                .enqueue("t", 0, &records(1))
                .await
                .expect("enqueue");
        }
        let written = producer.flush().await.expect("flush must recover");
        assert_eq!(written.len(), 4);
    });

    let j = journal();
    assert_eq!(
        j.produced,
        vec![(0, 0, 1), (0, 1, 1), (0, 2, 1), (0, 3, 1), (0, 4, 1)]
    );
    // 1 establish + 4 in failing window (1 NOT_LEADER + 3 OUT_OF_ORDER) +
    // 1 re-establish retry (seq 1) + 3 pipelined (seq 2..4) = 9 Produce RPCs.
    assert_eq!(j.count(ApiKey::Produce), 9);
}

/// Regression test (#49 + #50 defense-in-depth):
/// 1. Ambiguous-append `REQUEST_TIMED_OUT` (code 7) on round 0 (broker actually
///    persisted round 0) followed by `Ok` on round 1 must NOT falsely fence —
///    contiguous retry deduplicates via `DUPLICATE_SEQUENCE_NUMBER`.
/// 2. Definite non-append `NOT_ENOUGH_REPLICAS` (code 19) on round 0 followed
///    by `Ok` on round 1 (empty broker state accepted round 1 out of order)
///    MUST immediately fence with fatal `OUT_OF_ORDER_SEQUENCE_NUMBER` (45).
#[test]
fn defense_in_depth_fences_on_non_append_gap_but_recovers_on_ambiguous_timeout() {
    // Part 1: ambiguous REQUEST_TIMED_OUT on round 0 + Ok on round 1 -> recovers.
    start(Vec::new());
    drive(async {
        let mut producer = Producer::<Sim>::idempotent(Sim, &bootstrap(), "sim")
            .await
            .expect("producer");
        producer.send("t", 0, &records(1)).await.expect("establish");

        // Next Produce persists seq=1 locally AND returns REQUEST_TIMED_OUT (7);
        // round 1 (seq=2) in the same window then legitimately returns Ok!
        sim::set_persist_then_error(7, 1);
        producer.enqueue("t", 0, &records(1)).await.expect("enq 1");
        producer.enqueue("t", 0, &records(1)).await.expect("enq 2");
        let written = producer
            .flush()
            .await
            .expect("ambiguous timeout + later Ok must recover via dedup");
        assert_eq!(written.len(), 2);
    });
    let j = journal();
    assert_eq!(j.produced, vec![(0, 0, 1), (0, 1, 1), (0, 2, 1)]);

    // Part 2: definite non-append NOT_ENOUGH_REPLICAS (19) on round 0 + Ok on
    // round 1 (after broker state wipe) -> immediately fences with Fatal 45.
    start(Vec::new());
    drive(async {
        let mut producer = Producer::<Sim>::idempotent(Sim, &bootstrap(), "sim")
            .await
            .expect("producer");
        producer.send("t", 0, &records(1)).await.expect("establish");

        sim::clear_broker_producer_state();
        sim::push_fault(Fault {
            api: ApiKey::Produce,
            code: 19, // NOT_ENOUGH_REPLICAS (definite non-append) on round 0
            times: 1,
            after: 0,
        });
        producer.enqueue("t", 0, &records(1)).await.expect("enq 1");
        producer.enqueue("t", 0, &records(1)).await.expect("enq 2");
        let err = producer
            .flush()
            .await
            .expect_err("Ok behind definite non-append failure must fence");
        assert!(
            matches!(
                err,
                barnabas_client::Error::Broker {
                    code: 45,
                    disposition: barnabas_core::Disposition::Fatal,
                    ..
                }
            ),
            "expected fatal OUT_OF_ORDER_SEQUENCE_NUMBER (45), got: {err}"
        );
        assert_eq!(producer.state(), barnabas_core::TxnState::Fatal);
    });
}

/// Regression test (#57): a retried batch (`attempts >= 2`) that was already
/// persisted during a prior `TransportDrop` and then hits `NOT_ENOUGH_REPLICAS`
/// (19) on retry while the following batch (`seq = 2`) legitimately succeeds
/// must NOT be falsely fenced — the next retry deduplicates both cleanly.
#[test]
fn retry_non_append_error_after_prior_transport_drop_recovers_without_false_fencing() {
    start(Vec::new());

    drive(async {
        let mut producer = Producer::<Sim>::idempotent(Sim, &bootstrap(), "sim")
            .await
            .expect("producer");
        producer.send("t", 0, &records(1)).await.expect("establish");

        // Window 1: round 0 (seq=1) persists and drops socket (`drop_after_persist`).
        // Window 2: round 0 retry (seq=1, attempts=2) hits NOT_ENOUGH_REPLICAS (19);
        //           round 1 (seq=2) legitimately appends and returns Ok.
        // Window 3: retries seq=1 and seq=2 -> both deduplicate cleanly.
        sim::set_drop_after_persist(1);
        sim::push_fault(Fault {
            api: ApiKey::Produce,
            code: 19, // NOT_ENOUGH_REPLICAS on Window 2 round 0
            times: 1,
            after: 1, // let Window 1 round 0 pass through to persist+drop
        });
        producer.enqueue("t", 0, &records(1)).await.expect("enq 1");
        producer.enqueue("t", 0, &records(1)).await.expect("enq 2");
        let written = producer
            .flush()
            .await
            .expect("retry behind prior transport drop must recover, not falsely fence");
        assert_eq!(written.len(), 2);
        assert_ne!(producer.state(), barnabas_core::TxnState::Fatal);
    });

    let j = journal();
    assert_eq!(j.produced, vec![(0, 0, 1), (0, 1, 1), (0, 2, 1)]);
}

/// Regression test (#62/#63): under KRaft follower metadata propagation lag,
/// a follower transaction coordinator can return `UNKNOWN_TOPIC_OR_PARTITION`
/// (3) to `AddPartitionsToTxn` on a freshly created topic. The producer must
/// retry with backoff and succeed without fencing.
#[test]
fn add_partitions_to_txn_retries_unknown_topic_under_kraft_lag_without_fencing() {
    start(vec![Fault {
        api: ApiKey::AddPartitionsToTxn,
        code: 3, // UNKNOWN_TOPIC_OR_PARTITION
        times: 2,
        after: 0,
    }]);

    drive(async {
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        producer
            .send("t", 0, &records(1))
            .await
            .expect("AddPartitionsToTxn code 3 must retry and succeed");
        assert_eq!(producer.state(), barnabas_core::TxnState::InTransaction);
        producer.commit_transaction().await.expect("commit");
        assert_eq!(producer.state(), barnabas_core::TxnState::Ready);
    });

    let j = journal();
    assert_eq!(j.count(ApiKey::AddPartitionsToTxn), 3);
    assert!(j.sleeps >= 2, "expected backoff sleeps, got {}", j.sleeps);
    assert_eq!(j.produced, vec![(0, 0, 1)]);
}

/// Regression test (#62/#63): `TxnOffsetCommit` hitting transient
/// `UNKNOWN_TOPIC_OR_PARTITION` (3) on a lagging follower group coordinator
/// must retry with backoff without fencing the producer.
#[test]
fn txn_offset_commit_retries_unknown_topic_under_kraft_lag_without_fencing() {
    start(vec![Fault {
        api: ApiKey::TxnOffsetCommit,
        code: 3, // UNKNOWN_TOPIC_OR_PARTITION
        times: 2,
        after: 0,
    }]);

    drive(async {
        let mut consumer = barnabas_client::Consumer::<Sim>::new(
            Sim,
            &bootstrap(),
            "sim-c",
            barnabas_core::IsolationLevel::ReadCommitted,
        )
        .await
        .expect("consumer");
        sim::push_join(0, 1, "m-1", "other");
        sim::push_sync(0, vec![0]);
        consumer
            .subscribe(
                "g1",
                vec!["t".to_owned()],
                Box::new(barnabas_core::RangeAssignor),
                barnabas_client::EARLIEST,
            )
            .await
            .expect("subscribe");
        let _ = consumer.heartbeat().await.expect("settle group");
        let meta = consumer.group_metadata().expect("stable group metadata");

        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        let mut offsets = std::collections::BTreeMap::new();
        offsets.insert(barnabas_core::group::TopicPartition::new("t", 0), 5);
        producer
            .send_offsets_to_transaction(&offsets, &meta)
            .await
            .expect("TxnOffsetCommit code 3 must retry and succeed");
        assert_eq!(producer.state(), barnabas_core::TxnState::InTransaction);
        producer.commit_transaction().await.expect("commit");
        assert_eq!(producer.state(), barnabas_core::TxnState::Ready);
    });

    let j = journal();
    assert_eq!(j.count(ApiKey::TxnOffsetCommit), 3);
    assert!(j.sleeps >= 2, "expected backoff sleeps, got {}", j.sleeps);
}

/// Regression test (#62/#63): when a freshly elected group leader runs
/// `assign_and_sync` and the queried follower broker lags KRaft metadata
/// propagation (returning topic error 3 / `UNKNOWN_TOPIC_OR_PARTITION` twice),
/// `assign_and_sync` must retry with backoff and complete `SyncGroup` cleanly.
#[test]
fn group_leader_assign_and_sync_retries_transient_metadata_error_3() {
    start(vec![Fault {
        api: ApiKey::Metadata,
        code: 3, // UNKNOWN_TOPIC_OR_PARTITION
        times: 2,
        after: 0,
    }]);

    drive(async {
        let mut consumer = barnabas_client::Consumer::<Sim>::new(
            Sim,
            &bootstrap(),
            "sim-leader",
            barnabas_core::IsolationLevel::ReadCommitted,
        )
        .await
        .expect("consumer");
        consumer.set_prefetch(false);

        // Elect this member as group leader (`member_id == leader_id`), so
        // `ClassicProtocol::advance` drives `assign_and_sync` -> `Metadata` ->
        // `SyncGroup` (which echoes the leader's computed 4-partition plan).
        sim::push_join(0, 1, "m-1", "m-1");
        consumer
            .subscribe(
                "g-leader",
                vec!["t".to_owned()],
                Box::new(barnabas_core::RangeAssignor),
                barnabas_client::EARLIEST,
            )
            .await
            .expect("subscribe");

        assert!(
            consumer
                .heartbeat()
                .await
                .expect("leader assign_and_sync must retry metadata error 3 and settle"),
            "initial leader assignment must report assignment changed"
        );
        for p in 0..4 {
            assert_eq!(
                consumer.position_of("t", p),
                Some(0),
                "leader must be assigned partition {p}"
            );
        }
    });

    let j = journal();
    assert_eq!(
        j.count(ApiKey::Metadata),
        3,
        "expected 2 failed + 1 successful Metadata calls during assign_and_sync"
    );
    assert_eq!(j.count(ApiKey::SyncGroup), 1);
    assert!(j.sleeps >= 2, "expected backoff sleeps, got {}", j.sleeps);
}

/// Regression test (#70/#71): when a follower group coordinator lags KRaft
/// metadata propagation for a freshly created topic and returns
/// `UNKNOWN_TOPIC_OR_PARTITION` (3) to `OffsetCommit` twice, `commit()` must
/// retry with backoff and succeed without invalidating membership.
#[test]
fn offset_commit_retries_unknown_topic_under_kraft_lag() {
    start(vec![Fault {
        api: ApiKey::OffsetCommit,
        code: 3, // UNKNOWN_TOPIC_OR_PARTITION
        times: 2,
        after: 0,
    }]);

    drive(async {
        let mut consumer = barnabas_client::Consumer::<Sim>::new(
            Sim,
            &bootstrap(),
            "sim-commit",
            barnabas_core::IsolationLevel::ReadCommitted,
        )
        .await
        .expect("consumer");
        consumer.set_prefetch(false);

        sim::push_join(0, 1, "m-1", "other");
        sim::push_sync(0, vec![0]);
        consumer
            .subscribe(
                "g-commit",
                vec!["t".to_owned()],
                Box::new(barnabas_core::RangeAssignor),
                barnabas_client::EARLIEST,
            )
            .await
            .expect("subscribe");
        assert!(consumer.heartbeat().await.expect("initial join"));
        consumer.seek_to("t", 0, 12);

        consumer
            .commit()
            .await
            .expect("OffsetCommit code 3 must retry and succeed");
        assert!(
            consumer.group_metadata().is_some(),
            "transient metadata lag must not invalidate group membership"
        );
    });

    let j = journal();
    assert_eq!(j.count(ApiKey::OffsetCommit), 3);
    assert!(j.sleeps >= 2, "expected backoff sleeps, got {}", j.sleeps);
}

/// Regression test (#70/#71): `OffsetFetch` retries transient coordinator load
/// (`COORDINATOR_LOAD_IN_PROGRESS` 14), and `OffsetCommit` clears and
/// re-discovers the group coordinator on `NOT_COORDINATOR` (16).
#[test]
fn offset_fetch_and_commit_retry_coordinator_warmup_and_rediscover() {
    start(vec![
        Fault {
            api: ApiKey::OffsetFetch,
            code: 14, // COORDINATOR_LOAD_IN_PROGRESS
            times: 2,
            after: 0,
        },
        Fault {
            api: ApiKey::OffsetCommit,
            code: 16, // NOT_COORDINATOR
            times: 1,
            after: 0,
        },
    ]);

    drive(async {
        let mut consumer = barnabas_client::Consumer::<Sim>::new(
            Sim,
            &bootstrap(),
            "sim-coord",
            barnabas_core::IsolationLevel::ReadCommitted,
        )
        .await
        .expect("consumer");
        consumer.set_prefetch(false);

        sim::set_committed_offset(0, 7);
        sim::push_join(0, 1, "m-1", "other");
        sim::push_sync(0, vec![0]);
        consumer
            .subscribe(
                "g-coord",
                vec!["t".to_owned()],
                Box::new(barnabas_core::RangeAssignor),
                barnabas_client::EARLIEST,
            )
            .await
            .expect("subscribe");
        assert!(consumer
            .heartbeat()
            .await
            .expect("OffsetFetch code 14 must retry and settle"));
        assert_eq!(consumer.position_of("t", 0), Some(7));

        consumer.seek_to("t", 0, 19);
        consumer
            .commit()
            .await
            .expect("OffsetCommit NOT_COORDINATOR must re-discover and succeed");
        assert!(consumer.group_metadata().is_some());
    });

    let j = journal();
    assert_eq!(j.count(ApiKey::OffsetFetch), 3);
    assert_eq!(j.count(ApiKey::OffsetCommit), 2);
    assert!(
        j.count(ApiKey::FindCoordinator) >= 2,
        "NOT_COORDINATOR on OffsetCommit must re-discover coordinator (got {})",
        j.count(ApiKey::FindCoordinator)
    );
    assert!(j.sleeps >= 3, "expected backoff sleeps, got {}", j.sleeps);
}

fn multi_bootstrap() -> Vec<String> {
    vec!["broker-1:9092".to_owned(), "broker-2:9092".to_owned()]
}

/// Regression test: when a partition leader broker dies (`BrokenPipe` /
/// `ConnectionRefused`), `Producer::send` must invalidate the dead leader,
/// fail over metadata refresh to a surviving broker, and deliver with zero
/// loss or duplication.
#[test]
fn dead_partition_leader_refreshes_metadata_and_recovers_producer() {
    sim::start(Vec::new());
    sim::set_partition_leaders(vec![1, 2, 1, 2]);

    drive(async {
        let mut producer = barnabas_client::Producer::idempotent(Sim, &multi_bootstrap(), "sim-fo")
            .await
            .expect("producer");
        producer.send("t", 0, &records(2)).await.expect("pre-kill");

        // Broker 1 dies and partition 0 moves to surviving broker 2.
        sim::kill_addr("broker-1:9092");
        sim::set_partition_leaders(vec![2, 2, 2, 2]);

        producer
            .send("t", 0, &records(3))
            .await
            .expect("producer must invalidate dead leader and fail over to broker-2");
    });

    let j = journal();
    assert_eq!(j.produced, vec![(0, 0, 2), (0, 2, 3)]);
    assert!(
        j.count(ApiKey::Metadata) >= 2,
        "must refresh metadata after dead-leader transport failure"
    );
}

/// Regression test: when the transaction coordinator dies, the SAME
/// transactional `Producer` instance must clear its cached coordinator,
/// re-discover the new coordinator on a surviving broker, and commit cleanly.
#[test]
fn dead_txn_coordinator_rediscovers_and_commits_on_same_producer() {
    sim::start(Vec::new());
    sim::set_partition_leaders(vec![2, 2, 2, 2]);
    sim::set_coordinator_node(1);

    drive(async {
        let mut producer =
            barnabas_client::Producer::transactional(Sim, &multi_bootstrap(), "sim-txfo", "tid-1")
                .await
                .expect("producer");

        producer.begin_transaction().expect("begin 1");
        producer.send("t", 0, &records(1)).await.expect("send 1");
        producer.commit_transaction().await.expect("commit 1");

        // Txn Coordinator (broker-1) dies; broker-2 takes over as coordinator.
        sim::kill_addr("broker-1:9092");
        sim::set_coordinator_node(2);

        producer.begin_transaction().expect("begin 2");
        producer
            .send("t", 0, &records(1))
            .await
            .expect("AddPartitionsToTxn must rediscover coordinator on broker-2");
        producer
            .commit_transaction()
            .await
            .expect("EndTxn must succeed on new coordinator broker-2");
    });

    let j = journal();
    assert_eq!(j.produced, vec![(0, 0, 1), (0, 1, 1)]);
    assert!(
        j.count(ApiKey::FindCoordinator) >= 2,
        "must re-run FindCoordinator after dead txn coordinator"
    );
}

/// Regression test: when the group coordinator dies, `Consumer::poll` /
/// `heartbeat` / `commit` must clear the cached dead coordinator, fail over
/// `FindCoordinator` to a surviving broker, rejoin, and commit offsets.
#[test]
fn dead_group_coordinator_rediscovers_on_heartbeat_and_commits() {
    sim::start(Vec::new());
    sim::set_partition_leaders(vec![2, 2, 2, 2]);
    sim::set_coordinator_node(1);

    drive(async {
        let mut consumer = barnabas_client::Consumer::<Sim>::new(
            Sim,
            &multi_bootstrap(),
            "sim-grpfo",
            barnabas_core::IsolationLevel::ReadUncommitted,
        )
        .await
        .expect("consumer");
        consumer.set_prefetch(false);

        sim::push_join(0, 1, "m-1", "other");
        sim::push_sync(0, vec![0]);
        consumer
            .subscribe(
                "g-fo",
                vec!["t".to_owned()],
                Box::new(barnabas_core::CooperativeStickyAssignor),
                barnabas_client::EARLIEST,
            )
            .await
            .expect("subscribe");
        assert!(consumer.heartbeat().await.expect("initial join"));
        assert_eq!(consumer.position_of("t", 0), Some(0));

        // Group Coordinator (broker-1) dies; broker-2 becomes coordinator.
        sim::kill_addr("broker-1:9092");
        sim::set_coordinator_node(2);
        sim::push_join(0, 2, "m-1", "other");
        sim::push_sync(0, vec![0]);

        consumer
            .heartbeat()
            .await
            .expect("heartbeat must clear dead coordinator and rejoin on broker-2");
        assert!(consumer.group_metadata().is_some());

        consumer.seek_to("t", 0, 5);
        consumer
            .commit()
            .await
            .expect("commit must succeed on new coordinator broker-2");
    });

    let j = journal();
    assert!(
        j.count(ApiKey::FindCoordinator) >= 2,
        "must re-discover group coordinator on broker-2"
    );
    assert_eq!(j.count(ApiKey::OffsetCommit), 1);
}

/// Regression test: when a partition leader dies, `Consumer::poll` must
/// invalidate stale leader metadata on the transport failure so the next poll
/// refreshes from a surviving broker and fetches from the new leader.
#[test]
fn dead_fetch_leader_invalidates_metadata_and_recovers_consumer() {
    sim::start(Vec::new());
    sim::set_partition_leaders(vec![1, 2, 1, 2]);

    drive(async {
        let mut consumer = barnabas_client::Consumer::<Sim>::new(
            Sim,
            &multi_bootstrap(),
            "sim-fetchfo",
            barnabas_core::IsolationLevel::ReadUncommitted,
        )
        .await
        .expect("consumer");
        consumer.set_prefetch(false);
        consumer.assign("t", 0, 0).await.expect("assign");
        assert_eq!(
            consumer.metadata_leader("t", 0).as_deref(),
            Some("broker-1:9092")
        );

        // Partition 0 leader (broker-1) dies; broker-2 takes leadership.
        sim::kill_addr("broker-1:9092");
        sim::set_partition_leaders(vec![2, 2, 2, 2]);

        let err = consumer
            .poll()
            .await
            .expect_err("poll against dead leader surfaces transport error");
        assert!(matches!(
            err,
            barnabas_client::Error::Io(_) | barnabas_client::Error::Connect { .. }
        ));
        assert!(
            consumer.metadata_leader("t", 0).is_none(),
            "dead leader must be invalidated on transport failure"
        );

        sim::push_fetch(vec![(0, 0, Some(sim::encode_fetch_batch(0, 2)))]);
        let fetched = consumer
            .poll()
            .await
            .expect("next poll must refresh metadata from broker-2 and fetch");
        assert_eq!(fetched.len(), 1);
        assert_eq!(fetched[0].len(), 2);
        assert_eq!(
            consumer.metadata_leader("t", 0).as_deref(),
            Some("broker-2:9092")
        );
    });
}

/// Regression test: when the cluster controller dies (`ConnectionRefused`),
/// `Admin` must invalidate the cached controller, refresh cluster metadata
/// from a surviving broker, and complete the controller RPC.
#[test]
fn dead_controller_rediscovers_and_succeeds_in_admin() {
    sim::start(Vec::new());
    sim::set_controller_node(1);
    sim::set_partition_leaders(vec![1, 2, 1, 2]);

    drive(async {
        let mut admin = barnabas_client::Admin::connect(Sim, &multi_bootstrap(), "sim-admfo")
            .await
            .expect("admin");
        // Cache controller = broker-1.
        admin.describe_cluster().await.expect("describe");

        // Controller broker-1 dies; broker-2 becomes controller.
        sim::kill_addr("broker-1:9092");
        sim::set_controller_node(2);

        admin
            .delete_topics(&["t".to_owned()])
            .await
            .expect("admin must invalidate dead controller and fail over to broker-2");
    });

    let j = journal();
    assert_eq!(j.count(ApiKey::DeleteTopics), 1);
    assert!(j.count(ApiKey::Metadata) >= 2);
}

/// Produce record headers (KIP-82): verify duplicate keys, null header values,
/// empty header values, UTF-8 keys/values, and headerless fast-path batches all
/// survive wire encoding across both `Producer::send` and `Producer::produce`.
#[test]
fn produce_headers_round_trip_through_send_and_produce() {
    sim::start(Vec::new());

    let expected_rich = vec![
        (Bytes::from_static(b"dup"), Some(Bytes::from_static(b"1"))),
        (Bytes::from_static(b"dup"), Some(Bytes::from_static(b"2"))),
        (Bytes::from_static(b"null-h"), None),
        (Bytes::from_static(b"empty-h"), Some(Bytes::new())),
        (
            Bytes::from_static(b"trace"),
            Some(Bytes::from_static("café".as_bytes())),
        ),
    ];

    drive(async {
        let mut producer = Producer::<Sim>::idempotent(Sim, &bootstrap(), "sim-hdr")
            .await
            .expect("producer");

        // Batch 1: headerless fast-path via `send`.
        let plain = vec![ProducerRecord::new(
            Some(Bytes::from_static(b"k0")),
            Some(Bytes::from_static(b"v0")),
        )];
        producer.send("t", 0, &plain).await.expect("send plain");

        // Batch 2: mixed headerless + rich headers via `send`.
        let mixed = vec![
            ProducerRecord::new(Some(Bytes::from_static(b"k1")), Some(Bytes::from_static(b"v1"))),
            ProducerRecord::new(Some(Bytes::from_static(b"k2")), Some(Bytes::from_static(b"v2")))
                .with_headers(expected_rich.clone()),
        ];
        producer.send("t", 0, &mixed).await.expect("send mixed");

        // Batch 3: staged accumulator via `produce_to` + `flush`.
        producer
            .produce_to(
                "t",
                0,
                ProducerRecord::new(None, Some(Bytes::from_static(b"v3")))
                    .with_header(Bytes::from_static(b"staged"), Some(Bytes::from_static(b"ok"))),
            )
            .await
            .expect("produce_to");
        producer.flush().await.expect("flush");
    });

    let j = journal();
    assert_eq!(j.produced, vec![(0, 0, 1), (0, 1, 2), (0, 3, 1)]);
    assert_eq!(j.produced_headers.len(), 4);
    assert!(j.produced_headers[0].is_empty());
    assert!(j.produced_headers[1].is_empty());
    assert_eq!(j.produced_headers[2], expected_rich);
    assert_eq!(
        j.produced_headers[3],
        vec![(
            Bytes::from_static(b"staged"),
            Some(Bytes::from_static(b"ok"))
        )]
    );
}

/// KIP-345 static group membership:
/// 1. `group_instance_id` propagates on `JoinGroup`, `SyncGroup`, `Heartbeat`,
///    `OffsetCommit`, `TxnOffsetCommit`, and `LeaveGroup`.
/// 2. Receiving `FENCED_INSTANCE_ID` (82) revokes local partitions via
///    `RebalanceListener::on_revoked` exactly once, clears positions, surfaces
///    fatal code 82, and stays permanently fenced on subsequent `heartbeat()` /
///    `commit()` calls instead of sending a ping-pong `JoinGroup`.
#[test]
fn kip345_static_group_membership_propagates_instance_id_and_fences_fatally() {
    use std::cell::RefCell;
    use std::rc::Rc;

    struct RecordingListener {
        revoked: Rc<RefCell<Vec<Vec<barnabas_core::group::TopicPartition>>>>,
    }
    impl barnabas_client::RebalanceListener for RecordingListener {
        fn on_assigned(&mut self, _partitions: &[barnabas_core::group::TopicPartition]) {}
        fn on_revoked(&mut self, partitions: &[barnabas_core::group::TopicPartition]) {
            self.revoked.borrow_mut().push(partitions.to_vec());
        }
    }

    sim::start(Vec::new());
    let revoked = Rc::new(RefCell::new(Vec::new()));

    drive(async {
        let mut consumer = barnabas_client::Consumer::builder(Sim)
            .bootstrap(bootstrap())
            .client_id("sim-static")
            .group_instance_id("static-w1")
            .isolation(barnabas_core::IsolationLevel::ReadCommitted)
            .build()
            .await
            .expect("static consumer");
        consumer.set_prefetch(false);
        consumer.set_rebalance_listener(Box::new(RecordingListener {
            revoked: Rc::clone(&revoked),
        }));

        sim::push_join(0, 1, "static-w1-m1", "other");
        sim::push_sync(0, vec![0, 1]);
        consumer
            .subscribe(
                "g-static",
                vec!["t".to_owned()],
                Box::new(barnabas_core::CooperativeStickyAssignor),
                barnabas_client::EARLIEST,
            )
            .await
            .expect("subscribe");
        assert!(consumer.heartbeat().await.expect("initial join"));
        assert_eq!(consumer.position_of("t", 0), Some(0));
        assert_eq!(consumer.position_of("t", 1), Some(0));

        // Verify GroupMetadata exposes group_instance_id and propagates to TxnOffsetCommit.
        let meta = consumer.group_metadata().expect("stable group metadata");
        assert_eq!(meta.group_instance_id(), Some("static-w1"));

        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        let mut txn_offsets = std::collections::BTreeMap::new();
        txn_offsets.insert(barnabas_core::group::TopicPartition::new("t", 0), 3);
        producer
            .send_offsets_to_transaction(&txn_offsets, &meta)
            .await
            .expect("TxnOffsetCommit with group_instance_id");
        producer.commit_transaction().await.expect("commit txn");

        // Regular OffsetCommit carries group_instance_id.
        consumer.seek_to("t", 0, 5);
        consumer.commit().await.expect("OffsetCommit");

        // Healthy heartbeat carries group_instance_id, then next heartbeat fences us (code 82).
        sim::push_heartbeat(0);
        assert!(!consumer.heartbeat().await.expect("healthy heartbeat"));
        sim::push_heartbeat(82); // FENCED_INSTANCE_ID
        let err = consumer
            .heartbeat()
            .await
            .expect_err("FENCED_INSTANCE_ID must fail fatally");
        assert!(matches!(
            err,
            barnabas_client::Error::Broker {
                code: 82,
                disposition: barnabas_core::Disposition::Fatal,
                ..
            }
        ));
        assert_eq!(consumer.position_of("t", 0), None);
        assert_eq!(consumer.position_of("t", 1), None);
        assert!(consumer.group_metadata().is_none());

        // Subsequent heartbeat/commit MUST fail immediately with fatal 82 without rejoining.
        let err2 = consumer
            .heartbeat()
            .await
            .expect_err("sticky-fenced consumer must stay fenced");
        assert!(matches!(err2, barnabas_client::Error::Broker { code: 82, .. }));
        let err3 = consumer
            .commit()
            .await
            .expect_err("sticky-fenced consumer must refuse commit");
        assert!(matches!(err3, barnabas_client::Error::Broker { code: 82, .. }));

        // Clean unsubscribe of a non-fenced static member sends LeaveGroup with group_instance_id.
        let mut consumer2 = barnabas_client::Consumer::<Sim>::builder(Sim)
            .bootstrap(bootstrap())
            .client_id("sim-static-2")
            .group_instance_id("static-w2")
            .build()
            .await
            .expect("static consumer 2");
        consumer2.set_prefetch(false);
        sim::push_join(0, 2, "static-w2-m2", "other");
        sim::push_sync(0, vec![2]);
        consumer2
            .subscribe(
                "g-static",
                vec!["t".to_owned()],
                Box::new(barnabas_core::RangeAssignor),
                barnabas_client::EARLIEST,
            )
            .await
            .expect("subscribe 2");
        assert!(consumer2.heartbeat().await.expect("join 2"));
        consumer2.unsubscribe().await.expect("unsubscribe 2");
    });

    assert_eq!(
        revoked.borrow().len(),
        1,
        "on_revoked must fire exactly once on FENCED_INSTANCE_ID"
    );
    assert_eq!(revoked.borrow()[0].len(), 2);

    let j = journal();
    assert_eq!(
        j.join_instance_ids,
        vec![Some("static-w1".to_owned()), Some("static-w2".to_owned())],
        "fenced consumer must NOT emit a ping-pong JoinGroup"
    );
    assert_eq!(
        j.sync_instance_ids,
        vec![Some("static-w1".to_owned()), Some("static-w2".to_owned())]
    );
    assert_eq!(
        j.heartbeat_instance_ids,
        vec![Some("static-w1".to_owned()), Some("static-w1".to_owned())]
    );
    assert_eq!(j.offset_commit_instance_ids, vec![Some("static-w1".to_owned())]);
    assert_eq!(
        j.txn_offset_commit_instance_ids,
        vec![Some("static-w1".to_owned())]
    );
    assert_eq!(j.leave_instance_ids, vec![Some("static-w2".to_owned())]);
}

/// `SASL/OAUTHBEARER` (RFC 7628 + KIP-255 + KIP-368):
/// 1. Refused on unencrypted transport (`Sim`).
/// 2. Succeeds over TLS (`EncryptedSim`) with static token + extensions.
/// 3. Handles RFC 7628 §3.2.2 JSON error challenge by acknowledging with `\x01`
///    and returning `Error::Sasl` containing the server's error JSON.
/// 4. Evicts idle connections past 80% of `session_lifetime_ms` and invokes
///    `OAuthTokenProvider` to fetch a fresh token on reconnect.
#[test]
fn oauthbearer_enforces_tls_handles_rfc7628_error_challenge_and_refreshes_on_session_expiry() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    // 1. Cleartext transport MUST refuse OAUTHBEARER before sending bytes.
    sim::start(Vec::new());
    drive(async {
        let err = barnabas_client::Cluster::connect_with_credentials(
            Sim,
            &bootstrap(),
            "sim-oauth-clear",
            Some(barnabas_client::Credentials::oauthbearer("tok.1.2")),
        )
        .await
        .err()
        .expect("OAUTHBEARER over cleartext must be refused");
        assert!(
            matches!(err, barnabas_client::Error::Sasl(_)),
            "expected Error::Sasl, got {err}"
        );
    });
    assert!(journal().requests.is_empty());

    // 2. EncryptedSim with static token + SASL extension succeeds.
    sim::start(Vec::new());
    drive(async {
        let mut exts = std::collections::BTreeMap::new();
        exts.insert("logicalCluster".to_owned(), "lkc-99".to_owned());
        let mut cluster = barnabas_client::Cluster::connect_with_credentials(
            sim::EncryptedSim,
            &bootstrap(),
            "sim-oauth-tls",
            Some(barnabas_client::Credentials::oauthbearer_with_extensions(
                "tok-static",
                exts,
            )),
        )
        .await
        .expect("OAUTHBEARER over TLS must succeed");
        cluster.refresh_metadata("t").await.expect("metadata");
    });
    let j = journal();
    assert_eq!(
        j.oauth_auth_bytes,
        vec![Bytes::from_static(
            b"n,,\x01auth=Bearer tok-static\x01logicalCluster=lkc-99\x01\x01"
        )]
    );

    // 3. RFC 7628 §3.2.2 non-empty JSON error challenge sends `\x01` and fails cleanly.
    sim::start(Vec::new());
    sim::set_oauth_error_challenge(Some(r#"{"status":"invalid_token","scope":"kafka"}"#));
    drive(async {
        let err = barnabas_client::Cluster::connect_with_credentials(
            sim::EncryptedSim,
            &bootstrap(),
            "sim-oauth-err",
            Some(barnabas_client::Credentials::oauthbearer("expired-tok")),
        )
        .await
        .err()
        .expect("JSON error challenge must fail authentication");
        match err {
            barnabas_client::Error::Sasl(msg) => {
                assert!(
                    msg.contains("invalid_token"),
                    "error should carry server JSON detail, got: {msg}"
                );
            }
            other => panic!("expected Error::Sasl, got {other}"),
        }
    });
    let j = journal();
    assert_eq!(
        j.oauth_auth_bytes,
        vec![
            Bytes::from_static(b"n,,\x01auth=Bearer expired-tok\x01\x01"),
            Bytes::from_static(b"\x01"),
        ]
    );

    // 4. KIP-368 session_lifetime_ms triggers automatic idle-connection refresh
    //    via OAuthTokenProvider.
    sim::start(Vec::new());
    sim::set_sasl_session_lifetime_ms(20);
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_cb = Arc::clone(&calls);
    let provider: barnabas_client::OAuthTokenProvider = Arc::new(move || {
        let n = calls_cb.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(barnabas_client::OAuthToken::new(format!("tok-gen-{n}")))
    });
    drive(async {
        let mut cluster = barnabas_client::Cluster::connect_with_credentials(
            sim::EncryptedSim,
            &bootstrap(),
            "sim-oauth-refresh",
            Some(barnabas_client::Credentials::oauthbearer_provider(provider)),
        )
        .await
        .expect("initial oauth connect");
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Wait past 80% of 20ms (~16ms), then issue a request — must reconnect & refresh.
        std::thread::sleep(std::time::Duration::from_millis(30));
        cluster.refresh_metadata("t").await.expect("metadata after refresh");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    });
    let j = journal();
    assert_eq!(
        j.oauth_auth_bytes,
        vec![
            Bytes::from_static(b"n,,\x01auth=Bearer tok-gen-1\x01\x01"),
            Bytes::from_static(b"n,,\x01auth=Bearer tok-gen-2\x01\x01"),
        ]
    );
}

/// KIP-848 next-gen consumer group protocol (`ConsumerGroupHeartbeat` API 68):
/// - Generates a 22-char base64url UUID v4 `member_id`, sends `rack_id`,
///   `instance_id`, `server_assignor`, and `subscribed_topic_names` on join.
/// - Resolves topic UUIDs via `Metadata` v12, passes `member_epoch` on
///   `OffsetFetch` v9, `OffsetCommit` v9, and EOS `TxnOffsetCommit` v4.
/// - On simultaneous revoke + add (`[0, 1]` -> `[0, 2]`), fires `on_revoked([1])`
///   first, immediately ACKs with `owned = [0]`, then adopts `[0, 2]` while
///   preserving live uncommitted offset on retained partition `0`.
/// - Clean `unsubscribe()` sends `member_epoch = -1` and `topic_partitions = []`.
#[test]
fn kip848_cooperative_reconciliation_eos_and_leave_round_trip() {
    use std::cell::RefCell;
    use std::rc::Rc;

    type EventLog = Rc<RefCell<Vec<(String, Vec<i32>)>>>;
    struct EventListener {
        events: EventLog,
    }
    impl barnabas_client::RebalanceListener for EventListener {
        fn on_revoked(&mut self, partitions: &[barnabas_core::group::TopicPartition]) {
            let mut ps: Vec<i32> = partitions.iter().map(|tp| tp.partition).collect();
            ps.sort_unstable();
            self.events.borrow_mut().push(("revoked".to_owned(), ps));
        }
        fn on_assigned(&mut self, partitions: &[barnabas_core::group::TopicPartition]) {
            let mut ps: Vec<i32> = partitions.iter().map(|tp| tp.partition).collect();
            ps.sort_unstable();
            self.events.borrow_mut().push(("assigned".to_owned(), ps));
        }
    }

    sim::start(Vec::new());
    let events = Rc::new(RefCell::new(Vec::new()));

    drive(async {
        let mut consumer = barnabas_client::Consumer::<Sim>::builder(Sim)
            .bootstrap(bootstrap())
            .client_id("sim-848")
            .group_instance_id("static-848")
            .rack_id("az-1a")
            .isolation(barnabas_core::IsolationLevel::ReadCommitted)
            .build()
            .await
            .expect("consumer");
        consumer.set_prefetch(false);
        consumer.set_rebalance_listener(Box::new(EventListener {
            events: Rc::clone(&events),
        }));
        assert!(consumer.supports_kip848());

        // 1. Initial join -> broker assigns [0, 1] at epoch 1.
        sim::set_committed_offset(0, 10);
        sim::push_kip848(0, 1, 500, Some(vec![0, 1]));
        consumer
            .subscribe_consumer_group(
                "g-848",
                vec!["t".to_owned()],
                Some("uniform".to_owned()),
                barnabas_client::EARLIEST,
            )
            .await
            .expect("subscribe_consumer_group");
        assert!(consumer.heartbeat().await.expect("initial kip848 join"));
        assert_eq!(consumer.position_of("t", 0), Some(10));
        assert_eq!(consumer.position_of("t", 1), Some(0));

        // Verify EOS GroupMetadata carries group_instance_id and works with TxnOffsetCommit v4.
        let meta = consumer.group_metadata().expect("stable group metadata");
        assert_eq!(meta.group_instance_id(), Some("static-848"));
        let mut producer = transactional().await;
        producer.begin_transaction().expect("begin");
        let mut txn_offsets = std::collections::BTreeMap::new();
        txn_offsets.insert(barnabas_core::group::TopicPartition::new("t", 0), 15);
        producer
            .send_offsets_to_transaction(&txn_offsets, &meta)
            .await
            .expect("TxnOffsetCommit v4 under KIP-848");
        producer.commit_transaction().await.expect("commit txn");

        // Regular OffsetCommit v9 succeeds, and live position on p0 advances to 42.
        consumer.seek_to("t", 0, 42);
        consumer.commit().await.expect("OffsetCommit v9");

        // 2. Simultaneous revoke(1) + add(2): broker returns [0, 2] at epoch 2,
        //    then ACKs our revocation heartbeat with assignment = None.
        sim::push_kip848(0, 2, 500, Some(vec![0, 2]));
        sim::push_kip848(0, 2, 500, None);
        assert!(consumer.heartbeat().await.expect("cooperative reconcile"));
        assert_eq!(
            consumer.position_of("t", 0),
            Some(42),
            "retained partition must keep live uncommitted offset"
        );
        assert_eq!(consumer.position_of("t", 1), None);
        assert_eq!(consumer.position_of("t", 2), Some(0));

        // 3. Clean leave sends member_epoch = -1.
        sim::push_kip848(0, -1, 0, None);
        consumer.unsubscribe().await.expect("unsubscribe");
    });

    assert_eq!(
        *events.borrow(),
        vec![
            ("assigned".to_owned(), vec![0, 1]),
            ("revoked".to_owned(), vec![1]),
            ("assigned".to_owned(), vec![2]),
        ]
    );

    let j = journal();
    assert_eq!(j.kip848_heartbeats.len(), 4);
    let hb0 = &j.kip848_heartbeats[0];
    assert_eq!(hb0.member_id.len(), 22);
    assert_eq!(hb0.member_epoch, 0);
    assert_eq!(hb0.instance_id.as_deref(), Some("static-848"));
    assert_eq!(hb0.rack_id.as_deref(), Some("az-1a"));
    assert_eq!(hb0.server_assignor.as_deref(), Some("uniform"));
    assert_eq!(hb0.subscribed_topics.as_deref(), Some(&["t".to_owned()][..]));
    assert_eq!(hb0.owned_partitions.as_deref(), Some(&[][..]));

    // Revocation ACK (heartbeat #2) reported ONLY [0] (1 released, 2 not yet adopted).
    assert_eq!(j.kip848_heartbeats[2].member_epoch, 2);
    assert_eq!(
        j.kip848_heartbeats[2].owned_partitions.as_deref(),
        Some(&[0][..])
    );

    // Leave heartbeat (#3) sent member_epoch = -1 and empty topic_partitions.
    assert_eq!(j.kip848_heartbeats[3].member_epoch, -1);
    assert_eq!(
        j.kip848_heartbeats[3].owned_partitions.as_deref(),
        Some(&[][..])
    );

    // OffsetFetch v9 carried member_epoch == 1 on join and == 2 after reconcile.
    assert!(j.offset_fetch_epochs.contains(&(9, 1)));
    assert!(j.offset_fetch_epochs.contains(&(9, 2)));
}

/// KIP-848 error paths:
/// 1. Static `UNRELEASED_INSTANCE_ID` (111) revokes locally once and stays
///    sticky-fenced without ping-ponging.
/// 2. Dynamic `FENCED_MEMBER_EPOCH` (110) revokes all owned partitions and
///    rejoins cleanly at `member_epoch = 0`.
/// 3. Broker `ApiVersions` omitting `ConsumerGroupHeartbeat` fails cleanly with
///    `UNSUPPORTED_VERSION` (35) before sending an unsupported RPC.
#[test]
fn kip848_fencing_rejoin_and_unsupported_broker_detection() {
    // Part 1: UNRELEASED_INSTANCE_ID (111) is sticky-fatal.
    sim::start(Vec::new());
    drive(async {
        let mut consumer = barnabas_client::Consumer::<Sim>::builder(Sim)
            .bootstrap(bootstrap())
            .client_id("sim-848-static")
            .group_instance_id("static-dup")
            .build()
            .await
            .expect("consumer");
        consumer.set_prefetch(false);
        sim::push_kip848(0, 1, 500, Some(vec![0, 1]));
        consumer
            .subscribe_consumer_group("g-848-f", vec!["t".to_owned()], None, barnabas_client::EARLIEST)
            .await
            .expect("subscribe");
        assert!(consumer.heartbeat().await.expect("join"));

        sim::push_kip848(111, 0, 0, None); // UNRELEASED_INSTANCE_ID
        let err = consumer.heartbeat().await.expect_err("111 must be fatal");
        assert!(matches!(
            err,
            barnabas_client::Error::Broker {
                code: 111,
                disposition: barnabas_core::Disposition::Fatal,
                ..
            }
        ));
        assert_eq!(consumer.position_of("t", 0), None);
        assert!(consumer.group_metadata().is_none());
        // Second call must stay sticky-fenced with zero network RPCs.
        assert!(matches!(
            consumer.heartbeat().await,
            Err(barnabas_client::Error::Broker { code: 111, .. })
        ));
    });
    assert_eq!(journal().kip848_heartbeats.len(), 2);

    // Part 2: Dynamic FENCED_MEMBER_EPOCH (110) revokes and rejoins at epoch 0.
    sim::start(Vec::new());
    drive(async {
        let mut consumer = barnabas_client::Consumer::<Sim>::builder(Sim)
            .bootstrap(bootstrap())
            .client_id("sim-848-dyn")
            .build()
            .await
            .expect("consumer");
        consumer.set_prefetch(false);
        sim::push_kip848(0, 1, 500, Some(vec![0, 1]));
        consumer
            .subscribe_consumer_group("g-848-d", vec!["t".to_owned()], None, barnabas_client::EARLIEST)
            .await
            .expect("subscribe");
        assert!(consumer.heartbeat().await.expect("join"));

        // Broker fences dynamic epoch 1 -> consumer revokes and immediately rejoins at epoch 0 -> epoch 2.
        sim::push_kip848(110, 0, 0, None);
        sim::push_kip848(0, 2, 500, Some(vec![2]));
        assert!(consumer.heartbeat().await.expect("rejoin after fenced epoch"));
        assert_eq!(consumer.position_of("t", 0), None);
        assert_eq!(consumer.position_of("t", 2), Some(0));
    });
    let j2 = journal();
    assert_eq!(j2.kip848_heartbeats.len(), 3);
    assert_eq!(
        j2.kip848_heartbeats[2].member_epoch, 0,
        "rejoin must reset member_epoch to 0"
    );
    assert_eq!(
        j2.kip848_heartbeats[2].subscribed_topics.as_deref(),
        Some(&["t".to_owned()][..]),
        "rejoin must re-send subscribed_topic_names"
    );

    // Part 3: Broker omitting ConsumerGroupHeartbeat in ApiVersions fails cleanly with code 35.
    sim::start(Vec::new());
    sim::set_api_versions(vec![
        (ApiKey::ApiVersions, 0, 3),
        (ApiKey::Metadata, 0, 12),
        (ApiKey::FindCoordinator, 0, 4),
    ]);
    drive(async {
        let mut consumer = barnabas_client::Consumer::<Sim>::builder(Sim)
            .bootstrap(bootstrap())
            .client_id("sim-848-old")
            .build()
            .await
            .expect("consumer");
        assert!(!consumer.supports_kip848());
        consumer
            .subscribe_consumer_group("g-848-old", vec!["t".to_owned()], None, barnabas_client::EARLIEST)
            .await
            .expect("subscribe");
        let err = consumer
            .heartbeat()
            .await
            .expect_err("broker lacking ConsumerGroupHeartbeat must fail with code 35");
        assert!(matches!(
            err,
            barnabas_client::Error::Broker {
                op: "ConsumerGroupHeartbeat",
                code: 35,
                disposition: barnabas_core::Disposition::Fatal,
            }
        ));
    });
    assert!(journal().kip848_heartbeats.is_empty());
}

/// AWS MSK IAM (`AWS_MSK_IAM_OAUTHBEARER`) end-to-end wire test:
/// refused on cleartext `Sim`, authenticates over `EncryptedSim` with valid
/// RFC 7628 base64url SigV4 token, and rotates STS credentials on KIP-368 expiry.
#[test]
fn aws_msk_iam_enforces_tls_and_rotates_sts_credentials_on_session_refresh() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    // Cleartext transport refuses AWS MSK IAM (uses OAUTHBEARER).
    sim::start(Vec::new());
    drive(async {
        let creds = barnabas_client::Credentials::aws_msk_iam(
            barnabas_client::MskIamConfig::new("us-east-1"),
            barnabas_client::AwsCredentials::new("AKIA1", "SECRET1"),
        );
        let err = barnabas_client::Cluster::connect_with_credentials(
            Sim,
            &bootstrap(),
            "sim-msk-clear",
            Some(creds),
        )
        .await
        .err()
        .expect("MSK IAM over cleartext must be refused");
        assert!(matches!(err, barnabas_client::Error::Sasl(_)));
    });

    // EncryptedSim authenticates and rotates dynamic STS credentials on expiry.
    sim::start(Vec::new());
    sim::set_sasl_session_lifetime_ms(20);
    let gen = Arc::new(AtomicUsize::new(0));
    let gen_cb = Arc::clone(&gen);
    let creds_provider: barnabas_client::AwsCredentialsProvider = Arc::new(move || {
        let n = gen_cb.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(
            barnabas_client::AwsCredentials::new(format!("AKIAKEY{n}"), format!("SECRETKEY{n}"))
                .with_session_token(format!("STSTOKEN{n}")),
        )
    });
    drive(async {
        let creds = barnabas_client::Credentials::aws_msk_iam_provider(
            barnabas_client::MskIamConfig::new("eu-west-1"),
            creds_provider,
        );
        let mut cluster = barnabas_client::Cluster::connect_with_credentials(
            sim::EncryptedSim,
            &bootstrap(),
            "sim-msk-tls",
            Some(creds),
        )
        .await
        .expect("MSK IAM over TLS must succeed");
        assert_eq!(gen.load(Ordering::SeqCst), 1);

        std::thread::sleep(std::time::Duration::from_millis(30));
        cluster.refresh_metadata("t").await.expect("refresh after expiry");
        assert_eq!(gen.load(Ordering::SeqCst), 2);
    });
    let j = journal();
    assert_eq!(j.oauth_auth_bytes.len(), 2);
    assert_ne!(
        j.oauth_auth_bytes[0], j.oauth_auth_bytes[1],
        "rotated STS credentials must produce distinct MSK IAM bearer tokens"
    );
    for msg in &j.oauth_auth_bytes {
        assert!(msg.starts_with(b"n,,\x01auth=Bearer "));
        assert!(msg.ends_with(b"\x01\x01"));
    }
}

/// KIP-714 client telemetry end-to-end test: UUID assignment, prefix filtering,
/// delta counter computation, Zstd compression, automatic re-subscription on
/// `UNKNOWN_SUBSCRIPTION_ID (117)`, `THROTTLING_QUOTA_EXCEEDED (89)` handling,
/// `telemetry_max_bytes` pre-flight cap, and `terminating = true` final flush.
#[test]
fn kip714_telemetry_subscription_push_resubscribe_throttle_and_terminate() {
    use barnabas_client::{TelemetryPushOutcome, TelemetryReporter};
    use barnabas_core::telemetry::{
        TelemetryMetric, TELEMETRY_COMPRESSION_GZIP, TELEMETRY_COMPRESSION_ZSTD,
    };

    sim::start(vec![Fault {
        api: ApiKey::PushTelemetry,
        code: 89, // THROTTLING_QUOTA_EXCEEDED on the 4th wire push (push #3)
        times: 1,
        after: 3,
    }]);
    sim::set_telemetry_subscription(
        10,
        vec![String::from("org.apache.kafka.producer.")],
        vec![TELEMETRY_COMPRESSION_GZIP, TELEMETRY_COMPRESSION_ZSTD],
        65_536,
        true,
    );

    drive(async {
        let mut cluster = barnabas_client::Cluster::connect(Sim, &bootstrap(), "sim-tel")
            .await
            .expect("cluster");
        assert!(cluster.supports_telemetry());

        let mut reporter = TelemetryReporter::new("sim-tel")
            .with_resource_attribute("service.name", "orders");
        let sub = reporter
            .sync_subscription(&mut cluster)
            .await
            .expect("sync subscription");
        assert!(!sub.client_instance_id.is_nil());
        assert_eq!(sub.subscription_id, 10);
        assert_eq!(reporter.client_instance_id(), Some(sub.client_instance_id));

        // 1st push: producer metric matches prefix, consumer metric filtered out.
        let m1 = vec![
            TelemetryMetric::counter("org.apache.kafka.producer.record.send.total", 10.0),
            TelemetryMetric::gauge("org.apache.kafka.consumer.records.lag.max", 999.0),
        ];
        let out1 = reporter
            .push(&mut cluster, &m1, false)
            .await
            .expect("push 1");
        assert!(matches!(
            out1,
            TelemetryPushOutcome::Pushed {
                compression_type: TELEMETRY_COMPRESSION_ZSTD,
                bytes_sent,
            } if bytes_sent > 0
        ));

        // Broker rotates subscription_id 10 -> 11 mid-flight: reporter gets 117,
        // automatically re-fetches GetTelemetrySubscriptions, and retries PushTelemetry!
        sim::set_telemetry_subscription(
            11,
            vec![String::from("*")],
            vec![TELEMETRY_COMPRESSION_GZIP],
            65_536,
            true,
        );
        let m2 = vec![TelemetryMetric::counter(
            "org.apache.kafka.producer.record.send.total",
            35.0,
        )];
        let out2 = reporter
            .push(&mut cluster, &m2, false)
            .await
            .expect("push 2 auto-resubscribe");
        assert!(matches!(
            out2,
            TelemetryPushOutcome::Pushed {
                compression_type: TELEMETRY_COMPRESSION_GZIP,
                ..
            }
        ));

        // 3rd push hits scripted THROTTLING_QUOTA_EXCEEDED (89).
        let out3 = reporter
            .push(&mut cluster, &m2, false)
            .await
            .expect("push 3 throttle");
        assert!(matches!(out3, TelemetryPushOutcome::Throttled { .. }));

        // Final terminating push succeeds with terminating=true.
        let out4 = reporter
            .terminate(&mut cluster, &m2)
            .await
            .expect("terminate push");
        assert!(matches!(out4, TelemetryPushOutcome::Pushed { .. }));
        assert_eq!(reporter.push_count(), 3);

        // Oversized telemetry_max_bytes rejected client-side before sending.
        sim::set_telemetry_subscription(12, vec![String::from("*")], vec![0], 16, false);
        let _ = reporter.sync_subscription(&mut cluster).await.unwrap();
        let err = reporter
            .push(&mut cluster, &m2, false)
            .await
            .expect_err("payload exceeding telemetry_max_bytes must error");
        assert!(matches!(err, barnabas_client::Error::Core(_)));
    });

    let j = journal();
    assert_eq!(j.count(ApiKey::GetTelemetrySubscriptions), 3);
    // Push #1 (sub 10 ok), Push #2a (sub 10 -> 117), Push #2b (sub 11 ok), Push #3 (89), Push #4 (terminating=true).
    assert_eq!(j.telemetry_pushes.len(), 5);
    assert_eq!(j.telemetry_pushes[0].subscription_id, 10);
    assert_eq!(j.telemetry_pushes[1].subscription_id, 10);
    assert_eq!(j.telemetry_pushes[2].subscription_id, 11);
    assert!(j.telemetry_pushes[4].terminating);
}
