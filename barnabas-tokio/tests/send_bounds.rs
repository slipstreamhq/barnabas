//! Compile-time and runtime `Send` proofs for `barnabas-tokio`.
//!
//! `barnabas-client` deliberately carries zero `Send` bounds so
//! `barnabas-glommio` can stay `!Send` thread-per-core. On `barnabas-tokio`,
//! every public handle, re-exported value type, builder, and public async
//! method future must be `Send` so callers can pass them freely to
//! `tokio::spawn` on multi-threaded work-stealing runtimes.
//!
//! If any future in `barnabas-client` or `barnabas-tokio` accidentally holds a
//! `!Send` value across an `.await` point (e.g. `Rc`, `RefCell`, or an un-bound
//! `dyn Trait`), this test fails to compile immediately.

use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use barnabas_client::group::{ClassicProtocol, GroupProtocol};
use barnabas_client::Transport as _;
use barnabas_core::group::{Assignor, RangeAssignor, TopicPartition};
use barnabas_tokio::{
    Admin, BrokerInfo, Cluster, CompressionCodec, Consumer, ConsumerRecords, Credentials,
    Disposition, Error, ErrorCode, GroupMetadata, IsolationLevel, NewTopic, Partitioner, Producer,
    ProducerRecord, SaslMechanism, StartOffset, Tokio, EARLIEST,
};

fn assert_send<T: Send>() {}
fn assert_val_send<T: Send>(_: &T) {}
fn assert_future_send<F: Future + Send>(_: F) {}

#[test]
fn all_public_types_are_send() {
    assert_send::<Tokio>();
    assert_send::<Cluster>();
    assert_send::<Consumer>();
    assert_send::<Producer>();
    assert_send::<Admin>();
    assert_send::<ConsumerRecords>();
    assert_send::<ProducerRecord>();
    assert_send::<Error>();
    assert_send::<BrokerInfo>();
    assert_send::<GroupMetadata>();
    assert_send::<NewTopic>();
    assert_send::<Credentials>();
    assert_send::<SaslMechanism>();
    assert_send::<StartOffset>();
    assert_send::<CompressionCodec>();
    assert_send::<Disposition>();
    assert_send::<ErrorCode>();
    assert_send::<IsolationLevel>();
    assert_send::<Partitioner>();
    assert_send::<ClassicProtocol<dyn Assignor + Send>>();
}

#[cfg(feature = "tls")]
#[test]
fn all_tls_public_types_are_send() {
    use barnabas_tokio::tls::{
        ClientConfig, RootCertStore, TlsAdmin, TlsCluster, TlsConsumer, TlsProducer, TokioTls,
    };

    assert_send::<TokioTls>();
    assert_send::<TlsCluster>();
    assert_send::<TlsConsumer>();
    assert_send::<TlsProducer>();
    assert_send::<TlsAdmin>();
    assert_send::<ClientConfig>();
    assert_send::<RootCertStore>();
}

#[test]
fn all_plain_async_methods_are_send() {
    fn check_transport(
        t: &Tokio,
        s: &mut tokio::net::TcpStream,
        buf: &mut [u8],
        rx: &mut bytes::BytesMut,
    ) {
        assert_future_send(t.connect("127.0.0.1:9092"));
        assert_future_send(Tokio::read(s, buf));
        assert_future_send(Tokio::read_into(s, rx, 4096));
        assert_future_send(Tokio::write_all(s, b"hi"));
        assert_future_send(Tokio::sleep(Duration::from_millis(1)));
    }

    fn check_cluster(cluster: &mut Cluster, addrs: &[String]) {
        assert_future_send(Cluster::connect(Tokio, addrs, "id"));
        assert_future_send(Cluster::connect_with_credentials(
            Tokio,
            addrs,
            "id",
            Some(Credentials::scram_sha256("u", "p")),
        ));
        assert_future_send(cluster.refresh_metadata("t"));
        assert_future_send(cluster.refresh_if_stale("t"));
        assert_future_send(cluster.refresh_cluster());
        assert_future_send(cluster.controller_addr());
        assert_future_send(cluster.leader_addr("t", 0));
        assert_future_send(cluster.partition_count("t"));
    }

    fn check_consumer(
        consumer: &mut Consumer,
        addrs: &[String],
        rec: &barnabas_tokio::RecordRef<'_>,
    ) {
        let builder = Consumer::builder(Tokio)
            .bootstrap(["127.0.0.1:9092"])
            .client_id("id")
            .assign("t", 0, StartOffset::Earliest)
            .max_partition_bytes(1024 * 1024)
            .max_response_bytes(4 * 1024 * 1024)
            .min_bytes(1);
        assert_val_send(&builder);
        assert_future_send(builder.build());

        consumer.set_max_partition_bytes(1024 * 1024);
        consumer.set_max_response_bytes(4 * 1024 * 1024);
        consumer.set_min_bytes(1);
        let _: Option<&[u8]> = rec.key_bytes();
        let _: Option<&[u8]> = rec.value_bytes();

        assert_future_send(Consumer::new(
            Tokio,
            addrs,
            "id",
            IsolationLevel::ReadCommitted,
        ));
        assert_future_send(Consumer::for_partition(
            Tokio,
            addrs,
            "id",
            "t",
            0,
            EARLIEST,
            IsolationLevel::ReadCommitted,
        ));
        assert_future_send(consumer.assign("t", 0, EARLIEST));
        assert_future_send(consumer.partition_count("t"));
        assert_future_send(consumer.subscribe(
            "g",
            vec!["t".to_owned()],
            Box::new(RangeAssignor),
            EARLIEST,
        ));
        assert_future_send(consumer.heartbeat());
        assert_future_send(consumer.unsubscribe());
        assert_future_send(consumer.commit());
        assert_future_send(consumer.list_offset("t", 0, EARLIEST));
        assert_future_send(consumer.end_offsets(&[TopicPartition::new("t", 0)]));
        assert_future_send(consumer.beginning_offsets(&[TopicPartition::new("t", 0)]));
        assert_future_send(consumer.offsets_for_times(&[(TopicPartition::new("t", 0), 0)]));
        assert_future_send(consumer.lag());
        assert_future_send(consumer.committed(&[TopicPartition::new("t", 0)]));
        assert_future_send(consumer.poll());
    }

    fn check_producer(
        producer: &mut Producer,
        addrs: &[String],
        recs: &[ProducerRecord],
        offsets: &BTreeMap<TopicPartition, i64>,
        meta: &GroupMetadata,
    ) {
        let builder = Producer::builder(Tokio)
            .bootstrap(["127.0.0.1:9092"])
            .client_id("id")
            .compression(CompressionCodec::Lz4)
            .max_in_flight(5);
        assert_val_send(&builder);
        assert_future_send(builder.build());

        assert_future_send(Producer::idempotent(Tokio, addrs, "id"));
        assert_future_send(Producer::idempotent_with_credentials(
            Tokio, addrs, "id", None,
        ));
        assert_future_send(Producer::transactional(Tokio, addrs, "id", "tid"));
        assert_future_send(Producer::transactional_with_credentials(
            Tokio, addrs, "id", "tid", None,
        ));
        assert_future_send(producer.commit_transaction());
        assert_future_send(producer.abort_transaction());
        assert_future_send(producer.send_offsets_to_transaction(offsets, meta));
        assert_future_send(producer.send("t", 0, recs));
        assert_future_send(producer.enqueue("t", 0, recs));
        assert_future_send(producer.produce("t", ProducerRecord::new(None, None)));
        assert_future_send(producer.produce_to("t", 0, ProducerRecord::new(None, None)));
        assert_future_send(producer.tick());
        assert_future_send(producer.flush());
        assert_future_send(producer.send_keyed("t", recs));
        assert_future_send(producer.partition_for("t", Some(b"k")));
    }

    fn check_admin(admin: &mut Admin, addrs: &[String]) {
        assert_future_send(Admin::connect(Tokio, addrs, "id"));
        assert_future_send(Admin::connect_with_credentials(Tokio, addrs, "id", None));
        assert_future_send(admin.create_topics(&[NewTopic::new("t", 1, 1)]));
        assert_future_send(admin.delete_topics(&["t".to_owned()]));
        assert_future_send(admin.create_partitions("t", 2));
        assert_future_send(admin.describe_cluster());
        assert_future_send(admin.describe_topic_config("t"));
        assert_future_send(admin.delete_records(&[(TopicPartition::new("t", 0), 1)]));
    }

    fn check_group_protocol(
        proto: &mut ClassicProtocol<dyn Assignor + Send>,
        cluster: &mut Cluster,
        offsets: &BTreeMap<TopicPartition, i64>,
    ) {
        assert_future_send(GroupProtocol::advance(proto, cluster));
        assert_future_send(GroupProtocol::leave(proto, cluster));
        assert_future_send(GroupProtocol::commit(proto, cluster, offsets));
        assert_future_send(GroupProtocol::committed(
            proto,
            cluster,
            &[TopicPartition::new("t", 0)],
        ));
    }

    let _ = (
        check_transport,
        check_cluster,
        check_consumer,
        check_producer,
        check_admin,
        check_group_protocol,
    );
}

#[cfg(feature = "tls")]
#[test]
fn all_tls_async_methods_are_send() {
    use barnabas_tokio::tls::{TlsAdmin, TlsCluster, TlsConsumer, TlsProducer, TokioTls};

    fn check_transport(
        t: &TokioTls,
        s: &mut <TokioTls as barnabas_client::Transport>::Stream,
        buf: &mut [u8],
        rx: &mut bytes::BytesMut,
    ) {
        assert_future_send(t.connect("127.0.0.1:9092"));
        assert_future_send(TokioTls::read(s, buf));
        assert_future_send(TokioTls::read_into(s, rx, 4096));
        assert_future_send(TokioTls::write_all(s, b"hi"));
        assert_future_send(TokioTls::sleep(Duration::from_millis(1)));
    }

    fn check_cluster(cluster: &mut TlsCluster, addrs: &[String]) {
        assert_future_send(TlsCluster::connect(TokioTls::new(), addrs, "id"));
        assert_future_send(TlsCluster::connect_with_credentials(
            TokioTls::new(),
            addrs,
            "id",
            Some(Credentials::plain("u", "p")),
        ));
        assert_future_send(cluster.refresh_metadata("t"));
        assert_future_send(cluster.refresh_if_stale("t"));
        assert_future_send(cluster.refresh_cluster());
        assert_future_send(cluster.controller_addr());
        assert_future_send(cluster.leader_addr("t", 0));
        assert_future_send(cluster.partition_count("t"));
    }

    fn check_consumer(
        consumer: &mut TlsConsumer,
        addrs: &[String],
        rec: &barnabas_tokio::RecordRef<'_>,
    ) {
        let builder = TlsConsumer::builder(TokioTls::new())
            .bootstrap(["127.0.0.1:9092"])
            .client_id("id")
            .assign("t", 0, StartOffset::Earliest)
            .max_partition_bytes(1024 * 1024)
            .max_response_bytes(4 * 1024 * 1024)
            .min_bytes(1);
        assert_val_send(&builder);
        assert_future_send(builder.build());

        consumer.set_max_partition_bytes(1024 * 1024);
        consumer.set_max_response_bytes(4 * 1024 * 1024);
        consumer.set_min_bytes(1);
        let _: Option<&[u8]> = rec.key_bytes();
        let _: Option<&[u8]> = rec.value_bytes();

        assert_future_send(TlsConsumer::new(
            TokioTls::new(),
            addrs,
            "id",
            IsolationLevel::ReadCommitted,
        ));
        assert_future_send(TlsConsumer::for_partition(
            TokioTls::new(),
            addrs,
            "id",
            "t",
            0,
            EARLIEST,
            IsolationLevel::ReadCommitted,
        ));
        assert_future_send(consumer.assign("t", 0, EARLIEST));
        assert_future_send(consumer.partition_count("t"));
        assert_future_send(consumer.subscribe(
            "g",
            vec!["t".to_owned()],
            Box::new(RangeAssignor),
            EARLIEST,
        ));
        assert_future_send(consumer.heartbeat());
        assert_future_send(consumer.unsubscribe());
        assert_future_send(consumer.commit());
        assert_future_send(consumer.list_offset("t", 0, EARLIEST));
        assert_future_send(consumer.end_offsets(&[TopicPartition::new("t", 0)]));
        assert_future_send(consumer.beginning_offsets(&[TopicPartition::new("t", 0)]));
        assert_future_send(consumer.offsets_for_times(&[(TopicPartition::new("t", 0), 0)]));
        assert_future_send(consumer.lag());
        assert_future_send(consumer.committed(&[TopicPartition::new("t", 0)]));
        assert_future_send(consumer.poll());
    }

    fn check_producer(
        producer: &mut TlsProducer,
        addrs: &[String],
        recs: &[ProducerRecord],
        offsets: &BTreeMap<TopicPartition, i64>,
        meta: &GroupMetadata,
    ) {
        let builder = TlsProducer::builder(TokioTls::new())
            .bootstrap(["127.0.0.1:9092"])
            .client_id("id")
            .compression(CompressionCodec::Zstd);
        assert_val_send(&builder);
        assert_future_send(builder.build());

        assert_future_send(TlsProducer::idempotent(TokioTls::new(), addrs, "id"));
        assert_future_send(TlsProducer::idempotent_with_credentials(
            TokioTls::new(),
            addrs,
            "id",
            None,
        ));
        assert_future_send(TlsProducer::transactional(
            TokioTls::new(),
            addrs,
            "id",
            "tid",
        ));
        assert_future_send(TlsProducer::transactional_with_credentials(
            TokioTls::new(),
            addrs,
            "id",
            "tid",
            None,
        ));
        assert_future_send(producer.commit_transaction());
        assert_future_send(producer.abort_transaction());
        assert_future_send(producer.send_offsets_to_transaction(offsets, meta));
        assert_future_send(producer.send("t", 0, recs));
        assert_future_send(producer.enqueue("t", 0, recs));
        assert_future_send(producer.produce("t", ProducerRecord::new(None, None)));
        assert_future_send(producer.produce_to("t", 0, ProducerRecord::new(None, None)));
        assert_future_send(producer.tick());
        assert_future_send(producer.flush());
        assert_future_send(producer.send_keyed("t", recs));
        assert_future_send(producer.partition_for("t", Some(b"k")));
    }

    fn check_admin(admin: &mut TlsAdmin, addrs: &[String]) {
        assert_future_send(TlsAdmin::connect(TokioTls::new(), addrs, "id"));
        assert_future_send(TlsAdmin::connect_with_credentials(
            TokioTls::new(),
            addrs,
            "id",
            None,
        ));
        assert_future_send(admin.create_topics(&[NewTopic::new("t", 1, 1)]));
        assert_future_send(admin.delete_topics(&["t".to_owned()]));
        assert_future_send(admin.create_partitions("t", 2));
        assert_future_send(admin.describe_cluster());
        assert_future_send(admin.describe_topic_config("t"));
        assert_future_send(admin.delete_records(&[(TopicPartition::new("t", 0), 1)]));
    }

    fn check_group_protocol(
        proto: &mut ClassicProtocol<dyn Assignor + Send>,
        cluster: &mut TlsCluster,
        offsets: &BTreeMap<TopicPartition, i64>,
    ) {
        assert_future_send(GroupProtocol::advance(proto, cluster));
        assert_future_send(GroupProtocol::leave(proto, cluster));
        assert_future_send(GroupProtocol::commit(proto, cluster, offsets));
        assert_future_send(GroupProtocol::committed(
            proto,
            cluster,
            &[TopicPartition::new("t", 0)],
        ));
    }

    let _ = (
        check_transport,
        check_cluster,
        check_consumer,
        check_producer,
        check_admin,
        check_group_protocol,
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handles_spawn_cleanly_on_multi_thread_runtime() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let closed_addr = listener.local_addr().expect("local_addr").to_string();
    drop(listener);

    let a = closed_addr.clone();
    let cluster_task = tokio::spawn(async move {
        Cluster::connect_with_credentials(
            Tokio,
            &[a],
            "spawn-check",
            Some(Credentials::plain("u", "p")),
        )
        .await
    });

    let a = closed_addr.clone();
    let consumer_task = tokio::spawn(async move {
        Consumer::builder(Tokio)
            .bootstrap([a])
            .client_id("spawn-check")
            .build()
            .await
    });

    let a = closed_addr.clone();
    let producer_task = tokio::spawn(async move {
        Producer::builder(Tokio)
            .bootstrap([a])
            .client_id("spawn-check")
            .build()
            .await
    });

    let a = closed_addr.clone();
    let admin_task = tokio::spawn(async move { Admin::connect(Tokio, &[a], "spawn-check").await });

    assert!(matches!(
        cluster_task.await.expect("join"),
        Err(Error::Sasl(_))
    ));
    assert!(consumer_task.await.expect("join").is_err());
    assert!(producer_task.await.expect("join").is_err());
    assert!(admin_task.await.expect("join").is_err());

    #[cfg(feature = "tls")]
    {
        use barnabas_tokio::tls::{TlsAdmin, TlsCluster, TlsConsumer, TlsProducer, TokioTls};

        let a = closed_addr.clone();
        let tls_cluster =
            tokio::spawn(async move { TlsCluster::connect(TokioTls::new(), &[a], "tls").await });
        let a = closed_addr.clone();
        let tls_consumer = tokio::spawn(async move {
            TlsConsumer::builder(TokioTls::new())
                .bootstrap([a])
                .client_id("tls")
                .build()
                .await
        });
        let a = closed_addr.clone();
        let tls_producer = tokio::spawn(async move {
            TlsProducer::builder(TokioTls::new())
                .bootstrap([a])
                .client_id("tls")
                .build()
                .await
        });
        let tls_admin =
            tokio::spawn(
                async move { TlsAdmin::connect(TokioTls::new(), &[closed_addr], "tls").await },
            );

        assert!(tls_cluster.await.expect("join").is_err());
        assert!(tls_consumer.await.expect("join").is_err());
        assert!(tls_producer.await.expect("join").is_err());
        assert!(tls_admin.await.expect("join").is_err());
    }
}
