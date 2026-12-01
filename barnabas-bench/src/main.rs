//! A matrix, not a headline.
//!
//! One number is a slogan. This walks the axes that actually change a Kafka
//! client's behaviour — batch size, record size, and the difference between
//! throughput and latency — and prints `barnabas` (on both `glommio` and
//! `tokio`) beside `rdkafka` and `rskafka` for each.
//!
//! **It is built to find the cells where we lose.** The interesting output is
//! not the row where a native client beats a C library on batched throughput;
//! it is the row where librdkafka's internal accumulator beats an API that
//! sends when it is told to. Those rows are marked.
//!
//! # Controls
//!
//! - `KAFKA_BOOTSTRAP`: comma-separated broker list (default `127.0.0.1:9092`).
//! - `BARNABAS_CELLS`: comma-separated sections (`decode`, `encode`, `produce`,
//!   `latency`, `cores`, `consume`, `compression`, `e2e`, `pipeline`, `idle`,
//!   `soak`). Defaults to everything except `soak`.
//! - `BARNABAS_RUNTIME`: `glommio`, `tokio`, or `both` (default `both`).
//! - `BARNABAS_NO_COMPETITORS`: set to `1` to skip `rdkafka` and `rskafka`.
//! - `BARNABAS_CONSUME_RECORDS`: record count for `consume` (default `1_000_000`).
//! - `BARNABAS_SOAK_SECONDS`: duration for `soak` (opt-in unless `soak` is in
//!   `BARNABAS_CELLS`, in which case it defaults to `30`).
//! - `BARNABAS_DEBUG`: print extra poll/fetch diagnostics to stderr.
//!
//! # Fairness
//!
//! librdkafka runs with its best configuration rather than its defaults
//! (`linger.ms=0`, large batches and queue), and for throughput every record is
//! enqueued before anything is awaited, so its accumulator chooses its own
//! batch boundaries. `PERF.md` records what happened when it was not given
//! that: a 3× understatement, and nearly a published headline.
//!
//! ```sh
//! cargo run -p barnabas-bench --release
//! ```

use std::future::Future;
use std::time::{Duration, Instant};

use barnabas_client::producer::CompressionCodec;
use barnabas_client::{Consumer, ConsumerRecords, Producer, ProducerRecord, Transport};
use barnabas_core::IsolationLevel;
use bytes::Bytes;
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};

const PARTITIONS: i32 = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RuntimeMode {
    Glommio,
    Tokio,
    Both,
}

impl RuntimeMode {
    fn from_env() -> Self {
        match std::env::var("BARNABAS_RUNTIME")
            .unwrap_or_else(|_| "both".to_owned())
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "glommio" => Self::Glommio,
            "tokio" => Self::Tokio,
            "both" | "" => Self::Both,
            other => {
                panic!("invalid BARNABAS_RUNTIME={other:?} (expected glommio, tokio, or both)")
            }
        }
    }

    fn glommio(self) -> bool {
        matches!(self, Self::Glommio | Self::Both)
    }

    fn tokio(self) -> bool {
        matches!(self, Self::Tokio | Self::Both)
    }

    fn label(self) -> &'static str {
        match self {
            Self::Glommio => "glommio",
            Self::Tokio => "tokio",
            Self::Both => "glommio+tokio",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RuntimeKind {
    Glommio,
    Tokio,
}

impl RuntimeKind {
    fn name(self) -> &'static str {
        match self {
            Self::Glommio => "glommio",
            Self::Tokio => "tokio",
        }
    }
}

fn run_glommio<F, R>(f: F) -> R
where
    F: Future<Output = R>,
{
    glommio::LocalExecutorBuilder::default()
        .make()
        .expect("executor")
        .run(f)
}

fn run_tokio<F, R>(f: F) -> R
where
    F: Future<Output = R>,
{
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(f)
}

fn want_competitors() -> bool {
    !matches!(
        std::env::var("BARNABAS_NO_COMPETITORS")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "1" | "true" | "yes"
    )
}

/// Records in the consume cell. Overridable because a fetch loop pays a fixed
/// cost at the end — the last poll of each broker waits out `max_wait` with
/// nothing left to return — and only varying the record count says whether a
/// given rate is steady state or that tail.
fn consume_records() -> usize {
    std::env::var("BARNABAS_CONSUME_RECORDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1_000_000)
}

fn broker() -> String {
    std::env::var("KAFKA_BOOTSTRAP").unwrap_or_else(|_| "127.0.0.1:9092".to_owned())
}

/// The bootstrap list as barnabas wants it: one address per element.
///
/// `KAFKA_BOOTSTRAP` is a comma-separated string because that is what
/// librdkafka takes; handing the whole string to barnabas as a single address
/// would produce one unresolvable host.
fn brokers() -> Vec<String> {
    broker().split(',').map(|s| s.trim().to_owned()).collect()
}

/// Which sections to run, as a comma-separated list in `BARNABAS_CELLS`
/// (`decode`, `encode`, `produce`, `latency`, `cores`, `consume`,
/// `fetch_budget`, `compression`, `e2e`, `pipeline`, `idle`, `soak`).
/// Everything except `soak` and `fetch_budget` by default. A single cell takes
/// seconds; the whole matrix takes minutes, and re-measuring one of them should
/// not cost the others.
fn want(section: &str) -> bool {
    match std::env::var("BARNABAS_CELLS") {
        Ok(list) => list.split(',').any(|s| s.trim() == section),
        Err(_) => !matches!(section, "soak" | "fetch_budget"),
    }
}

fn explicitly_requested(section: &str) -> bool {
    std::env::var("BARNABAS_CELLS")
        .ok()
        .is_some_and(|list| list.split(',').any(|s| s.trim() == section))
}

fn topic(prefix: &str) -> String {
    unique_topic(prefix)
}

fn unique_topic(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("bench-{prefix}-{nanos}")
}

fn create_topic(name: &str) {
    create_topic_with(name, PARTITIONS);
}

fn create_topic_with(name: &str, partitions: i32) {
    use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
    use rdkafka::client::DefaultClientContext;

    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", broker())
        .create()
        .expect("admin client");

    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(async {
            admin
                .create_topics(
                    &[NewTopic::new(name, partitions, TopicReplication::Fixed(1))],
                    &AdminOptions::new(),
                )
                .await
                .expect("create topic");
            tokio::time::sleep(Duration::from_millis(400)).await;
        });
}

/// One cell of the matrix.
struct Cell {
    batch: usize,
    value_bytes: usize,
    records: usize,
}

impl Cell {
    fn rate(&self, elapsed: Duration) -> f64 {
        self.records as f64 / elapsed.as_secs_f64()
    }
}

/// Percentiles, because an average hides exactly the tail that matters.
struct Latency {
    samples: Vec<Duration>,
}

impl Latency {
    fn percentile(&mut self, p: f64) -> Duration {
        self.samples.sort_unstable();
        let index = ((self.samples.len() as f64 - 1.0) * p).round() as usize;
        self.samples[index]
    }
}

fn payload(bytes: usize) -> Bytes {
    Bytes::from(vec![b'x'; bytes])
}

/// Format an optional rate column, printing `"-"` when skipped.
fn fmt_rate(rate: Option<f64>) -> String {
    match rate {
        Some(v) if !v.is_nan() => format!("{v:>12.0}"),
        _ => format!("{:>12}", "-"),
    }
}

fn fmt_ms(dur: Option<Duration>) -> String {
    match dur {
        Some(d) => format!("{:>9.3} ms", d.as_secs_f64() * 1e3),
        None => format!("{:>12}", "-"),
    }
}

fn fmt_ratio(num: Option<f64>, den: Option<f64>) -> String {
    match (num, den) {
        (Some(n), Some(d)) if !n.is_nan() && !d.is_nan() && d > 0.0 => format!("{:>6.2}x", n / d),
        _ => format!("{:>7}", "-"),
    }
}

// ── memory diagnostics ───────────────────────────────────────────────────────

fn proc_status_kib(field: &str) -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines().find_map(|line| {
                line.strip_prefix(field)
                    .and_then(|rest| rest.split_whitespace().next())
                    .and_then(|v| v.parse::<u64>().ok())
            })
        })
        .unwrap_or(0)
}

/// Current resident set size in KiB, straight from `/proc/self/status`.
fn rss_kib() -> u64 {
    proc_status_kib("VmRSS:")
}

/// Peak resident set size in KiB (`VmHWM`), straight from `/proc/self/status`.
fn peak_rss_kib() -> u64 {
    proc_status_kib("VmHWM:")
}

// ── barnabas (runtime-generic cores) ─────────────────────────────────────────
//
// Because `Producer<T>` and `Consumer<T>` are generic over `Transport`, writing
// each workload once over `T: Transport` guarantees glommio and tokio execute
// the exact same request sequence, batching, and assertions.

async fn produce_inner<T: Transport>(transport: T, topic: &str, cell: &Cell) -> Duration {
    let mut producer = Producer::idempotent(transport, &brokers(), "bench")
        .await
        .expect("producer");

    let value = payload(cell.value_bytes);
    let batch: Vec<ProducerRecord> = (0..cell.batch)
        .map(|i| ProducerRecord::new(Some(Bytes::from(format!("k{i}"))), Some(value.clone())))
        .collect();

    let start = Instant::now();
    for _ in 0..(cell.records / cell.batch) {
        producer.send_keyed(topic, &batch).await.expect("send");
    }
    start.elapsed()
}

fn barnabas_produce(rt: RuntimeKind, topic: &str, cell: &Cell) -> Duration {
    match rt {
        RuntimeKind::Glommio => run_glommio(produce_inner(barnabas_glommio::Glommio, topic, cell)),
        RuntimeKind::Tokio => run_tokio(produce_inner(barnabas_tokio::Tokio, topic, cell)),
    }
}

/// The same shape rskafka's cell uses: **a whole batch to one partition**,
/// round-robin across calls.
///
/// `send_keyed` hashes each record independently, so a batch of ten spreads
/// over eight partitions and becomes one request per *broker* — three, here —
/// where rskafka's per-partition client sends one. At batch 1 000 that costs
/// nothing and the batching wins; at batch 10 it is three round trips against
/// one, and comparing them is comparing different work.
async fn produce_one_partition_inner<T: Transport>(
    transport: T,
    topic: &str,
    cell: &Cell,
) -> Duration {
    let mut producer = Producer::idempotent(transport, &brokers(), "bench")
        .await
        .expect("producer");

    let value = payload(cell.value_bytes);
    let batch: Vec<ProducerRecord> = (0..cell.batch)
        .map(|i| ProducerRecord::new(Some(Bytes::from(format!("k{i}"))), Some(value.clone())))
        .collect();

    let start = Instant::now();
    for round in 0..(cell.records / cell.batch) {
        let partition = (round % PARTITIONS as usize) as i32;
        producer.send(topic, partition, &batch).await.expect("send");
    }
    start.elapsed()
}

fn barnabas_produce_one_partition(rt: RuntimeKind, topic: &str, cell: &Cell) -> Duration {
    match rt {
        RuntimeKind::Glommio => run_glommio(produce_one_partition_inner(
            barnabas_glommio::Glommio,
            topic,
            cell,
        )),
        RuntimeKind::Tokio => run_tokio(produce_one_partition_inner(
            barnabas_tokio::Tokio,
            topic,
            cell,
        )),
    }
}

async fn latency_inner<T: Transport>(
    transport: T,
    topic: &str,
    samples: usize,
    value_bytes: usize,
) -> Latency {
    let mut producer = Producer::idempotent(transport, &brokers(), "bench")
        .await
        .expect("producer");

    let value = payload(value_bytes);
    let mut latencies = Vec::with_capacity(samples);
    for i in 0..samples {
        let record = vec![ProducerRecord::new(
            Some(Bytes::from(format!("k{i}"))),
            Some(value.clone()),
        )];
        let start = Instant::now();
        producer.send_keyed(topic, &record).await.expect("send");
        latencies.push(start.elapsed());
    }
    Latency { samples: latencies }
}

fn barnabas_latency(rt: RuntimeKind, topic: &str, samples: usize, value_bytes: usize) -> Latency {
    match rt {
        RuntimeKind::Glommio => run_glommio(latency_inner(
            barnabas_glommio::Glommio,
            topic,
            samples,
            value_bytes,
        )),
        RuntimeKind::Tokio => run_tokio(latency_inner(
            barnabas_tokio::Tokio,
            topic,
            samples,
            value_bytes,
        )),
    }
}

#[derive(Debug, Clone, Copy)]
enum ConsumeMode {
    /// Exact original harness loop: counts `ConsumerRecords::len()` without
    /// materialising record values. Kept for continuity with `PERF.md`.
    BatchLen,
    /// Iterates every `RecordRef` and borrows `rec.value_bytes()` (`&[u8]`)
    /// without incrementing the batch buffer's atomic refcount.
    ReadValueBytes,
    /// Iterates every `RecordRef` and calls `rec.value()` (materialising the
    /// `Bytes` slice for every record), so payload materialisation is honestly
    /// inside the measurement.
    ReadValues,
}

async fn consume_inner<T: Transport>(
    transport: T,
    rt_name: &str,
    topic: &str,
    expect: usize,
    mode: ConsumeMode,
    max_response_bytes: Option<i32>,
) -> Duration {
    // **One consumer for every partition.** All eight travel in one
    // Fetch to the broker that leads them, over one connection.
    let mut consumer = Consumer::<T>::new(
        transport,
        &brokers(),
        "bench",
        IsolationLevel::ReadCommitted,
    )
    .await
    .expect("consumer");
    for partition in 0..PARTITIONS {
        consumer
            .assign(topic, partition, barnabas_client::EARLIEST)
            .await
            .expect("assign");
    }
    consumer.set_max_wait(Duration::from_millis(100));
    if let Some(budget) = max_response_bytes {
        consumer.set_max_response_bytes(budget);
    }

    let start = Instant::now();
    let mut seen = 0usize;
    let mut polls = 0u64;
    let mut total_bytes = 0usize;
    while seen < expect {
        let groups = consumer.poll().await.expect("fetch");
        let got: usize = match mode {
            ConsumeMode::BatchLen => groups.iter().map(ConsumerRecords::len).sum(),
            ConsumeMode::ReadValueBytes => {
                let mut count = 0usize;
                for group in &groups {
                    for rec in group.iter() {
                        if let Some(v) = rec.value_bytes() {
                            total_bytes += v.len();
                            std::hint::black_box(v);
                        }
                        count += 1;
                    }
                }
                count
            }
            ConsumeMode::ReadValues => {
                let mut count = 0usize;
                for group in &groups {
                    for rec in group.iter() {
                        if let Some(v) = rec.value() {
                            total_bytes += v.len();
                            std::hint::black_box(&v);
                        }
                        count += 1;
                    }
                }
                count
            }
        };
        if got == 0 {
            break;
        }
        seen += got;
        polls += 1;
    }
    std::hint::black_box(total_bytes);
    assert_eq!(
        seen, expect,
        "barnabas/{rt_name} consumed {seen} of {expect}"
    );
    if std::env::var("BARNABAS_DEBUG").is_ok() {
        eprintln!(
            "  barnabas/{rt_name}: {polls} polls, {:.0} records/poll",
            seen as f64 / polls as f64
        );
    }
    start.elapsed()
}

fn barnabas_consume_with_budget(
    rt: RuntimeKind,
    topic: &str,
    expect: usize,
    mode: ConsumeMode,
    max_response_bytes: Option<i32>,
) -> Duration {
    match rt {
        RuntimeKind::Glommio => run_glommio(consume_inner(
            barnabas_glommio::Glommio,
            rt.name(),
            topic,
            expect,
            mode,
            max_response_bytes,
        )),
        RuntimeKind::Tokio => run_tokio(consume_inner(
            barnabas_tokio::Tokio,
            rt.name(),
            topic,
            expect,
            mode,
            max_response_bytes,
        )),
    }
}

fn barnabas_consume(rt: RuntimeKind, topic: &str, expect: usize, mode: ConsumeMode) -> Duration {
    barnabas_consume_with_budget(rt, topic, expect, mode, None)
}

/// **One consumer per partition**, the shape this client deliberately replaced.
async fn consume_per_partition_inner<T: Transport + Copy>(
    transport: T,
    rt_name: &str,
    topic: &str,
    expect: usize,
) -> Duration {
    let mut consumers = Vec::new();
    for partition in 0..PARTITIONS {
        let mut consumer = Consumer::<T>::for_partition(
            transport,
            &brokers(),
            "bench",
            topic,
            partition,
            barnabas_client::EARLIEST,
            IsolationLevel::ReadCommitted,
        )
        .await
        .expect("consumer");
        consumer.set_max_wait(Duration::from_millis(100));
        consumers.push(consumer);
    }

    let start = Instant::now();
    let mut seen = 0;
    while seen < expect {
        let mut got = 0;
        for consumer in &mut consumers {
            let groups = consumer.poll().await.expect("fetch");
            got += groups.iter().map(ConsumerRecords::len).sum::<usize>();
        }
        if got == 0 {
            break;
        }
        seen += got;
    }
    assert_eq!(
        seen, expect,
        "per-partition/{rt_name} consumed {seen} of {expect}"
    );
    start.elapsed()
}

fn barnabas_consume_per_partition(rt: RuntimeKind, topic: &str, expect: usize) -> Duration {
    match rt {
        RuntimeKind::Glommio => run_glommio(consume_per_partition_inner(
            barnabas_glommio::Glommio,
            rt.name(),
            topic,
            expect,
        )),
        RuntimeKind::Tokio => run_tokio(consume_per_partition_inner(
            barnabas_tokio::Tokio,
            rt.name(),
            topic,
            expect,
        )),
    }
}

// ── many cores ───────────────────────────────────────────────────────────────

/// **The case per-core is built for**: N cores, each owning a slice of the
/// partitions, each with its own executor, sockets and client.
///
/// Nothing is shared between them — no locks, no work stealing, no cross-core
/// wakeups — which is the claim the whole design rests on and which every
/// number above this point failed to exercise.
fn barnabas_produce_many_cores_glommio(topic: &str, cores: usize, cell: &Cell) -> Duration {
    assert!(
        cores <= PARTITIONS as usize,
        "a core with no partition of its own would sit idle and flatter the average"
    );
    let per_core = cell.records / cores;
    let partitions_per_core = (PARTITIONS as usize).div_ceil(cores);

    let ready = std::sync::Arc::new(std::sync::Barrier::new(cores + 1));
    let handles: Vec<_> = (0..cores)
        .map(|core| {
            let ready = std::sync::Arc::clone(&ready);
            let topic = topic.to_owned();
            let batch_size = cell.batch;
            let value_bytes = cell.value_bytes;
            std::thread::spawn(move || {
                glommio::LocalExecutorBuilder::new(glommio::Placement::Fixed(core))
                    .make()
                    .expect("executor")
                    .run(async move {
                        let mut producer = barnabas_glommio::Producer::idempotent(
                            barnabas_glommio::Glommio,
                            &brokers(),
                            "bench",
                        )
                        .await
                        .expect("producer");

                        let value = payload(value_bytes);
                        let batch: Vec<ProducerRecord> = (0..batch_size)
                            .map(|i| {
                                ProducerRecord::new(
                                    Some(Bytes::from(format!("k{core}-{i}"))),
                                    Some(value.clone()),
                                )
                            })
                            .collect();

                        ready.wait();

                        let owned: Vec<i32> = (0..PARTITIONS)
                            .filter(|p| *p as usize / partitions_per_core == core)
                            .collect();
                        for round in 0..(per_core / batch_size) {
                            let partition = owned[round % owned.len()];
                            producer
                                .send(&topic, partition, &batch)
                                .await
                                .expect("send");
                        }
                    });
            })
        })
        .collect();
    ready.wait();
    let start = Instant::now();
    for handle in handles {
        handle.join().expect("core finished");
    }
    start.elapsed()
}

/// The tokio counterpart to [`barnabas_produce_many_cores_glommio`]: one
/// multi-threaded tokio runtime with `worker_threads(cores)` driving N spawned
/// `barnabas_tokio::Producer` tasks, each owning its own slice of partitions.
///
/// This exercises tokio's work-stealing runtime (and proves `Producer` and its
/// futures are `Send`) under the exact same partition layout and barrier setup.
fn barnabas_produce_many_cores_tokio(topic: &str, cores: usize, cell: &Cell) -> Duration {
    assert!(
        cores <= PARTITIONS as usize,
        "a core with no partition of its own would sit idle and flatter the average"
    );
    let per_core = cell.records / cores;
    let partitions_per_core = (PARTITIONS as usize).div_ceil(cores);

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(cores)
        .enable_all()
        .build()
        .expect("runtime");

    runtime.block_on(async {
        let ready = std::sync::Arc::new(tokio::sync::Barrier::new(cores + 1));
        let mut handles = Vec::with_capacity(cores);
        for core in 0..cores {
            let ready = std::sync::Arc::clone(&ready);
            let topic = topic.to_owned();
            let batch_size = cell.batch;
            let value_bytes = cell.value_bytes;
            handles.push(tokio::spawn(async move {
                let mut producer = barnabas_tokio::Producer::idempotent(
                    barnabas_tokio::Tokio,
                    &brokers(),
                    "bench",
                )
                .await
                .expect("producer");

                let value = payload(value_bytes);
                let batch: Vec<ProducerRecord> = (0..batch_size)
                    .map(|i| {
                        ProducerRecord::new(
                            Some(Bytes::from(format!("k{core}-{i}"))),
                            Some(value.clone()),
                        )
                    })
                    .collect();

                ready.wait().await;

                let owned: Vec<i32> = (0..PARTITIONS)
                    .filter(|p| *p as usize / partitions_per_core == core)
                    .collect();
                for round in 0..(per_core / batch_size) {
                    let partition = owned[round % owned.len()];
                    producer
                        .send(&topic, partition, &batch)
                        .await
                        .expect("send");
                }
            }));
        }

        ready.wait().await;
        let start = Instant::now();
        for handle in handles {
            handle.await.expect("tokio core task finished");
        }
        start.elapsed()
    })
}

// ── compression ──────────────────────────────────────────────────────────────

/// A payload with something to compress, but not everything.
///
/// `payload` is a run of one byte, which every codec shrinks to nearly nothing
/// and which would make compression look free. This is roughly half structured
/// text and half incompressible noise, which is closer to the log lines and
/// serialised records people actually put in Kafka.
fn payload_mixed(bytes: usize) -> Bytes {
    let mut out = Vec::with_capacity(bytes);
    let mut state = 0x2545_F491_4F6C_DD1Du64;
    while out.len() < bytes {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        if out.len() % 64 < 32 {
            out.extend_from_slice(b"level=info msg=request path=/api/v1/items status=200 ");
        } else {
            out.extend_from_slice(&state.to_le_bytes());
        }
    }
    out.truncate(bytes);
    Bytes::from(out)
}

async fn produce_compressed_inner<T: Transport>(
    transport: T,
    topic: &str,
    cell: &Cell,
    codec: CompressionCodec,
) -> Duration {
    let mut producer = Producer::idempotent(transport, &brokers(), "bench")
        .await
        .expect("producer");
    producer.set_compression(codec);

    let value = payload_mixed(cell.value_bytes);
    let batch: Vec<ProducerRecord> = (0..cell.batch)
        .map(|i| ProducerRecord::new(Some(Bytes::from(format!("k{i}"))), Some(value.clone())))
        .collect();

    let start = Instant::now();
    for _ in 0..(cell.records / cell.batch) {
        producer.send_keyed(topic, &batch).await.expect("send");
    }
    start.elapsed()
}

fn barnabas_produce_compressed(
    rt: RuntimeKind,
    topic: &str,
    cell: &Cell,
    codec: CompressionCodec,
) -> Duration {
    match rt {
        RuntimeKind::Glommio => run_glommio(produce_compressed_inner(
            barnabas_glommio::Glommio,
            topic,
            cell,
            codec,
        )),
        RuntimeKind::Tokio => run_tokio(produce_compressed_inner(
            barnabas_tokio::Tokio,
            topic,
            cell,
            codec,
        )),
    }
}

// ── pipelining ───────────────────────────────────────────────────────────────

/// Produce with a bounded window of requests in flight per connection.
///
/// The caller enqueues `flush_every` batches and flushes them together while
/// keeping `max_in_flight` requests outstanding per connection (capped at
/// Kafka's idempotent limit of 5).
async fn produce_pipelined_inner<T: Transport>(
    transport: T,
    topic: &str,
    cell: &Cell,
    max_in_flight: usize,
    flush_every: usize,
) -> Duration {
    let mut producer = Producer::idempotent(transport, &brokers(), "bench")
        .await
        .expect("producer");
    producer.set_max_in_flight(max_in_flight);

    let value = payload(cell.value_bytes);
    let batch: Vec<ProducerRecord> = (0..cell.batch)
        .map(|i| ProducerRecord::new(Some(Bytes::from(format!("k{i}"))), Some(value.clone())))
        .collect();

    let rounds = cell.records / cell.batch;
    let start = Instant::now();
    let mut queued = 0;
    for round in 0..rounds {
        // Spread across partitions so this is not one partition's log.
        let partition = (round % PARTITIONS as usize) as i32;
        producer
            .enqueue(topic, partition, &batch)
            .await
            .expect("enqueue");
        queued += 1;
        if queued == flush_every {
            producer.flush().await.expect("flush");
            queued = 0;
        }
    }
    if queued > 0 {
        producer.flush().await.expect("flush");
    }
    start.elapsed()
}

fn barnabas_produce_pipelined(
    rt: RuntimeKind,
    topic: &str,
    cell: &Cell,
    max_in_flight: usize,
    flush_every: usize,
) -> Duration {
    match rt {
        RuntimeKind::Glommio => run_glommio(produce_pipelined_inner(
            barnabas_glommio::Glommio,
            topic,
            cell,
            max_in_flight,
            flush_every,
        )),
        RuntimeKind::Tokio => run_tokio(produce_pipelined_inner(
            barnabas_tokio::Tokio,
            topic,
            cell,
            max_in_flight,
            flush_every,
        )),
    }
}

// ── end-to-end latency ───────────────────────────────────────────────────────

/// **Produce to consume**, which is the latency a pipeline actually feels.
///
/// The producer and consumer share one executor/runtime, so this is one client
/// driving both halves.
async fn end_to_end_inner<T: Transport + Copy>(
    transport: T,
    topic: &str,
    samples: usize,
    value_bytes: usize,
    prefetch: bool,
) -> Latency {
    let mut producer = Producer::idempotent(transport, &brokers(), "bench-e2e-producer")
        .await
        .expect("producer");

    let mut consumer = Consumer::<T>::for_partition(
        transport,
        &brokers(),
        "bench-e2e-consumer",
        topic,
        0,
        barnabas_client::LATEST,
        IsolationLevel::ReadCommitted,
    )
    .await
    .expect("consumer");
    consumer.set_max_wait(Duration::from_millis(50));
    consumer.set_prefetch(prefetch);

    let value = payload(value_bytes);
    let mut latencies = Vec::with_capacity(samples);
    for i in 0..samples {
        let record = vec![ProducerRecord::new(
            Some(Bytes::from(format!("k{i}"))),
            Some(value.clone()),
        )];
        let start = Instant::now();
        producer.send(topic, 0, &record).await.expect("send");
        // Bounded, so a harness mistake shows up as a failure rather
        // than a process that sits there forever.
        let mut polls = 0;
        loop {
            let groups = consumer.poll().await.expect("fetch");
            if groups.iter().any(|g| !g.is_empty()) {
                break;
            }
            polls += 1;
            assert!(polls < 200, "record {i} never arrived");
        }
        latencies.push(start.elapsed());
    }
    Latency { samples: latencies }
}

fn barnabas_end_to_end(
    rt: RuntimeKind,
    topic: &str,
    samples: usize,
    value_bytes: usize,
    prefetch: bool,
) -> Latency {
    match rt {
        RuntimeKind::Glommio => run_glommio(end_to_end_inner(
            barnabas_glommio::Glommio,
            topic,
            samples,
            value_bytes,
            prefetch,
        )),
        RuntimeKind::Tokio => run_tokio(end_to_end_inner(
            barnabas_tokio::Tokio,
            topic,
            samples,
            value_bytes,
            prefetch,
        )),
    }
}

// ── fetch sessions ───────────────────────────────────────────────────────────

/// The cell KIP-227 exists for: **many partitions, almost all of them idle**.
async fn idle_polls_inner<T: Transport>(
    transport: T,
    topic: &str,
    partitions: i32,
    polls: usize,
    incremental: bool,
) -> Duration {
    let mut consumer = Consumer::<T>::new(
        transport,
        &brokers(),
        "bench-idle",
        IsolationLevel::ReadCommitted,
    )
    .await
    .expect("consumer");
    for partition in 0..partitions {
        consumer
            .assign(topic, partition, barnabas_client::EARLIEST)
            .await
            .expect("assign");
    }
    consumer.set_incremental_fetch(incremental);
    // **Zero**, so the cell measures request cost rather than the broker's
    // willingness to wait.
    consumer.set_max_wait(Duration::ZERO);

    // One poll to establish the session before timing starts.
    consumer.poll().await.expect("warm-up fetch");

    let start = Instant::now();
    for _ in 0..polls {
        consumer.poll().await.expect("fetch");
    }
    start.elapsed()
}

fn barnabas_idle_polls(
    rt: RuntimeKind,
    topic: &str,
    partitions: i32,
    polls: usize,
    incremental: bool,
) -> Duration {
    match rt {
        RuntimeKind::Glommio => run_glommio(idle_polls_inner(
            barnabas_glommio::Glommio,
            topic,
            partitions,
            polls,
            incremental,
        )),
        RuntimeKind::Tokio => run_tokio(idle_polls_inner(
            barnabas_tokio::Tokio,
            topic,
            partitions,
            polls,
            incremental,
        )),
    }
}

// ── soak ─────────────────────────────────────────────────────────────────────

/// Produce continuously for `seconds`, reporting the rate and RSS each interval.
async fn soak_inner<T: Transport>(transport: T, rt_name: &str, topic: &str, seconds: u64) {
    let mut producer = Producer::idempotent(transport, &brokers(), "bench-soak")
        .await
        .expect("producer");

    let value = payload(128);
    let batch: Vec<ProducerRecord> = (0..1_000)
        .map(|i| ProducerRecord::new(Some(Bytes::from(format!("k{i}"))), Some(value.clone())))
        .collect();

    let started = Instant::now();
    let mut window_start = Instant::now();
    let mut window_records = 0u64;
    let mut rates = Vec::new();
    let baseline_rss = rss_kib();

    while started.elapsed().as_secs() < seconds {
        producer.send_keyed(topic, &batch).await.expect("send");
        window_records += batch.len() as u64;

        if window_start.elapsed() >= Duration::from_secs(10) {
            let rate = window_records as f64 / window_start.elapsed().as_secs_f64();
            println!(
                "  [{rt_name:<7}] t+{:>4}s  {:>12.0} rec/s   RSS {:>7} KiB (peak {:>7} KiB)",
                started.elapsed().as_secs(),
                rate,
                rss_kib(),
                peak_rss_kib()
            );
            rates.push(rate);
            window_records = 0;
            window_start = Instant::now();
        }
    }

    if rates.len() >= 2 {
        let first = rates[0];
        let last = *rates.last().expect("non-empty");
        println!(
            "  [{rt_name:<7}] drift   last window is {:>5.1}% of first; RSS grew {} KiB (peak {} KiB)",
            last / first * 100.0,
            rss_kib().saturating_sub(baseline_rss),
            peak_rss_kib()
        );
    }
}

fn barnabas_soak(rt: RuntimeKind, topic: &str, seconds: u64) {
    match rt {
        RuntimeKind::Glommio => run_glommio(soak_inner(
            barnabas_glommio::Glommio,
            rt.name(),
            topic,
            seconds,
        )),
        RuntimeKind::Tokio => {
            run_tokio(soak_inner(barnabas_tokio::Tokio, rt.name(), topic, seconds))
        }
    }
}

// ── rdkafka ──────────────────────────────────────────────────────────────────

/// librdkafka at its best: no linger, big batches, big queue.
fn rdkafka_producer(linger_ms: &str) -> FutureProducer {
    ClientConfig::new()
        .set("bootstrap.servers", broker())
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .set("linger.ms", linger_ms)
        .set("batch.num.messages", "10000")
        .set("batch.size", "1048576")
        .set("queue.buffering.max.messages", "2000000")
        .set("queue.buffering.max.kbytes", "2097152")
        .create()
        .expect("producer")
}

fn rdkafka_produce(topic: &str, cell: &Cell) -> Duration {
    run_tokio(async {
        let producer = rdkafka_producer("0");
        let value = payload(cell.value_bytes);
        let keys: Vec<String> = (0..cell.batch).map(|i| format!("k{i}")).collect();

        let start = Instant::now();
        let mut inflight = Vec::with_capacity(cell.records);
        for _ in 0..(cell.records / cell.batch) {
            for key in &keys {
                inflight.push(
                    producer
                        .send_result(FutureRecord::to(topic).key(key).payload(&value[..]))
                        .expect("enqueue"),
                );
            }
        }
        for delivery in inflight {
            delivery.await.expect("delivery").expect("ack");
        }
        start.elapsed()
    })
}

fn rdkafka_latency(topic: &str, samples: usize, value_bytes: usize) -> Latency {
    run_tokio(async {
        // `linger.ms=0` here too: a per-record latency measurement with a
        // linger configured is a measurement of the linger.
        let producer = rdkafka_producer("0");
        let value = payload(value_bytes);
        let mut latencies = Vec::with_capacity(samples);
        for i in 0..samples {
            let key = format!("k{i}");
            let start = Instant::now();
            producer
                .send_result(FutureRecord::to(topic).key(&key).payload(&value[..]))
                .expect("enqueue")
                .await
                .expect("delivery")
                .expect("ack");
            latencies.push(start.elapsed());
        }
        Latency { samples: latencies }
    })
}

fn rdkafka_consume(topic: &str, expect: usize) -> Duration {
    use rdkafka::consumer::{Consumer as _, StreamConsumer};
    use rdkafka::topic_partition_list::{Offset, TopicPartitionList};

    run_tokio(async {
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", broker())
            .set("group.id", "bench")
            .set("enable.auto.commit", "false")
            // librdkafka's own defaults. See PERF.md.
            .create()
            .expect("consumer");

        let mut tpl = TopicPartitionList::new();
        for partition in 0..PARTITIONS {
            tpl.add_partition_offset(topic, partition, Offset::Beginning)
                .expect("tpl");
        }
        consumer.assign(&tpl).expect("assign");

        let start = Instant::now();
        let mut seen = 0;
        while seen < expect {
            match tokio::time::timeout(Duration::from_secs(10), consumer.recv()).await {
                Ok(Ok(_)) => seen += 1,
                _ => break,
            }
        }
        assert_eq!(seen, expect, "rdkafka consumed {seen} of {expect}");
        start.elapsed()
    })
}

fn rdkafka_produce_compressed(topic: &str, cell: &Cell, codec: &str) -> Duration {
    run_tokio(async {
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", broker())
            .set("acks", "all")
            .set("enable.idempotence", "true")
            .set("linger.ms", "0")
            .set("compression.codec", codec)
            .set("batch.num.messages", "10000")
            .set("batch.size", "1048576")
            .set("queue.buffering.max.messages", "2000000")
            .set("queue.buffering.max.kbytes", "2097152")
            .create()
            .expect("producer");

        let value = payload_mixed(cell.value_bytes);
        let start = Instant::now();
        let mut waits = Vec::with_capacity(cell.records);
        for i in 0..cell.records {
            let key = format!("k{i}");
            waits.push(
                producer
                    .send_result(FutureRecord::to(topic).key(&key).payload(&value[..]))
                    .expect("enqueue"),
            );
        }
        for wait in waits {
            wait.await.expect("delivery").expect("delivered");
        }
        start.elapsed()
    })
}

fn rdkafka_end_to_end(topic: &str, samples: usize, value_bytes: usize) -> Latency {
    use rdkafka::consumer::{Consumer as _, StreamConsumer};
    use rdkafka::{Offset, TopicPartitionList};

    run_tokio(async {
        let producer = rdkafka_producer("0");
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", broker())
            .set("group.id", "bench-e2e")
            .set("enable.auto.commit", "false")
            .create()
            .expect("consumer");
        let mut assignment = TopicPartitionList::new();
        assignment
            .add_partition_offset(topic, 0, Offset::End)
            .expect("assign");
        consumer.assign(&assignment).expect("assign");

        let value = payload(value_bytes);
        let mut latencies = Vec::with_capacity(samples);
        for i in 0..samples {
            let key = format!("k{i}");
            let start = Instant::now();
            producer
                .send_result(
                    FutureRecord::to(topic)
                        .partition(0)
                        .key(&key)
                        .payload(&value[..]),
                )
                .expect("enqueue")
                .await
                .expect("delivery")
                .expect("delivered");
            tokio::time::timeout(Duration::from_secs(10), consumer.recv())
                .await
                .expect("record never arrived")
                .expect("message");
            latencies.push(start.elapsed());
        }
        Latency { samples: latencies }
    })
}

fn rdkafka_produce_many_clients(topic: &str, clients: usize, cell: &Cell) -> Duration {
    assert!(clients <= PARTITIONS as usize);
    let per_client = cell.records / clients;
    let partitions_per_client = (PARTITIONS as usize).div_ceil(clients);

    let ready = std::sync::Arc::new(std::sync::Barrier::new(clients + 1));
    let handles: Vec<_> = (0..clients)
        .map(|client| {
            let ready = std::sync::Arc::clone(&ready);
            let topic = topic.to_owned();
            let value_bytes = cell.value_bytes;
            std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("runtime");
                runtime.block_on(async move {
                    let producer = rdkafka_producer("0");
                    let value = payload(value_bytes);
                    let owned: Vec<i32> = (0..PARTITIONS)
                        .filter(|p| *p as usize / partitions_per_client == client)
                        .collect();

                    ready.wait();

                    let mut waits = Vec::with_capacity(per_client);
                    for i in 0..per_client {
                        let partition = owned[i % owned.len()];
                        let key = format!("k{client}-{i}");
                        waits.push(
                            producer
                                .send_result(
                                    FutureRecord::to(&topic)
                                        .partition(partition)
                                        .key(&key)
                                        .payload(&value[..]),
                                )
                                .expect("enqueue"),
                        );
                    }
                    for wait in waits {
                        wait.await.expect("delivery").expect("delivered");
                    }
                });
            })
        })
        .collect();

    ready.wait();
    let start = Instant::now();
    for handle in handles {
        handle.join().expect("client finished");
    }
    start.elapsed()
}

// ── rskafka ──────────────────────────────────────────────────────────────────

fn rskafka_client(runtime: &tokio::runtime::Runtime) -> rskafka::client::Client {
    runtime.block_on(async {
        rskafka::client::ClientBuilder::new(brokers())
            .build()
            .await
            .expect("rskafka client")
    })
}

fn rskafka_record(value: &[u8], key: &str) -> rskafka::record::Record {
    rskafka::record::Record {
        key: Some(key.as_bytes().to_vec()),
        value: Some(value.to_vec()),
        headers: std::collections::BTreeMap::new(),
        timestamp: chrono::DateTime::from_timestamp_millis(0).expect("epoch"),
    }
}

fn rskafka_produce(topic: &str, cell: &Cell) -> Duration {
    use rskafka::client::partition::{Compression, UnknownTopicHandling};

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let client = rskafka_client(&runtime);

    runtime.block_on(async {
        let mut partitions = Vec::new();
        for partition in 0..PARTITIONS {
            partitions.push(
                client
                    .partition_client(topic.to_owned(), partition, UnknownTopicHandling::Retry)
                    .await
                    .expect("partition client"),
            );
        }

        let value = payload(cell.value_bytes);
        let batch: Vec<rskafka::record::Record> = (0..cell.batch)
            .map(|i| rskafka_record(&value, &format!("k{i}")))
            .collect();

        let start = Instant::now();
        for round in 0..(cell.records / cell.batch) {
            let partition = &partitions[round % partitions.len()];
            partition
                .produce(batch.clone(), Compression::NoCompression)
                .await
                .expect("produce");
        }
        start.elapsed()
    })
}

fn rskafka_consume(topic: &str, expect: usize) -> Duration {
    use rskafka::client::partition::UnknownTopicHandling;

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let client = rskafka_client(&runtime);

    runtime.block_on(async {
        let mut partitions = Vec::new();
        for partition in 0..PARTITIONS {
            partitions.push(
                client
                    .partition_client(topic.to_owned(), partition, UnknownTopicHandling::Retry)
                    .await
                    .expect("partition client"),
            );
        }

        let start = Instant::now();
        let mut offsets = vec![0i64; partitions.len()];
        let mut seen = 0;
        let mut polls = 0u64;
        while seen < expect {
            let mut got = 0;
            for (i, partition) in partitions.iter().enumerate() {
                polls += 1;
                let (records, _high) = partition
                    .fetch_records(offsets[i], 1..10_485_760, 100)
                    .await
                    .expect("fetch");
                if let Some(last) = records.last() {
                    offsets[i] = last.offset + 1;
                }
                got += records.len();
            }
            if got == 0 {
                break;
            }
            seen += got;
        }
        assert_eq!(seen, expect, "rskafka consumed {seen} of {expect}");
        if std::env::var("BARNABAS_DEBUG").is_ok() {
            eprintln!(
                "  rskafka: {polls} fetches, {:.0} records/fetch",
                seen as f64 / polls as f64
            );
        }
        start.elapsed()
    })
}

// ── offline microbenchmarks: decode & encode in isolation ────────────────────
//
// No broker, no sockets. One record batch in memory, so per-record codec and
// materialisation costs can be measured cleanly without broker or loopback noise.

fn make_protocol_records(count: usize, value: &Bytes) -> Vec<kafka_protocol::records::Record> {
    use kafka_protocol::records::{Record, TimestampType};

    (0..count)
        .map(|i| Record {
            transactional: false,
            control: false,
            partition_leader_epoch: 0,
            producer_id: 1,
            producer_epoch: 0,
            timestamp_type: TimestampType::Creation,
            offset: i as i64,
            sequence: i as i32,
            timestamp: 1_700_000_000_000,
            key: Some(Bytes::from(format!("k{i}"))),
            value: Some(value.clone()),
            headers: Default::default(),
        })
        .collect()
}

fn make_producer_records(count: usize, value: &Bytes) -> Vec<ProducerRecord> {
    (0..count)
        .map(|i| ProducerRecord::new(Some(Bytes::from(format!("k{i}"))), Some(value.clone())))
        .collect()
}

/// One record batch, encoded the way a broker or producer writes it.
fn encoded_batch_with(count: usize, value: &Bytes, compression: CompressionCodec) -> Bytes {
    use kafka_protocol::records::{RecordBatchEncoder, RecordEncodeOptions};

    let records = make_protocol_records(count, value);
    let mut buf = bytes::BytesMut::new();
    RecordBatchEncoder::encode(
        &mut buf,
        records.iter(),
        &RecordEncodeOptions {
            version: 2,
            compression,
        },
    )
    .expect("encode");
    buf.freeze()
}

fn time<T>(label: &str, iterations: usize, records: usize, mut f: impl FnMut() -> T) -> f64 {
    // One untimed pass, so the first-touch page faults and any lazy
    // initialisation are not charged to the measurement.
    let _ = f();

    let start = Instant::now();
    for _ in 0..iterations {
        std::hint::black_box(f());
    }
    let elapsed = start.elapsed();
    let per_record = elapsed.as_secs_f64() / (iterations * records) as f64;
    println!(
        "{label:<36} {:>9.1} ns/record   {:>12.0} records/s",
        per_record * 1e9,
        1.0 / per_record
    );
    per_record
}

fn time_with_mb<T>(
    label: &str,
    iterations: usize,
    records: usize,
    raw_batch_bytes: usize,
    mut f: impl FnMut() -> T,
) -> f64 {
    let _ = f();

    let start = Instant::now();
    for _ in 0..iterations {
        std::hint::black_box(f());
    }
    let elapsed = start.elapsed();
    let per_record = elapsed.as_secs_f64() / (iterations * records) as f64;
    let raw_mb_s = (iterations * raw_batch_bytes) as f64 / elapsed.as_secs_f64() / 1e6;
    println!(
        "{label:<36} {:>9.1} ns/record   {:>12.0} records/s   {:>8.1} MB/s",
        per_record * 1e9,
        1.0 / per_record,
        raw_mb_s
    );
    per_record
}

fn decode_cell() {
    const COUNT: usize = 1_000;
    const ITERATIONS: usize = 2_000;

    let value_128 = payload(128);
    let batch = encoded_batch_with(COUNT, &value_128, CompressionCodec::None);
    println!(
        "\ndecode in isolation: {COUNT} records x 128 B, {} B on the wire\n",
        batch.len()
    );

    // The floor: what the bytes cost to look at at all.
    time("crc32c over the batch", ITERATIONS, COUNT, || {
        crc32c::crc32c(&batch)
    });

    // Reference decoders.
    time("kafka-protocol -> Vec<Record>", ITERATIONS, COUNT, || {
        let mut cursor = batch.clone();
        kafka_protocol::records::RecordBatchDecoder::decode(&mut cursor).expect("decode")
    });
    time("rskafka -> RecordBatch", ITERATIONS, COUNT, || {
        use rskafka::protocol::traits::ReadType;
        let mut cursor = std::io::Cursor::new(batch.as_ref());
        rskafka::protocol::record::RecordBatch::read(&mut cursor).expect("decode")
    });

    // Production lean decoder in `barnabas-core`, with and without materialising values.
    time("barnabas_core::decode_lean", ITERATIONS, COUNT, || {
        barnabas_core::records::decode_lean(&batch)
            .expect("decode_lean")
            .expect("handled")
    });
    time(
        "  decode_lean + value_bytes (&[u8])",
        ITERATIONS,
        COUNT,
        || {
            let batches = barnabas_core::records::decode_lean(&batch)
                .expect("decode_lean")
                .expect("handled");
            let mut total = 0usize;
            for b in &batches {
                for r in &b.records {
                    if let Some(v) = b.value_bytes(r) {
                        total += v.len();
                        std::hint::black_box(v);
                    }
                }
            }
            total
        },
    );
    time(
        "  decode_lean + read values (Bytes)",
        ITERATIONS,
        COUNT,
        || {
            let batches = barnabas_core::records::decode_lean(&batch)
                .expect("decode_lean")
                .expect("handled");
            let mut total = 0usize;
            for b in &batches {
                for r in &b.records {
                    if let Some(v) = b.value(r) {
                        total += v.len();
                        std::hint::black_box(&v);
                    }
                }
            }
            total
        },
    );
    time(
        "  decode_lean + key+value (Bytes)",
        ITERATIONS,
        COUNT,
        || {
            let batches = barnabas_core::records::decode_lean(&batch)
                .expect("decode_lean")
                .expect("handled");
            let mut total = 0usize;
            for b in &batches {
                for r in &b.records {
                    if let Some(k) = b.key(r) {
                        total += k.len();
                        std::hint::black_box(&k);
                    }
                    if let Some(v) = b.value(r) {
                        total += v.len();
                        std::hint::black_box(&v);
                    }
                }
            }
            total
        },
    );

    // Suspect 1, isolated: refcounting a slice against copying the same bytes.
    let decoded = {
        let mut cursor = batch.clone();
        kafka_protocol::records::RecordBatchDecoder::decode(&mut cursor)
            .expect("decode")
            .records
    };
    time("  clone every key+value (Bytes)", ITERATIONS, COUNT, || {
        let mut sink = Vec::with_capacity(decoded.len());
        for record in &decoded {
            sink.push((record.key.clone(), record.value.clone()));
        }
        sink
    });
    time(
        "  copy every key+value (Vec<u8>)",
        ITERATIONS,
        COUNT,
        || {
            let mut sink = Vec::with_capacity(decoded.len());
            for record in &decoded {
                sink.push((
                    record.key.as_ref().map(|k| k.to_vec()),
                    record.value.as_ref().map(|v| v.to_vec()),
                ));
            }
            sink
        },
    );

    // Where the decode time actually goes (synthetic no-CRC parser baselines).
    time("lean: parse only, keep nothing", ITERATIONS, COUNT, || {
        lean::parse_only(&batch)
    });
    time(
        "lean: + 24-byte record (offsets)",
        ITERATIONS,
        COUNT,
        || lean::lean_offsets(&batch),
    );
    time("lean: + Bytes slices", ITERATIONS, COUNT, || {
        lean::lean_bytes(&batch)
    });

    // Suspect 2, isolated: moving the decoded records once.
    time("  move Vec<Record> once", ITERATIONS, COUNT, || {
        decoded.clone().into_iter().collect::<Vec<_>>()
    });

    // Compressed decode across all codecs on realistic 1 KiB mixed payload.
    const COMP_ITERS: usize = 100;
    let mixed = payload_mixed(1_024);
    let prod_mixed = make_producer_records(COUNT, &mixed);
    let mut lean_enc = barnabas_core::records::BatchEncoder::new();
    let raw_bytes = COUNT * 1_024;
    println!(
        "\ndecode compressed in isolation: {COUNT} records x 1 KiB mixed payload ({raw_bytes} B raw)\n"
    );
    for (codec, name) in [
        (CompressionCodec::None, "none"),
        (CompressionCodec::Gzip, "gzip"),
        (CompressionCodec::Snappy, "snappy"),
        (CompressionCodec::Lz4, "lz4"),
        (CompressionCodec::Zstd, "zstd"),
    ] {
        let wire_kp = encoded_batch_with(COUNT, &mixed, codec);
        let pct_kp = wire_kp.len() as f64 / raw_bytes as f64 * 100.0;
        let label_kp = format!(
            "decode_lean/kp [{name:<6} {:>7} B {pct_kp:>4.1}%]",
            wire_kp.len()
        );
        time_with_mb(&label_kp, COMP_ITERS, COUNT, raw_bytes, || {
            barnabas_core::records::decode_lean(&wire_kp)
                .expect("decode_lean")
                .expect("handled")
        });

        let wire_lean = lean_enc
            .encode_iter(
                prod_mixed
                    .iter()
                    .map(|r| barnabas_core::records::RecordInput {
                        key: r.key.as_deref(),
                        value: r.value.as_deref(),
                        timestamp: 1_700_000_000_000,
                        headers: &[],
                    }),
                barnabas_core::records::BatchMeta {
                    producer_id: 1,
                    producer_epoch: 0,
                    base_sequence: 0,
                    transactional: false,
                    compression: codec,
                },
            )
            .expect("BatchEncoder::encode_iter");
        let pct_lean = wire_lean.len() as f64 / raw_bytes as f64 * 100.0;
        let label_lean = format!(
            "decode_lean/be [{name:<6} {:>7} B {pct_lean:>4.1}%]",
            wire_lean.len()
        );
        time_with_mb(&label_lean, COMP_ITERS, COUNT, raw_bytes, || {
            barnabas_core::records::decode_lean(&wire_lean)
                .expect("decode_lean")
                .expect("handled")
        });
    }
}

/// Offline batch-encode microbenchmark: compares production
/// `barnabas_core::records::BatchEncoder` against the old `kafka-protocol`
/// `RecordBatchEncoder` path across plain 128 B batches and all 5 compression
/// codecs with zero broker or socket noise.
fn encode_cell() {
    use barnabas_core::records::{BatchEncoder, BatchMeta, RecordInput};
    use kafka_protocol::records::{Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType};

    const COUNT: usize = 1_000;
    const ITERATIONS: usize = 1_000;

    let value_128 = payload(128);
    let prod_records_128 = make_producer_records(COUNT, &value_128);
    let proto_records_128 = make_protocol_records(COUNT, &value_128);
    let encoded_128 = encoded_batch_with(COUNT, &value_128, CompressionCodec::None);
    let raw_128 = COUNT * 128;

    println!(
        "\nencode in isolation: {COUNT} records x 128 B, {} B on the wire\n",
        encoded_128.len()
    );

    // Pre-Phase 3 baseline: `Vec<Record>` + `kafka_protocol::RecordBatchEncoder`.
    let encode_kafka_protocol = |records: &[ProducerRecord], compression: CompressionCodec| {
        let now = 1_700_000_000_000i64;
        let encoded: Vec<Record> = records
            .iter()
            .enumerate()
            .map(|(i, r)| Record {
                transactional: false,
                control: false,
                partition_leader_epoch: 0,
                producer_id: 1,
                producer_epoch: 0,
                timestamp_type: TimestampType::Creation,
                offset: i as i64,
                sequence: i as i32,
                timestamp: r.timestamp.unwrap_or(now),
                key: r.key.clone(),
                value: r.value.clone(),
                headers: Default::default(),
            })
            .collect();
        let mut buf = bytes::BytesMut::new();
        RecordBatchEncoder::encode(
            &mut buf,
            encoded.iter(),
            &RecordEncodeOptions {
                version: 2,
                compression,
            },
        )
        .expect("encode");
        buf.freeze()
    };

    let mut batch_encoder = BatchEncoder::new();
    let encode_lean_batch =
        |enc: &mut BatchEncoder, records: &[ProducerRecord], compression: CompressionCodec| {
            let now = 1_700_000_000_000i64;
            enc.encode_iter(
                records.iter().map(|r| RecordInput {
                    key: r.key.as_deref(),
                    value: r.value.as_deref(),
                    timestamp: r.timestamp.unwrap_or(now),
                    headers: &[],
                }),
                BatchMeta {
                    producer_id: 1,
                    producer_epoch: 0,
                    base_sequence: 0,
                    transactional: false,
                    compression,
                },
            )
            .expect("BatchEncoder::encode_iter")
        };

    time_with_mb(
        "BatchEncoder::encode_iter (128B)",
        ITERATIONS,
        COUNT,
        raw_128,
        || {
            encode_lean_batch(
                &mut batch_encoder,
                &prod_records_128,
                CompressionCodec::None,
            )
        },
    );
    time_with_mb(
        "kafka-protocol full equiv (128B)",
        ITERATIONS,
        COUNT,
        raw_128,
        || encode_kafka_protocol(&prod_records_128, CompressionCodec::None),
    );
    time_with_mb(
        "  build Vec<Record> only",
        ITERATIONS,
        COUNT,
        raw_128,
        || {
            let now = 1_700_000_000_000i64;
            prod_records_128
                .iter()
                .enumerate()
                .map(|(i, r)| Record {
                    transactional: false,
                    control: false,
                    partition_leader_epoch: 0,
                    producer_id: 1,
                    producer_epoch: 0,
                    timestamp_type: TimestampType::Creation,
                    offset: i as i64,
                    sequence: i as i32,
                    timestamp: r.timestamp.unwrap_or(now),
                    key: r.key.clone(),
                    value: r.value.clone(),
                    headers: Default::default(),
                })
                .collect::<Vec<Record>>()
        },
    );
    time_with_mb(
        "  RecordBatchEncoder::encode only",
        ITERATIONS,
        COUNT,
        raw_128,
        || {
            let mut buf = bytes::BytesMut::new();
            RecordBatchEncoder::encode(
                &mut buf,
                proto_records_128.iter(),
                &RecordEncodeOptions {
                    version: 2,
                    compression: CompressionCodec::None,
                },
            )
            .expect("encode");
            buf.freeze()
        },
    );
    time_with_mb(
        "  crc32c over encoded batch (floor)",
        ITERATIONS,
        COUNT,
        raw_128,
        || crc32c::crc32c(&encoded_128),
    );

    // Compression codecs on realistic 1 KiB mixed payload.
    const COMP_ITERS: usize = 60;
    let mixed = payload_mixed(1_024);
    let prod_records_1k = make_producer_records(COUNT, &mixed);
    let raw_1k = COUNT * 1_024;
    println!(
        "\nencode compressed in isolation: {COUNT} records x 1 KiB mixed payload ({raw_1k} B raw)\n"
    );

    for (codec, name) in [
        (CompressionCodec::None, "none"),
        (CompressionCodec::Gzip, "gzip"),
        (CompressionCodec::Snappy, "snappy"),
        (CompressionCodec::Lz4, "lz4"),
        (CompressionCodec::Zstd, "zstd"),
    ] {
        let sample_lean = encode_lean_batch(&mut batch_encoder, &prod_records_1k, codec);
        let pct_lean = sample_lean.len() as f64 / raw_1k as f64 * 100.0;
        let lean_label = format!(
            "BatchEncoder [{name:<6} {:>7} B {pct_lean:>4.1}%]",
            sample_lean.len()
        );
        time_with_mb(&lean_label, COMP_ITERS, COUNT, raw_1k, || {
            encode_lean_batch(&mut batch_encoder, &prod_records_1k, codec)
        });

        let sample_kp = encode_kafka_protocol(&prod_records_1k, codec);
        let pct_kp = sample_kp.len() as f64 / raw_1k as f64 * 100.0;
        let kp_label = format!(
            "  kafka-proto [{name:<6} {:>7} B {pct_kp:>4.1}%]",
            sample_kp.len()
        );
        time_with_mb(&kp_label, COMP_ITERS, COUNT, raw_1k, || {
            encode_kafka_protocol(&prod_records_1k, codec)
        });
    }
}

/// A hand-written record-batch v2 reader, to find out **where the 66 ns go**.
mod lean {
    use bytes::Bytes;

    /// Zigzag LEB128, the encoding Kafka uses inside a record batch.
    #[inline]
    fn varint(buf: &[u8], pos: &mut usize) -> i64 {
        let mut raw: u64 = 0;
        let mut shift = 0;
        loop {
            let byte = buf[*pos];
            *pos += 1;
            raw |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                break;
            }
            shift += 7;
        }
        ((raw >> 1) as i64) ^ -((raw & 1) as i64)
    }

    /// Records start after the fixed 61-byte batch header.
    const HEADER: usize = 61;

    fn record_count(buf: &[u8]) -> usize {
        let bytes = [buf[57], buf[58], buf[59], buf[60]];
        i32::from_be_bytes(bytes).max(0) as usize
    }

    /// Walk every record, keep nothing.
    pub fn parse_only(buf: &[u8]) -> usize {
        let count = record_count(buf);
        let mut pos = HEADER;
        for _ in 0..count {
            let len = varint(buf, &mut pos) as usize;
            let end = pos + len;
            pos += 1; // attributes
            varint(buf, &mut pos); // timestamp delta
            varint(buf, &mut pos); // offset delta
            let key_len = varint(buf, &mut pos);
            if key_len > 0 {
                pos += key_len as usize;
            }
            let _value_len = varint(buf, &mut pos);
            pos = end;
        }
        count
    }

    /// 24 bytes per record: no refcounts, no copies, no fat struct.
    #[derive(Clone, Copy)]
    pub struct Slim {
        pub offset: i64,
        pub key: (u32, u32),
        pub value: (u32, u32),
    }

    pub fn lean_offsets(buf: &[u8]) -> Vec<Slim> {
        let count = record_count(buf);
        let base_offset = i64::from_be_bytes(buf[0..8].try_into().expect("8 bytes"));
        let mut out = Vec::with_capacity(count);
        let mut pos = HEADER;
        for _ in 0..count {
            let len = varint(buf, &mut pos) as usize;
            let end = pos + len;
            pos += 1;
            varint(buf, &mut pos);
            let offset_delta = varint(buf, &mut pos);
            let key_len = varint(buf, &mut pos);
            let key = if key_len > 0 {
                let at = (pos as u32, key_len as u32);
                pos += key_len as usize;
                at
            } else {
                (0, 0)
            };
            let value_len = varint(buf, &mut pos);
            let value = if value_len > 0 {
                (pos as u32, value_len as u32)
            } else {
                (0, 0)
            };
            out.push(Slim {
                offset: base_offset + offset_delta,
                key,
                value,
            });
            pos = end;
        }
        out
    }

    /// The same, but building refcounted slices as `kafka_protocol` does.
    pub fn lean_bytes(batch: &Bytes) -> Vec<(i64, Bytes, Bytes)> {
        let slim = lean_offsets(batch);
        slim.into_iter()
            .map(|r| {
                (
                    r.offset,
                    batch.slice(r.key.0 as usize..(r.key.0 + r.key.1) as usize),
                    batch.slice(r.value.0 as usize..(r.value.0 + r.value.1) as usize),
                )
            })
            .collect()
    }
}

fn main() {
    let rt_mode = RuntimeMode::from_env();
    let competitors = want_competitors();

    println!(
        "{PARTITIONS} partitions, acks=all, idempotent, RF 1, {} broker(s), runtime={}, competitors={}\n",
        brokers().len(),
        rt_mode.label(),
        if competitors { "on" } else { "off" }
    );

    if want("decode") {
        decode_cell();
    }

    if want("encode") {
        encode_cell();
    }

    if want("produce") {
        println!(
            "\nproduce throughput       glommio   glommio-1p        tokio     tokio-1p      rdkafka      rskafka  glom/tok"
        );
        let cells = [
            // Small batches first, because that is where an internal accumulator
            // earns its keep and where this client has none.
            Cell {
                batch: 1,
                value_bytes: 128,
                records: 5_000,
            },
            Cell {
                batch: 10,
                value_bytes: 128,
                records: 20_000,
            },
            Cell {
                batch: 100,
                value_bytes: 128,
                records: 100_000,
            },
            Cell {
                batch: 1_000,
                value_bytes: 128,
                records: 200_000,
            },
            Cell {
                batch: 1_000,
                value_bytes: 1_024,
                records: 200_000,
            },
            Cell {
                batch: 1_000,
                value_bytes: 8_192,
                records: 50_000,
            },
        ];
        for cell in &cells {
            // Kafka's default `max.message.bytes` is just over 1 MiB.
            let fits = cell.batch * cell.value_bytes <= 1_100_000;

            let glommio = if rt_mode.glommio() {
                let t = topic("kg");
                create_topic(&t);
                Some(cell.rate(barnabas_produce(RuntimeKind::Glommio, &t, cell)))
            } else {
                None
            };
            let glommio_1p = if rt_mode.glommio() && fits {
                let t = topic("og");
                create_topic(&t);
                Some(cell.rate(barnabas_produce_one_partition(
                    RuntimeKind::Glommio,
                    &t,
                    cell,
                )))
            } else {
                None
            };

            let tokio = if rt_mode.tokio() {
                let t = topic("kt");
                create_topic(&t);
                Some(cell.rate(barnabas_produce(RuntimeKind::Tokio, &t, cell)))
            } else {
                None
            };
            let tokio_1p = if rt_mode.tokio() && fits {
                let t = topic("ot");
                create_topic(&t);
                Some(cell.rate(barnabas_produce_one_partition(RuntimeKind::Tokio, &t, cell)))
            } else {
                None
            };

            let rdkafka = if competitors {
                let t = topic("r");
                create_topic(&t);
                Some(cell.rate(rdkafka_produce(&t, cell)))
            } else {
                None
            };

            let rskafka = if competitors && fits {
                let t = topic("s");
                create_topic(&t);
                Some(cell.rate(rskafka_produce(&t, cell)))
            } else {
                None
            };

            let best_ours = [glommio, glommio_1p, tokio, tokio_1p]
                .into_iter()
                .flatten()
                .fold(f64::NEG_INFINITY, f64::max);
            let slower = best_ours.is_finite()
                && (rdkafka.is_some_and(|r| best_ours < r)
                    || rskafka.is_some_and(|r| best_ours < r));
            let marker = if slower { "  <-- slower" } else { "" };

            println!(
                "batch {:>5}, {:>5} B {} {} {} {} {} {}  {}{marker}",
                cell.batch,
                cell.value_bytes,
                fmt_rate(glommio),
                fmt_rate(glommio_1p),
                fmt_rate(tokio),
                fmt_rate(tokio_1p),
                fmt_rate(rdkafka),
                fmt_rate(rskafka),
                fmt_ratio(glommio, tokio),
            );
        }
        println!("  RSS: {} KiB (peak {} KiB)", rss_kib(), peak_rss_kib());
    }

    if want("latency") {
        println!("\nproduce latency (1 record, 128 B)       glommio        tokio      rdkafka");
        let samples = 2_000;

        let mut glommio = if rt_mode.glommio() {
            let t = topic("klg");
            create_topic(&t);
            Some(barnabas_latency(RuntimeKind::Glommio, &t, samples, 128))
        } else {
            None
        };

        let mut tokio = if rt_mode.tokio() {
            let t = topic("klt");
            create_topic(&t);
            Some(barnabas_latency(RuntimeKind::Tokio, &t, samples, 128))
        } else {
            None
        };

        let mut rdkafka = if competitors {
            let t = topic("rl");
            create_topic(&t);
            Some(rdkafka_latency(&t, samples, 128))
        } else {
            None
        };

        for (label, p) in [("p50", 0.50), ("p99", 0.99), ("max", 1.0)] {
            let g = glommio.as_mut().map(|l| l.percentile(p));
            let tk = tokio.as_mut().map(|l| l.percentile(p));
            let r = rdkafka.as_mut().map(|l| l.percentile(p));
            let best = match (g, tk) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            let marker = if best.is_some() && r.is_some() && best > r {
                "  <-- slower"
            } else {
                ""
            };
            println!(
                "{label:<32} {} {} {}{marker}",
                fmt_ms(g),
                fmt_ms(tk),
                fmt_ms(r),
            );
        }
    }

    if want("cores") {
        println!(
            "\nproduce, N cores          glommio  glom/core  g-scale        tokio   tok/core  t-scale      rdkafka  glom/tok"
        );
        let cell = Cell {
            batch: 1_000,
            value_bytes: 128,
            records: 400_000,
        };
        let mut glommio_single = None;
        let mut tokio_single = None;
        for cores in [1usize, 2, 4, 8] {
            let glommio = if rt_mode.glommio() {
                let t = topic("mcg");
                create_topic(&t);
                let rate = cell.rate(barnabas_produce_many_cores_glommio(&t, cores, &cell));
                if cores == 1 {
                    glommio_single = Some(rate);
                }
                Some(rate)
            } else {
                None
            };

            let tokio = if rt_mode.tokio() {
                let t = topic("mct");
                create_topic(&t);
                let rate = cell.rate(barnabas_produce_many_cores_tokio(&t, cores, &cell));
                if cores == 1 {
                    tokio_single = Some(rate);
                }
                Some(rate)
            } else {
                None
            };

            let rdkafka = if competitors {
                let t = unique_topic("mr");
                create_topic(&t);
                Some(cell.rate(rdkafka_produce_many_clients(&t, cores, &cell)))
            } else {
                None
            };

            println!(
                "{cores:>2} cores             {} {:>10}  {} {} {:>10}  {} {}  {}",
                fmt_rate(glommio),
                glommio.map_or_else(|| "-".to_owned(), |r| format!("{:.0}", r / cores as f64)),
                fmt_ratio(glommio, glommio_single),
                fmt_rate(tokio),
                tokio.map_or_else(|| "-".to_owned(), |r| format!("{:.0}", r / cores as f64)),
                fmt_ratio(tokio, tokio_single),
                fmt_rate(rdkafka),
                fmt_ratio(glommio, tokio),
            );
        }
    }

    if want("consume") {
        println!(
            "\nconsume throughput (128 B)       glommio        tokio      rdkafka      rskafka  glom/tok"
        );
        let cell = Cell {
            batch: 1_000,
            value_bytes: 128,
            records: consume_records(),
        };

        let seed_rt = if rt_mode.glommio() {
            RuntimeKind::Glommio
        } else {
            RuntimeKind::Tokio
        };

        // Mode 1: original harness loop (`ConsumerRecords::len()` only, preserves PERF.md baseline).
        let glommio_len = if rt_mode.glommio() {
            let t = topic("kcg");
            create_topic(&t);
            barnabas_produce(seed_rt, &t, &cell);
            Some(cell.rate(barnabas_consume(
                RuntimeKind::Glommio,
                &t,
                cell.records,
                ConsumeMode::BatchLen,
            )))
        } else {
            None
        };
        let tokio_len = if rt_mode.tokio() {
            let t = topic("kct");
            create_topic(&t);
            barnabas_produce(seed_rt, &t, &cell);
            Some(cell.rate(barnabas_consume(
                RuntimeKind::Tokio,
                &t,
                cell.records,
                ConsumeMode::BatchLen,
            )))
        } else {
            None
        };

        let rdkafka_rate = if competitors {
            let t = topic("rc");
            create_topic(&t);
            rdkafka_produce(&t, &cell);
            Some(cell.rate(rdkafka_consume(&t, cell.records)))
        } else {
            None
        };
        let rskafka_rate = if competitors {
            let t = topic("sc");
            create_topic(&t);
            barnabas_produce(seed_rt, &t, &cell);
            Some(cell.rate(rskafka_consume(&t, cell.records)))
        } else {
            None
        };

        println!(
            "batch len (no value read)   {} {} {} {}  {}",
            fmt_rate(glommio_len),
            fmt_rate(tokio_len),
            fmt_rate(rdkafka_rate),
            fmt_rate(rskafka_rate),
            fmt_ratio(glommio_len, tokio_len),
        );

        // Mode 2: zero-refcount borrowed payload read (`group.iter()` + `rec.value_bytes()`).
        let glommio_slice = if rt_mode.glommio() {
            let t = topic("kbg");
            create_topic(&t);
            barnabas_produce(seed_rt, &t, &cell);
            Some(cell.rate(barnabas_consume(
                RuntimeKind::Glommio,
                &t,
                cell.records,
                ConsumeMode::ReadValueBytes,
            )))
        } else {
            None
        };
        let tokio_slice = if rt_mode.tokio() {
            let t = topic("kbt");
            create_topic(&t);
            barnabas_produce(seed_rt, &t, &cell);
            Some(cell.rate(barnabas_consume(
                RuntimeKind::Tokio,
                &t,
                cell.records,
                ConsumeMode::ReadValueBytes,
            )))
        } else {
            None
        };
        println!(
            "read values (&[u8], 0-ref)  {} {} {} {}  {}",
            fmt_rate(glommio_slice),
            fmt_rate(tokio_slice),
            fmt_rate(rdkafka_rate),
            fmt_rate(rskafka_rate),
            fmt_ratio(glommio_slice, tokio_slice),
        );

        // Mode 3: owned `Bytes` payload read (`group.iter()` + `rec.value()`).
        let glommio_val = if rt_mode.glommio() {
            let t = topic("kvg");
            create_topic(&t);
            barnabas_produce(seed_rt, &t, &cell);
            Some(cell.rate(barnabas_consume(
                RuntimeKind::Glommio,
                &t,
                cell.records,
                ConsumeMode::ReadValues,
            )))
        } else {
            None
        };
        let tokio_val = if rt_mode.tokio() {
            let t = topic("kvt");
            create_topic(&t);
            barnabas_produce(seed_rt, &t, &cell);
            Some(cell.rate(barnabas_consume(
                RuntimeKind::Tokio,
                &t,
                cell.records,
                ConsumeMode::ReadValues,
            )))
        } else {
            None
        };
        println!(
            "read every value (Bytes)    {} {} {} {}  {}",
            fmt_rate(glommio_val),
            fmt_rate(tokio_val),
            fmt_rate(rdkafka_rate),
            fmt_rate(rskafka_rate),
            fmt_ratio(glommio_val, tokio_val),
        );

        // Diagnostic: one consumer per partition.
        let glommio_pp = if rt_mode.glommio() {
            let t = topic("ppg");
            create_topic(&t);
            barnabas_produce(seed_rt, &t, &cell);
            Some(cell.rate(barnabas_consume_per_partition(
                RuntimeKind::Glommio,
                &t,
                cell.records,
            )))
        } else {
            None
        };
        let tokio_pp = if rt_mode.tokio() {
            let t = topic("ppt");
            create_topic(&t);
            barnabas_produce(seed_rt, &t, &cell);
            Some(cell.rate(barnabas_consume_per_partition(
                RuntimeKind::Tokio,
                &t,
                cell.records,
            )))
        } else {
            None
        };
        println!(
            "one consumer per partition  {} {} {} {}  {}",
            fmt_rate(glommio_pp),
            fmt_rate(tokio_pp),
            fmt_rate(None),
            fmt_rate(None),
            fmt_ratio(glommio_pp, tokio_pp),
        );
        println!("  RSS: {} KiB (peak {} KiB)", rss_kib(), peak_rss_kib());
    }

    if want("compression") {
        println!("\ncompression (1 KiB mixed)        glommio        tokio      rdkafka  glom/tok");
        let cell = Cell {
            batch: 1_000,
            value_bytes: 1_024,
            records: 200_000,
        };
        for (codec, name) in [
            (CompressionCodec::None, "none"),
            (CompressionCodec::Gzip, "gzip"),
            (CompressionCodec::Snappy, "snappy"),
            (CompressionCodec::Lz4, "lz4"),
            (CompressionCodec::Zstd, "zstd"),
        ] {
            let glommio = if rt_mode.glommio() {
                let t = topic("kzg");
                create_topic(&t);
                Some(cell.rate(barnabas_produce_compressed(
                    RuntimeKind::Glommio,
                    &t,
                    &cell,
                    codec,
                )))
            } else {
                None
            };

            let tokio = if rt_mode.tokio() {
                let t = topic("kzt");
                create_topic(&t);
                Some(cell.rate(barnabas_produce_compressed(
                    RuntimeKind::Tokio,
                    &t,
                    &cell,
                    codec,
                )))
            } else {
                None
            };

            let rdkafka = if competitors {
                let t = topic("rz");
                create_topic(&t);
                Some(cell.rate(rdkafka_produce_compressed(&t, &cell, name)))
            } else {
                None
            };

            let best = match (glommio, tokio) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (a, b) => a.or(b),
            };
            let marker = if best.is_some() && rdkafka.is_some() && best < rdkafka {
                "  <-- slower"
            } else {
                ""
            };
            println!(
                "{name:<27} {} {} {}  {}{marker}",
                fmt_rate(glommio),
                fmt_rate(tokio),
                fmt_rate(rdkafka),
                fmt_ratio(glommio, tokio),
            );
        }
    }

    if want("e2e") {
        println!("\nend-to-end latency (produce to consume, 128 B)");
        println!("             glommio   glom(nopf)        tokio    tok(nopf)      rdkafka");
        let samples = 500;

        let mut glommio = if rt_mode.glommio() {
            let t = topic("keg");
            create_topic(&t);
            Some(barnabas_end_to_end(
                RuntimeKind::Glommio,
                &t,
                samples,
                128,
                true,
            ))
        } else {
            None
        };
        let mut glommio_nopf = if rt_mode.glommio() {
            let t = topic("kng");
            create_topic(&t);
            Some(barnabas_end_to_end(
                RuntimeKind::Glommio,
                &t,
                samples,
                128,
                false,
            ))
        } else {
            None
        };

        let mut tokio = if rt_mode.tokio() {
            let t = topic("ket");
            create_topic(&t);
            Some(barnabas_end_to_end(
                RuntimeKind::Tokio,
                &t,
                samples,
                128,
                true,
            ))
        } else {
            None
        };
        let mut tokio_nopf = if rt_mode.tokio() {
            let t = topic("knt");
            create_topic(&t);
            Some(barnabas_end_to_end(
                RuntimeKind::Tokio,
                &t,
                samples,
                128,
                false,
            ))
        } else {
            None
        };

        let mut rdkafka = if competitors {
            let t = topic("re");
            create_topic(&t);
            Some(rdkafka_end_to_end(&t, samples, 128))
        } else {
            None
        };

        for (label, p) in [("p50", 0.50), ("p99", 0.99), ("max", 1.0)] {
            let g = glommio.as_mut().map(|l| l.percentile(p));
            let gn = glommio_nopf.as_mut().map(|l| l.percentile(p));
            let tk = tokio.as_mut().map(|l| l.percentile(p));
            let tkn = tokio_nopf.as_mut().map(|l| l.percentile(p));
            let r = rdkafka.as_mut().map(|l| l.percentile(p));
            let best = match (g, tk) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            let marker = if best.is_some() && r.is_some() && best > r {
                "  <-- slower"
            } else {
                ""
            };
            println!(
                "{label:<8} {} {} {} {} {}{marker}",
                fmt_ms(g),
                fmt_ms(gn),
                fmt_ms(tk),
                fmt_ms(tkn),
                fmt_ms(r),
            );
        }
    }

    if want("pipeline") {
        println!(
            "\nin-flight per connection         glommio   g-vs1        tokio   t-vs1  glom/tok"
        );
        // **One record per enqueue**, deeply queued.
        let one = Cell {
            batch: 1,
            value_bytes: 128,
            records: 200_000,
        };
        let mut g_one_base = None;
        let mut t_one_base = None;
        for window in [1usize, 100, 1_000] {
            let glommio = if rt_mode.glommio() {
                let t = topic("p1g");
                create_topic(&t);
                let rate = one.rate(barnabas_produce_pipelined(
                    RuntimeKind::Glommio,
                    &t,
                    &one,
                    barnabas_client::producer::DEFAULT_MAX_IN_FLIGHT,
                    window,
                ));
                if window == 1 {
                    g_one_base = Some(rate);
                }
                Some(rate)
            } else {
                None
            };
            let tokio = if rt_mode.tokio() {
                let t = topic("p1t");
                create_topic(&t);
                let rate = one.rate(barnabas_produce_pipelined(
                    RuntimeKind::Tokio,
                    &t,
                    &one,
                    barnabas_client::producer::DEFAULT_MAX_IN_FLIGHT,
                    window,
                ));
                if window == 1 {
                    t_one_base = Some(rate);
                }
                Some(rate)
            } else {
                None
            };
            println!(
                "1 rec/enqueue, win {:>5}    {} {} {} {}  {}",
                window,
                fmt_rate(glommio),
                fmt_ratio(glommio, g_one_base),
                fmt_rate(tokio),
                fmt_ratio(tokio, t_one_base),
                fmt_ratio(glommio, tokio),
            );
        }

        let cell = Cell {
            batch: 100,
            value_bytes: 128,
            records: 200_000,
        };
        let mut g_single = None;
        let mut t_single = None;
        for in_flight in [1usize, 2, 5] {
            let glommio = if rt_mode.glommio() {
                let t = topic("plg");
                create_topic(&t);
                let rate = cell.rate(barnabas_produce_pipelined(
                    RuntimeKind::Glommio,
                    &t,
                    &cell,
                    in_flight,
                    in_flight,
                ));
                if in_flight == 1 {
                    g_single = Some(rate);
                }
                Some(rate)
            } else {
                None
            };
            let tokio = if rt_mode.tokio() {
                let t = topic("plt");
                create_topic(&t);
                let rate = cell.rate(barnabas_produce_pipelined(
                    RuntimeKind::Tokio,
                    &t,
                    &cell,
                    in_flight,
                    in_flight,
                ));
                if in_flight == 1 {
                    t_single = Some(rate);
                }
                Some(rate)
            } else {
                None
            };
            println!(
                "batch 100, {:>2} in flight     {} {} {} {}  {}",
                in_flight,
                fmt_rate(glommio),
                fmt_ratio(glommio, g_single),
                fmt_rate(tokio),
                fmt_ratio(tokio, t_single),
                fmt_ratio(glommio, tokio),
            );
        }
    }

    if want("idle") {
        println!(
            "\nidle partitions (64, none busy)  glommio   g-vsF        tokio   t-vsF  glom/tok"
        );
        let idle_topic = topic("idle");
        create_topic_with(&idle_topic, 64);
        let polls = 2_000;

        let g_full = if rt_mode.glommio() {
            Some(
                polls as f64
                    / barnabas_idle_polls(RuntimeKind::Glommio, &idle_topic, 64, polls, false)
                        .as_secs_f64(),
            )
        } else {
            None
        };
        let g_inc = if rt_mode.glommio() {
            Some(
                polls as f64
                    / barnabas_idle_polls(RuntimeKind::Glommio, &idle_topic, 64, polls, true)
                        .as_secs_f64(),
            )
        } else {
            None
        };

        let t_full = if rt_mode.tokio() {
            Some(
                polls as f64
                    / barnabas_idle_polls(RuntimeKind::Tokio, &idle_topic, 64, polls, false)
                        .as_secs_f64(),
            )
        } else {
            None
        };
        let t_inc = if rt_mode.tokio() {
            Some(
                polls as f64
                    / barnabas_idle_polls(RuntimeKind::Tokio, &idle_topic, 64, polls, true)
                        .as_secs_f64(),
            )
        } else {
            None
        };

        println!(
            "full fetch                  {} {} {} {}  {}",
            fmt_rate(g_full),
            fmt_ratio(g_full, g_full),
            fmt_rate(t_full),
            fmt_ratio(t_full, t_full),
            fmt_ratio(g_full, t_full),
        );
        println!(
            "incremental (KIP-227)       {} {} {} {}  {}",
            fmt_rate(g_inc),
            fmt_ratio(g_inc, g_full),
            fmt_rate(t_inc),
            fmt_ratio(t_inc, t_full),
            fmt_ratio(g_inc, t_inc),
        );
    }

    // ── fetch_budget sweep ──────────────────────────────────────────────────
    if want("fetch_budget") {
        println!(
            "\nfetch_budget sweep (128 B, value_bytes)  glommio        tokio  glom/tok      VmRSS      VmHWM"
        );
        let cell = Cell {
            batch: 1_000,
            value_bytes: 128,
            records: consume_records(),
        };
        let seed_rt = if rt_mode.glommio() {
            RuntimeKind::Glommio
        } else {
            RuntimeKind::Tokio
        };
        let budgets_mib: Vec<i32> = std::env::var("BARNABAS_FETCH_BUDGET_MIB")
            .ok()
            .and_then(|s| {
                s.split(',')
                    .map(|p| p.trim().parse::<i32>().ok())
                    .collect::<Option<Vec<_>>>()
            })
            .unwrap_or_else(|| vec![4, 8, 16, 32, 64]);

        let sweep_topic = topic("fb");
        create_topic(&sweep_topic);
        barnabas_produce(seed_rt, &sweep_topic, &cell);

        for mib in budgets_mib {
            let bytes = mib * 1024 * 1024;
            let glommio = if rt_mode.glommio() {
                Some(cell.rate(barnabas_consume_with_budget(
                    RuntimeKind::Glommio,
                    &sweep_topic,
                    cell.records,
                    ConsumeMode::ReadValueBytes,
                    Some(bytes),
                )))
            } else {
                None
            };
            let tokio = if rt_mode.tokio() {
                Some(cell.rate(barnabas_consume_with_budget(
                    RuntimeKind::Tokio,
                    &sweep_topic,
                    cell.records,
                    ConsumeMode::ReadValueBytes,
                    Some(bytes),
                )))
            } else {
                None
            };
            println!(
                "max_response_bytes = {:>2} MiB   {} {}  {}  {:>6} KiB {:>6} KiB",
                mib,
                fmt_rate(glommio),
                fmt_rate(tokio),
                fmt_ratio(glommio, tokio),
                rss_kib(),
                peak_rss_kib(),
            );
        }
    }

    // ── soak ────────────────────────────────────────────────────────────────
    let soak_seconds = std::env::var("BARNABAS_SOAK_SECONDS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .or_else(|| explicitly_requested("soak").then_some(30));

    if let Some(seconds) = soak_seconds {
        println!("\nsustained produce ({seconds}s)");
        if rt_mode.glommio() {
            let soak_topic = topic("soakg");
            create_topic(&soak_topic);
            barnabas_soak(RuntimeKind::Glommio, &soak_topic, seconds);
        }
        if rt_mode.tokio() {
            let soak_topic = topic("soakt");
            create_topic(&soak_topic);
            barnabas_soak(RuntimeKind::Tokio, &soak_topic, seconds);
        }
    }
}
