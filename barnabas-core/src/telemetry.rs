//! Sans-IO KIP-714 Client Telemetry Metrics state, subscription filtering,
//! pure-Rust OpenTelemetry (OTLP) `MetricsData` protobuf encoding, and payload
//! compression.
//!
//! Zero external protobuf/codegen dependencies and zero IO: produces exact
//! `opentelemetry.proto.metrics.v1.MetricsData` wire bytes ready for
//! `PushTelemetryRequest.metrics`.

use std::collections::BTreeMap;
use std::io::Write as _;
use std::time::Duration;

use kafka_protocol::messages::GetTelemetrySubscriptionsResponse;
use uuid::Uuid;

use crate::{Error, Result};

/// Minimum sane `push_interval_ms` accepted from a broker (100 ms).
pub const MIN_PUSH_INTERVAL_MS: u64 = 100;
/// Maximum sane `push_interval_ms` accepted from a broker (1 hour).
pub const MAX_PUSH_INTERVAL_MS: u64 = 3_600_000;
/// Default client-side fallback `telemetry_max_bytes` (1 MiB) if the broker
/// advertises a non-positive value.
pub const DEFAULT_TELEMETRY_MAX_BYTES: usize = 1024 * 1024;

/// KIP-714 compression type identifiers matching Kafka `CompressionType`.
pub const TELEMETRY_COMPRESSION_NONE: i8 = 0;
pub const TELEMETRY_COMPRESSION_GZIP: i8 = 1;
pub const TELEMETRY_COMPRESSION_SNAPPY: i8 = 2;
pub const TELEMETRY_COMPRESSION_LZ4: i8 = 3;
pub const TELEMETRY_COMPRESSION_ZSTD: i8 = 4;

/// Measurement kind for a KIP-714 telemetry metric.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TelemetryMetricKind {
    /// Point-in-time gauge (OTLP `Metric.gauge`).
    Gauge(f64),
    /// Monotonic cumulative counter value (OTLP `Metric.sum`, `is_monotonic=true`).
    ///
    /// Callers always report the current monotonic cumulative total; when the
    /// broker subscription requests `delta_temporality = true`,
    /// [`TelemetryBatchState`] automatically computes the per-interval delta.
    Counter(f64),
}

/// One client telemetry metric sample to export via KIP-714 `PushTelemetry`.
#[derive(Debug, Clone, PartialEq)]
pub struct TelemetryMetric {
    /// Dot-delimited metric name (e.g. `"org.apache.kafka.producer.record.send.total"`).
    pub name: String,
    /// Optional human-readable description.
    pub description: String,
    /// Optional UCUM unit string (e.g. `"ms"`, `"By"`, `"{record}"`).
    pub unit: String,
    /// Metric kind and numeric value.
    pub kind: TelemetryMetricKind,
    /// Key-value data-point attributes (e.g. `topic`, `node_id`).
    pub attributes: BTreeMap<String, String>,
}

impl TelemetryMetric {
    /// Creates a gauge metric sample.
    #[must_use]
    pub fn gauge(name: impl Into<String>, value: f64) -> Self {
        Self {
            name: name.into(),
            description: String::new(),
            unit: String::new(),
            kind: TelemetryMetricKind::Gauge(value),
            attributes: BTreeMap::new(),
        }
    }

    /// Creates a monotonic counter metric sample (supply the cumulative total).
    #[must_use]
    pub fn counter(name: impl Into<String>, cumulative_total: f64) -> Self {
        Self {
            name: name.into(),
            description: String::new(),
            unit: String::new(),
            kind: TelemetryMetricKind::Counter(cumulative_total),
            attributes: BTreeMap::new(),
        }
    }

    /// Sets the metric description.
    #[must_use]
    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = description.into();
        self
    }

    /// Sets the metric unit.
    #[must_use]
    pub fn with_unit(mut self, unit: impl Into<String>) -> Self {
        self.unit = unit.into();
        self
    }

    /// Attaches a string attribute to this metric's data point.
    #[must_use]
    pub fn with_attribute(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.attributes.insert(key.into(), value.into());
        self
    }
}

/// Parsed broker telemetry subscription returned by `GetTelemetrySubscriptions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TelemetrySubscription {
    /// Broker-assigned unique client instance UUID (KIP-714 `clientInstanceId`).
    pub client_instance_id: Uuid,
    /// Broker subscription version identifier echoed back in `PushTelemetry`.
    pub subscription_id: i32,
    /// Compression codecs accepted by the broker (`0=None`, `1=Gzip`, `3=Lz4`, `4=Zstd`).
    pub accepted_compression_types: Vec<i8>,
    /// Requested push cadence (clamped to `[100ms, 1h]`).
    pub push_interval: Duration,
    /// Maximum compressed `PushTelemetryRequest.metrics` size in bytes.
    pub telemetry_max_bytes: usize,
    /// Whether monotonic sums should use `DELTA` (`true`) or `CUMULATIVE` (`false`).
    pub delta_temporality: bool,
    /// Metric name prefix patterns (`[]` = telemetry disabled, `["*"]` = all metrics).
    pub requested_metrics: Vec<String>,
}

impl TelemetrySubscription {
    /// Parses a wire `GetTelemetrySubscriptionsResponse` into a validated
    /// [`TelemetrySubscription`].
    #[must_use]
    pub fn from_response(resp: &GetTelemetrySubscriptionsResponse) -> Self {
        let interval_ms = u64::try_from(resp.push_interval_ms)
            .unwrap_or(60_000)
            .clamp(MIN_PUSH_INTERVAL_MS, MAX_PUSH_INTERVAL_MS);
        let max_bytes = usize::try_from(resp.telemetry_max_bytes)
            .ok()
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_TELEMETRY_MAX_BYTES);
        Self {
            client_instance_id: resp.client_instance_id,
            subscription_id: resp.subscription_id,
            accepted_compression_types: resp.accepted_compression_types.clone(),
            push_interval: Duration::from_millis(interval_ms),
            telemetry_max_bytes: max_bytes,
            delta_temporality: resp.delta_temporality,
            requested_metrics: resp
                .requested_metrics
                .iter()
                .map(|s| s.as_str().to_owned())
                .collect(),
        }
    }

    /// Returns `true` when the broker has requested at least one metric pattern.
    #[must_use]
    pub fn is_active(&self) -> bool {
        !self.requested_metrics.is_empty()
    }

    /// Returns `true` if `metric_name` matches any pattern in `requested_metrics`
    /// (`"*"` matches all metrics; otherwise prefix match per KIP-714).
    #[must_use]
    pub fn matches_metric(&self, metric_name: &str) -> bool {
        self.requested_metrics
            .iter()
            .any(|pattern| pattern == "*" || metric_name.starts_with(pattern.as_str()))
    }

    /// Selects the highest-priority supported compression type offered by the
    /// broker (`Zstd > Gzip > Lz4 > None`).
    #[must_use]
    pub fn preferred_compression(&self) -> i8 {
        for candidate in [
            TELEMETRY_COMPRESSION_ZSTD,
            TELEMETRY_COMPRESSION_GZIP,
            TELEMETRY_COMPRESSION_LZ4,
            TELEMETRY_COMPRESSION_NONE,
        ] {
            if self.accepted_compression_types.contains(&candidate) {
                return candidate;
            }
        }
        TELEMETRY_COMPRESSION_NONE
    }
}

/// Staged watermark snapshot returned by [`TelemetryBatchState::encode_batch`];
/// pass to [`TelemetryBatchState::commit`] once the broker acknowledges
/// `PushTelemetry` so failed/throttled pushes never lose counter deltas.
#[derive(Debug, Clone)]
pub struct TelemetryWatermark {
    pushed_unix_ns: u64,
    next_counters: BTreeMap<(String, BTreeMap<String, String>), f64>,
}

/// Tracks counter watermarks across push intervals for KIP-714 delta/cumulative
/// temporality and builds bounded, compressed OTLP `MetricsData` payloads.
#[derive(Debug, Clone)]
pub struct TelemetryBatchState {
    process_start_unix_ns: u64,
    last_push_unix_ns: u64,
    prev_counters: BTreeMap<(String, BTreeMap<String, String>), f64>,
}

impl TelemetryBatchState {
    /// Creates batch state anchored at `process_start_unix_ns`.
    #[must_use]
    pub fn new(process_start_unix_ns: u64) -> Self {
        Self {
            process_start_unix_ns,
            last_push_unix_ns: process_start_unix_ns,
            prev_counters: BTreeMap::new(),
        }
    }

    /// Commits a staged [`TelemetryWatermark`] after the broker acknowledges
    /// `PushTelemetry`.
    pub fn commit(&mut self, watermark: TelemetryWatermark) {
        self.last_push_unix_ns = watermark.pushed_unix_ns;
        for (k, v) in watermark.next_counters {
            self.prev_counters.insert(k, v);
        }
    }

    /// Filters `metrics` against `subscription`, converts counters according to
    /// `subscription.delta_temporality`, encodes OTLP `MetricsData`, compresses
    /// using `subscription.preferred_compression()`, and verifies the payload
    /// fits within `subscription.telemetry_max_bytes`.
    ///
    /// Does not mutate counter watermarks until [`Self::commit`] is called.
    /// Returns `Ok(None)` if no metrics match `subscription.requested_metrics`.
    ///
    /// # Errors
    /// [`Error::Codec`] if compression fails or the encoded payload exceeds
    /// `subscription.telemetry_max_bytes`.
    pub fn encode_batch(
        &self,
        subscription: &TelemetrySubscription,
        resource_attrs: &BTreeMap<String, String>,
        scope_version: &str,
        metrics: &[TelemetryMetric],
        now_unix_ns: u64,
    ) -> Result<Option<(i8, Vec<u8>, TelemetryWatermark)>> {
        let mut selected = Vec::new();
        let mut next_counters = BTreeMap::new();
        let start_ns = if subscription.delta_temporality {
            self.last_push_unix_ns
        } else {
            self.process_start_unix_ns
        };

        for m in metrics {
            if !subscription.matches_metric(&m.name) {
                continue;
            }
            let effective_kind = match m.kind {
                TelemetryMetricKind::Gauge(v) => TelemetryMetricKind::Gauge(v),
                TelemetryMetricKind::Counter(total) => {
                    let key = (m.name.clone(), m.attributes.clone());
                    let prev = self.prev_counters.get(&key).copied().unwrap_or(0.0);
                    next_counters.insert(key, total);
                    if subscription.delta_temporality {
                        let delta = if total >= prev { total - prev } else { total };
                        TelemetryMetricKind::Counter(delta)
                    } else {
                        TelemetryMetricKind::Counter(total)
                    }
                }
            };
            selected.push(TelemetryMetric {
                name: m.name.clone(),
                description: m.description.clone(),
                unit: m.unit.clone(),
                kind: effective_kind,
                attributes: m.attributes.clone(),
            });
        }

        if selected.is_empty() {
            return Ok(None);
        }

        let raw = encode_otlp_metrics_data(
            resource_attrs,
            scope_version,
            &selected,
            subscription.delta_temporality,
            start_ns,
            now_unix_ns,
        );
        let codec = subscription.preferred_compression();
        let payload = compress_telemetry(&raw, codec)?;
        if payload.len() > subscription.telemetry_max_bytes {
            return Err(Error::Codec(format!(
                "encoded KIP-714 telemetry payload ({} bytes) exceeds telemetry_max_bytes ({})",
                payload.len(),
                subscription.telemetry_max_bytes
            )));
        }
        Ok(Some((
            codec,
            payload,
            TelemetryWatermark {
                pushed_unix_ns: now_unix_ns,
                next_counters,
            },
        )))
    }
}

/// Encodes `metrics` as an OpenTelemetry `opentelemetry.proto.metrics.v1.MetricsData`
/// protobuf payload (pure Rust, zero codegen).
#[must_use]
pub fn encode_otlp_metrics_data(
    resource_attrs: &BTreeMap<String, String>,
    scope_version: &str,
    metrics: &[TelemetryMetric],
    delta_temporality: bool,
    start_time_unix_nano: u64,
    time_unix_nano: u64,
) -> Vec<u8> {
    let mut resource_buf = Vec::new();
    for (k, v) in resource_attrs {
        let kv = encode_key_value(k, v);
        pb_bytes(&mut resource_buf, 1, &kv);
    }

    let mut scope_buf = Vec::new();
    pb_str(&mut scope_buf, 1, "org.apache.kafka.clients");
    if !scope_version.is_empty() {
        pb_str(&mut scope_buf, 2, scope_version);
    }

    let mut scope_metrics_buf = Vec::new();
    pb_bytes(&mut scope_metrics_buf, 1, &scope_buf);

    for m in metrics {
        let mut dp = Vec::new();
        for (k, v) in &m.attributes {
            let kv = encode_key_value(k, v);
            pb_bytes(&mut dp, 7, &kv);
        }
        pb_fixed64(&mut dp, 2, start_time_unix_nano);
        pb_fixed64(&mut dp, 3, time_unix_nano);

        let mut metric_buf = Vec::new();
        pb_str(&mut metric_buf, 1, &m.name);
        if !m.description.is_empty() {
            pb_str(&mut metric_buf, 2, &m.description);
        }
        if !m.unit.is_empty() {
            pb_str(&mut metric_buf, 3, &m.unit);
        }

        match m.kind {
            TelemetryMetricKind::Gauge(val) => {
                pb_fixed64(&mut dp, 4, val.to_bits());
                let mut gauge = Vec::new();
                pb_bytes(&mut gauge, 1, &dp);
                pb_bytes(&mut metric_buf, 5, &gauge);
            }
            TelemetryMetricKind::Counter(val) => {
                pb_fixed64(&mut dp, 4, val.to_bits());
                let mut sum = Vec::new();
                pb_bytes(&mut sum, 1, &dp);
                // OTLP AggregationTemporality: 1 = DELTA, 2 = CUMULATIVE.
                pb_varint(&mut sum, 2, if delta_temporality { 1 } else { 2 });
                // is_monotonic = true.
                pb_varint(&mut sum, 3, 1);
                pb_bytes(&mut metric_buf, 7, &sum);
            }
        }
        pb_bytes(&mut scope_metrics_buf, 2, &metric_buf);
    }

    let mut resource_metrics_buf = Vec::new();
    pb_bytes(&mut resource_metrics_buf, 1, &resource_buf);
    pb_bytes(&mut resource_metrics_buf, 2, &scope_metrics_buf);

    let mut metrics_data = Vec::new();
    pb_bytes(&mut metrics_data, 1, &resource_metrics_buf);
    metrics_data
}

/// Compresses raw OTLP bytes using a KIP-714 `compression_type` identifier.
///
/// # Errors
/// [`Error::Codec`] if compression fails or `compression_type` is unsupported.
pub fn compress_telemetry(raw: &[u8], compression_type: i8) -> Result<Vec<u8>> {
    match compression_type {
        TELEMETRY_COMPRESSION_NONE => Ok(raw.to_vec()),
        TELEMETRY_COMPRESSION_GZIP => {
            let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            enc.write_all(raw)
                .map_err(|e| Error::Codec(format!("gzip telemetry compress: {e}")))?;
            enc.finish()
                .map_err(|e| Error::Codec(format!("gzip telemetry finish: {e}")))
        }
        TELEMETRY_COMPRESSION_LZ4 => {
            let mut enc = lz4::EncoderBuilder::new()
                .build(Vec::new())
                .map_err(|e| Error::Codec(format!("lz4 telemetry init: {e}")))?;
            enc.write_all(raw)
                .map_err(|e| Error::Codec(format!("lz4 telemetry compress: {e}")))?;
            let (out, res) = enc.finish();
            res.map_err(|e| Error::Codec(format!("lz4 telemetry finish: {e}")))?;
            Ok(out)
        }
        TELEMETRY_COMPRESSION_ZSTD => zstd::bulk::compress(raw, 3)
            .map_err(|e| Error::Codec(format!("zstd telemetry compress: {e}"))),
        other => Err(Error::Codec(format!(
            "unsupported KIP-714 telemetry compression_type {other}"
        ))),
    }
}

fn encode_key_value(key: &str, value: &str) -> Vec<u8> {
    let mut any_val = Vec::new();
    pb_str(&mut any_val, 1, value);
    let mut kv = Vec::new();
    pb_str(&mut kv, 1, key);
    pb_bytes(&mut kv, 2, &any_val);
    kv
}

fn pb_write_varint(out: &mut Vec<u8>, mut val: u64) {
    loop {
        let byte = (val & 0x7F) as u8;
        val >>= 7;
        if val == 0 {
            out.push(byte);
            break;
        }
        out.push(byte | 0x80);
    }
}

fn pb_tag(out: &mut Vec<u8>, field_number: u32, wire_type: u32) {
    pb_write_varint(out, u64::from((field_number << 3) | wire_type));
}

fn pb_varint(out: &mut Vec<u8>, field_number: u32, val: u64) {
    pb_tag(out, field_number, 0);
    pb_write_varint(out, val);
}

fn pb_fixed64(out: &mut Vec<u8>, field_number: u32, val: u64) {
    pb_tag(out, field_number, 1);
    out.extend_from_slice(&val.to_le_bytes());
}

fn pb_bytes(out: &mut Vec<u8>, field_number: u32, data: &[u8]) {
    pb_tag(out, field_number, 2);
    pb_write_varint(out, data.len() as u64);
    out.extend_from_slice(data);
}

fn pb_str(out: &mut Vec<u8>, field_number: u32, s: &str) {
    pb_bytes(out, field_number, s.as_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read as _;

    /// Minimal independent protobuf wire reader used to validate emitted OTLP bytes.
    fn decode_pb_fields(mut data: &[u8]) -> Vec<(u32, u32, Vec<u8>)> {
        let mut out = Vec::new();
        while !data.is_empty() {
            let tag = read_varint(&mut data).expect("tag");
            let field = (tag >> 3) as u32;
            let wt = (tag & 7) as u32;
            let val = match wt {
                0 => read_varint(&mut data).expect("varint").to_le_bytes().to_vec(),
                1 => {
                    let (h, t) = data.split_at(8);
                    data = t;
                    h.to_vec()
                }
                2 => {
                    let len = read_varint(&mut data).expect("len") as usize;
                    let (h, t) = data.split_at(len);
                    data = t;
                    h.to_vec()
                }
                other => panic!("unexpected wire type {other}"),
            };
            out.push((field, wt, val));
        }
        out
    }

    fn read_varint(data: &mut &[u8]) -> Option<u64> {
        let mut val = 0u64;
        let mut shift = 0u32;
        while let Some((&b, rest)) = data.split_first() {
            *data = rest;
            val |= u64::from(b & 0x7F) << shift;
            if (b & 0x80) == 0 {
                return Some(val);
            }
            shift += 7;
        }
        None
    }

    #[test]
    fn otlp_protobuf_encoding_matches_opentelemetry_metrics_v1_schema() {
        let mut res = BTreeMap::new();
        res.insert(String::from("client_id"), String::from("test-client"));
        let metrics = vec![
            TelemetryMetric::gauge("org.apache.kafka.consumer.records.lag.max", 42.5)
                .with_unit("{record}")
                .with_attribute("topic", "orders"),
            TelemetryMetric::counter("org.apache.kafka.producer.record.send.total", 100.0)
                .with_description("Total records sent"),
        ];

        let wire = encode_otlp_metrics_data(&res, "0.2.0", &metrics, true, 1000, 2000);
        let root = decode_pb_fields(&wire);
        assert_eq!(root.len(), 1);
        assert_eq!(root[0].0, 1); // MetricsData.resource_metrics

        let rm = decode_pb_fields(&root[0].2);
        assert_eq!(rm.len(), 2);
        assert_eq!(rm[0].0, 1); // Resource
        assert_eq!(rm[1].0, 2); // ScopeMetrics

        let sm = decode_pb_fields(&rm[1].2);
        assert_eq!(sm.len(), 3); // InstrumentationScope + 2 Metrics
        assert_eq!(sm[0].0, 1);
        assert_eq!(sm[1].0, 2); // Metric 1 (Gauge)
        assert_eq!(sm[2].0, 2); // Metric 2 (Sum)

        let m1 = decode_pb_fields(&sm[1].2);
        assert_eq!(
            std::str::from_utf8(&m1[0].2).unwrap(),
            "org.apache.kafka.consumer.records.lag.max"
        );
        assert_eq!(m1.last().unwrap().0, 5); // Gauge field 5

        let m2 = decode_pb_fields(&sm[2].2);
        assert_eq!(
            std::str::from_utf8(&m2[0].2).unwrap(),
            "org.apache.kafka.producer.record.send.total"
        );
        let sum_field = m2.last().unwrap();
        assert_eq!(sum_field.0, 7); // Sum field 7
        let sum_inner = decode_pb_fields(&sum_field.2);
        assert_eq!(sum_inner[1].0, 2); // aggregation_temporality
        assert_eq!(u64::from_le_bytes(sum_inner[1].2.clone().try_into().unwrap()), 1); // DELTA
        assert_eq!(sum_inner[2].0, 3); // is_monotonic
        assert_eq!(u64::from_le_bytes(sum_inner[2].2.clone().try_into().unwrap()), 1);
    }

    #[test]
    fn batch_state_computes_deltas_filters_prefixes_and_compresses_all_codecs() {
        let sub = TelemetrySubscription {
            client_instance_id: Uuid::from_u128(0x1122_3344_5566_4777_8899_aabb_ccdd_eeff),
            subscription_id: 7,
            accepted_compression_types: vec![
                TELEMETRY_COMPRESSION_GZIP,
                TELEMETRY_COMPRESSION_ZSTD,
            ],
            push_interval: Duration::from_secs(30),
            telemetry_max_bytes: 65_536,
            delta_temporality: true,
            requested_metrics: vec![String::from("org.apache.kafka.producer.")],
        };
        assert!(sub.is_active());
        assert_eq!(sub.preferred_compression(), TELEMETRY_COMPRESSION_ZSTD);
        assert!(sub.matches_metric("org.apache.kafka.producer.record.send.total"));
        assert!(!sub.matches_metric("org.apache.kafka.consumer.records.lag.max"));

        let mut state = TelemetryBatchState::new(1000);
        let attrs = BTreeMap::from([(String::from("client_id"), String::from("p1"))]);
        let m1 = vec![
            TelemetryMetric::counter("org.apache.kafka.producer.record.send.total", 10.0),
            TelemetryMetric::gauge("org.apache.kafka.consumer.records.lag.max", 99.0),
        ];
        let (codec1, bytes1, wm1) = state
            .encode_batch(&sub, &attrs, "0.2.0", &m1, 2000)
            .unwrap()
            .expect("matched metric");
        state.commit(wm1);
        assert_eq!(codec1, TELEMETRY_COMPRESSION_ZSTD);
        let raw1 = zstd::bulk::decompress(&bytes1, 65_536).expect("zstd decompress");
        assert!(!raw1.is_empty());

        let m2 = vec![TelemetryMetric::counter(
            "org.apache.kafka.producer.record.send.total",
            25.0,
        )];
        let (_, bytes2, wm2) = state
            .encode_batch(&sub, &attrs, "0.2.0", &m2, 3000)
            .unwrap()
            .expect("second delta push");
        state.commit(wm2);
        let raw2 = zstd::bulk::decompress(&bytes2, 65_536).expect("zstd decompress 2");
        // Verify delta = 25.0 - 10.0 = 15.0 appears as f64 LE in the encoded NumberDataPoint.
        let expected_bits = 15.0f64.to_bits().to_le_bytes();
        assert!(raw2.windows(8).any(|w| w == expected_bits));

        // Verify gzip and lz4 round-trip cleanly too.
        let gz = compress_telemetry(&raw2, TELEMETRY_COMPRESSION_GZIP).unwrap();
        let mut gz_dec = flate2::read::GzDecoder::new(gz.as_slice());
        let mut gz_out = Vec::new();
        gz_dec.read_to_end(&mut gz_out).unwrap();
        assert_eq!(gz_out, raw2);

        let lz = compress_telemetry(&raw2, TELEMETRY_COMPRESSION_LZ4).unwrap();
        let mut lz_dec = lz4::Decoder::new(lz.as_slice()).unwrap();
        let mut lz_out = Vec::new();
        lz_dec.read_to_end(&mut lz_out).unwrap();
        assert_eq!(lz_out, raw2);
    }
}
