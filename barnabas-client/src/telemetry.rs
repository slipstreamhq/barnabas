//! KIP-714 Client Telemetry Metrics (`GetTelemetrySubscriptions` API 71 +
//! `PushTelemetry` API 72) over [`crate::Cluster`].
//!
//! Works identically over any [`crate::Transport`] (`Glommio`, `GlommioTls`,
//! `Tokio`, `TokioTls`, or deterministic simulators) with zero Tokio or
//! protobuf-codegen dependencies.

use std::collections::BTreeMap;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use barnabas_core::telemetry::{
    TelemetryBatchState, TelemetryMetric, TelemetrySubscription,
};
use barnabas_core::{Disposition, ErrorCode};
use bytes::Bytes;
use kafka_protocol::messages::{
    ApiKey, GetTelemetrySubscriptionsRequest, GetTelemetrySubscriptionsResponse,
    PushTelemetryRequest, PushTelemetryResponse,
};
use uuid::Uuid;

use crate::{check, Cluster, Error, Result, Transport};

/// Outcome of a [`TelemetryReporter::push`] / [`TelemetryReporter::push_if_due`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TelemetryPushOutcome {
    /// Broker does not advertise KIP-714 telemetry APIs.
    Unsupported,
    /// Not due yet (`push_interval` has not elapsed).
    NotDue,
    /// Broker subscription is inactive (`requested_metrics` empty) or no
    /// supplied metrics matched the broker's prefix filters.
    Skipped,
    /// Compressed OTLP payload was pushed and accepted (`error_code == 0`).
    Pushed {
        /// Kafka `compression_type` used (`0=None`, `1=Gzip`, `3=Lz4`, `4=Zstd`).
        compression_type: i8,
        /// Compressed wire payload length in bytes.
        bytes_sent: usize,
    },
    /// Broker returned `THROTTLING_QUOTA_EXCEEDED (89)`; reporter backed off
    /// for the broker-supplied `throttle_time_ms`.
    Throttled {
        /// Throttle backoff duration reported by the broker.
        throttle: Duration,
    },
}

/// Stateful KIP-714 client telemetry reporter.
///
/// Tracks the broker-assigned `client_instance_id` (UUID v4), active
/// [`TelemetrySubscription`], push cadence (`push_interval`), counter watermarks
/// for `delta_temporality`, automatic re-subscription on
/// `UNKNOWN_SUBSCRIPTION_ID (117)`, and final `terminating = true` flush.
#[derive(Debug, Clone)]
pub struct TelemetryReporter {
    client_instance_id: Uuid,
    subscription: Option<TelemetrySubscription>,
    resource_attrs: BTreeMap<String, String>,
    batch_state: TelemetryBatchState,
    next_push_at: Option<Instant>,
    pushes: usize,
}

impl TelemetryReporter {
    /// Creates a new [`TelemetryReporter`] for `client_id`.
    #[must_use]
    pub fn new(client_id: impl Into<String>) -> Self {
        let mut resource_attrs = BTreeMap::new();
        resource_attrs.insert(String::from("client_id"), client_id.into());
        resource_attrs.insert(String::from("client_software_name"), String::from("barnabas"));
        resource_attrs.insert(
            String::from("client_software_version"),
            String::from(env!("CARGO_PKG_VERSION")),
        );
        Self {
            client_instance_id: Uuid::nil(),
            subscription: None,
            resource_attrs,
            batch_state: TelemetryBatchState::new(now_unix_ns()),
            next_push_at: None,
            pushes: 0,
        }
    }

    /// Attaches an extra OpenTelemetry `Resource` attribute (e.g. `service.name`,
    /// `service.instance.id`, `deployment.environment`).
    #[must_use]
    pub fn with_resource_attribute(
        mut self,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        self.resource_attrs.insert(key.into(), value.into());
        self
    }

    /// Returns the broker-assigned `client_instance_id` once fetched, or `None`
    /// before the first `GetTelemetrySubscriptions` call.
    #[must_use]
    pub fn client_instance_id(&self) -> Option<Uuid> {
        (!self.client_instance_id.is_nil()).then_some(self.client_instance_id)
    }

    /// Returns the currently cached broker subscription, if any.
    #[must_use]
    pub fn subscription(&self) -> Option<&TelemetrySubscription> {
        self.subscription.as_ref()
    }

    /// Total number of accepted `PushTelemetry` calls performed by this reporter.
    #[must_use]
    pub fn push_count(&self) -> usize {
        self.pushes
    }

    /// Fetches or refreshes the broker telemetry subscription via
    /// `GetTelemetrySubscriptions` (API 71 v0).
    ///
    /// # Errors
    /// If the broker is unreachable or returns a non-zero error code.
    pub async fn sync_subscription<T: Transport>(
        &mut self,
        cluster: &mut Cluster<T>,
    ) -> Result<TelemetrySubscription> {
        let resp = cluster
            .get_telemetry_subscriptions(self.client_instance_id)
            .await?;
        check("GetTelemetrySubscriptions", resp.error_code)?;
        let sub = TelemetrySubscription::from_response(&resp);
        if !sub.client_instance_id.is_nil() {
            self.client_instance_id = sub.client_instance_id;
            self.resource_attrs.insert(
                String::from("client_instance_id"),
                sub.client_instance_id.to_string(),
            );
        }
        self.subscription = Some(sub.clone());
        Ok(sub)
    }

    /// Pushes `metrics` immediately if the broker has an active subscription
    /// (fetching the initial subscription first if not yet synced).
    ///
    /// Automatically handles `UNKNOWN_SUBSCRIPTION_ID (117)` by refreshing the
    /// subscription once and retrying the push with the updated subscription ID
    /// and codec/temporality settings.
    ///
    /// # Errors
    /// If `GetTelemetrySubscriptions`, OTLP encoding/compression (`telemetry_max_bytes`),
    /// or `PushTelemetry` fails with a non-recoverable error.
    pub async fn push<T: Transport>(
        &mut self,
        cluster: &mut Cluster<T>,
        metrics: &[TelemetryMetric],
        terminating: bool,
    ) -> Result<TelemetryPushOutcome> {
        if !cluster.supports_telemetry() {
            return Ok(TelemetryPushOutcome::Unsupported);
        }
        if self.subscription.is_none() {
            let _ = self.sync_subscription(cluster).await?;
        }

        for attempt in 0..2 {
            let sub = self
                .subscription
                .clone()
                .expect("subscription populated above");
            if !sub.is_active() {
                self.next_push_at = Some(Instant::now() + sub.push_interval);
                return Ok(TelemetryPushOutcome::Skipped);
            }

            let Some((compression_type, payload, watermark)) = self.batch_state.encode_batch(
                &sub,
                &self.resource_attrs,
                env!("CARGO_PKG_VERSION"),
                metrics,
                now_unix_ns(),
            )?
            else {
                self.next_push_at = Some(Instant::now() + sub.push_interval);
                return Ok(TelemetryPushOutcome::Skipped);
            };

            let bytes_sent = payload.len();
            let mut req = PushTelemetryRequest::default();
            req.client_instance_id = self.client_instance_id;
            req.subscription_id = sub.subscription_id;
            req.terminating = terminating;
            req.compression_type = compression_type;
            req.metrics = Bytes::from(payload);

            let resp = cluster.push_telemetry(&req).await?;
            let code = ErrorCode(resp.error_code);
            if code.is_ok() {
                self.batch_state.commit(watermark);
                self.pushes += 1;
                self.next_push_at = Some(Instant::now() + sub.push_interval);
                return Ok(TelemetryPushOutcome::Pushed {
                    compression_type,
                    bytes_sent,
                });
            }
            if code == ErrorCode::UNKNOWN_SUBSCRIPTION_ID && attempt == 0 && !terminating {
                let _ = self.sync_subscription(cluster).await?;
                continue;
            }
            if code == ErrorCode::THROTTLING_QUOTA_EXCEEDED {
                let throttle_ms = u64::try_from(resp.throttle_time_ms)
                    .unwrap_or(1000)
                    .max(100);
                let throttle = Duration::from_millis(throttle_ms);
                self.next_push_at = Some(Instant::now() + throttle.max(sub.push_interval));
                return Ok(TelemetryPushOutcome::Throttled { throttle });
            }
            return Err(Error::Broker {
                op: "PushTelemetry",
                code: resp.error_code,
                disposition: if code == ErrorCode::TELEMETRY_TOO_LARGE {
                    Disposition::Fatal
                } else {
                    code.disposition()
                },
            });
        }

        Err(Error::Broker {
            op: "PushTelemetry",
            code: ErrorCode::UNKNOWN_SUBSCRIPTION_ID.0,
            disposition: Disposition::Fatal,
        })
    }

    /// Pushes `metrics` only when the broker-requested `push_interval` has
    /// elapsed (or on the very first call). Safe to invoke periodically from a
    /// Glommio timer loop or consumer poll loop.
    ///
    /// # Errors
    /// Propagates errors from [`Self::push`].
    pub async fn push_if_due<T: Transport>(
        &mut self,
        cluster: &mut Cluster<T>,
        metrics: &[TelemetryMetric],
    ) -> Result<TelemetryPushOutcome> {
        if let Some(due) = self.next_push_at {
            if Instant::now() < due {
                return Ok(TelemetryPushOutcome::NotDue);
            }
        }
        // When subscription was previously inactive, re-poll GetTelemetrySubscriptions
        // once the push_interval elapses so newly activated broker policies take effect.
        if self.subscription.as_ref().is_some_and(|s| !s.is_active()) {
            let _ = self.sync_subscription(cluster).await?;
        }
        self.push(cluster, metrics, false).await
    }

    /// Sends the final KIP-714 `terminating = true` telemetry batch before
    /// closing the client.
    ///
    /// # Errors
    /// Propagates errors from [`Self::push`].
    pub async fn terminate<T: Transport>(
        &mut self,
        cluster: &mut Cluster<T>,
        metrics: &[TelemetryMetric],
    ) -> Result<TelemetryPushOutcome> {
        self.push(cluster, metrics, true).await
    }
}

pub(crate) async fn call_get_telemetry_subscriptions<T: Transport>(
    cluster: &mut Cluster<T>,
    client_instance_id: Uuid,
) -> Result<GetTelemetrySubscriptionsResponse> {
    let mut req = GetTelemetrySubscriptionsRequest::default();
    req.client_instance_id = client_instance_id;
    let (_, resp): (i16, GetTelemetrySubscriptionsResponse) = cluster
        .call_any_negotiated(ApiKey::GetTelemetrySubscriptions, 0, |_| req.clone())
        .await?;
    Ok(resp)
}

pub(crate) async fn call_push_telemetry<T: Transport>(
    cluster: &mut Cluster<T>,
    req: &PushTelemetryRequest,
) -> Result<PushTelemetryResponse> {
    let (_, resp): (i16, PushTelemetryResponse) = cluster
        .call_any_negotiated(ApiKey::PushTelemetry, 0, |_| req.clone())
        .await?;
    Ok(resp)
}

fn now_unix_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}
