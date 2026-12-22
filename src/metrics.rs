//! Stable client/worker metrics, with application-owned recording and export.
//!
//! Recorders must be fast and handle exporter errors locally. Panics are isolated
//! from SDK operations. Durations use a monotonic clock and seconds; observations
//! describe this process, not durable execution counts or billing units.
use crate::{
    refused_token, Client, Error, JsonPayloads, JsonRequestOptions, RequestProtocol, Result,
    WorkerPollOutcome,
};
use serde::{de::DeserializeOwned, Serialize};
use std::{
    collections::BTreeMap,
    fmt,
    panic::{catch_unwind, AssertUnwindSafe},
    sync::{
        atomic::{AtomicU16, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

#[cfg(feature = "metrics-prometheus")]
mod prometheus;
#[cfg(feature = "metrics-prometheus")]
pub use prometheus::PrometheusMetrics;

/// Exact core labels. Exporter resource labels are separate application policy.
pub type MetricTags = BTreeMap<String, String>;
pub const CLIENT_REQUESTS: &str = "durable_workflow_client_requests";
pub const CLIENT_REQUEST_DURATION_SECONDS: &str =
    "durable_workflow_client_request_duration_seconds";
pub const WORKER_POLLS: &str = "durable_workflow_worker_polls";
pub const WORKER_POLL_DURATION_SECONDS: &str = "durable_workflow_worker_poll_duration_seconds";
pub const WORKER_TASKS: &str = "durable_workflow_worker_tasks";
pub const WORKER_TASK_DURATION_SECONDS: &str = "durable_workflow_worker_task_duration_seconds";

/// Server-measured eligibility-to-claim delay, in seconds.
pub const WORKER_TASK_SCHEDULE_TO_START_SECONDS: &str =
    "durable_workflow_worker_task_schedule_to_start_seconds";

/// Pluggable, thread-safe recorder. Counter increments are counts; records are seconds.
pub trait MetricsRecorder: Send + Sync + 'static {
    fn increment(&self, name: &str, value: u64, tags: &MetricTags);
    fn record(&self, name: &str, value: f64, tags: &MetricTags);
}

/// Explicit no-op recorder; omission has the same behavior.
#[derive(Debug, Default)]
pub struct NoopMetrics;
impl MetricsRecorder for NoopMetrics {
    fn increment(&self, _: &str, _: u64, _: &MetricTags) {}
    fn record(&self, _: &str, _: f64, _: &MetricTags) {}
}

#[derive(Clone, Default)]
pub(super) struct Metrics(Option<Arc<dyn MetricsRecorder>>);
impl fmt::Debug for Metrics {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Metrics")
            .field("enabled", &self.0.is_some())
            .finish()
    }
}
impl Metrics {
    pub(super) fn new(recorder: Arc<dyn MetricsRecorder>) -> Self {
        Self(Some(recorder))
    }

    pub(super) fn ready_age(&self, kind: &str, queue: &str, age: Option<f64>) {
        let (Some(recorder), Some(age)) = (&self.0, age) else {
            return;
        };
        let tags = [
            ("task_kind".into(), kind.into()),
            ("task_queue".into(), queue.into()),
        ]
        .into();
        let _ = catch_unwind(AssertUnwindSafe(|| {
            recorder.record(WORKER_TASK_SCHEDULE_TO_START_SECONDS, age, &tags)
        }));
    }

    fn pair(&self, counter: &str, histogram: &str, tags: &MetricTags, elapsed: f64) {
        if let Some(recorder) = &self.0 {
            let _ = catch_unwind(AssertUnwindSafe(|| recorder.increment(counter, 1, tags)));
            let _ = catch_unwind(AssertUnwindSafe(|| {
                recorder.record(histogram, elapsed, tags)
            }));
        }
    }

    pub(super) fn worker(&self, task: bool, kind: &str, queue: &str) -> WorkerObservation {
        WorkerObservation {
            metrics: self.clone(),
            start: Instant::now(),
            task,
            tags: if self.0.is_some() {
                [
                    ("task_kind".into(), kind.into()),
                    ("task_queue".into(), queue.into()),
                    ("outcome".into(), "error".into()),
                ]
                .into()
            } else {
                MetricTags::new()
            },
        }
    }
}

// This is producer data, not a wall-clock estimate. Missing/invalid data is
// unavailable; in particular, never synthesize zero for an unsupported Server.
pub(super) fn ready_age_from_poll(wire: &crate::Value) -> Option<f64> {
    if wire["server_capabilities"]["claimed_task_ready_age"] != true {
        return None;
    }
    let milliseconds = wire["task"]["ready_age_ms"].as_u64()?;
    (milliseconds <= 9_007_199_254_740_991).then_some(milliseconds as f64 / 1000.0)
}

pub(super) struct WorkerObservation {
    metrics: Metrics,
    start: Instant,
    task: bool,
    tags: MetricTags,
}
impl WorkerObservation {
    pub(super) fn outcome(&mut self, value: &str) {
        if self.metrics.0.is_some() {
            self.tags.insert("outcome".into(), value.into());
        }
    }
    pub(super) fn poll<T>(
        &mut self,
        result: &Result<Option<T>>,
        classify: impl FnOnce(&T) -> WorkerPollOutcome,
    ) {
        let outcome = match result {
            Ok(Some(value)) => match classify(value) {
                WorkerPollOutcome::Task => "task",
                WorkerPollOutcome::Idle {
                    poll_status,
                    reason,
                }
                | WorkerPollOutcome::Stop {
                    poll_status,
                    reason,
                } if poll_status.as_deref() == Some("backpressure")
                    || reason.as_deref().is_some_and(|v| {
                        matches!(
                            v,
                            "backpressure"
                                | "worker_capacity_exhausted"
                                | "storage_capacity_exhausted"
                        )
                    }) =>
                {
                    "backpressure"
                }
                _ => "empty",
            },
            Ok(None) => "empty",
            Err(error) if crate::worker_poll_capacity_retry_after(error).is_some() => {
                "backpressure"
            }
            Err(_) => "error",
        };
        self.outcome(outcome);
    }
}
impl Drop for WorkerObservation {
    fn drop(&mut self) {
        let (counter, histogram) = if self.task {
            (WORKER_TASKS, WORKER_TASK_DURATION_SECONDS)
        } else {
            (WORKER_POLLS, WORKER_POLL_DURATION_SECONDS)
        };
        self.metrics.pair(
            counter,
            histogram,
            &self.tags,
            self.start.elapsed().as_secs_f64(),
        );
    }
}

pub(super) struct ClientObservation {
    refused_token: Option<(Arc<refused_token::RefusedToken>, &'static str)>,
    metrics: Metrics,
    start: Instant,
    status: AtomicU16,
    tags: MetricTags,
}
impl ClientObservation {
    pub(super) fn new(
        client: &Client,
        method: &reqwest::Method,
        path: &str,
        protocol: RequestProtocol,
    ) -> Self {
        let plane = match protocol {
            RequestProtocol::ControlPlane => "control",
            _ => "worker",
        };
        Self {
            refused_token: client
                .refused_token
                .as_ref()
                .filter(|_| plane == "worker")
                .map(|refused| (Arc::clone(refused), route(path))),
            metrics: client.metrics.clone(),
            start: Instant::now(),
            status: AtomicU16::new(0),
            tags: if client.metrics.0.is_some() {
                [
                    ("method".into(), method.as_str().into()),
                    ("route".into(), route(path).into()),
                    ("plane".into(), plane.into()),
                    ("status_code".into(), "none".into()),
                    ("outcome".into(), "pending".into()),
                ]
                .into()
            } else {
                MetricTags::new()
            },
        }
    }
    pub(super) fn status(&self, status: reqwest::StatusCode) {
        self.status.store(status.as_u16(), Ordering::Relaxed);
        if let Some((refused, route)) = &self.refused_token {
            refused.answered(route, status.as_u16());
        }
    }
    /// Whether any response to this request has arrived.
    fn responded(&self) -> bool {
        self.status.load(Ordering::Relaxed) != 0
    }
    pub(super) fn finish<T>(&mut self, result: &Result<T>) {
        if self.metrics.0.is_none() {
            return;
        }
        let outcome = match result {
            Ok(_) if self.status.load(Ordering::Relaxed) >= 400 => "http_error",
            Ok(_) => "ok",
            Err(Error::Http { .. }) => "http_error",
            Err(Error::Protocol(_)) => "bridge_rejected",
            Err(Error::Transport(_)) => "TransportError",
            Err(Error::Timeout) => "TimeoutError",
            Err(_) => "SdkError",
        };
        self.tags.insert("outcome".into(), outcome.into());
    }
}
impl Drop for ClientObservation {
    fn drop(&mut self) {
        if self.metrics.0.is_none() {
            return;
        }
        let status = self.status.load(Ordering::Relaxed);
        if status != 0 {
            self.tags.insert("status_code".into(), status.to_string());
        }
        self.metrics.pair(
            CLIENT_REQUESTS,
            CLIENT_REQUEST_DURATION_SECONDS,
            &self.tags,
            self.start.elapsed().as_secs_f64(),
        );
    }
}

impl Client {
    /// Replace this client's recorder. Clones and new workers inherit it.
    pub fn with_metrics_recorder(mut self, recorder: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics = Metrics::new(recorder);
        self
    }

    pub(super) async fn metrics_request<T: DeserializeOwned, B: Serialize + ?Sized>(
        &self,
        method: reqwest::Method,
        path: &str,
        protocol: RequestProtocol,
        body: Option<&B>,
        timeout: Duration,
        payloads: JsonPayloads,
    ) -> Result<T> {
        let mut observation = ClientObservation::new(self, &method, path, protocol);
        let options = JsonRequestOptions { timeout, payloads };
        let result = async {
            if !payloads.resolve {
                return Box::pin(self.send_json_with_timeout(
                    method,
                    path,
                    protocol,
                    body,
                    options,
                    &observation,
                ))
                .await;
            }
            let mut value: serde_json::Value = Box::pin(self.send_json_with_timeout(
                method,
                path,
                protocol,
                body,
                options,
                &observation,
            ))
            .await?;
            self.resolve_runtime_payloads(
                &mut value,
                path,
                self.worker_request_protocol(protocol)?,
            )
            .await?;
            Ok(serde_json::from_value(value)?)
        }
        .await;
        observation.finish(&result);
        result
    }

    pub(super) async fn metrics_poll_request<T: DeserializeOwned, B: Serialize + ?Sized>(
        &self,
        path: &str,
        protocol: RequestProtocol,
        body: &B,
        timeout: Duration,
        max_retries: usize,
        resolve: bool,
    ) -> Result<T> {
        let mut observation = ClientObservation::new(self, &reqwest::Method::POST, path, protocol);
        let options = JsonRequestOptions {
            timeout,
            payloads: JsonPayloads::DEFAULT,
        };
        // A validator worker's workflow poll also leases update-validation tasks.
        let multiplexed = self.multiplexed_workflow_poll_body(path, body)?;
        let abandoned = std::sync::atomic::AtomicBool::new(false);
        let result = async {
            let mut retries = 0;
            loop {
                let response = async {
                    let request = async {
                        match &multiplexed {
                            Some(multiplexed) => {
                                Box::pin(self.send_json_with_timeout(
                                    reqwest::Method::POST,
                                    path,
                                    protocol,
                                    Some(multiplexed),
                                    options,
                                    &observation,
                                ))
                                .await
                            }
                            None => {
                                Box::pin(self.send_json_with_timeout(
                                    reqwest::Method::POST,
                                    path,
                                    protocol,
                                    Some(body),
                                    options,
                                    &observation,
                                ))
                                .await
                            }
                        }
                    };
                    let Some(response) = self
                        .unless_worker_stopped(request, || observation.responded())
                        .await
                    else {
                        abandoned.store(true, Ordering::Relaxed);
                        return Ok(stopped_poll_response());
                    };
                    let mut value: serde_json::Value = response?;
                    if resolve {
                        self.resolve_runtime_payloads(
                            &mut value,
                            path,
                            self.worker_request_protocol(protocol)?,
                        )
                        .await?;
                    }
                    Ok(value)
                }
                .await;
                match response {
                    Err(Error::Transport(_)) if retries < max_retries => retries += 1,
                    response => {
                        let mut value = crate::worker_poll_response(response)?;
                        self.assert_protected_response_namespace(value.pointer("/task/namespace"))?;
                        if value.get("task").is_some_and(|task| !task.is_null()) {
                            if let Some(slot) = &self.worker_task_slot {
                                slot.claimed();
                            }
                        }
                        if multiplexed.is_some() {
                            self.park_update_validation_task(&mut value)?;
                        }
                        return Ok(serde_json::from_value(value)?);
                    }
                }
            }
        }
        .await;
        // An abandoned exchange stays a cancelled (`pending`) client request.
        if !abandoned.load(Ordering::Relaxed) {
            observation.finish(&result);
        }
        result
    }
}

impl Client {
    /// Run a worker long poll's HTTP exchange, abandoning it when the running
    /// worker is asked to stop before any response arrives.
    ///
    /// Until a response arrives the poll holds no task the worker could
    /// handle, so waiting out the rest of the long poll only delays shutdown.
    /// Once a response has started (`responded`), the exchange finishes as
    /// before: a task in it is handled under the usual drain rules, and a
    /// refusal keeps its stop-aware admission handling. If the Server leased a
    /// task to a response abandoned here, the worker's deregistration recovers
    /// the lease (the workflow task is redelivered; an activity attempt is
    /// settled as lost with `worker_deregistered` and retried under its
    /// policy), and an unrecovered lease expires. `run_once` and direct client
    /// polls are never abandoned.
    async fn unless_worker_stopped<F: std::future::Future>(
        &self,
        request: F,
        responded: impl Fn() -> bool,
    ) -> Option<F::Output> {
        let Some(admission) = &self.worker_storage_admission else {
            return Some(request.await);
        };
        if admission.stop.load(Ordering::SeqCst) {
            return None;
        }
        tokio::pin!(request);
        tokio::select! {
            biased;
            response = &mut request => return Some(response),
            _ = crate::wait_for_worker_stop(&admission.stop) => {}
        }
        if responded() {
            return Some(request.await);
        }
        None
    }
}

/// The empty poll a stopping worker reports in place of an abandoned long poll.
fn stopped_poll_response() -> serde_json::Value {
    serde_json::json!({"task": null, "poll_status": "empty"})
}

/// Reviewed templates only; unknown operations use a single bounded value.
fn route(path: &str) -> &'static str {
    let clean = path.split(['?', '#']).next().unwrap_or_default();
    ROUTES
        .iter()
        .copied()
        .find(|template| {
            let mut actual = clean.trim_matches('/').split('/');
            for expected in template.trim_matches('/').split('/') {
                let Some(segment) = actual.next() else {
                    return false;
                };
                if expected != segment && (!expected.starts_with('{') || segment.is_empty()) {
                    return false;
                }
            }
            actual.next().is_none()
        })
        .unwrap_or("unknown")
}

include!("metrics/routes.rs");

#[cfg(test)]
mod tests;

// A failed workflow command is a failed dispatch outcome, even when its failure receipt succeeds.
pub(super) fn workflow_task_outcome(
    decision: Option<&crate::WorkflowTaskDecision>,
) -> &'static str {
    match decision {
        Some(decision)
            if !decision.commands.iter().any(|command| {
                command.get("type").and_then(serde_json::Value::as_str) == Some("fail_workflow")
            }) =>
        {
            "completed"
        }
        _ => "failed",
    }
}
