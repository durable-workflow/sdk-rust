//! Native's optional split between reserving and starting an activity.

use crate::{percent_encode_path_segment, Client, Error, RequestProtocol, Result, Worker};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

pub(super) const CAPABILITY: &str = "activity_delivery_release_v1";

/// The incarnation that advertised and acknowledged activity admission.
#[derive(Clone)]
pub(super) struct Registration(String);

impl Registration {
    pub(super) fn confirmed(
        receipt: &Value,
        worker: &str,
        namespace: &str,
        queue: &str,
    ) -> Result<Option<Self>> {
        let token = receipt["registration_token"].as_str().filter(|token| {
            token.len() == 32
                && token
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        });
        match token {
            Some(token)
                if receipt["registered"] == true
                    && receipt["worker_id"].as_str() == Some(worker)
                    && receipt["namespace"].as_str() == Some(namespace)
                    && receipt["task_queue"].as_str() == Some(queue) =>
            {
                Ok(Some(Self(token.to_owned())))
            }
            _ => Err(Error::WorkerLoop(
                "invalid activity delivery registration receipt".into(),
            )),
        }
    }
}

pub(super) fn required(wire: &Value) -> bool {
    wire["task"]["admission_required"] == true
}

struct Delivery<'a> {
    task_id: &'a str,
    attempt_id: &'a str,
    lease_owner: &'a str,
    attempt: u64,
    task: &'a Value,
}

impl<'a> Delivery<'a> {
    fn from_wire(task: &'a Value, worker: &'a str) -> Result<Self> {
        let text = |field: &str| task[field].as_str().filter(|value| !value.is_empty());
        match (
            text("task_id"),
            text("activity_attempt_id"),
            text("lease_owner"),
            task["attempt_number"].as_u64(),
        ) {
            (Some(task_id), Some(attempt_id), Some(owner), Some(attempt))
                if owner == worker && attempt > 0 =>
            {
                Ok(Self {
                    task_id,
                    attempt_id,
                    lease_owner: owner,
                    attempt,
                    task,
                })
            }
            _ => Err(Error::WorkerLoop(
                "invalid provisional activity delivery".into(),
            )),
        }
    }

    async fn settle(
        &self,
        client: &Client,
        registration: &Registration,
        release: bool,
        deadline: tokio::time::Instant,
        stop: Option<&AtomicBool>,
    ) -> Result<Value> {
        let (operation, outcome) = if release {
            ("release", "released")
        } else {
            ("admit", "admitted")
        };
        let path = format!(
            "/worker/activity-tasks/{}/{operation}",
            percent_encode_path_segment(self.task_id)
        );
        let body = json!({
            "activity_attempt_id": self.attempt_id,
            "lease_owner": self.lease_owner,
            "registration_token": registration.0,
        });
        // Repeat an ambiguous acknowledgement with the same reservation and
        // incarnation until the reservation ends: the Server may have started
        // the attempt already, so giving up early would cost the attempt. A
        // stopping worker tries twice, to recover the disposition of an admit
        // request in flight through the normal drain window.
        let mut attempt = 0;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(abandoned());
            }
            let result = client
                .request_json_unresolved_with_timeout::<Value, _>(
                    reqwest::Method::POST,
                    &path,
                    RequestProtocol::DefaultWorker,
                    Some(&body),
                    remaining.min(Duration::from_secs(10)),
                )
                .await;
            match result {
                Ok(receipt)
                    if receipt["outcome"].as_str() == Some(outcome)
                        && receipt["task_id"].as_str() == Some(self.task_id)
                        && receipt["activity_attempt_id"].as_str() == Some(self.attempt_id)
                        && receipt["lease_owner"].as_str() == Some(self.lease_owner) =>
                {
                    return Ok(receipt);
                }
                Ok(_) => {
                    return Err(Error::WorkerLoop(
                        "invalid activity delivery receipt".into(),
                    ))
                }
                Err(Error::Http { status, body }) if status == reqwest::StatusCode::CONFLICT => {
                    if !release {
                        self.log_refused_start(&body);
                    }
                    return Err(abandoned());
                }
                Err(error)
                    if (attempt == 0 || !stop.is_some_and(|stop| stop.load(Ordering::SeqCst)))
                        && (crate::worker_operation_is_retryable(&error)
                            || client.outlasts(&error)) =>
                {
                    attempt += 1;
                    tokio::time::sleep(crate::worker_outage_delay(attempt).min(remaining)).await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// The function of this activity never runs, so the log says why.
    fn log_refused_start(&self, body: &str) {
        let answer: Value = serde_json::from_str(body).unwrap_or_default();
        tracing::warn!(
            target: "durable_workflow::worker",
            worker_id = %self.lease_owner,
            activity_type = self.task["activity_type"].as_str(),
            workflow_id = self.task["workflow_id"].as_str(),
            run_id = self.task["run_id"].as_str(),
            task_id = %self.task_id,
            activity_attempt_id = %self.attempt_id,
            reason = answer["reason"].as_str().unwrap_or("none given"),
            "the Server refused the start of an activity; this attempt doesn't run"
        );
    }
}

fn abandoned() -> Error {
    Error::ActivityExecutionAbandoned("the provisional activity delivery ended".into())
}

impl Worker {
    /// The incarnation that has to admit this delivery, if it needs admission.
    pub(super) fn activity_delivery_incarnation(
        &self,
        wire: &Value,
    ) -> Result<Option<Registration>> {
        if !required(wire) {
            return Ok(None);
        }
        self.activity_delivery_registration
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?
            .clone()
            .ok_or_else(|| {
                Error::WorkerLoop("activity delivery has no registered incarnation".into())
            })
            .map(Some)
    }

    pub(super) async fn settle_activity_delivery(
        &self,
        wire: &mut Value,
        times: crate::PollTimes,
        registration: &Registration,
    ) -> Result<()> {
        let delivery = Delivery::from_wire(&wire["task"], &self.worker_id)?;
        let deadline = crate::poll_lease_deadline(wire, times.arrived)
            .ok_or_else(|| Error::WorkerLoop("invalid provisional activity deadline".into()))?;
        let release = self
            .run_stop
            .as_ref()
            .is_some_and(|stop| stop.load(Ordering::SeqCst));
        let receipt = delivery
            .settle(
                &self.client,
                registration,
                release,
                deadline,
                self.run_stop.as_deref(),
            )
            .await?;
        let arrived = tokio::time::Instant::now();
        if release {
            return Err(abandoned());
        }
        if receipt["attempt_number"].as_u64() != Some(delivery.attempt)
            || receipt["lease_expires_at"]
                .as_str()
                .and_then(crate::wire_time::parse_instant)
                .is_none()
            || !receipt["deadlines"].is_object()
        {
            return Err(Error::WorkerLoop("invalid activity admission grant".into()));
        }
        let admitted_by = admitted_by(wire, &receipt, times.sent, arrived)?;
        wire[ADMITTED_BY] = json!(crate::wire_time::format_micros(admitted_by));
        wire["task"]["lease_expires_at"] = receipt["lease_expires_at"].clone();
        wire["task"]["deadlines"] = receipt["deadlines"].clone();
        Ok(())
    }
}

/// The SDK-local claim field holding a Server time no earlier than admission.
/// Admission starts a fresh heartbeat interval, so that interval is measured
/// from this bound rather than from the earlier poll's `server_time`.
pub(crate) const ADMITTED_BY: &str = "sdk_activity_admitted_by";

/// A receipt's own `server_time` was stamped at or after admission. Otherwise
/// the poll's `server_time`, which was stamped after the poll request was
/// sent, advanced by the local time until the receipt arrived, is no earlier
/// than the Server's clock on arrival. Rounded up to the claim's six digits.
fn admitted_by(
    wire: &Value,
    receipt: &Value,
    requested: tokio::time::Instant,
    arrived: tokio::time::Instant,
) -> Result<crate::wire_time::Timestamp> {
    let parse = |value: &Value| value.as_str().and_then(crate::wire_time::parse_instant);
    let invalid = || Error::WorkerLoop("invalid provisional activity server time".into());
    let bound = match parse(&receipt["server_time"]) {
        Some(server_time) => server_time,
        None => {
            let polled = parse(&wire["server_time"]).ok_or_else(invalid)?;
            let elapsed =
                jiff::SignedDuration::try_from(arrived.saturating_duration_since(requested))
                    .map_err(|_| invalid())?;
            polled.checked_add(elapsed).map_err(|_| invalid())?
        }
    };
    bound
        .checked_add(jiff::SignedDuration::from_nanos(999))
        .map_err(|_| invalid())
}

#[cfg(test)]
mod admitted_by_tests {
    use super::*;
    use std::time::Duration;

    fn at(text: &str) -> crate::wire_time::Timestamp {
        crate::wire_time::parse_instant(text).unwrap()
    }

    fn micros(value: crate::wire_time::Timestamp) -> String {
        crate::wire_time::format_micros(value)
    }

    #[test]
    fn advances_the_poll_time_to_receipt_arrival_without_a_receipt_time() {
        let requested = tokio::time::Instant::now();
        let arrived = requested + Duration::from_millis(250);
        let wire = json!({"server_time":"2026-12-09T02:15:42.000000Z"});
        let bound = admitted_by(&wire, &json!({}), requested, arrived).unwrap();
        assert_eq!(micros(bound), micros(at("2026-12-09T02:15:42.250000Z")));
    }

    #[test]
    fn a_receipt_time_bounds_admission_directly() {
        let requested = tokio::time::Instant::now();
        let arrived = requested + Duration::from_millis(250);
        let wire = json!({"server_time":"2026-12-09T02:15:42.000000Z"});
        let receipt = json!({"server_time":"2026-12-09T02:15:42.100000Z"});
        let bound = admitted_by(&wire, &receipt, requested, arrived).unwrap();
        assert_eq!(micros(bound), micros(at("2026-12-09T02:15:42.100000Z")));
    }

    #[test]
    fn a_claim_without_a_server_time_is_refused() {
        let now = tokio::time::Instant::now();
        assert!(admitted_by(&json!({}), &json!({}), now, now).is_err());
    }
}
