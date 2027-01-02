//! Native's optional split between reserving and starting an activity.

use crate::{percent_encode_path_segment, Client, Error, RequestProtocol, Result, Worker};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

pub(super) const CAPABILITY: &str = "activity_delivery_release_v1";

/// An activity's admission: its time by the Server's clock, and when the worker
/// first asked for it and had the answer.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Admission {
    pub(crate) at: crate::wire_time::Timestamp,
    pub(crate) asked: tokio::time::Instant,
    pub(crate) answered: tokio::time::Instant,
}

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

    /// Admits or releases the delivery, and adds the admission to its times.
    pub(super) async fn settle_activity_delivery(
        &self,
        wire: &mut Value,
        times: crate::PollTimes,
        registration: &Registration,
    ) -> Result<crate::PollTimes> {
        let delivery = Delivery::from_wire(&wire["task"], &self.worker_id)?;
        let deadline = crate::poll_lease_deadline(wire, times.arrived)
            .ok_or_else(|| Error::WorkerLoop("invalid provisional activity deadline".into()))?;
        let release = self
            .run_stop
            .as_ref()
            .is_some_and(|stop| stop.load(Ordering::SeqCst));
        let asked = tokio::time::Instant::now();
        let receipt = delivery
            .settle(
                &self.client,
                registration,
                release,
                deadline,
                self.run_stop.as_deref(),
            )
            .await?;
        let answered = tokio::time::Instant::now();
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
        wire["task"]["lease_expires_at"] = receipt["lease_expires_at"].clone();
        wire["task"]["deadlines"] = receipt["deadlines"].clone();
        let admission = admitted_at(&wire["task"]).map(|at| Admission {
            at,
            asked,
            answered,
        });
        Ok(crate::PollTimes { admission, ..times })
    }
}

/// When the Server admitted the activity, by that Server's clock. The receipt
/// doesn't say it, but a limit's deadline is exactly the limit after it. Another
/// limit can only bring a deadline forward, so the later time is the right one.
fn admitted_at(task: &Value) -> Option<crate::wire_time::Timestamp> {
    [
        ("heartbeat", "heartbeat_timeout"),
        ("start_to_close", "start_to_close_timeout"),
    ]
    .into_iter()
    .filter_map(|(deadline, limit)| {
        let deadline = crate::wire_time::parse_instant(task["deadlines"][deadline].as_str()?)?;
        let limit = task["retry_policy"][limit].as_i64()?;
        deadline
            .checked_sub(jiff::SignedDuration::from_secs(limit))
            .ok()
    })
    .max()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_deadline_that_another_limit_brought_forward_does_not_move_the_admission() {
        let policy = json!({"heartbeat_timeout": 10, "start_to_close_timeout": 60});
        let deadlines = json!({"heartbeat": "2030-01-01T00:00:10.000000Z",
            "start_to_close": "2030-01-01T00:00:30.000000Z"});
        let task = json!({"retry_policy": policy, "deadlines": deadlines});
        let time = crate::wire_time::parse_instant("2030-01-01T00:00:00.000000Z");
        assert_eq!(admitted_at(&task), time);
        assert_eq!(admitted_at(&json!({"deadlines": {}})), None);
    }
}
