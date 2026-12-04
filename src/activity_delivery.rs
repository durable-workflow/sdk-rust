//! Native's optional split between reserving and starting an activity.

use crate::{percent_encode_path_segment, Client, Error, RequestProtocol, Result, Worker};
use serde_json::{json, Value};
use std::sync::atomic::Ordering;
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
        let descriptor = &receipt["server_capabilities"][CAPABILITY];
        if descriptor["supported"] != true || descriptor["version"] != 1 {
            return Ok(None);
        }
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
        // Retry an ambiguous acknowledgement with the same reservation and
        // incarnation. Once an admit request is in flight, shutdown must allow
        // time to recover its disposition through the normal drain window.
        for attempt in 0..2 {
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
                    remaining.min(Duration::from_secs(3)),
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
                Err(Error::Http { status, .. }) if status == reqwest::StatusCode::CONFLICT => {
                    return Err(abandoned());
                }
                Err(error) if attempt == 0 && crate::worker_operation_is_retryable(&error) => {}
                Err(error) => return Err(error),
            }
        }
        Err(abandoned())
    }
}

fn abandoned() -> Error {
    Error::ActivityExecutionAbandoned("the provisional activity delivery ended".into())
}

impl Worker {
    pub(super) async fn settle_activity_delivery(
        &self,
        wire: &mut Value,
        requested: tokio::time::Instant,
    ) -> Result<()> {
        let registration = self
            .activity_delivery_registration
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?
            .clone()
            .ok_or_else(|| {
                Error::WorkerLoop("activity delivery has no registered incarnation".into())
            })?;
        let delivery = Delivery::from_wire(&wire["task"], &self.worker_id)?;
        let deadline = crate::poll_lease_deadline(wire, requested)
            .ok_or_else(|| Error::WorkerLoop("invalid provisional activity deadline".into()))?;
        let release = self
            .run_stop
            .as_ref()
            .is_some_and(|stop| stop.load(Ordering::SeqCst));
        let receipt = delivery
            .settle(&self.client, &registration, release, deadline)
            .await?;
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
        Ok(())
    }
}
