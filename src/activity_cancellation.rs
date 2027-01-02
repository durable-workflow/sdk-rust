//! What a worker does when an activity that it runs is cancelled.
//!
//! The activity runs on and learns of it at its next heartbeat. Only
//! [`Worker::drop_cancelled_activities`] ends its code early. In both cases the
//! worker tells the Server when the code has ended, because the workflow may
//! wait for that.

use std::time::Duration;

use serde::Serialize;
use tokio::time::Instant;

use crate::activity_lease::authority::Authority;
use crate::{
    unencodable, wire_time, worker_outage_delay, worker_session, ActivityContext,
    ActivityHeartbeatResponse, Error, Result, Worker,
};

/// How long a heartbeat waits for the Server's answer.
const ANSWER_BUDGET: Duration = Duration::from_secs(1);
/// How soon a heartbeat without an answer is sent again.
const REPEAT_INTERVAL: Duration = Duration::from_secs(1);
/// How often a worker that drops cancelled activities looks for cancellations.
const WATCH_INTERVAL: Duration = Duration::from_secs(1);
/// How long the confirmation is repeated while the end of the cleanup time isn't known.
const CONFIRMATION_BUDGET: Duration = Duration::from_secs(60);

impl Worker {
    /// End a cancelled activity at its next `.await`, even if it sends no
    /// heartbeats. Off by default.
    ///
    /// By default a cancelled activity runs on. Its next
    /// [`ActivityContext::heartbeat`] returns [`Error::ActivityExecutionAbandoned`],
    /// and it can then clean up and return. An activity without heartbeats runs
    /// to its end, and its result is dropped.
    ///
    /// With this option the worker asks the Server once a second about each
    /// running activity, and drops the future of a cancelled one. Its code stops
    /// at the `.await` it waits at, and only `Drop` implementations still run.
    /// Code that blocks its thread doesn't stop.
    #[must_use]
    pub fn drop_cancelled_activities(mut self, enabled: bool) -> Self {
        self.drop_cancelled_activities = enabled;
        self
    }
}

impl Authority {
    /// Looks for a cancellation until this future is dropped.
    pub(crate) async fn watch_cancellation(&self) -> std::convert::Infallible {
        loop {
            tokio::time::sleep(WATCH_INTERVAL).await;
            // Without an answer the claim holds until its lease ends.
            if let Ok(status) = self.status().await {
                if status["cancel_requested"] == true {
                    self.cancel();
                }
            }
        }
    }

    /// Tells the Server that the code of a cancelled activity has ended. If the
    /// activity wasn't cancelled, or nobody waits for its end, this sends nothing.
    pub(crate) async fn confirm_stop(&self) {
        let mut until = Instant::now() + CONFIRMATION_BUDGET;
        let mut failures = 0;
        while let Err(error) = self.try_confirm_stop(&mut until).await {
            failures += 1;
            let delay = worker_outage_delay(failures);
            if !self.may_repeat(&error) || Instant::now() + delay >= until {
                tracing::warn!(
                    target: "durable_workflow::worker",
                    task_id = %self.task_id(),
                    %error,
                    "the Server didn't take the confirmation that a cancelled activity has ended"
                );
                return;
            }
            tokio::time::sleep(delay).await;
        }
    }

    async fn try_confirm_stop(&self, until: &mut Instant) -> Result<()> {
        let status = self.status().await?;
        let receipt = &status["cancellation_acknowledgement"];
        let (Some(request), Some(cleanup_ends)) = (
            receipt["request_id"].as_str(),
            receipt["cleanup_deadline_at"].as_str(),
        ) else {
            return Ok(());
        };
        if receipt["callback_state"] == "stopped" || status["run_closed_at"].is_string() {
            return Ok(());
        }
        let left = wire_time::parse_instant(cleanup_ends)
            .zip(
                status["server_time"]
                    .as_str()
                    .and_then(wire_time::parse_instant),
            )
            .and_then(|(end, now)| wire_time::until(end, now));
        *until = Instant::now() + left.unwrap_or_default();
        self.acknowledge_stop(request).await
    }
}

impl ActivityContext {
    /// A heartbeat of an activity that a worker claimed from the Server.
    pub(crate) async fn claimed_heartbeat<T: Serialize>(
        &self,
        claim: &Authority,
        details: T,
    ) -> Result<ActivityHeartbeatResponse> {
        let abandoned = |reason: &str| Err(Error::ActivityExecutionAbandoned(reason.to_owned()));
        let session = self.worker_session.as_ref();
        if session.is_some_and(worker_session::WorkerSession::closed_here) {
            // The Server records no heartbeat for a closed session.
            return Ok(ActivityHeartbeatResponse {
                can_continue: Some(true),
                reason: Some("worker_session_closed".into()),
                ..Default::default()
            });
        }
        if session.is_some_and(|session| !session.active()) {
            return abandoned("worker-session lease or TTL is no longer active");
        }
        // Nothing is sent that the next attempt couldn't read.
        let details = unencodable::heartbeat_details(&details)?.into_json()?;
        if claim.cancelled() {
            return Err(claim.cancel());
        }
        if claim.holds() && claim.replace_missed_heartbeat(&details) {
            return Ok(goes_on());
        }
        let reply = self.send_heartbeat(claim, details.clone()).await?;
        Ok(reply.unwrap_or_else(|| {
            claim.miss_heartbeat(details);
            goes_on()
        }))
    }

    /// Repeats the newest heartbeat that got no answer until the Server answers,
    /// for as long as the activity's code runs.
    pub(crate) async fn repeat_missed_heartbeats(&self) -> std::convert::Infallible {
        loop {
            let Some(claim) = &self.client.activity_lease_authority else {
                std::future::pending::<()>().await;
                continue;
            };
            let details = claim.missed_heartbeat().await;
            tokio::time::sleep(REPEAT_INTERVAL).await;
            let reply = self.send_heartbeat(claim, (*details).clone()).await;
            if matches!(reply, Ok(None)) {
                continue;
            }
            claim.settle_missed_heartbeat(&details);
            if let (Err(error), true) = (reply, claim.holds()) {
                tracing::warn!(
                    target: "durable_workflow::worker",
                    task_id = %self.task_id,
                    %error,
                    "a heartbeat isn't recorded: the Server refused it when the worker repeated it"
                );
            }
        }
    }

    /// Sends one heartbeat. `None` says that the Server gave no answer, or can't
    /// serve it now: that says nothing about the claim, which holds until its
    /// lease ends.
    async fn send_heartbeat(
        &self,
        claim: &Authority,
        details: serde_json::Value,
    ) -> Result<Option<ActivityHeartbeatResponse>> {
        let asked = std::time::Instant::now();
        let reply = tokio::time::timeout(
            ANSWER_BUDGET,
            self.client.heartbeat_activity_task_value(
                &self.task_id,
                &self.activity_attempt_id,
                &self.lease_owner,
                details,
            ),
        )
        .await
        .unwrap_or(Err(Error::Timeout));
        if let Err(Error::ActivityTaskRejected(refusal)) = &reply {
            if refusal.cancel_requested {
                return Err(claim.cancel());
            }
        }
        if claim.cancelled() {
            return Err(claim.cancel());
        }
        match reply {
            Err(error) if self.unanswered(&error) && claim.holds() => Ok(None),
            Err(Error::ActivityTaskRejected(refusal))
                if matches!(refusal.status, 404 | 409) || refusal.can_continue == Some(false) =>
            {
                Err(claim.lose(&refusal.reason))
            }
            // Nothing was recorded, and the claim holds: the activity may handle it.
            Err(error @ Error::Codec(_)) => Err(error),
            reply => match &self.worker_session {
                Some(session) => worker_session::settle_activity_heartbeat(
                    session,
                    reply,
                    asked,
                    &self.task_id,
                    &self.activity_attempt_id,
                    &self.lease_owner,
                )
                .map(Some),
                None => Ok(Some(serde_json::from_value(reply?)?)),
            },
        }
    }

    fn unanswered(&self, error: &Error) -> bool {
        let status = match error {
            Error::ActivityTaskRejected(refusal) => refusal.status,
            Error::Http { status, .. } => status.as_u16(),
            _ => 0,
        };
        status >= 500 || status == 429 || self.client.outlasts(error)
    }
}

/// What a heartbeat without an answer gives the activity.
fn goes_on() -> ActivityHeartbeatResponse {
    ActivityHeartbeatResponse {
        can_continue: Some(true),
        ..ActivityHeartbeatResponse::default()
    }
}
