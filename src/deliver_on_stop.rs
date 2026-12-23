//! What a stopping worker does with the outcome of an activity that has
//! finished (durable-workflow/.github#933): it repeats the report, and if the
//! Server never takes it, the worker names the activity and ends with an error.

use std::{
    sync::{atomic::Ordering, Arc, Mutex, PoisonError},
    time::Duration,
};

use tokio::time::Instant;

use crate::{
    console::{without_subscriber, ActivityLabel},
    reportable_error_message, wait_for_worker_stop, Error, Worker,
};

/// How long a report may still be sent after its activity finished, even if
/// the worker's shutdown time is over.
const REPORT_GRACE: Duration = Duration::from_secs(5);
/// How long one request may stay unanswered while the worker stops.
const REQUEST_LIMIT: Duration = Duration::from_secs(10);
/// How long the Server may take to confirm the end of a stopping worker.
pub(crate) const DEREGISTRATION_LIMIT: Duration = Duration::from_secs(10);

struct Claim {
    activity: ActivityLabel,
    reporting_since: Option<Instant>,
    failure: Option<String>,
}

/// The activity that one poll lane works on.
#[derive(Clone, Default)]
pub(crate) struct LaneActivity(Arc<Mutex<Option<Claim>>>);

impl LaneActivity {
    fn with<T>(&self, read: impl FnOnce(&mut Option<Claim>) -> T) -> T {
        read(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }

    pub(crate) fn claimed(&self, activity: ActivityLabel) {
        self.with(|claim| {
            *claim = Some(Claim {
                activity,
                reporting_since: None,
                failure: None,
            })
        });
    }

    pub(crate) fn reporting(&self) {
        self.with(|claim| {
            if let Some(claim) = claim {
                claim.reporting_since.get_or_insert_with(Instant::now);
            }
        });
    }

    pub(crate) fn unanswered(&self, failure: String) {
        self.with(|claim| {
            if let Some(claim) = claim {
                claim.failure = Some(failure);
            }
        });
    }

    /// The Server has an outcome for this attempt, or none is due any more.
    pub(crate) fn settled(&self) {
        self.with(|claim| *claim = None);
    }

    /// The claim ended without a report that failed.
    pub(crate) fn settled_unless_unanswered(&self) {
        self.with(|claim| {
            if claim.as_ref().is_some_and(|claim| claim.failure.is_none()) {
                *claim = None;
            }
        });
    }

    fn grace_ends(&self) -> Option<Instant> {
        self.with(|claim| Some(claim.as_ref()?.reporting_since? + REPORT_GRACE))
    }
}

impl Worker {
    /// The Server has no record of the activity, as after it lost its database.
    pub(crate) fn log_unknown_activity(&self, task_id: &str) {
        let activity_type = self
            .lane_activity
            .with(|claim| Some(claim.as_ref()?.activity.activity_type.clone()))
            .unwrap_or_default();
        tracing::warn!(
            target: "durable_workflow::worker",
            worker_id = %self.worker_id,
            task_queue = %self.task_queue,
            activity_type,
            task_id,
            "the Server doesn't know this activity any more and takes no result of it"
        );
        without_subscriber(|| {
            format!(
                "the Server doesn't know activity {activity_type} (task {task_id}) any more and \
                 takes no result of it"
            )
        });
    }

    /// The application asked this worker to stop, and the Server still takes reports.
    pub(crate) fn stops_gracefully(&self) -> bool {
        self.graceful_stop.load(Ordering::SeqCst)
    }

    /// Until when the current report may be repeated while the worker stops.
    pub(crate) fn report_deadline(&self) -> Option<Instant> {
        let drain = *self.drain_deadline.as_ref()?.get()?;
        if !self.stops_gracefully() {
            return Some(drain);
        }
        Some(
            self.lane_activity
                .grace_ends()
                .map_or(drain, |grace| grace.max(drain)),
        )
    }

    /// Ends once a request has stayed unanswered too long for a stopping worker.
    pub(crate) async fn request_limit_while_stopping(&self) {
        let Some(stop) = &self.run_stop else {
            return std::future::pending().await;
        };
        wait_for_worker_stop(stop).await;
        if !self.stops_gracefully() {
            return std::future::pending().await;
        }
        tokio::time::sleep(REQUEST_LIMIT).await;
    }

    pub(crate) fn note_unanswered_report(&self, error: &Error) {
        self.lane_activity.unanswered(reportable_error_message(
            error,
            self.client.protection_enabled(),
        ));
    }

    /// The error of a stopping worker whose finished activity stays unreported.
    pub(crate) fn undelivered_on_stop(&self) -> Option<Error> {
        if !self.stops_gracefully() {
            return None;
        }
        let message = self.lane_activity.with(|claim| {
            let claim = claim.as_ref()?;
            claim.reporting_since?;
            let ActivityLabel {
                activity_type,
                attempt,
                task_id,
                workflow_id,
                ..
            } = &claim.activity;
            Some(format!(
                "the worker stopped before the Server took the outcome of activity {activity_type} \
                 (workflow {}, attempt {attempt}, task {task_id}): {}. The activity has finished, \
                 and it runs again if its retry policy allows it",
                workflow_id.as_deref().unwrap_or("unknown"),
                claim
                    .failure
                    .as_deref()
                    .unwrap_or("the Server did not answer"),
            ))
        })?;
        tracing::error!(
            target: "durable_workflow::worker",
            worker_id = %self.worker_id,
            task_queue = %self.task_queue,
            "{message}"
        );
        without_subscriber(|| message.clone());
        Some(Error::WorkerLoop(message))
    }

    /// Name the activity that the end of the shutdown time interrupts.
    pub(crate) fn warn_interrupted_activity(&self) {
        let Some(message) = self.lane_activity.with(|claim| {
            let activity = &claim.as_ref()?.activity;
            Some(format!(
                "the shutdown time is over and activity {} (workflow {}, attempt {}) still runs; \
                 it is stopped, and it runs again if its retry policy allows it",
                activity.activity_type,
                activity.workflow_id.as_deref().unwrap_or("unknown"),
                activity.attempt
            ))
        }) else {
            return;
        };
        tracing::warn!(
            target: "durable_workflow::worker",
            worker_id = %self.worker_id,
            task_queue = %self.task_queue,
            "{message}"
        );
        without_subscriber(|| message);
    }
}
