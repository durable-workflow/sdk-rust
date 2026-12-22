//! What a running worker tells the person who started it.
//!
//! Everything goes to `tracing`. An application without a `tracing` subscriber
//! would see nothing at all, so the few messages that a first start needs go to
//! standard error then.

use crate::{reportable_error_message, ActivityTask, Error, Worker};

/// Print `message` if no `tracing` subscriber can show it.
pub(crate) fn without_subscriber(message: impl FnOnce() -> String) {
    if !tracing::dispatcher::has_been_set() {
        eprintln!("durable_workflow: {}", message());
    }
}

/// The identity of an activity task, kept for its failure's log line.
pub(crate) struct ActivityLabel {
    pub(crate) activity_type: String,
    pub(crate) attempt: u64,
    pub(crate) task_id: String,
    pub(crate) workflow_id: Option<String>,
}

impl ActivityLabel {
    pub(crate) fn of(task: &ActivityTask) -> Self {
        Self {
            activity_type: task.activity_type.clone(),
            attempt: task.attempt_number,
            task_id: task.task_id.clone(),
            workflow_id: task.workflow_id.clone(),
        }
    }
}

impl Worker {
    pub(crate) fn log_started(&self) {
        let mut workflows: Vec<_> = self.workflows.keys().map(String::as_str).collect();
        let mut activities: Vec<_> = self.activities.keys().map(String::as_str).collect();
        workflows.sort_unstable();
        activities.sort_unstable();
        let server = crate::log_endpoint_origin(&self.client.base_url);
        tracing::info!(
            target: "durable_workflow::worker",
            worker_id = %self.worker_id,
            task_queue = %self.task_queue,
            %server,
            namespace = ?self.namespace(),
            ?workflows,
            ?activities,
            "worker started and waits for tasks"
        );
        without_subscriber(|| {
            format!(
                "worker {} started and waits for tasks: Server {server}, task queue {}, workflows {workflows:?}, activities {activities:?}",
                self.worker_id, self.task_queue
            )
        });
    }

    pub(crate) fn log_failed_activity(&self, activity: &ActivityLabel, error: &Error) {
        let error = reportable_error_message(error, self.client.protection_enabled());
        tracing::warn!(
            target: "durable_workflow::worker",
            worker_id = %self.worker_id,
            task_queue = %self.task_queue,
            activity_type = %activity.activity_type,
            attempt = activity.attempt,
            workflow_id = activity.workflow_id.as_deref(),
            task_id = %activity.task_id,
            %error,
            "an activity failed; its retry policy decides whether it runs again"
        );
        without_subscriber(|| {
            format!(
                "activity {} failed in attempt {}; its retry policy decides whether it runs again: {error}",
                activity.activity_type, activity.attempt
            )
        });
    }
}

/// What to do about an HTTP answer that a first setup runs into.
pub(crate) fn http_hint(status: reqwest::StatusCode, body: &str) -> &'static str {
    if status == reqwest::StatusCode::UNAUTHORIZED {
        "the token is missing or wrong: "
    } else if status == reqwest::StatusCode::CONFLICT
        && body.contains("\"instance_already_started\"")
    {
        "a run with this workflow ID exists; use another ID, or \
         OpenRunPolicy::UseExisting to join an open run: "
    } else {
        ""
    }
}
