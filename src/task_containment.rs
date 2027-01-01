//! One task never stops a running worker (sdk-rust#643, sdk-rust#789).
//!
//! Once a running worker has claimed a task, an error about that task, or a
//! panic in its code, fails the task or leaves its claim to expire. Only the
//! errors in [`ends_worker`] end [`Worker::run_until`], and a poll or a
//! heartbeat that the Server refuses for good, see [`refused_for_good`]. After
//! any other error the worker keeps running. A transient
//! error keeps its outage backoff. [`Worker::run_once`] returns every error,
//! as documented there.
use crate::sticky_worker::StickySnapshot;
use crate::{
    authentication_status, register_again, reportable_error_message, worker_error_is_transient,
    workflow_task_report_is_settled, ActivityTask, Error, ManagedPollOutcome, Result, Worker,
    WorkflowTask,
};
use futures_util::FutureExt;
use serde_json::{json, Value};
use std::{any::Any, future::Future, panic::AssertUnwindSafe, pin::Pin};

/// The claim a contained error belongs to, kept after its task has moved on.
pub(super) struct ClaimedWorkflowTask {
    workflow_type: String,
    workflow_id: Option<String>,
    run_id: Option<String>,
    task_id: String,
    lease_owner: String,
    attempt: u64,
    snapshot: Option<StickySnapshot>,
}

impl ClaimedWorkflowTask {
    pub(super) fn new(
        worker: &Worker,
        task: &WorkflowTask,
        snapshot: Option<&StickySnapshot>,
    ) -> Self {
        Self {
            workflow_type: task.workflow_type.clone(),
            workflow_id: task.workflow_id.clone(),
            run_id: task.run_id.clone(),
            task_id: task.task_id.clone(),
            lease_owner: task
                .lease_owner
                .clone()
                .unwrap_or_else(|| worker.worker_id.clone()),
            attempt: task.workflow_task_attempt,
            snapshot: snapshot.cloned(),
        }
    }
}

/// The same for an activity attempt.
pub(super) struct ClaimedActivityTask {
    activity_type: String,
    workflow_id: Option<String>,
    run_id: Option<String>,
    task_id: String,
    attempt_id: String,
    lease_owner: String,
}

impl ClaimedActivityTask {
    pub(super) fn new(worker: &Worker, task: &ActivityTask) -> Self {
        Self {
            activity_type: task.activity_type.clone(),
            workflow_id: task.workflow_id.clone(),
            run_id: task.run_id.clone(),
            task_id: task.task_id.clone(),
            attempt_id: task
                .activity_attempt_id
                .clone()
                .or_else(|| task.attempt_id.clone())
                .unwrap_or_default(),
            lease_owner: task
                .lease_owner
                .clone()
                .unwrap_or_else(|| worker.worker_id.clone()),
        }
    }
}

/// An activity task that still needs the Server's admission.
pub(super) struct DeliveredActivityTask {
    task_id: String,
    activity_type: String,
    workflow_id: Option<String>,
    run_id: Option<String>,
}

impl DeliveredActivityTask {
    pub(super) fn new(task: &Value) -> Self {
        let text = |field: &str| task[field].as_str().map(ToOwned::to_owned);
        Self {
            task_id: text("task_id").unwrap_or_default(),
            activity_type: text("activity_type").unwrap_or_default(),
            workflow_id: text("workflow_id"),
            run_id: text("run_id"),
        }
    }
}

/// Whether the worker as such can't go on after `error`: the Server refuses its
/// credentials, its registration, its protocol version or its SDK. A new reason
/// belongs here only if every request of the worker would get it. Many reasons
/// that start with `worker_` are about one task, such as
/// `worker_capability_not_supported`.
pub(super) fn ends_worker(error: &Error) -> bool {
    authentication_status(error).is_some()
        || registration_lost(error)
        || register_again::has_reason(error, "worker_sdk_too_old")
        || matches!(
            error,
            Error::Protocol(_)
                | Error::MissingRoleCredentials { .. }
                | Error::WorkerTokenRefused { .. }
                | Error::WorkerShutdown { .. }
        )
}

/// Whether the Server refused a request as such. A poll names no run, so the
/// worker's next poll would get the same answer. A 409 can be about one task.
pub(super) fn refused_for_good(error: &Error) -> bool {
    matches!(error, Error::Http { status, .. }
        if status.is_client_error() && !matches!(status.as_u16(), 408 | 409 | 429))
}

/// Whether the Server refused `error`'s request because the worker's
/// registration no longer counts. It still takes the results of activities
/// that the worker already runs.
pub(super) fn registration_lost(error: &Error) -> bool {
    let Error::Http { body, .. } = error else {
        return false;
    };
    serde_json::from_str::<Value>(body).is_ok_and(|body| {
        matches!(
            body["reason"].as_str(),
            Some(
                "worker_registration_superseded"
                    | "lease_credential_mismatch"
                    | "stale_worker_registration"
                    | "worker_not_registered"
            )
        )
    })
}

/// The Server holds a run whose history doesn't fit the workflow's code, and
/// sends any other failed task again.
fn what_happens_now(error: &Error, workflow_id: &str) -> String {
    if matches!(error, Error::NonDeterministicReplay(_)) {
        format!(
            "the run waits until you repair it. Start a worker whose code fits the run's history, \
             for example with the changed step behind `ctx.patched`, then run \
             `dw workflow:repair {workflow_id}`"
        )
    } else {
        "the run waits and the Server sends the task again".into()
    }
}

/// `error` for a log line, and for a task failure if it goes out without
/// `protection`. A refused request's body also carries the Server's whole
/// capability list, which hides the reason.
fn brief(error: &Error, protection: bool) -> String {
    if let Error::Http { status, body } = error {
        if let Ok(Value::Object(mut body)) = serde_json::from_str::<Value>(body) {
            body.retain(|field, _| {
                !matches!(field.as_str(), "server_capabilities" | "protocol_version")
            });
            let hint = match body.get("reason").and_then(Value::as_str) {
                Some("development_selection_shape_unqualified") => {
                    " A select() can only race the pairs of steps that the Server lists in \
                     selection_member_pairs. Two activities or two timers aren't among them."
                }
                Some("cancellation_scope_authority_expired") => {
                    " The cleanup time of the cancelled scope is over."
                }
                _ => "",
            };
            return format!(
                "the Server refused the task with HTTP {status}: {}{hint}",
                Value::Object(body)
            );
        }
    }
    reportable_error_message(error, protection)
}

/// The reason decides whether the Server takes the run for one that no worker
/// can replay. Without a reason, it would search the text for signs of that.
pub(super) fn task_failure(error: &Error, message: String) -> Value {
    let reason = match error {
        Error::NonDeterministicReplay(failure) => failure.reason.as_str(),
        Error::TaskPanicked(_) => "workflow_task_panicked",
        Error::Http { .. } => "workflow_task_refused",
        _ => "workflow_task_failure",
    };
    json!({"message": message, "type": "RustWorkflowTaskFailure", "reason": reason})
}

fn panic_message(panic: &(dyn Any + Send)) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|message| (*message).to_owned())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "a value that is not text".to_owned())
}

impl Worker {
    /// Run a claimed task. In a running worker a panic becomes an error of
    /// this task; `run_once` lets it unwind to its caller. The task is boxed
    /// because it is large, and a move would copy it onto the caller's stack.
    pub(super) async fn catch_task_panic<T>(
        &self,
        task: Pin<Box<dyn Future<Output = Result<T>> + Send + '_>>,
    ) -> Result<T> {
        if self.run_stop.is_none() {
            return task.await;
        }
        match AssertUnwindSafe(task).catch_unwind().await {
            Ok(result) => result,
            Err(panic) => Err(Error::TaskPanicked(panic_message(panic.as_ref()))),
        }
    }

    /// Whether a running worker keeps polling after `error` of a task it held.
    fn contains(&self, error: &Error) -> bool {
        self.run_stop.is_some() && !ends_worker(error) && !worker_error_is_transient(error)
    }

    /// Keep polling when one delivered activity can't be accepted: the Server
    /// refused its admission, or sent a grant or an input that this SDK can't
    /// use (.github#881). The delivery is left to expire, and the Server then
    /// hands the activity out again.
    pub(super) fn contain_activity_delivery<T>(
        &self,
        delivered: DeliveredActivityTask,
        accepted: Result<T>,
    ) -> Result<T> {
        let error = match accepted {
            Err(error)
                if self.contains(&error)
                    && !matches!(error, Error::ActivityExecutionAbandoned(_)) =>
            {
                error
            }
            accepted => return accepted,
        };
        tracing::error!(
            target: "durable_workflow::worker",
            worker_id = %self.worker_id,
            task_queue = %self.task_queue,
            activity_type = %delivered.activity_type,
            workflow_id = delivered.workflow_id.as_deref(),
            run_id = delivered.run_id.as_deref(),
            task_id = %delivered.task_id,
            error = %brief(&error, false),
            "an activity task could not be accepted; the worker keeps running"
        );
        Err(Error::ActivityExecutionAbandoned(
            "the delivered activity could not be accepted".into(),
        ))
    }

    /// Refuse a query whose workflow or handler panicked, so that its caller
    /// gets an answer at once.
    pub(super) fn panicked_query(
        &self,
        query_task_id: &str,
        panic: &Error,
    ) -> crate::QueryTaskExecutionFailure {
        tracing::error!(
            target: "durable_workflow::worker",
            worker_id = %self.worker_id,
            task_queue = %self.task_queue,
            query_task_id,
            error = %brief(panic, false),
            "the code of a query panicked; the query is refused and the worker keeps running"
        );
        crate::QueryTaskExecutionFailure::new(
            "query_rejected",
            brief(panic, self.client.protection_enabled()),
            "QueryFailed",
        )
    }

    /// Leave the claim to expire: the Server then gives the task to a worker
    /// again. Nothing about the task is reported.
    pub(super) fn abandon_claim(&self, task_id: &str, error: Error) -> Result<ManagedPollOutcome> {
        if !self.contains(&error) {
            return Err(error);
        }
        tracing::error!(
            target: "durable_workflow::worker",
            worker_id = %self.worker_id,
            task_queue = %self.task_queue,
            task_id,
            error = %brief(&error, false),
            "a task could not be settled; its claim will expire and the worker keeps running"
        );
        Ok(ManagedPollOutcome::Handled)
    }

    /// A poll or a heartbeat failed, and the worker keeps running. If it fails
    /// again and again, the log gets fewer lines.
    pub(super) fn log_contained(&self, error: &Error, failures: u32) {
        if failures.is_power_of_two() {
            tracing::error!(
                target: "durable_workflow::worker",
                worker_id = %self.worker_id,
                task_queue = %self.task_queue,
                error = %brief(error, false),
                failures,
                "a request of the worker failed; the worker keeps running and tries again"
            );
        }
    }

    /// Say which workflow a running worker failed a task of, and why.
    pub(super) fn log_failed_workflow_task(&self, claim: &ClaimedWorkflowTask, error: &Error) {
        if !self.contains(error) {
            return;
        }
        if let Error::UnfitSignal(unfit) = error {
            return unfit.log();
        }
        tracing::error!(
            target: "durable_workflow::worker",
            worker_id = %self.worker_id,
            task_queue = %self.task_queue,
            workflow_type = %claim.workflow_type,
            workflow_id = claim.workflow_id.as_deref(),
            run_id = claim.run_id.as_deref(),
            task_id = %claim.task_id,
            workflow_task_attempt = claim.attempt,
            error = %brief(error, false),
            what_happens_now = %what_happens_now(error, claim.workflow_id.as_deref().unwrap_or("<workflow-id>")),
            "a workflow task failed; the worker keeps running"
        );
        crate::console::without_subscriber(|| {
            let workflow_id = claim.workflow_id.as_deref();
            format!(
                "a task of workflow {} ({}) failed; {}: {}",
                claim.workflow_type,
                workflow_id.unwrap_or("unknown ID"),
                what_happens_now(error, workflow_id.unwrap_or("<workflow-id>")),
                brief(error, false)
            )
        });
    }

    /// Fail the claimed workflow task that `result`'s error belongs to.
    pub(super) async fn contain_workflow_task(
        &self,
        claim: ClaimedWorkflowTask,
        result: Result<ManagedPollOutcome>,
    ) -> Result<ManagedPollOutcome> {
        let error = match result {
            Err(error) if self.contains(&error) => error,
            Err(error) if self.run_stop.is_some() && self.client.outlasts(&error) => {
                self.discard_sticky_snapshot(claim.snapshot.as_ref())?;
                // The lane's own warning names no run.
                tracing::warn!(
                    target: "durable_workflow::worker",
                    worker_id = %self.worker_id,
                    task_queue = %self.task_queue,
                    workflow_type = %claim.workflow_type,
                    workflow_id = claim.workflow_id.as_deref(),
                    run_id = claim.run_id.as_deref(),
                    task_id = %claim.task_id,
                    workflow_task_attempt = claim.attempt,
                    error = %brief(&error, false),
                    "a workflow task was not finished; the Server hands it out again when its lease ends"
                );
                return Err(error);
            }
            result => return result,
        };
        self.log_failed_workflow_task(&claim, &error);
        self.discard_sticky_snapshot(claim.snapshot.as_ref())?;
        match self
            .client
            .fail_workflow_task_with_failure(
                &claim.task_id,
                &claim.lease_owner,
                claim.attempt,
                task_failure(&error, brief(&error, self.client.protection_enabled())),
            )
            .await
        {
            Ok(_) => Ok(ManagedPollOutcome::Handled),
            Err(report)
                if workflow_task_report_is_settled(
                    &report,
                    &claim.task_id,
                    claim.attempt,
                    claim.run_id.as_deref(),
                ) =>
            {
                Ok(ManagedPollOutcome::Handled)
            }
            Err(report) => self.abandon_claim(&claim.task_id, report),
        }
    }

    /// Fail the claimed activity attempt that `result`'s error belongs to.
    pub(super) async fn contain_activity_task(
        &self,
        claim: ClaimedActivityTask,
        result: Result<ManagedPollOutcome>,
    ) -> Result<ManagedPollOutcome> {
        let error = match result {
            Err(error) if self.contains(&error) => error,
            result => return result,
        };
        tracing::error!(
            target: "durable_workflow::worker",
            worker_id = %self.worker_id,
            task_queue = %self.task_queue,
            activity_type = %claim.activity_type,
            workflow_id = claim.workflow_id.as_deref(),
            run_id = claim.run_id.as_deref(),
            task_id = %claim.task_id,
            activity_attempt_id = %claim.attempt_id,
            error = %brief(&error, false),
            "an activity task failed; the worker keeps running"
        );
        match self
            .client
            .fail_activity_task(
                &claim.task_id,
                &claim.attempt_id,
                &claim.lease_owner,
                brief(&error, self.client.protection_enabled()),
                false,
            )
            .await
        {
            Ok(_) => Ok(ManagedPollOutcome::Handled),
            Err(report) => self.abandon_claim(&claim.task_id, report),
        }
    }
}
