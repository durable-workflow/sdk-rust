//! Constructors and builder methods for the `#[non_exhaustive]` public types
//! that applications build themselves, such as tasks for unit tests and
//! options (6.0.0, #505). A struct literal can no longer build these types
//! outside the crate, so every field stays reachable through these methods or
//! by assignment.

use std::time::Duration;

use crate::{
    ActivityFailure, ActivityFailureKind, ActivityTask, ChildWorkflowRetryPolicy,
    NexusOperationMode, NexusServiceOptions, NexusWaitFor, QueryTask, WorkerRetryPolicy,
    WorkflowResultOptions, WorkflowTask,
};

const DEFAULT_PAYLOAD_CODEC: &str = "avro";

impl WorkflowTask {
    /// A first-attempt workflow task with no optional metadata, arguments or
    /// events. Set any other field by assignment.
    pub fn new(task_id: impl Into<String>, workflow_type: impl Into<String>) -> Self {
        Self {
            task_id: task_id.into(),
            observability_context: None,
            dispatch_observability_context: None,
            observability_links: None,
            workflow_command_id: None,
            workflow_id: None,
            run_id: None,
            workflow_type: workflow_type.into(),
            cancel_requested: false,
            payload_codec: DEFAULT_PAYLOAD_CODEC.to_owned(),
            arguments: None,
            history_events: Vec::new(),
            total_history_events: None,
            history_size_bytes: None,
            continue_as_new_recommended: None,
            history_budget_pressure: None,
            next_history_page_token: None,
            workflow_task_attempt: 1,
            workflow_signal_id: None,
            signal_name: None,
            signal_arguments: None,
            workflow_update_id: None,
            update_name: None,
            lease_owner: None,
        }
    }
}

impl ActivityTask {
    /// A first-attempt activity task with no optional metadata or arguments.
    /// Set any other field by assignment.
    pub fn new(task_id: impl Into<String>, activity_type: impl Into<String>) -> Self {
        Self {
            task_id: task_id.into(),
            workflow_id: None,
            run_id: None,
            activity_execution_id: None,
            observability_context: None,
            dispatch_observability_context: None,
            observability_links: None,
            activity_attempt_id: None,
            attempt_id: None,
            activity_type: activity_type.into(),
            payload_codec: DEFAULT_PAYLOAD_CODEC.to_owned(),
            arguments: None,
            attempt_number: 1,
            lease_owner: None,
        }
    }
}

impl QueryTask {
    /// A first-attempt query task with no optional metadata, arguments or
    /// events. Set any other field by assignment.
    pub fn new(
        query_task_id: impl Into<String>,
        workflow_type: impl Into<String>,
        query_name: impl Into<String>,
    ) -> Self {
        Self {
            query_task_id: query_task_id.into(),
            observability_context: None,
            dispatch_observability_context: None,
            observability_links: None,
            query_task_attempt: 1,
            lease_owner: None,
            workflow_id: None,
            run_id: None,
            workflow_type: workflow_type.into(),
            query_name: query_name.into(),
            payload_codec: DEFAULT_PAYLOAD_CODEC.to_owned(),
            workflow_arguments: None,
            query_arguments: None,
            history_events: Vec::new(),
            history_export: None,
            run_status: None,
        }
    }
}

impl ActivityFailure {
    /// A failure with only its kind, reason and message, for example to stand
    /// in for an [`Error::ActivityFailed`](crate::Error::ActivityFailed) in an
    /// application's tests. Set any other field by assignment.
    pub fn new(
        kind: ActivityFailureKind,
        reason: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            kind,
            reason: reason.into(),
            message: message.into(),
            activity_execution_id: None,
            activity_attempt_id: None,
            activity_type: None,
            activity_class: None,
            attempt_number: None,
            failure_id: None,
            failure_category: None,
            timeout_kind: None,
            non_retryable: false,
            exception_type: None,
            exception_class: None,
            code: None,
            exception: None,
            failure_reason: None,
            class_from_exception: false,
        }
    }
}

impl WorkflowResultOptions {
    /// The defaults: poll every 500 ms for up to 30 seconds.
    pub fn new() -> Self {
        Self::default()
    }

    /// How often to read the run's state while waiting.
    pub fn poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    /// How long to wait for a terminal outcome before returning
    /// [`Error::Timeout`](crate::Error::Timeout).
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

impl WorkerRetryPolicy {
    /// The defaults: 5 retries, from 100 ms up to 5 seconds apart.
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of retries after the initial request fails.
    pub fn max_retries(mut self, retries: usize) -> Self {
        self.max_retries = retries;
        self
    }

    /// Delay before the first retry.
    pub fn initial_backoff(mut self, backoff: Duration) -> Self {
        self.initial_backoff = backoff;
        self
    }

    /// Maximum delay between retries.
    pub fn max_backoff(mut self, backoff: Duration) -> Self {
        self.max_backoff = backoff;
        self
    }
}

impl ChildWorkflowRetryPolicy {
    /// A policy that allows at most `max_attempts` runs of the child.
    pub fn new(max_attempts: u32) -> Self {
        Self {
            max_attempts: Some(max_attempts),
            ..Self::default()
        }
    }

    /// The delay before each retry, in seconds.
    pub fn backoff_seconds(mut self, seconds: impl IntoIterator<Item = u64>) -> Self {
        self.backoff_seconds = seconds.into_iter().collect();
        self
    }

    /// Add a failure type that is not retried.
    pub fn non_retryable_error_type(mut self, error_type: impl Into<String>) -> Self {
        self.non_retryable_error_types.push(error_type.into());
        self
    }

    /// Add failure types that are not retried, like
    /// [`ActivityRetryPolicy::non_retryable_error_types`](crate::ActivityRetryPolicy::non_retryable_error_types).
    pub fn non_retryable_error_types(
        mut self,
        error_types: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.non_retryable_error_types
            .extend(error_types.into_iter().map(Into::into));
        self
    }
}

impl NexusServiceOptions {
    /// The namespace that hosts the service, when it differs from the
    /// caller's.
    pub fn target_namespace(mut self, namespace: impl Into<String>) -> Self {
        self.target_namespace = Some(namespace.into());
        self
    }

    /// The key that deduplicates the operation.
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Whether the operation runs synchronously or asynchronously.
    pub fn mode(mut self, mode: NexusOperationMode) -> Self {
        self.mode = mode;
        self
    }

    /// Whether the caller resumes at admission or at the committed result.
    pub fn wait_for(mut self, wait_for: NexusWaitFor) -> Self {
        self.wait_for = wait_for;
        self
    }
}
