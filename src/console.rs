//! What a running worker tells the person who started it.
//!
//! Everything goes to `tracing`. An application without a `tracing` subscriber
//! would see nothing at all, so the few messages that a first start needs go to
//! standard error then.

use serde_json::Value;

use crate::{
    activity_error::ActivityFailureReport, activity_retry::wait_after, ActivityRetryInfo,
    ActivityTask, Client, Error, Worker,
};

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
    pub(crate) policy: Option<Value>,
}

impl ActivityLabel {
    pub(crate) fn of(task: &ActivityTask) -> Self {
        Self {
            activity_type: task.activity_type.clone(),
            attempt: task.attempt_number,
            task_id: task.task_id.clone(),
            workflow_id: task.workflow_id.clone(),
            policy: None,
        }
    }

    pub(crate) fn with_retries(mut self, retries: &ActivityRetryInfo) -> Self {
        self.policy = retries.policy().cloned();
        self
    }

    fn what_happens_now(&self, error: &Error) -> String {
        let report =
            ActivityFailureReport::from_error(error, "RustActivityFailure", false).metadata;
        if report.non_retryable {
            return "it doesn't run again, because the error isn't retryable".into();
        }
        let Some(policy) = self.policy.as_ref().filter(|policy| policy.is_object()) else {
            return "it runs again if its retry policy allows it".into();
        };
        let excluded = policy["non_retryable_error_types"].as_array();
        if excluded.is_some_and(|types| types.iter().any(|kind| *kind == report.exception_type)) {
            return format!(
                "it doesn't run again, because its retry policy excludes {}",
                report.exception_type
            );
        }
        match policy["max_attempts"].as_u64() {
            Some(limit) if self.attempt >= limit => {
                format!("it doesn't run again, because its retry policy ends at attempt {limit}")
            }
            _ => format!(
                "attempt {} follows in {} s",
                self.attempt + 1,
                wait_after(policy, self.attempt)
            ),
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
        let what_happens_now = activity.what_happens_now(error);
        tracing::warn!(
            target: "durable_workflow::worker",
            worker_id = %self.worker_id,
            task_queue = %self.task_queue,
            activity_type = %activity.activity_type,
            attempt = activity.attempt,
            workflow_id = activity.workflow_id.as_deref(),
            task_id = %activity.task_id,
            %error,
            "an activity failed; {what_happens_now}"
        );
        without_subscriber(|| {
            format!(
                "activity {} failed in attempt {}; {what_happens_now}: {error}",
                activity.activity_type, activity.attempt
            )
        });
    }
}

impl Client {
    /// Log the text of an error that payload protection keeps from the Server.
    pub(crate) fn log_withheld(&self, what: &str, error: &dyn std::fmt::Display) {
        if self.protection_enabled() {
            tracing::warn!(
                target: "durable_workflow::worker",
                %error,
                "{what} failed, and the Server isn't told the text because payload protection is on"
            );
        }
    }
}

/// The part of an HTTP answer that helps a person. An answer can carry all
/// capabilities of the Server, which is about 20 KB. `control_plane` describes
/// the protocol, not the problem.
pub(crate) fn http_body(body: &str) -> String {
    const LONGEST_FIELD: usize = 400;
    const LONGEST_TEXT: usize = 2_000;
    let text = match serde_json::from_str::<Value>(body) {
        Ok(Value::Object(mut fields)) => {
            let long = body.len() > LONGEST_TEXT;
            fields.retain(|name, value| {
                name != "control_plane"
                    && !(long
                        && (value.is_object() || value.is_array())
                        && value.to_string().len() > LONGEST_FIELD)
            });
            Value::Object(fields).to_string()
        }
        _ => body.to_owned(),
    };
    match text.char_indices().nth(LONGEST_TEXT) {
        Some((end, _)) => format!("{}… ({} bytes)", &text[..end], body.len()),
        None => text,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ActivityError;
    use serde_json::json;

    #[test]
    fn an_http_error_leaves_out_the_capabilities_of_the_server() {
        let body = json!({"reason": "unauthorized", "message": "Unauthorized",
            "server_capabilities": (0..2_000).collect::<Vec<_>>()})
        .to_string();
        let error = Error::Http {
            status: reqwest::StatusCode::UNAUTHORIZED,
            body,
        };
        assert_eq!(
            error.to_string(),
            "http 401 Unauthorized: the token is missing or wrong: \
             {\"message\":\"Unauthorized\",\"reason\":\"unauthorized\"}"
        );
        assert_eq!(http_body("a proxy's page"), "a proxy's page");
        assert_eq!(
            http_body(
                r#"{"reason":"not_found","control_plane":{"version":1},"errors":{"id":["required"]}}"#
            ),
            r#"{"errors":{"id":["required"]},"reason":"not_found"}"#
        );
        assert!(http_body(&"é".repeat(5_000)).ends_with("… (10000 bytes)"));
    }

    #[test]
    fn a_failed_activity_says_when_it_runs_again() {
        let after = |attempt, policy, error: ActivityError| {
            ActivityLabel {
                activity_type: "charge".into(),
                attempt,
                task_id: "t".into(),
                workflow_id: None,
                policy: None,
            }
            .with_retries(&ActivityRetryInfo::new(attempt, policy))
            .what_happens_now(&error.into())
        };
        let failed = || ActivityError::new("CardDeclined", "no funds");
        let waits = |limit| Some(json!({"max_attempts": limit, "backoff_seconds": [1, 5]}));
        for (attempt, policy, error, expected) in [
            (1, waits(json!(3)), failed(), "attempt 2 follows in 1 s"),
            (9, waits(json!(null)), failed(), "attempt 10 follows in 5 s"),
            (3, waits(json!(3)), failed(), "ends at attempt 3"),
            (
                1,
                waits(json!(3)),
                failed().non_retryable(true),
                "the error isn't retryable",
            ),
            (
                1,
                Some(json!({"non_retryable_error_types": ["CardDeclined"]})),
                failed(),
                "excludes CardDeclined",
            ),
            (
                1,
                None,
                failed(),
                "it runs again if its retry policy allows it",
            ),
        ] {
            let text = after(attempt, policy, error);
            assert!(text.ends_with(expected), "{text}");
        }
    }
}
