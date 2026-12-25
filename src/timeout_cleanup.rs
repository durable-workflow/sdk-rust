//! Worker side of deadline-triggered timeout cleanup (Server #1201). The
//! portable contract is Workflow's `docs/architecture/timeout-cleanup.md`.
//!
//! A worker that delivers cooperative cancellation advertises
//! `timeout_cleanup` version 1, so the Server admits starts that reserve
//! cleanup time on its queue. At the work deadline the Server records an
//! engine-owned cooperative cancellation request whose root context carries
//! `cause: "timeout"`; it reaches workflow code as
//! [`Error::CooperativeCancellationRequested`], or in a scope as
//! [`Error::CancellationScopeRequested`]. When workflow code lets that
//! delivered error escape, uncaught or returned unchanged, the
//! `fail_workflow` command carries `failure.interruption: "timeout_cleanup"`
//! and the Server records the cleanup as completed. Every other failure,
//! including one that wraps the interruption, stays an ordinary failure, which
//! the Server records as failed cleanup. The run ends timed out either way.
//!
//! A run that was cancelled uses the same field with `"cancellation"` (Server
//! #2195). It ends cancelled either way.
use crate::{Error, WorkflowState};
use serde_json::{json, Value};

/// The worker capability and its manifest key.
pub(super) const CAPABILITY: &str = "timeout_cleanup";
/// The language-neutral marker on `fail_workflow.failure.interruption`.
const INTERRUPTION: &str = "timeout_cleanup";
/// Timeout cleanup arrives through cooperative cancellation (protocol 1.20).
const MINIMUM_PROTOCOL_VERSION: &str = "1.20";

/// The `capability_manifest.timeout_cleanup` entry, as the PHP SDK sends it.
pub(super) fn manifest_entry() -> Value {
    json!({"supported": true, "minimum_protocol_version": MINIMUM_PROTOCOL_VERSION, "version": 1})
}

/// The same marker when the run was cancelled, by a client or by its parent.
const CANCELLATION: &str = "cancellation";

/// The `fail_workflow.failure` marker for `error`, or `None`.
///
/// It says that the run's own cancellation, or its time limit, ended the
/// workflow. Without it, the Server records that the cleanup failed. The error
/// must be the very one that this replay gave to workflow code for the run's
/// request (.github#985):
///
/// - Outside a scope, that's the run's delivery.
/// - In a scope, the lineage names the run's request with the scope `root`. In
///   a child, the parent's request comes first, so every entry counts. A scope
///   that the workflow cancelled itself has only a request of its own: a
///   cleanup that gives up on it isn't marked.
///
/// An error that holds the interruption is never marked, for example a failed
/// compensation or a wrapper: it can stand for a second error.
pub(super) fn failure_marker(error: &Error, state: &WorkflowState) -> Option<Value> {
    let delivered = &state.cancellation_history;
    let request = delivered.request.as_ref()?;
    let of_the_run = match error {
        Error::CooperativeCancellationRequested(escaped) => {
            escaped.request == *request && delivered.delivery.as_ref() == Some(&escaped.delivery)
        }
        Error::CancellationScopeRequested(escaped) => {
            let raised = state.scope_delivery.as_ref().is_some_and(|replay| {
                let scope = escaped.context.scope_id();
                replay
                    .contexts
                    .get(scope)
                    .is_some_and(|(context, _)| *context == escaped.context)
                    && replay
                        .consumed_delivery_for_scope(scope)
                        .is_some_and(|delivery| delivery.boundary == escaped.delivery)
            });
            raised
                && escaped.context.lineage().iter().any(|entry| {
                    entry.scope_id() == "root" && entry.request_id() == request.request_id
                })
        }
        _ => false,
    };
    // A child of a run whose time is over is an ordinary cancelled run.
    let timeout = request
        .context
        .as_ref()
        .is_some_and(|context| context.is_timeout() && context.parent_request_id().is_none());
    let interruption = if timeout { INTERRUPTION } else { CANCELLATION };
    of_the_run.then(|| json!({"interruption": interruption}))
}
