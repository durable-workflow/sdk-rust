//! Worker side of deadline-triggered timeout cleanup (Server #1201). The
//! portable contract is Workflow's `docs/architecture/timeout-cleanup.md`.
//!
//! A worker that delivers cooperative cancellation advertises
//! `timeout_cleanup` version 1, so the Server admits starts that reserve
//! cleanup time on its queue. At the work deadline the Server records an
//! engine-owned cooperative cancellation request whose root context carries
//! `cause: "timeout"`; it reaches workflow code as
//! [`Error::CooperativeCancellationRequested`]. When workflow code lets that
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
/// It says that the run's own cancellation ended the workflow. Without it, the
/// Server records that the cleanup failed. `state` holds the request, and the
/// delivery that this replay gave to workflow code.
///
/// - The run's time was over (`cause: "timeout"`, the request's identity, no
///   parent): only this exact delivery, unchanged, is marked.
/// - The run was cancelled: also the error of a cancelled scope. When the
///   workflow waits inside a scope, the cancellation reaches it there, and
///   history has only the scope's delivery.
///
/// An error that holds the interruption is never marked, for example a failed
/// compensation or a wrapper: it can stand for a second error.
pub(super) fn failure_marker(error: &Error, state: &WorkflowState) -> Option<Value> {
    let delivered = &state.cancellation_history;
    let request = delivered.request.as_ref()?;
    let unchanged = matches!(error, Error::CooperativeCancellationRequested(escaped)
        if escaped.request == *request && delivered.delivery.as_ref() == Some(&escaped.delivery));
    let root_timeout = request.context.as_ref().is_some_and(|context| {
        context.is_timeout()
            && context.request_id() == request.request_id
            && context.root_request_id() == request.request_id
            && context.parent_request_id().is_none()
    });
    let scope = matches!(
        error,
        Error::CancellationScopeRequested(_) | Error::WorkflowCancellationRequested(_)
    );
    let interruption = match root_timeout {
        true if unchanged => INTERRUPTION,
        false if unchanged || scope => CANCELLATION,
        _ => return None,
    };
    Some(json!({"interruption": interruption}))
}
