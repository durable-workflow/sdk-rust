//! Mistakes in a call of the workflow's code, such as an option that the call
//! doesn't take. The run waits for corrected code, so the workflow task fails
//! with the error, whatever the workflow does with it.

use super::*;

pub(super) fn is_wrong_call(error: &Error) -> bool {
    matches!(
        error,
        Error::InvalidWorkflowCall(_)
            | Error::InvalidActivityOptions(_)
            | Error::InvalidChildWorkflowOptions(_)
            | Error::InvalidParallelGroup(_)
            | Error::InvalidConditionWaitOptions(_)
            | Error::InvalidSearchAttributeUpdate(_)
            | Error::InvalidMemoUpdate(_)
            | Error::InvalidExternalSignal(_)
            | Error::InvalidCooperativeCancellation(_)
            | Error::InvalidContinueAsNewOptions(_)
            | Error::InvalidContinueAsNewTarget
            | Error::TimerDurationOverflow
    )
}

const VALUE: &str = ": got ";

/// What a call takes, and the value that it got.
pub(super) fn got(rule: impl std::fmt::Display, value: impl std::fmt::Debug) -> String {
    format!("{rule}{VALUE}{value:?}")
}

/// The message without the value, for a report to the Server with payload
/// protection on. The worker's log has the whole message.
pub(super) fn without_value(error: &Error) -> String {
    let message = error.to_string();
    let end = message.find(VALUE).unwrap_or(message.len());
    message[..end].to_owned()
}

/// The error of an activity's options, with the activity that they are for.
pub(super) fn of_activity(activity_type: &str, mut error: ActivityOptionsError) -> Error {
    error.message = format!("activity {activity_type:?}: {}", error.message);
    Error::InvalidActivityOptions(error)
}

/// The same for a child.
pub(super) fn of_child(workflow_type: &str, error: Error) -> Error {
    match error {
        Error::InvalidChildWorkflowOptions(message) => {
            Error::InvalidChildWorkflowOptions(format!("child {workflow_type:?}: {message}"))
        }
        error => error,
    }
}

/// The same error for the task, of a call that also returns it to the workflow.
pub(super) fn of_the_task(error: &Error) -> Option<Error> {
    Some(match error {
        Error::NonDeterministicReplay(failure) => Error::NonDeterministicReplay(failure.clone()),
        Error::MissingWorkflowCommandIdentity => Error::MissingWorkflowCommandIdentity,
        Error::CancellationScopeExecutionUnavailable => {
            Error::CancellationScopeExecutionUnavailable
        }
        Error::InvalidWorkflowCall(message) => Error::InvalidWorkflowCall(message.clone()),
        Error::InvalidActivityOptions(error) => Error::InvalidActivityOptions(error.clone()),
        Error::InvalidSearchAttributeUpdate(reason) => {
            Error::InvalidSearchAttributeUpdate(reason.clone())
        }
        Error::InvalidMemoUpdate(message) => Error::InvalidMemoUpdate(message.clone()),
        Error::InvalidCooperativeCancellation(message) => {
            Error::InvalidCooperativeCancellation(message.clone())
        }
        _ => return None,
    })
}

/// The members of a command in which the Server takes a NUL character: payloads,
/// and reports of an error.
const ANY_TEXT: [&str; 11] = [
    "arguments",
    "result",
    "failure",
    "exception",
    "causes",
    "error",
    "message",
    "stack_trace",
    "exception_type",
    "exception_class",
    "details",
];

/// Refuse the first text in `commands` that has a NUL character elsewhere. The
/// Server would refuse the whole task, each time.
pub(super) fn check_texts(commands: &[Value]) -> Result<()> {
    for command in commands {
        if let Some((field, text)) = wrong_text(command, "") {
            let step = command["type"].as_str().unwrap_or("workflow");
            return Err(Error::InvalidWorkflowCall(got(
                format_args!("{field} of {step} must not have a NUL character"),
                text,
            )));
        }
    }
    Ok(())
}

fn wrong_text(value: &Value, path: &str) -> Option<(String, String)> {
    let at = |name: &str| match path {
        "" => name.to_owned(),
        path => format!("{path}.{name}"),
    };
    match value {
        Value::String(text) => text.contains('\0').then(|| (path.to_owned(), text.clone())),
        Value::Array(items) => items.iter().find_map(|item| wrong_text(item, path)),
        Value::Object(fields) if !fields.contains_key("codec") => {
            fields.iter().find_map(|(name, value)| {
                if name.contains('\0') {
                    return Some((format!("a name in {path}"), name.clone()));
                }
                let any = ANY_TEXT.contains(&name.as_str());
                (!any).then(|| wrong_text(value, &at(name))).flatten()
            })
        }
        _ => None,
    }
}
