use crate::{
    applied_messages, declared_payload_codec, decode_task_avro_arguments, durable_event_sequence,
    history_signal_events, json, recorded_history_sequence, replay_clock, value_as_u64, AvroValue,
    Error, HistoryEvent, QueryContext, RecordedValue, Result, SignalArguments, UpdateHandler,
    Value, WorkflowTask,
};
use futures_util::task::noop_waker_ref;
use std::{
    collections::HashMap,
    sync::Arc,
    task::{Context, Poll},
};

pub(super) const ARGUMENT_DECODE_FAILED: &str = "update_argument_decode_failed";

pub(super) fn event_id(event: &HistoryEvent) -> Option<&str> {
    event.payload["update_id"]
        .as_str()
        .filter(|id| !id.is_empty())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum SettledArguments {
    Succeeded,
    DecodeRefused,
    ProtectedFailure,
    /// No worker has answered the update yet.
    Unanswered,
}

pub(super) fn settled_arguments(events: &[HistoryEvent]) -> HashMap<String, SettledArguments> {
    let mut settled = HashMap::new();
    for event in events {
        let Some(id) = event_id(event) else { continue };
        match event.event_type.as_str() {
            "UpdateAccepted" | "UpdateApplied" => {
                settled
                    .entry(id.to_owned())
                    .or_insert(SettledArguments::Unanswered);
            }
            "UpdateCompleted" => {
                match answered_arguments(&event.payload) {
                    Some(arguments) => settled.insert(id.to_owned(), arguments),
                    None => settled.remove(id),
                };
            }
            _ => {}
        }
    }
    settled
}

fn answered_arguments(answer: &Value) -> Option<SettledArguments> {
    let exception_type = &answer["exception_type"];
    if answer["failure_id"].is_null() {
        Some(SettledArguments::Succeeded)
    } else if exception_type == ARGUMENT_DECODE_FAILED {
        Some(SettledArguments::DecodeRefused)
    } else if exception_type.is_null() && answer["exception_class"] == "ProtectedUpdateFailed" {
        Some(SettledArguments::ProtectedFailure)
    } else {
        None
    }
}

pub(super) fn accepted_argument_disposition(
    event: &HistoryEvent,
    settled: &HashMap<String, SettledArguments>,
) -> Option<SettledArguments> {
    if matches!(
        event.event_type.as_str(),
        "UpdateAccepted" | "UpdateApplied"
    ) {
        return event_id(event).and_then(|id| settled.get(id).copied());
    }
    None
}

/// The arguments that the workflow sees of an update, or `None` if the update
/// was refused, or this task refuses it.
pub(super) fn visible_arguments(
    history: &[HistoryEvent],
    event: &HistoryEvent,
    codec: &str,
    settled: &HashMap<String, SettledArguments>,
) -> Result<Option<SignalArguments>> {
    let disposition = accepted_argument_disposition(event, settled);
    if event.payload.get("arguments").is_none()
        || disposition == Some(SettledArguments::DecodeRefused)
    {
        return Ok(None);
    }
    let checked = declared_payload_codec(&event.payload, "payload_codec")
        .map(|declared| declared.unwrap_or(codec))
        .and_then(|codec| RecordedValue::checked(history, event, "/arguments", codec));
    match checked {
        Ok(values) => Ok(Some(SignalArguments {
            values,
            history_sequence: recorded_history_sequence(event),
        })),
        Err(_) if disposition == Some(SettledArguments::Unanswered) => Ok(None),
        Err(error) => Err(payload_error(event, error)),
    }
}

pub(super) fn require_committed_payload(
    event: &HistoryEvent,
    settled: &HashMap<String, SettledArguments>,
) -> Result<()> {
    let field = match event.event_type.as_str() {
        "UpdateAccepted" => "arguments",
        "UpdateCompleted" => "result",
        _ => return Ok(()),
    };
    if event.payload.get(field).is_none()
        && event_id(event).and_then(|id| settled.get(id)) == Some(&SettledArguments::Succeeded)
    {
        return Err(replay_fault(event));
    }
    Ok(())
}

pub(super) fn payload_error(event: &HistoryEvent, error: Error) -> Error {
    match event.event_type.as_str() {
        "UpdateAccepted" | "UpdateApplied" | "UpdateCompleted" => replay_fault(event),
        _ => error,
    }
}

fn replay_fault(event: &HistoryEvent) -> Error {
    Error::UpdateReplayFault {
        sequence: event
            .raw
            .get("sequence")
            .and_then(value_as_u64)
            .or_else(|| durable_event_sequence(event)),
        value_kind_mismatch: false,
    }
}

pub(super) fn argument_decode_failure(update_id: &str) -> Value {
    json!({
        "type": "fail_update",
        "update_id": update_id,
        "message": "The worker could not decode the update arguments.",
        "exception_type": ARGUMENT_DECODE_FAILED,
        "non_retryable": true,
    })
}

pub(super) fn task_failure(sequence: Option<u64>) -> Value {
    let mut failure = json!({
        "type": crate::PAYLOAD_TYPE_MISMATCH_FAILURE_TYPE,
        "reason": crate::PAYLOAD_TYPE_MISMATCH,
        "message": "The worker could not decode the recorded update payload.",
    });
    if let Some(sequence) = sequence.and_then(|sequence| i64::try_from(sequence).ok()) {
        failure["sequence"] = json!(sequence);
    }
    failure
}

/// What the handler of an update sees. `history` ends with the update's own
/// `UpdateApplied`, which the handler doesn't see: it answers that update now.
pub(super) fn context(
    task: &WorkflowTask,
    history: &[HistoryEvent],
    update_id: &str,
) -> Result<QueryContext> {
    let before = &history[..history.len().saturating_sub(1)];
    let workflow_input_avro_value =
        decode_task_avro_arguments(task.arguments.as_ref(), &task.payload_codec)?;
    let workflow_input = workflow_input_avro_value.clone().into_json()?;
    let unapplied = applied_messages::unapplied(history);
    let applied: Vec<HistoryEvent> = history
        .iter()
        .filter(|event| {
            event.event_type.starts_with("Signal")
                && event.payload["signal_id"]
                    .as_str()
                    .is_none_or(|id| !unapplied.contains(id))
        })
        .cloned()
        .collect();
    let signal_events = history_signal_events(&applied, &task.payload_codec)?;
    Ok(QueryContext {
        workflow_id: task.workflow_id.clone(),
        run_id: task.run_id.clone(),
        workflow_type: task.workflow_type.clone(),
        run_status: Some("running".to_string()),
        workflow_input,
        workflow_input_avro_value,
        replay_time: replay_clock::update_time(history, update_id),
        history_events: Arc::new(before.to_vec()),
        signal_events: Arc::new(signal_events),
        update_scopes: None,
        read_failure: Arc::default(),
    })
}

pub(super) fn poll_handler(
    handler: &UpdateHandler,
    context: QueryContext,
    arguments: AvroValue,
) -> Poll<Result<AvroValue>> {
    handler(context, arguments)
        .as_mut()
        .poll(&mut Context::from_waker(noop_waker_ref()))
}
