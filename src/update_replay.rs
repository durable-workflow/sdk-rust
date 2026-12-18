use crate::{
    decode_task_avro_arguments, durable_event_sequence, history_signal_events, json, replay_clock,
    value_as_u64, AvroValue, Error, HistoryEvent, QueryContext, Result, UpdateHandler, Value,
    WorkflowTask,
};
use futures_util::task::noop_waker_ref;
use std::{
    collections::HashMap,
    sync::Arc,
    task::{Context, Poll},
};

pub(super) const ARGUMENT_DECODE_FAILED: &str = "update_argument_decode_failed";

pub(super) fn claimed_id(task: &WorkflowTask) -> Option<&str> {
    task.workflow_update_id
        .as_deref()
        .filter(|id| !id.is_empty())
}

pub(super) fn event_id(event: &HistoryEvent) -> Option<&str> {
    event.payload["update_id"]
        .as_str()
        .filter(|id| !id.is_empty())
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum SettledArguments {
    Succeeded,
    DecodeRefused,
    ProtectedFailure,
}

pub(super) fn settled_arguments(events: &[HistoryEvent]) -> HashMap<String, SettledArguments> {
    events
        .iter()
        .filter(|event| event.event_type == "UpdateCompleted")
        .filter_map(|event| {
            let id = event_id(event)?;
            let exception_type = &event.payload["exception_type"];
            let disposition = if event.payload["failure_id"].is_null() {
                SettledArguments::Succeeded
            } else if exception_type == ARGUMENT_DECODE_FAILED {
                SettledArguments::DecodeRefused
            } else if exception_type.is_null()
                && event.payload["exception_class"] == "ProtectedUpdateFailed"
            {
                SettledArguments::ProtectedFailure
            } else {
                return None;
            };
            Some((id.to_owned(), disposition))
        })
        .collect()
}

pub(super) fn accepted_argument_disposition(
    event: &HistoryEvent,
    settled: &HashMap<String, SettledArguments>,
) -> Option<SettledArguments> {
    if event.event_type == "UpdateAccepted" {
        return event_id(event).and_then(|id| settled.get(id).copied());
    }
    None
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

pub(super) fn payload_error(claimed: Option<&str>, event: &HistoryEvent, error: Error) -> Error {
    match event.event_type.as_str() {
        "UpdateAccepted" if claimed.is_some_and(|id| event_id(event) == Some(id)) => {
            Error::UpdateArgumentDecode
        }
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

pub(super) fn context(
    task: &WorkflowTask,
    history: &[HistoryEvent],
    update_id: &str,
) -> Result<QueryContext> {
    let workflow_input_avro_value =
        decode_task_avro_arguments(task.arguments.as_ref(), &task.payload_codec)?;
    let workflow_input = workflow_input_avro_value.clone().into_json()?;
    let signal_events = history_signal_events(history, None, &task.payload_codec)?;
    Ok(QueryContext {
        workflow_id: task.workflow_id.clone(),
        run_id: task.run_id.clone(),
        workflow_type: task.workflow_type.clone(),
        run_status: Some("running".to_string()),
        workflow_input,
        workflow_input_avro_value,
        replay_time: replay_clock::update_time(history, update_id),
        history_events: Arc::new(history.to_vec()),
        signal_events: Arc::new(signal_events),
        update_scopes: None,
        scope_read_failure: Arc::default(),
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
