use crate::{
    declared_payload_codec, decode_task_avro_arguments, decode_wire_avro_value,
    durable_event_sequence, encode_typed_envelope, history_signal_events, json, replay_clock,
    value_as_u64, AvroValue, Error, HistoryEvent, QueryContext, Result, UpdateHandler, Value,
    Worker, WorkflowTask,
};
use futures_util::task::noop_waker_ref;
use std::{
    collections::HashMap,
    panic::{catch_unwind, AssertUnwindSafe},
    sync::Arc,
    task::{Context, Poll},
};

pub(super) const ARGUMENT_DECODE_FAILED: &str = "update_argument_decode_failed";
pub(super) const HANDLER_UNAVAILABLE: &str = "update_handler_unavailable";
pub(super) const RECORDED_DETAIL_MISMATCH: &str = "recorded_command_detail_mismatch";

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

pub(super) fn is_claimed_argument(task: &WorkflowTask, event: &HistoryEvent) -> bool {
    event.event_type == "UpdateAccepted"
        && claimed_id(task).is_some_and(|id| event_id(event) == Some(id))
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum SettledArguments {
    DecodeRefused,
    ProtectedFailure,
}

pub(super) fn settled_arguments(events: &[HistoryEvent]) -> HashMap<String, SettledArguments> {
    events
        .iter()
        .filter(|event| {
            event.event_type == "UpdateCompleted" && !event.payload["failure_id"].is_null()
        })
        .filter_map(|event| {
            let id = event_id(event)?;
            let exception_type = &event.payload["exception_type"];
            let disposition = if exception_type == ARGUMENT_DECODE_FAILED {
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

pub(super) fn payload_error(claimed: Option<&str>, event: &HistoryEvent, error: Error) -> Error {
    match event.event_type.as_str() {
        "UpdateAccepted" if claimed.is_some_and(|id| event_id(event) == Some(id)) => {
            Error::UpdateArgumentDecode
        }
        "UpdateAccepted" | "UpdateApplied" | "UpdateCompleted" => {
            replay_fault(crate::PAYLOAD_TYPE_MISMATCH, event)
        }
        _ => error,
    }
}

pub(super) fn replay_fault(reason: &'static str, event: &HistoryEvent) -> Error {
    Error::UpdateReplayFault {
        reason,
        sequence: event
            .raw
            .get("sequence")
            .and_then(value_as_u64)
            .or_else(|| durable_event_sequence(event)),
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

pub(super) fn task_failure(reason: &str, sequence: Option<u64>) -> Value {
    let (kind, message) = match reason {
        HANDLER_UNAVAILABLE => (
            "RustUpdateHandlerUnavailable",
            "The worker has no handler for the recorded update.",
        ),
        RECORDED_DETAIL_MISMATCH => (
            "NonDeterministicReplay",
            "The recorded update result did not match this replay.",
        ),
        _ => (
            "RustWorkflowPayloadTypeMismatch",
            "The worker could not decode the recorded update payload.",
        ),
    };
    let mut failure = json!({"type": kind, "message": message, "reason": reason});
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

impl Worker {
    pub(super) fn verify_recorded_updates(&self, task: &WorkflowTask) -> Result<()> {
        let mut admissions = HashMap::new();
        for (index, event) in task.history_events.iter().enumerate() {
            let Some(id) = event_id(event) else { continue };
            match event.event_type.as_str() {
                "UpdateAccepted" => {
                    admissions.insert(id, index);
                }
                "UpdateCompleted" if event.payload["failure_id"].is_null() => {
                    if let Some(accepted_index) = admissions.remove(id) {
                        self.verify_recorded_update(
                            task,
                            &task.history_events[..=accepted_index],
                            event,
                            id,
                        )?;
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn verify_recorded_update(
        &self,
        task: &WorkflowTask,
        history: &[HistoryEvent],
        completed: &HistoryEvent,
        update_id: &str,
    ) -> Result<()> {
        let accepted = history
            .last()
            .expect("admission is the last event in the replay prefix");
        let name = accepted.payload["update_name"].as_str().unwrap_or_default();
        let handler = self
            .updates
            .get(&task.workflow_type)
            .and_then(|handlers| handlers.get(name))
            .ok_or_else(|| replay_fault(HANDLER_UNAVAILABLE, accepted))?;
        let input_codec = declared_payload_codec(&accepted.payload, "payload_codec")?
            .unwrap_or(&task.payload_codec);
        let arguments = decode_task_avro_arguments(accepted.payload.get("arguments"), input_codec)
            .map_err(|_| replay_fault(crate::PAYLOAD_TYPE_MISMATCH, accepted))?;
        let result_codec = declared_payload_codec(&completed.payload, "payload_codec")?
            .unwrap_or(&task.payload_codec);
        let result_envelope = completed
            .payload
            .get("result")
            .ok_or_else(|| replay_fault(crate::PAYLOAD_TYPE_MISMATCH, completed))?;
        let result = decode_wire_avro_value(result_envelope, result_codec)
            .map_err(|_| replay_fault(crate::PAYLOAD_TYPE_MISMATCH, completed))?;
        let context = context(task, history, update_id)?;
        match catch_unwind(AssertUnwindSafe(|| {
            poll_handler(handler, context, arguments)
        })) {
            Ok(Poll::Ready(Err(Error::UpdateArgumentDecode))) => {
                Err(replay_fault(crate::PAYLOAD_TYPE_MISMATCH, accepted))
            }
            Ok(Poll::Ready(Ok(recomputed)))
                if recomputed == result
                    && encode_typed_envelope(&recomputed, result_codec).is_ok() =>
            {
                Ok(())
            }
            _ => Err(replay_fault(RECORDED_DETAIL_MISMATCH, accepted)),
        }
    }
}
