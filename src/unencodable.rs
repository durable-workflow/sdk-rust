//! Values of a workflow's code that no payload can hold.
//!
//! That is a mistake in the code, so it fails the workflow task, whatever the
//! workflow does with the error, and the run goes on with corrected code.

use super::*;

/// `value`, if a payload can hold it: it isn't nested too deeply, and its
/// doubles are finite.
pub(super) fn checked(value: AvroValue) -> Result<AvroValue> {
    avro_decode::value_depth(&value)?;
    Ok(value)
}

/// How deep a heartbeat's details nest, their outermost list or map included.
/// The Server refuses requests with much deeper JSON.
const HEARTBEAT_LEVELS: usize = 16;

/// A heartbeat's `details`, if the next attempt can read them.
pub(super) fn heartbeat_details<T: Serialize>(details: &T) -> Result<AvroValue> {
    fn within(value: &AvroValue, levels: usize) -> bool {
        match value {
            AvroValue::Array(items) => {
                levels > 0 && items.iter().all(|item| within(item, levels - 1))
            }
            AvroValue::Map(items) => {
                levels > 0 && items.values().all(|item| within(item, levels - 1))
            }
            _ => true,
        }
    }
    let details = checked(AvroValue::from_serialize(details)?)?;
    if within(&details, HEARTBEAT_LEVELS) {
        return Ok(details);
    }
    Err(Error::Codec(format!(
        "nesting_too_deep: a heartbeat's details nest more than {HEARTBEAT_LEVELS} levels deep"
    )))
}

impl WorkflowContext {
    /// The encoded value, once it's sure that a payload can hold it. Otherwise
    /// the task fails.
    pub(crate) fn encodable(&self, encoded: Result<AvroValue>) -> Result<AvroValue> {
        let encoded = encoded.and_then(checked);
        if let Err(error) = &encoded {
            self.refuse_value(error);
        }
        encoded
    }

    /// Fail the task if the arguments of a member can't be encoded. A
    /// [`ParallelOperation`] is made without a context.
    pub(super) fn encodable_members<'a>(
        &self,
        operations: impl IntoIterator<Item = &'a ParallelOperation>,
    ) {
        for operation in operations {
            match operation {
                ParallelOperation::Activity {
                    arguments: Err(error),
                    ..
                }
                | ParallelOperation::ChildWorkflow {
                    arguments: Err(error),
                    ..
                } => self.refuse_value(error),
                ParallelOperation::Group(members) => self.encodable_members(members),
                _ => {}
            }
        }
    }

    pub(super) fn refuse_value(&self, error: &Error) {
        if let Ok(mut state) = self.state.lock() {
            let message = reportable_error_message(error, state.payloads_protected);
            state.refuse_step(Error::UnencodableValue(message));
        }
    }
}

/// The same for a value that is larger than the Server takes.
pub(super) fn too_large(error: Error) -> Error {
    match error {
        Error::Codec(message) => Error::UnencodableValue(message),
        error => error,
    }
}

/// The error of the first item whose payload couldn't be encoded.
pub(super) fn stream_item(items: &[WorkflowStreamAppendItem]) -> Option<Error> {
    let (index, reason) = items
        .iter()
        .enumerate()
        .find_map(|(index, item)| Some((index, item.encode_error.as_ref()?)))?;
    Some(Error::Codec(format!(
        "workflow stream item {index}: {reason}"
    )))
}

/// What the Server records if `error` is about such a value.
pub(super) fn task_failure(error: &Error, protection: bool) -> Option<Value> {
    let unencodable = matches!(
        error,
        Error::UnencodableValue(_)
            | Error::HandlerType {
                handler_kind: HandlerKind::Workflow,
                value_kind: HandlerValueKind::Result,
                ..
            }
    );
    unencodable.then(|| {
        json!({
            "message": reportable_error_message(error, protection),
            "type": "PayloadEncodeFailure",
            "reason": "payload_encode_failed",
        })
    })
}
