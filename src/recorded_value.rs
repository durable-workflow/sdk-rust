//! Values that a run has recorded.
//!
//! A value takes many times the memory of its payload. So the replay doesn't
//! decode what the whole history holds. A value stays there as it is until the
//! workflow reads it, and then belongs to the workflow.

use super::*;

/// A result, or the arguments of a message.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum RecordedValue {
    /// The payload in the event at this position of the replayed history.
    InHistory {
        event: usize,
        /// The payload's place in the event, as a JSON pointer.
        place: &'static str,
    },
    /// The value itself: a local activity has just returned it.
    Here(AvroValue),
}

impl RecordedValue {
    /// The payload at `place` in `event`, which is one of `history`. A payload
    /// that can't be read is an error now, and not only when it's read.
    pub(super) fn checked(
        history: &[HistoryEvent],
        event: &HistoryEvent,
        place: &'static str,
        codec: &str,
    ) -> Result<Self> {
        check_wire_avro_value(event.payload.pointer(place).unwrap_or(&Value::Null), codec)?;
        Ok(Self::InHistory {
            event: position(history, event),
            place,
        })
    }

    /// Decodes the value. `history` is the one that it was recorded in.
    pub(super) fn read(self, history: &[HistoryEvent]) -> Result<AvroValue> {
        match self {
            Self::Here(value) => Ok(value),
            Self::InHistory { event, place } => {
                let payload = &history[event].payload;
                decode_wire_avro_value(
                    payload.pointer(place).unwrap_or(&Value::Null),
                    declared_payload_codec(payload, "payload_codec")?.unwrap_or(DEFAULT_CODEC),
                )
            }
        }
    }
}

/// The position of `event`, which is one of `history`.
pub(super) fn position(history: &[HistoryEvent], event: &HistoryEvent) -> usize {
    history.partition_point(|other| std::ptr::from_ref(other) < std::ptr::from_ref(event))
}

/// What a child workflow returned.
#[derive(Clone, Debug)]
pub(super) struct RecordedChild {
    pub(super) parent: WorkflowIdentity,
    pub(super) child: WorkflowIdentity,
    pub(super) child_workflow_type: Option<String>,
    pub(super) result: RecordedValue,
}

impl RecordedChild {
    pub(super) fn read(self, history: &[HistoryEvent]) -> Result<ChildWorkflowAvroResult> {
        Ok(ChildWorkflowAvroResult {
            parent: self.parent,
            child: self.child,
            child_workflow_type: self.child_workflow_type,
            result: self.result.read(history)?,
        })
    }
}

/// What a finished member of a group or race returned. The others can still be
/// open, and the workflow gets nothing before they end.
#[derive(Clone, Debug)]
pub(super) enum MemberResult {
    Activity(RecordedValue),
    ChildWorkflow(RecordedChild),
    /// A timer, a condition or a signal.
    Other(ParallelAvroResult),
}

impl MemberResult {
    pub(super) fn read(self, history: &[HistoryEvent]) -> Result<ParallelAvroResult> {
        match self {
            Self::Activity(value) => value.read(history).map(ParallelAvroResult::Activity),
            Self::ChildWorkflow(child) => {
                child.read(history).map(ParallelAvroResult::ChildWorkflow)
            }
            Self::Other(result) => Ok(result),
        }
    }
}
