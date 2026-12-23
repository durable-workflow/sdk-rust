//! `wait_signal` and a signal that the run already has (sdk-rust#680).
//!
//! A signal can arrive while the workflow does something else, and the Server
//! then records `SignalApplied` before any wait opens. `wait_signal` returns
//! that signal at once and opens no wait. Because nothing else would show that
//! in history, the worker records which signal the call took, as a side effect
//! that only this module writes and reads.
//!
//! Releases up to 6.11.0 took only the signal that came with the current task,
//! and recorded nothing. Such a run is recognized by the next step: the task
//! that applied the signal also recorded that step. A wait that an earlier
//! release opened although a signal was there stays as it is.

use crate::{
    recorded_history_sequence, value_as_u64, AvroValue, HistoryEvent, RecordedCommand, Result,
    SignalArguments, WorkflowState,
};

/// The only key of the recorded side effect. Its value is the signal's ID.
const TAKEN: &str = "durable_workflow.signal_taken";

/// A signal that no wait has returned yet.
pub(super) struct EarlySignal {
    pub(super) id: String,
    pub(super) arguments: SignalArguments,
}

/// The ID of the signal that a recorded side effect says was taken.
pub(super) fn taken_id(value: &AvroValue) -> Option<&str> {
    let AvroValue::Map(entries) = value else {
        return None;
    };
    match entries.get(TAKEN) {
        Some(AvroValue::String(id)) if entries.len() == 1 => Some(id),
        _ => None,
    }
}

/// The side effect that records that signal `id` was taken.
pub(super) fn record(id: &str) -> AvroValue {
    AvroValue::Map([(TAKEN.to_owned(), AvroValue::String(id.to_owned()))].into())
}

fn text<'a>(event: &'a HistoryEvent, field: &str) -> Option<&'a str> {
    event.payload.get(field).and_then(|value| value.as_str())
}

fn task_id(event: &HistoryEvent) -> Option<&str> {
    event.payload.get("task")?.get("id")?.as_str()
}

/// Whether the Server applied a signal without giving it to a recorded wait.
fn applied_without_wait(event: &HistoryEvent) -> bool {
    event.event_type == "SignalApplied"
        && event.payload.get("sequence").is_none()
        && event.payload.get("workflow_sequence").is_none()
}

fn is_closed(event: &HistoryEvent) -> bool {
    matches!(
        event.event_type.as_str(),
        "WorkflowCompleted"
            | "WorkflowFailed"
            | "WorkflowCancelled"
            | "WorkflowTerminated"
            | "WorkflowContinuedAsNew"
    )
}

impl WorkflowState {
    /// The received signal `id`, if no earlier `wait_signal` has returned it or
    /// a later one of the same name.
    pub(super) fn untaken_signal(&self, name: &str, id: &str) -> Result<Option<EarlySignal>> {
        let Some(event) = self.history_events.iter().find(|event| {
            event.event_type == "SignalReceived"
                && text(event, "signal_id") == Some(id)
                && text(event, "signal_name") == Some(name)
        }) else {
            return Ok(None);
        };
        let sequence = recorded_history_sequence(event);
        if sequence.is_none() || sequence <= self.taken_signals.get(name).copied() {
            return Ok(None);
        }
        Ok(Some(EarlySignal {
            id: id.to_owned(),
            arguments: SignalArguments::from_event(event, &self.payload_codec, sequence)?,
        }))
    }

    /// The oldest signal that the run already has and that no wait returned:
    /// one that was applied before, or the one that came with this task.
    pub(super) fn early_signal(&self, name: &str) -> Result<Option<EarlySignal>> {
        let resumed = self
            .resume_signal
            .as_ref()
            .filter(|signal| signal.signal_name == name)
            .and_then(|signal| signal.arguments.history_sequence);
        for event in self.history_events.iter() {
            if event.event_type != "SignalReceived" || text(event, "signal_name") != Some(name) {
                continue;
            }
            let Some(id) = text(event, "signal_id") else {
                continue;
            };
            let applied = self
                .history_events
                .iter()
                .any(|event| applied_without_wait(event) && text(event, "signal_id") == Some(id));
            if !applied && (resumed.is_none() || recorded_history_sequence(event) != resumed) {
                continue;
            }
            if let Some(signal) = self.untaken_signal(name, id)? {
                return Ok(Some(signal));
            }
        }
        Ok(None)
    }

    /// Whether a signal has arrived that the Server hasn't applied yet. It gets
    /// a workflow task of its own, unless it came with this one.
    pub(super) fn awaits_signal_delivery(&self, name: &str) -> bool {
        let resumed = self
            .resume_signal
            .as_ref()
            .and_then(|signal| signal.arguments.history_sequence);
        self.history_events.iter().any(|event| {
            event.event_type == "SignalReceived"
                && text(event, "signal_name") == Some(name)
                && (resumed.is_none() || recorded_history_sequence(event) != resumed)
                && !self.history_events.iter().any(|applied| {
                    applied.event_type == "SignalApplied"
                        && text(applied, "signal_id") == text(event, "signal_id")
                })
        })
    }

    /// The signal that this call took when it first ran, if the next recorded
    /// step isn't a wait. The flag says whether that step is its own record.
    pub(super) fn recorded_early_signal(
        &self,
        name: &str,
        next: &RecordedCommand,
    ) -> Result<Option<(EarlySignal, bool)>> {
        if let RecordedCommand::SideEffect { value, .. } = next {
            if let Some(id) = taken_id(value) {
                return Ok(self.untaken_signal(name, id)?.map(|signal| (signal, true)));
            }
        }
        // The step's number, not the event's position in history.
        let step = Some(next.sequence());
        let task = self
            .history_events
            .iter()
            .find(|event| event.payload.get("sequence").and_then(value_as_u64) == step)
            .and_then(task_id);
        self.signal_applied_by(name, task)
            .map(|signal| signal.map(|signal| (signal, false)))
    }

    /// The signal that a run took in its last task, which also closed it.
    pub(super) fn early_signal_of_closed_run(&self, name: &str) -> Result<Option<EarlySignal>> {
        let closed = self.history_events.iter().find(|event| is_closed(event));
        self.signal_applied_by(name, closed.and_then(task_id))
    }

    /// Releases up to 6.11.0: the signal applied by the task with this ID.
    fn signal_applied_by(&self, name: &str, task: Option<&str>) -> Result<Option<EarlySignal>> {
        let Some(task) = task else {
            return Ok(None);
        };
        let id = self
            .history_events
            .iter()
            .filter(|event| applied_without_wait(event) && task_id(event) == Some(task))
            .filter(|event| text(event, "signal_name") == Some(name))
            .find_map(|event| text(event, "signal_id"));
        id.map_or(Ok(None), |id| self.untaken_signal(name, id))
    }

    /// Consumes a signal that arrived before the call that returns it.
    pub(super) fn take_early_signal(
        &mut self,
        name: &str,
        arguments: &SignalArguments,
    ) -> Result<()> {
        if self
            .resume_signal
            .as_ref()
            .is_some_and(|signal| signal.arguments.history_sequence == arguments.history_sequence)
        {
            self.resume_signal = None;
        }
        if let Some(turn) = self.turn_replay.as_mut() {
            turn.consume_early_signal(arguments.history_sequence)?;
        }
        self.consume_signal_delivery(None, arguments.history_sequence, &[]);
        self.signal_taken(name, arguments);
        Ok(())
    }

    /// Remembers what a wait returned, so that a later wait returns a newer signal.
    pub(super) fn signal_taken(&mut self, name: &str, arguments: &SignalArguments) {
        if let Some(sequence) = arguments.history_sequence {
            let last = self.taken_signals.entry(name.to_owned()).or_default();
            *last = (*last).max(sequence);
        }
    }
}
