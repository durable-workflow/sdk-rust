//! The signals and updates that workflow code sees.
//!
//! When the Server hands out a workflow task, it records `SignalApplied` and
//! `UpdateApplied` for what arrived before, in the order of arrival. The
//! workflow sees a message from there on. So a read shows what is applied
//! before the workflow's next recorded step, and everything that is applied
//! once no recorded step follows. Every replay shows the same.

use super::*;

#[derive(Clone, Copy, Debug)]
struct Message {
    /// The event that has the name and the arguments.
    event: usize,
    /// The workflow sees the message in a step recorded after this event.
    applied: usize,
    /// A signal wait that history records took this signal.
    waited: bool,
}

/// The run's applied messages in the order in which they were applied.
#[derive(Debug, Default)]
pub(super) struct Messages {
    signals: Vec<Message>,
    updates: Vec<Message>,
    /// The first event of each step.
    steps: HashMap<u64, usize>,
    /// A condition that is still open sees everything that is applied.
    live: bool,
}

fn text<'a>(event: &'a HistoryEvent, field: &str) -> Option<&'a str> {
    event
        .payload
        .get(field)?
        .as_str()
        .filter(|value| !value.is_empty())
}

fn is_message(event: &HistoryEvent) -> bool {
    matches!(
        event.event_type.as_str(),
        "SignalReceived"
            | "SignalApplied"
            | "UpdateAccepted"
            | "UpdateApplied"
            | "UpdateCompleted"
            | "UpdateRejected"
            | "MessageCursorAdvanced"
    )
}

impl Messages {
    /// Whether history records a new step after the event at `index`.
    pub(super) fn has_step_after(&self, index: usize) -> bool {
        self.steps.values().any(|step| *step > index)
    }

    pub(super) fn read(
        history: &[HistoryEvent],
        commands: &[RecordedCommand],
        earlier: bool,
    ) -> Self {
        let mut steps = HashMap::new();
        for (index, event) in history.iter().enumerate() {
            let sequence = event.payload.get("sequence").and_then(value_as_u64);
            if let Some(sequence) = sequence.filter(|_| !is_message(event)) {
                steps.entry(sequence).or_insert(index);
            }
        }
        let mut positions: Vec<usize> = commands
            .iter()
            .filter_map(|command| steps.get(&command.sequence()).copied())
            .collect();
        positions.sort_unstable();
        // Delete this in the first release after the one for Server 3.77.0.
        let seen = if earlier {
            earlier_histories::first_seen(history, &positions)
        } else {
            HashMap::new()
        };
        let mut arrived: HashMap<&str, usize> = HashMap::new();
        let mut messages = Self {
            steps,
            ..Self::default()
        };
        let mut taken = HashSet::new();
        for (index, event) in history.iter().enumerate() {
            let (id, list) = match event.event_type.as_str() {
                "SignalReceived" | "SignalApplied" => {
                    (text(event, "signal_id"), &mut messages.signals)
                }
                "UpdateAccepted" | "UpdateApplied" => {
                    (text(event, "update_id"), &mut messages.updates)
                }
                _ => continue,
            };
            let Some(id) = id else { continue };
            let arrival = matches!(
                event.event_type.as_str(),
                "SignalReceived" | "UpdateAccepted"
            );
            if arrival {
                arrived.insert(id, index);
                // The step at that position sees the message.
                if let Some(step) = seen.get(id) {
                    taken.insert(id);
                    list.push(Message {
                        event: index,
                        applied: step.saturating_sub(1).max(index),
                        waited: false,
                    });
                }
                continue;
            }
            let source = arrived.get(id).copied().unwrap_or(index);
            let waited = event.event_type == "SignalApplied"
                && ["sequence", "workflow_sequence"].iter().any(|field| {
                    event
                        .payload
                        .get(*field)
                        .is_some_and(|value| !value.is_null())
                });
            if taken.insert(id) {
                list.push(Message {
                    event: source,
                    applied: index,
                    waited,
                });
            } else if let Some(message) = list.iter_mut().find(|message| message.event == source) {
                message.waited |= waited;
            }
        }
        messages.signals.sort_by_key(|message| message.applied);
        messages.updates.sort_by_key(|message| message.applied);
        messages
    }
}

/// The updates that this task has to answer, in the order of the history.
pub(super) fn unanswered(history: &[HistoryEvent]) -> Vec<(usize, &str)> {
    let answered: HashSet<&str> = history
        .iter()
        .filter(|event| event.event_type == "UpdateCompleted")
        .filter_map(|event| text(event, "update_id"))
        .collect();
    history
        .iter()
        .enumerate()
        .filter(|(_, event)| event.event_type == "UpdateApplied")
        .filter_map(|(index, event)| Some((index, text(event, "update_id")?)))
        .filter(|(_, id)| !answered.contains(id))
        .collect()
}

/// The IDs of the signals that aren't applied.
pub(super) fn unapplied(history: &[HistoryEvent]) -> HashSet<&str> {
    let mut waiting = HashSet::new();
    for event in history {
        match event.event_type.as_str() {
            // The `workflow_sequence` shows in a history from 3.76.0 that a
            // condition's wait took the signal.
            "SignalReceived" if event.payload.get("workflow_sequence").is_none() => {
                waiting.extend(text(event, "signal_id"));
            }
            "SignalApplied" | "ConditionWaitSatisfied" => {
                for field in ["signal_id", "workflow_signal_id"] {
                    text(event, field).map(|id| waiting.remove(id));
                }
            }
            _ => {}
        }
    }
    waiting
}

/// Evaluate a condition. `live` is for a wait that is still open.
pub(super) fn evaluate(
    ctx: &WorkflowContext,
    predicate: &(dyn Fn() -> Result<bool> + Send),
    live: bool,
) -> Result<bool> {
    let set = |live| {
        ctx.state
            .lock()
            .map(|mut state| std::mem::replace(&mut state.messages.live, live))
            .map_err(|_| Error::WorkflowStatePoisoned)
    };
    let before = set(live)?;
    let result = {
        let _clock = replay_clock::Guard::unavailable();
        predicate()
    };
    set(before)?;
    result
}

impl WorkflowState {
    /// The name of the received signal `id`.
    pub(super) fn received_signal_name(&self, id: &str) -> Option<&str> {
        self.history_events
            .iter()
            .find(|event| {
                event.event_type == "SignalReceived" && text(event, "signal_id") == Some(id)
            })
            .and_then(|event| text(event, "signal_name"))
    }

    /// The position of the workflow's next recorded step.
    pub(super) fn next_step(&self) -> Option<usize> {
        self.recorded_commands
            .get(self.command_cursor..)?
            .iter()
            .find_map(|command| self.messages.steps.get(&command.sequence()).copied())
    }

    fn visible<'a>(&'a self, messages: &'a [Message]) -> impl Iterator<Item = Message> + 'a {
        let next = self.next_step().filter(|_| !self.messages.live);
        messages
            .iter()
            .copied()
            .filter(move |message| next.is_none_or(|next| message.applied < next))
    }

    pub(super) fn visible_signals<'a>(
        &'a self,
        name: &'a str,
    ) -> impl Iterator<Item = &'a HistoryEvent> + 'a {
        self.visible(&self.messages.signals)
            .map(|message| &self.history_events[message.event])
            .filter(move |event| text(event, "signal_name") == Some(name))
    }

    pub(super) fn visible_updates<'a>(
        &'a self,
        name: &'a str,
    ) -> impl Iterator<Item = &'a HistoryEvent> + 'a {
        self.visible(&self.messages.updates)
            .map(|message| &self.history_events[message.event])
            .filter(move |event| text(event, "update_name") == Some(name))
    }

    /// The oldest applied signal that no wait returned, if this one or a later
    /// one wasn't returned yet.
    pub(super) fn early_signal(&self, name: &str) -> Result<Option<EarlySignal>> {
        let last = self.taken_signals.get(name).copied();
        let Some(event) = self
            .visible(&self.messages.signals)
            .filter(|message| !message.waited)
            .map(|message| &self.history_events[message.event])
            .filter(|event| text(event, "signal_name") == Some(name))
            .find(|event| recorded_history_sequence(event) > last)
        else {
            return Ok(None);
        };
        self.untaken_signal(name, text(event, "signal_id").unwrap_or_default())
    }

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

    /// Whether a signal of this name has arrived that no wait has returned and
    /// that the Server hasn't applied yet. A wait that opens takes it.
    pub(super) fn has_waiting_signal(&self, name: &str) -> bool {
        let waiting = unapplied(&self.history_events);
        self.history_events.iter().any(|event| {
            event.event_type == "SignalReceived"
                && text(event, "signal_name") == Some(name)
                && text(event, "signal_id").is_some_and(|id| waiting.contains(id))
        })
    }

    /// Consumes a signal that arrived before the call that returns it.
    pub(super) fn take_early_signal(
        &mut self,
        name: &str,
        arguments: &SignalArguments,
    ) -> Result<()> {
        self.consume_turn_signal(arguments.history_sequence, &[]);
        self.consume_signal_delivery(arguments.history_sequence, &[]);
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

/// A signal that no wait has returned yet.
///
/// `wait_signal` returns it at once and opens no wait. Because nothing else
/// would show that in history, the worker records which signal the call took,
/// as a side effect that only this module writes and reads.
pub(super) struct EarlySignal {
    pub(super) id: String,
    pub(super) arguments: SignalArguments,
}

/// The only key of the recorded side effect. Its value is the signal's ID.
const TAKEN: &str = "durable_workflow.signal_taken";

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
pub(super) fn take_record(id: &str) -> AvroValue {
    AvroValue::Map([(TAKEN.to_owned(), AvroValue::String(id.to_owned()))].into())
}
