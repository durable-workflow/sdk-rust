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
    /// The step whose wait the Server gave this signal to, unless the workflow
    /// had left that wait.
    wait: Option<u64>,
    /// The place of its receipt in the history.
    received: Option<u64>,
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
    by_name: HashMap<String, MessagesOfOneName>,
    updates_by_name: HashMap<String, MessagesOfOneName>,
    settled_updates: HashMap<String, update_replay::SettledArguments>,
    /// The signal that the Server gave to the wait at each step.
    given: HashMap<u64, usize>,
    /// The receipts by signal ID and by their place in the history.
    receipts: HashMap<String, usize>,
    received_at: HashMap<u64, usize>,
    /// The places of the receipts that were read with a type.
    pub(super) typed: HashSet<u64>,
    /// How far each stream was read, and the event that says so.
    pub(super) stream_cursors: HashMap<String, Vec<(usize, u64)>>,
}

#[derive(Debug, Default)]
struct MessagesOfOneName {
    /// Positions in the list of signals or updates.
    all: Vec<usize>,
    /// A wait has returned all signals before this one, or later ones.
    unread: usize,
    /// The arguments of the first messages, as far as the workflow read them.
    decoded: Vec<Option<SignalArguments>>,
    /// Positions in `decoded` whose entry is `Some(_)` (non-refused updates).
    valid: Vec<usize>,
}

#[derive(Clone, Copy)]
pub(super) enum MessageKind {
    Signal,
    Update,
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
            | "SignalRejected"
    )
}

/// The first event of each step.
pub(super) fn first_events_of_steps(history: &[HistoryEvent]) -> HashMap<u64, usize> {
    let mut steps = HashMap::new();
    for (index, event) in history.iter().enumerate() {
        let sequence = event.payload.get("sequence").and_then(value_as_u64);
        if let Some(sequence) = sequence.filter(|_| !is_message(event)) {
            steps.entry(sequence).or_insert(index);
        }
    }
    steps
}

impl Messages {
    pub(super) fn read(history: &[HistoryEvent], commands: &[RecordedCommand]) -> Self {
        let steps = first_events_of_steps(history);
        let mut positions: Vec<usize> = commands
            .iter()
            .filter_map(|command| steps.get(&command.sequence()).copied())
            .collect();
        positions.sort_unstable();
        let left = LeftWaits::read(history);
        let mut arrived: HashMap<&str, usize> = HashMap::new();
        let mut messages = Self {
            steps,
            settled_updates: update_replay::settled_arguments(history),
            ..Self::default()
        };
        let mut taken: HashMap<&str, usize> = HashMap::new();
        for (index, event) in history.iter().enumerate() {
            messages.note(index, event);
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
                continue;
            }
            let source = arrived.get(id).copied().unwrap_or(index);
            let wait = ["sequence", "workflow_sequence"]
                .iter()
                .find_map(|field| event.payload.get(*field).and_then(value_as_u64))
                .filter(|_| event.event_type == "SignalApplied" && !left.contains(event, index));
            if let Some(message) = taken.get(id).map(|position| &mut list[*position]) {
                message.wait = message.wait.or(wait);
            } else {
                taken.insert(id, list.len());
                list.push(Message {
                    event: source,
                    applied: index,
                    wait,
                    received: recorded_history_sequence(&history[source]),
                });
            }
        }
        messages.signals.sort_by_key(|message| message.applied);
        messages.updates.sort_by_key(|message| message.applied);
        for (position, message) in messages.updates.iter().enumerate() {
            if let Some(name) = text(&history[message.event], "update_name") {
                let updates = messages.updates_by_name.entry(name.to_owned());
                updates.or_default().all.push(position);
            }
        }
        for (position, message) in messages.signals.iter().enumerate() {
            if let Some(name) = text(&history[message.event], "signal_name") {
                let signals = messages.by_name.entry(name.to_owned()).or_default();
                signals.all.push(position);
            }
            if let Some(wait) = message.wait {
                messages.given.entry(wait).or_insert(position);
            }
        }
        messages
    }

    /// Notes what a read looks up, so that no read has to search the history.
    fn note(&mut self, index: usize, event: &HistoryEvent) {
        match event.event_type.as_str() {
            "SignalReceived" => {
                if let Some(id) = text(event, "signal_id") {
                    self.receipts.entry(id.to_owned()).or_insert(index);
                }
                if let Some(place) = recorded_history_sequence(event) {
                    self.received_at.entry(place).or_insert(index);
                }
            }
            "MessageCursorAdvanced" => {
                let position = event.payload["new_position"].as_u64();
                if let Some((stream, position)) = text(event, "stream_key").zip(position) {
                    let cursors = self.stream_cursors.entry(stream.to_owned()).or_default();
                    cursors.push((index, position));
                }
            }
            _ => {}
        }
    }

    /// The receipt that stands at this place in the history.
    pub(super) fn receipt_at(&self, place: u64) -> Option<usize> {
        self.received_at.get(&place).copied()
    }
}

/// The signal waits that the workflow left before their signal reached it: a
/// cancellation was delivered there, or the wait's race was decided. The next
/// wait for the name returns such a signal.
#[derive(Default)]
struct LeftWaits {
    cancelled: HashSet<u64>,
    /// The event that decided each race and its winning member's step range, by
    /// the race's first step.
    decided: HashMap<u64, (usize, Option<(u64, u64)>)>,
}

impl LeftWaits {
    fn read(history: &[HistoryEvent]) -> Self {
        let mut left = Self::default();
        for (index, event) in history.iter().enumerate() {
            match event.event_type.as_str() {
                "CooperativeCancellationDelivered" | "CancellationScopeDelivered" => {
                    left.cancelled.extend(event.payload["sequence"].as_u64());
                }
                "SelectionResolved" => {
                    if let Some(race) = event.payload["selection_group_base_sequence"].as_u64() {
                        let winner = event.payload["member_base_sequence"].as_u64().map(|base| {
                            let size = event.payload["member_size"].as_u64().unwrap_or(1);
                            (base, base.saturating_add(size))
                        });
                        left.decided.entry(race).or_insert((index, winner));
                    }
                }
                _ => {}
            }
        }
        left
    }

    fn contains(&self, applied: &HistoryEvent, index: usize) -> bool {
        let field = |name: &str| applied.payload[name].as_u64();
        let race = field("parallel_group_base_sequence");
        let mut steps = field("sequence").into_iter().chain(race);
        steps.any(|step| self.cancelled.contains(&step))
            || race
                .and_then(|race| self.decided.get(&race))
                .is_some_and(|(decided, winner)| {
                    *decided < index
                        || field("sequence").is_some_and(|sequence| {
                            winner.is_some_and(|(start, end)| sequence < start || sequence >= end)
                        })
                })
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
            "SignalReceived" => {
                waiting.extend(text(event, "signal_id"));
            }
            "SignalApplied" => {
                text(event, "signal_id").map(|id| waiting.remove(id));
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
    pub(super) fn stream_positions(&self) -> StreamPositions {
        let list = |positions: &HashMap<String, u64>, field: &str| {
            let mut positions: Vec<_> = positions.iter().collect();
            positions.sort_by_key(|(name, _)| *name);
            let entry = |(name, position)| json!({"stream_name": name, field: position});
            positions.into_iter().map(entry).collect()
        };
        (
            list(&self.message_stream_cursors, "through_position"),
            list(&self.message_stream_waits, "after_position"),
        )
    }

    /// The receipt at this place, if no recorded step follows its application
    /// and no typed read has shown that its arguments fit.
    pub(super) fn new_signal(&self, place: u64) -> Option<&HistoryEvent> {
        let messages = &self.messages;
        let mut signals = messages.signals.iter();
        let signal = signals.find(|signal| signal.received == Some(place))?;
        let last = messages.steps.values().max();
        let new = last.is_none_or(|last| signal.applied > *last);
        (new && !messages.typed.contains(&place)).then(|| &self.history_events[signal.event])
    }

    /// The name of the received signal `id`.
    pub(super) fn received_signal_name(&self, id: &str) -> Option<&str> {
        let receipt = *self.messages.receipts.get(id)?;
        text(&self.history_events[receipt], "signal_name")
    }

    /// The position of the workflow's next recorded step.
    pub(super) fn next_step(&self) -> Option<usize> {
        self.recorded_commands
            .get(self.command_cursor..)?
            .iter()
            .find_map(|command| self.messages.steps.get(&command.sequence()).copied())
    }

    /// Fails the task at a new wait or read for a signal that the worker didn't
    /// declare with `worker.declare_workflow_signals(...)`, also if the
    /// workflow's code handles the error.
    pub(super) fn ensure_signal_declared(&mut self, signal_name: &str) -> Result<()> {
        if signal_name == crate::MESSAGE_STREAM_SIGNAL {
            return Ok(());
        }
        let Some((workflow_type, declared)) = &self.declared_signals else {
            return Ok(());
        };
        if declared.iter().any(|name| name == signal_name) {
            return Ok(());
        }
        let error = || Error::UndeclaredSignal {
            workflow_type: workflow_type.clone(),
            signal_name: signal_name.to_string(),
        };
        let (fault, error) = (error(), error());
        self.refuse_step(fault);
        Err(error)
    }

    fn check_signal_read_declared(&mut self, kind: MessageKind, name: &str) -> Result<()> {
        if matches!(kind, MessageKind::Signal)
            && !self.evaluating_recorded_wait
            && self.command_cursor >= self.recorded_commands.len()
            && !self.messages.by_name.contains_key(name)
        {
            self.ensure_signal_declared(name)?;
        }
        Ok(())
    }

    /// The arguments of the visible signals or updates of this name. Each one is
    /// decoded once in a replay. `None` stands for an update that was refused.
    pub(super) fn visible_arguments(
        &mut self,
        kind: MessageKind,
        name: &str,
    ) -> Result<&[Option<SignalArguments>]> {
        self.check_signal_read_declared(kind, name)?;
        let next = self.next_step().filter(|_| !self.messages.live);
        let messages = &mut self.messages;
        let (list, names) = match kind {
            MessageKind::Signal => (&messages.signals, &mut messages.by_name),
            MessageKind::Update => (&messages.updates, &mut messages.updates_by_name),
        };
        let Some(named) = names.get_mut(name) else {
            return Ok(&[]);
        };
        let applied = |position: &usize| list[*position].applied;
        let visible = named
            .all
            .partition_point(|position| next.is_none_or(|next| applied(position) < next));
        while named.decoded.len() < visible {
            let message = list[named.all[named.decoded.len()]];
            let event = &self.history_events[message.event];
            let arguments = match kind {
                MessageKind::Signal => {
                    let place = message.received;
                    let codec = &self.payload_codec;
                    Ok(Some(SignalArguments::from_event(event, codec, place)))
                }
                MessageKind::Update => update_replay::visible_arguments(
                    event,
                    &self.payload_codec,
                    &messages.settled_updates,
                ),
            };
            let arguments = arguments?;
            if arguments.is_some() {
                named.valid.push(named.decoded.len());
            }
            named.decoded.push(arguments);
        }
        Ok(&named.decoded[..visible])
    }

    /// How many signals or non-refused updates of this name are visible here.
    pub(super) fn visible_count(&mut self, kind: MessageKind, name: &str) -> Result<usize> {
        self.check_signal_read_declared(kind, name)?;
        let next = self.next_step().filter(|_| !self.messages.live);
        let (list, names) = match kind {
            MessageKind::Signal => (&self.messages.signals, &self.messages.by_name),
            MessageKind::Update => (&self.messages.updates, &self.messages.updates_by_name),
        };
        let Some(named) = names.get(name) else {
            return Ok(0);
        };
        let visible = named
            .all
            .partition_point(|position| next.is_none_or(|next| list[*position].applied < next));
        if matches!(kind, MessageKind::Signal) {
            return Ok(visible);
        }
        let _ = self.visible_arguments(kind, name)?;
        let named = &self.messages.updates_by_name[name];
        Ok(named.valid.partition_point(|&index| index < visible))
    }

    /// The `index`-th visible signal or non-refused update of this name.
    pub(super) fn visible_argument_at(
        &mut self,
        kind: MessageKind,
        name: &str,
        index: usize,
    ) -> Result<Option<SignalArguments>> {
        let visible = self.visible_arguments(kind, name)?.len();
        let names = match kind {
            MessageKind::Signal => &self.messages.by_name,
            MessageKind::Update => &self.messages.updates_by_name,
        };
        let Some(named) = names.get(name) else {
            return Ok(None);
        };
        let position = match kind {
            MessageKind::Signal => (index < visible).then_some(index),
            MessageKind::Update => named.valid.get(index).copied().filter(|&pos| pos < visible),
        };
        Ok(position.and_then(|pos| named.decoded[pos].clone()))
    }

    /// Whether the wait that took this signal still counted for the workflow.
    pub(super) fn wait_returns(&self, signal: &SignalArguments) -> bool {
        self.messages
            .signals
            .iter()
            .any(|message| message.wait.is_some() && message.received == signal.history_sequence)
    }

    /// Whether a wait that is still open has this signal.
    fn is_waited_for(&self, message: &Message) -> bool {
        message
            .wait
            .is_some_and(|wait| !self.returned_waits.contains(&wait))
    }

    /// What the wait at step `sequence` returns: the signal that was applied
    /// first, of those that it was given and those that no other wait has. The
    /// Server can apply a signal without giving it to the wait that is open.
    pub(super) fn signal_at_wait(
        &mut self,
        name: &str,
        sequence: u64,
        given: Option<SignalArguments>,
    ) -> Result<Option<SignalArguments>> {
        let own = self.messages.given.get(&sequence).copied();
        let own = own.filter(|position| self.is_visible(&self.messages.signals[*position]));
        let first = own.into_iter().chain(self.first_unread(name)).min();
        let returned = match first {
            Some(position) => {
                let message = self.messages.signals[position];
                Some(SignalArguments::from_event(
                    &self.history_events[message.event],
                    &self.payload_codec,
                    message.received,
                ))
            }
            _ => given,
        };
        if returned.is_some() {
            self.returned_waits.insert(sequence);
        }
        Ok(returned)
    }

    fn is_visible(&self, message: &Message) -> bool {
        self.messages.live || self.next_step().is_none_or(|next| message.applied < next)
    }

    /// The position of the first applied signal of this name that no wait has.
    fn first_unread(&self, name: &str) -> Option<usize> {
        let last = self.taken_signals.get(name).copied();
        let signals = self.messages.by_name.get(name)?;
        let next = self.next_step().filter(|_| !self.messages.live);
        signals.all[signals.unread..]
            .iter()
            .copied()
            .map(|position| (position, &self.messages.signals[position]))
            .take_while(|(_, message)| next.is_none_or(|next| message.applied < next))
            .find(|(_, message)| message.received > last && !self.is_waited_for(message))
            .map(|(position, _)| position)
    }

    /// The oldest applied signal that no wait returned, if this one or a later
    /// one wasn't returned yet.
    pub(super) fn early_signal(&self, name: &str) -> Result<Option<EarlySignal>> {
        let Some(position) = self.first_unread(name) else {
            return Ok(None);
        };
        let event = &self.history_events[self.messages.signals[position].event];
        self.untaken_signal(name, text(event, "signal_id").unwrap_or_default())
    }

    /// The received signal `id`, if no earlier `wait_signal` has returned it or
    /// a later one of the same name.
    pub(super) fn untaken_signal(&self, name: &str, id: &str) -> Result<Option<EarlySignal>> {
        let receipt = self.messages.receipts.get(id);
        let receipt = receipt.map(|receipt| &self.history_events[*receipt]);
        let Some(event) = receipt.filter(|event| text(event, "signal_name") == Some(name)) else {
            return Ok(None);
        };
        let sequence = recorded_history_sequence(event);
        if sequence.is_none() || sequence <= self.taken_signals.get(name).copied() {
            return Ok(None);
        }
        Ok(Some(EarlySignal {
            id: id.to_owned(),
            arguments: SignalArguments::from_event(event, &self.payload_codec, sequence),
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
            let last = Some(*last);
            if let Some(signals) = self.messages.by_name.get_mut(name) {
                let read = signals.all[signals.unread..].iter();
                let read = read.map(|position| self.messages.signals[*position].received);
                signals.unread += read.take_while(|received| *received <= last).count();
            }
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
