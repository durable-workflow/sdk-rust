//! Histories that Server 3.76.0 and SDK 6.16.0 recorded.
//!
//! Delete this in the first release after the one for Server 3.77.0: this file,
//! its tests, and the places that the compiler then names.
//!
//! A run that was in flight at the upgrade replays to the same decisions:
//!
//! - A condition could open its wait again. The openings become one wait.
//! - The workflow saw a signal from its `SignalReceived` on and an update from
//!   its `UpdateAccepted` on, as far as its task already had them.
//! - A condition that was true when the workflow reached it recorded nothing. A
//!   recorded wait names its condition by the number of the call.
//! - A race that was decided when it began recorded its winner as a side effect.

use super::*;
use crate::wire_time::Timestamp;

const OCCURRENCE: &str = "condition_wait_occurrence_id";
const OCCURRENCE_PREFIX: &str = "rust:condition-wait:";
const WAIT: &str = "condition_wait_id";
/// The sequence that ends a wait, if its last opening had another one.
const LAST_OPENING: &str = "last_opening_sequence";
/// The only keys of a decided race's side effect.
const WINNER: &str = "durable_workflow.selection_winner";
const SIGNAL: &str = "signal_id";

fn text<'a>(event: &'a HistoryEvent, field: &str) -> Option<&'a str> {
    event
        .payload
        .get(field)?
        .as_str()
        .filter(|value| !value.is_empty())
}

/// Whether an event shows that Server 3.76.0 recorded it.
pub(super) fn is_earlier(event: &HistoryEvent) -> bool {
    match event.event_type.as_str() {
        "SignalApplied" => event.payload.get("value").is_some(),
        "ConditionWaitOpened" => text(event, OCCURRENCE).is_some(),
        "UpdateAccepted" => event.payload.get("ordering_state").is_some(),
        _ => false,
    }
}

/// How many of the run's messages Server 3.76.0 had handed over, if this event
/// says so. From the first event of Server 3.77.0 on, it says nothing.
pub(super) fn run_cursor(event: &HistoryEvent) -> Option<u64> {
    (event.event_type == "MessageCursorAdvanced"
        && text(event, "stream_key").is_some_and(|key| key.starts_with("instance:")))
    .then(|| event.payload["new_position"].as_u64())?
}

/// The position of the first event that only Server 3.77.0 records. An earlier
/// step can lack a condition that was true.
///
/// The workflow's state has it in [`applied_messages::Messages`].
pub(super) fn upgraded_at(history: &[HistoryEvent]) -> usize {
    history
        .iter()
        .position(|event| match event.event_type.as_str() {
            "SignalApplied" => event.payload.get("value").is_none(),
            "ConditionWaitOpened" => text(event, OCCURRENCE).is_none(),
            "UpdateAccepted" => event.payload.get("ordering_state").is_none(),
            _ => false,
        })
        .unwrap_or(history.len())
}

/// The history as Server 3.77.0 would have recorded its conditions. If it holds
/// anything that only Server 3.76.0 recorded, also the positions of the events
/// that were left out.
pub(super) fn conditions(
    mut history: Vec<HistoryEvent>,
) -> (Vec<HistoryEvent>, Option<Vec<usize>>) {
    if !history.iter().any(is_earlier) {
        return (history, None);
    }
    let mut openings: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for (index, event) in history.iter().enumerate() {
        if event.event_type == "ConditionWaitOpened" {
            if let Some(occurrence) = text(event, OCCURRENCE) {
                openings
                    .entry(occurrence.to_owned())
                    .or_default()
                    .push(index);
            }
        }
    }
    let mut ended = HashSet::new();
    let mut moved: HashMap<String, (Value, Value)> = HashMap::new();
    let mut replaced = HashSet::new();
    for indexes in openings.values().filter(|indexes| indexes.len() > 1) {
        let (first, last) = (indexes[0], indexes[indexes.len() - 1]);
        let ids = indexes
            .iter()
            .filter_map(|index| text(&history[*index], WAIT).map(str::to_owned))
            .collect::<Vec<_>>();
        let original = history[first].payload.clone();
        let mut opening = history[last].payload.clone();
        opening["timeout_seconds"] = original["timeout_seconds"].clone();
        if original["parallel_group_id"].is_string() {
            opening[LAST_OPENING] = opening["sequence"].clone();
            opening["sequence"] = original["sequence"].clone();
            opening[WAIT] = original[WAIT].clone();
            if let Some(id) = ids.last() {
                moved.insert(
                    id.clone(),
                    (original["sequence"].clone(), original[WAIT].clone()),
                );
            }
            history[first].payload = opening;
            replaced.insert(first);
            replaced.insert(last);
        } else {
            history[last].payload = opening;
        }
        ended.extend(ids[..ids.len().saturating_sub(1)].iter().cloned());
    }
    let mut index = 0;
    let mut left_out = Vec::new();
    history.retain_mut(|event| {
        let at = index;
        index += 1;
        if let Some((sequence, wait)) = text(event, WAIT).and_then(|id| moved.get(id)) {
            // The last opening itself now stands in the place of the first one.
            if replaced.contains(&at) {
                left_out.push(at);
                return false;
            }
            event.payload["sequence"] = sequence.clone();
            event.payload[WAIT] = wait.clone();
        } else if !replaced.contains(&at) && text(event, WAIT).is_some_and(|id| ended.contains(id))
        {
            left_out.push(at);
            return false;
        }
        // Without this clock, the end of the wait didn't move the workflow's time.
        if event.event_type == "ConditionWaitSatisfied" && event.payload["resolved_at"].is_null() {
            event.payload["resolved_at"] =
                event.payload["condition_wait_resolution_clock"]["resolved_at"].clone();
        }
        true
    });
    (history, Some(left_out))
}

/// The sequence that `resolve_condition_wait` names.
pub(super) fn sequence_to_resolve(opened: &HistoryEvent, sequence: u64) -> u64 {
    opened
        .payload
        .get(LAST_OPENING)
        .and_then(value_as_u64)
        .unwrap_or(sequence)
}

/// The number of the call that opened a wait.
pub(super) fn occurrence(opened: &HistoryEvent) -> Option<u64> {
    text(opened, OCCURRENCE)?
        .strip_prefix(OCCURRENCE_PREFIX)?
        .parse()
        .ok()
}

fn time(value: Option<&Value>) -> Option<Timestamp> {
    crate::wire_time::parse_instant(value?.as_str()?)
}

/// From which event on the workflow saw each signal and update that 6.16.0 may
/// have shown it before the message was applied.
pub(super) fn first_seen(history: &[HistoryEvent], steps: &[usize]) -> HashMap<String, usize> {
    // What 3.77.0 records follows the new rule.
    let upgraded = upgraded_at(history);
    let mut seen = HashMap::new();
    for (index, event) in history.iter().enumerate().take(upgraded) {
        let id = match event.event_type.as_str() {
            "SignalReceived" => text(event, "signal_id"),
            "UpdateAccepted" if event.payload.get("ordering_state").is_some() => {
                text(event, "update_id")
            }
            // The end of a condition's wait can name the only signal it took.
            "ConditionWaitSatisfied" => {
                if let Some(id) = text(event, "workflow_signal_id").or(text(event, "signal_id")) {
                    seen.entry(id.to_owned()).or_insert(index);
                }
                continue;
            }
            _ => continue,
        };
        let Some(id) = id else { continue };
        let arrived = time(event.raw.get("recorded_at"));
        // The task that recorded a step saw what had arrived when it began.
        let later = steps.partition_point(|step| *step <= index);
        let step = steps[later..]
            .iter()
            .copied()
            .take_while(|step| *step < upgraded)
            .find(|step| {
                let began = time(history[*step].payload["task"].get("leased_at"));
                arrived
                    .zip(began)
                    .is_none_or(|(arrived, began)| arrived <= began)
            });
        if let Some(step) = step {
            seen.insert(id.to_owned(), step);
        } else if event.payload.get("workflow_sequence").is_some()
            && !history.iter().any(|other| {
                other.event_type == "SignalApplied" && text(other, "signal_id") == Some(id)
            })
        {
            seen.entry(id.to_owned()).or_insert(index);
        }
    }
    seen
}

/// Whether SDK 6.16.0 can have recorded the next step, or the end of the run.
fn next_step_is_earlier(state: &WorkflowState) -> bool {
    match state.next_step() {
        Some(position) => position < state.messages.upgraded_at,
        None => {
            state.observation_terminal
                && state.command_cursor >= state.recorded_commands.len()
                && state.messages.upgraded_at == state.history_events.len()
        }
    }
}

/// Whether the next recorded step belongs to code after the condition with this
/// number, which was true when the workflow reached it.
pub(super) fn follows_true_condition(state: &WorkflowState, number: u64) -> bool {
    fn follows(state: &WorkflowState, command: &RecordedCommand, number: u64) -> bool {
        match command {
            RecordedCommand::ConditionWait { occurrence, .. } => {
                occurrence.is_some_and(|recorded| recorded > number)
            }
            RecordedCommand::CancellationBoundary {
                original: Some(original),
                ..
            } => follows(state, original, number),
            // Without its operation, a boundary names only the kind of call
            // that took the cancellation. A shielded call didn't.
            RecordedCommand::CancellationBoundary {
                sequence,
                call_kind,
                ..
            } => {
                *call_kind != CancellationCallKind::Condition
                    || state.shield_holds_delivery_at(*sequence)
            }
            _ => true,
        }
    }
    next_step_is_earlier(state)
        && state
            .recorded_commands
            .get(state.command_cursor)
            .is_none_or(|command| follows(state, command, number))
}

/// Whether the workflow went on past the call at `base`: it ended, and history
/// has a step that came later. A cancellation isn't delivered there any more.
///
/// The request can stand before the end of that call. Server 3.76.0 recorded a
/// signal only with the steps of the task that it was handed to, and SDK 6.16.0
/// held a cancellation back in a shield.
pub(super) fn went_on(state: &WorkflowState, base: u64, span: u64) -> bool {
    let mut ended = BTreeMap::new();
    let mut won = None;
    for (index, event) in state.history_events.iter().enumerate() {
        if event.event_type == "SelectionResolved"
            && event.payload["selection_group_base_sequence"].as_u64() == Some(base)
        {
            won = Some(index);
        }
        let sequence = durable_event_sequence(event)
            .filter(|sequence| (base..base + span).contains(sequence))
            .filter(|_| {
                event.payload.get("cancellation_scope").is_none()
                    && cancellation_scope_replay::scope_operation_terminal(&event.event_type)
            });
        if let Some(sequence) = sequence {
            ended.entry(sequence).or_insert(index);
        }
    }
    let all = (ended.len() as u64 == span).then(|| ended.values().copied().max());
    won.or(all.flatten())
        .is_some_and(|passed| state.messages.has_step_after(passed))
}

/// The failure of a wait that history doesn't record and that is false now.
pub(super) fn unrecorded_wait_is_false(key: &str) -> Error {
    Error::NonDeterministicReplay(ReplayFailure::new(
        "condition_wait_unrecorded_but_unsatisfied",
        None,
        Some("a condition satisfied when first evaluated".to_string()),
        Some(format!("condition {key} is false on replay")),
        "history records no wait for this condition, but its predicate is false on replay",
    ))
}

/// A condition of a group that was true when the group began, so that history
/// has no record of it.
pub(super) struct Settled {
    /// Its position among all the group's steps.
    index: usize,
    pub(super) member_path: Vec<usize>,
}

/// The results of a group's recorded and settled members in the order of the code.
pub(super) fn in_order(
    settled: &[Settled],
    opened: Vec<ParallelAvroResult>,
) -> std::vec::IntoIter<ParallelAvroResult> {
    let mut results = opened;
    for member in settled {
        let satisfied = ParallelAvroResult::Condition(ConditionWaitResult::Satisfied);
        results.insert(member.index, satisfied);
    }
    results.into_iter()
}

/// Take out the conditions of a recorded group that history has no record of.
pub(super) fn settle_group(
    ctx: &WorkflowContext,
    descriptors: Vec<ParallelDescriptor>,
    base_sequence: u64,
) -> Result<(Vec<ParallelDescriptor>, Vec<Settled>)> {
    let (unrecorded, closed) = {
        let state = ctx.state.lock().map_err(|_| Error::WorkflowStatePoisoned)?;
        (
            unrecorded_conditions(&state, &descriptors, base_sequence),
            state.next_step().is_none(),
        )
    };
    if unrecorded.is_empty() {
        return Ok((descriptors, Vec::new()));
    }
    // The run was closed before this group opened.
    if closed {
        for descriptor in &descriptors {
            if let ParallelOperation::Condition { predicate, .. } = &descriptor.operation {
                if !applied_messages::evaluate(ctx, predicate.as_ref(), false)? {
                    return Ok((descriptors, Vec::new()));
                }
            }
        }
    }
    let mut number = ctx
        .state
        .lock()
        .map_err(|_| Error::WorkflowStatePoisoned)?
        .condition_calls;
    let mut opened = Vec::with_capacity(descriptors.len());
    let mut settled = Vec::new();
    for descriptor in descriptors {
        if let ParallelOperation::Condition { options, predicate } = &descriptor.operation {
            let missing = unrecorded.contains(&number);
            number += 1;
            if missing {
                if !applied_messages::evaluate(ctx, predicate.as_ref(), false)? {
                    return Err(unrecorded_wait_is_false(&options.condition_key));
                }
                settled.push(Settled {
                    index: descriptor.offset,
                    member_path: descriptor.member_path,
                });
                continue;
            }
        }
        opened.push(descriptor);
    }
    lay_out(&mut opened, base_sequence);
    // A wait of the group is known by its key from here on.
    ctx.state
        .lock()
        .map_err(|_| Error::WorkflowStatePoisoned)?
        .condition_calls += settled.len() as u64;
    Ok((opened, settled))
}

/// The numbers of a group's conditions that history lacks.
fn unrecorded_conditions(
    state: &WorkflowState,
    descriptors: &[ParallelDescriptor],
    base_sequence: u64,
) -> HashSet<u64> {
    fn remove(command: &RecordedCommand, base: u64, unrecorded: &mut HashSet<u64>) {
        match command {
            RecordedCommand::ConditionWait {
                occurrence: Some(number),
                ..
            } => {
                unrecorded.remove(number);
            }
            // Server 3.77.0 recorded this group, so it recorded all of it.
            RecordedCommand::ConditionWait {
                parallel_group_path: Some(path),
                ..
            } if path
                .first()
                .is_some_and(|group| group.parallel_group_base_sequence == base) =>
            {
                unrecorded.clear();
            }
            RecordedCommand::CancellationBoundary {
                original: Some(original),
                ..
            } => remove(original, base, unrecorded),
            RecordedCommand::CancellationGroup { original, .. } => {
                for command in original {
                    remove(command, base, unrecorded);
                }
            }
            _ => {}
        }
    }
    match state.recorded_commands.get(state.command_cursor) {
        _ if !next_step_is_earlier(state) => return HashSet::new(),
        // The group was cancelled where it would have opened, so none of its
        // conditions was evaluated.
        Some(RecordedCommand::CancellationGroup {
            sequence, original, ..
        }) if original.is_empty() && !state.shield_holds_delivery_at(*sequence) => {
            return HashSet::new();
        }
        _ => {}
    }
    let first = state.condition_calls;
    let mut unrecorded: HashSet<u64> = descriptors
        .iter()
        .filter(|descriptor| matches!(descriptor.operation, ParallelOperation::Condition { .. }))
        .zip(first..)
        .map(|(_, number)| number)
        .collect();
    for command in state.recorded_commands.iter().skip(state.command_cursor) {
        remove(command, base_sequence, &mut unrecorded);
    }
    unrecorded
}

/// Give the members that open the positions they have in history: as if the
/// other members, and nested groups left without any, were never there.
fn lay_out(descriptors: &mut [ParallelDescriptor], base_sequence: u64) {
    let groups = descriptors
        .iter()
        .map(|descriptor| {
            (0..descriptor.member_path.len())
                .map(|level| group_at(descriptors, &descriptor.member_path[..level]))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    for (offset, (descriptor, groups)) in descriptors.iter_mut().zip(groups).enumerate() {
        descriptor.offset = offset;
        descriptor.group_path = groups
            .into_iter()
            .map(|(start, size, kind)| {
                parallel_group_entry(base_sequence + start as u64, size, offset - start, kind)
            })
            .collect();
    }
}

/// The start, size and kind of the group at `path`.
fn group_at(descriptors: &[ParallelDescriptor], path: &[usize]) -> (usize, usize, &'static str) {
    let mut members = descriptors
        .iter()
        .enumerate()
        .filter(|(_, descriptor)| descriptor.member_path.starts_with(path));
    let Some((start, first)) = members.next() else {
        return (0, 0, "activity");
    };
    let mut kind = parallel_operation_kind(&first.operation).unwrap_or("activity");
    let mut size = 1;
    for (_, member) in members {
        size += 1;
        if parallel_operation_kind(&member.operation) != Some(kind) {
            kind = "mixed";
        }
    }
    (start, size, kind)
}

/// The winner of a race that was decided when it began: its position, and the
/// ID of the signal that won.
pub(super) fn recorded_winner(value: &AvroValue) -> Option<(usize, Option<String>)> {
    let AvroValue::Map(entries) = value else {
        return None;
    };
    let Some(AvroValue::Long(index)) = entries.get(WINNER) else {
        return None;
    };
    let signal = match entries.get(SIGNAL) {
        Some(AvroValue::String(id)) => Some(id.clone()),
        _ => None,
    };
    Some((usize::try_from(*index).ok()?, signal))
}

/// Search attributes as SDK 6.16.0 sent them: every text without the spaces at its ends.
pub(super) fn trimmed_texts(attributes: &Value) -> Value {
    match attributes {
        Value::String(text) => text.trim().into(),
        Value::Array(items) => items.iter().map(trimmed_texts).collect(),
        Value::Object(fields) => {
            let trimmed = |(key, value): (&String, &Value)| (key.clone(), trimmed_texts(value));
            Value::Object(fields.iter().map(trimmed).collect())
        }
        other => other.clone(),
    }
}
