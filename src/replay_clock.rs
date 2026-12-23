//! The workflow's time: the start of the run, then the latest recorded time
//! that the workflow has seen.
//!
//! The Server records each of these times before the workflow task that reads
//! it, so the first run and every replay see the same time. It never goes back.

use super::{
    durable_event_sequence, recorded_history_sequence, DurableOperationHandle, Error, HistoryEvent,
    ParallelGroupMetadata, QueryContext, RecordedCommand, Result, Value, WorkflowContext,
    WorkflowState,
};
use crate::wire_time::{self, Timestamp};
use std::{
    cell::{Cell, RefCell},
    collections::{hash_map, BTreeSet, HashMap},
    sync::{Arc, Mutex, Weak},
};

pub(super) mod resolution;

/// The version marker that 6.16 recorded at the first time read after a signal.
const SIGNAL_CLOCK: &str = "durable-workflow:signal-clock";
const ENTRY_SCHEMA: &str = "durable-workflow.worker-replay-clock/v1";

thread_local! {
    static ACTIVE: RefCell<Option<Weak<Mutex<WorkflowState>>>> = const { RefCell::new(None) };
    static QUERY_REPLAY: Cell<bool> = const { Cell::new(false) };
}

/// Allows time reads while the workflow's own future is being polled.
pub(super) struct Guard(Option<Weak<Mutex<WorkflowState>>>, bool);

impl Guard {
    pub(super) fn enter(context: &WorkflowContext) -> Self {
        Self::scope(Some(Arc::downgrade(&context.state)), false)
    }

    pub(super) fn query(context: &WorkflowContext) -> Self {
        Self::scope(Some(Arc::downgrade(&context.state)), true)
    }

    pub(super) fn unavailable() -> Self {
        Self::scope(None, false)
    }

    fn scope(context: Option<Weak<Mutex<WorkflowState>>>, query: bool) -> Self {
        Self(
            ACTIVE.with(|active| active.replace(context)),
            QUERY_REPLAY.with(|active| active.replace(query)),
        )
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        ACTIVE.with(|active| active.replace(self.0.take()));
        QUERY_REPLAY.with(|active| active.set(self.1));
    }
}

/// The state whose workflow is being polled on this thread.
pub(super) fn active_binding() -> Option<Weak<Mutex<WorkflowState>>> {
    ACTIVE.with(|active| active.borrow().clone())
}

pub(super) fn is_active(state: &Arc<Mutex<WorkflowState>>) -> bool {
    active_binding()
        .and_then(|active| active.upgrade())
        .is_some_and(|active| Arc::ptr_eq(&active, state))
}

/// Whether the workflow is being polled, and if so, whether for a query.
pub(super) fn observation_mode(context: &WorkflowContext) -> Option<bool> {
    is_active(&context.state).then(|| QUERY_REPLAY.with(Cell::get))
}

fn parse(value: Option<&Value>) -> Option<Timestamp> {
    wire_time::parse_instant(value?.as_str()?)
}

fn recorded_time_field(event: &HistoryEvent) -> Option<&Value> {
    event
        .raw
        .get("timestamp")
        .filter(|value| !value.is_null())
        .or_else(|| event.raw.get("recorded_at"))
}

/// When the event was recorded. A step that a redrive took over keeps the time
/// it was first recorded.
fn recorded_time(event: &HistoryEvent) -> Option<Timestamp> {
    parse(
        event
            .payload
            .get("reused_recorded_at")
            .filter(|value| !value.is_null())
            .or_else(|| recorded_time_field(event)),
    )
}

/// The start of the run as the workflow task names it (`WorkerReplayClock` v1).
pub(super) fn entry(task: &Value) -> Option<Timestamp> {
    entry_for(
        task.get("replay_clock"),
        task.get("run_id").and_then(Value::as_str),
    )
}

pub(super) fn entry_for(carrier: Option<&Value>, run_id: Option<&str>) -> Option<Timestamp> {
    let carrier = carrier?;
    let run_id = run_id.filter(|id| !id.is_empty())?;
    if carrier["schema"] != ENTRY_SCHEMA || carrier["workflow_run_id"] != run_id {
        return None;
    }
    parse(carrier.get("started_at"))
}

/// The start of the run as a history export names it, in the task's form.
pub(super) fn exported_entry(workflow: &Value) -> Option<Value> {
    let (run_id, started_at) = (workflow.get("run_id")?, workflow.get("started_at")?);
    Some(
        crate::json!({"schema": ENTRY_SCHEMA, "workflow_run_id": run_id, "started_at": started_at}),
    )
}

fn is_failure(kind: &str) -> bool {
    matches!(
        kind,
        "ActivityFailed"
            | "ActivityTimedOut"
            | "ActivityCancelled"
            | "ChildRunFailed"
            | "ChildRunCancelled"
            | "ChildRunTerminated"
    )
}

/// Whether the Server records this result before the task that goes on with it.
/// The other results, such as a local activity's, it records with the task's
/// answer: too late for the first run.
fn is_result(event: &HistoryEvent) -> bool {
    let kind = event.event_type.as_str();
    (is_failure(kind)
        || matches!(
            kind,
            "ActivityCompleted" | "ChildRunCompleted" | "TimerFired"
        ))
        && event.payload["execution_mode"] != "local"
}

#[derive(Debug)]
pub(super) struct Clock {
    time: Option<Timestamp>,
    /// Whether a cancellation has been delivered, so that its budget runs.
    cancelled: bool,
    /// The latest signal that a member of the open group has taken.
    group_signal: Option<Timestamp>,
    /// The first result of each step.
    results: HashMap<u64, usize>,
    failures: BTreeSet<u64>,
    /// When each condition became true, as its task saw it.
    conditions: HashMap<u64, Timestamp>,
    selections: HashMap<String, usize>,
    cancellations: HashMap<(String, u64), usize>,
}

impl Clock {
    pub(super) fn new(history: &[HistoryEvent], commands: &[RecordedCommand]) -> Self {
        let mut clock = Self {
            time: history
                .iter()
                .find(|event| event.event_type == "WorkflowStarted")
                .and_then(|start| {
                    parse(start.payload.get("replayed_started_at"))
                        .or_else(|| parse(recorded_time_field(start)))
                }),
            cancelled: false,
            group_signal: None,
            results: HashMap::new(),
            failures: BTreeSet::new(),
            conditions: resolution::index(history),
            selections: HashMap::new(),
            cancellations: HashMap::new(),
        };
        // A wait's timer names its wait. Its own number can be another one.
        let mut waits: HashMap<&str, u64> = HashMap::new();
        for (index, event) in history.iter().enumerate() {
            let sequence = durable_event_sequence(event);
            let wait = ["condition_wait_id", "signal_wait_id"]
                .iter()
                .find_map(|field| event.payload.get(*field)?.as_str());
            match event.event_type.as_str() {
                "ConditionWaitOpened" | "SignalWaitOpened" => {
                    if let (Some(wait), Some(sequence)) = (wait, sequence) {
                        waits.entry(wait).or_insert(sequence);
                    }
                }
                "SelectionResolved" => {
                    if let Some(group) = event.payload["selection_group_id"].as_str() {
                        clock.selections.entry(group.to_owned()).or_insert(index);
                    }
                }
                "SelectionOperationCancelled" => {
                    if let (Some(group), Some(member)) = (
                        event.payload["selection_group_id"].as_str(),
                        event.payload["member_base_sequence"].as_u64(),
                    ) {
                        clock
                            .cancellations
                            .entry((group.to_owned(), member))
                            .or_insert(index);
                    }
                }
                kind if is_result(event) => {
                    let sequence = wait.and_then(|wait| waits.get(wait).copied()).or(sequence);
                    if let Some(sequence) = sequence {
                        if let hash_map::Entry::Vacant(entry) = clock.results.entry(sequence) {
                            entry.insert(index);
                            if is_failure(kind) {
                                clock.failures.insert(sequence);
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        clock.follow_reopened_conditions(commands);
        clock
    }

    /// A condition in a group can have opened several waits. The last one ends it.
    fn follow_reopened_conditions(&mut self, commands: &[RecordedCommand]) {
        let mut first = HashMap::new();
        for command in commands {
            if let RecordedCommand::ConditionWait {
                sequence,
                occurrence_id,
                parallel_group_path: Some(_),
                ..
            } = command
            {
                let original = *first.entry(occurrence_id).or_insert(*sequence);
                if original != *sequence {
                    match self.results.get(sequence).copied() {
                        Some(index) => self.results.insert(original, index),
                        None => self.results.remove(&original),
                    };
                    match self.conditions.get(sequence).copied() {
                        Some(time) => self.conditions.insert(original, time),
                        None => self.conditions.remove(&original),
                    };
                }
            }
        }
    }

    fn advance(&mut self, time: Option<Timestamp>) {
        self.time = self.time.max(time);
    }

    fn see(&mut self, history: &[HistoryEvent], index: Option<usize>) {
        self.advance(
            index
                .and_then(|index| history.get(index))
                .and_then(recorded_time),
        );
    }

    /// The workflow goes on after these steps, or after the one that failed.
    fn see_steps(&mut self, history: &[HistoryEvent], steps: &[u64], failed: Option<u64>) {
        let last = failed.and_then(|step| self.results.get(&step).copied());
        for step in steps {
            let index = self.results.get(step).copied();
            if last.is_none_or(|last| index.is_some_and(|index| index <= last)) {
                self.see(history, index);
                if failed.is_none() {
                    self.advance(self.conditions.get(step).copied());
                }
            }
        }
    }
}

impl WorkflowState {
    /// Take the start of the run from the workflow task. Call it once, before
    /// the workflow runs.
    pub(super) fn adopt_replay_entry(&mut self, start: Option<Timestamp>) {
        self.replay_clock.time = start.or(self.replay_clock.time);
    }

    /// A step on its own has ended. A group's members count with their group.
    pub(super) fn consume_replay_sequence(
        &mut self,
        sequence: u64,
        path: &[ParallelGroupMetadata],
    ) {
        if path.is_empty() {
            self.observation_pending = false;
            self.replay_clock
                .see_steps(&self.history_events, &[sequence], None);
        }
    }

    pub(super) fn consume_replay_group(&mut self, sequences: &[u64], failed: Option<u64>) {
        self.observation_pending = false;
        let signal = self.replay_clock.group_signal.take();
        if failed.is_none() {
            self.replay_clock.advance(signal);
        }
        self.replay_clock
            .see_steps(&self.history_events, sequences, failed);
    }

    pub(super) fn consume_replay_selection(&mut self, group: &str) {
        self.observation_pending = false;
        self.replay_clock.group_signal = None;
        let index = self.replay_clock.selections.get(group).copied();
        self.replay_clock.see(&self.history_events, index);
    }

    pub(super) fn consume_replay_receipt(&mut self, group: &str, sequence: u64) {
        self.observation_pending = false;
        let key = (group.to_owned(), sequence);
        let index = self.replay_clock.cancellations.get(&key).copied();
        self.replay_clock.see(&self.history_events, index);
    }

    pub(super) fn consume_replay_handle(&mut self, handle: &DurableOperationHandle, failed: bool) {
        self.observation_pending = false;
        let clock = &mut self.replay_clock;
        let steps: Vec<_> = (0..handle.size as u64)
            .map(|offset| handle.base_sequence.saturating_add(offset))
            .collect();
        let failure = steps
            .iter()
            .filter(|step| failed && clock.failures.contains(step))
            .min_by_key(|step| clock.results.get(step))
            .copied();
        clock.see_steps(&self.history_events, &steps, failure);
    }

    /// A condition has become true, or its time is up.
    pub(super) fn consume_condition_result(
        &mut self,
        sequence: u64,
        satisfied: bool,
        path: &[ParallelGroupMetadata],
    ) {
        if !path.is_empty() {
            return;
        }
        self.observation_pending = false;
        let clock = &mut self.replay_clock;
        if satisfied {
            clock.advance(clock.conditions.get(&sequence).copied());
        } else {
            let index = clock.results.get(&sequence).copied();
            clock.see(&self.history_events, index);
        }
    }

    /// The workflow goes on with the signal that arrived as event `received`.
    pub(super) fn consume_signal_delivery(
        &mut self,
        received: Option<u64>,
        path: &[ParallelGroupMetadata],
    ) {
        let arrived = self
            .history_events
            .iter()
            .find(|event| {
                event.event_type == "SignalReceived"
                    && received.is_some()
                    && recorded_history_sequence(event) == received
            })
            .and_then(recorded_time);
        if path.is_empty() {
            self.observation_pending = false;
            self.replay_clock.advance(arrived);
        } else {
            self.replay_clock.group_signal = self.replay_clock.group_signal.max(arrived);
        }
    }

    /// A cancellation reaches the workflow with this event.
    pub(super) fn observe_cancellation_delivery(&mut self, event: Option<&HistoryEvent>) {
        self.replay_clock.cancelled = true;
        self.replay_clock.advance(event.and_then(recorded_time));
    }

    pub(super) fn cancellation_time(&self) -> Result<Timestamp> {
        self.replay_clock
            .time
            .filter(|_| self.replay_clock.cancelled)
            .ok_or_else(|| {
                Error::InvalidCooperativeCancellation(
                    "remaining() requires a delivered cancellation".to_owned(),
                )
            })
    }

    /// A recorded marked wait that this execution resolves satisfied
    /// (server#1424 rules 2-4). The first task that runs past an implicitly
    /// resolved wait confirms it, on a lease that may author the policy. A wait
    /// that an earlier task already passed is never confirmed late.
    pub(super) fn resolve_marked_condition(&mut self, sequence: u64, implicit: bool) {
        let history = Arc::clone(&self.history_events);
        let Some(opening) = resolution::opening(&history, sequence)
            .filter(|opening| resolution::marked(&opening.payload))
        else {
            return;
        };
        if implicit {
            let Some(wait) = opening.payload["condition_wait_id"]
                .as_str()
                .filter(|wait| !wait.is_empty())
            else {
                return;
            };
            let claim = &self.condition_resolution_claim;
            if !claim.authoring || crate::condition_input_order::marked(&opening.payload) {
                return;
            }
            if claim.probe {
                self.condition_resolution_passed.insert(wait.to_owned());
                return;
            }
            if !claim.confirmed_on_claim(wait) && self.condition_resolution_passed.contains(wait) {
                return;
            }
            claim.remember_confirmation(wait);
            self.condition_resolution_confirmation = Some(wait.to_owned());
        }
        if !self.condition_resolution_claim.probe {
            self.replay_clock.advance(resolution::first_execution(
                &self.condition_resolution_claim,
                opening,
            ));
        }
    }

    pub(super) fn reject_unrecorded_probe_side_effect(&mut self) -> Result<()> {
        if self.condition_resolution_claim.probe {
            // Mark the speculative replay unfaithful even if workflow code
            // handles the error and yields again. No callback runs twice.
            self.commands
                .push(crate::json!({"type": "record_side_effect"}));
            return Err(Error::WorkflowYieldedWithoutCommand);
        }
        Ok(())
    }

    pub(super) fn replay_time(&self) -> Result<Timestamp> {
        self.replay_clock.time.ok_or(Error::ReplayClockUnavailable)
    }
}

impl WorkflowContext {
    /// The workflow's time: the start of the run, then the time of the last
    /// step that the workflow has waited for.
    ///
    /// Every replay reads the same time, so a workflow can use it for decisions
    /// and deadlines. It moves on when a step ends that the workflow waits for:
    /// an activity, a timer, a child workflow, a signal, a condition, a group,
    /// a race or the delivery of a cancellation. After a group it is the time of
    /// the group's last member, and after a failed group the time of the
    /// failure. Work that the workflow does itself, such as
    /// [`side_effect`](Self::side_effect) or a local activity, doesn't move it.
    /// It never goes back.
    ///
    /// Two reads without a step between them are equal. For the time a piece of
    /// code takes, measure inside an activity.
    ///
    /// # Errors
    ///
    /// [`Error::ReplayClockUnavailable`] when the workflow isn't running, for
    /// example inside a condition's predicate or after the run has ended.
    pub fn replay_now(&self) -> Result<jiff::Timestamp> {
        if !is_active(&self.state) {
            return Err(Error::ReplayClockUnavailable);
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?;
        if matches!(
            state.recorded_commands.get(state.command_cursor),
            Some(RecordedCommand::VersionMarker { change_id, .. }) if change_id == SIGNAL_CLOCK
        ) {
            state.command_cursor += 1;
        }
        state.replay_time()
    }
}

impl QueryContext {
    /// The workflow's time at the state this query reads: the time of the last
    /// step that the workflow has waited for.
    ///
    /// # Errors
    ///
    /// [`Error::ReplayClockUnavailable`] when the history has no recorded time.
    pub fn replay_now(&self) -> Result<jiff::Timestamp> {
        self.replay_time.ok_or(Error::ReplayClockUnavailable)
    }
}

/// The time for a query that reads the history without running the workflow:
/// that of the last result in it.
pub(super) fn snapshot_time(history: &[HistoryEvent]) -> Option<Timestamp> {
    let mut clock = Clock::new(history, &[]);
    for (index, event) in history.iter().enumerate() {
        if is_result(event)
            || matches!(
                event.event_type.as_str(),
                "SignalReceived" | "SelectionResolved"
            )
        {
            clock.see(history, Some(index));
        }
    }
    clock.time
}

pub(super) fn update_time(history: &[HistoryEvent], update_id: &str) -> Option<Timestamp> {
    history
        .iter()
        .find(|event| {
            event.event_type == "UpdateAccepted"
                && event.payload["update_id"].as_str() == Some(update_id)
        })
        .and_then(recorded_time)
}

#[cfg(test)]
mod tests;
