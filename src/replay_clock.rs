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

/// The version marker that 6.16 recorded at the first time read after a signal.
/// Delete it in the first release after the one for Server 3.77.0.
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

/// The times that a workflow task names.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct TaskTimes {
    pub(super) run_started_at: Option<Timestamp>,
    /// When the Server handed out the task.
    pub(super) started_at: Option<Timestamp>,
}

impl TaskTimes {
    pub(super) fn read(task: &Value) -> Self {
        Self {
            run_started_at: entry(task),
            started_at: parse(task.get("started_at")),
        }
    }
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
    /// The last event that the workflow has gone on with.
    seen: Option<usize>,
    /// Whether a cancellation has been delivered, so that its budget runs.
    cancelled: bool,
    /// The latest signal that a member of the open group has taken.
    group_signal: Option<Timestamp>,
    /// The first result of each step.
    results: HashMap<u64, usize>,
    failures: BTreeSet<u64>,
    /// The start of the task that found each condition true.
    conditions: HashMap<u64, Timestamp>,
    selections: HashMap<String, usize>,
    cancellations: HashMap<(String, u64), usize>,
}

impl Clock {
    pub(super) fn new(history: &[HistoryEvent]) -> Self {
        let mut clock = Self {
            seen: None,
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
            conditions: HashMap::new(),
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
                "ConditionWaitSatisfied" => {
                    if let Some((sequence, time)) =
                        sequence.zip(parse(event.payload.get("resolved_at")))
                    {
                        clock.conditions.entry(sequence).or_insert(time);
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
        clock
    }

    fn advance(&mut self, time: Option<Timestamp>) {
        self.time = self.time.max(time);
    }

    fn see(&mut self, history: &[HistoryEvent], index: Option<usize>) {
        self.seen = self.seen.max(index);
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
    /// The workflow is at least in the turn that first saw what it went on with.
    fn reach_seen_turn(&mut self) {
        self.reach_turn_of(self.replay_clock.seen);
    }

    fn reach_turn_of(&mut self, index: Option<usize>) {
        let event = index.and_then(|index| self.history_events.get(index));
        if let (Some(turn), Some(event)) = (self.turn_replay.as_mut(), event) {
            turn.reach(recorded_history_sequence(event));
        }
    }

    /// A call to another workflow or service goes on with one of these events.
    /// That doesn't move the workflow's time, but it can be another turn.
    pub(super) fn consume_call_outcome(&mut self, sequence: u64, kinds: &[&str]) {
        let index = self.history_events.iter().position(|event| {
            kinds.contains(&event.event_type.as_str())
                && durable_event_sequence(event) == Some(sequence)
        });
        self.reach_turn_of(index);
    }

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
        self.reach_seen_turn();
    }

    pub(super) fn consume_replay_group(&mut self, sequences: &[u64], failed: Option<u64>) {
        self.observation_pending = false;
        let signal = self.replay_clock.group_signal.take();
        if failed.is_none() {
            self.replay_clock.advance(signal);
        }
        self.replay_clock
            .see_steps(&self.history_events, sequences, failed);
        self.reach_seen_turn();
    }

    /// The selection is decided: by a condition, or by another member.
    pub(super) fn consume_replay_selection(&mut self, group: &str, decided_by: Option<u64>) {
        self.observation_pending = false;
        let clock = &mut self.replay_clock;
        clock.group_signal = None;
        match decided_by.and_then(|sequence| clock.conditions.get(&sequence).copied()) {
            Some(time) => clock.advance(Some(time)),
            None => {
                let index = clock.selections.get(group).copied();
                clock.see(&self.history_events, index);
            }
        }
        self.reach_seen_turn();
    }

    /// This task found the condition true.
    pub(super) fn condition_became_true(&mut self, sequence: u64) {
        if let Some(time) = self.task_started_at {
            self.replay_clock.conditions.insert(sequence, time);
        }
    }

    pub(super) fn consume_replay_receipt(&mut self, group: &str, sequence: u64) {
        self.observation_pending = false;
        let key = (group.to_owned(), sequence);
        let index = self.replay_clock.cancellations.get(&key).copied();
        self.replay_clock.see(&self.history_events, index);
        self.reach_seen_turn();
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
        self.reach_seen_turn();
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
    let mut clock = Clock::new(history);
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
