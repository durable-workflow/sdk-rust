//! The condition wait resolution clock v1 (server#1424, .github#525).
//!
//! A signal-resumed workflow task can carry a candidate instant for one marked
//! physical condition wait. When that wait returns satisfied, the worker
//! confirms it and reads the candidate; the Server records the same object on
//! `ConditionWaitSatisfied`, which replay reads. Evidence is cross-checked as
//! Workflow Core does (`WorkflowFiberRunner::satisfiedConditionReplayClock`).
use super::{
    durable_event_sequence, parse, recorded_time, recorded_time_field, HashMap, HistoryEvent, Value,
};
use crate::wire_time::{self, Timestamp};
use std::sync::{Arc, Mutex};

/// The worker capability that receives candidates and authors the policy.
pub(crate) const CAPABILITY: &str = "condition_wait_resolution_clock";
/// The `open_condition_wait` field that opts a wait in.
pub(crate) const POLICY_FIELD: &str = "condition_wait_resolution_clock_policy";
pub(crate) const POLICY: &str = "task_start_v1";
/// The task candidate, and the `ConditionWaitSatisfied` payload field.
const CLOCK: &str = "condition_wait_resolution_clock";
/// The claim's physical wait, and the completion's confirmation.
pub(crate) const WAIT_ID: &str = "condition_wait_resolution_clock_wait_id";
const AUTHORING: &str = "condition_wait_resolution_clock_authoring";
const SCHEMA: &str = "durable-workflow.condition-wait-resolution-clock/v1";

/// The resolution clock evidence one workflow task claim carries.
#[derive(Clone, Debug, Default)]
pub(crate) struct Claim {
    /// The lease may author `task_start_v1` and confirm a marked wait.
    pub(crate) authoring: bool,
    /// The candidate object and the one physical wait that may consume it.
    candidate: Option<(String, Value)>,
    /// The wait an earlier replay pass on this same claim confirmed. Work the
    /// claim committed after it (a scope opening or delivery between passes)
    /// is that wait's own continuation, not an earlier task's.
    confirmed: Arc<Mutex<Option<String>>>,
    /// A probe replay of earlier-committed history records the marked waits
    /// it passes instead of confirming them.
    pub(crate) probe: bool,
}

impl Claim {
    pub(crate) fn confirmed_on_claim(&self, wait: &str) -> bool {
        self.confirmed
            .lock()
            .is_ok_and(|confirmed| confirmed.as_deref() == Some(wait))
    }

    pub(crate) fn remember_confirmation(&self, wait: &str) {
        if let Ok(mut confirmed) = self.confirmed.lock() {
            *confirmed = Some(wait.to_owned());
        }
    }
}

/// Read the claim. A candidate without its wait, or a wait without its
/// candidate, offers nothing.
pub(crate) fn read_claim(task: &Value) -> Claim {
    let wait = task
        .get(WAIT_ID)
        .and_then(Value::as_str)
        .filter(|wait| !wait.is_empty());
    Claim {
        authoring: task.get(AUTHORING) == Some(&Value::Bool(true)),
        candidate: wait
            .zip(task.get(CLOCK))
            .map(|(wait, clock)| (wait.to_owned(), clock.clone())),
        confirmed: Arc::default(),
        probe: false,
    }
}

/// Whether an opening (or command) authored the v1 policy.
pub(crate) fn marked(payload: &Value) -> bool {
    payload.get(POLICY_FIELD).and_then(Value::as_str) == Some(POLICY)
}

/// The instant of a canonical v1 object: the schema, and a `resolved_at`
/// that is exactly the UTC microsecond spelling of its instant.
fn read(value: &Value) -> Option<Timestamp> {
    let object = value.as_object()?;
    if object.get("schema").and_then(Value::as_str) != Some(SCHEMA) {
        return None;
    }
    let text = object.get("resolved_at")?.as_str()?;
    let time = wire_time::parse_non_leap_instant(text)?;
    (wire_time::format_micros(time) == text).then_some(time)
}

fn history_sequence(event: &HistoryEvent) -> Option<u64> {
    event.raw.get("sequence").and_then(Value::as_u64)
}

fn reused(payload: &Value) -> bool {
    payload.get("reused_recorded_at").is_some() || payload.get("reused_from_run_id").is_some()
}

fn wait_id(event: &HistoryEvent) -> Option<&str> {
    event
        .payload
        .get("condition_wait_id")
        .and_then(Value::as_str)
        .filter(|wait| !wait.is_empty())
}

/// Core's cross-check of one clock against the one opening of its wait.
/// `resolution` is the recorded `ConditionWaitSatisfied`, or `None` for the
/// first execution, whose resolution is written after the opening.
fn evidence(
    opening: &HistoryEvent,
    resolution: Option<&HistoryEvent>,
    clock: &Value,
) -> Option<Timestamp> {
    let wait = wait_id(opening)?;
    let opened = history_sequence(opening)?;
    if let Some(resolution) = resolution {
        if resolution
            .payload
            .get("condition_wait_id")
            .and_then(Value::as_str)
            != Some(wait)
            || history_sequence(resolution).is_none_or(|resolved| resolved <= opened)
            || reused(&resolution.payload)
        {
            return None;
        }
    }
    if reused(&opening.payload)
        || (crate::condition_input_order::marked(&opening.payload) && !marked(&opening.payload))
    {
        return None;
    }
    let opened_at = parse(recorded_time_field(opening))?;
    read(clock).filter(|clock| *clock >= opened_at)
}

/// The recorded clock of each satisfied condition sequence that carries the
/// field: `Some(time)` when it is valid evidence, `None` when it is not. A
/// sequence without the field keeps the prior value and is absent here.
pub(super) fn index(history: &[HistoryEvent]) -> HashMap<u64, Option<Timestamp>> {
    let mut openings: HashMap<u64, Vec<&HistoryEvent>> = HashMap::new();
    let mut settlements: HashMap<u64, usize> = HashMap::new();
    let mut clocks: HashMap<u64, &HistoryEvent> = HashMap::new();
    for event in history {
        let kind = event.event_type.as_str();
        if !matches!(
            kind,
            "ConditionWaitOpened" | "ConditionWaitSatisfied" | "ConditionWaitTimedOut"
        ) {
            continue;
        }
        let Some(sequence) = durable_event_sequence(event) else {
            continue;
        };
        if kind == "ConditionWaitOpened" {
            openings.entry(sequence).or_default().push(event);
            continue;
        }
        *settlements.entry(sequence).or_default() += 1;
        if kind == "ConditionWaitSatisfied" && event.payload.get(CLOCK).is_some() {
            clocks.insert(sequence, event);
        }
    }
    clocks
        .into_iter()
        .map(|(sequence, resolution)| {
            let time = match openings.get(&sequence).map(Vec::as_slice) {
                Some([opening]) if settlements.get(&sequence) == Some(&1) => {
                    evidence(opening, Some(resolution), &resolution.payload[CLOCK])
                }
                _ => None,
            };
            (sequence, time)
        })
        .collect()
}

/// The one opening recorded for a condition sequence.
pub(crate) fn opening(history: &[HistoryEvent], sequence: u64) -> Option<&HistoryEvent> {
    let mut openings = history.iter().filter(|event| {
        event.event_type == "ConditionWaitOpened" && durable_event_sequence(event) == Some(sequence)
    });
    let opening = openings.next()?;
    openings.next().is_none().then_some(opening)
}

/// What a first execution reads after a marked wait it resolves satisfied:
/// `None` keeps the prior value (no candidate for this wait), `Some(time)`
/// replaces it, exactly as replay will read the recorded object.
pub(crate) fn first_execution(claim: &Claim, opening: &HistoryEvent) -> Option<Option<Timestamp>> {
    let (claimed, clock) = claim.candidate.as_ref()?;
    (wait_id(opening) == Some(claimed.as_str())).then(|| evidence(opening, None, clock))
}

/// The reason of a Server refusal that names this contract
/// (`condition_wait_resolution_clock_*`), such as a missing confirmation, a
/// wait mismatch or a required completion. It concerns one task only.
pub(crate) fn refusal(error: &crate::Error) -> Option<String> {
    let crate::Error::Http { status, body } = error else {
        return None;
    };
    if !status.is_client_error() {
        return None;
    }
    let body: Value = serde_json::from_str(body).ok()?;
    body.get("reason")
        .and_then(Value::as_str)
        .filter(|reason| reason.starts_with("condition_wait_resolution_clock_"))
        .map(str::to_owned)
}

/// The last earlier workflow task's committed output and the inputs it had
/// when leased (server#1424 rule 4).
pub(crate) struct Probe<'a> {
    pub(crate) through: usize,
    pub(crate) waits: std::collections::HashSet<String>,
    task_id: &'a str,
    leased_at: Timestamp,
}

impl Probe<'_> {
    pub(crate) fn includes(&self, event: &HistoryEvent) -> bool {
        // An input with the same timestamp as the lease cannot prove it was
        // visible before that lease at the stored clock's precision.
        committing_task(event) == Some(self.task_id)
            || recorded_time(event, false).is_some_and(|time| time < self.leased_at)
    }
}

fn committing_task(event: &HistoryEvent) -> Option<&str> {
    event
        .raw
        .get("workflow_task_id")
        .and_then(Value::as_str)
        .filter(|task| !task.is_empty())
}

/// What an authoring claim must replay to learn which open marked waits
/// already passed in an earlier task, or `None` when none can have.
pub(crate) fn probe<'a>(history: &'a [HistoryEvent], current_task: &str) -> Option<Probe<'a>> {
    let mut openings: HashMap<u64, &HistoryEvent> = HashMap::new();
    let mut settled = std::collections::HashSet::new();
    for event in history {
        let Some(sequence) = durable_event_sequence(event) else {
            continue;
        };
        match event.event_type.as_str() {
            "ConditionWaitOpened" if marked(&event.payload) => {
                openings.insert(sequence, event);
            }
            "ConditionWaitSatisfied" | "ConditionWaitTimedOut" | "ConditionWaitCancelled" => {
                settled.insert(sequence);
            }
            _ => {}
        }
    }
    openings.retain(|sequence, _| !settled.contains(sequence));
    if openings.is_empty() {
        return None;
    }
    // Timer and activity tasks stamp their own task ID too. Only a workflow
    // task's snapshot identifies output committed by a workflow executor.
    let (through, task_id, leased_at) =
        history
            .iter()
            .enumerate()
            .rev()
            .find_map(|(index, event)| {
                let task_id = committing_task(event).filter(|task| *task != current_task)?;
                let snapshot = event.payload.get("task")?;
                if snapshot["type"] != "workflow" || snapshot["id"].as_str() != Some(task_id) {
                    return None;
                }
                Some((index, task_id, parse(snapshot.get("leased_at"))?))
            })?;
    let waits: std::collections::HashSet<String> = openings
        .values()
        // A wait that completion opened was false there, so it has not passed.
        .filter(|opening| committing_task(opening) != Some(task_id))
        .filter_map(|opening| wait_id(opening).map(str::to_owned))
        .collect();
    (!waits.is_empty()).then_some(Probe {
        through,
        waits,
        task_id,
        leased_at,
    })
}
