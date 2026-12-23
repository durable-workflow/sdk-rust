//! The condition wait resolution clock v1 (server#1424, .github#525).
//!
//! A signal-resumed workflow task can carry a candidate instant for one marked
//! physical condition wait. When that wait returns satisfied, the worker
//! confirms it and reads the candidate; the Server records the same object on
//! `ConditionWaitSatisfied`, which replay reads.
use super::{durable_event_sequence, parse, recorded_time, HashMap, HistoryEvent, Value};
use crate::wire_time::Timestamp;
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

fn read(value: &Value) -> Option<Timestamp> {
    (value["schema"] == SCHEMA)
        .then(|| parse(value.get("resolved_at")))
        .flatten()
}

fn wait_id(event: &HistoryEvent) -> Option<&str> {
    event
        .payload
        .get("condition_wait_id")
        .and_then(Value::as_str)
        .filter(|wait| !wait.is_empty())
}

/// When each satisfied condition became true, for the waits that record it.
pub(super) fn index(history: &[HistoryEvent]) -> HashMap<u64, Timestamp> {
    history
        .iter()
        .filter(|event| event.event_type == "ConditionWaitSatisfied")
        .filter_map(|event| {
            Some((
                durable_event_sequence(event)?,
                read(event.payload.get(CLOCK)?)?,
            ))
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

/// When this task saw the marked wait become true, as replay will read it.
pub(crate) fn first_execution(claim: &Claim, opening: &HistoryEvent) -> Option<Timestamp> {
    let (claimed, clock) = claim.candidate.as_ref()?;
    (wait_id(opening) == Some(claimed.as_str()))
        .then(|| read(clock))
        .flatten()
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
            || recorded_time(event).is_some_and(|time| time < self.leased_at)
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
