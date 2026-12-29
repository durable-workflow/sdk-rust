//! Track the logical turn reached by consumption of durable inputs.

use crate::sdk_behavior_flags::{self, Activation};
use crate::tracked_history::{
    accepts_command_outcome_input, is_application_event, is_command_outcome_event, signal_id,
    valid_change_id, Observation, StagedPatchReadiness, StagedWorkflowPatchState,
    TrackedWorkflowTaskHistory, WorkflowTaskInput, WorkflowTaskTurn, WORKER_PROTOCOL,
};
use crate::{
    durable_event_sequence, is_internal_timer_event, path_segment, Client, Error, HistoryEvent,
    QueryTask, ReplayFailure, RequestProtocol, Result, Value, WorkerDeregistrationEnvelope,
    WorkflowTask, QUERY_TASK_MINIMUM_WORKER_PROTOCOL_VERSION,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const CAPABILITIES: [&str; 2] = ["workflow_task_turns", "staged_workflow_patches"];
const GROUPED_INPUTS: &str = "grouped_workflow_turn_inputs";
const COMMAND_OUTCOME_INPUTS: &str = "command_outcome_turn_inputs";
/// Marks a run in which the Server records which turn applies each result of a
/// group. It does so only with its setting for that, and not for older runs.
const GROUPED_INPUTS_RECORDED: &str = "grouped_workflow_turn_inputs_required";
pub(super) const UNSUPPORTED_PATCH_REASON: &str = "unsupported_workflow_patch";

#[derive(Clone)]
pub(super) struct Registration {
    pub(super) token: Arc<str>,
    pub(super) declared: Arc<BTreeSet<String>>,
}

pub(super) fn observed_replay(
    registration: Option<&Registration>,
    wire: &Value,
    events: &[HistoryEvent],
) -> Result<Option<Arc<Replay>>> {
    let Some(observation) = Observation::read(wire, events)? else {
        return Ok(None);
    };
    let registration = registration.ok_or_else(|| {
        Error::WorkerLoop("tracked workflow observation requires acknowledged protocol 1.24".into())
    })?;
    Replay::from_observation(events, &observation, &registration.declared)
        .map(|replay| Some(Arc::new(replay)))
}

/// Offer the tracked-turn profile and the reader of SDK behavior flags.
pub(super) fn add_registration_offer(body: &mut Value, change_ids: &BTreeSet<String>) {
    for name in CAPABILITIES
        .into_iter()
        .chain([GROUPED_INPUTS, COMMAND_OUTCOME_INPUTS])
    {
        body["capability_manifest"][name] = serde_json::json!({
            "supported": true,
            "minimum_protocol_version": WORKER_PROTOCOL,
        });
    }
    body["capability_manifest"][sdk_behavior_flags::CAPABILITY] = sdk_behavior_flags::descriptor();
    body["supported_patch_ids"] = serde_json::json!(change_ids);
}

pub(super) fn unsupported_patch_failure(change_id: &str, recorded_version: i32) -> Value {
    serde_json::json!({
        "reason": UNSUPPORTED_PATCH_REASON,
        "type": "worker_incompatibility",
        "message": "Worker lacks support for this patch.",
        "change_id": change_id,
        "recorded_version": recorded_version,
    })
}

impl Registration {
    pub(super) fn confirm(
        response: &Value,
        worker_id: &str,
        namespace: &str,
        queue: &str,
        declared: Arc<BTreeSet<String>>,
    ) -> Result<Self> {
        if response["registered"] != true
            || response["worker_id"] != worker_id
            || response["task_queue"] != queue
            || response["runtime"] != "rust"
            || !response["namespace"]
                .as_str()
                .is_some_and(|value| value.eq_ignore_ascii_case(namespace))
        {
            return Err(Error::WorkerLoop(
                "invalid staged workflow registration receipt".into(),
            ));
        }
        let token = response["registration_token"]
            .as_str()
            .filter(|value| {
                value.len() == 32
                    && value
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            })
            .ok_or_else(|| {
                Error::WorkerLoop("invalid staged workflow registration token receipt".into())
            })?;
        Ok(Self {
            token: Arc::from(token),
            declared,
        })
    }

    pub(super) async fn release_workflow(
        &self,
        client: &Client,
        task: &WorkflowTask,
        change_id: &str,
        recorded_version: i32,
    ) -> Result<()> {
        self.release_workflow_claim(
            client,
            task,
            "failure",
            unsupported_patch_failure(change_id, recorded_version),
            UNSUPPORTED_PATCH_REASON,
        )
        .await
    }

    /// Release a claim whose effective set holds a flag this SDK does not
    /// know, so a compatible reader can take the same logical turn. The
    /// report carries no `failure`; the run's retry budget is untouched.
    pub(super) async fn release_unsupported_flag(
        &self,
        client: &Client,
        task: &WorkflowTask,
        flag_id: &str,
        turn_sequence: u64,
    ) -> Result<()> {
        self.release_workflow_claim(
            client,
            task,
            "sdk_behavior_flag_incompatibility",
            serde_json::json!({"flag_id": flag_id, "turn_sequence": turn_sequence}),
            sdk_behavior_flags::UNSUPPORTED_REASON,
        )
        .await
    }

    async fn release_workflow_claim(
        &self,
        client: &Client,
        task: &WorkflowTask,
        member: &str,
        report: Value,
        reason: &str,
    ) -> Result<()> {
        let task_id = &task.task_id;
        let run_id = task
            .run_id
            .as_deref()
            .ok_or_else(|| Error::WorkerLoop("staged workflow claim has no run ID".into()))?;
        let owner = task
            .lease_owner
            .as_deref()
            .ok_or_else(|| Error::WorkerLoop("staged workflow claim has no lease owner".into()))?;
        let attempt = task.workflow_task_attempt;
        let mut body = serde_json::json!({
            "lease_owner": owner,
            "workflow_task_attempt": attempt,
            "registration_token": &*self.token,
        });
        body[member] = report;
        let path = format!(
            "/worker/workflow-tasks/{}/fail",
            path_segment("task_id", task_id)?
        );
        let receipt: Value = client
            .request_json(
                reqwest::Method::POST,
                &path,
                RequestProtocol::Worker(WORKER_PROTOCOL),
                Some(&body),
            )
            .await
            .map_err(|error| self.redact_token(error))?;
        if receipt["task_id"] != task_id.as_str()
            || receipt["run_id"] != run_id
            || receipt["workflow_task_attempt"].as_u64() != Some(attempt)
            || receipt["outcome"] != "released"
            || receipt["recorded"] != true
            || receipt["reason"] != reason
        {
            return Err(Error::WorkerLoop(format!(
                "invalid {reason} workflow release receipt"
            )));
        }
        Ok(())
    }

    pub(super) async fn deregister(
        &self,
        client: &Client,
        worker_id: &str,
    ) -> Result<WorkerDeregistrationEnvelope> {
        let path = format!(
            "/worker/registrations/{}/deregister",
            path_segment("worker_id", worker_id)?,
        );
        let body = serde_json::json!({"registration_token": &*self.token});
        let receipt: Value = client
            .request_json(
                reqwest::Method::POST,
                &path,
                RequestProtocol::DefaultWorker,
                Some(&body),
            )
            .await
            .map_err(|error| self.redact_token(error))?;
        if receipt["worker_id"] != worker_id
            || receipt["registration_token"].as_str() != Some(self.token.as_ref())
            || receipt["outcome"] != "deregistered"
        {
            return Err(Error::WorkerLoop(
                "invalid staged worker deregistration receipt".into(),
            ));
        }
        Ok(serde_json::from_value(receipt)?)
    }

    pub(super) async fn release_query(
        &self,
        client: &Client,
        task: &QueryTask,
        change_id: &str,
        recorded_version: i32,
    ) -> Result<()> {
        let task_id = &task.query_task_id;
        let owner = task
            .lease_owner
            .as_deref()
            .ok_or_else(|| Error::WorkerLoop("staged query claim has no lease owner".into()))?;
        let attempt = task.query_task_attempt;
        let body = serde_json::json!({
            "lease_owner": owner,
            "query_task_attempt": attempt,
            "registration_token": &*self.token,
            "failure": unsupported_patch_failure(change_id, recorded_version),
        });
        let path = format!(
            "/worker/query-tasks/{}/fail",
            path_segment("query_task_id", task_id)?
        );
        let receipt: Value = client
            .request_json(
                reqwest::Method::POST,
                &path,
                RequestProtocol::Worker(QUERY_TASK_MINIMUM_WORKER_PROTOCOL_VERSION),
                Some(&body),
            )
            .await
            .map_err(|error| self.redact_token(error))?;
        if receipt["query_task_id"] != task_id.as_str()
            || receipt["query_task_attempt"].as_u64() != Some(attempt)
            || receipt["outcome"] != "released"
            || receipt["recorded"] != true
            || receipt["reason"] != UNSUPPORTED_PATCH_REASON
        {
            return Err(Error::WorkerLoop(
                "invalid staged query release receipt".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn redact_token(&self, error: Error) -> Error {
        match error {
            Error::Http { status, body } => Error::Http {
                status,
                body: body.replace(&*self.token, "[redacted]"),
            },
            error => error,
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct Replay {
    turns: Vec<WorkflowTaskTurn>,
    current: usize,
    read_only: bool,
    inputs: BTreeMap<u64, usize>,
    timers: BTreeMap<u64, u64>,
    activities: BTreeMap<u64, u64>,
    grouped_children: BTreeMap<u64, u64>,
    group_inputs_recorded: bool,
    signal_receipts: BTreeMap<u64, u64>,
    markers: BTreeMap<u64, u64>,
    patches: BTreeMap<String, StagedPatchReadiness>,
    flags: Vec<Activation>,
}

pub(super) fn declared_ids(ids: &[&str]) -> Result<BTreeSet<String>> {
    let mut declared = BTreeSet::new();
    for id in ids {
        if !valid_change_id(id) || !declared.insert((*id).to_owned()) {
            return Err(Error::WorkerLoop(
                "staged patch IDs must be unique nonempty strings without surrounding whitespace"
                    .into(),
            ));
        }
    }
    Ok(declared)
}

impl Replay {
    pub(super) fn from_claim(
        history: &TrackedWorkflowTaskHistory,
        declared: &BTreeSet<String>,
    ) -> Result<Self> {
        // Flags are checked first: an unknown effective flag releases the
        // claim before anything else in this history is interpreted.
        let flags = sdk_behavior_flags::check_claim(
            &history.events,
            &history.turns,
            &history.current_turn,
            &history.effective_sdk_behavior_flags,
        )?;
        let state = history
            .staged_patch_state
            .as_ref()
            .ok_or_else(|| fault(None, "tracked claim is missing its frozen patch state"))?;
        if state.turn_sequence != history.current_turn.turn_sequence {
            return Err(fault(None, "the frozen patch state names another turn"));
        }
        let mut replay = Self::new(
            &history.events,
            &history.turns,
            &history.applications,
            history
                .pending_input
                .into_iter()
                .chain(history.pending_group_inputs.iter().copied()),
            Some(state),
            declared,
        )?;
        replay.flags = flags;
        Ok(replay)
    }

    /// A recorded snapshot: offline replay, a query or an update validation.
    pub(super) fn from_observation(
        events: &[HistoryEvent],
        observation: &Observation,
        declared: &BTreeSet<String>,
    ) -> Result<Self> {
        let flags = sdk_behavior_flags::check_snapshot(events, &observation.turns)?;
        let mut replay = Self::new(
            events,
            &observation.turns,
            &observation.applications,
            std::iter::empty(),
            None,
            declared,
        )?;
        replay.flags = flags;
        Ok(replay)
    }

    /// Whether `id` is effective at the replay's current logical turn. The
    /// emitting turn keeps its inherited set; each later turn applies it.
    pub(super) fn has_behavior_flag(&self, id: &str) -> bool {
        let turn = &self.turns[self.current];
        self.flags
            .iter()
            .any(|activation| activation.id == id && activation.effective_for(turn))
    }

    /// An advertised outcome can predate the turn that actually applies it.
    /// Read-only replay stays at the committed state until that turn exists.
    pub(super) fn defers_observation(&self, event: &HistoryEvent) -> bool {
        if !self.read_only
            || event.payload["parallel_group_id"].is_string()
            || event.payload["parallel_group_path"]
                .as_array()
                .is_some_and(|path| !path.is_empty())
        {
            return false;
        }
        let Some(sequence) = event.raw.get("sequence").and_then(Value::as_u64) else {
            return false;
        };
        match event.event_type.as_str() {
            "SignalReceived" => !self.signal_receipts.contains_key(&sequence),
            "TimerFired" if !is_internal_timer_event(event) => !self.inputs.contains_key(&sequence),
            "ActivityCompleted" | "ActivityFailed" | "ActivityTimedOut" => {
                !self.inputs.contains_key(&sequence)
            }
            _ => false,
        }
    }

    fn new(
        events: &[HistoryEvent],
        turns: &[WorkflowTaskTurn],
        applications: &[WorkflowTaskInput],
        pending: impl IntoIterator<Item = WorkflowTaskInput>,
        frozen: Option<&StagedWorkflowPatchState>,
        declared: &BTreeSet<String>,
    ) -> Result<Self> {
        let mut input_turns = BTreeMap::new();
        let mut signal_applications = BTreeMap::new();
        let mut update_applications = BTreeMap::new();
        for input in applications {
            let turn_index = (input.turn_sequence - 1) as usize;
            let event = input
                .history_sequence
                .checked_sub(1)
                .and_then(|index| usize::try_from(index).ok())
                .and_then(|index| events.get(index))
                .ok_or_else(|| fault(Some(input.history_sequence), "applied input has no event"))?;
            if !is_application_event(event)
                && !accepts_command_outcome_input(event, input.history_sequence, turns, turn_index)
            {
                return Err(fault(
                    Some(input.history_sequence),
                    "an applied input references a non-application event",
                ));
            }
            if let Some(id) = signal_id(event) {
                if signal_applications
                    .insert(id, input.history_sequence)
                    .is_some()
                {
                    return Err(fault(
                        Some(input.history_sequence),
                        "a signal has two applying events",
                    ));
                }
            }
            if matches!(
                event.event_type.as_str(),
                "UpdateApplied" | "UpdateCompleted"
            ) {
                let id = event.payload["update_id"]
                    .as_str()
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| {
                        fault(
                            Some(input.history_sequence),
                            "an update application has no update ID",
                        )
                    })?;
                if update_applications
                    .insert(id, input.history_sequence)
                    .is_some()
                {
                    return Err(fault(
                        Some(input.history_sequence),
                        "an update has two applying events",
                    ));
                }
            }
            input_turns.insert(input.history_sequence, (input.turn_sequence - 1) as usize);
        }
        for input in pending {
            let turn_index = (input.turn_sequence - 1) as usize;
            if let Some(event) = input
                .history_sequence
                .checked_sub(1)
                .and_then(|index| usize::try_from(index).ok())
                .and_then(|index| events.get(index))
            {
                if is_command_outcome_event(event)
                    && !accepts_command_outcome_input(
                        event,
                        input.history_sequence,
                        turns,
                        turn_index,
                    )
                {
                    return Err(fault(
                        Some(input.history_sequence),
                        "a pending command outcome input lies outside its turn window",
                    ));
                }
            }
            input_turns.insert(input.history_sequence, turn_index);
        }
        let mut patches: BTreeMap<_, _> = declared
            .iter()
            .map(|id| (id.clone(), StagedPatchReadiness::Unready))
            .collect();
        if let Some(state) = frozen {
            for (id, readiness) in &state.states {
                if let Some(declared_readiness) = patches.get_mut(id) {
                    *declared_readiness = *readiness;
                } else if *readiness != StagedPatchReadiness::Unready {
                    return Err(fault(None, "claim has readiness for an undeclared patch"));
                }
            }
        }
        let mut timers = BTreeMap::new();
        let mut activities = BTreeMap::new();
        let mut grouped_children = BTreeMap::new();
        let mut markers = BTreeMap::new();
        let mut signal_receipts = BTreeMap::new();
        let mut staged_ids = BTreeSet::new();
        for event in events {
            let history_sequence = event
                .raw
                .get("sequence")
                .and_then(Value::as_u64)
                .ok_or_else(|| fault(None, "tracked event has no history position"))?;
            match event.event_type.as_str() {
                "SignalReceived" => {
                    if let Some(application) = signal_id(event)
                        .and_then(|id| signal_applications.get(id))
                        .copied()
                        .or_else(|| {
                            input_turns
                                .contains_key(&history_sequence)
                                .then_some(history_sequence)
                        })
                    {
                        signal_receipts.insert(history_sequence, application);
                    }
                }
                "SignalApplied" if input_turns.contains_key(&history_sequence) => {
                    signal_receipts.insert(history_sequence, history_sequence);
                }
                _ => {}
            }
            if event.event_type == "VersionMarkerRecorded"
                && event.payload["staged_workflow_patch"] == true
            {
                verify_staged_marker(event, turns, &mut staged_ids, declared)?;
            }
            let index = match event.event_type.as_str() {
                "VersionMarkerRecorded" => &mut markers,
                "TimerFired" if !is_internal_timer_event(event) => &mut timers,
                "ActivityCompleted" | "ActivityFailed" | "ActivityTimedOut" => &mut activities,
                "ChildRunCompleted" | "ChildRunFailed" | "ChildRunCancelled"
                | "ChildRunTerminated"
                    if event.payload["parallel_group_path"]
                        .as_array()
                        .and_then(|path| path.first())
                        .is_some_and(|group| group["parallel_group_kind"] == "child") =>
                {
                    &mut grouped_children
                }
                _ => continue,
            };
            let Some(sequence) = durable_event_sequence(event) else {
                continue;
            };
            if index.insert(sequence, history_sequence).is_some() {
                return Err(fault(
                    Some(history_sequence),
                    "recorded decision repeats a command position",
                ));
            }
        }
        Ok(Self {
            turns: turns.to_vec(),
            current: 0,
            read_only: frozen.is_none(),
            inputs: input_turns,
            timers,
            activities,
            grouped_children,
            group_inputs_recorded: events
                .iter()
                .any(|event| event.payload[GROUPED_INPUTS_RECORDED] == true),
            signal_receipts,
            markers,
            patches,
            flags: Vec::new(),
        })
    }

    pub(super) fn consume_timer(&mut self, sequence: u64) {
        let event = self.timers.get(&sequence).copied();
        self.consume_input(event);
    }

    /// Whether the Server has given these results of a group or a selection to
    /// a turn, which the workflow has then reached.
    pub(super) fn consume_group_applications(&mut self, sequences: &[u64]) -> bool {
        let events: Vec<_> = sequences
            .iter()
            .filter_map(|sequence| {
                self.timers
                    .get(sequence)
                    .or_else(|| self.group_outcome(sequence))
                    .copied()
            })
            .collect();
        let turns: Vec<_> = events
            .iter()
            .filter_map(|event| self.inputs.get(event).copied())
            .collect();
        let turn = match turns.into_iter().max() {
            Some(turn) => Some(turn),
            None => self.first_turn_with(events.into_iter().max()),
        };
        if let Some(turn) = turn {
            self.current = self.current.max(turn);
        }
        turn.is_some()
    }

    /// The first turn that saw this result of a group, in a run in which the
    /// Server doesn't record that.
    fn first_turn_with(&self, event: Option<u64>) -> Option<usize> {
        let event = event.filter(|_| !self.group_inputs_recorded)?;
        let turn = self
            .turns
            .partition_point(|turn| turn.history_start_sequence < event);
        (turn < self.turns.len()).then_some(turn)
    }

    /// The order in which failed members of a group count, or none for one that
    /// no turn has seen. The Server records only the member that counts, and
    /// without that record it's the first one in history.
    pub(super) fn group_failure_order(&self, command_sequence: u64) -> Option<u64> {
        let event = *self.group_outcome(&command_sequence)?;
        if self.inputs.contains_key(&event) {
            return Some(0);
        }
        self.first_turn_with(Some(event)).map(|_| event)
    }

    pub(super) fn group_outcome_is_visible(&self, command_sequence: u64) -> bool {
        self.group_outcome(&command_sequence)
            .is_some_and(|event| *event <= self.turns[self.current].history_start_sequence)
    }

    fn group_outcome(&self, command_sequence: &u64) -> Option<&u64> {
        self.activities
            .get(command_sequence)
            .or_else(|| self.grouped_children.get(command_sequence))
    }

    pub(super) fn consume_activity(&mut self, sequence: u64) {
        let event = self.activities.get(&sequence).copied();
        self.consume_input(event);
    }

    pub(super) fn consume_signal(&mut self, receipt: Option<u64>) {
        let event = receipt.and_then(|receipt| self.signal_receipts.get(&receipt).copied());
        self.consume_input(event);
    }

    /// The workflow goes on after a condition that became true, in the turn
    /// that recorded its next step, or in this one.
    pub(super) fn consume_condition(&mut self, next_step: Option<u64>) {
        let turn = match next_step {
            Some(sequence) => self
                .turns
                .partition_point(|turn| turn.history_start_sequence < sequence),
            None => self.turns.len(),
        };
        self.current = self.current.max(turn.saturating_sub(1));
    }

    /// The workflow reaches the turn that brought this event. An event that
    /// came earlier, such as a signal that waited, changes nothing.
    fn consume_input(&mut self, event: Option<u64>) {
        if let Some(turn) = event.and_then(|event| self.inputs.get(&event)) {
            self.current = self.current.max(*turn);
        }
    }

    /// The Server records only some results as inputs of a turn. Without that
    /// record, a result belongs to the first turn that began after it.
    pub(super) fn reach(&mut self, event: Option<u64>) {
        let Some(event) = event else { return };
        let first = self
            .turns
            .partition_point(|turn| turn.history_start_sequence < event);
        let turn = self.inputs.get(&event).copied().unwrap_or(first);
        if turn < self.turns.len() {
            self.current = self.current.max(turn);
        }
    }

    pub(super) fn has_patch(&self, change_id: &str) -> bool {
        self.patches.contains_key(change_id)
    }

    /// The start cut already existed when this turn was claimed.
    pub(super) fn marker_is_in_current_turn(&self, command_sequence: u64) -> bool {
        let turn = self.turns[self.current];
        self.markers.get(&command_sequence).is_some_and(|sequence| {
            turn.history_start_sequence < *sequence
                && turn.history_end_sequence.is_none_or(|end| *sequence <= end)
        })
    }

    /// A closed turn decides legacy even if this call exhausted its commands.
    pub(super) fn patch_decision(&self, change_id: &str) -> (i32, bool) {
        if self.read_only || self.turns[self.current].history_end_sequence.is_some() {
            return (-1, false);
        }
        match self.patches.get(change_id) {
            Some(StagedPatchReadiness::Active) => (1, true),
            Some(StagedPatchReadiness::Inactive) => (-1, true),
            _ => (-1, false),
        }
    }
}

fn verify_staged_marker<'a>(
    event: &'a HistoryEvent,
    turns: &[WorkflowTaskTurn],
    staged_ids: &mut BTreeSet<&'a str>,
    declared: &BTreeSet<String>,
) -> Result<()> {
    let history_sequence = event.raw.get("sequence").and_then(Value::as_u64);
    let invalid_marker = || fault(history_sequence, "invalid or repeated staged patch marker");
    let sequence = history_sequence.ok_or_else(invalid_marker)?;
    let change_id = event.payload["change_id"]
        .as_str()
        .filter(|id| valid_change_id(id))
        .ok_or_else(invalid_marker)?;
    let recorded_version = match event.payload["version"].as_i64() {
        Some(-1) => -1,
        Some(1) => 1,
        _ => return Err(invalid_marker()),
    };
    if event.payload["min_supported"].as_i64() != Some(-1)
        || event.payload["max_supported"].as_i64() != Some(1)
        || !staged_ids.insert(change_id)
    {
        return Err(invalid_marker());
    }
    let ordinal = turns.partition_point(|turn| turn.history_start_sequence < sequence);
    let author = ordinal.checked_sub(1).and_then(|index| turns.get(index));
    if !author.is_some_and(|turn| turn.history_end_sequence.is_none_or(|end| sequence <= end)) {
        return Err(fault(Some(sequence), "staged marker has no authoring turn"));
    }
    if !declared.contains(change_id) {
        return Err(Error::UnsupportedStagedWorkflowPatch {
            change_id: change_id.to_owned(),
            recorded_version,
        });
    }
    Ok(())
}

fn fault(sequence: Option<u64>, message: &str) -> Error {
    Error::NonDeterministicReplay(failure(sequence, message))
}

fn failure(sequence: Option<u64>, message: &str) -> ReplayFailure {
    ReplayFailure::new(
        "workflow_turn_mismatch",
        sequence,
        Some("original logical workflow turn".into()),
        None,
        message,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tracked_history::{StagedWorkflowPatchState, WorkflowTaskInput};
    use serde_json::json;

    fn marker_claim() -> TrackedWorkflowTaskHistory {
        let current_turn = WorkflowTaskTurn {
            turn_sequence: 2,
            history_start_sequence: 2,
            history_end_sequence: None,
        };
        TrackedWorkflowTaskHistory {
            task_id: "task".into(),
            workflow_task_attempt: 2,
            last_history_sequence: 2,
            current_turn,
            events: vec![
                serde_json::from_value(json!({"sequence": 1, "event_type": "WorkflowStarted"}))
                    .unwrap(),
                serde_json::from_value(json!({
                    "sequence": 2,
                    "event_type": "VersionMarkerRecorded",
                    "payload": {
                        "sequence": 1, "change_id": "pricing-v2", "version": 1,
                        "min_supported": -1, "max_supported": 1, "staged_workflow_patch": true
                    }
                }))
                .unwrap(),
            ],
            turns: vec![
                WorkflowTaskTurn {
                    turn_sequence: 1,
                    history_start_sequence: 1,
                    history_end_sequence: Some(2),
                },
                current_turn,
            ],
            applications: Vec::new(),
            pending_input: None,
            pending_group_inputs: Vec::new(),
            staged_patch_state: Some(StagedWorkflowPatchState {
                turn_sequence: 2,
                states: BTreeMap::new(),
            }),
            effective_sdk_behavior_flags: Vec::new(),
        }
    }

    #[test]
    fn an_unsupported_marked_change_is_distinct_from_replay_divergence() {
        let mut claim = marker_claim();
        assert!(matches!(
            Replay::from_claim(&claim, &BTreeSet::new()),
            Err(Error::UnsupportedStagedWorkflowPatch { change_id, recorded_version: 1 })
                if change_id == "pricing-v2"
        ));
        let declared = BTreeSet::from(["pricing-v2".to_owned()]);
        let replay = Replay::from_claim(&claim, &declared).unwrap();
        assert!(replay.marker_is_in_current_turn(1));

        claim.events[1].payload["version"] = json!(0);
        assert!(matches!(
            Replay::from_claim(&claim, &BTreeSet::new()),
            Err(Error::NonDeterministicReplay(ReplayFailure {
                sequence: Some(2),
                ..
            }))
        ));
        claim.events[1].payload["version"] = json!(1);
        claim.turns[0].history_end_sequence = Some(1);
        assert!(matches!(
            Replay::from_claim(&claim, &declared),
            Err(Error::NonDeterministicReplay(failure)) if failure.message.contains("authoring turn")
        ));
    }

    #[test]
    fn a_committed_application_must_name_a_supported_event() {
        let mut claim = marker_claim();
        claim.applications.push(WorkflowTaskInput {
            history_sequence: 1,
            turn_sequence: 1,
        });
        assert!(matches!(
            Replay::from_claim(&claim, &BTreeSet::new()),
            Err(Error::NonDeterministicReplay(failure))
                if failure.sequence == Some(1) && failure.message.contains("non-application")
        ));
    }

    #[test]
    fn a_condition_that_became_true_begins_its_task_s_turn() {
        let mut claim = marker_claim();
        claim.events[1] = serde_json::from_value(json!({
            "sequence": 2, "event_type": "SignalReceived", "payload": {"signal_id": "release"}
        }))
        .unwrap();
        claim.events.extend([
            serde_json::from_value(json!({
                "sequence": 3, "event_type": "SignalApplied", "payload": {"signal_id": "release"}
            }))
            .unwrap(),
            serde_json::from_value(json!({
                "sequence": 4, "event_type": "ConditionWaitSatisfied",
                "payload": {"sequence": 1}
            }))
            .unwrap(),
        ]);
        claim.last_history_sequence = 4;
        claim.applications.push(WorkflowTaskInput {
            history_sequence: 3,
            turn_sequence: 2,
        });
        claim
            .staged_patch_state
            .as_mut()
            .unwrap()
            .states
            .insert("pricing-v2".into(), StagedPatchReadiness::Active);
        let declared = BTreeSet::from(["pricing-v2".to_owned()]);
        let mut replay = Replay::from_claim(&claim, &declared).unwrap();
        assert_eq!(replay.patch_decision("pricing-v2"), (-1, false));
        replay.consume_condition(None);
        assert_eq!(replay.patch_decision("pricing-v2"), (1, true));
    }

    #[test]
    fn command_outcome_turn_inputs_accept_valid_window_match_inference_and_refuse_invalid_cases() {
        let valid_outcomes = [
            (
                "ServiceCallStarted",
                json!({"sequence": 1, "operation_mode": "sync", "wait_for": "accepted"}),
            ),
            (
                "ServiceCallStarted",
                json!({"sequence": 1, "operation_mode": "async", "wait_for": "completed"}),
            ),
            ("ServiceCallCompleted", json!({"sequence": 1})),
            ("ServiceCallFailed", json!({"sequence": 1})),
            ("ServiceCallCancelled", json!({"sequence": 1})),
            ("ExternalSignalDelivered", json!({"sequence": 1})),
            ("ExternalSignalFailed", json!({"sequence": 1})),
        ];

        let turns_json = json!([
            {"turn_sequence": 1, "history_start_sequence": 1, "history_end_sequence": 2},
            {"turn_sequence": 2, "history_start_sequence": 3, "history_end_sequence": 4},
            {"turn_sequence": 3, "history_start_sequence": 5, "history_end_sequence": null},
        ]);

        for (kind, payload) in valid_outcomes {
            let events: Vec<HistoryEvent> = vec![
                serde_json::from_value(json!({"sequence": 1, "event_type": "WorkflowStarted"}))
                    .unwrap(),
                serde_json::from_value(json!({
                    "sequence": 2,
                    "event_type": "ExternalSignalRequested",
                    "payload": {"sequence": 1}
                }))
                .unwrap(),
                serde_json::from_value(json!({
                    "sequence": 3,
                    "event_type": kind,
                    "payload": payload
                }))
                .unwrap(),
                serde_json::from_value(json!({
                    "sequence": 4,
                    "event_type": "SideEffectRecorded",
                    "payload": {"sequence": 2}
                }))
                .unwrap(),
                serde_json::from_value(json!({
                    "sequence": 5,
                    "event_type": "TimerFired",
                    "payload": {"sequence": 3}
                }))
                .unwrap(),
            ];

            // Committed input in (turns[0].start=1, turns[1].start=3] is accepted on turn 2
            // and reaches the same turn as inference when the input is absent.
            let committed_wire = json!({
                "last_history_sequence": 5,
                "workflow_task_turns": turns_json,
                "workflow_task_turn_inputs": [{"history_sequence": 3, "turn_sequence": 2}],
            });
            let observation = Observation::read(&committed_wire, &events)
                .unwrap_or_else(|e| panic!("{kind} committed observation failed: {e}"))
                .unwrap();
            let mut with_input =
                Replay::from_observation(&events, &observation, &BTreeSet::new()).unwrap();
            with_input.reach(Some(3));

            let inferred_wire = json!({
                "last_history_sequence": 5,
                "workflow_task_turns": turns_json,
                "workflow_task_turn_inputs": [],
            });
            let inferred_obs = Observation::read(&inferred_wire, &events).unwrap().unwrap();
            let mut without_input =
                Replay::from_observation(&events, &inferred_obs, &BTreeSet::new()).unwrap();
            without_input.reach(Some(3));
            assert_eq!(with_input.current, 1, "{kind}");
            assert_eq!(with_input.current, without_input.current, "{kind}");

            // Pending input on current turn 2 is accepted when history_sequence=3 is in (1, 3].
            let pending_turns = vec![
                WorkflowTaskTurn {
                    turn_sequence: 1,
                    history_start_sequence: 1,
                    history_end_sequence: Some(2),
                },
                WorkflowTaskTurn {
                    turn_sequence: 2,
                    history_start_sequence: 3,
                    history_end_sequence: None,
                },
            ];
            let pending_claim = TrackedWorkflowTaskHistory {
                task_id: "task".into(),
                workflow_task_attempt: 1,
                last_history_sequence: 3,
                current_turn: pending_turns[1],
                events: events[..3].to_vec(),
                turns: pending_turns,
                applications: Vec::new(),
                pending_input: Some(WorkflowTaskInput {
                    history_sequence: 3,
                    turn_sequence: 2,
                }),
                pending_group_inputs: Vec::new(),
                staged_patch_state: Some(StagedWorkflowPatchState {
                    turn_sequence: 2,
                    states: BTreeMap::new(),
                }),
                effective_sdk_behavior_flags: Vec::new(),
            };
            let mut pending_replay = Replay::from_claim(&pending_claim, &BTreeSet::new()).unwrap();
            pending_replay.reach(Some(3));
            assert_eq!(pending_replay.current, 1, "{kind} pending");

            // One turn later (turn 3, window (3, 5]) must be refused.
            let late_wire = json!({
                "last_history_sequence": 5,
                "workflow_task_turns": turns_json,
                "workflow_task_turn_inputs": [{"history_sequence": 3, "turn_sequence": 3}],
            });
            assert!(
                Observation::read(&late_wire, &events).is_err(),
                "{kind} on later turn must be refused"
            );
        }

        // ServiceCallStarted for a sync call waiting for completion does not resolve the call.
        let non_resolving_events: Vec<HistoryEvent> = vec![
            serde_json::from_value(json!({"sequence": 1, "event_type": "WorkflowStarted"}))
                .unwrap(),
            serde_json::from_value(json!({
                "sequence": 2,
                "event_type": "ServiceCallStarted",
                "payload": {"sequence": 1, "operation_mode": "sync", "wait_for": "completed"}
            }))
            .unwrap(),
            serde_json::from_value(json!({
                "sequence": 3,
                "event_type": "ServiceCallCompleted",
                "payload": {"sequence": 1}
            }))
            .unwrap(),
        ];
        let two_turns_json = json!([
            {"turn_sequence": 1, "history_start_sequence": 1, "history_end_sequence": 1},
            {"turn_sequence": 2, "history_start_sequence": 2, "history_end_sequence": 3},
        ]);
        let bad_admission = json!({
            "last_history_sequence": 3,
            "workflow_task_turns": two_turns_json,
            "workflow_task_turn_inputs": [{"history_sequence": 2, "turn_sequence": 2}],
        });
        assert!(Observation::read(&bad_admission, &non_resolving_events).is_err());

        // Registration offer advertises command_outcome_turn_inputs at protocol 1.24.
        let mut offer = json!({"capability_manifest": {}});
        add_registration_offer(&mut offer, &BTreeSet::new());
        assert_eq!(
            offer["capability_manifest"]["command_outcome_turn_inputs"],
            json!({"supported": true, "minimum_protocol_version": WORKER_PROTOCOL})
        );
    }
}
