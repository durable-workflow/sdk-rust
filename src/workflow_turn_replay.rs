//! Track the logical turn reached by consumption of durable inputs.

use crate::sdk_behavior_flags::{self, Activation};
use crate::tracked_history::{
    is_application_event, signal_id, valid_change_id, Observation, StagedPatchReadiness,
    StagedWorkflowPatchState, TrackedWorkflowTaskHistory, WorkflowTaskInput, WorkflowTaskTurn,
    WORKER_PROTOCOL,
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
pub(super) const UNSUPPORTED_PATCH_REASON: &str = "unsupported_workflow_patch";

#[derive(Clone)]
pub(super) struct Registration {
    pub(super) token: Arc<str>,
    pub(super) declared: Arc<BTreeSet<String>>,
    /// The Server acknowledged `sdk_behavior_flags_reader` for this
    /// registration, so flagged histories may reach it.
    pub(super) flag_reader: bool,
}

/// What a registration offers once discovery advertises the turn profile.
pub(super) struct Offer {
    pub(super) declared: Arc<BTreeSet<String>>,
    pub(super) flag_reader: bool,
}

pub(super) struct Claim {
    pub(super) registration: Registration,
    pub(super) replay: Result<Replay>,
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
    Replay::from_observation(
        events,
        &observation,
        &registration.declared,
        registration.flag_reader,
    )
    .map(|replay| Some(Arc::new(replay)))
}

pub(super) fn supports_staged_turns(values: &Value) -> bool {
    CAPABILITIES.iter().all(|&name| {
        values[name]["supported"] == true
            && values[name]["minimum_protocol_version"] == WORKER_PROTOCOL
    })
}

/// Offer the tracked-turn profile and, when discovery advertised it, the SDK
/// behavior flag reader. The reader is offered only with the turn profile.
pub(super) fn add_registration_offer(
    body: &mut Value,
    change_ids: &BTreeSet<String>,
    flag_reader: bool,
) {
    for name in CAPABILITIES.into_iter().chain([GROUPED_INPUTS]) {
        body["capability_manifest"][name] = serde_json::json!({
            "supported": true,
            "minimum_protocol_version": WORKER_PROTOCOL,
        });
    }
    if flag_reader {
        body["capability_manifest"][sdk_behavior_flags::CAPABILITY] =
            sdk_behavior_flags::descriptor();
    }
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
        offered_flag_reader: bool,
    ) -> Result<Option<Self>> {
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
        if response["protocol_version"] != WORKER_PROTOCOL
            || !supports_staged_turns(&response["server_capabilities"])
        {
            return Ok(None);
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
        // A reader offer that the accepted registration does not acknowledge
        // leaves the worker unable to tell flagged work from ordinary work.
        if offered_flag_reader && !sdk_behavior_flags::advertised(&response["server_capabilities"])
        {
            return Err(Error::WorkerLoop(format!(
                "{}: the Server accepted the workflow turn profile without acknowledging the offered {}",
                sdk_behavior_flags::REGISTRATION_MISMATCH,
                sdk_behavior_flags::CAPABILITY,
            )));
        }
        Ok(Some(Self {
            token: Arc::from(token),
            declared,
            flag_reader: offered_flag_reader,
        }))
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
    consumed: BTreeSet<u64>,
    input_fault: Option<ReplayFailure>,
    timers: BTreeMap<u64, u64>,
    activities: BTreeMap<u64, u64>,
    grouped_children: BTreeMap<u64, u64>,
    signal_receipts: BTreeMap<u64, u64>,
    condition_applications: BTreeMap<u64, u64>,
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
        flag_reader: bool,
    ) -> Result<Self> {
        // Flags are checked first: an unknown effective flag releases the
        // claim before anything else in this history is interpreted.
        let flags = sdk_behavior_flags::check_claim(
            &history.events,
            &history.turns,
            &history.current_turn,
            &history.effective_sdk_behavior_flags,
            flag_reader,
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
    /// `flag_reader` is false only for a live registration without the reader.
    pub(super) fn from_observation(
        events: &[HistoryEvent],
        observation: &Observation,
        declared: &BTreeSet<String>,
        flag_reader: bool,
    ) -> Result<Self> {
        let flags = sdk_behavior_flags::check_snapshot(events, &observation.turns, flag_reader)?;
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
            let event = input
                .history_sequence
                .checked_sub(1)
                .and_then(|index| usize::try_from(index).ok())
                .and_then(|index| events.get(index))
                .ok_or_else(|| fault(Some(input.history_sequence), "applied input has no event"))?;
            if !is_application_event(event) {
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
            input_turns.insert(input.history_sequence, (input.turn_sequence - 1) as usize);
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
        let mut update_receipts = BTreeMap::new();
        let mut condition_applications = BTreeMap::new();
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
                "UpdateAccepted" => {
                    if let Some(application) = event.payload["update_id"]
                        .as_str()
                        .and_then(|id| update_applications.get(id))
                    {
                        update_receipts.insert(history_sequence, *application);
                    }
                }
                "ConditionWaitSatisfied" | "ConditionWaitTimedOut" => {
                    let application = if input_turns.contains_key(&history_sequence) {
                        Some(history_sequence)
                    } else {
                        signal_id(event)
                            .and_then(|id| signal_applications.get(id).copied())
                            .or_else(|| {
                                let receipt = event.payload["input_receipt_sequence"].as_u64()?;
                                signal_receipts
                                    .get(&receipt)
                                    .or_else(|| update_receipts.get(&receipt))
                                    .copied()
                            })
                    };
                    if let (Some(command), Some(application)) =
                        (durable_event_sequence(event), application)
                    {
                        if condition_applications
                            .insert(command, application)
                            .is_some()
                        {
                            return Err(fault(
                                Some(history_sequence),
                                "a condition has two application boundaries",
                            ));
                        }
                    }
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
            consumed: BTreeSet::new(),
            input_fault: None,
            timers,
            activities,
            grouped_children,
            signal_receipts,
            condition_applications,
            markers,
            patches,
            flags: Vec::new(),
        })
    }

    pub(super) fn consume_timer(&mut self, sequence: u64) -> Result<()> {
        let Some(history_sequence) = self.timers.get(&sequence).copied() else {
            return Err(
                self.record_input_fault(None, "a completed timer has no recorded history position")
            );
        };
        self.consume_input(history_sequence)
    }

    /// Group and selection results consume only outcomes the producer bound
    /// to a turn.
    pub(super) fn consume_group_applications(&mut self, sequences: &[u64]) -> Result<bool> {
        let mut applications: Vec<_> = sequences
            .iter()
            .filter_map(|sequence| {
                let event = self
                    .timers
                    .get(sequence)
                    .or_else(|| self.group_outcome(sequence))?;
                self.inputs.get(event).map(|turn| (*turn, *event))
            })
            .collect();
        applications.sort_unstable();
        for &(_, event) in &applications {
            self.consume_input(event)?;
        }
        Ok(!applications.is_empty())
    }

    pub(super) fn has_group_outcome_application(&self, command_sequence: u64) -> bool {
        self.group_outcome(&command_sequence)
            .is_some_and(|event| self.inputs.contains_key(event))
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

    pub(super) fn consume_activity(&mut self, sequence: u64) -> Result<()> {
        let Some(history_sequence) = self.activities.get(&sequence).copied() else {
            return Err(self
                .record_input_fault(None, "a settled activity has no recorded history position"));
        };
        self.consume_input(history_sequence)
    }

    pub(super) fn consume_signal(&mut self, receipt: Option<u64>) -> Result<()> {
        let Some(receipt) = receipt else {
            return Err(self
                .record_input_fault(None, "a delivered signal has no recorded history position"));
        };
        let Some(sequence) = self.signal_receipts.get(&receipt).copied() else {
            return Err(
                self.record_input_fault(Some(receipt), "a delivered signal has no applying turn")
            );
        };
        self.consume_input(sequence)
    }

    /// A signal that `wait_signal` returns without a wait. Its applying turn may
    /// be over already.
    pub(super) fn consume_early_signal(&mut self, receipt: Option<u64>) -> Result<()> {
        let applying = receipt
            .and_then(|receipt| self.signal_receipts.get(&receipt))
            .and_then(|sequence| self.inputs.get(sequence));
        if applying.is_some_and(|turn| *turn < self.current) {
            return Ok(());
        }
        self.consume_signal(receipt)
    }

    pub(super) fn consume_condition(&mut self, command_sequence: u64) -> Result<()> {
        if let Some(input) = self.condition_applications.get(&command_sequence).copied() {
            self.consume_input(input)?;
        }
        Ok(())
    }

    fn consume_input(&mut self, sequence: u64) -> Result<()> {
        let Some(turn) = self.inputs.get(&sequence).copied() else {
            return Err(
                self.record_input_fault(Some(sequence), "a consumed input has no applying turn")
            );
        };
        if self.consumed.contains(&sequence) {
            return Ok(());
        }
        if turn < self.current {
            return Err(self.record_input_fault(
                Some(sequence),
                "an input was consumed after its applying turn",
            ));
        }
        self.consumed.insert(sequence);
        self.current = turn;
        Ok(())
    }

    fn record_input_fault(&mut self, sequence: Option<u64>, message: &str) -> Error {
        let failure = failure(sequence, message);
        if self.input_fault.is_none() {
            self.input_fault = Some(failure.clone());
        }
        Error::NonDeterministicReplay(failure)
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

    pub(super) fn verify_completion(&self) -> Result<()> {
        if let Some(failure) = self.input_fault.as_ref() {
            return Err(Error::NonDeterministicReplay(failure.clone()));
        }
        if (!self.read_only && self.current + 1 != self.turns.len())
            || self.consumed.len() != self.inputs.len()
        {
            return Err(fault(
                None,
                "replay did not apply the inputs through the current workflow turn",
            ));
        }
        Ok(())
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
            Replay::from_claim(&claim, &BTreeSet::new(), true),
            Err(Error::UnsupportedStagedWorkflowPatch { change_id, recorded_version: 1 })
                if change_id == "pricing-v2"
        ));
        let declared = BTreeSet::from(["pricing-v2".to_owned()]);
        let replay = Replay::from_claim(&claim, &declared, true).unwrap();
        assert!(replay.marker_is_in_current_turn(1));

        claim.events[1].payload["version"] = json!(0);
        assert!(matches!(
            Replay::from_claim(&claim, &BTreeSet::new(), true),
            Err(Error::NonDeterministicReplay(ReplayFailure {
                sequence: Some(2),
                ..
            }))
        ));
        claim.events[1].payload["version"] = json!(1);
        claim.turns[0].history_end_sequence = Some(1);
        assert!(matches!(
            Replay::from_claim(&claim, &declared, true),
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
            Replay::from_claim(&claim, &BTreeSet::new(), true),
            Err(Error::NonDeterministicReplay(failure))
                if failure.sequence == Some(1) && failure.message.contains("non-application")
        ));
    }

    #[test]
    fn signal_receipt_and_condition_result_use_the_same_committed_application() {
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
                "payload": {"sequence": 1, "workflow_signal_id": "release"}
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
        let mut replay = Replay::from_claim(&claim, &declared, true).unwrap();
        assert_eq!(replay.patch_decision("pricing-v2"), (-1, false));
        assert!(replay.verify_completion().is_err());
        replay.consume_condition(1).unwrap();
        assert_eq!(replay.patch_decision("pricing-v2"), (1, true));
        replay.consume_signal(Some(2)).unwrap();
        assert_eq!(replay.consumed, BTreeSet::from([3]));
        replay.verify_completion().unwrap();
        assert!(replay.consume_signal(Some(1)).is_err());
        assert!(matches!(
            replay.verify_completion(),
            Err(Error::NonDeterministicReplay(ReplayFailure {
                sequence: Some(1),
                ..
            }))
        ));

        claim.events.truncate(2);
        claim.last_history_sequence = 2;
        claim.applications.clear();
        claim.pending_input = Some(WorkflowTaskInput {
            history_sequence: 2,
            turn_sequence: 2,
        });
        let mut pending = Replay::from_claim(&claim, &declared, true).unwrap();
        assert_eq!(pending.patch_decision("pricing-v2"), (-1, false));
        pending.consume_signal(Some(2)).unwrap();
        assert_eq!(pending.patch_decision("pricing-v2"), (1, true));
        pending.verify_completion().unwrap();
    }
}
