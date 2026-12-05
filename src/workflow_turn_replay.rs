//! Track the logical turn reached by consumption of durable inputs.

use crate::tracked_history::{
    signal_id, valid_change_id, Observation, StagedPatchReadiness, StagedWorkflowPatchState,
    TrackedWorkflowTaskHistory, WorkflowTaskInput, WorkflowTaskTurn,
};
use crate::{
    durable_event_sequence, is_internal_timer_event, Error, HistoryEvent, ReplayFailure, Result,
    Value,
};
use std::collections::{BTreeMap, BTreeSet};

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
    signal_receipts: BTreeMap<u64, u64>,
    condition_applications: BTreeMap<u64, u64>,
    markers: BTreeMap<u64, u64>,
    patches: BTreeMap<String, StagedPatchReadiness>,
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
        let state = history
            .staged_patch_state
            .as_ref()
            .ok_or_else(|| fault(None, "tracked claim is missing its frozen patch state"))?;
        if state.turn_sequence != history.current_turn.turn_sequence {
            return Err(fault(None, "the frozen patch state names another turn"));
        }
        Self::new(
            &history.events,
            &history.turns,
            &history.applications,
            history.pending_input,
            Some(state),
            declared,
        )
    }

    pub(super) fn from_observation(
        events: &[HistoryEvent],
        observation: &Observation,
        declared: &BTreeSet<String>,
    ) -> Result<Self> {
        Self::new(
            events,
            &observation.turns,
            &observation.applications,
            None,
            None,
            declared,
        )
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
        pending: Option<WorkflowTaskInput>,
        frozen: Option<&StagedWorkflowPatchState>,
        declared: &BTreeSet<String>,
    ) -> Result<Self> {
        let mut input_turns = BTreeMap::new();
        let mut signal_applications = BTreeMap::new();
        for input in applications {
            let event = input
                .history_sequence
                .checked_sub(1)
                .and_then(|index| usize::try_from(index).ok())
                .and_then(|index| events.get(index))
                .ok_or_else(|| fault(Some(input.history_sequence), "applied input has no event"))?;
            if !matches!(
                event.event_type.as_str(),
                "TimerFired"
                    | "ActivityCompleted"
                    | "ActivityFailed"
                    | "ActivityTimedOut"
                    | "SignalApplied"
                    | "ConditionWaitSatisfied"
                    | "ConditionWaitTimedOut"
                    | "UpdateApplied"
                    | "UpdateCompleted"
            ) {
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
            input_turns.insert(input.history_sequence, (input.turn_sequence - 1) as usize);
        }
        if let Some(input) = pending {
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
        let mut markers = BTreeMap::new();
        let mut signal_receipts = BTreeMap::new();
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
                "ConditionWaitSatisfied" | "ConditionWaitTimedOut" => {
                    let application = if input_turns.contains_key(&history_sequence) {
                        Some(history_sequence)
                    } else {
                        signal_id(event).and_then(|id| signal_applications.get(id).copied())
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
            signal_receipts,
            condition_applications,
            markers,
            patches,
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
            staged_patch_state: Some(StagedWorkflowPatchState {
                turn_sequence: 2,
                states: BTreeMap::new(),
            }),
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
        let mut replay = Replay::from_claim(&claim, &declared).unwrap();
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
        let mut pending = Replay::from_claim(&claim, &declared).unwrap();
        assert_eq!(pending.patch_decision("pricing-v2"), (-1, false));
        pending.consume_signal(Some(2)).unwrap();
        assert_eq!(pending.patch_decision("pricing-v2"), (1, true));
        pending.verify_completion().unwrap();
    }
}
