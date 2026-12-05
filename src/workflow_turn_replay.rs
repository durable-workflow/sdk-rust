//! Track the logical turn reached by consumption of durable inputs.

use crate::tracked_history::{StagedPatchReadiness, TrackedWorkflowTaskHistory, WorkflowTaskTurn};
use crate::{durable_event_sequence, is_internal_timer_event, Error, ReplayFailure, Result, Value};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug)]
pub(super) struct Replay {
    turns: Vec<WorkflowTaskTurn>,
    current: usize,
    inputs: BTreeMap<u64, usize>,
    consumed: BTreeSet<u64>,
    timers: BTreeMap<u64, u64>,
    activities: BTreeMap<u64, u64>,
    markers: BTreeMap<u64, u64>,
    patches: BTreeMap<String, StagedPatchReadiness>,
}

impl Replay {
    pub(super) fn from_claim(
        history: &TrackedWorkflowTaskHistory,
        declared: &BTreeSet<String>,
    ) -> Result<Self> {
        let input_turns = history
            .applications
            .iter()
            .chain(history.pending_input.iter())
            .map(|input| (input.history_sequence, (input.turn_sequence - 1) as usize))
            .collect();
        let mut patches: BTreeMap<_, _> = declared
            .iter()
            .map(|id| (id.clone(), StagedPatchReadiness::Unready))
            .collect();
        if let Some(state) = history.staged_patch_state.as_ref() {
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
        for event in &history.events {
            let index = match event.event_type.as_str() {
                "VersionMarkerRecorded" => &mut markers,
                "TimerFired" if !is_internal_timer_event(event) => &mut timers,
                "ActivityCompleted" | "ActivityFailed" | "ActivityTimedOut" => &mut activities,
                _ => continue,
            };
            let Some(sequence) = durable_event_sequence(event) else {
                continue;
            };
            let Some(history_sequence) = event.raw.get("sequence").and_then(Value::as_u64) else {
                return Err(fault(None, "recorded decision has no history position"));
            };
            if index.insert(sequence, history_sequence).is_some() {
                return Err(fault(
                    Some(history_sequence),
                    "recorded decision repeats a command position",
                ));
            }
        }
        Ok(Self {
            turns: history.turns.clone(),
            current: 0,
            inputs: input_turns,
            consumed: BTreeSet::new(),
            timers,
            activities,
            markers,
            patches,
        })
    }

    pub(super) fn consume_timer(&mut self, sequence: u64) -> Result<()> {
        let history_sequence = self
            .timers
            .get(&sequence)
            .copied()
            .ok_or_else(|| fault(None, "a completed timer has no recorded history position"))?;
        self.consume_input(history_sequence)
    }

    pub(super) fn consume_activity(&mut self, sequence: u64) -> Result<()> {
        let history_sequence =
            self.activities.get(&sequence).copied().ok_or_else(|| {
                fault(None, "a settled activity has no recorded history position")
            })?;
        self.consume_input(history_sequence)
    }

    fn consume_input(&mut self, sequence: u64) -> Result<()> {
        let turn = self
            .inputs
            .get(&sequence)
            .copied()
            .ok_or_else(|| fault(Some(sequence), "a consumed input has no applying turn"))?;
        if self.consumed.contains(&sequence) {
            return Ok(());
        }
        if turn < self.current {
            return Err(fault(
                Some(sequence),
                "an input was consumed after its applying turn",
            ));
        }
        self.consumed.insert(sequence);
        self.current = turn;
        Ok(())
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
        if self.turns[self.current].history_end_sequence.is_some() {
            return (-1, false);
        }
        match self.patches.get(change_id) {
            Some(StagedPatchReadiness::Active) => (1, true),
            Some(StagedPatchReadiness::Inactive) => (-1, true),
            _ => (-1, false),
        }
    }
}

fn fault(sequence: Option<u64>, message: &str) -> Error {
    Error::NonDeterministicReplay(ReplayFailure::new(
        "workflow_turn_mismatch",
        sequence,
        Some("original logical workflow turn".into()),
        None,
        message,
    ))
}
