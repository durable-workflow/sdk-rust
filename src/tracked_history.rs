//! A protocol 1.24 claim's pinned events, logical turns, and input applications.

use crate::{path_segment, Client, Error, HistoryEvent, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

pub(super) const WORKER_PROTOCOL: &str = "1.24";
const MAX_HISTORY_PAGES: usize = 128;

/// A logical turn, bounded by run history sequences.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(from = "WireTurn")]
pub struct WorkflowTaskTurn {
    pub turn_sequence: u64,
    pub history_start_sequence: u64,
    pub history_end_sequence: Option<u64>,
}

#[derive(Deserialize)]
struct WireTurn {
    turn_sequence: u64,
    history_start_sequence: u64,
    history_end_sequence: TurnEnd,
}

// The wire contract distinguishes a present null from a missing boundary.
#[derive(Deserialize)]
#[serde(untagged)]
enum TurnEnd {
    Closed(u64),
    Open(()),
}

impl From<WireTurn> for WorkflowTaskTurn {
    fn from(turn: WireTurn) -> Self {
        Self {
            turn_sequence: turn.turn_sequence,
            history_start_sequence: turn.history_start_sequence,
            history_end_sequence: match turn.history_end_sequence {
                TurnEnd::Closed(sequence) => Some(sequence),
                TurnEnd::Open(()) => None,
            },
        }
    }
}

/// A durable or pending input's association with a logical turn.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
pub struct WorkflowTaskInput {
    pub history_sequence: u64,
    pub turn_sequence: u64,
}

/// The producer's frozen readiness for a patch in this claim.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum StagedPatchReadiness {
    Unready,
    Inactive,
    Active,
}

/// The staged decisions offered to this open turn, retained across refreshes.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct StagedWorkflowPatchState {
    pub turn_sequence: u64,
    pub states: BTreeMap<String, StagedPatchReadiness>,
}

/// The complete history streams for one leased workflow task snapshot.
#[non_exhaustive]
#[derive(Clone, Debug)]
pub struct TrackedWorkflowTaskHistory {
    pub task_id: String,
    pub workflow_task_attempt: u64,
    pub last_history_sequence: u64,
    pub current_turn: WorkflowTaskTurn,
    pub events: Vec<HistoryEvent>,
    pub turns: Vec<WorkflowTaskTurn>,
    pub applications: Vec<WorkflowTaskInput>,
    pub pending_input: Option<WorkflowTaskInput>,
    pub pending_group_inputs: Vec<WorkflowTaskInput>,
    pub staged_patch_state: Option<StagedWorkflowPatchState>,
    /// The SDK behavior flags effective at the open turn's original start,
    /// as the claim states them. Empty when the claim names none.
    pub effective_sdk_behavior_flags: Vec<String>,
}

/// The part of the original claim that a retained refresh must preserve.
#[derive(Clone, Debug, Deserialize)]
pub(super) struct ClaimSnapshot {
    task_id: String,
    workflow_task_attempt: u64,
    last_history_sequence: u64,
    lease_owner: String,
    workflow_task_turn: WorkflowTaskTurn,
    #[serde(default)]
    workflow_task_pending_input: Option<WorkflowTaskInput>,
    #[serde(default)]
    workflow_task_pending_group_inputs: Vec<WorkflowTaskInput>,
    #[serde(default)]
    staged_workflow_patch_state: Option<StagedWorkflowPatchState>,
    #[serde(default)]
    effective_sdk_behavior_flags: Option<Vec<String>>,
    #[serde(default)]
    history_after_sequence: u64,
}

impl ClaimSnapshot {
    pub(super) fn read(wire: &Value) -> Result<Self> {
        let claim = Self::deserialize(wire)
            .map_err(|_| invalid("invalid initial workflow turn projection"))?;
        let turn = claim.workflow_task_turn;
        let head = claim.last_history_sequence;
        if claim.task_id.is_empty()
            || claim.lease_owner.is_empty()
            || claim.workflow_task_attempt == 0
            || turn.turn_sequence == 0
            || turn.history_end_sequence.is_some()
            || turn.history_start_sequence > head
            || claim.workflow_task_pending_input.is_some_and(|input| {
                input.history_sequence == 0
                    || input.history_sequence > head
                    || input.turn_sequence != turn.turn_sequence
            })
        {
            return Err(invalid("invalid claim identity or open turn"));
        }
        if claim
            .staged_workflow_patch_state
            .as_ref()
            .is_some_and(|patches| {
                patches.turn_sequence != turn.turn_sequence
                    || patches.states.keys().any(|id| !valid_change_id(id))
            })
        {
            return Err(invalid(
                "staged patch state does not belong to the open turn",
            ));
        }
        let mut pending_positions = BTreeSet::new();
        if let Some(input) = claim.workflow_task_pending_input {
            pending_positions.insert(input.history_sequence);
        }
        for input in &claim.workflow_task_pending_group_inputs {
            if input.turn_sequence != turn.turn_sequence
                || input.history_sequence == 0
                || input.history_sequence > turn.history_start_sequence
                || !pending_positions.insert(input.history_sequence)
            {
                return Err(invalid("invalid pending group application"));
            }
        }
        Ok(claim)
    }
}

#[derive(Deserialize)]
struct Page {
    task_id: String,
    workflow_task_attempt: u64,
    last_history_sequence: u64,
    history_events: Vec<HistoryEvent>,
    workflow_task_turns: Vec<WorkflowTaskTurn>,
    workflow_task_turn_inputs: Vec<WorkflowTaskInput>,
    next_history_page_token: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct Observation {
    pub(super) last_history_sequence: u64,
    #[serde(rename = "workflow_task_turns")]
    pub(super) turns: Vec<WorkflowTaskTurn>,
    #[serde(rename = "workflow_task_turn_inputs")]
    pub(super) applications: Vec<WorkflowTaskInput>,
}

impl Observation {
    pub(super) fn read(wire: &Value, events: &[HistoryEvent]) -> Result<Option<Self>> {
        if wire.get("workflow_task_turns").is_none()
            && wire.get("workflow_task_turn_inputs").is_none()
        {
            return Ok(None);
        }
        if wire
            .get("workflow_task_pending_input")
            .is_some_and(|pending| !pending.is_null())
            || wire
                .get("workflow_task_pending_group_inputs")
                .is_some_and(|pending| !pending.as_array().is_some_and(Vec::is_empty))
        {
            return Err(invalid(
                "a read-only observation cannot carry a pending input",
            ));
        }
        let observation =
            Self::deserialize(wire).map_err(|_| invalid("invalid workflow turn observation"))?;
        validate_projection(
            events,
            &observation.turns,
            &observation.applications,
            observation.last_history_sequence,
        )?;
        Ok(Some(observation))
    }
}

impl Client {
    /// Read all streams for a claim obtained by an already negotiated 1.24 worker.
    ///
    /// For a sticky suffix, provide this run's cached prefix through the claim's
    /// `history_after_sequence`. For a retained checkpoint, provide its refresh
    /// token and an empty prefix. A refresh pins a new cut of the same open turn.
    pub async fn tracked_workflow_task_history(
        &self,
        claim: &Value,
        cached_prefix: &[HistoryEvent],
        refresh_page_token: Option<&str>,
    ) -> Result<TrackedWorkflowTaskHistory> {
        let snapshot = ClaimSnapshot::read(claim)?;
        let page = Page::deserialize(claim)
            .map_err(|_| invalid("invalid initial workflow turn projection"))?;
        self.read_tracked_workflow_task_history(
            &snapshot,
            Some(page),
            cached_prefix,
            refresh_page_token,
        )
        .await
    }

    pub(super) async fn refresh_tracked_workflow_task_history(
        &self,
        claim: &ClaimSnapshot,
        token: &str,
    ) -> Result<TrackedWorkflowTaskHistory> {
        self.read_tracked_workflow_task_history(claim, None, &[], Some(token))
            .await
    }

    async fn read_tracked_workflow_task_history(
        &self,
        claim: &ClaimSnapshot,
        initial_page: Option<Page>,
        cached_prefix: &[HistoryEvent],
        refresh_page_token: Option<&str>,
    ) -> Result<TrackedWorkflowTaskHistory> {
        let attempt = claim.workflow_task_attempt;
        let head = claim.last_history_sequence;

        let path = format!(
            "/worker/workflow-tasks/{}/history",
            path_segment("task_id", &claim.task_id)?
        );
        let refreshed = refresh_page_token.is_some();
        let mut history = TrackedWorkflowTaskHistory {
            task_id: claim.task_id.clone(),
            workflow_task_attempt: attempt,
            last_history_sequence: head,
            current_turn: claim.workflow_task_turn,
            events: Vec::new(),
            turns: Vec::new(),
            applications: Vec::new(),
            pending_input: claim.workflow_task_pending_input,
            pending_group_inputs: claim.workflow_task_pending_group_inputs.clone(),
            staged_patch_state: claim.staged_workflow_patch_state.clone(),
            effective_sdk_behavior_flags: claim
                .effective_sdk_behavior_flags
                .clone()
                .unwrap_or_default(),
        };
        let mut token = if let Some(token) = refresh_page_token {
            if token.is_empty() || !cached_prefix.is_empty() {
                return Err(invalid(
                    "refresh expects an opaque token and no cached prefix",
                ));
            }
            Some(token.to_owned())
        } else {
            if cached_prefix.len() as u64 != claim.history_after_sequence
                || claim.history_after_sequence > head
            {
                return Err(invalid("the claim requires its full sticky event prefix"));
            }
            history.events.extend_from_slice(cached_prefix);
            history.append(
                initial_page.ok_or_else(|| invalid("missing initial claim history page"))?,
            )?
        };

        let mut requested = BTreeSet::new();
        while let Some(cursor) = token {
            let first_refresh = refreshed && requested.is_empty();
            if cursor.is_empty()
                || requested.len() == MAX_HISTORY_PAGES
                || !requested.insert(cursor.clone())
            {
                return Err(invalid("pagination exceeded its bound or repeated a token"));
            }
            let body = json!({
                "lease_owner": claim.lease_owner,
                "workflow_task_attempt": attempt,
                "next_history_page_token": cursor,
            });
            let response: Value = self
                .workflow_task_or_direct_post(&path, WORKER_PROTOCOL, &body, false)
                .await?;
            let page = Page::deserialize(&response)
                .map_err(|_| invalid("invalid workflow turn continuation projection"))?;
            if first_refresh {
                if page.last_history_sequence < head {
                    return Err(invalid("refresh moved the history cut backwards"));
                }
                history.last_history_sequence = page.last_history_sequence;
            }
            token = history.append(page)?;
        }
        history.validate(refreshed)?;
        Ok(history)
    }
}

impl TrackedWorkflowTaskHistory {
    fn append(&mut self, page: Page) -> Result<Option<String>> {
        if page.task_id != self.task_id
            || page.workflow_task_attempt != self.workflow_task_attempt
            || page.last_history_sequence != self.last_history_sequence
        {
            return Err(invalid("a page changed the claim snapshot"));
        }
        if page.next_history_page_token.is_some()
            && page.history_events.is_empty()
            && page.workflow_task_turns.is_empty()
            && page.workflow_task_turn_inputs.is_empty()
        {
            return Err(invalid("a continuation page did not advance any stream"));
        }
        self.events.extend(page.history_events);
        self.turns.extend(page.workflow_task_turns);
        self.applications.extend(page.workflow_task_turn_inputs);
        if self.events.len() as u64 > self.last_history_sequence
            || self.turns.len() as u64 > self.current_turn.turn_sequence
            || self.applications.len() as u64 > self.last_history_sequence
        {
            return Err(invalid("a page exceeded the claim snapshot bounds"));
        }
        Ok(page.next_history_page_token)
    }

    fn validate(&mut self, refreshed: bool) -> Result<()> {
        if self.turns.last() != Some(&self.current_turn) {
            return Err(invalid("history does not end at the original open turn"));
        }
        validate_projection(
            &self.events,
            &self.turns,
            &self.applications,
            self.last_history_sequence,
        )?;
        if let Some(pending) = self.pending_input {
            let event = &self.events[(pending.history_sequence - 1) as usize];
            let last_turn = self.turns.len().saturating_sub(1);
            let signal = match event.event_type.as_str() {
                "SignalReceived" => {
                    Some(signal_id(event).ok_or_else(|| {
                        invalid("a pending signal must name its original receipt")
                    })?)
                }
                "TimerFired" | "ActivityCompleted" | "ActivityFailed" | "ActivityTimedOut" => None,
                _ if accepts_command_outcome_input(
                    event,
                    pending.history_sequence,
                    &self.turns,
                    last_turn,
                ) =>
                {
                    None
                }
                _ => {
                    return Err(invalid(
                        "a pending input must name a resume outcome or receipt",
                    ))
                }
            };
            let mut matches = self.applications.iter().filter(|input| {
                input.history_sequence == pending.history_sequence
                    || signal.is_some_and(|id| {
                        signal_id(&self.events[(input.history_sequence - 1) as usize]) == Some(id)
                    })
            });
            if let Some(input) = matches.next() {
                if refreshed
                    && input.turn_sequence == self.current_turn.turn_sequence
                    && matches.next().is_none()
                {
                    self.pending_input = None;
                } else {
                    return Err(invalid(
                        "pending input conflicts with a recorded application",
                    ));
                }
            }
        }
        let mut pending_groups = BTreeSet::new();
        let mut retained = Vec::new();
        for &pending in &self.pending_group_inputs {
            let event = &self.events[(pending.history_sequence - 1) as usize];
            let group = wake_group(event).ok_or_else(|| {
                invalid("a pending group application must name a supported terminal outcome")
            })?;
            if !pending_groups.insert(group) {
                return Err(invalid("a group has more than one pending application"));
            }
            let applied = self
                .applications
                .binary_search_by_key(&pending.history_sequence, |input| input.history_sequence)
                .ok();
            match applied {
                Some(index) if refreshed && self.applications[index] == pending => {}
                Some(_) => {
                    return Err(invalid(
                        "pending group input conflicts with a recorded application",
                    ))
                }
                None => retained.push(pending),
            }
        }
        self.pending_group_inputs = retained;
        Ok(())
    }
}

fn wake_group(event: &HistoryEvent) -> Option<&str> {
    let (kind, failed) = match event.event_type.as_str() {
        "ActivityCompleted" => ("activity", false),
        "ActivityFailed" | "ActivityTimedOut" => ("activity", true),
        "ChildRunCancelled" => ("child", true),
        _ => return None,
    };
    let groups = event.payload["parallel_group_path"].as_array()?;
    let outer = groups.first()?;
    if !groups.iter().all(|group| {
        group["parallel_group_kind"] == kind
            && group["parallel_group_mode"] != "select"
            && (!failed || group[crate::parallel_policy::FIELD] != "settle")
    }) {
        return None;
    }
    outer["parallel_group_id"]
        .as_str()
        .filter(|id| !id.is_empty())
}

fn validate_projection(
    events: &[HistoryEvent],
    turns: &[WorkflowTaskTurn],
    applications: &[WorkflowTaskInput],
    head: u64,
) -> Result<()> {
    if turns.is_empty() {
        return Err(invalid("the projection has no logical workflow turns"));
    }
    if events.len() as u64 != head
        || events.iter().enumerate().any(|(index, event)| {
            event.event_type.is_empty()
                || event.raw.get("sequence").and_then(Value::as_u64) != Some(index as u64 + 1)
        })
    {
        return Err(invalid("history is not complete through the pinned cut"));
    }
    let mut previous_end = 0;
    for (index, turn) in turns.iter().enumerate() {
        let end = turn.history_end_sequence.unwrap_or(head);
        if turn.turn_sequence != index as u64 + 1
            || turn.history_start_sequence < previous_end
            || turn.history_start_sequence > end
            || end > head
            || (turn.history_end_sequence.is_none() && index + 1 != turns.len())
        {
            return Err(invalid(
                "history contains inconsistent logical turn boundaries",
            ));
        }
        previous_end = end;
    }
    let mut previous_application = 0;
    for input in applications {
        let turn_index = input
            .turn_sequence
            .checked_sub(1)
            .and_then(|index| usize::try_from(index).ok())
            .ok_or_else(|| invalid("an input names an absent turn"))?;
        let turn = turns
            .get(turn_index)
            .ok_or_else(|| invalid("an input names an absent turn"))?;
        if input.history_sequence <= previous_application
            || input.history_sequence > turn.history_end_sequence.unwrap_or(head)
        {
            return Err(invalid(
                "an input is out of order or beyond its applying turn",
            ));
        }
        let event = &events[(input.history_sequence - 1) as usize];
        if !is_application_event(event)
            && !accepts_command_outcome_input(event, input.history_sequence, turns, turn_index)
        {
            return Err(invalid(
                "an applied input references a non-application event",
            ));
        }
        previous_application = input.history_sequence;
    }
    Ok(())
}

pub(super) fn is_application_event(event: &HistoryEvent) -> bool {
    matches!(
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
    ) || (event.event_type == "ChildRunCancelled" && wake_group(event).is_some())
}

pub(super) fn is_command_outcome_event(event: &HistoryEvent) -> bool {
    matches!(
        event.event_type.as_str(),
        "ServiceCallStarted"
            | "ServiceCallCompleted"
            | "ServiceCallFailed"
            | "ServiceCallCancelled"
            | "ExternalSignalDelivered"
            | "ExternalSignalFailed"
    )
}

fn resolves_command_outcome(event: &HistoryEvent) -> bool {
    if event.event_type == "ServiceCallStarted" {
        let mode = event
            .payload
            .get("operation_mode")
            .or_else(|| event.payload["service_call"].get("operation_mode"))
            .and_then(Value::as_str)
            .unwrap_or("sync");
        let wait_for = event
            .payload
            .get("wait_for")
            .or_else(|| event.payload["service_call"].get("wait_for"))
            .and_then(Value::as_str)
            .unwrap_or("completed");
        return !(mode == "sync" && wait_for == "completed");
    }
    is_command_outcome_event(event)
}

/// Native 3.65.0+ (server#1906/#1907) records a service call's or external
/// signal's outcome as the input of the turn it resumes only when the outcome
/// lies after the previous turn's start and no later than the applying turn's
/// start. That is the first turn starting at or after the outcome, matching
/// turn inference when the input is absent.
pub(super) fn accepts_command_outcome_input(
    event: &HistoryEvent,
    history_sequence: u64,
    turns: &[WorkflowTaskTurn],
    turn_index: usize,
) -> bool {
    resolves_command_outcome(event)
        && turn_index >= 1
        && turn_index < turns.len()
        && history_sequence > turns[turn_index - 1].history_start_sequence
        && history_sequence <= turns[turn_index].history_start_sequence
        && crate::durable_event_sequence(event).is_some_and(|sequence| sequence >= 1)
}

pub(super) fn signal_id(event: &HistoryEvent) -> Option<&str> {
    let field = match event.event_type.as_str() {
        "SignalReceived" | "SignalApplied" => "signal_id",
        "ConditionWaitSatisfied" => "workflow_signal_id",
        _ => return None,
    };
    event
        .payload
        .get(field)?
        .as_str()
        .filter(|id| !id.is_empty())
}

pub(super) fn valid_change_id(id: &str) -> bool {
    !id.is_empty() && id.trim_matches([' ', '\t', '\n', '\r', '\u{b}', '\0']) == id
}

fn invalid(reason: &str) -> Error {
    Error::Codec(format!("tracked workflow history: {reason}"))
}
