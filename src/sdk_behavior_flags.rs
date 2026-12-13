//! Read SDK behavior flags recorded in workflow history (sdk-rust#520).
//!
//! A flag names an SDK behavior in an SDK-owned namespace. Another SDK
//! proposes it in the completion that closes a logical turn. The Server
//! records a `SdkBehaviorFlagsActivated` event inside that emitting turn, and
//! the flag applies to every later turn of the run. The emitting turn keeps
//! the set it inherited.
//!
//! This reader binds each activation to its emitting turn and checks a live
//! claim's `effective_sdk_behavior_flags` against the recorded history. If a
//! flag that this SDK does not know is effective, the claim is released, or
//! offline replay, query or validation is refused, before any workflow code
//! runs.

use crate::tracked_history::{valid_change_id, WorkflowTaskTurn, WORKER_PROTOCOL};
use crate::{Error, HistoryEvent, ReplayFailure, Result, Value};
use std::collections::BTreeSet;

/// The registration capability and the Server's acknowledgement.
pub(super) const CAPABILITY: &str = "sdk_behavior_flags_reader";
/// The history event that activates flags for later turns.
pub(super) const ACTIVATED: &str = "SdkBehaviorFlagsActivated";
/// The release receipt's and refusal's reason.
pub(super) const UNSUPPORTED_REASON: &str = "unsupported_sdk_behavior_flag";
/// Registration fails with this reason when an offer is not acknowledged.
pub(super) const REGISTRATION_MISMATCH: &str = "sdk_behavior_flags_reader_registration_mismatch";

/// The flags this SDK implements. Production has none yet. The `rust.*`
/// namespace is reserved for future Rust flags; `php.*` and `python.*` belong
/// to those SDKs.
const KNOWN: &[&str] = &[];

#[cfg(test)]
thread_local! {
    static TEST_KNOWN: std::cell::RefCell<BTreeSet<String>> =
        const { std::cell::RefCell::new(BTreeSet::new()) };
}

/// Test only: treat `id` as a known flag on this thread until the guard drops.
#[cfg(test)]
pub(crate) fn register_known_for_test(id: &str) -> KnownFlagGuard {
    TEST_KNOWN.with(|known| known.borrow_mut().insert(id.to_owned()));
    KnownFlagGuard(id.to_owned())
}

#[cfg(test)]
pub(crate) struct KnownFlagGuard(String);

#[cfg(test)]
impl Drop for KnownFlagGuard {
    fn drop(&mut self) {
        TEST_KNOWN.with(|known| known.borrow_mut().remove(&self.0));
    }
}

/// Whether this SDK implements the behavior a flag names.
pub(super) fn is_known(id: &str) -> bool {
    #[cfg(test)]
    if TEST_KNOWN.with(|known| known.borrow().contains(id)) {
        return true;
    }
    KNOWN.contains(&id)
}

/// The descriptor offered in a registration `capability_manifest` and
/// expected in discovery and in the registration acknowledgement.
pub(super) fn descriptor() -> Value {
    serde_json::json!({"supported": true, "minimum_protocol_version": WORKER_PROTOCOL})
}

/// Whether `capabilities` (discovery or acknowledgement) holds the reader.
pub(super) fn advertised(capabilities: &Value) -> bool {
    capabilities[CAPABILITY]["supported"] == true
        && capabilities[CAPABILITY]["minimum_protocol_version"] == WORKER_PROTOCOL
}

/// One flag activated by a recorded event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Activation {
    pub(super) id: String,
    /// The logical turn whose completion recorded the activation.
    pub(super) emitting_turn: u64,
    /// The activation event's own history sequence.
    pub(super) effective_history_sequence: u64,
}

impl Activation {
    /// A turn after the emitting turn, whose start includes the activation.
    pub(super) fn effective_for(&self, turn: &WorkflowTaskTurn) -> bool {
        turn.turn_sequence > self.emitting_turn
            && turn.history_start_sequence >= self.effective_history_sequence
    }
}

pub(super) fn is_activation(event: &HistoryEvent) -> bool {
    event.event_type == ACTIVATED
}

pub(super) fn contains_activation(events: &[HistoryEvent]) -> bool {
    events.iter().any(is_activation)
}

/// Whether a raw history value (an array, or an export with `events` or
/// `history_events`) records an activation.
pub(super) fn raw_contains_activation(history: &Value) -> bool {
    let events = history
        .as_array()
        .or_else(|| history.get("history_events").and_then(Value::as_array))
        .or_else(|| history.get("events").and_then(Value::as_array));
    events.is_some_and(|events| {
        events
            .iter()
            .any(|event| event["event_type"] == ACTIVATED || event["type"] == ACTIVATED)
    })
}

/// Parse and validate every activation against the recorded logical turns.
///
/// Each activation must lie inside its closed emitting turn
/// (`history_start_sequence < cut <= history_end_sequence`), name its own
/// history position, and activate IDs that no earlier activation named. For
/// every recorded turn, "after the emitting turn" and "starts at or after the
/// activation" must agree. Any other shape is a history-validity fault.
pub(super) fn activations(
    events: &[HistoryEvent],
    turns: &[WorkflowTaskTurn],
) -> Result<Vec<Activation>> {
    let mut parsed = Vec::new();
    let mut seen = BTreeSet::new();
    for event in events.iter().filter(|event| is_activation(event)) {
        let position = event.raw.get("sequence").and_then(Value::as_u64);
        let invalid = |message: &str| fault(position, message);
        if turns.is_empty() {
            return Err(invalid(
                "SDK behavior flag history requires recorded workflow turns",
            ));
        }
        let payload = &event.payload;
        let added = payload["added_sdk_behavior_flags"]
            .as_array()
            .filter(|added| !added.is_empty());
        let (Some(position), Some(turn), Some(cut), Some(added)) = (
            position,
            payload["turn_sequence"].as_u64(),
            payload["effective_history_sequence"].as_u64(),
            added,
        ) else {
            return Err(invalid("invalid SDK behavior flag activation record"));
        };
        if payload["schema_version"].as_u64() != Some(1) || turn == 0 || cut != position {
            return Err(invalid("invalid SDK behavior flag activation record"));
        }
        let emitter = usize::try_from(turn - 1)
            .ok()
            .and_then(|index| turns.get(index))
            .filter(|emitter| emitter.turn_sequence == turn)
            .ok_or_else(|| invalid("SDK behavior flag activation names an unrecorded turn"))?;
        if !emitter
            .history_end_sequence
            .is_some_and(|end| emitter.history_start_sequence < cut && cut <= end)
        {
            return Err(invalid(
                "SDK behavior flag activation is outside its emitting turn",
            ));
        }
        for id in added {
            let id = id
                .as_str()
                .filter(|id| valid_change_id(id) && id.trim() == *id)
                .ok_or_else(|| invalid("invalid SDK behavior flag ID"))?;
            if !seen.insert(id.to_owned()) {
                return Err(invalid("SDK behavior flag activated twice in one run"));
            }
            parsed.push(Activation {
                id: id.to_owned(),
                emitting_turn: turn,
                effective_history_sequence: cut,
            });
        }
    }
    for activation in &parsed {
        for turn in turns {
            let successor = turn.turn_sequence > activation.emitting_turn;
            let started_after =
                turn.history_start_sequence >= activation.effective_history_sequence;
            if successor != started_after {
                return Err(fault(
                    Some(activation.effective_history_sequence),
                    "SDK behavior flag history has an inconsistent activation boundary",
                ));
            }
        }
    }
    Ok(parsed)
}

/// The flags effective for `turn`.
pub(super) fn effective_at(
    activations: &[Activation],
    turn: &WorkflowTaskTurn,
) -> BTreeSet<String> {
    activations
        .iter()
        .filter(|activation| activation.effective_for(turn))
        .map(|activation| activation.id.clone())
        .collect()
}

/// The first effective flag, in history order, that this SDK does not know.
pub(super) fn first_unknown<'a>(
    activations: &'a [Activation],
    turn: &WorkflowTaskTurn,
) -> Option<&'a Activation> {
    activations
        .iter()
        .find(|activation| activation.effective_for(turn) && !is_known(&activation.id))
}

/// Check a live claim before any workflow code runs.
///
/// `reader` is whether this registration acknowledged the reader. A
/// non-reader never receives an activation; if it does, the history is
/// invalid. The effective set recomputed from history for the claim's turn
/// must equal the claim's `effective_sdk_behavior_flags`. An unknown
/// effective flag returns [`Error::UnsupportedSdkBehaviorFlag`] for the
/// claim's turn, which the worker reports to release the claim.
pub(super) fn check_claim(
    events: &[HistoryEvent],
    turns: &[WorkflowTaskTurn],
    current: &WorkflowTaskTurn,
    claimed: &[String],
    reader: bool,
) -> Result<Vec<Activation>> {
    if !reader {
        if contains_activation(events) || !claimed.is_empty() {
            return Err(fault(
                None,
                "SDK behavior flag history reached a worker that did not negotiate the reader",
            ));
        }
        return Ok(Vec::new());
    }
    let parsed = activations(events, turns)?;
    let claimed_set: BTreeSet<String> = claimed.iter().cloned().collect();
    if claimed_set.len() != claimed.len() || effective_at(&parsed, current) != claimed_set {
        return Err(fault(
            None,
            "effective SDK behavior flags do not match the live workflow turn",
        ));
    }
    if let Some(unknown) = first_unknown(&parsed, current) {
        return Err(Error::UnsupportedSdkBehaviorFlag {
            flag_id: unknown.id.clone(),
            turn_sequence: current.turn_sequence,
        });
    }
    Ok(parsed)
}

/// Check a recorded snapshot (offline replay, a query or an update
/// validation) before any workflow code runs. The snapshot's last turn is the
/// furthest turn it can replay. An unknown flag effective there is reported
/// with the first turn it affects: its emitting turn plus one.
pub(super) fn check_snapshot(
    events: &[HistoryEvent],
    turns: &[WorkflowTaskTurn],
    reader: bool,
) -> Result<Vec<Activation>> {
    if !contains_activation(events) {
        return Ok(Vec::new());
    }
    if !reader {
        return Err(fault(
            None,
            "SDK behavior flag history reached a worker that did not negotiate the reader",
        ));
    }
    let parsed = activations(events, turns)?;
    if let Some(unknown) = turns.last().and_then(|last| first_unknown(&parsed, last)) {
        return Err(Error::UnsupportedSdkBehaviorFlag {
            flag_id: unknown.id.clone(),
            turn_sequence: unknown.emitting_turn + 1,
        });
    }
    Ok(parsed)
}

/// An activation that no recorded turn accounts for is a history-validity
/// fault: untracked history cannot carry flags.
pub(super) fn require_tracked(events: &[HistoryEvent], tracked: bool) -> Result<()> {
    if !tracked && contains_activation(events) {
        let position = events
            .iter()
            .find(|event| is_activation(event))
            .and_then(|event| event.raw.get("sequence").and_then(Value::as_u64));
        return Err(fault(
            position,
            "SDK behavior flag history requires recorded workflow turns",
        ));
    }
    Ok(())
}

fn fault(sequence: Option<u64>, message: &str) -> Error {
    Error::NonDeterministicReplay(ReplayFailure::new(
        "invalid_sdk_behavior_flag_history",
        sequence,
        Some("recorded SDK behavior flag boundary".into()),
        None,
        message,
    ))
}
