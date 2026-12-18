//! The late `workflow_sequence` on a cached `SignalReceived` (sdk-rust#589).
//!
//! Server #1878 (`docs/contracts/signal-received-late-sequence.md`): the
//! history a worker reads adds `workflow_sequence` to a `SignalReceived` once
//! the view holds the signal's application. A sticky history suffix, and the
//! tracked pages after a cached prefix, start after the events the worker
//! already holds and never resend the receipt. Each cached receipt the new
//! events apply is filled in here, as a full read of the same history shows
//! it. A present `workflow_sequence` never changes, and nothing else in a
//! cached event does.

use crate::HistoryEvent;
use serde_json::{json, Value};
use std::collections::HashMap;

/// A history event as the cache holds it (wire JSON) or as replay reads it.
pub(crate) trait SignalEvent {
    fn kind(&self) -> Option<&str>;
    fn payload(&self) -> Option<&Value>;
    fn payload_mut(&mut self) -> Option<&mut Value>;
    fn outer_command_id(&self) -> Option<&Value>;
}

impl SignalEvent for Value {
    fn kind(&self) -> Option<&str> {
        self.get("event_type")
            .or_else(|| self.get("type"))
            .and_then(Value::as_str)
    }
    fn payload(&self) -> Option<&Value> {
        self.get("payload").filter(|payload| payload.is_object())
    }
    fn payload_mut(&mut self) -> Option<&mut Value> {
        self.get_mut("payload")
            .filter(|payload| payload.is_object())
    }
    fn outer_command_id(&self) -> Option<&Value> {
        self.get("workflow_command_id")
    }
}

impl SignalEvent for HistoryEvent {
    fn kind(&self) -> Option<&str> {
        Some(self.event_type.as_str())
    }
    fn payload(&self) -> Option<&Value> {
        Some(&self.payload).filter(|payload| payload.is_object())
    }
    fn payload_mut(&mut self) -> Option<&mut Value> {
        Some(&mut self.payload).filter(|payload| payload.is_object())
    }
    fn outer_command_id(&self) -> Option<&Value> {
        self.raw.get("workflow_command_id")
    }
}

fn identity(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::String(text) if !text.is_empty() => Some(text.clone()),
        Value::Number(number) if number.is_u64() || number.is_i64() => Some(number.to_string()),
        _ => None,
    }
}

fn positive(value: Option<&Value>) -> Option<u64> {
    value
        .and_then(Value::as_u64)
        .filter(|sequence| *sequence > 0)
}

/// A signal's identities: its signal ID first, then its command ID.
fn keys(signal_id: Option<&Value>, command_id: Option<&Value>) -> Vec<String> {
    let mut keys = Vec::new();
    if let Some(id) = identity(signal_id) {
        keys.push(format!("signal:{id}"));
    }
    if let Some(id) = identity(command_id) {
        keys.push(format!("command:{id}"));
    }
    keys
}

fn event_keys(event: &impl SignalEvent) -> Vec<String> {
    let payload = event.payload();
    keys(
        payload.and_then(|payload| payload.get("signal_id")),
        payload
            .and_then(|payload| payload.get("workflow_command_id"))
            .or_else(|| event.outer_command_id()),
    )
}

/// The signal a workflow task delivers, from its poll claim. That task's
/// completion applies the signal, which the next suffix shows.
pub(crate) fn delivered(task: &Value) -> Vec<String> {
    if task["resume_source_kind"] != "workflow_signal" {
        return Vec::new();
    }
    keys(
        task.get("workflow_signal_id")
            .filter(|id| identity(Some(id)).is_some())
            .or_else(|| task.get("resume_source_id")),
        task.get("workflow_command_id"),
    )
}

/// Fill in each cached receipt `events` apply, as a full read shows it:
///
/// - the `SignalApplied` naming the signal gives its `sequence`, and a
///   `SignalApplied` without one gives none (the Server records none for that
///   signal either);
/// - otherwise a `ConditionWaitSatisfied` whose `workflow_signal_id` is the
///   signal gives its `sequence`. An all-group wake records one for each woken
///   wait, and the Server keeps the latest wait's sequence, the highest.
fn fill<E: SignalEvent>(cached: &mut [E], events: &[E]) {
    let mut applied: HashMap<String, Option<u64>> = HashMap::new();
    let mut consumed: HashMap<String, u64> = HashMap::new();
    for event in events {
        let Some(payload) = event.payload() else {
            continue;
        };
        let sequence = positive(payload.get("sequence"));
        match event.kind() {
            Some("SignalApplied") => {
                for key in event_keys(event) {
                    applied.insert(key, sequence);
                }
            }
            Some("ConditionWaitSatisfied") => {
                if let (Some(sequence), Some(id)) =
                    (sequence, identity(payload.get("workflow_signal_id")))
                {
                    let latest = consumed.entry(id).or_default();
                    *latest = (*latest).max(sequence);
                }
            }
            _ => {}
        }
    }
    if applied.is_empty() && consumed.is_empty() {
        return;
    }
    for event in cached.iter_mut() {
        if event.kind() != Some("SignalReceived")
            || event
                .payload()
                .is_none_or(|payload| !payload.get("workflow_sequence").is_none_or(Value::is_null))
        {
            continue;
        }
        let keys = event_keys(event);
        let sequence = match keys.iter().find_map(|key| applied.get(key)) {
            Some(sequence) => *sequence,
            None => keys
                .first()
                .and_then(|key| key.strip_prefix("signal:"))
                .and_then(|id| consumed.get(id))
                .copied(),
        };
        if let (Some(sequence), Some(payload)) = (sequence, event.payload_mut()) {
            payload["workflow_sequence"] = json!(sequence);
        }
    }
}

/// [`fill`] the cached receipts `events` apply, then report whether the
/// cached history is current: false when [`stale`] says it needs
/// authoritative history.
pub(crate) fn fill_current<E: SignalEvent>(
    cached: &mut [E],
    events: &[E],
    delivered: &[String],
) -> bool {
    fill(cached, events);
    !stale(cached, events, delivered)
}

/// Whether the receipt of the signal the cached task delivered may be out of
/// date after [`fill`]. Applying a signal always advances the run's message
/// cursor (`MessageCursorAdvanced`), but it records no event naming the
/// signal when a condition wait keeps its input order or awaits its
/// resolution clock's confirmation. A full read can then show that receipt
/// with a `workflow_sequence` the events cannot supply, so the worker reads
/// authoritative history instead.
fn stale<E: SignalEvent>(cached: &[E], events: &[E], delivered: &[String]) -> bool {
    let names = |event: &E| event_keys(event).iter().any(|key| delivered.contains(key));
    if delivered.is_empty()
        || !events
            .iter()
            .any(|event| event.kind() == Some("MessageCursorAdvanced"))
        || cached
            .iter()
            .chain(events)
            .any(|event| event.kind() == Some("SignalApplied") && names(event))
    {
        return false;
    }
    cached.iter().any(|event| {
        event.kind() == Some("SignalReceived")
            && names(event)
            && event
                .payload()
                .is_none_or(|payload| payload.get("workflow_sequence").is_none_or(Value::is_null))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An applying event kind and its payload.
    type Applying = (&'static str, Value);

    fn event(sequence: u64, kind: &str, payload: Value) -> Value {
        json!({"sequence": sequence, "event_type": kind, "payload": payload})
    }

    fn cached() -> Vec<Value> {
        vec![
            event(1, "WorkflowStarted", json!({})),
            event(
                2,
                "SignalReceived",
                json!({"signal_id": "signal-1", "workflow_command_id": "command-1",
                    "signal_name": "nudge"}),
            ),
        ]
    }

    fn filled(applying: Vec<(&str, Value)>) -> Option<Value> {
        let events: Vec<_> = applying
            .into_iter()
            .enumerate()
            .map(|(index, (kind, payload))| event(index as u64 + 3, kind, payload))
            .collect();
        let mut history = cached();
        fill(&mut history, &events);
        let mut expected = cached();
        let sequence = history[1]["payload"].get("workflow_sequence").cloned();
        if let Some(sequence) = &sequence {
            expected[1]["payload"]["workflow_sequence"] = sequence.clone();
        }
        assert_eq!(history, expected, "nothing else in a cached event changes");
        sequence
    }

    fn satisfied(sequence: u64, signal: &str) -> (&'static str, Value) {
        (
            "ConditionWaitSatisfied",
            json!({"sequence": sequence, "condition_wait_id": format!("wait-{sequence}"),
                "workflow_signal_id": signal}),
        )
    }

    #[test]
    fn a_receipt_takes_the_sequence_a_full_read_shows() {
        let applied = |payload: Value| {
            let mut payload = payload;
            payload["signal_name"] = json!("nudge");
            ("SignalApplied", payload)
        };
        let cases: Vec<(&str, Vec<Applying>, Option<u64>)> = vec![
            (
                "SignalApplied by signal ID",
                vec![applied(json!({"signal_id": "signal-1", "sequence": 4}))],
                Some(4),
            ),
            (
                "SignalApplied by command ID",
                vec![applied(
                    json!({"workflow_command_id": "command-1", "sequence": 4}),
                )],
                Some(4),
            ),
            (
                "SignalApplied without a sequence",
                vec![
                    applied(json!({"signal_id": "signal-1"})),
                    satisfied(5, "signal-1"),
                ],
                None,
            ),
            (
                "SignalApplied before a condition wait",
                vec![
                    applied(json!({"signal_id": "signal-1", "sequence": 4})),
                    satisfied(5, "signal-1"),
                ],
                Some(4),
            ),
            (
                "a woken all group",
                vec![
                    satisfied(5, "signal-1"),
                    satisfied(7, "signal-1"),
                    satisfied(6, "signal-1"),
                ],
                Some(7),
            ),
            (
                "another signal",
                vec![
                    satisfied(5, "signal-2"),
                    applied(json!({"signal_id": "signal-2", "sequence": 6})),
                ],
                None,
            ),
            (
                "a condition wait naming no signal",
                vec![("ConditionWaitSatisfied", json!({"sequence": 5}))],
                None,
            ),
        ];
        for (name, applying, expected) in cases {
            assert_eq!(
                filled(applying),
                expected.map(|sequence| json!(sequence)),
                "{name}"
            );
        }
    }

    #[test]
    fn a_present_sequence_never_changes() {
        let mut history = cached();
        history[1]["payload"]["workflow_sequence"] = json!(1);
        let original = history.clone();
        fill(
            &mut history,
            &[event(
                3,
                "ConditionWaitSatisfied",
                json!({"sequence": 9, "workflow_signal_id": "signal-1"}),
            )],
        );
        assert_eq!(history, original);
    }

    #[test]
    fn replay_events_are_filled_like_wire_events() {
        let parse = |events: Vec<Value>| -> Vec<HistoryEvent> {
            serde_json::from_value(Value::Array(events)).unwrap()
        };
        let mut history = parse(cached());
        fill(
            &mut history,
            &parse(vec![event(
                3,
                "SignalApplied",
                json!({"signal_id": "signal-1", "sequence": 4}),
            )]),
        );
        assert_eq!(history[1].payload["workflow_sequence"], 4);
        assert_eq!(history[0].payload, json!({}));
    }

    #[test]
    fn only_a_signal_task_names_its_delivered_signal() {
        assert_eq!(
            delivered(&json!({"resume_source_kind": "workflow_signal",
                "workflow_signal_id": "signal-1", "workflow_command_id": "command-1"})),
            ["signal:signal-1", "command:command-1"]
        );
        assert_eq!(
            delivered(&json!({"resume_source_kind": "workflow_signal",
                "resume_source_id": "signal-1"})),
            ["signal:signal-1"]
        );
        assert!(delivered(&json!({"resume_source_kind": "workflow_update",
            "workflow_command_id": "command-1"}))
        .is_empty());
    }

    #[test]
    fn an_application_no_event_names_needs_authoritative_history() {
        let delivered = delivered(&json!({"resume_source_kind": "workflow_signal",
            "workflow_signal_id": "signal-1", "workflow_command_id": "command-1"}));
        let cursor = event(
            3,
            "MessageCursorAdvanced",
            json!({"previous_position": 0, "new_position": 1}),
        );
        let unnamed = vec![
            cursor.clone(),
            event(4, "ConditionWaitSatisfied", json!({"sequence": 1})),
        ];
        assert!(stale(&cached(), &unnamed, &delivered));

        // A cursor that did not move, or a cache that delivered no signal, keeps the hit.
        assert!(!stale(&cached(), &unnamed[1..], &delivered));
        assert!(!stale(&cached(), &unnamed, &[]));
        // A receipt the events bring up to date is current.
        let mut history = cached();
        let named = vec![
            cursor.clone(),
            event(4, "ConditionWaitSatisfied", satisfied(1, "signal-1").1),
        ];
        fill(&mut history, &named);
        assert!(!stale(&history, &named, &delivered));
        // So is one a SignalApplied applies, even without a sequence.
        let applied = vec![
            cursor,
            event(
                4,
                "SignalApplied",
                json!({"workflow_command_id": "command-1"}),
            ),
        ];
        assert!(!stale(&cached(), &applied, &delivered));
    }
}
