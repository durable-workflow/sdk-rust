//! Signals that the workflow can't read.
//!
//! The worker opens each signal before the workflow runs. One that is new and
//! that can't be opened, although the worker has the keys, has ended no wait,
//! decided no race and run no handler: the Server withdraws it, and the run goes
//! on as if it hadn't come. The same holds for one that doesn't fit its
//! declaration, and for the first typed read of a new signal. A signal that a
//! recorded step follows stays, because the workflow may have acted on it.

use super::*;

/// A signal that the Server withdraws because its arguments don't fit.
///
/// It never has the arguments themselves.
#[derive(Clone, Debug, Error)]
#[non_exhaustive]
#[error("signal {signal_name:?} was left out: {reason}")]
pub struct UnfitSignal {
    pub workflow_id: Option<String>,
    pub signal_name: String,
    pub signal_id: String,
    /// The place of its receipt in the history.
    pub sequence: u64,
    pub reason: &'static str,
}

pub(super) const WRONG_TYPE: &str = "its arguments have the wrong type";

impl UnfitSignal {
    pub(super) fn new(
        workflow_id: Option<&String>,
        receipt: &HistoryEvent,
        reason: &'static str,
    ) -> Option<Box<Self>> {
        let text = |field: &str| receipt.payload[field].as_str().map(str::to_owned);
        Some(Box::new(Self {
            workflow_id: workflow_id.cloned(),
            signal_name: text("signal_name")?,
            signal_id: text("signal_id")?,
            sequence: recorded_history_sequence(receipt)?,
            reason,
        }))
    }

    pub(super) fn task_failure(&self) -> Value {
        json!({
            "type": "InvalidSignalArguments",
            "reason": "invalid_signal_arguments",
            "message": self.to_string(),
            "sequence": self.sequence,
        })
    }

    pub(super) fn log(&self) {
        tracing::warn!(
            target: "durable_workflow::worker",
            workflow_id = self.workflow_id.as_deref().unwrap_or_default(),
            signal_name = %self.signal_name,
            signal_id = %self.signal_id,
            reason = self.reason,
            "a signal's arguments don't fit; the run goes on without it"
        );
        crate::console::without_subscriber(|| {
            format!(
                "the run {} goes on without signal {} ({}): {}",
                self.workflow_id.as_deref().unwrap_or("with an unknown ID"),
                self.signal_name,
                self.signal_id,
                self.reason
            )
        });
    }
}

/// Whether this event has the arguments of a signal that an application sent.
pub(super) fn is_signal(event_type: &str, payload: &Value) -> bool {
    matches!(event_type, "SignalReceived" | "SignalApplied")
        && payload["signal_name"] != MESSAGE_STREAM_SIGNAL
}

/// Takes out the events of the signals that the Server withdrew. They keep
/// their places, because the places count.
pub(super) fn leave_out_withdrawn(history: &mut [HistoryEvent]) {
    let withdrawn: HashSet<u64> = history
        .iter()
        .filter(|event| event.event_type == "SignalRejected")
        .filter_map(|event| event.payload["withdrawn_history_sequences"].as_array())
        .flatten()
        .filter_map(value_as_u64)
        .collect();
    for event in history {
        if recorded_history_sequence(event).is_some_and(|place| withdrawn.contains(&place)) {
            event.event_type = "SignalRejected".to_owned();
            event.payload = json!({});
        }
    }
}

impl Client {
    /// Opens the signals of a workflow task. Returns the first new one that
    /// doesn't fit.
    pub(super) fn open_signals(
        &self,
        task: &mut WorkflowTask,
        declared: Option<&BTreeMap<String, signal_types::SignalDeclaration>>,
    ) -> Option<Box<UnfitSignal>> {
        let mut unfit = HashMap::new();
        for event in &mut task.history_events {
            let reason =
                self.open_signal(&event.event_type, &mut event.payload, &task.payload_codec);
            if let Some((reason, id)) = reason.zip(event.payload["signal_id"].as_str()) {
                unfit.insert(id.to_owned(), reason);
            }
        }
        let history = &task.history_events;
        let last = applied_messages::first_events_of_steps(history);
        let last = last.into_values().max().unwrap_or(0);
        history.iter().skip(last + 1).find_map(|applied| {
            let id = applied.payload["signal_id"].as_str();
            let id = id.filter(|_| applied.event_type == "SignalApplied")?;
            let receipt = history.iter().find(|event| {
                event.event_type == "SignalReceived" && event.payload["signal_id"] == id
            })?;
            let reason = unfit.get(id).copied().or_else(|| {
                let declaration = declared?.get(receipt.payload["signal_name"].as_str()?)?;
                let arguments = decode_signal_event_arguments(receipt, &task.payload_codec).ok()?;
                (!declaration.takes(arguments)).then_some(WRONG_TYPE)
            })?;
            UnfitSignal::new(task.workflow_id.as_ref(), receipt, reason)
        })
    }

    /// Opens the arguments of a signal in place. One that can't be opened stays
    /// unreadable, and the run waits only if the workflow reads it. Returns why
    /// the signal doesn't fit. If the key is missing, or the stored object is
    /// missing or damaged, nobody knows that yet.
    pub(super) fn open_signal(
        &self,
        event_type: &str,
        payload: &mut Value,
        codec: &str,
    ) -> Option<&'static str> {
        if !is_signal(event_type, payload) {
            return None;
        }
        let codec = match declared_payload_codec(payload, "payload_codec") {
            Ok(declared) => declared.unwrap_or(codec).to_owned(),
            Err(_) => return Some("its codec isn't Avro"),
        };
        let mut unfit = None;
        for field in ["value", "input", "arguments"] {
            if let Some(value) = payload.get_mut(field).filter(|value| !value.is_null()) {
                unfit = unfit.or(self.open_signal_value(value, &codec));
            }
        }
        unfit
    }

    pub(super) fn open_signal_value(&self, value: &mut Value, codec: &str) -> Option<&'static str> {
        let opened = validate_payload_codec(codec).and_then(|()| {
            if self.protection_enabled() {
                worker_payload::project_payload(self, value, Boundary::SignalInput)
            } else {
                decode_wire_avro_value(value, codec).map(drop)
            }
        });
        let error = opened.err()?;
        let stored = value.get("external_payload").is_some();
        #[cfg(feature = "payload-protection")]
        let locked = !self.protection_enabled() && worker_payload::is_protected_value(value);
        #[cfg(not(feature = "payload-protection"))]
        let locked = false;
        if !matches!(error, Error::Codec(_)) {
            *value = UNREADABLE;
        }
        (!stored && !locked).then(|| why(&error)).flatten()
    }
}

/// No payload has this form, so every read of it fails.
const UNREADABLE: Value = Value::Bool(false);

fn why(error: &Error) -> Option<&'static str> {
    #[cfg(feature = "payload-protection")]
    if let Error::PayloadProtection(error) = error {
        use payload_protection::ProtectionError::*;
        return match error {
            ProtectionRequired => Some("its arguments aren't encrypted"),
            EnvelopeUnsupported | AuthenticationFailed | PlaintextInvalid => {
                Some("its arguments can't be decrypted")
            }
            _ => None,
        };
    }
    matches!(error, Error::Codec(_)).then_some("its arguments can't be decoded")
}

impl WorkflowContext {
    /// The fault of a typed read. The type of the first read decides whether a
    /// new signal fits.
    pub(super) fn signal_type_fault(
        &self,
        sequence: Option<u64>,
        value_kind_mismatch: bool,
    ) -> Error {
        let unfit = || {
            let state = self.state.lock().ok()?;
            let receipt = state.new_signal(sequence?)?;
            UnfitSignal::new(state.workflow_id.as_ref(), receipt, WRONG_TYPE)
        };
        let fault = || match unfit() {
            Some(unfit) => PayloadBindingFault::Unfit(unfit),
            None => PayloadBindingFault::Signal {
                sequence,
                value_kind_mismatch,
            },
        };
        self.record_payload_binding_fault(fault());
        fault().into()
    }

    /// A signal that was read with one type fits.
    pub(super) fn signal_fits(&self, sequence: Option<u64>) {
        if let (Some(sequence), Ok(mut state)) = (sequence, self.state.lock()) {
            state.messages.typed.insert(sequence);
        }
    }
}
