//! The signals in the history that a query or update handler sees. A signal's
//! arguments are decoded when the handler reads them.

use super::{
    decode_signal_event_arguments, recorded_history_sequence, signal_history_payload,
    update_scope::ReadFailure, value_as_u64, AvroValue, Error, HistoryEvent, Result, Value,
};
use std::{collections::HashMap, fmt, sync::Arc};

/// One signal in the committed history of the run.
#[derive(Clone, Debug)]
pub struct QuerySignal {
    pub id: Option<String>,
    pub name: String,
    pub workflow_sequence: Option<u64>,
    recorded: Recorded,
}

/// Where the history has the signal.
#[derive(Clone)]
struct Recorded {
    history: Arc<Vec<HistoryEvent>>,
    index: usize,
    codec: Arc<str>,
    read_failure: ReadFailure,
}

impl fmt::Debug for Recorded {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "event {}", self.index)
    }
}

impl QuerySignal {
    /// The signal's arguments.
    ///
    /// If this worker can't read them, the handler's answer is an error, whatever
    /// the handler returns.
    pub fn arguments(&self) -> Result<Vec<Value>> {
        let arguments = self.arguments_avro_value()?;
        arguments
            .into_iter()
            .map(AvroValue::into_json)
            .collect::<Result<_>>()
            .map_err(|_| self.unreadable())
    }

    /// The signal's arguments as lossless fixed Avro values.
    pub fn arguments_avro_value(&self) -> Result<Vec<AvroValue>> {
        let Recorded {
            history,
            index,
            codec,
            ..
        } = &self.recorded;
        decode_signal_event_arguments(&history[*index], codec).map_err(|_| self.unreadable())
    }

    /// Keeps the first such error for the worker, which fails the handler's
    /// task with it (sdk-rust#595).
    fn unreadable(&self) -> Error {
        let event = &self.recorded.history[self.recorded.index];
        let error = || Error::SignalReplayFault {
            sequence: Some(recorded_history_sequence(event).unwrap_or(0)),
            value_kind_mismatch: false,
        };
        if let Ok(mut failure) = self.recorded.read_failure.lock() {
            failure.get_or_insert_with(error);
        }
        error()
    }
}

/// The signals in `history` that `applies` lets through, each of them once.
pub(super) fn read(
    history: &Arc<Vec<HistoryEvent>>,
    codec: &str,
    read_failure: &ReadFailure,
    applies: impl Fn(&HistoryEvent) -> bool,
) -> Result<Vec<QuerySignal>> {
    let codec: Arc<str> = codec.into();
    let mut signals: Vec<QuerySignal> = Vec::new();
    let mut by_id = HashMap::new();
    let mut by_command = HashMap::new();

    for (index, event) in history.iter().enumerate() {
        if !matches!(
            event.event_type.as_str(),
            "SignalApplied" | "SignalReceived"
        ) {
            continue;
        }
        let name = event.payload["signal_name"].as_str().unwrap_or_default();
        if name.is_empty() || !applies(event) {
            continue;
        }
        let id = event.payload["signal_id"].as_str();
        let command = event
            .payload
            .get("workflow_command_id")
            .or_else(|| event.raw.get("workflow_command_id"))
            .and_then(Value::as_str);
        let workflow_sequence = event
            .payload
            .get("workflow_sequence")
            .and_then(value_as_u64);
        let known = id
            .and_then(|id| by_id.get(id))
            .or_else(|| command.and_then(|command| by_command.get(command)))
            .copied();
        let place = known.unwrap_or(signals.len());
        if known.is_some() {
            let signal = &mut signals[place];
            if signal.name != name
                || !same_arguments(&history[signal.recorded.index], event, &codec)
                || matches!((signal.id.as_deref(), id), (Some(first), Some(next)) if first != next)
            {
                return Err(Error::Codec("conflicting committed signal identity".into()));
            }
            if signal.id.is_none() {
                signal.id = id.map(str::to_owned);
            }
            signal.workflow_sequence = signal.workflow_sequence.or(workflow_sequence);
        } else {
            signals.push(QuerySignal {
                id: id.map(str::to_owned),
                name: name.to_owned(),
                workflow_sequence,
                recorded: Recorded {
                    history: Arc::clone(history),
                    index,
                    codec: Arc::clone(&codec),
                    read_failure: Arc::clone(read_failure),
                },
            });
        }
        if let Some(id) = id {
            by_id.insert(id, place);
        }
        if let Some(command) = command {
            by_command.insert(command, place);
        }
    }
    Ok(signals)
}

/// Whether two events of one signal agree on its arguments. A `SignalApplied`
/// can leave them out.
fn same_arguments(first: &HistoryEvent, next: &HistoryEvent, codec: &str) -> bool {
    let raw = |event| signal_history_payload(event).filter(|value| !value.is_null());
    let (recorded, repeated) = (raw(&first.payload), raw(&next.payload));
    if repeated.is_none() && next.event_type == "SignalApplied" {
        return true;
    }
    let decoded = |event| decode_signal_event_arguments(event, codec).unwrap_or_default();
    recorded == repeated && first.payload.get("payload_codec") == next.payload.get("payload_codec")
        || decoded(first) == decoded(next)
}
